"""Generation claims (layout v2) against an in-memory bucket that can hand out colliding
generations on demand, which neither the emulator nor real GCS does on request."""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid

import pytest
from dagster._core.event_api import EventLogCursor
from dagster._core.events.log import EventLogEntry

from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed
from dagster_gcs_storage.event_log_v2 import (
    GENS_PREFIX,
    GCSEventLogStorageV2,
    generation_id,
    marker_key,
)


class MemStore(BucketStore):
    """Objects in a dict; generations are microsecond timestamps unless ``force`` says
    otherwise (key suffix -> generation to give the next object written with that suffix)."""

    def __init__(self) -> None:
        super().__init__()
        self.objects: dict[str, tuple[bytes, int, dict | None]] = {}
        self.force: dict[str, int] = {}
        self._lock = threading.Lock()
        self._last = 0

    def _gen(self, key: str) -> int:
        for suffix, g in list(self.force.items()):
            if key.endswith(suffix):
                del self.force[suffix]
                return g
        self._last = max(self._last + 1, int(time.time() * 1e6))
        return self._last

    def read(self, key):
        self.requests.add("read")
        with self._lock:
            got = self.objects.get(key)
        return (got[0], got[1]) if got else None

    def write(self, key, data, if_generation_match=None, metadata=None):
        self.requests.add("write")
        with self._lock:
            cur = self.objects.get(key)
            if if_generation_match is not None and (cur[1] if cur else 0) != if_generation_match:
                raise PreconditionFailed(key)
            gen = self._gen(key)
            self.objects[key] = (data, gen, dict(metadata) if metadata else None)
        self.clock.observe_generation(gen)
        return gen

    def delete(self, key):
        self.requests.add("delete")
        with self._lock:
            self.objects.pop(key, None)

    def list(self, prefix, start_offset=None, end_offset=None):
        self.requests.add("list")
        with self._lock:
            items = sorted(self.objects.items())
        for k, (_, g, m) in items:
            if not k.startswith(prefix):
                continue
            if start_offset is not None and k < start_offset:
                continue
            if end_offset is not None and k >= end_offset:
                continue
            yield ObjectInfo(k, g, m)

    def list_dirs(self, prefix):
        with self._lock:
            keys = list(self.objects)
        return sorted({prefix + k[len(prefix):].split("/", 1)[0] + "/"
                       for k in keys if k.startswith(prefix) and "/" in k[len(prefix):]})

    def segments(self):
        return {k: v for k, v in self.objects.items() if k.endswith(".jsonl")}


def entry(run_id: str, msg: str) -> EventLogEntry:
    return EventLogEntry(
        error_info=None, level=logging.INFO, user_message=msg, run_id=run_id,
        timestamp=time.time(), step_key=None, job_name="j", dagster_event=None,
    )


def log_for(store: MemStore, **kw) -> GCSEventLogStorageV2:
    kw.setdefault("settle_seconds", 0.05)
    return GCSEventLogStorageV2(store, flush_events=1, flush_on_sigterm=False, **kw)


def messages(records) -> list[str]:
    return [r.event_log_entry.user_message for r in records]


@pytest.fixture
def store():
    return MemStore()


def seg_key_of(store: MemStore, msg: str) -> str:
    return next(k for k, (d, _, _) in store.segments().items() if f'"{msg}"' in d.decode())


def test_collision_loser_rewrites(store):
    """Two writers' segments get one generation: the second claim loses, the loser is
    rewritten under a new generation and deleted; every reader sees each event once."""
    a, b = log_for(store), log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    g = int(time.time() * 1e6) - 5_000_000
    a.store_event(entry(run_a, "a0"))  # creates the writers' date pointers first
    b.store_event(entry(run_b, "b0"))
    store.force = {"-00000001.jsonl": g}
    a.store_event(entry(run_a, "a1"))
    store.force = {"-00000001.jsonl": g}
    b.store_event(entry(run_b, "b1"))
    assert (a.claims_lost, b.claims_lost) == (0, 1)
    assert json.loads(store.objects[marker_key(g)][2]["dgs"])["seg"] == seg_key_of(store, "a1")
    rewritten = seg_key_of(store, "b1")
    assert store.objects[rewritten][1] != g
    assert json.loads(store.objects[rewritten][2]["dgs"])["re"].endswith("-00000001.jsonl")
    assert len(store.segments()) == 4  # the loser is gone

    reader = log_for(store)
    time.sleep(0.1)
    ids = {e.storage_id: e.entry.user_message for e in reader._all_events()}
    assert sorted(ids.values()) == ["a0", "a1", "b0", "b1"]
    assert generation_id(g, 0) in ids and ids[generation_id(g, 0)] == "a1"
    conn = reader.get_records_for_run(run_b, EventLogCursor.from_storage_id(-1).to_string())
    assert messages(conn.records) == ["b0", "b1"]


def _plant_loser(store: MemStore, writer: GCSEventLogStorageV2, run_id: str, msg: str,
                 owner: str | None, gen: int) -> str:
    """A segment with generation ``gen`` written straight to the bucket (as a writer that died
    before claiming or rewriting would leave it), and the marker naming ``owner``."""
    date = writer._date_for_write(run_id)
    key = f"events/{date}/{run_id}/dead-{uuid.uuid4().hex[:6]}-00000001.jsonl"
    from dagster._serdes import serialize_value

    store.force = {key: gen}
    store.write(key, (serialize_value(entry(run_id, msg)) + "\n").encode(), 0,
                {"dgs": json.dumps({"n": 1})})
    if owner is not None and marker_key(gen) not in store.objects:
        store.write(marker_key(gen), owner.encode(), 0, {"dgs": json.dumps({"seg": owner})})
    return key


def test_crashed_loser_ignored_then_repaired(store):
    """A loser whose writer died before rewriting: readers of its run and global readers ignore
    it; repair_unclaimed rewrites it once it is old enough, and no event is lost or doubled."""
    w = log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    w.store_event(entry(run_b, "winner"))
    winner = seg_key_of(store, "winner")
    g = store.objects[winner][1]
    _plant_loser(store, w, run_a, "orphan", owner=winner, gen=g)

    r = log_for(store)
    assert messages(r.get_records_for_run(run_a).records) == []
    assert [e.entry.user_message for e in r._all_events()] == ["winner"]
    assert r.segments_ignored >= 1

    assert w.repair_unclaimed(min_age_seconds=3600)["rewritten"] == 0  # too young
    out = w.repair_unclaimed(min_age_seconds=0)
    assert out["rewritten"] == 1 and out["deleted"] == 1
    r2 = log_for(store)
    assert messages(r2.get_records_for_run(run_a).records) == ["orphan"]
    evs = r2._all_events()
    assert sorted(e.entry.user_message for e in evs) == ["orphan", "winner"]
    assert len({e.storage_id for e in evs}) == 2
    assert w.repair_unclaimed(min_age_seconds=0)["rewritten"] == 0  # idempotent


def test_repair_deletes_loser_already_rewritten(store):
    """A writer that died after its rewrite but before deleting the loser: repair only deletes."""
    w = log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    w.store_event(entry(run_b, "winner"))
    winner = seg_key_of(store, "winner")
    loser = _plant_loser(store, w, run_a, "x", owner=winner, gen=store.objects[winner][1])
    # the rewrite, as the writer made it: same body, "re" naming the loser, claimed
    data = store.objects[loser][0]
    key2, gen2 = w._upload(loser.rsplit("/", 1)[0] + "/", data, {"n": 1, "re": loser})
    assert w._claim(gen2, key2)
    time.sleep(0.01)
    out = w.repair_unclaimed(min_age_seconds=0)
    assert out == {"checked": 3, "claimed": 0, "rewritten": 0, "deleted": 1}
    assert sorted(e.entry.user_message for e in log_for(store)._all_events()) == ["winner", "x"]


def test_pending_claim_blocks_cursor_until_claimed(store):
    """A segment with no marker yet is not returned by a cursor read, and the cursor does not
    pass it; once its marker exists it is returned."""
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "first"))
    w._date_for_write(run)
    g = store.objects[seg_key_of(store, "first")][1] + 1  # far younger than the claim deadline
    key = _plant_loser(store, w, run, "unclaimed", owner=None, gen=g)
    w.store_event(entry(run, "after"))  # a later, claimed segment

    r = log_for(store)
    time.sleep(0.1)
    t0 = time.monotonic()
    conn = r.get_records_for_run(run, EventLogCursor.from_storage_id(-1).to_string())
    assert time.monotonic() - t0 >= 1.5  # waited for the claim
    assert messages(conn.records) == ["first"]  # stops below the pending one
    assert r.claim_waits > 0
    # a non-cursor read leaves a pending segment out
    assert messages(log_for(store).get_records_for_run(run).records) == ["first", "after"]
    store.write(marker_key(g), key.encode(), 0, {"dgs": json.dumps({"seg": key})})
    conn = r.get_records_for_run(run, conn.cursor)
    assert messages(conn.records) == ["unclaimed", "after"]
    assert messages(log_for(store).get_records_for_run(run).records) == [
        "first", "unclaimed", "after"]


def test_old_unclaimed_segment_is_read(store):
    """No marker, older than the claim deadline (writer died before claiming, or written before
    markers existed): read as it is, and repair claims it without rewriting."""
    w = log_for(store)
    run = str(uuid.uuid4())
    w._date_for_write(run)
    g = int(time.time() * 1e6) - 120_000_000
    key = _plant_loser(store, w, run, "legacy", owner=None, gen=g)
    r = log_for(store)
    assert messages(r.get_records_for_run(run).records) == ["legacy"]
    assert r.unclaimed_read == 1
    assert w.repair_unclaimed(min_age_seconds=60)["claimed"] == 1
    assert store.objects[marker_key(g)][0].decode() == key


def test_run_reader_does_not_trust_unique_generation(store):
    """A run-scoped listing cannot see a rival in another run, so it reads the marker even for a
    generation unique in its listing."""
    w = log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    w.store_event(entry(run_b, "winner"))
    winner = seg_key_of(store, "winner")
    _plant_loser(store, w, run_a, "loser", owner=winner, gen=store.objects[winner][1])
    r = log_for(store)
    conn = r.get_records_for_run(run_a, EventLogCursor.from_storage_id(-1).to_string())
    assert conn.records == []
    assert r.claim_marker_lists >= 1


def test_markers_sort_by_generation():
    assert marker_key(9) < marker_key(10) < marker_key(1_800_000_000_000_000)
    assert marker_key(1).startswith(GENS_PREFIX)
