"""Late segments, end to end: do cursor tails in other processes miss events while writers run?

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/cursor_tail.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/cursor_tail.py
    SETTLE=0 ... (the settle window off: the baseline)

Knobs (environment): WRITERS writer processes (8), TAILERS tail processes (3), EVENTS events per
writer per batch (60), FLUSH events per segment (1), BATCHES batches per scenario (1), SCENARIOS
(same_run,different_runs), SETTLE settle window in seconds (default: the library default), POLL
seconds between tail reads (0.1), LATE late_segments mode (deliver), HIDE fraction of segments
each tail does not see at first (0), HIDE_SECONDS how long it does not see them (2.0), RELIST
relist_seconds of the tails (default: the library default; 0 turns the look below the cursor off).

Injected lateness (HIDE > 0): each tail's bucket store leaves a segment out of its listings for
HIDE_SECONDS after it first lists it, for a fraction HIDE of segments (picked per tail by a hash
of the name), keeping its generation. To that tail the segment becomes visible HIDE_SECONDS late,
beyond the settle window, as a segment whose commit stalled would. After the writers finish, the
parent writes one event a second (sentinels, left out of the counts) until every tail has stopped,
because a global read returns late events only together with a new one; with HIDE a tail stops once
every segment hidden from it has been visible for a while and a read after that had a new event.

Each batch: WRITERS spawned processes store EVENTS events each through GCSEventLogStorageV2 into
a fresh run (same_run: one run for all writers; different_runs: one run per writer) under a fresh
key prefix. At the same time TAILERS separate processes, each with its own storage object, tail
by storage-id cursor from -1 until the writers are done and then for SETTLE + 3 s more:
same_run tails the run with ``get_records_for_run(run_id, cursor)`` (what the step-delegating
executor and ``watch`` do); different_runs tails every run with
``get_logs_for_all_runs_by_log_id(after_cursor)``. At the end a fresh storage object lists and
reads every segment of the batch, and each tail's returned ids are checked against it.

Reported per scenario (summed over tails and batches):
  events expected        writers x events x tails
  returned in order      ids returned above the tail's cursor
  returned late          ids at or below the cursor, delivered by the late-segment detector
  never returned         in the full listing, never returned to that tail
  late segments detected warnings logged by the tails' detectors
  generation collisions  two segments of a batch (different names) with the same generation
  tail latency           time a tail received an event minus the time its segment's write
                         returned (same host clock), for events returned in order
"""

from __future__ import annotations

import hashlib
import logging
import math
import multiprocessing as mp
import os
import time
import uuid
from collections import defaultdict

from dagster_gcs_storage.event_log_v2 import DEFAULT_SETTLE_SECONDS

WRITERS = int(os.environ.get("WRITERS", "8"))
TAILERS = int(os.environ.get("TAILERS", "3"))
EVENTS = int(os.environ.get("EVENTS", "60"))
FLUSH = int(os.environ.get("FLUSH", "1"))
BATCHES = int(os.environ.get("BATCHES", "1"))
SCENARIOS = os.environ.get("SCENARIOS", "same_run,different_runs").split(",")
SETTLE = float(os.environ.get("SETTLE", str(DEFAULT_SETTLE_SECONDS)))
POLL = float(os.environ.get("POLL", "0.1"))
LATE = os.environ.get("LATE", "deliver")
HIDE = float(os.environ.get("HIDE", "0"))
HIDE_SECONDS = float(os.environ.get("HIDE_SECONDS", "2.0"))
RELIST = os.environ.get("RELIST")
TAIL_DEADLINE = 600.0


def _bucket() -> str:
    from dagster_gcs_storage.testing import bucket_for

    return bucket_for("dagster-gcs-storage-bench")


def warm(kind: str) -> int:
    import dagster._core.events.log  # noqa: F401

    from dagster_gcs_storage import GCSBucketStore

    GCSBucketStore(_bucket(), "warm")
    return os.getpid()


def writer(args):
    from dagster._core.events.log import EventLogEntry

    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2

    class TimedStore(GCSBucketStore):
        def __init__(self, *a, **kw) -> None:
            super().__init__(*a, **kw)
            self.returned: dict[str, tuple[int, float]] = {}  # key -> (generation, returned at)

        def write(self, key, data, if_generation_match=None, metadata=None):
            gen = super().write(key, data, if_generation_match, metadata)
            if key.endswith(".jsonl"):
                self.returned[key] = (gen, time.time())
            return gen

    prefix, run_id, w, start_at, *n = args
    events = n[0] if n else EVENTS
    store = TimedStore(_bucket(), prefix)
    log = GCSEventLogStorageV2(store, flush_events=FLUSH, flush_seconds=3600, flush_on_sigterm=False)
    log._date_for_write(run_id)
    while time.time() < start_at:
        time.sleep(0.001)
    for i in range(events):
        log.store_event(
            EventLogEntry(
                error_info=None, level=logging.INFO, user_message=f"w{w}-{i}", run_id=run_id,
                timestamp=time.time(), step_key=None, job_name="tail", dagster_event=None,
            )
        )
    log.flush()
    log.dispose()
    return store.returned


def tailer(args):
    from dagster._core.event_api import EventLogCursor

    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2

    prefix, run_id, start_at, done, scenario = args
    seed = uuid.uuid4().hex

    class HidingStore(GCSBucketStore):
        """Leaves a fraction of segments out of listings for HIDE_SECONDS after first sight."""

        first_seen: dict[str, float] = {}

        def list(self, prefix, start_offset=None, end_offset=None):
            now = time.monotonic()
            kw = {"end_offset": end_offset} if end_offset is not None else {}
            for o in super().list(prefix, start_offset, **kw):
                if o.key.endswith(".jsonl") and hidden(o.key):
                    if now - self.first_seen.setdefault(o.key, now) < HIDE_SECONDS:
                        continue
                yield o

    def hidden(key: str) -> bool:
        return bool(HIDE) and (
            int(hashlib.sha1((seed + key).encode()).hexdigest()[:8], 16) / 0xFFFFFFFF < HIDE
        )

    store = HidingStore(_bucket(), prefix)
    kw = {"relist_seconds": float(RELIST)} if RELIST is not None else {}
    log = GCSEventLogStorageV2(store, settle_seconds=SETTLE, late_segments=LATE,
                               flush_on_sigterm=False, **kw)
    got: list[tuple[int, float, bool]] = []  # (storage id, received at, late)
    cursor = -1
    reads = 0
    while time.time() < start_at - 0.2:
        time.sleep(0.001)
    deadline = time.time() + TAIL_DEADLINE
    stop_at = None
    last_new = 0.0  # when the last read that returned an event above the cursor started
    while time.time() < deadline:
        if stop_at is None and done.is_set():
            stop_at = time.time() + SETTLE + 3.0
        if stop_at is not None and time.time() > stop_at:
            # with hidden segments: stop once every one of them has been visible for a while
            # and a read with a new event (a sentinel) came after that
            shown = max((t + HIDE_SECONDS for k, t in store.first_seen.items() if hidden(k)),
                        default=0.0)
            if not HIDE or (time.monotonic() > shown + SETTLE + 1.5
                            and last_new > shown + SETTLE + 1.5):
                break
        read_at = time.monotonic()  # the read lists at its start, however long it takes
        if scenario == "same_run":
            conn = log.get_records_for_run(run_id, EventLogCursor.from_storage_id(cursor).to_string())
            now = time.time()
            for rec in conn.records:
                got.append((rec.storage_id, now, rec.storage_id <= cursor))
            if any(rec.storage_id > cursor for rec in conn.records):
                last_new = read_at
            cursor = EventLogCursor.parse(conn.cursor).storage_id()
        else:
            out = log.get_logs_for_all_runs_by_log_id(after_cursor=cursor)
            now = time.time()
            for sid in out:
                got.append((sid, now, sid <= cursor))
            if out:
                if max(out) > cursor:
                    last_new = read_at
                cursor = max(out)
        reads += 1
        time.sleep(POLL)
    stats = {
        "reads": reads,
        "late_detected": log.late_segments_detected,
        "late_delivered": log.late_events_delivered,
        "settle_waits": log.settle_waits,
        "settle_wait_s": log.settle_wait_seconds,
        "requests": store.requests.total,
        "hidden": sum(1 for k in store.first_seen if hidden(k)),
    }
    log.dispose()
    return got, stats


def all_ids(prefix: str) -> set[int]:
    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2

    log = GCSEventLogStorageV2(GCSBucketStore(_bucket(), prefix), flush_on_sigterm=False)
    ids = {e.storage_id for e in log._all_events()}
    log.dispose()
    return ids


def _q(xs, q):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(q * len(xs)) - 1))]


def run_batch(wpool, tpool, manager, base, scenario, b) -> dict:
    from dagster import DagsterRun

    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.runs_v2 import GCSRunStorageV2, RunLocator
    from dagster_gcs_storage.testing import delete_prefix

    prefix = f"{base}/{scenario}/{b:03d}"
    try:
        store = GCSBucketStore(_bucket(), prefix)
        runs = GCSRunStorageV2(store, RunLocator(store))
        run_ids = [str(uuid.uuid4()) for _ in range(1 if scenario == "same_run" else WRITERS)]
        for r in run_ids:
            runs.add_run(DagsterRun(job_name="tail", run_id=r))
        done = manager.Event()
        start_at = time.time() + 3.0
        tres = tpool.map_async(tailer, [(prefix, run_ids[0], start_at, done, scenario)] * TAILERS)
        jobs = [(prefix, run_ids[0 if scenario == "same_run" else w], w, start_at)
                for w in range(WRITERS)]
        writes: dict[str, tuple[int, float]] = {}
        for r in wpool.map(writer, jobs):
            writes.update(r)
        done.set()
        sentinels: set[int] = set()
        while HIDE and not tres.ready():
            # a global read returns late events only with a new one: keep writing one a second
            # (the sentinels; not counted) until every tail has stopped
            sentinels |= {g for g, _ in writer((prefix, run_ids[0], WRITERS, time.time(), 1)).values()}
            time.sleep(1.0)
        returned_at = {g: t for g, t in writes.values()}
        tails = tres.get()
        ids = {i for i in all_ids(prefix) if i // 1000 not in sentinels}
        for got, _ in tails:
            got[:] = [x for x in got if x[0] // 1000 not in sentinels]
        return {"ids": ids, "returned_at": returned_at, "tails": tails, "segments": len(writes),
                "collisions": len(writes) - len(returned_at)}
    finally:
        delete_prefix(_bucket(), prefix)


def main() -> None:
    from dagster_gcs_storage.testing import delete_prefix, session_prefix, target_name

    bucket = _bucket()
    base = session_prefix("tail")
    print(f"target: {target_name()}  writers={WRITERS} tailers={TAILERS} events={EVENTS} "
          f"flush={FLUSH} batches={BATCHES} settle={SETTLE} poll={POLL} late={LATE} hide={HIDE} "
          f"hide_s={HIDE_SECONDS} relist={RELIST}  prefix={base}",
          flush=True)
    rows = []
    ctx = mp.get_context("spawn")
    try:
        with ctx.Manager() as manager, ctx.Pool(WRITERS) as wpool, ctx.Pool(TAILERS) as tpool:
            wpool.map(warm, ["w"] * WRITERS * 2, chunksize=1)
            tpool.map(warm, ["t"] * TAILERS * 2, chunksize=1)
            for scenario in SCENARIOS:
                agg: dict[str, float] = defaultdict(float)
                lat: list[float] = []
                for b in range(BATCHES):
                    t = time.time()
                    bt = run_batch(wpool, tpool, manager, base, scenario, b)
                    agg["segments"] += bt["segments"]
                    agg["collisions"] += bt["collisions"]
                    agg["events"] += len(bt["ids"])
                    for got, st in bt["tails"]:
                        in_order = {sid for sid, _, late in got if not late}
                        late = {sid for sid, _, late in got if late}
                        agg["expected"] += len(bt["ids"])
                        agg["in_order"] += len(in_order & bt["ids"])
                        agg["late_returned"] += len((late - in_order) & bt["ids"])
                        agg["never"] += len(bt["ids"] - in_order - late)
                        agg["duplicates"] += len(got) - len({sid for sid, _, _ in got})
                        for k, v in st.items():
                            agg[k] += v
                        for sid, at, lt in got:
                            ret = bt["returned_at"].get(sid // 1000)
                            if ret is not None and not lt:
                                lat.append((at - ret) * 1000)
                    print(f"  {scenario} batch {b}: {bt['segments']} segments, "
                          f"never returned so far {int(agg['never'])}, late returned "
                          f"{int(agg['late_returned'])}, {time.time() - t:.1f} s", flush=True)
                agg["lat_p50"] = _q(lat, 0.5)
                agg["lat_p99"] = _q(lat, 0.99)
                agg["lat_max"] = max(lat) if lat else float("nan")
                agg["scenario"] = scenario  # type: ignore[assignment]
                rows.append(agg)
                print({k: (round(v, 3) if isinstance(v, float) else v) for k, v in agg.items()},
                      flush=True)
    finally:
        delete_prefix(bucket, base)
    print()
    print("| settle s | scenario | segments | events x tails | returned in order | returned late "
          "(detector) | never returned | late segments detected | tail latency ms p50 / p99 / max "
          "| settle waits | duplicates | generation collisions | segments hidden from tails |")
    print("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |")
    for r in rows:
        print(
            f"| {SETTLE} | {r['scenario']} | {int(r['segments'])} | {int(r['expected'])} | "
            f"{int(r['in_order'])} | {int(r['late_returned'])} | {int(r['never'])} | "
            f"{int(r['late_detected'])} | {r['lat_p50']:.0f} / {r['lat_p99']:.0f} / "
            f"{r['lat_max']:.0f} | {int(r['settle_waits'])} | {int(r['duplicates'])} | "
            f"{int(r['collisions'])} | {int(r.get('hidden', 0))} |"
        )


if __name__ == "__main__":
    main()
