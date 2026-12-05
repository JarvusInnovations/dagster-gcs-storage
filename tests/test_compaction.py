"""Compaction (layout v2): every read returns the same records, ids and order before and after;
crashes at each step, two compactors at once, tails across a compaction, late events and
deletes. Real Dagster runs on the test bucket (emulator or real GCS) for equivalence, the
in-memory bucket of test_claims for tails, where generations can be forced."""

from __future__ import annotations

import json
import threading
import time
import uuid
from contextlib import contextmanager

import dagster as dg
import pytest
from dagster._core.event_api import EventLogCursor, EventRecordsFilter
from dagster._core.events import DagsterEventType
from dagster._core.storage.dagster_run import DagsterRunStatus
from dagster._record import as_dict, is_record
from dagster._serdes import serialize_value
from test_claims import MemStore, entry, log_for
from test_cursor_relist import gen_of, plant, tail
from test_upstream_run_storage import gcs_instance

from dagster_gcs_storage.compaction import compact_event_log
from dagster_gcs_storage.event_log_v2 import GENS_PREFIX, is_compacted

# ---- a realistic event log --------------------------------------------------------------

parts = dg.StaticPartitionsDefinition(["p1", "p2", "p3"])


@dg.asset(partitions_def=parts)
def raw(context) -> int:
    for i in range(4):
        context.log.info(f"raw {context.partition_key} line {i}")
    return len(context.partition_key)


@dg.asset_check(asset=raw)
def raw_positive() -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=True)


@dg.asset
def summary(context) -> int:
    context.log_event(dg.AssetObservation(asset_key="external", metadata={"n": 1}))
    for i in range(3):
        context.log.info(f"summary line {i}")
    return 1


@dg.asset
def broken(context) -> int:
    context.log.info("about to fail")
    raise Exception("boom")


@pytest.fixture
def config(storage_config):
    # small segments, as many processes and immediate flushes leave them
    return {**storage_config, "flush_events": 2, "read_mode": "flush"}


def log_entry(run_id: str, msg: str) -> dg.EventLogEntry:
    return dg.EventLogEntry(error_info=None, level=20, user_message=msg, run_id=run_id,
                            timestamp=time.time(), step_key=None, job_name="j",
                            dagster_event=None)


def populate(instance) -> list[str]:
    for p in ("p1", "p2", "p3", "p1"):
        dg.materialize([raw, raw_positive], instance=instance, partition_key=p,
                       selection=[raw, raw_positive])
    dg.materialize([summary], instance=instance)
    dg.materialize([broken], instance=instance, raise_on_error=False)
    instance.event_log_storage.flush()
    return [r.dagster_run.run_id for r in instance.get_run_records()]


# ---- every read method ------------------------------------------------------------------


def norm(v):
    """A comparable, order-preserving form of a read's result."""
    if isinstance(v, dict):
        return sorted((json.dumps(norm(k), sort_keys=True, default=str), norm(x))
                      for k, x in v.items())
    if isinstance(v, set | frozenset):
        return sorted(json.dumps(norm(x), sort_keys=True, default=str) for x in v)
    if isinstance(v, list):
        return [norm(x) for x in v]
    if v is None or isinstance(v, str | int | float | bool):
        return v
    try:
        return serialize_value(v)
    except Exception:
        pass
    if is_record(v):
        return norm(dict(as_dict(v)))
    if hasattr(v, "_asdict"):
        return norm(dict(v._asdict()))
    if isinstance(v, tuple):
        return [norm(x) for x in v]
    return repr(v)


def pages(fn, limit=2):
    """Page an ascending id-cursor read to the end; every page and cursor."""
    out, cursor = [], None
    for _ in range(500):
        conn = fn(cursor, limit)
        out.append((norm(conn.records), conn.cursor, conn.has_more))
        if not conn.records:
            break
        cursor = conn.cursor
    return out


def snapshot(el, run_ids: list[str]) -> dict:
    """The output of every read method over these runs and the assets in the log."""
    s: dict = {}
    ET = DagsterEventType
    for r in run_ids:
        s[f"run {r}"] = norm(el.get_records_for_run(r))
        s[f"run desc {r}"] = norm(el.get_records_for_run(r, ascending=False))
        s[f"run desc limit {r}"] = norm(el.get_records_for_run(r, ascending=False, limit=3))
        s[f"run of_type {r}"] = norm(el.get_records_for_run(
            r, of_type={ET.STEP_SUCCESS, ET.ASSET_MATERIALIZATION}))
        s[f"run offset {r}"] = norm(el.get_records_for_run(
            r, cursor=EventLogCursor.from_offset(3).to_string()))
        s[f"run pages {r}"] = pages(lambda c, n, r=r: el.get_records_for_run(
            r, cursor=c or EventLogCursor.from_storage_id(-1).to_string(), limit=n))
        s[f"run logs {r}"] = norm(el.get_logs_for_run(r))
        s[f"run stats {r}"] = norm(el.get_stats_for_run(r))
        s[f"step stats {r}"] = norm(el.get_step_stats_for_run(r))
    s["all logs"] = norm(el.get_logs_for_all_runs_by_log_id(-1))
    s["all logs by type"] = norm(el.get_logs_for_all_runs_by_log_id(
        -1, dagster_event_type={ET.RUN_SUCCESS, ET.RUN_FAILURE}))
    s["all logs limit"] = norm(el.get_logs_for_all_runs_by_log_id(-1, limit=5))
    ids = sorted(el.get_logs_for_all_runs_by_log_id(-1))
    mid = ids[len(ids) // 2]
    s["all logs after mid"] = norm(el.get_logs_for_all_runs_by_log_id(mid))
    s["max id"] = el.get_maximum_record_id()
    for et in (ET.ASSET_MATERIALIZATION, ET.ASSET_OBSERVATION, ET.ASSET_FAILED_TO_MATERIALIZE,
               ET.ASSET_MATERIALIZATION_PLANNED, ET.RUN_SUCCESS, ET.STEP_SUCCESS,
               ET.ASSET_CHECK_EVALUATION):
        f = EventRecordsFilter(event_type=et)
        s[f"records {et}"] = norm(el.get_event_records(f))
        s[f"records asc {et}"] = norm(el.get_event_records(f, ascending=True))
        s[f"records limit {et}"] = norm(el.get_event_records(f, limit=2))
        s[f"records after {et}"] = norm(el.get_event_records(
            EventRecordsFilter(event_type=et, after_cursor=mid), ascending=True))
        s[f"records before {et}"] = norm(el.get_event_records(
            EventRecordsFilter(event_type=et, before_cursor=mid)))
    some = [x for x in ids[::7]]
    s["records by ids"] = norm(el.get_event_records(
        EventRecordsFilter(event_type=ET.ASSET_MATERIALIZATION, storage_ids=some)))
    raw_key, sum_key, ext = dg.AssetKey("raw"), dg.AssetKey("summary"), dg.AssetKey("external")
    s["records partitions"] = norm(el.get_event_records(EventRecordsFilter(
        event_type=ET.ASSET_MATERIALIZATION, asset_key=raw_key, asset_partitions=["p1", "p3"])))
    for k in (raw_key, sum_key):
        s[f"fetch mats {k}"] = norm(el.fetch_materializations(k, limit=100))
        s[f"fetch mats asc {k}"] = norm(el.fetch_materializations(k, limit=100, ascending=True))
        res = el.fetch_materializations(k, limit=2)
        s[f"fetch mats page2 {k}"] = norm(el.fetch_materializations(k, limit=2, cursor=res.cursor))
    s["fetch obs"] = norm(el.fetch_observations(ext, limit=100))
    s["fetch failed"] = norm(el.fetch_failed_materializations(dg.AssetKey("broken"), limit=10))
    s["fetch status"] = norm(el.fetch_run_status_changes(ET.RUN_SUCCESS, limit=100))
    s["fetch status asc"] = norm(el.fetch_run_status_changes(ET.RUN_SUCCESS, limit=100,
                                                             ascending=True))
    s["asset records"] = norm(el.get_asset_records())
    s["asset records keys"] = norm(el.get_asset_records([raw_key, sum_key, ext]))
    s["asset keys"] = norm(el.all_asset_keys())
    s["has"] = [el.has_asset_key(k) for k in (raw_key, sum_key, ext, dg.AssetKey("nope"))]
    s["latest mats"] = norm(el.get_latest_materialization_events([raw_key, sum_key]))
    s["materialized partitions"] = norm(el.get_materialized_partitions(raw_key))
    s["materialized partitions before"] = norm(el.get_materialized_partitions(
        raw_key, before_cursor=mid))
    s["materialized partitions after"] = norm(el.get_materialized_partitions(
        raw_key, after_cursor=mid))
    s["latest by partition"] = norm(el.get_latest_storage_id_by_partition(
        raw_key, ET.ASSET_MATERIALIZATION))
    s["latest planned by partition"] = norm(el.get_latest_storage_id_by_partition(
        raw_key, ET.ASSET_MATERIALIZATION_PLANNED))
    s["latest tags"] = norm(el.get_latest_tags_by_partition(
        raw_key, ET.ASSET_MATERIALIZATION, ["dagster/data_version"]))
    s["latest tags before"] = norm(el.get_latest_tags_by_partition(
        raw_key, ET.ASSET_MATERIALIZATION, ["dagster/data_version"], before_cursor=mid))
    s["attempts"] = norm(
        el.get_latest_asset_partition_materialization_attempts_without_materializations(raw_key))
    s["planned info"] = norm(el.get_latest_planned_materialization_info(raw_key, "p1"))
    s["event tags"] = norm(el.get_event_tags_for_asset(raw_key))
    ck = dg.AssetCheckKey(raw_key, "raw_positive")
    s["check history"] = norm(el.get_asset_check_execution_history(ck, limit=10))
    s["check latest"] = norm(el.get_latest_asset_check_execution_by_key([ck]))
    s["check summary"] = norm(el.get_asset_check_summary_records([ck]))
    return s


@contextmanager
def fresh(config):
    """A new instance on the same prefix: a new process's view, nothing cached."""
    with gcs_instance(config) as instance:
        yield instance


def objects(instance, prefix: str = "") -> list[str]:
    return sorted(o.key for o in instance.event_log_storage.store.list(prefix))


def run_dir_objects(instance) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for k in objects(instance, "events/"):
        out.setdefault(k.rsplit("/", 1)[0], []).append(k.rsplit("/", 1)[1])
    return out


def compact_now(instance, **kw):
    el = instance.event_log_storage
    kw.setdefault("min_age_seconds", 0)
    return compact_event_log(el, instance.run_storage, _allow_young=True, **kw)


def assert_compact(instance) -> None:
    for d, names in run_dir_objects(instance).items():
        assert len(names) == 1 and is_compacted(names[0]), (d, names)
    assert objects(instance, GENS_PREFIX) == []


# ---- equivalence ------------------------------------------------------------------------


def test_every_read_is_unchanged(config):
    with fresh(config) as w:
        run_ids = populate(w)
        before_obj = objects(w)
    with fresh(config) as r:
        before = snapshot(r.event_log_storage, run_ids)
        time.sleep(0.6)  # past the settle window, so markers can be deleted
        rep = compact_now(r)
        assert rep.compacted == len(run_ids) and not rep.errors, rep
        assert rep.markers_kept == 0
        same_process = snapshot(r.event_log_storage, run_ids)
    with fresh(config) as r2:
        after = snapshot(r2.event_log_storage, run_ids)
        assert_compact(r2)
        after_obj = objects(r2)
    for k in before:
        assert same_process[k] == before[k], f"same process: {k}"
        assert after[k] == before[k], f"fresh process: {k}"
    assert len(after_obj) < len(before_obj)
    # a second pass finds nothing to do and changes nothing
    with fresh(config) as r3:
        rep = compact_now(r3)
        assert rep.compacted == 0 and rep.already_compact == len(run_ids)
        assert objects(r3) == after_obj


def test_terminal_status_and_age_gate(config):
    with fresh(config) as w:
        run_ids = populate(w)
        el = w.event_log_storage
        rep = compact_event_log(el, w.run_storage)  # default age: nothing old enough
        assert rep.compacted == 0 and rep.waiting_young == len(run_ids)
        # a run that is not finished is left alone, whatever the age
        run = w.get_run_by_id(run_ids[0])
        w.run_storage.handle_run_event(run.run_id, dg.DagsterEvent(
            DagsterEventType.RUN_START.value, job_name=run.job_name))
        assert w.get_run_by_id(run.run_id).status == DagsterRunStatus.STARTED
        rep = compact_now(w)
        assert rep.waiting_status == 1 and rep.compacted == len(run_ids) - 1
        with pytest.raises(ValueError):
            compact_event_log(el, w.run_storage, min_age_seconds=5)


# ---- crashes ----------------------------------------------------------------------------


class Crash(Exception):
    pass


def crash_after(store, n_deletes: int):
    """Make the store's deletes fail after ``n_deletes`` succeeded (a compactor dying)."""
    real, count = store.delete, [0]

    def delete(key):
        count[0] += 1
        if count[0] > n_deletes:
            raise Crash(key)
        return real(key)

    store.delete = delete
    return lambda: setattr(store, "delete", real)


@pytest.mark.parametrize("n_deletes", [0, 3, 12])
def test_crash_mid_compaction_is_finished_next_pass(config, n_deletes):
    """0: crash right after the compacted write (every delete fails); 3 and 12: after some
    marker or segment deletes. Reads in between are unchanged; the next pass finishes."""
    with fresh(config) as w:
        run_ids = populate(w)
    with fresh(config) as r:
        before = snapshot(r.event_log_storage, run_ids)
    time.sleep(0.6)
    with fresh(config) as c:
        undo = crash_after(c.event_log_storage.store, n_deletes)
        rep = compact_now(c)
        undo()
        assert rep.errors and rep.compacted_written >= 1
    with fresh(config) as r:
        assert snapshot(r.event_log_storage, run_ids) == before
        assert any(len(v) > 1 for v in run_dir_objects(r).values())  # half done
    with fresh(config) as c:
        rep = compact_now(c)
        assert not rep.errors
        assert_compact(c)
        assert snapshot(c.event_log_storage, run_ids) == before


# ---- two compactors ---------------------------------------------------------------------


def test_two_compactors_same_view(config):
    with fresh(config) as w:
        run_ids = populate(w)
    with fresh(config) as r:
        before = snapshot(r.event_log_storage, run_ids)
    time.sleep(0.6)
    with fresh(config) as a, fresh(config) as b:
        out = []
        threads = [threading.Thread(target=lambda i=i: out.append(compact_now(i)))
                   for i in (a, b)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not any(r.errors for r in out)
        assert sum(r.compacted_written + r.compacted_existed for r in out) >= len(run_ids)
    with fresh(config) as r:
        assert_compact(r)
        assert snapshot(r.event_log_storage, run_ids) == before


def test_two_compactors_different_views(config):
    """X reads the run (compacted object + a late segment), stalls before writing; Y, which
    also sees a second late segment, compacts and deletes everything; X then writes its
    smaller object and deletes what is gone. Two overlapping compacted objects: readers merge
    them, and the next pass folds them into one."""
    with fresh(config) as w:
        run_id = dg.materialize([summary], instance=w).run_id
        w.event_log_storage.flush()
        time.sleep(0.6)
        compact_now(w)
        el = w.event_log_storage
        el.store_event(log_entry(run_id, "late 1"))
        el.flush()
    with fresh(config) as x, fresh(config) as y:
        xs = x.event_log_storage.store
        real_write = xs.write
        go = threading.Event()

        def stalled_write(key, data, if_generation_match=None, metadata=None):
            if is_compacted(key):
                go.wait(30)
            return real_write(key, data, if_generation_match, metadata)

        xs.write = stalled_write
        out = {}
        tx = threading.Thread(target=lambda: out.setdefault("x", compact_now(x)))
        tx.start()
        time.sleep(1.0)  # X has listed and read, and waits to write
        y.event_log_storage.store_event(log_entry(run_id, "late 2"))
        y.event_log_storage.flush()
        out["y"] = compact_now(y)
        go.set()
        tx.join()
        time.sleep(1.6)  # past the settle window by the server clock's lower bound
        xs.write = real_write
        assert out["y"].compacted_written == 1 and out["x"].compacted_written == 1
    with fresh(config) as r:
        names = run_dir_objects(r)
        conts = [n for v in names.values() for n in v if is_compacted(n)]
        assert len(conts) == 2  # overlapping
        msgs = [x.user_message for x in r.event_log_storage.get_logs_for_run(run_id)]
        assert msgs.count("late 1") == 1 and msgs.count("late 2") == 1
        ids = [x.storage_id for x in r.event_log_storage.get_records_for_run(run_id).records]
        assert len(ids) == len(set(ids))
        rep = compact_now(r)
        # Y's object holds everything X's does: it stays, X's goes
        assert rep.compacted_replaced == 1 and rep.compacted_written == 0 and not rep.errors
        assert_compact(r)
        assert [x.user_message for x in r.event_log_storage.get_logs_for_run(run_id)] == msgs


# ---- late events and deletes ------------------------------------------------------------


def test_late_events_after_compaction(config):
    with fresh(config) as w:
        run_ids = populate(w)
        time.sleep(0.6)
        compact_now(w)
        el = w.event_log_storage
        for i in range(5):
            el.store_event(log_entry(run_ids[0], f"after {i}"))
        el.flush()
    with fresh(config) as r:
        before = snapshot(r.event_log_storage, run_ids)
        msgs = [x.user_message for x in r.event_log_storage.get_logs_for_run(run_ids[0])]
        assert msgs[-5:] == [f"after {i}" for i in range(5)]
        d = [v for k, v in run_dir_objects(r).items() if k.endswith(run_ids[0])][0]
        assert len(d) > 1  # the compacted object and the late segments side by side
        time.sleep(0.6)
        rep = compact_now(r)
        assert rep.compacted == 1 and rep.compacted_replaced == 1
    with fresh(config) as r:
        assert_compact(r)
        assert snapshot(r.event_log_storage, run_ids) == before


def test_delete_after_compaction(config):
    with fresh(config) as w:
        run_ids = populate(w)
        time.sleep(0.6)
        compact_now(w)
        keep = run_ids[1:]
        w.delete_run(run_ids[0])
        assert w.event_log_storage.get_logs_for_run(run_ids[0]) == []
        assert not any(k.endswith(run_ids[0]) for k in run_dir_objects(w))
        # an uncompacted run: its segments and their markers go
        run = dg.materialize([summary], instance=w).run_id
        w.event_log_storage.flush()
        assert objects(w, GENS_PREFIX)
        w.delete_run(run)
        assert objects(w, GENS_PREFIX) == []
        assert not any(k.endswith(run) for k in run_dir_objects(w))
    with fresh(config) as r:
        assert r.event_log_storage.get_logs_for_run(run_ids[0]) == []
        assert {x.dagster_run.run_id for x in r.get_run_records()} == set(keep)
        r.event_log_storage.wipe()
        assert objects(r, "events/") == [] and objects(r, GENS_PREFIX) == []


# ---- tails across a compaction (in-memory bucket: generations can be forced) -------------


def mem_compact(store_or_el, **kw):
    el = store_or_el if hasattr(store_or_el, "_raw_segments") else log_for(store_or_el)
    return compact_event_log(el, None, min_age_seconds=0, require_terminal=False,
                             _allow_young=True, **kw)


def test_tail_returned_none_some_all():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    for m in ("e1", "e3", "e4"):
        w.store_event(entry(run, m))
    none = log_for(store, settle_seconds=0)
    all_ = log_for(store, settle_seconds=0)
    some = log_for(store, settle_seconds=0)
    got, cur_all = tail(all_, run, -1)
    assert got == ["e1", "e3", "e4"]
    got, cur_some = tail(some, run, -1)
    # e2 committed between e1 and e3 but became visible only now: "some" has not returned it
    plant(store, w, run, entry(run, "e2"), gen_of(store, "e1") + 1)
    time.sleep(0.01)
    rep = mem_compact(store)
    assert rep.compacted == 1 and rep.segments_replaced == 4
    assert len(store.segments()) == 1
    assert tail(none, run, -1)[0] == ["e1", "e2", "e3", "e4"]
    got, cur = tail(all_, run, cur_all)
    assert got == ["e2"] and cur == cur_all  # the late one, once
    assert tail(some, run, cur_some)[0] == ["e2"]
    assert tail(some, run, cur_some)[0] == []
    w.store_event(entry(run, "e5"))
    for r_, c in ((none, cur_all), (all_, cur_all), (some, cur_some)):
        assert tail(r_, run, c)[0] == ["e5"]


def test_tail_half_way_through_a_compaction():
    """A tail that read part of the run with a limit, a compaction, then the rest."""
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    for i in range(6):
        w.store_event(entry(run, f"e{i}"))
    r = log_for(store, settle_seconds=0)
    conn = r.get_records_for_run(run, EventLogCursor.from_storage_id(-1).to_string(), limit=3)
    assert [x.event_log_entry.user_message for x in conn.records] == ["e0", "e1", "e2"]
    mem_compact(store)
    conn = r.get_records_for_run(run, conn.cursor)
    assert [x.event_log_entry.user_message for x in conn.records] == ["e3", "e4", "e5"]
    assert r.late_segments_detected == 0


def test_global_tail_across_compaction():
    store = MemStore()
    w = log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    w.store_event(entry(run_a, "a1"))
    w.store_event(entry(run_b, "b1"))
    w.store_event(entry(run_a, "a3"))
    reader = log_for(store, settle_seconds=0)
    out = reader.get_logs_for_all_runs_by_log_id(after_cursor=-1)
    cur = max(out)
    plant(store, w, run_a, entry(run_a, "a2"), gen_of(store, "a1") + 1)
    time.sleep(0.01)
    mem_compact(store)
    assert reader.get_logs_for_all_runs_by_log_id(after_cursor=cur) == {}  # held, as before
    w.store_event(entry(run_b, "b2"))
    out = reader.get_logs_for_all_runs_by_log_id(after_cursor=cur)
    assert [e.user_message for e in out.values()] == ["a2", "b2"]
    assert reader.get_logs_for_all_runs_by_log_id(after_cursor=max(out)) == {}
    fresh_reader = log_for(store, settle_seconds=0)
    assert [e.user_message for e in fresh_reader.get_logs_for_all_runs_by_log_id(-1).values()] \
        == ["a1", "a2", "b1", "a3", "b2"]
    assert fresh_reader.get_maximum_record_id() == max(out)


def test_reader_lists_during_the_deletes():
    """A reader that listed the segments just before they were deleted reads again and finds
    the compacted object (it sorts after them)."""
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    for i in range(4):
        w.store_event(entry(run, f"e{i}"))
    r = log_for(store)
    real_list = store.list
    hit = []

    def list_then_compact(prefix, start_offset=None, end_offset=None):
        items = list(real_list(prefix, start_offset, end_offset))
        if prefix.startswith("events/") and not hit:
            hit.append(1)
            store.list = real_list
            mem_compact(store)  # deletes everything the reader just listed
        return iter(items)

    store.list = list_then_compact
    assert [x.event_log_entry.user_message for x in r.get_records_for_run(run).records] == [
        f"e{i}" for i in range(4)]
    assert r.relists == 1


def test_collision_marker_kept_while_a_rival_exists():
    """A loser that nobody repaired yet (its run is not compacted) still meets the winner's
    marker after the winner's run is compacted, so readers keep ignoring it."""
    from test_claims import _plant_loser, seg_key_of

    store = MemStore()
    w = log_for(store)
    run_a, run_b = str(uuid.uuid4()), str(uuid.uuid4())
    w.store_event(entry(run_b, "winner"))
    winner = seg_key_of(store, "winner")
    g = store.objects[winner][1]
    _plant_loser(store, w, run_a, "orphan", owner=winner, gen=g)
    time.sleep(0.1)
    el = log_for(store)
    compact_event_log(el, None, min_age_seconds=0, require_terminal=True, _allow_young=True)
    # run_b is not known to run storage: nothing compacted; compact run_b's dir alone
    from dagster_gcs_storage.compaction import CompactionReport, _Pass

    p = _Pass(el=el, rep=CompactionReport(), cutoff=10**18, settled=10**18, dry_run=False,
              t=time.monotonic())
    for o in el._raw_segments("events/"):
        p.holders[o.generation].add(o.key)
    d = winner.rsplit("/", 1)[0] + "/"
    p.compact_dir(d, el._raw_segments(d), True)
    assert p.rep.markers_kept == 1
    r = log_for(store)
    assert [e.entry.user_message for e in r._all_events()] == ["winner"]
    assert r.get_records_for_run(run_a).records == []


# ---- who runs it ------------------------------------------------------------------------


def test_cli_compacts_and_exits(config, capsys):
    from dagster_gcs_storage.__main__ import main

    with fresh(config) as w:
        run_ids = populate(w)
    time.sleep(0.6)
    args = ["compact", "--bucket", config["bucket"], "--prefix", config["prefix"]]
    with pytest.raises(SystemExit):
        main([*args, "--min-age-seconds", "5"])  # below the claim deadline: refused
    assert main([*args, "--min-age-seconds", "30", "--dry-run"]) == 0
    rep = json.loads(capsys.readouterr().out)
    # runs younger than 30 s wait; on a slow host the first ones may already be old enough
    assert rep["dry_run"] and rep["waiting_young"] + rep["compacted"] == len(run_ids)
    assert rep["compacted_written"] == 0
    with fresh(config) as r:
        el = r.event_log_storage
        before = objects(r)
        rep = compact_event_log(el, r.run_storage, min_age_seconds=0, dry_run=True,
                                _allow_young=True)
        assert rep.compacted == len(run_ids) and rep.compacted_written == 0
        assert objects(r) == before  # a dry run changes nothing


def test_opportunistic_pass_runs_once_per_interval():
    from dagster_gcs_storage.compaction import GATE_KEY, Opportunist

    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "e1"))
    a = Opportunist(log_for(store), None, interval_seconds=3600, min_age_seconds=30)
    b = Opportunist(log_for(store), None, interval_seconds=3600, min_age_seconds=30)
    a.poke()
    deadline = time.time() + 5
    while a.passes == 0 and time.time() < deadline:
        time.sleep(0.01)
    assert a.passes == 1 and GATE_KEY in store.objects
    a.poke()  # within its interval: nothing
    b.poke()  # another process: the gate object is younger than the interval
    time.sleep(0.3)
    assert (a.passes, b.passes) == (1, 0)
