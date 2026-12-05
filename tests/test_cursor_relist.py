"""Cursor reads that stay correct when a segment becomes visible after the cursor passed it
(layout v2), against the in-memory bucket of test_claims."""

from __future__ import annotations

import json
import logging
import time
import uuid

from dagster import DagsterEvent, DagsterEventType
from dagster._core.event_api import EventLogCursor, EventRecordsFilter
from dagster._core.events import EngineEventData
from dagster._core.events.log import EventLogEntry
from dagster._serdes import serialize_value
from test_claims import MemStore, entry, log_for

from dagster_gcs_storage.event_log_v2 import marker_key


def engine_entry(run_id: str, msg: str) -> EventLogEntry:
    ev = DagsterEvent(
        event_type_value=DagsterEventType.ENGINE_EVENT.value, job_name="j", message=msg,
        event_specific_data=EngineEventData(),
    )
    return EventLogEntry(error_info=None, level=logging.INFO, user_message=msg, run_id=run_id,
                         timestamp=time.time(), step_key=None, job_name="j", dagster_event=ev)


def plant(store: MemStore, writer, run_id: str, e: EventLogEntry, gen: int) -> str:
    """A claimed segment with generation ``gen`` that becomes visible only now: a write that
    committed long before it could be listed."""
    date = writer._date_for_write(run_id)
    key = f"events/{date}/{run_id}/late-{uuid.uuid4().hex[:6]}-00000001.jsonl"
    store.force = {key: gen}
    store.write(key, (serialize_value(e) + "\n").encode(), 0, {"dgs": json.dumps({"n": 1})})
    store.write(marker_key(gen), key.encode(), 0, {"dgs": json.dumps({"seg": key})})
    return key


def gen_of(store: MemStore, msg: str) -> int:
    return next(g for k, (d, g, _) in store.segments().items() if f'"{msg}"' in d.decode())


def tail(reader, run_id, cursor):
    conn = reader.get_records_for_run(run_id, EventLogCursor.from_storage_id(cursor).to_string())
    return ([r.event_log_entry.user_message for r in conn.records],
            EventLogCursor.parse(conn.cursor).storage_id())


def test_run_tail_returns_a_late_segment_once():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "e1"))
    w.store_event(entry(run, "e3"))
    reader = log_for(store, settle_seconds=0)  # no window: only the relist can save it
    got, cur = tail(reader, run, -1)
    assert got == ["e1", "e3"]
    plant(store, w, run, entry(run, "e2"), gen_of(store, "e1") + 1)
    got, cur2 = tail(reader, run, cur)
    assert got == ["e2"] and cur2 == cur  # late, cursor not moved back
    assert reader.late_segments_detected == 1
    w.store_event(entry(run, "e4"))
    assert tail(reader, run, cur2)[0] == ["e4"]
    # a fresh reader with only the integer cursor: nothing below it comes back
    fresh = log_for(store, settle_seconds=0)
    assert tail(fresh, run, cur)[0] == ["e4"]


def test_log_mode_only_logs():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "e1"))
    w.store_event(entry(run, "e3"))
    reader = log_for(store, settle_seconds=0, late_segments="log")
    _, cur = tail(reader, run, -1)
    plant(store, w, run, entry(run, "e2"), gen_of(store, "e1") + 1)
    assert tail(reader, run, cur)[0] == []
    assert reader.late_segments_detected == 1
    assert tail(reader, run, cur)[0] == []
    assert reader.late_segments_detected == 1  # reported once


def test_beyond_the_stretch_is_not_returned():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "e1"))
    time.sleep(0.05)
    w.store_event(entry(run, "e3"))
    reader = log_for(store, settle_seconds=0, relist_seconds=0.01)
    _, cur = tail(reader, run, -1)
    plant(store, w, run, entry(run, "e2"), gen_of(store, "e1") + 1)  # 50 ms below: too deep
    assert tail(reader, run, cur)[0] == []


def test_global_logs_hold_late_events_until_the_cursor_moves():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(entry(run, "e1"))
    w.store_event(entry(run, "e3"))
    reader = log_for(store, settle_seconds=0)
    out = reader.get_logs_for_all_runs_by_log_id(after_cursor=-1)
    cur = max(out)
    plant(store, w, run, entry(run, "e2"), gen_of(store, "e1") + 1)
    assert reader.get_logs_for_all_runs_by_log_id(after_cursor=cur) == {}  # held
    w.store_event(entry(run, "e4"))
    out = reader.get_logs_for_all_runs_by_log_id(after_cursor=cur)
    assert [e.user_message for e in out.values()] == ["e2", "e4"]  # late first
    assert max(out) > cur
    assert reader.get_logs_for_all_runs_by_log_id(after_cursor=max(out)) == {}


def test_event_records_ascending_puts_late_first():
    store = MemStore()
    w = log_for(store)
    run = str(uuid.uuid4())
    w.store_event(engine_entry(run, "e1"))
    w.store_event(engine_entry(run, "e3"))
    w.flush()
    reader = log_for(store, settle_seconds=0)
    f = EventRecordsFilter(event_type=DagsterEventType.ENGINE_EVENT, after_cursor=-1)
    recs = reader.get_event_records(f, ascending=True)
    cur = recs[-1].storage_id
    plant(store, w, run, engine_entry(run, "e2"), gen_of(store, "e1") + 1)
    w.store_event(engine_entry(run, "e4"))
    w.flush()
    f = EventRecordsFilter(event_type=DagsterEventType.ENGINE_EVENT, after_cursor=cur)
    recs = reader.get_event_records(f, ascending=True)
    assert [r.event_log_entry.user_message for r in recs] == ["e2", "e4"]
    assert recs[-1].storage_id == max(r.storage_id for r in recs)
    # other filters keep their own state: a different event type has not seen e2
    f2 = EventRecordsFilter(event_type=DagsterEventType.RUN_SUCCESS, after_cursor=cur)
    assert reader.get_event_records(f2, ascending=True) == []
