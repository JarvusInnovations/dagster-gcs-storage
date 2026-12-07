"""The one-time freshness cleanup (purge.py): it deletes only ``_runless`` objects whose every
event is a FRESHNESS_STATE_CHANGE, with their claim markers; it keeps any object holding another
event, anything young and anything with a run; a dry run changes nothing. In-memory bucket of
test_claims (layout v2); the CLI against the test bucket."""

from __future__ import annotations

import json
import logging
import time

import dagster as dg
import pytest
from dagster._core.definitions.freshness import FreshnessState
from dagster._core.event_api import EventRecordsFilter
from dagster._core.events import AssetObservationData, DagsterEvent, DagsterEventType
from dagster._core.events.log import EventLogEntry
from test_claims import MemStore, entry, log_for
from test_freshness import freshness_entry

from dagster_gcs_storage.compaction import compact_event_log
from dagster_gcs_storage.event_log_v2 import GENS_PREFIX, is_compacted
from dagster_gcs_storage.purge import purge_freshness_events

A, B = dg.AssetKey("a"), dg.AssetKey("b")


def runless_observation(key: dg.AssetKey) -> EventLogEntry:
    """An asset observation reported without a run (``report_runless_asset_event``)."""
    de = DagsterEvent(
        event_type_value=DagsterEventType.ASSET_OBSERVATION.value,
        job_name="__RUNLESS__",
        event_specific_data=AssetObservationData(dg.AssetObservation(asset_key=key)),
    )
    return EventLogEntry(error_info=None, level=logging.INFO, user_message="", run_id="",
                         timestamp=time.time(), step_key=None, job_name="__RUNLESS__",
                         dagster_event=de)


def aged(el, seconds: float = 3600.0):
    """Make every object look ``seconds`` old to the purge's age gate."""
    el._server_now = lambda t: time.time() + seconds
    return el


def objects(store: MemStore) -> dict[str, int]:
    return {k: v[1] for k, v in store.objects.items()}


def runless(store: MemStore) -> list[str]:
    return sorted(k for k in store.segments() if "/_runless/" in k)


def markers(store: MemStore) -> set[str]:
    return {k for k in store.objects if k.startswith(GENS_PREFIX)}


@pytest.fixture
def store():
    return MemStore()


def populate(store: MemStore):
    """Freshness-only segments, one mixed no-run segment, and a run's segment."""
    w = log_for(store)
    for state in (FreshnessState.PASS, FreshnessState.WARN, FreshnessState.FAIL):
        w.store_event(freshness_entry(A, state))
        w.store_event(freshness_entry(B, state))
    w.store_event_batch([freshness_entry(A, FreshnessState.PASS), runless_observation(B)])
    w.store_event(entry("run-1", "a log line in a run"))
    w.flush(final=True)
    return w


def test_dry_run_counts_and_changes_nothing(store):
    populate(store)
    before = objects(store)
    rep = purge_freshness_events(aged(log_for(store)))
    assert rep.dry_run
    assert rep.scanned == 7 and rep.segments == 6 and rep.compacted == 0 and rep.events == 6
    assert rep.kept == 1 and rep.kept_types == {"FRESHNESS_STATE_CHANGE": 1, "ASSET_OBSERVATION": 1}
    assert objects(store) == before


def test_delete_removes_only_freshness_only_segments_and_their_markers(store):
    populate(store)
    reader = log_for(store)
    observations = reader.get_event_records(
        EventRecordsFilter(event_type=DagsterEventType.ASSET_OBSERVATION)
    )
    run_events = reader.get_logs_for_run("run-1")
    before_markers = markers(store)
    rep = purge_freshness_events(aged(log_for(store)), delete=True)
    assert rep.segments == 6 and rep.kept == 1
    left = runless(store)
    assert len(left) == 1  # the mixed segment
    assert len(before_markers - markers(store)) == 6  # the deleted segments' markers
    after = log_for(store)
    # Every other event reads back the same; the only freshness event left is the mixed one.
    assert after.get_event_records(
        EventRecordsFilter(event_type=DagsterEventType.ASSET_OBSERVATION)
    ) == observations
    assert [e.user_message for e in after.get_logs_for_run("run-1")] == [
        e.user_message for e in run_events
    ]
    assert len(after.get_event_records(
        EventRecordsFilter(event_type=DagsterEventType.FRESHNESS_STATE_CHANGE)
    )) == 1
    # The freshness state lives in the latest documents and survives the purge.
    states = after.get_freshness_state_records([A, B])
    assert states[A].freshness_state == FreshnessState.PASS
    assert states[B].freshness_state == FreshnessState.FAIL


def test_young_objects_are_left_alone(store):
    populate(store)
    before = objects(store)
    rep = purge_freshness_events(log_for(store), delete=True)  # nothing is 600 s old yet
    assert rep.young == 7 and rep.segments == 0
    assert objects(store) == before
    with pytest.raises(ValueError):
        purge_freshness_events(log_for(store), min_age_seconds=5)


def test_compacted_objects(store):
    """A compacted no-run object is deleted only when every event in it is a freshness change."""
    w = log_for(store)
    for state in (FreshnessState.PASS, FreshnessState.WARN):
        w.store_event(freshness_entry(A, state))
    w.flush(final=True)
    compact_event_log(w, None, min_age_seconds=0, _allow_young=True)
    only_freshness = [k for k in runless(store) if is_compacted(k)]
    assert len(only_freshness) == 1

    rep = purge_freshness_events(aged(log_for(store)), delete=True)
    assert rep.compacted == 1 and rep.events == 2
    assert runless(store) == []

    w = log_for(store)
    w.store_event(freshness_entry(A, FreshnessState.FAIL))
    w.store_event(runless_observation(B))
    w.flush(final=True)
    compact_event_log(w, None, min_age_seconds=0, _allow_young=True)
    mixed = [k for k in runless(store) if is_compacted(k)]
    assert len(mixed) == 1
    rep = purge_freshness_events(aged(log_for(store)), delete=True)
    assert rep.compacted == 0 and rep.kept == 1
    assert [k for k in runless(store) if is_compacted(k)] == mixed


def test_cli_dry_run_by_default(storage_config, capsys):
    from dagster_gcs_storage.__main__ import main
    from dagster_gcs_storage.storage import GCSDagsterStorage

    if storage_config.get("layout") == "v1":
        pytest.skip("purge-freshness is for layout v2")
    s = GCSDagsterStorage(bucket=storage_config["bucket"], prefix=storage_config["prefix"])
    try:
        s.event_log_storage.store_event(freshness_entry(A, FreshnessState.PASS))
        s.event_log_storage.flush(final=True)
    finally:
        s.dispose()
    args = ["purge-freshness", "--bucket", storage_config["bucket"],
            "--prefix", storage_config["prefix"]]
    with pytest.raises(SystemExit):
        main([*args, "--min-age-seconds", "5"])  # below the claim deadline: refused
    assert main(args) == 0
    rep = json.loads(capsys.readouterr().out)
    assert rep["dry_run"] and rep["scanned"] == 1 and rep["young"] == 1
