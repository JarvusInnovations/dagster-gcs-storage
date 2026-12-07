"""Freshness state: the FreshnessDaemon reads ``get_freshness_state_records`` every iteration and
stores a FRESHNESS_STATE_CHANGE event for every asset whose state differs from the record (or
has no record). The storage must hand back the state of the latest such event, or the daemon
stores one event per asset per iteration for as long as it runs.

The daemon tests run Dagster's own FreshnessDaemon iteration against the storage on the test
bucket (emulator or real GCS, either layout); the latest-document tests use the in-memory bucket
of test_claims."""

from __future__ import annotations

import json
import logging
import time
from datetime import timedelta

import dagster as dg
import pytest
from dagster._core.definitions.freshness import (
    FreshnessPolicy,
    FreshnessState,
    FreshnessStateChange,
    FreshnessStateRecord,
)
from dagster._core.event_api import EventRecordsFilter
from dagster._core.events import DagsterEvent, DagsterEventType
from dagster._core.events.log import EventLogEntry
from dagster._core.remote_origin import InProcessCodeLocationOrigin
from dagster._core.test_utils import InProcessTestWorkspaceLoadTarget
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin
from dagster._core.workspace.context import WorkspaceProcessContext
from dagster._daemon.freshness import FreshnessDaemon
from test_claims import MemStore, log_for
from test_upstream_run_storage import gcs_instance

from dagster_gcs_storage.event_log_v2 import FRESHNESS_SLOT, latest_key

FRESHNESS = DagsterEventType.FRESHNESS_STATE_CHANGE

# ---- definitions the daemon evaluates ----------------------------------------------------


@dg.asset
def no_policy() -> int:
    return 1


@dg.asset(freshness_policy=FreshnessPolicy.time_window(fail_window=timedelta(hours=1)))
def hourly() -> int:
    return 1


@dg.asset(freshness_policy=FreshnessPolicy.time_window(fail_window=timedelta(hours=1)))
def never_materialized() -> int:
    return 1


defs = dg.Definitions(assets=[no_policy, hourly, never_materialized])


def workspace(instance) -> WorkspaceProcessContext:
    origin = InProcessCodeLocationOrigin(
        LoadableTargetOrigin(python_file=__file__, attribute="defs"),
        location_name="freshness_test",
    )
    return WorkspaceProcessContext(instance, InProcessTestWorkspaceLoadTarget(origin))


def daemon_pass(context: WorkspaceProcessContext) -> None:
    """One FreshnessDaemon iteration, as ``dagster-daemon run`` runs it every 30 seconds."""
    for _ in FreshnessDaemon().run_iteration(context):
        pass


def flush(instance) -> None:
    """Write layout v2's event buffer (layout v1 writes every event at once)."""
    getattr(instance.event_log_storage, "flush", lambda: None)()


def changes(instance) -> list[EventLogEntry]:
    records = instance.event_log_storage.get_event_records(
        EventRecordsFilter(event_type=FRESHNESS), ascending=True
    )
    return [r.event_log_entry for r in records]


def states(instance) -> dict[str, FreshnessState]:
    keys = [no_policy.key, hourly.key, never_materialized.key]
    records = instance.get_freshness_state_records(keys)
    return {k.to_user_string(): r.freshness_state for k, r in records.items()}


# ---- the daemon --------------------------------------------------------------------------


def test_unchanged_state_stores_no_event(storage_config):
    with gcs_instance(storage_config) as instance:
        dg.materialize([hourly], instance=instance)
        with workspace(instance) as context:
            daemon_pass(context)
            first = changes(instance)
            assert {e.dagster_event.asset_key for e in first} == {
                no_policy.key, hourly.key, never_materialized.key,
            }
            assert states(instance) == {
                "no_policy": FreshnessState.NOT_APPLICABLE,
                "hourly": FreshnessState.PASS,
                "never_materialized": FreshnessState.UNKNOWN,
            }

            daemon_pass(context)
            daemon_pass(context)
            assert len(changes(instance)) == len(first)  # no state changed: no new event

            # A state that does change stores exactly one event, for that asset only.
            dg.materialize([never_materialized], instance=instance)
            daemon_pass(context)
            after = changes(instance)
            assert len(after) == len(first) + 1
            last = after[-1].dagster_event.event_specific_data
            assert last.key == never_materialized.key
            assert last.previous_state == FreshnessState.UNKNOWN
            assert last.new_state == FreshnessState.PASS
        flush(instance)


def test_state_survives_a_daemon_restart(storage_config):
    """The record is read from the bucket, not this process's memory: a daemon that starts
    again (a new instance, as after a scale to zero) stores nothing for unchanged states."""
    with gcs_instance(storage_config) as instance:
        dg.materialize([hourly], instance=instance)
        with workspace(instance) as context:
            daemon_pass(context)
        stored = len(changes(instance))
        assert stored == 3
        flush(instance)
    with gcs_instance(storage_config) as instance:
        with workspace(instance) as context:
            daemon_pass(context)
        assert len(changes(instance)) == stored


def test_records_match_the_sql_storages(storage_config):
    """What the SQL storages return: ``FreshnessStateRecord.from_event_log_entry`` of the asset's
    latest FRESHNESS_STATE_CHANGE (the daemon compares ``freshness_state``, GraphQL reads
    ``updated_at``)."""
    with gcs_instance(storage_config) as instance:
        with workspace(instance) as context:
            daemon_pass(context)
        latest = {e.dagster_event.asset_key: e for e in changes(instance)}
        records = instance.get_freshness_state_records(list(latest))
        assert records == {
            k: FreshnessStateRecord.from_event_log_entry(e) for k, e in latest.items()
        }
        assert all(r.updated_at.tzinfo is not None for r in records.values())
        assert instance.get_freshness_state_records([dg.AssetKey("unknown")]) == {}
        flush(instance)


def test_wipe_clears_the_record(storage_config):
    with gcs_instance(storage_config) as instance:
        with workspace(instance) as context:
            daemon_pass(context)
        flush(instance)
        assert hourly.key in instance.get_freshness_state_records([hourly.key])
        instance.wipe_assets([hourly.key])
        assert instance.get_freshness_state_records([hourly.key]) == {}


# ---- the latest document (layout v2) -----------------------------------------------------


def freshness_entry(key: dg.AssetKey, new: FreshnessState) -> EventLogEntry:
    ts = time.time()
    ev = DagsterEvent(
        event_type_value=FRESHNESS.value,
        job_name="__RUNLESS__",
        event_specific_data=FreshnessStateChange(
            key=key, previous_state=FreshnessState.UNKNOWN, new_state=new,
            state_change_timestamp=ts,
        ),
    )
    return EventLogEntry(error_info=None, level=logging.INFO, user_message="", run_id="",
                         timestamp=ts, step_key=None, job_name="__RUNLESS__", dagster_event=ev)


@pytest.fixture
def store():
    return MemStore()


def test_document_without_freshness_reads_as_no_record(store):
    """A latest document written before freshness state was recorded has no ``fresh`` entry;
    it reads as no record, with no error and no migration."""
    key = dg.AssetKey(["old"])
    old_doc = {
        "key": key.to_string(), "wiped_at": None, "first": 5000, "last_run": None, "top": {},
        "parts": {"mat": {}, "obs": {}, "planned": {}, "failed": {}},
    }
    store.write(latest_key(key), json.dumps(old_doc).encode(), 0,
                {"dgs": json.dumps({"exists": 0})})
    log = log_for(store)
    assert log.get_freshness_state_records([key]) == {}

    log.store_event(freshness_entry(key, FreshnessState.WARN))
    log.flush(final=True)
    reader = log_for(store)
    assert reader.get_freshness_state_records([key])[key].freshness_state == FreshnessState.WARN
    doc = json.loads(store.read(latest_key(key))[0])
    assert doc["first"] == 5000 and set(doc["top"]) == {FRESHNESS_SLOT}


def test_latest_change_wins_and_does_not_make_the_asset_exist(store):
    key = dg.AssetKey(["a"])
    log = log_for(store)
    for state in (FreshnessState.PASS, FreshnessState.WARN, FreshnessState.FAIL):
        log.store_event(freshness_entry(key, state))
    log.flush(final=True)
    reader = log_for(store)
    assert reader.get_freshness_state_records([key])[key].freshness_state == FreshnessState.FAIL
    # Freshness state alone is not a materialization, observation or plan.
    assert reader.all_asset_keys() == []
    assert not reader.has_asset_key(key)
