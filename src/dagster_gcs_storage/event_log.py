"""Event log storage: events appended as immutable objects under events/<run_id>/.

Layout under the configured prefix:

    events/<run dir>/<first storage_id, 20 digits>.json
        one object per store_event call or per store_event_batch call:
        {"events": [[storage_id, serialized EventLogEntry], ...]}
        <run dir> is the run id, or "_runless" for events with no run.
    meta/event_id_counter     block allocator counter (event_id_scheme "block")
    meta/run_ordinals/<run>   run ordinals for runs not in run storage (scheme "runseq")
    assets/wipes/<quoted key> {"last_wipe_timestamp": float} tombstone per wiped asset

Every query lists and reads, then filters in memory. Objects never change once written, so
parsed objects are cached per key and only new keys are read on later calls.
"""

from __future__ import annotations

import json
import threading
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from urllib.parse import quote, unquote

from dagster._core.assets import AssetDetails
from dagster._core.definitions.asset_key import AssetKey
from dagster._core.definitions.freshness import FreshnessStateRecord
from dagster._core.event_api import (
    AssetRecordsFilter,
    EventLogCursor,
    EventLogRecord,
    EventRecordsFilter,
    EventRecordsResult,
    RunShardedEventsCursor,
    RunStatusChangeRecordsFilter,
)
from dagster._core.events import (
    ASSET_EVENTS,
    EVENT_TYPE_TO_PIPELINE_RUN_STATUS,
    DagsterEventType,
)
from dagster._core.events.log import EventLogEntry
from dagster._core.storage.event_log.base import (
    AssetEntry,
    AssetRecord,
    EventLogConnection,
    EventLogStorage,
    PlannedMaterializationInfo,
)
from dagster._serdes import deserialize_value, serialize_value
from dagster._utils.concurrency import ConcurrencyKeyInfo

from dagster_gcs_storage._stubs import stub
from dagster_gcs_storage.asset_checks import AssetCheckReadsMixin
from dagster_gcs_storage.bucket import BucketStore, PreconditionFailed
from dagster_gcs_storage.ids import (
    BlockIdAllocator,
    EventIdAllocator,
    RunSeqIdAllocator,
    TimeIdAllocator,
)
from dagster_gcs_storage.status_cache import STATUS_PREFIX, StatusCacheMixin

EVENTS_PREFIX = "events/"
RUNLESS_DIR = "_runless"
WIPES_PREFIX = "assets/wipes/"
EXISTENCE_EVENTS = {
    DagsterEventType.ASSET_MATERIALIZATION,
    DagsterEventType.ASSET_MATERIALIZATION_PLANNED,
    DagsterEventType.ASSET_OBSERVATION,
}


def _run_dir(run_id: str) -> str:
    return f"{EVENTS_PREFIX}{run_id or RUNLESS_DIR}/"


def _cursor_id(c) -> int | None:
    if c is None:
        return None
    return c.id if isinstance(c, RunShardedEventsCursor) else c


class _Ev:
    """One stored event with the fields queries filter on."""

    __slots__ = ("asset_key", "entry", "event_type", "partition", "run_id", "storage_id")

    def __init__(self, storage_id: int, entry: EventLogEntry) -> None:
        self.storage_id = storage_id
        self.entry = entry
        self.run_id = entry.run_id
        de = entry.dagster_event
        self.event_type = de.event_type if de else None
        self.asset_key = de.asset_key if de else None
        self.partition = de.partition if de else None

    def record(self) -> EventLogRecord:
        return EventLogRecord(storage_id=self.storage_id, event_log_entry=self.entry)


class GCSEventLogStorage(AssetCheckReadsMixin, StatusCacheMixin, EventLogStorage):
    """Event log over a BucketStore.

    Capability flags (documentation for operators; nothing in Dagster reads them):
    """

    SUPPORTS_DYNAMIC_PARTITIONS = False
    SUPPORTS_CONCURRENCY_LIMITS = False
    SUPPORTS_ASSET_CHECKS = True  # asset_checks.py

    def __init__(
        self,
        store: BucketStore,
        id_scheme: str = "time",
        block_size: int = 100,
        write_attempts: int = 5,
    ) -> None:
        self.store = store
        self.write_attempts = write_attempts
        self.id_conflicts = 0
        self.id_scheme = id_scheme
        self.allocator = self._make_allocator(id_scheme, block_size)
        self._cache: dict[str, list[_Ev]] = {}
        self._cache_lock = threading.Lock()
        self._watchers: dict[str, dict] = {}
        super().__init__()

    def _make_allocator(self, scheme: str, block_size: int) -> EventIdAllocator:
        if scheme == "block":
            return BlockIdAllocator(self.store, block_size=block_size)
        if scheme == "time":
            return TimeIdAllocator()
        if scheme == "runseq":
            return RunSeqIdAllocator(self.store, self._run_ordinal, self._max_stored_id)
        raise ValueError(f"unknown event_id_scheme {scheme!r}")

    def _run_ordinal(self, run_id: str) -> int | None:
        from dagster_gcs_storage.runs import _run_key, _RunRow

        got = self.store.read(_run_key(run_id))
        return _RunRow.from_bytes(got[0]).storage_id if got else None

    def _max_stored_id(self, run_id: str) -> int | None:
        evs = self._run_events(run_id)
        return max((e.storage_id for e in evs), default=None)

    # ---- object scanning ----------------------------------------------------------------

    def _load(self, keys: list[str]) -> None:
        with self._cache_lock:
            missing = [k for k in keys if k not in self._cache]
        for key, val in self.store.read_many(missing).items():
            if val is None:
                continue
            body = json.loads(val[0])
            evs = [_Ev(sid, deserialize_value(s, EventLogEntry)) for sid, s in body["events"]]
            with self._cache_lock:
                self._cache[key] = evs

    def _scan(self, prefix: str) -> list[_Ev]:
        keys = [o.key for o in self.store.list(prefix) if o.key.endswith(".json")]
        self._load(keys)
        with self._cache_lock:
            out = [e for k in keys if k in self._cache for e in self._cache[k]]
        out.sort(key=lambda e: e.storage_id)
        return out

    def _run_events(self, run_id: str) -> list[_Ev]:
        return self._scan(_run_dir(run_id))

    def _all_events(self) -> list[_Ev]:
        return self._scan(EVENTS_PREFIX)

    def _wipe_timestamps(self) -> dict[AssetKey, float]:
        keys = [o.key for o in self.store.list(WIPES_PREFIX)]
        out = {}
        for key, val in self.store.read_many(keys).items():
            if val is not None:
                ak = AssetKey.from_db_string(unquote(key[len(WIPES_PREFIX) :]))
                if ak:
                    out[ak] = json.loads(val[0])["last_wipe_timestamp"]
        return out

    def _live_asset_events(self) -> list[_Ev]:
        """Asset events not hidden by an asset wipe, ascending by storage id."""
        wipes = self._wipe_timestamps()
        return [
            e
            for e in self._all_events()
            if e.asset_key is not None
            and not (e.asset_key in wipes and e.entry.timestamp <= wipes[e.asset_key])
        ]

    # ---- writes -------------------------------------------------------------------------

    def store_event(self, event: EventLogEntry) -> None:
        self.store_event_batch([event])

    def store_event_batch(self, events: Sequence[EventLogEntry]) -> None:
        by_run: dict[str, list[EventLogEntry]] = defaultdict(list)
        for e in events:
            by_run[e.run_id].append(e)
        for run_id, evs in by_run.items():
            for attempt in range(self.write_attempts):
                ids = self.allocator.allocate(run_id, len(evs))
                key = f"{_run_dir(run_id)}{ids[0]:020d}.json"
                body = {"events": [[i, serialize_value(e)] for i, e in zip(ids, evs)]}
                try:
                    self.store.write(key, json.dumps(body).encode(), if_generation_match=0)
                    break
                except PreconditionFailed:
                    # Another writer already used this id in this run. Create-only writes catch
                    # that; take fresh ids and try again.
                    self.id_conflicts += 1
                    if attempt == self.write_attempts - 1:
                        raise
                    self.allocator.on_conflict(run_id)
            with self._cache_lock:
                self._cache[key] = [_Ev(i, e) for i, e in zip(ids, evs)]

    def delete_events(self, run_id: str) -> None:
        prefix = _run_dir(run_id)
        self.store.delete_prefix(prefix)
        with self._cache_lock:
            for k in [k for k in self._cache if k.startswith(prefix)]:
                del self._cache[k]

    def wipe(self) -> None:
        self.store.delete_prefix(EVENTS_PREFIX)
        self.store.delete_prefix(WIPES_PREFIX)
        self.store.delete_prefix(STATUS_PREFIX)
        self._status_values().clear()
        self.store.delete_prefix("meta/run_ordinals/")
        self.store.delete("meta/event_id_counter")
        if self.allocator is not None:
            self.allocator.reset()
        with self._cache_lock:
            self._cache.clear()

    def wipe_asset(self, asset_key: AssetKey) -> None:
        from dagster._time import get_current_timestamp

        self.store.write(
            WIPES_PREFIX + quote(asset_key.to_string(), safe=""),
            json.dumps({"last_wipe_timestamp": get_current_timestamp()}).encode(),
        )
        self.wipe_asset_cached_status(asset_key)

    # ---- run-scoped reads ---------------------------------------------------------------

    def get_records_for_run(
        self, run_id, cursor=None, of_type=None, limit=None, ascending=True
    ) -> EventLogConnection:
        types = {of_type} if isinstance(of_type, DagsterEventType) else (set(of_type) if of_type else None)
        evs = self._run_events(run_id)
        if types:
            evs = [e for e in evs if e.event_type in types]
        if not ascending:
            evs = list(reversed(evs))
        if cursor is not None:
            c = EventLogCursor.parse(cursor)
            if c.is_offset_cursor():
                evs = evs[c.offset() :]
            elif c.is_id_cursor():
                sid = c.storage_id()
                evs = [e for e in evs if (e.storage_id > sid if ascending else e.storage_id < sid)]
        has_more = bool(limit and len(evs) > limit)
        if limit:
            evs = evs[:limit]
        if evs:
            next_cursor = EventLogCursor.from_storage_id(evs[-1].storage_id).to_string()
        elif cursor:
            next_cursor = cursor
        else:
            next_cursor = EventLogCursor.from_storage_id(-1).to_string()
        return EventLogConnection(
            records=[e.record() for e in evs], cursor=next_cursor, has_more=has_more
        )

    # ---- global reads -------------------------------------------------------------------

    def _filter(self, f: EventRecordsFilter) -> list[_Ev]:
        wipe_ts = self._wipe_timestamps().get(f.asset_key) if f.asset_key is not None else None
        after = self._cursor_value(_cursor_id(f.after_cursor))
        before = self._cursor_value(_cursor_id(f.before_cursor))
        ids = {self._cursor_value(i) for i in f.storage_ids} if f.storage_ids else None
        return self._match(f, self._filter_source(after), wipe_ts, after, before, ids)

    @staticmethod
    def _match(
        f: EventRecordsFilter,
        events: Sequence[_Ev],
        wipe_ts: float | None,
        after: int | None,
        before: int | None,
        ids: set[int] | None,
    ) -> list[_Ev]:
        """The events that match the filter, given its mapped cursors and id set."""
        parts = set(f.asset_partitions) if f.asset_partitions else None
        out = []
        for e in events:
            if e.event_type != f.event_type:
                continue
            if f.asset_key is not None and e.asset_key != f.asset_key:
                continue
            if parts is not None and e.partition not in parts:
                continue
            if wipe_ts is not None and e.entry.timestamp <= wipe_ts:
                continue
            if after is not None and not e.storage_id > after:
                continue
            if before is not None and not e.storage_id < before:
                continue
            if f.after_timestamp and not e.entry.timestamp > f.after_timestamp:
                continue
            if f.before_timestamp and not e.entry.timestamp < f.before_timestamp:
                continue
            if ids is not None and e.storage_id not in ids:
                continue
            out.append(e)
        return out

    def _filter_source(self, after: int | None) -> list[_Ev]:
        """Hook: the events ``_filter`` matches against, given its mapped after-cursor."""
        return self._all_events()

    def _cursor_value(self, storage_id: int | None) -> int | None:
        """Hook: map a storage id handed in by a caller (cursor, id filter) to a stored id."""
        return storage_id

    def get_event_records(self, event_records_filter, limit=None, ascending=False):
        evs = self._filter(event_records_filter)
        if not ascending:
            evs.reverse()
        if limit:
            evs = evs[:limit]
        return [e.record() for e in evs]

    def _result(self, f: EventRecordsFilter, limit: int, cursor, ascending: bool):
        records = self.get_event_records(f, limit=limit, ascending=ascending)
        if records:
            new_cursor = EventLogCursor.from_storage_id(records[-1].storage_id).to_string()
        elif cursor:
            new_cursor = cursor
        else:
            new_cursor = EventLogCursor.from_storage_id(-1).to_string()
        # >= rather than ==: layout v2 can return late records beyond the limit
        return EventRecordsResult(records, cursor=new_cursor, has_more=len(records) >= limit)

    def _asset_fetch(self, event_type, records_filter, limit, cursor, ascending):
        if isinstance(records_filter, AssetRecordsFilter):
            f = records_filter.to_event_records_filter(
                event_type=event_type, cursor=cursor, ascending=ascending
            )
        else:
            before, after = EventRecordsFilter.get_cursor_params(cursor, ascending)
            f = EventRecordsFilter(
                event_type=event_type,
                asset_key=records_filter,
                before_cursor=before,
                after_cursor=after,
            )
        return self._result(f, limit, cursor, ascending)

    def fetch_materializations(self, records_filter, limit, cursor=None, ascending=False):
        return self._asset_fetch(
            DagsterEventType.ASSET_MATERIALIZATION, records_filter, limit, cursor, ascending
        )

    def fetch_failed_materializations(self, records_filter, limit, cursor=None, ascending=False):
        return self._asset_fetch(
            DagsterEventType.ASSET_FAILED_TO_MATERIALIZE, records_filter, limit, cursor, ascending
        )

    def fetch_observations(self, records_filter, limit, cursor=None, ascending=False):
        return self._asset_fetch(
            DagsterEventType.ASSET_OBSERVATION, records_filter, limit, cursor, ascending
        )

    def fetch_run_status_changes(self, records_filter, limit, cursor=None, ascending=False):
        event_type = (
            records_filter
            if isinstance(records_filter, DagsterEventType)
            else records_filter.event_type
        )
        if event_type not in EVENT_TYPE_TO_PIPELINE_RUN_STATUS:
            raise ValueError(f"not a run status event type: {event_type}")
        if isinstance(records_filter, RunStatusChangeRecordsFilter):
            if records_filter.job_names:
                raise NotImplementedError("job name filter on run status changes")
            f = records_filter.to_event_records_filter_without_job_names(cursor, ascending)
        else:
            before, after = EventRecordsFilter.get_cursor_params(cursor, ascending)
            f = EventRecordsFilter(event_type, before_cursor=before, after_cursor=after)
        return self._result(f, limit, cursor, ascending)

    def get_logs_for_all_runs_by_log_id(self, after_cursor=-1, dagster_event_type=None, limit=None):
        types = (
            {dagster_event_type}
            if isinstance(dagster_event_type, DagsterEventType)
            else (set(dagster_event_type) if dagster_event_type else None)
        )
        out = {}
        for e in self._all_events():
            if e.storage_id <= after_cursor or (types and e.event_type not in types):
                continue
            out[e.storage_id] = e.entry
            if limit and len(out) >= limit:
                break
        return out

    def get_maximum_record_id(self) -> int | None:
        return max((e.storage_id for e in self._all_events()), default=None)

    # ---- assets (derived by scanning) ---------------------------------------------------

    def _asset_state(self) -> dict[AssetKey, dict]:
        state: dict[AssetKey, dict] = {}
        for e in self._live_asset_events():
            if e.event_type not in ASSET_EVENTS:
                continue
            s = state.setdefault(e.asset_key, {"first_id": e.storage_id, "exists": False})
            if e.event_type in EXISTENCE_EVENTS:
                s["exists"] = True
            if e.event_type == DagsterEventType.ASSET_MATERIALIZATION:
                s["last_mat"] = e
                s["last_run_id"] = e.run_id
            elif e.event_type == DagsterEventType.ASSET_MATERIALIZATION_PLANNED:
                s["last_planned"] = e
                s["last_run_id"] = e.run_id
            elif e.event_type == DagsterEventType.ASSET_OBSERVATION:
                s["last_obs"] = e
            elif e.event_type == DagsterEventType.ASSET_FAILED_TO_MATERIALIZE:
                s["last_failed"] = e
        return {k: v for k, v in state.items() if v["exists"]}

    def all_asset_keys(self) -> Sequence[AssetKey]:
        return sorted(self._asset_state(), key=lambda k: k.to_string())

    def has_asset_key(self, asset_key: AssetKey) -> bool:
        return asset_key in self._asset_state()

    def get_asset_records(self, asset_keys=None) -> Sequence[AssetRecord]:
        state = self._asset_state()
        wipes = self._wipe_timestamps()
        keys = sorted(state, key=lambda k: k.to_string()) if asset_keys is None else asset_keys
        statuses = self._cached_statuses(asset_keys)  # status_cache.py
        out = []
        for k in keys:
            s = state.get(k)
            if s is None:
                continue
            last_mat, last_obs = s.get("last_mat"), s.get("last_obs")
            planned, failed = s.get("last_planned"), s.get("last_failed")
            out.append(
                AssetRecord(
                    storage_id=s["first_id"],
                    asset_entry=AssetEntry(
                        asset_key=k,
                        last_materialization_record=last_mat.record() if last_mat else None,
                        last_run_id=s.get("last_run_id"),
                        asset_details=(
                            AssetDetails(last_wipe_timestamp=wipes[k]) if k in wipes else None
                        ),
                        cached_status=self._status_for(statuses, k),
                        last_observation_record=last_obs.record() if last_obs else None,
                        last_planned_materialization_storage_id=(
                            planned.storage_id if planned else None
                        ),
                        last_planned_materialization_run_id=planned.run_id if planned else None,
                        last_failed_to_materialize_record=failed.record() if failed else None,
                    ),
                )
            )
        return out

    def get_latest_materialization_events(
        self, asset_keys: Iterable[AssetKey]
    ) -> Mapping[AssetKey, EventLogEntry | None]:
        state = self._asset_state()
        return {
            k: state[k]["last_mat"].entry if "last_mat" in state[k] else None
            for k in asset_keys
            if k in state
        }

    def _indexed_tags(self, e: _Ev) -> dict[str, str]:
        de = e.entry.dagster_event
        if de is None:
            return {}
        if de.is_step_materialization:
            tags = de.step_materialization_data.materialization.tags or {}
        elif de.is_asset_observation:
            tags = de.asset_observation_data.asset_observation.tags or {}
        else:
            return {}
        keep = self.get_asset_tags_to_index(set(tags))
        return {k: v for k, v in tags.items() if k in keep}

    def get_event_tags_for_asset(self, asset_key, filter_tags=None, filter_event_id=None):
        out = []
        for e in self._live_asset_events():
            if e.asset_key != asset_key:
                continue
            if filter_event_id is not None and e.storage_id != filter_event_id:
                continue
            tags = self._indexed_tags(e)
            if not tags:
                continue
            if filter_tags and any(tags.get(k) != v for k, v in filter_tags.items()):
                continue
            out.append(tags)
        return out

    def _latest_by_partition(
        self, asset_key, event_types, partitions=None, before_cursor=None, after_cursor=None
    ) -> dict[str, _Ev]:
        latest: dict[str, _Ev] = {}
        for e in self._live_asset_events():
            if e.asset_key != asset_key or e.event_type not in event_types or e.partition is None:
                continue
            if partitions is not None and e.partition not in partitions:
                continue
            if after_cursor is not None and not e.storage_id > after_cursor:
                continue
            if before_cursor is not None and not e.storage_id < before_cursor:
                continue
            latest[e.partition] = e  # ascending scan: last one wins
        return latest

    def get_materialized_partitions(self, asset_key, before_cursor=None, after_cursor=None):
        return set(
            self._latest_by_partition(
                asset_key,
                {DagsterEventType.ASSET_MATERIALIZATION},
                before_cursor=before_cursor or None,
                after_cursor=after_cursor or None,
            )
        )

    def get_latest_storage_id_by_partition(
        self, asset_key, event_type, partitions=None, after_cursor=None
    ):
        latest = self._latest_by_partition(asset_key, {event_type}, partitions, None, after_cursor)
        return {p: e.storage_id for p, e in latest.items()}

    def get_latest_tags_by_partition(
        self,
        asset_key,
        event_type,
        tag_keys,
        asset_partitions=None,
        before_cursor=None,
        after_cursor=None,
    ):
        if not tag_keys or len(tag_keys) != len(self.get_asset_tags_to_index(set(tag_keys))):
            raise ValueError("Only a limited set of tag keys are whitelisted for this query.")
        latest = self._latest_by_partition(
            asset_key,
            {event_type},
            set(asset_partitions) if asset_partitions is not None else None,
            before_cursor,
            after_cursor,
        )
        out: dict[str, dict[str, str]] = {}
        for p, e in latest.items():
            tags = {k: v for k, v in self._indexed_tags(e).items() if k in tag_keys}
            if tags:
                out[p] = tags
        return out

    def get_latest_asset_partition_materialization_attempts_without_materializations(
        self, asset_key, after_storage_id=None
    ):
        latest = self._latest_by_partition(
            asset_key,
            {DagsterEventType.ASSET_MATERIALIZATION, DagsterEventType.ASSET_MATERIALIZATION_PLANNED},
            after_cursor=after_storage_id,
        )
        return {
            p: (e.run_id, e.storage_id)
            for p, e in latest.items()
            if e.event_type == DagsterEventType.ASSET_MATERIALIZATION_PLANNED
        }

    def get_latest_planned_materialization_info(self, asset_key, partition=None):
        records = self.get_event_records(
            EventRecordsFilter(
                DagsterEventType.ASSET_MATERIALIZATION_PLANNED,
                asset_key=asset_key,
                asset_partitions=[partition] if partition else None,
            ),
            limit=1,
            ascending=False,
        )
        if not records:
            return None
        return PlannedMaterializationInfo(storage_id=records[0].storage_id, run_id=records[0].run_id)

    # ---- watch: polling thread per run --------------------------------------------------

    def watch(self, run_id, cursor, callback) -> None:
        state = self._watchers.get(run_id)
        if state is None:
            state = {"callbacks": {}, "stop": threading.Event()}
            self._watchers[run_id] = state
            threading.Thread(target=self._poll, args=(run_id, state), daemon=True).start()
        state["callbacks"][callback] = cursor

    def _poll(self, run_id: str, state: dict) -> None:
        while not state["stop"].wait(0.25):
            for cb, cur in list(state["callbacks"].items()):
                try:
                    conn = self.get_records_for_run(run_id, cursor=cur)
                except Exception:
                    continue
                # Never move a cursor back: layout v2 can return late records (below the
                # cursor) ahead of the others.
                top = -1
                if cur:
                    parsed = EventLogCursor.parse(cur)
                    if parsed.is_id_cursor():
                        top = parsed.storage_id()
                for rec in conn.records:
                    top = max(top, rec.storage_id)
                    c = EventLogCursor.from_storage_id(top).to_string()
                    cb(rec.event_log_entry, c)
                    if cb in state["callbacks"]:
                        state["callbacks"][cb] = c

    def end_watch(self, run_id, handler) -> None:
        state = self._watchers.get(run_id)
        if state:
            state["callbacks"].pop(handler, None)
            if not state["callbacks"]:
                state["stop"].set()
                self._watchers.pop(run_id, None)

    def dispose(self) -> None:
        for state in self._watchers.values():
            state["stop"].set()
        self._watchers.clear()

    # ---- trivia -------------------------------------------------------------------------

    @property
    def is_persistent(self) -> bool:
        return True

    def upgrade(self) -> None:
        pass

    def reindex_events(self, print_fn=None, force=False) -> None:
        pass

    def reindex_assets(self, print_fn=None, force=False) -> None:
        pass

    @property
    def asset_records_have_last_planned_and_failed_materializations(self) -> bool:
        return True

    @property
    def asset_records_have_last_observation(self) -> bool:
        return True

    # ---- stubs: out of scope ------------------------------------------------------------

    @stub("partitioned asset wipe not implemented")
    def wipe_asset_partitions(self, asset_key, partition_keys) -> None: ...

    @stub("data version partition tracking not implemented")
    def get_updated_data_version_partitions(self, asset_key, partitions, since_storage_id): ...

    def get_freshness_state_records(self, keys):
        """The latest FRESHNESS_STATE_CHANGE per asset key, as the SQL storages answer it. The
        FreshnessDaemon reads this every iteration and stores an event for every asset whose
        state differs from it, so answering "no record" would make it store one event per asset
        per iteration. Layout v1 scans the event log (layout v2 overrides this with its latest
        documents)."""
        wanted = set(keys)
        latest: dict[AssetKey, EventLogEntry] = {}
        for e in self._live_asset_events():
            if e.event_type == DagsterEventType.FRESHNESS_STATE_CHANGE and e.asset_key in wanted:
                latest[e.asset_key] = e.entry  # ascending ids: the last one wins
        return {k: FreshnessStateRecord.from_event_log_entry(v) for k, v in latest.items()}

    @stub("dynamic partitions: SUPPORTS_DYNAMIC_PARTITIONS = False")
    def get_dynamic_partitions(self, partitions_def_name): ...

    @stub("dynamic partitions: SUPPORTS_DYNAMIC_PARTITIONS = False")
    def get_paginated_dynamic_partitions(
        self, partitions_def_name, limit, ascending, cursor=None
    ): ...

    @stub("dynamic partitions: SUPPORTS_DYNAMIC_PARTITIONS = False")
    def has_dynamic_partition(self, partitions_def_name, partition_key): ...

    @stub("dynamic partitions: SUPPORTS_DYNAMIC_PARTITIONS = False")
    def add_dynamic_partitions(self, partitions_def_name, partition_keys): ...

    @stub("dynamic partitions: SUPPORTS_DYNAMIC_PARTITIONS = False")
    def delete_dynamic_partition(self, partitions_def_name, partition_key): ...

    @stub(
        "concurrency pools are not supported: remove concurrency.pools.default_limit from"
        " dagster.yaml"
    )
    def initialize_concurrency_limit_to_default(self, concurrency_key): ...

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def set_concurrency_slots(self, concurrency_key, num): ...

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def delete_concurrency_limit(self, concurrency_key): ...

    def get_concurrency_keys(self):
        # Empty rather than raising: the UI's deployment page lists concurrency keys.
        return set()

    # Reads answer "no pool has a limit" rather than raising: the QueuedRunCoordinator reads
    # pools and limits on every dequeue, the run monitor reads claimed slots. Writes still raise.

    def get_concurrency_info(self, concurrency_key):
        return ConcurrencyKeyInfo(
            concurrency_key=concurrency_key, slot_count=0, claimed_slots=[], pending_steps=[]
        )

    def get_concurrency_infos(self, concurrency_keys):
        # Absent, not zero slots: the coordinator treats a pool with no info as unlimited and
        # one with zero slots as blocked.
        return {}

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def claim_concurrency_slot(self, concurrency_key, run_id, step_key, priority=None): ...

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def check_concurrency_claim(self, concurrency_key, run_id, step_key): ...

    def get_concurrency_run_ids(self):
        return set()

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def free_concurrency_slots_for_run(self, run_id): ...

    @stub("concurrency: SUPPORTS_CONCURRENCY_LIMITS = False")
    def free_concurrency_slot_for_step(self, run_id, step_key): ...

    def get_pool_limits(self):
        return []
