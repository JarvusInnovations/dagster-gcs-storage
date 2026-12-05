"""Run storage: one JSON object per run.

Layout under the configured prefix:

    runs/<run_id>.json        one object per run: serialized DagsterRun + indexed columns
    meta/run_counter          integer, bumped under compare-and-swap to give each run an ordinal
    meta/run_storage_id       uuid, created once
    snapshots/<snapshot_id>   zlib(serialized JobSnap | ExecutionPlanSnapshot), content-addressed
    kv/<quoted key>           daemon cursor key-value store, one object per key

Every read path is list-and-read with in-memory filtering. Parsed run objects are cached in
process keyed by object generation, so a repeat listing only re-reads objects that changed.
"""

from __future__ import annotations

import json
import random
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import quote, unquote

from dagster._core.errors import (
    DagsterRunAlreadyExists,
    DagsterRunNotFoundError,
    DagsterSnapshotDoesNotExist,
)
from dagster._core.events import (
    EVENT_TYPE_TO_PIPELINE_RUN_STATUS,
    DagsterEvent,
    DagsterEventType,
    JobFailureData,
    RunFailureReason,
)
from dagster._core.snap import ExecutionPlanSnapshot, JobSnap, create_execution_plan_snapshot_id
from dagster._core.storage.dagster_run import (
    DagsterRun,
    DagsterRunStatus,
    JobBucket,
    RunPartitionData,
    RunRecord,
    RunsFilter,
    TagBucket,
)
from dagster._core.storage.runs.base import RunStorage
from dagster._core.storage.tags import (
    BACKFILL_ID_TAG,
    PARTITION_NAME_TAG,
    REPOSITORY_LABEL_TAG,
    ROOT_RUN_ID_TAG,
    RUN_FAILURE_REASON_TAG,
)
from dagster._serdes import deserialize_value, serialize_value
from dagster._time import datetime_from_timestamp, get_current_datetime

from dagster_gcs_storage._stubs import stub
from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed

RUNS_PREFIX = "runs/"
RUN_COUNTER_KEY = "meta/run_counter"
RUN_STORAGE_ID_KEY = "meta/run_storage_id"
SNAPSHOT_PREFIX = "snapshots/"
KV_PREFIX = "kv/"
CAS_MAX_ATTEMPTS = 20


class CASConflict(Exception):
    """Compare-and-swap still failing after the retry budget."""


def _backoff(attempt: int) -> None:
    time.sleep(min(0.2, 0.005 * (2**attempt)) * random.random())


def cas_update(
    store: BucketStore,
    key: str,
    fn: Callable[[bytes | None], bytes | None],
    max_attempts: int = CAS_MAX_ATTEMPTS,
) -> bytes | None:
    """Read-modify-write ``key`` guarded by ``if_generation_match``, with bounded retry.

    ``fn`` gets the current bytes (None if absent) and returns new bytes, or None to skip the
    write. Returns what was written (or None if skipped).
    """
    for attempt in range(max_attempts):
        current = store.read(key)
        data, gen = current if current else (None, 0)
        new = fn(data)
        if new is None:
            return None
        try:
            store.write(key, new, if_generation_match=gen)
            return new
        except PreconditionFailed:
            _backoff(attempt)
    raise CASConflict(f"compare-and-swap on {key} failed {max_attempts} times")


@dataclass
class _RunRow:
    run_id: str
    storage_id: int
    run: DagsterRun
    status: DagsterRunStatus
    tags: dict[str, str]  # tags_for_storage(): includes pool tags
    create_timestamp: float
    update_timestamp: float
    start_time: float | None = None
    end_time: float | None = None

    def to_bytes(self) -> bytes:
        return json.dumps(
            {
                "run_id": self.run_id,
                "storage_id": self.storage_id,
                "status": self.status.value,
                "job_name": self.run.job_name,
                "snapshot_id": self.run.job_snapshot_id,
                "tags": self.tags,
                "create_timestamp": self.create_timestamp,
                "update_timestamp": self.update_timestamp,
                "start_time": self.start_time,
                "end_time": self.end_time,
                "run_body": serialize_value(self.run),
            }
        ).encode()

    @classmethod
    def from_bytes(cls, data: bytes) -> _RunRow:
        d = json.loads(data)
        status = DagsterRunStatus(d["status"])
        return cls(
            run_id=d["run_id"],
            storage_id=d["storage_id"],
            run=deserialize_value(d["run_body"], DagsterRun).with_status(status),
            status=status,
            tags=d["tags"],
            create_timestamp=d["create_timestamp"],
            update_timestamp=d["update_timestamp"],
            start_time=d.get("start_time"),
            end_time=d.get("end_time"),
        )

    def record(self) -> RunRecord:
        return RunRecord(
            storage_id=self.storage_id,
            dagster_run=self.run,
            create_timestamp=datetime_from_timestamp(self.create_timestamp),
            update_timestamp=datetime_from_timestamp(self.update_timestamp),
            start_time=self.start_time,
            end_time=self.end_time,
        )


def _run_key(run_id: str) -> str:
    return f"{RUNS_PREFIX}{run_id}.json"


def _matches(row: _RunRow, f: RunsFilter) -> bool:
    if f.run_ids and row.run_id not in f.run_ids:
        return False
    if f.job_name and row.run.job_name != f.job_name:
        return False
    if f.statuses and row.status not in f.statuses:
        return False
    if f.snapshot_id and row.run.job_snapshot_id != f.snapshot_id:
        return False
    if f.tags:
        for k, v in f.tags.items():
            have = row.tags.get(k)
            if have is None:
                return False
            if isinstance(v, str):
                if have != v:
                    return False
            elif have not in v:
                return False
    if f.updated_after and not row.update_timestamp > f.updated_after.timestamp():
        return False
    if f.updated_before and not row.update_timestamp < f.updated_before.timestamp():
        return False
    if f.created_after and not row.create_timestamp > f.created_after.timestamp():
        return False
    if f.created_before and not row.create_timestamp < f.created_before.timestamp():
        return False
    if f.exclude_subruns and row.tags.get(BACKFILL_ID_TAG):
        return False
    return True


class GCSRunStorage(RunStorage):
    """Run storage over a BucketStore. Single writer per run is the supported model.

    Capability flags (documentation for operators; nothing in Dagster reads them):
    """

    SUPPORTS_BACKFILLS = False
    SUPPORTS_DAEMON_HEARTBEATS = False

    def __init__(self, store: BucketStore) -> None:
        self.store = store
        self._cache: dict[str, tuple[int, _RunRow]] = {}
        self._cache_lock = threading.Lock()
        super().__init__()

    # ---- object helpers -----------------------------------------------------------------

    def _parse(self, key: str, data: bytes, gen: int) -> _RunRow:
        row = _RunRow.from_bytes(data)
        with self._cache_lock:
            self._cache[key] = (gen, row)
        return row

    def _cached_or_parse(self, key: str, data: bytes, gen: int) -> _RunRow:
        with self._cache_lock:
            cached = self._cache.get(key)
        if cached and cached[0] == gen:
            return cached[1]
        return self._parse(key, data, gen)

    def _key(self, run_id: str) -> str | None:
        """Object key of a run (None when the layout cannot locate it)."""
        return _run_key(run_id)

    def _write_row(self, key: str, row: _RunRow, if_generation_match: int | None) -> int:
        return self.store.write(key, row.to_bytes(), if_generation_match=if_generation_match)

    def _read_row(self, run_id: str) -> tuple[_RunRow, int] | None:
        key = self._key(run_id)
        if key is None:
            return None
        got = self.store.read(key)
        if got is None:
            with self._cache_lock:
                self._cache.pop(key, None)
            return None
        data, gen = got
        return self._cached_or_parse(key, data, gen), gen

    def _all_rows(self, run_ids: Sequence[str] | None = None) -> list[_RunRow]:
        if run_ids:
            # Point reads beat a full listing when the filter names the runs.
            got = self.store.read_many([_run_key(r) for r in set(run_ids)])
            return [self._cached_or_parse(k, *v) for k, v in got.items() if v is not None]

        listing: list[ObjectInfo] = [
            o for o in self.store.list(RUNS_PREFIX) if o.key.endswith(".json")
        ]
        live = {o.key for o in listing}
        with self._cache_lock:
            for key in list(self._cache):
                if key not in live:
                    del self._cache[key]
            stale = [o.key for o in listing if self._cache.get(o.key, (None,))[0] != o.generation]
        for key, val in self.store.read_many(stale).items():
            if val is not None:
                self._parse(key, *val)
        with self._cache_lock:
            return [self._cache[o.key][1] for o in listing if o.key in self._cache]

    def _update_row(self, run_id: str, fn: Callable[[_RunRow], _RunRow | None]) -> _RunRow | None:
        """CAS-guarded update of one run object. Returns the new row, or None if run missing."""
        for attempt in range(CAS_MAX_ATTEMPTS):
            current = self._read_row(run_id)
            if current is None:
                return None
            key = self._key(run_id)
            assert key is not None
            row, gen = current
            new_row = fn(row)
            if new_row is None:
                return row
            try:
                new_gen = self._write_row(key, new_row, gen)
            except PreconditionFailed:
                _backoff(attempt)
                continue
            with self._cache_lock:
                self._cache[key] = (new_gen, new_row)
            return new_row
        raise CASConflict(f"run {run_id}: update lost the race {CAS_MAX_ATTEMPTS} times")

    def _next_run_ordinal(self) -> int:
        new = cas_update(self.store, RUN_COUNTER_KEY, lambda d: str(int(d or b"0") + 1).encode())
        return int(new)  # type: ignore[arg-type]

    # ---- writes -------------------------------------------------------------------------

    def _add(self, dagster_run: DagsterRun, created: datetime) -> DagsterRun:
        if dagster_run.job_snapshot_id and not self.has_job_snapshot(dagster_run.job_snapshot_id):
            raise DagsterSnapshotDoesNotExist(
                f"Snapshot {dagster_run.job_snapshot_id} does not exist in run storage"
            )
        key = _run_key(dagster_run.run_id)
        ts = created.timestamp()
        row = _RunRow(
            run_id=dagster_run.run_id,
            storage_id=self._next_run_ordinal(),
            run=dagster_run,
            status=dagster_run.status,
            tags=dict(dagster_run.tags_for_storage()),
            create_timestamp=ts,
            update_timestamp=ts,
        )
        try:
            gen = self.store.write(key, row.to_bytes(), if_generation_match=0)
        except PreconditionFailed as e:
            raise DagsterRunAlreadyExists(f"run {dagster_run.run_id} already exists") from e
        with self._cache_lock:
            self._cache[key] = (gen, row)
        return dagster_run

    def add_run(self, dagster_run: DagsterRun) -> DagsterRun:
        return self._add(dagster_run, get_current_datetime())

    def add_historical_run(self, dagster_run: DagsterRun, run_creation_time: datetime) -> DagsterRun:
        return self._add(dagster_run, run_creation_time)

    def handle_run_event(
        self, run_id: str, event: DagsterEvent, update_timestamp: datetime | None = None
    ) -> None:
        if event.event_type not in EVENT_TYPE_TO_PIPELINE_RUN_STATUS:
            return
        new_status = EVENT_TYPE_TO_PIPELINE_RUN_STATUS[event.event_type]
        ts = (update_timestamp or get_current_datetime()).timestamp()

        def apply(row: _RunRow) -> _RunRow:
            run = row.run.with_status(new_status)
            tags = dict(row.tags)
            if event.event_type == DagsterEventType.PIPELINE_FAILURE and isinstance(
                event.event_specific_data, JobFailureData
            ):
                reason = event.event_specific_data.failure_reason
                if reason and reason != RunFailureReason.UNKNOWN:
                    run = run.with_tags({**run.tags, RUN_FAILURE_REASON_TAG: reason.value})
                    tags[RUN_FAILURE_REASON_TAG] = reason.value
            new = replace(row, run=run, status=new_status, tags=tags, update_timestamp=ts)
            if event.event_type == DagsterEventType.PIPELINE_START:
                new.start_time = ts
            if event.event_type in (
                DagsterEventType.PIPELINE_CANCELED,
                DagsterEventType.PIPELINE_FAILURE,
                DagsterEventType.PIPELINE_SUCCESS,
            ):
                new.end_time = ts
            return new

        self._update_row(run_id, apply)

    def add_run_tags(self, run_id: str, new_tags: Mapping[str, str]) -> None:
        def apply(row: _RunRow) -> _RunRow:
            return replace(
                row,
                run=row.run.with_tags({**row.run.tags, **new_tags}),
                tags={**row.tags, **new_tags},
                update_timestamp=get_current_datetime().timestamp(),
            )

        if self._update_row(run_id, apply) is None:
            raise DagsterRunNotFoundError(
                f"Run {run_id} was not found in instance.", invalid_run_id=run_id
            )

    def replace_job_origin(self, run: DagsterRun, job_origin) -> None:
        label = job_origin.repository_origin.get_label()

        def apply(row: _RunRow) -> _RunRow:
            new_run = run.with_job_origin(job_origin).with_tags(
                {**run.tags, REPOSITORY_LABEL_TAG: label}
            )
            return replace(row, run=new_run, tags={**row.tags, REPOSITORY_LABEL_TAG: label})

        self._update_row(run.run_id, apply)

    def delete_run(self, run_id: str) -> None:
        key = _run_key(run_id)
        self.store.delete(key)
        with self._cache_lock:
            self._cache.pop(key, None)

    def wipe(self) -> None:
        for prefix in (RUNS_PREFIX, SNAPSHOT_PREFIX, KV_PREFIX):
            self.store.delete_prefix(prefix)
        self.store.delete(RUN_COUNTER_KEY)
        with self._cache_lock:
            self._cache.clear()

    # ---- reads --------------------------------------------------------------------------

    def _select(
        self,
        filters: RunsFilter | None,
        cursor: str | None,
        limit: int | None,
        order_by: str | None = None,
        ascending: bool = False,
        bucket_by: JobBucket | TagBucket | None = None,
    ) -> list[_RunRow]:
        filters = filters or RunsFilter()
        rows = [r for r in self._all_rows(filters.run_ids) if _matches(r, filters)]
        if cursor:
            anchor = next(iter(self._all_rows([cursor])), None)
            if anchor is not None:
                # (storage_id, run_id): layout v2 run storage ids are pointer generations, which
                # two runs can share; the run id breaks the tie, as in GCSRunStorageV2._select.
                a = (anchor.storage_id, anchor.run_id)
                if ascending:
                    rows = [r for r in rows if (r.storage_id, r.run_id) > a]
                else:
                    rows = [r for r in rows if (r.storage_id, r.run_id) < a]
        attr = "storage_id" if order_by in (None, "id") else order_by

        def sort_key(r: _RunRow):
            v = getattr(r, attr, r.storage_id)
            return (v is not None, v if v is not None else 0, r.storage_id, r.run_id)

        rows.sort(key=sort_key, reverse=not ascending)
        if bucket_by is not None:
            rows = _bucket(rows, bucket_by)
        if limit:
            rows = rows[:limit]
        return rows

    def get_runs(self, filters=None, cursor=None, limit=None, bucket_by=None, ascending=False):
        rows = self._select(filters, cursor, limit, bucket_by=bucket_by, ascending=ascending)
        return [r.run for r in rows]

    def get_run_ids(self, filters=None, cursor=None, limit=None):
        return [r.run_id for r in self._select(filters, cursor, limit)]

    def get_runs_count(self, filters=None) -> int:
        return len(self._select(filters, None, None))

    def get_run_records(
        self, filters=None, limit=None, order_by=None, ascending=False, cursor=None, bucket_by=None
    ):
        rows = self._select(filters, cursor, limit, order_by, ascending, bucket_by)
        return [r.record() for r in rows]

    def has_run(self, run_id: str) -> bool:
        return self._read_row(run_id) is not None

    def get_run_group(self, run_id: str):
        found = self._read_row(run_id)
        if not found:
            raise DagsterRunNotFoundError(
                f"Run {run_id} was not found in instance.", invalid_run_id=run_id
            )
        run = found[0].run
        root_run_id = run.root_run_id or run.run_id
        root = self._read_row(root_run_id)
        if not root:
            raise DagsterRunNotFoundError(
                f"Run id {root_run_id} set as root run id for run {run_id} was not found in"
                " instance.",
                invalid_run_id=root_run_id,
            )
        group = [
            r.run
            for r in sorted(self._all_rows(), key=lambda r: (r.storage_id, r.run_id))
            if r.tags.get(ROOT_RUN_ID_TAG) == root_run_id
        ]
        return root_run_id, [root[0].run, *group]

    def get_run_tags(self, tag_keys, value_prefix=None, limit=None):
        pairs = sorted(
            {
                (k, v)
                for r in self._all_rows()
                for k, v in r.tags.items()
                if k in tag_keys and (not value_prefix or v.startswith(value_prefix))
            }
        )
        if limit:
            pairs = pairs[:limit]
        out: dict[str, set[str]] = {}
        for k, v in pairs:
            out.setdefault(k, set()).add(v)
        return sorted(out.items(), key=lambda x: x[0])

    def get_run_tag_keys(self) -> Sequence[str]:
        return sorted({k for r in self._all_rows() for k in r.tags})

    def get_run_partition_data(self, runs_filter: RunsFilter) -> Sequence[RunPartitionData]:
        out: dict[str, RunPartitionData] = {}
        for r in self._select(runs_filter, None, None):
            partition = r.tags.get(PARTITION_NAME_TAG)
            if not partition or partition in out:
                continue
            out[partition] = RunPartitionData(
                run_id=r.run_id,
                partition=partition,
                status=r.status,
                start_time=r.start_time,
                end_time=r.end_time,
            )
        return list(out.values())

    def get_run_storage_id(self) -> str:
        got = self.store.read(RUN_STORAGE_ID_KEY)
        if got:
            return got[0].decode()
        try:
            self.store.write(RUN_STORAGE_ID_KEY, str(uuid.uuid4()).encode(), if_generation_match=0)
        except PreconditionFailed:
            pass
        return self.store.read(RUN_STORAGE_ID_KEY)[0].decode()  # type: ignore[index]

    # ---- snapshots ----------------------------------------------------------------------

    def _add_snapshot(self, snapshot_id: str, obj) -> str:
        try:
            self.store.write(
                SNAPSHOT_PREFIX + snapshot_id,
                zlib.compress(serialize_value(obj).encode()),
                if_generation_match=0,
            )
        except PreconditionFailed:
            pass  # content-addressed: already there
        return snapshot_id

    def _get_snapshot(self, snapshot_id: str):
        got = self.store.read(SNAPSHOT_PREFIX + snapshot_id)
        if got is None:
            return None
        return deserialize_value(zlib.decompress(got[0]).decode())

    def has_job_snapshot(self, job_snapshot_id: str) -> bool:
        return self.store.read(SNAPSHOT_PREFIX + job_snapshot_id) is not None

    def add_job_snapshot(self, job_snapshot: JobSnap) -> str:
        return self._add_snapshot(job_snapshot.snapshot_id, job_snapshot)

    def get_job_snapshot(self, job_snapshot_id: str) -> JobSnap:
        return self._get_snapshot(job_snapshot_id)  # type: ignore[return-value]

    def has_execution_plan_snapshot(self, execution_plan_snapshot_id: str) -> bool:
        return self.store.read(SNAPSHOT_PREFIX + execution_plan_snapshot_id) is not None

    def add_execution_plan_snapshot(self, execution_plan_snapshot: ExecutionPlanSnapshot) -> str:
        return self._add_snapshot(
            create_execution_plan_snapshot_id(execution_plan_snapshot), execution_plan_snapshot
        )

    def get_execution_plan_snapshot(self, execution_plan_snapshot_id: str) -> ExecutionPlanSnapshot:
        return self._get_snapshot(execution_plan_snapshot_id)  # type: ignore[return-value]

    # ---- daemon cursor key-value store --------------------------------------------------

    def get_cursor_values(self, keys: set[str]) -> Mapping[str, str]:
        got = self.store.read_many([KV_PREFIX + quote(k, safe="") for k in keys])
        return {
            unquote(key[len(KV_PREFIX) :]): val[0].decode()
            for key, val in got.items()
            if val is not None
        }

    def set_cursor_values(self, pairs: Mapping[str, str]) -> None:
        # Last writer wins per key, as with the SQL storages' upsert.
        for k, v in pairs.items():
            self.store.write(KV_PREFIX + quote(k, safe=""), v.encode())

    # ---- out of scope for the target use (no daemon, no backfills) ----------------------

    @stub("daemon heartbeats: no daemon in the supported model")
    def add_daemon_heartbeat(self, daemon_heartbeat) -> None: ...

    def get_daemon_heartbeats(self):
        # Empty rather than raising, so the UI's daemon health view still loads.
        return {}

    @stub("daemon heartbeats: no daemon in the supported model")
    def wipe_daemon_heartbeats(self) -> None: ...

    def get_backfills(self, filters=None, cursor=None, limit=None, status=None):
        # Empty rather than raising: the UI's runs feed merges runs with backfills.
        return []

    def get_backfills_count(self, filters=None) -> int:
        return 0

    def get_backfill(self, backfill_id: str):
        # None rather than raising: callers probe for a backfill tag on ordinary runs.
        return None

    @stub("backfills: not needed for the target use")
    def add_backfill(self, partition_backfill) -> None: ...

    @stub("backfills: not needed for the target use")
    def update_backfill(self, partition_backfill) -> None: ...

    @property
    def supports_bucket_queries(self) -> bool:
        return True


def _bucket(rows: list[_RunRow], bucket_by: JobBucket | TagBucket) -> list[_RunRow]:
    counts: dict[str, int] = {}
    out = []
    for r in rows:
        if isinstance(bucket_by, JobBucket):
            k = r.run.job_name
            if k not in bucket_by.job_names:
                continue
        else:
            k = r.tags.get(bucket_by.tag_key)  # type: ignore[assignment]
            if k is None or k not in bucket_by.tag_values:
                continue
        counts[k] = counts.get(k, 0) + 1
        if bucket_by.bucket_limit is None or counts[k] <= bucket_by.bucket_limit:
            out.append(r)
    return out
