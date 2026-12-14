"""Run storage, layout v2: date-partitioned run objects, a pointer per run id, no run counter.

Layout under the configured prefix:

    by-id/<run_id>                    pointer, created once (create-only) by add_run. Body: the
                                      run's date path "YYYY/MM/DD". Its generation is the run's
                                      storage_id.
    runs/YYYY/MM/DD/<run_id>.json     the run object (same body as layout v1), with the indexed
                                      columns copied into custom metadata so that a listing can
                                      sort and filter without reading bodies.
    meta/run_storage_id, snapshots/, kv/   as in layout v1

The date is the UTC date of the add_run call on the writer's clock (for add_historical_run too:
the storage_id is the insertion order, so the date must follow it for newest-first early stop).
A run that runs past midnight stays under its creation date.

Ordering: storage_id is the server-assigned generation of the run's pointer object, so runs are
ordered by insertion time without a shared counter object. Ties (two pointers committed with the
same generation, possible in principle across object names) break by run id.

``get_runs`` / ``get_run_records`` with the default order and a limit walk date prefixes newest
first (oldest first when ascending) and stop one date after the page is full (the extra date
covers a writer clock that disagrees with the server near midnight). Other orderings, counts and
bucketed queries list every date. Only the bodies of returned runs are read, plus the bodies of
runs whose tags did not fit in metadata when a tag filter needs them.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime

from dagster._core.errors import DagsterRunAlreadyExists, DagsterSnapshotDoesNotExist
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus, RunsFilter
from dagster._core.storage.tags import BACKFILL_ID_TAG
from dagster._time import get_current_datetime

from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed
from dagster_gcs_storage.runs import (
    KV_PREFIX,
    SNAPSHOT_PREFIX,
    GCSRunStorage,
    _bucket,
    _matches,
    _RunRow,
)

RUNS_PREFIX = "runs/"
BY_ID_PREFIX = "by-id/"
META_KEY = "dgs"
#: tags larger than this (as JSON) are left out of metadata; a tag filter then reads the body
MAX_META_TAGS = 4000


def date_path(dt: datetime) -> str:
    return dt.strftime("%Y/%m/%d")


class RunLocator:
    """Finds a run's date path from its ``by-id/`` pointer. Pointers never change, so they are
    cached in process (a deleted run is dropped from the cache by the deleting storage)."""

    def __init__(self, store: BucketStore) -> None:
        self.store = store
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[str, int]] = {}

    def remember(self, run_id: str, date: str, storage_id: int) -> None:
        with self._lock:
            self._cache[run_id] = (date, storage_id)

    def forget(self, run_id: str | None = None) -> None:
        with self._lock:
            if run_id is None:
                self._cache.clear()
            else:
                self._cache.pop(run_id, None)

    def locate(self, run_id: str) -> tuple[str, int] | None:
        """(date path, storage_id) of a run, or None if it has no pointer."""
        with self._lock:
            hit = self._cache.get(run_id)
        if hit:
            return hit
        got = self.store.read(BY_ID_PREFIX + run_id)
        if got is None:
            return None
        found = (got[0].decode(), got[1])
        self.remember(run_id, *found)
        return found

    def locate_many(self, run_ids: Sequence[str]) -> dict[str, tuple[str, int]]:
        out: dict[str, tuple[str, int]] = {}
        missing = []
        with self._lock:
            for r in run_ids:
                if r in self._cache:
                    out[r] = self._cache[r]
                else:
                    missing.append(r)
        got = self.store.read_many([BY_ID_PREFIX + r for r in missing])
        for r in missing:
            val = got.get(BY_ID_PREFIX + r)
            if val is not None:
                out[r] = (val[0].decode(), val[1])
                self.remember(r, *out[r])
        return out


def run_key(date: str, run_id: str) -> str:
    return f"{RUNS_PREFIX}{date}/{run_id}.json"


@dataclass
class _Idx:
    """A run's indexed columns as read from listing metadata."""

    key: str
    generation: int
    run_id: str
    storage_id: int
    status: DagsterRunStatus
    job_name: str
    snapshot_id: str | None
    tags: dict[str, str] | None  # None: too large for metadata, read the body
    create_timestamp: float
    update_timestamp: float
    start_time: float | None
    end_time: float | None

    @classmethod
    def from_info(cls, o: ObjectInfo) -> _Idx | None:
        raw = (o.metadata or {}).get(META_KEY)
        if raw is None:
            return None
        m = json.loads(raw)
        return cls(
            key=o.key,
            generation=o.generation,
            run_id=m["id"],
            storage_id=m["sid"],
            status=DagsterRunStatus(m["st"]),
            job_name=m["job"],
            snapshot_id=m.get("snap"),
            tags=m.get("tags"),
            create_timestamp=m["ct"],
            update_timestamp=m["ut"],
            start_time=m.get("start"),
            end_time=m.get("end"),
        )


def row_metadata(row: _RunRow) -> dict[str, str]:
    m = {
        "id": row.run_id,
        "sid": row.storage_id,
        "st": row.status.value,
        "job": row.run.job_name,
        "snap": row.run.job_snapshot_id,
        "ct": row.create_timestamp,
        "ut": row.update_timestamp,
        "start": row.start_time,
        "end": row.end_time,
    }
    tags = json.dumps(row.tags, separators=(",", ":"))
    if len(tags) <= MAX_META_TAGS:
        m["tags"] = row.tags
    return {META_KEY: json.dumps(m, separators=(",", ":"))}


def _idx_matches(i: _Idx, f: RunsFilter) -> bool | None:
    """True/False, or None when the answer needs the tags in the body."""
    if f.run_ids and i.run_id not in f.run_ids:
        return False
    if f.job_name and i.job_name != f.job_name:
        return False
    if f.statuses and i.status not in f.statuses:
        return False
    if f.snapshot_id and i.snapshot_id != f.snapshot_id:
        return False
    if f.updated_after and not i.update_timestamp > f.updated_after.timestamp():
        return False
    if f.updated_before and not i.update_timestamp < f.updated_before.timestamp():
        return False
    if f.created_after and not i.create_timestamp > f.created_after.timestamp():
        return False
    if f.created_before and not i.create_timestamp < f.created_before.timestamp():
        return False
    if f.tags or f.exclude_subruns:
        if i.tags is None:
            return None
        if f.exclude_subruns and i.tags.get(BACKFILL_ID_TAG):
            return False
        for k, v in (f.tags or {}).items():
            have = i.tags.get(k)
            if have is None:
                return False
            if isinstance(v, str):
                if have != v:
                    return False
            elif have not in v:
                return False
    return True


class GCSRunStorageV2(GCSRunStorage):
    """Run storage, layout v2 (see module docstring)."""

    def __init__(self, store: BucketStore, locator: RunLocator | None = None) -> None:
        self.locator = locator or RunLocator(store)
        #: called at the start of every run list query (``compact_interval_minutes``: starts an
        #: opportunistic compaction pass in the background, at most once per interval)
        self.on_list = None
        super().__init__(store)

    # ---- object helpers -----------------------------------------------------------------

    def _key(self, run_id: str) -> str | None:
        found = self.locator.locate(run_id)
        return run_key(found[0], run_id) if found else None

    def _write_row(self, key: str, row: _RunRow, if_generation_match: int | None) -> int:
        return self.store.write(
            key, row.to_bytes(), if_generation_match=if_generation_match, metadata=row_metadata(row)
        )

    def _dates(self, newest_first: bool) -> Iterator[str]:
        """Date prefixes ("runs/YYYY/MM/DD/"), walked lazily one level at a time."""
        for year in sorted(self.store.list_dirs(RUNS_PREFIX), reverse=newest_first):
            for month in sorted(self.store.list_dirs(year), reverse=newest_first):
                yield from sorted(self.store.list_dirs(month), reverse=newest_first)

    def _index(self, prefix: str) -> list[_Idx]:
        out = []
        for o in self.store.list(prefix):
            if not o.key.endswith(".json"):
                continue
            i = _Idx.from_info(o)
            if i is not None:
                out.append(i)
        return out

    def _bodies(self, idxs: Sequence[_Idx]) -> dict[str, _RunRow]:
        """Run rows for these index entries, reading only bodies not cached at that generation."""
        with self._cache_lock:
            stale = [i.key for i in idxs if self._cache.get(i.key, (None,))[0] != i.generation]
        for key, val in self.store.read_many(stale).items():
            if val is not None:
                self._parse(key, *val)
        with self._cache_lock:
            return {i.run_id: self._cache[i.key][1] for i in idxs if i.key in self._cache}

    def _all_rows(self, run_ids: Sequence[str] | None = None) -> list[_RunRow]:
        if run_ids:
            located = self.locator.locate_many(list(set(run_ids)))
            keys = [run_key(d, r) for r, (d, _) in located.items()]
            got = self.store.read_many(keys)
            return [self._cached_or_parse(k, *v) for k, v in got.items() if v is not None]
        idxs = self._index(RUNS_PREFIX)
        live = {i.key for i in idxs}
        with self._cache_lock:
            for key in [k for k in self._cache if k not in live]:
                del self._cache[key]
        rows = self._bodies(idxs)
        return [rows[i.run_id] for i in idxs if i.run_id in rows]

    # ---- writes -------------------------------------------------------------------------

    def _add(self, dagster_run: DagsterRun, created: datetime) -> DagsterRun:
        if dagster_run.job_snapshot_id and not self.has_job_snapshot(dagster_run.job_snapshot_id):
            raise DagsterSnapshotDoesNotExist(
                f"Snapshot {dagster_run.job_snapshot_id} does not exist in run storage"
            )
        date = date_path(get_current_datetime())
        try:
            storage_id = self.store.write(
                BY_ID_PREFIX + dagster_run.run_id, date.encode(), if_generation_match=0
            )
        except PreconditionFailed as e:
            raise DagsterRunAlreadyExists(f"run {dagster_run.run_id} already exists") from e
        self.locator.remember(dagster_run.run_id, date, storage_id)
        ts = created.timestamp()
        row = _RunRow(
            run_id=dagster_run.run_id,
            storage_id=storage_id,
            run=dagster_run,
            status=dagster_run.status,
            tags=dict(dagster_run.tags_for_storage()),
            create_timestamp=ts,
            update_timestamp=ts,
        )
        key = run_key(date, dagster_run.run_id)
        gen = self._write_row(key, row, 0)
        with self._cache_lock:
            self._cache[key] = (gen, row)
        return dagster_run

    def delete_run(self, run_id: str) -> None:
        key = self._key(run_id)
        if key:
            self.store.delete(key)
            with self._cache_lock:
                self._cache.pop(key, None)
        self.store.delete(BY_ID_PREFIX + run_id)
        self.locator.forget(run_id)

    def wipe(self) -> None:
        for prefix in (RUNS_PREFIX, BY_ID_PREFIX, SNAPSHOT_PREFIX, KV_PREFIX):
            self.store.delete_prefix(prefix)
        self.backfills.wipe()
        self.wipe_daemon_heartbeats()
        self.locator.forget()
        with self._cache_lock:
            self._cache.clear()

    # ---- reads --------------------------------------------------------------------------

    def _anchor(self, cursor: str | None) -> tuple[int, str] | None:
        if not cursor:
            return None
        found = self.locator.locate(cursor)
        if found is None:
            return None
        row = self._read_row(cursor)
        return (row[0].storage_id, cursor) if row else None

    def _select(
        self,
        filters: RunsFilter | None,
        cursor: str | None,
        limit: int | None,
        order_by: str | None = None,
        ascending: bool = False,
        bucket_by=None,
    ) -> list[_RunRow]:
        if self.on_list is not None:
            self.on_list()
        filters = filters or RunsFilter()
        if filters.run_ids:
            return super()._select(filters, cursor, limit, order_by, ascending, bucket_by)
        anchor = self._anchor(cursor)
        default_order = order_by in (None, "id") and bucket_by is None

        def keep_cursor(i: _Idx) -> bool:
            if anchor is None:
                return True
            k = (i.storage_id, i.run_id)
            return k > anchor if ascending else k < anchor

        undecided: list[_Idx] = []
        chosen: list[_Idx] = []

        def take(idxs: list[_Idx]) -> None:
            for i in idxs:
                if not keep_cursor(i):
                    continue
                m = _idx_matches(i, filters)
                if m is None:
                    undecided.append(i)
                elif m:
                    chosen.append(i)

        def resolve_undecided() -> None:
            if not undecided:
                return
            rows = self._bodies(undecided)
            for i in undecided:
                r = rows.get(i.run_id)
                if r is not None and _matches(r, filters):
                    chosen.append(i)
            undecided.clear()

        if default_order and limit:
            # Newest (or oldest) dates first; stop one date after the page is full.
            extra = None
            for date in self._dates(newest_first=not ascending):
                take(self._index(date))
                resolve_undecided()
                if extra is not None:
                    break
                if len(chosen) >= limit:
                    extra = date
        else:
            take(self._index(RUNS_PREFIX))
            resolve_undecided()

        attr = "storage_id" if order_by in (None, "id") else order_by

        def sort_key(i: _Idx):
            v = getattr(i, attr, i.storage_id)
            return (v is not None, v if v is not None else 0, i.storage_id, i.run_id)

        chosen.sort(key=sort_key, reverse=not ascending)
        if bucket_by is None and limit:
            chosen = chosen[:limit]
        rows_by_id = self._bodies(chosen)
        rows = [rows_by_id[i.run_id] for i in chosen if i.run_id in rows_by_id]
        if bucket_by is not None:
            rows = _bucket(rows, bucket_by)
            if limit:
                rows = rows[:limit]
        return rows

    def get_runs_count(self, filters=None) -> int:
        filters = filters or RunsFilter()
        if filters.run_ids:
            return super().get_runs_count(filters)
        n = 0
        undecided = []
        for i in self._index(RUNS_PREFIX):
            m = _idx_matches(i, filters)
            if m is None:
                undecided.append(i)
            elif m:
                n += 1
        if undecided:
            rows = self._bodies(undecided)
            n += sum(1 for r in rows.values() if _matches(r, filters))
        return n

    def get_run_tag_keys(self) -> Sequence[str]:
        idxs = self._index(RUNS_PREFIX)
        if any(i.tags is None for i in idxs):
            return super().get_run_tag_keys()
        return sorted({k for i in idxs for k in i.tags or {}})

    def get_run_tags(self, tag_keys, value_prefix=None, limit=None):
        idxs = self._index(RUNS_PREFIX)
        if any(i.tags is None for i in idxs):
            return super().get_run_tags(tag_keys, value_prefix, limit)
        pairs = sorted(
            {
                (k, v)
                for i in idxs
                for k, v in (i.tags or {}).items()
                if k in tag_keys and (not value_prefix or v.startswith(value_prefix))
            }
        )
        if limit:
            pairs = pairs[:limit]
        out: dict[str, set[str]] = {}
        for k, v in pairs:
            out.setdefault(k, set()).add(v)
        return sorted(out.items(), key=lambda x: x[0])
