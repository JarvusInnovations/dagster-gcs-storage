"""Backfill (bulk action) storage: one object per backfill.

Layout under the configured prefix:

    backfills/<quoted backfill_id>.json   serialized PartitionBackfill; its filter columns
                                          (status, timestamp, job name, selector id, tags,
                                          insertion order) are copied into custom metadata so a
                                          listing filters and orders without reading bodies

``add_backfill`` is a create-only write (1 request). ``update_backfill`` is a compare-and-swap:
it reads the object (1 request; the generation is the precondition) and writes it back only if
nobody wrote in between, retrying on a conflict; a backfill that is not stored raises, as with the
SQL storages. ``get_backfill`` is 1 read. ``get_backfills`` / ``get_backfills_count`` are 1 list
request per 1,000 backfills plus a read of each returned body that is not cached at its current
generation (none, for a count, unless a tag filter needs tags that did not fit in metadata).

Order is insertion order (newest first), as with the SQL storages' autoincrement id: each object
carries the add time in nanoseconds (``seq``) on the adding host's clock, ties broken by id.
The BackfillDaemon updates a backfill about once per iteration (every 30 s by default), well
under GCS's one-write-per-second-per-object limit; 429s are retried by the bucket store.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from urllib.parse import quote

from dagster._core.errors import DagsterInvariantViolationError
from dagster._core.execution.backfill import BulkActionsFilter, BulkActionStatus, PartitionBackfill
from dagster._serdes import deserialize_value, serialize_value
from dagster._time import datetime_from_timestamp

from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed

BACKFILLS_PREFIX = "backfills/"
BACKFILL_META_KEY = "dgb"
#: tags larger than this (as JSON) are left out of metadata; a tag filter then reads the body
MAX_META_TAGS = 4000
CAS_ATTEMPTS = 20


def backfill_key(backfill_id: str) -> str:
    return f"{BACKFILLS_PREFIX}{quote(backfill_id, safe='')}.json"


def _meta(b: PartitionBackfill, seq: int) -> dict[str, str]:
    m: dict = {
        "id": b.backfill_id,
        "st": b.status.value,
        "ts": b.backfill_timestamp,
        "seq": seq,
        "job": b.job_name,
        "sel": b.selector_id,
    }
    tags = dict(b.tags or {})
    if len(json.dumps(tags, separators=(",", ":"))) <= MAX_META_TAGS:
        m["tags"] = tags
    return {BACKFILL_META_KEY: json.dumps(m, separators=(",", ":"))}


class _BIdx:
    """A backfill's filter columns, from listing metadata."""

    __slots__ = ("key", "generation", "id", "status", "ts", "seq", "job", "sel", "tags")

    def __init__(self, o: ObjectInfo, m: dict) -> None:
        self.key = o.key
        self.generation = o.generation
        self.id: str = m["id"]
        self.status = BulkActionStatus(m["st"])
        self.ts: float = m["ts"]
        self.seq: int = m["seq"]
        self.job: str | None = m.get("job")
        self.sel: str | None = m.get("sel")
        self.tags: dict[str, str] | None = m.get("tags")

    @classmethod
    def from_info(cls, o: ObjectInfo) -> _BIdx | None:
        raw = (o.metadata or {}).get(BACKFILL_META_KEY)
        return cls(o, json.loads(raw)) if raw else None


def _tags_match(tags: Mapping[str, str], want: Mapping[str, str | Sequence[str]]) -> bool:
    for k, v in want.items():
        have = tags.get(k)
        if isinstance(v, str):
            if have != v:
                return False
        elif have not in v:
            return False
    return True


def _idx_matches(i: _BIdx, f: BulkActionsFilter) -> bool | None:
    """True/False, or None when the answer needs tags from the body."""
    if f.statuses and i.status not in f.statuses:
        return False
    # compared as datetimes (microsecond precision), as the SQL storages' timestamp column is
    if f.created_after and not datetime_from_timestamp(i.ts) > f.created_after:
        return False
    if f.created_before and not datetime_from_timestamp(i.ts) < f.created_before:
        return False
    if f.backfill_ids and i.id not in f.backfill_ids:
        return False
    if f.selector_id and i.sel != f.selector_id:
        return False
    if f.job_name and i.job != f.job_name:
        return False
    if f.tags:
        if i.tags is None:
            return None
        return _tags_match(i.tags, f.tags)
    return True


class BackfillStore:
    """Backfill objects in a bucket (see module docstring). Used by the run storages."""

    def __init__(self, store: BucketStore) -> None:
        self.store = store
        self._lock = threading.Lock()
        # key -> (generation, backfill); bodies of listed backfills cached by generation
        self._cache: dict[str, tuple[int, PartitionBackfill]] = {}

    def _remember(self, key: str, gen: int, b: PartitionBackfill) -> None:
        with self._lock:
            self._cache[key] = (gen, b)

    # ---- writes -------------------------------------------------------------------------

    def add(self, b: PartitionBackfill) -> None:
        key = backfill_key(b.backfill_id)
        try:
            gen = self.store.write(
                key,
                serialize_value(b).encode(),
                if_generation_match=0,
                metadata=_meta(b, time.time_ns()),
            )
        except PreconditionFailed as e:
            raise DagsterInvariantViolationError(
                f"Backfill {b.backfill_id} is already present in storage"
            ) from e
        self._remember(key, gen, b)

    def update(self, b: PartitionBackfill) -> None:
        key = backfill_key(b.backfill_id)
        for attempt in range(CAS_ATTEMPTS):
            info = next(iter(self.store.list(key)), None)
            if info is None or info.key != key:
                raise DagsterInvariantViolationError(
                    f"Backfill {b.backfill_id} is not present in storage"
                )
            idx = _BIdx.from_info(info)
            seq = idx.seq if idx else time.time_ns()
            try:
                gen = self.store.write(
                    key,
                    serialize_value(b).encode(),
                    if_generation_match=info.generation,
                    metadata=_meta(b, seq),
                )
            except PreconditionFailed:
                time.sleep(min(0.2, 0.005 * (2**attempt)))
                continue
            self._remember(key, gen, b)
            return
        raise DagsterInvariantViolationError(
            f"Backfill {b.backfill_id}: update lost the compare-and-swap {CAS_ATTEMPTS} times"
        )

    def wipe(self) -> None:
        self.store.delete_prefix(BACKFILLS_PREFIX)
        with self._lock:
            self._cache.clear()

    # ---- reads --------------------------------------------------------------------------

    def get(self, backfill_id: str) -> PartitionBackfill | None:
        key = backfill_key(backfill_id)
        got = self.store.read(key)
        if got is None:
            with self._lock:
                self._cache.pop(key, None)
            return None
        return self._parse(key, *got)

    def _parse(self, key: str, data: bytes, gen: int) -> PartitionBackfill:
        with self._lock:
            hit = self._cache.get(key)
        if hit and hit[0] == gen:
            return hit[1]
        b = deserialize_value(data.decode(), PartitionBackfill)
        self._remember(key, gen, b)
        return b

    def _bodies(self, idxs: Sequence[_BIdx]) -> dict[str, PartitionBackfill]:
        with self._lock:
            stale = [i.key for i in idxs if self._cache.get(i.key, (None,))[0] != i.generation]
        for key, val in self.store.read_many(stale).items():
            if val is not None:
                self._parse(key, *val)
        with self._lock:
            return {i.key: self._cache[i.key][1] for i in idxs if i.key in self._cache}

    def _index(self) -> list[_BIdx]:
        out = []
        for o in self.store.list(BACKFILLS_PREFIX):
            i = _BIdx.from_info(o)
            if i is not None:
                out.append(i)
        live = {i.key for i in out}
        with self._lock:
            for k in [k for k in self._cache if k not in live]:
                del self._cache[k]
        out.sort(key=lambda i: (i.seq, i.id), reverse=True)  # newest first
        return out

    def _select(
        self, filters: BulkActionsFilter | None, cursor: str | None, limit: int | None
    ) -> list[_BIdx]:
        f = filters or BulkActionsFilter()
        idxs = self._index()
        if cursor:
            anchor = next((i for i in idxs if i.id == cursor), None)
            if anchor is not None:
                idxs = [i for i in idxs if (i.seq, i.id) < (anchor.seq, anchor.id)]
        chosen: list[_BIdx] = []
        undecided: list[_BIdx] = []
        for i in idxs:
            m = _idx_matches(i, f)
            if m is None:
                undecided.append(i)
            elif m:
                chosen.append(i)
        if undecided:
            bodies = self._bodies(undecided)
            for i in undecided:
                b = bodies.get(i.key)
                if b is not None and _tags_match(b.tags or {}, f.tags or {}):
                    chosen.append(i)
            chosen.sort(key=lambda i: (i.seq, i.id), reverse=True)
        if limit:
            chosen = chosen[:limit]
        return chosen

    def get_many(
        self,
        filters: BulkActionsFilter | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        status: BulkActionStatus | None = None,
    ) -> Sequence[PartitionBackfill]:
        if status is not None and filters is not None:
            raise DagsterInvariantViolationError(
                "Cannot provide status and filters to get_backfills. Please use filters rather"
                " than status."
            )
        if status is not None:
            filters = BulkActionsFilter(statuses=[status])
        chosen = self._select(filters, cursor, limit)
        bodies = self._bodies(chosen)
        return [bodies[i.key] for i in chosen if i.key in bodies]

    def count(self, filters: BulkActionsFilter | None = None) -> int:
        return len(self._select(filters, None, None))


class BackfillMixin:
    """RunStorage backfill methods over a ``BackfillStore`` at ``self.backfills``."""

    SUPPORTS_BACKFILLS = True
    backfills: BackfillStore

    def get_backfills(self, filters=None, cursor=None, limit=None, status=None):
        return self.backfills.get_many(filters, cursor, limit, status)

    def get_backfills_count(self, filters=None) -> int:
        return self.backfills.count(filters)

    def get_backfill(self, backfill_id: str):
        return self.backfills.get(backfill_id)

    def add_backfill(self, partition_backfill) -> None:
        self.backfills.add(partition_backfill)

    def update_backfill(self, partition_backfill) -> None:
        self.backfills.update(partition_backfill)
