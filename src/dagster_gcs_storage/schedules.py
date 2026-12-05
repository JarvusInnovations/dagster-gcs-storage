"""Schedule storage: instigator state, ticks and automation evaluations in the bucket.

Layout under the configured prefix:

    schedules/instigators/<quoted selector_id>.json
        one object per schedule or sensor: serialized InstigatorState; type, status and
        repository ids in custom metadata, so ``all_instigator_state`` filters from a listing
    schedules/tick-slots/<nnnn>
        create-only, one per instigator that has ticked: claims tick slot nnnn (0-4095) for the
        instigator's selector id (in metadata too). The slot is part of every tick id, so a tick
        can be found from its id alone (``get_tick``)
    schedules/ticks/<nnnn>/<first tick id, 20 digits>.json
        a tick page: up to PAGE_TICKS ticks of one instigator, oldest first. Only the newest page
        of a slot takes new ticks; a full page is left as it is and a new one started. Metadata
        holds the page's tick count, timestamp range, id range and statuses
    schedules/evaluations/<evaluation id, 20 digits>.json
        the automation condition evaluations written for one evaluation id, keyed by entity key

**Tick volume.** A sensor that ticks every 30 s produces 2,880 ticks a day. One object per tick
would leave 2,880 small objects a day per sensor (20,160 under Dagster's default 7-day retention
for skipped sensor ticks, and every success forever). Pages hold 100 ticks, so the same sensor
leaves 29 objects a day, and purging rewrites or deletes whole pages; when a purge leaves
neighbouring old pages small, it merges them, so the page count follows the ticks that survive
retention (about one object per 100 retained ticks).

**Request cost per tick** (steady state, in the daemon process that writes the ticks; it caches
the newest page and its generation): ``create_tick`` 1 write (a compare-and-swap on the newest
page with the cached generation) and ``update_tick`` 1 write each (the daemon writes a tick 1 to 3
times). A cache miss or a conflict adds a list and a read. A new page every 100 ticks is a
create-only write instead. ``purge_ticks``, which the sensor daemon calls after every tick, lists
the slot at most once per PURGE_INTERVAL seconds per process and is free otherwise. Reads:
``get_ticks`` 1 list plus a read of each page it needs that is not cached at its current
generation (the newest page only, for the UI's and the daemon's "latest ticks" queries).

**Tick ids** are ``(milliseconds << 20) | (slot << 8) | sequence``: they increase within an
instigator (each new id is above the newest stored one), are unique across instigators (distinct
slots), stay below 2**63, and carry the slot. One writer per instigator is assumed, as Dagster's
daemons guarantee: two processes creating ticks for the same instigator at once could both start
a new page with the same first id.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from dagster._core.definitions.asset_key import EntityKey, entity_key_from_db_string
from dagster._core.definitions.declarative_automation.serialized_objects import (
    AutomationConditionEvaluationWithRunIds,
)
from dagster._core.definitions.run_request import InstigatorType
from dagster._core.errors import DagsterInvariantViolationError
from dagster._core.scheduler.instigation import (
    AutoMaterializeAssetEvaluationRecord,
    InstigatorState,
    InstigatorStatus,
    InstigatorTick,
    InstigatorTickSummary,
    TickData,
    TickStatus,
)
from dagster._core.storage.schedules.base import ScheduleStorage
from dagster._serdes import ConfigurableClass, deserialize_value, serialize_value

from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed

INSTIGATORS_PREFIX = "schedules/instigators/"
SLOTS_PREFIX = "schedules/tick-slots/"
TICKS_PREFIX = "schedules/ticks/"
EVALS_PREFIX = "schedules/evaluations/"
META = "dgs"
PAGE_TICKS = 100
#: a page whose body would grow past this many bytes is closed early
PAGE_BYTES = 512 * 1024
NUM_SLOTS = 4096
#: purge_ticks lists a slot at most this often per process (retention needs no more)
PURGE_INTERVAL = 300.0
CAS_ATTEMPTS = 30
#: metadata values above this size are left out (GCS allows 8 KiB of custom metadata in all)
MAX_META = 6000


def _backoff(attempt: int) -> None:
    time.sleep(min(0.2, 0.005 * (2**attempt)))


def _meta_of(o: ObjectInfo) -> dict | None:
    raw = (o.metadata or {}).get(META)
    return json.loads(raw) if raw else None


def _dump_meta(m: dict) -> dict[str, str]:
    return {META: json.dumps(m, separators=(",", ":"))}


def instigator_key(selector_id: str) -> str:
    return f"{INSTIGATORS_PREFIX}{quote(selector_id, safe='')}.json"


def slot_of(tick_id: int) -> int:
    return (tick_id >> 8) & (NUM_SLOTS - 1)


def next_tick_id(slot: int, last: int, now_ms: int | None = None) -> int:
    """A tick id above ``last`` (the slot's highest stored id, 0 for none) carrying ``slot``."""
    ms = int(time.time() * 1000) if now_ms is None else now_ms
    base = (ms << 20) | (slot << 8)
    if base > last:
        return base
    nxt = last + 1
    if slot_of(nxt) != slot:  # sequence overflowed into the slot bits: next millisecond
        nxt = (((last >> 20) + 1) << 20) | (slot << 8)
    return nxt


def page_key(slot: int, first_id: int) -> str:
    return f"{TICKS_PREFIX}{slot:04d}/{first_id:020d}.json"


class _Page:
    """A parsed tick page. ``ticks`` rows are [tick_id, timestamp, status, serialized TickData]."""

    def __init__(self, key: str, generation: int, sel: str, ticks: list[list]) -> None:
        self.key = key
        self.generation = generation
        self.sel = sel
        self.ticks = ticks

    @property
    def last_id(self) -> int:
        return max((t[0] for t in self.ticks), default=0)

    def body(self) -> bytes:
        return json.dumps({"sel": self.sel, "ticks": self.ticks}, separators=(",", ":")).encode()

    def meta(self) -> dict[str, str]:
        ts = [t[1] for t in self.ticks]
        ids = [t[0] for t in self.ticks]
        return _dump_meta(
            {
                "n": len(self.ticks),
                "lo": min(ts, default=None),
                "hi": max(ts, default=None),
                "first": min(ids, default=None),
                "last": max(ids, default=None),
                "st": sorted({t[2] for t in self.ticks}),
            }
        )


def _round_trip(state: InstigatorState) -> InstigatorState:
    return deserialize_value(serialize_value(state), InstigatorState)


def _tick(row: list) -> InstigatorTick:
    return InstigatorTick(row[0], deserialize_value(row[3], TickData))


class GCSScheduleStorage(ScheduleStorage, ConfigurableClass):
    """ScheduleStorage over a BucketStore (see module docstring)."""

    def __init__(self, store: BucketStore, inst_data=None) -> None:
        self.store = store
        self._inst_data = inst_data
        self._lock = threading.Lock()
        self._slots: dict[str, int] = {}  # selector key -> slot
        self._pages: dict[str, _Page] = {}  # page key -> parsed page, at its generation
        self._newest: dict[int, str] = {}  # slot -> key of its newest page, as last written here
        self._states: dict[str, tuple[int, InstigatorState]] = {}  # key -> (gen, state)
        self._state_gens: dict[str, int] = {}
        self._purged: dict[int, float] = {}  # slot -> monotonic time of the last purge listing

    # ConfigurableClass, so that it can also be configured on its own if wanted
    @property
    def inst_data(self):
        return self._inst_data

    @classmethod
    def config_type(cls):
        return {}

    @classmethod
    def from_config_value(cls, inst_data, config_value):  # ty: ignore[invalid-method-override]
        raise NotImplementedError("configure GCSDagsterStorage instead")

    # ---- instigator state ---------------------------------------------------------------

    def _state_meta(self, state: InstigatorState) -> dict[str, str]:
        return _dump_meta(
            {
                "sel": state.selector_id,
                "origin": state.instigator_origin_id,
                "repo_origin": state.repository_origin_id,
                "repo_sel": state.repository_selector_id,
                "type": state.instigator_type.value,
                "status": state.status.value,
            }
        )

    def _parse_state(self, key: str, data: bytes, gen: int) -> InstigatorState:
        with self._lock:
            hit = self._states.get(key)
        if hit and hit[0] == gen:
            return hit[1]
        state = deserialize_value(data.decode(), InstigatorState)
        with self._lock:
            self._states[key] = (gen, state)
        return state

    def all_instigator_state(
        self,
        repository_origin_id: str | None = None,
        repository_selector_id: str | None = None,
        instigator_type: InstigatorType | None = None,
        instigator_statuses: set[InstigatorStatus] | None = None,
    ) -> Sequence[InstigatorState]:
        chosen: list[ObjectInfo] = []
        statuses = {s.value for s in instigator_statuses} if instigator_statuses else None
        for o in self.store.list(INSTIGATORS_PREFIX):
            m = _meta_of(o)
            if m is None:
                continue
            if repository_selector_id and m["repo_sel"] != repository_selector_id:
                continue
            if (
                repository_origin_id
                and not repository_selector_id
                and m["repo_origin"] != repository_origin_id
            ):
                continue
            if instigator_type and m["type"] != instigator_type.value:
                continue
            if statuses and m["status"] not in statuses:
                continue
            chosen.append(o)
        with self._lock:
            stale = [o.key for o in chosen if self._states.get(o.key, (None,))[0] != o.generation]
        for key, val in self.store.read_many(stale).items():
            if val is not None:
                self._parse_state(key, *val)
        with self._lock:
            return [self._states[o.key][1] for o in chosen if o.key in self._states]

    def get_instigator_state(self, origin_id: str, selector_id: str) -> InstigatorState | None:
        key = instigator_key(selector_id)
        got = self.store.read(key)
        if got is None:
            return None
        return self._parse_state(key, *got)

    def add_instigator_state(self, state: InstigatorState) -> InstigatorState:
        key = instigator_key(state.selector_id)
        state = _round_trip(state)  # cache and index what a read returns (status back-compat)
        try:
            gen = self.store.write(
                key,
                serialize_value(state).encode(),
                if_generation_match=0,
                metadata=self._state_meta(state),
            )
        except PreconditionFailed as e:
            raise DagsterInvariantViolationError(
                f"InstigatorState {state.instigator_origin_id} is already present in storage"
            ) from e
        with self._lock:
            self._states[key] = (gen, state)
        return state

    def _current_gen(self, key: str) -> int | None:
        info = next(iter(self.store.list(key)), None)
        return info.generation if info is not None and info.key == key else None

    def update_instigator_state(self, state: InstigatorState) -> InstigatorState:
        # Last writer wins, as with the SQL storages; the precondition only makes sure the state
        # still exists (an update never recreates a deleted instigator). One write when this
        # process wrote or read the state last; otherwise a list first.
        key = instigator_key(state.selector_id)
        state = _round_trip(state)
        with self._lock:
            hit = self._states.get(key)
        gen = hit[0] if hit else None
        for attempt in range(CAS_ATTEMPTS):
            if gen is None:
                gen = self._current_gen(key)
                if gen is None:
                    raise DagsterInvariantViolationError(
                        f"InstigatorState {state.instigator_origin_id} is not present in storage"
                    )
            try:
                new_gen = self.store.write(
                    key,
                    serialize_value(state).encode(),
                    if_generation_match=gen,
                    metadata=self._state_meta(state),
                )
            except PreconditionFailed:
                gen = None
                _backoff(attempt)
                continue
            with self._lock:
                self._states[key] = (new_gen, state)
            return state
        raise DagsterInvariantViolationError(f"InstigatorState {state.selector_id}: update raced")

    def delete_instigator_state(self, origin_id: str, selector_id: str) -> None:
        key = instigator_key(selector_id)
        if self._current_gen(key) is None:
            raise DagsterInvariantViolationError(
                f"InstigatorState {origin_id} is not present in storage"
            )
        self.store.delete(key)
        with self._lock:
            self._states.pop(key, None)

    # ---- tick slots ---------------------------------------------------------------------

    def _refresh_slots(self) -> dict[int, str]:
        taken: dict[int, str] = {}
        for o in self.store.list(SLOTS_PREFIX):
            m = _meta_of(o)
            try:
                n = int(o.key[len(SLOTS_PREFIX) :])
            except ValueError:
                continue
            if m is not None:
                taken[n] = m["sel"]
        with self._lock:
            for n, sel in taken.items():
                self._slots[sel] = n
        return taken

    def _slot(self, sel: str, create: bool) -> int | None:
        with self._lock:
            if sel in self._slots:
                return self._slots[sel]
        for _ in range(NUM_SLOTS):
            taken = self._refresh_slots()
            with self._lock:
                if sel in self._slots:
                    return self._slots[sel]
            if not create:
                return None
            if len(taken) >= NUM_SLOTS:
                raise DagsterInvariantViolationError("all tick slots are taken")
            n = int(hashlib.sha1(sel.encode()).hexdigest()[:8], 16) % NUM_SLOTS
            while n in taken:
                n = (n + 1) % NUM_SLOTS
            try:
                self.store.write(
                    f"{SLOTS_PREFIX}{n:04d}",
                    sel.encode(),
                    if_generation_match=0,
                    metadata=_dump_meta({"sel": sel}),
                )
            except PreconditionFailed:
                continue  # someone took it: list again
            with self._lock:
                self._slots[sel] = n
            return n
        raise DagsterInvariantViolationError(f"could not claim a tick slot for {sel}")

    # ---- tick pages ---------------------------------------------------------------------

    def _list_pages(self, slot: int) -> list[ObjectInfo]:
        return [o for o in self.store.list(f"{TICKS_PREFIX}{slot:04d}/") if o.key.endswith(".json")]

    def _load(self, infos: Sequence[ObjectInfo]) -> dict[str, _Page]:
        with self._lock:
            stale = [o.key for o in infos if self._pages.get(o.key) is None
                     or self._pages[o.key].generation != o.generation]
        for key, val in self.store.read_many(stale).items():
            if val is None:
                continue
            d = json.loads(val[0])
            with self._lock:
                self._pages[key] = _Page(key, val[1], d["sel"], d["ticks"])
        with self._lock:
            return {o.key: self._pages[o.key] for o in infos if o.key in self._pages}

    def _write_page(self, page: _Page, if_generation_match: int) -> None:
        gen = self.store.write(
            page.key, page.body(), if_generation_match=if_generation_match, metadata=page.meta()
        )
        page.generation = gen
        with self._lock:
            self._pages[page.key] = page

    def _newest_page(self, slot: int, fresh: bool) -> _Page | None:
        """The slot's newest page: from this process's cache, or (fresh) from a listing."""
        if not fresh:
            with self._lock:
                key = self._newest.get(slot)
                page = self._pages.get(key) if key else None
            if page is not None:
                return page
        infos = self._list_pages(slot)
        if not infos:
            return None
        newest = infos[-1]
        page = self._load([newest]).get(newest.key)
        if page is not None:
            with self._lock:
                self._newest[slot] = page.key
        return page

    def create_tick(self, tick_data: TickData) -> InstigatorTick:
        sel = tick_data.selector_id or tick_data.instigator_origin_id
        slot = self._slot(sel, create=True)
        assert slot is not None
        body = serialize_value(tick_data)
        fresh = False
        for attempt in range(CAS_ATTEMPTS):
            newest = self._newest_page(slot, fresh)
            last = newest.last_id if newest else 0
            tick_id = next_tick_id(slot, last)
            row = [tick_id, tick_data.timestamp, tick_data.status.value, body]
            try:
                if (
                    newest is None
                    or len(newest.ticks) >= PAGE_TICKS
                    or len(newest.body()) + len(body) > PAGE_BYTES
                ):
                    page = _Page(page_key(slot, tick_id), 0, sel, [row])
                    self._write_page(page, 0)
                else:
                    page = _Page(newest.key, newest.generation, sel, [*newest.ticks, row])
                    self._write_page(page, newest.generation)
            except PreconditionFailed:
                fresh = True
                _backoff(attempt)
                continue
            with self._lock:
                self._newest[slot] = page.key
            return InstigatorTick(tick_id, tick_data)
        raise DagsterInvariantViolationError(f"Unable to insert InstigatorTick for {sel} in storage")

    def _page_for(self, slot: int, tick_id: int, fresh: bool) -> _Page | None:
        if not fresh:
            with self._lock:
                key = self._newest.get(slot)
                page = self._pages.get(key) if key else None
            if page is not None and any(t[0] == tick_id for t in page.ticks):
                return page
        infos = [o for o in self._list_pages(slot) if o.key <= page_key(slot, tick_id)]
        if not infos:
            return None
        page = self._load([infos[-1]]).get(infos[-1].key)
        return page if page is not None and any(t[0] == tick_id for t in page.ticks) else None

    def update_tick(self, tick: InstigatorTick) -> InstigatorTick:
        slot = slot_of(tick.tick_id)
        body = serialize_value(tick.tick_data)
        fresh = False
        for attempt in range(CAS_ATTEMPTS):
            page = self._page_for(slot, tick.tick_id, fresh)
            if page is None:
                return tick  # as with SQL: updating a tick that is not stored changes nothing
            rows = [
                [t[0], tick.timestamp, tick.status.value, body] if t[0] == tick.tick_id else t
                for t in page.ticks
            ]
            new = _Page(page.key, page.generation, page.sel, rows)
            try:
                self._write_page(new, page.generation)
            except PreconditionFailed:
                fresh = True
                _backoff(attempt)
                continue
            return tick
        raise DagsterInvariantViolationError(f"InstigatorTick {tick.tick_id}: update raced")

    def _slot_ticks(
        self,
        slot: int,
        before: float | None,
        after: float | None,
        limit: int | None,
        statuses: Sequence[TickStatus] | None,
    ) -> list[list]:
        want = {s.value for s in statuses} if statuses else None
        infos = self._list_pages(slot)
        rows: list[list] = []
        for o in reversed(infos):  # newest page first
            m = _meta_of(o) or {}
            if m.get("n") == 0:
                continue
            if want is not None and m.get("st") is not None and not want & set(m["st"]):
                continue
            if after is not None and m.get("hi") is not None and m["hi"] <= after:
                continue
            if before is not None and m.get("lo") is not None and m["lo"] >= before:
                continue
            if limit and len(rows) >= limit:
                kth = sorted((r[1] for r in rows), reverse=True)[limit - 1]
                if m.get("hi") is not None and m["hi"] < kth:
                    break
            page = self._load([o]).get(o.key)
            if page is None:
                continue
            for t in page.ticks:
                if want is not None and t[2] not in want:
                    continue
                if before is not None and not t[1] < before:
                    continue
                if after is not None and not t[1] > after:
                    continue
                rows.append(t)
        rows.sort(key=lambda r: (r[1], r[0]), reverse=True)
        return rows[:limit] if limit else rows

    def get_ticks(
        self,
        origin_id: str,
        selector_id: str,
        before: float | None = None,
        after: float | None = None,
        limit: int | None = None,
        statuses: Sequence[TickStatus] | None = None,
    ) -> Sequence[InstigatorTick]:
        slot = self._slot(selector_id or origin_id, create=False)
        if slot is None:
            return []
        return [_tick(r) for r in self._slot_ticks(slot, before, after, limit, statuses)]

    def get_tick_summaries(
        self,
        origin_id: str,
        selector_id: str,
        before: float | None = None,
        after: float | None = None,
        limit: int | None = None,
        statuses: Sequence[TickStatus] | None = None,
    ) -> Sequence[InstigatorTickSummary]:
        slot = self._slot(selector_id or origin_id, create=False)
        if slot is None:
            return []
        out = []
        for r in self._slot_ticks(slot, before, after, limit, statuses):
            t = _tick(r)
            out.append(
                InstigatorTickSummary(
                    tick_id=t.tick_id,
                    instigator_origin_id=t.instigator_origin_id,
                    instigator_type=t.instigator_type,
                    status=t.status,
                    timestamp=round(t.timestamp, 6),  # the SQL timestamp column's precision
                )
            )
        return out

    @property
    def supports_batch_queries(self) -> bool:
        return True

    def get_batch_ticks(
        self,
        selector_ids: Sequence[str],
        limit: int | None = None,
        statuses: Sequence[TickStatus] | None = None,
    ) -> Mapping[str, Sequence[InstigatorTick]]:
        ids = list(dict.fromkeys(selector_ids))
        if not ids:
            return {}
        with ThreadPoolExecutor(max_workers=min(8, len(ids))) as pool:
            got = list(pool.map(lambda s: self.get_ticks(s, s, limit=limit, statuses=statuses), ids))
        return {s: ticks for s, ticks in zip(ids, got) if ticks}

    def get_tick(self, tick_id: int) -> InstigatorTick:
        found = self.get_ticks_by_ids([tick_id])
        if not found:
            raise DagsterInvariantViolationError(
                f"InstigatorTick {tick_id} is not present in storage"
            )
        return found[0]

    def get_ticks_by_ids(self, tick_ids: Sequence[int]) -> Sequence[InstigatorTick]:
        out = []
        by_slot: dict[int, set[int]] = {}
        for t in tick_ids:
            by_slot.setdefault(slot_of(t), set()).add(t)
        for slot, ids in by_slot.items():
            infos = self._list_pages(slot)
            need = []
            for o in infos:
                m = _meta_of(o) or {}
                if m.get("first") is None:
                    continue
                if any(m["first"] <= i <= m["last"] for i in ids):
                    need.append(o)
            for page in self._load(need).values():
                out.extend(_tick(t) for t in page.ticks if t[0] in ids)
        return out

    def purge_ticks(
        self,
        origin_id: str,
        selector_id: str,
        before: float,
        tick_statuses: Sequence[TickStatus] | None = None,
    ) -> None:
        slot = self._slot(selector_id or origin_id, create=False)
        if slot is None:
            return
        now = time.monotonic()
        with self._lock:
            last = self._purged.get(slot)
            if last is not None and now - last < PURGE_INTERVAL:
                return
            self._purged[slot] = now
        self._purge_slot(slot, before, tick_statuses)

    def _purge_slot(
        self, slot: int, before: float, tick_statuses: Sequence[TickStatus] | None
    ) -> None:
        want = {s.value for s in tick_statuses} if tick_statuses else None
        infos = self._list_pages(slot)
        if not infos:
            return
        newest_key = infos[-1].key
        touched: list[_Page] = []
        for o in infos:
            m = _meta_of(o) or {}
            if m.get("lo") is None or m["lo"] >= before:
                continue
            if want is not None and not want & set(m.get("st") or []):
                continue
            page = self._load([o]).get(o.key)
            if page is None:
                continue
            keep = [
                t for t in page.ticks if not (t[1] < before and (want is None or t[2] in want))
            ]
            if len(keep) == len(page.ticks):
                continue
            touched.append(_Page(page.key, page.generation, page.sel, keep))
        # Compact: merge runs of neighbouring old pages (never the newest, which takes new
        # ticks) while they fit in one page, so pages thinned by purges (a page of skipped ticks
        # keeps its successes) do not pile up. Only pages that change are read or written.
        new = {p.key: p for p in touched}
        counts = {o.key: (_meta_of(o) or {}).get("n", 0) for o in infos}
        counts.update({k: len(p.ticks) for k, p in new.items()})
        gens = {o.key: o.generation for o in infos}
        groups: list[list[str]] = []
        for o in infos[:-1]:
            if groups and sum(counts[k] for k in groups[-1]) + counts[o.key] <= PAGE_TICKS:
                groups[-1].append(o.key)
            else:
                groups.append([o.key])
        if newest_key in new:
            groups.append([newest_key])
        for group in groups:
            if len(group) == 1 and group[0] not in new:
                continue
            loaded = self._load([o for o in infos if o.key in group and o.key not in new])
            pages = [new.get(k) or loaded.get(k) for k in group]
            if any(p is None for p in pages):
                continue  # gone meanwhile; the next purge sees the new state
            ticks = [t for p in pages for t in p.ticks]
            first = group[0]
            try:
                if not ticks and first != newest_key:
                    self.store.delete(first)
                else:
                    gen = new[first].generation if first in new else gens[first]
                    self._write_page(_Page(first, gen, pages[0].sel, ticks), gen)
            except PreconditionFailed:
                continue  # written meanwhile; the next purge picks it up
            for k in group[1:]:
                self.store.delete(k)
            with self._lock:
                for k in group if not ticks else group[1:]:
                    self._pages.pop(k, None)

    # ---- automation condition evaluations ----------------------------------------------

    def _eval_key(self, evaluation_id: int) -> str:
        return f"{EVALS_PREFIX}{evaluation_id:020d}.json"

    def add_auto_materialize_asset_evaluations(
        self,
        evaluation_id: int,
        asset_evaluations: Sequence[AutomationConditionEvaluationWithRunIds[EntityKey]],
    ) -> None:
        if not asset_evaluations:
            return
        key = self._eval_key(evaluation_id)
        for attempt in range(CAS_ATTEMPTS):
            got = self.store.read(key)
            doc = json.loads(got[0]) if got else {"ct": time.time(), "evals": {}}
            gen = got[1] if got else 0
            for ev in asset_evaluations:
                k = ev.key.to_db_string()
                prev = doc["evals"].get(k)
                row_id = prev[0] if prev else evaluation_id * 10000 + len(doc["evals"])
                doc["evals"][k] = [row_id, serialize_value(ev)]
            keys = sorted(doc["evals"])
            m = {"ct": doc["ct"]}
            if len(json.dumps(keys)) <= MAX_META:
                m["keys"] = keys
            try:
                self.store.write(
                    key, json.dumps(doc).encode(), if_generation_match=gen, metadata=_dump_meta(m)
                )
                return
            except PreconditionFailed:
                _backoff(attempt)
        raise DagsterInvariantViolationError(f"evaluation {evaluation_id}: write raced")

    def _eval_records(self, key: str, data: bytes) -> list[AutoMaterializeAssetEvaluationRecord]:
        doc = json.loads(data)
        evaluation_id = int(key[len(EVALS_PREFIX) :].split(".")[0])
        return [
            AutoMaterializeAssetEvaluationRecord(
                id=row_id,
                serialized_evaluation_body=body,
                evaluation_id=evaluation_id,
                timestamp=doc["ct"],
                key=entity_key_from_db_string(k),
            )
            for k, (row_id, body) in sorted(doc["evals"].items(), key=lambda kv: kv[1][0])
        ]

    def get_auto_materialize_asset_evaluations(
        self, key, limit: int, cursor: int | None = None
    ) -> Sequence[AutoMaterializeAssetEvaluationRecord]:
        k = key.to_db_string()
        out = []
        for o in reversed(list(self.store.list(EVALS_PREFIX))):
            evaluation_id = int(o.key[len(EVALS_PREFIX) :].split(".")[0])
            if cursor is not None and not evaluation_id < cursor:
                continue
            m = _meta_of(o) or {}
            if "keys" in m and k not in m["keys"]:
                continue
            got = self.store.read(o.key)
            if got is None:
                continue
            out.extend(r for r in self._eval_records(o.key, got[0]) if r.key.to_db_string() == k)
            if len(out) >= limit:
                break
        return out[:limit]

    def get_auto_materialize_evaluations_for_evaluation_id(
        self, evaluation_id: int
    ) -> Sequence[AutoMaterializeAssetEvaluationRecord]:
        key = self._eval_key(evaluation_id)
        got = self.store.read(key)
        return self._eval_records(key, got[0]) if got else []

    def purge_asset_evaluations(self, before: float) -> None:
        for o in list(self.store.list(EVALS_PREFIX)):
            m = _meta_of(o) or {}
            if m.get("ct") is not None and m["ct"] < before:
                self.store.delete(o.key)

    # ---- lifecycle ----------------------------------------------------------------------

    def wipe(self) -> None:
        for prefix in (INSTIGATORS_PREFIX, SLOTS_PREFIX, TICKS_PREFIX, EVALS_PREFIX):
            self.store.delete_prefix(prefix)
        with self._lock:
            self._slots.clear()
            self._pages.clear()
            self._newest.clear()
            self._states.clear()
            self._purged.clear()

    def upgrade(self) -> None:
        pass
