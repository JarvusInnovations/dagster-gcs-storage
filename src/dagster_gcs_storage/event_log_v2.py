"""Event log, layout v2: buffered JSONL segments, generation-based ids, a "latest" object per asset.

Layout under the configured prefix:

    events/YYYY/MM/DD/<run dir>/<writer>-<seq>.jsonl
        One immutable segment per flush per run, never rewritten. One line per event: the
        serialized EventLogEntry (scheme "generation"), or ``[storage_id, entry]`` when the id
        was assigned before the write (schemes "time" and "block"). YYYY/MM/DD is the run's
        creation date from its ``by-id/`` pointer, so a run that spans midnight stays under one
        date. <run dir> is the run id, or "_runless" (dated by flush) for events with no run.
        Custom metadata ``dgs`` = {"n": lines[, "min": id, "max": id]}.
    events/YYYY/MM/DD/<run dir>/~c-<generation>-<count>-<hash>.jsonl
        A compacted object: replaces segments of a finished run, keeping their names,
        generations and storage ids (written out on every line). Readers see the segments it
        names, never it (see compaction.py for the layout, the reader rules and why they hold).
    event-runs/<run_id>     date pointer for events of a run that has no ``by-id/`` pointer
    assets/latest/<quoted asset key>
        One small JSON document per asset key: the latest materialization, observation,
        planned materialization and failed materialization overall and per partition, and the
        latest freshness state change (``top.fresh``, which answers
        ``get_freshness_state_records``), kept up to date under compare-and-swap whenever a
        segment holding asset events is flushed. A document written before ``top.fresh``
        existed has no such entry and reads as "no freshness record".
        Custom metadata ``dgs`` = {"exists": 0|1}, so a listing answers all_asset_keys.
    assets/wipes/<quoted asset key>   wipe tombstones, as in layout v1
    gens/<generation, 19 digits>
        Claim marker of a segment generation, created once (create-only) by the writer right
        after the segment; body and metadata ``dgs`` = {"seg": <segment key>} name the segment
        that owns the generation. Deleted by compaction once no other segment can contest it,
        and with the segments it names by ``delete_events`` and ``wipe``.

Event ids (scheme "generation", the default): an event's storage_id is

    generation(segment) * 1000 + line          line in 0..999

GCS assigns the generation when the object is committed (today a microsecond timestamp, about
1.8e15), so ids sort by segment commit, then by position in the segment. A segment holds at most
1000 lines (longer flushes are split). The product stays below 2**63 while the generation is below
9.22e15 (a microsecond clock reaches that in 2262), and below 2**62 (the provisional range, see
below) until 4.6e15 (year 2116).

Generation claims: two segments whose writes commit in the same microsecond get the same
generation (measured on real GCS, about 1 in 1,900 segments at 500 writes/s), which would give
two events one storage id. So every generation is claimed: after a segment write returns
generation g, the writer creates ``gens/<g>`` create-only, naming the segment. If that fails, the
other segment owns g; the writer writes the same lines again under a new name (a new
generation; metadata ``re`` names the segment it replaces), claims that, and only then deletes
the losing segment. ``flush()`` returns only once its events sit in a claimed segment. Readers
use a segment only when it owns its generation: its marker names it (read by listing the marker
range, once per segment per process), or, in a listing of every segment, its generation is
unique and at least the settle window old (any rival committed at the same instant would be
listed too). A segment with no marker yet is pending: cursor reads wait for it, then stop below
it; other reads leave it out until it is claimed. A segment still without a marker
``CLAIM_DEADLINE_SECONDS`` after its generation is read as it is (its writer died between write
and claim, or it predates markers). A losing segment whose writer died before rewriting it is
ignored; ``repair_unclaimed`` rewrites it (compaction does, for the runs it compacts). Markers
are one small object per segment; compaction deletes those of the segments it replaces when its
listing of every segment shows no other segment with that generation (a leftover losing
segment would otherwise be read again without its marker; see compaction.py).

Buffering: each process buffers events and flushes them as one segment per run when
``flush_events`` events have accumulated, when the oldest has waited ``flush_seconds`` (a
background thread checks), immediately for run status changes, step terminal events and asset
materializations, observations and failed materializations, for events with no run, and on
``dispose()``, at interpreter exit and on SIGTERM (when the process has no SIGTERM handler of
its own). A buffered event has no generation yet, so reads in the
writing process include it with a provisional id (``2**62`` + a counter), which sorts after every
stored id. Any read that takes a storage-id cursor or id list first flushes this process's buffer
and maps provisional ids it had handed out to the real ids. A provisional id is not stable: the
same event reads back with its real id after the flush. ``read_mode="flush"`` instead flushes the
buffer before any read in the writing process, so every id a reader sees is final.

Settle window: GCS takes a segment's generation tens of milliseconds before the write completes,
so a segment still being written can carry a lower generation than one already listed. A reader
that tails "after cursor N" would pass it and never return it. Every cursor read (a read after a
storage-id cursor, ``get_maximum_record_id``) therefore returns only segments whose generation is
at least ``settle_seconds`` older than the server's clock at the time of the listing (a lower bound
on it, see ``bucket.ServerClock``); when the newest segment it would return is younger, it waits
until that one has settled and lists again. Segments this process wrote wait too: returning them
at once would let a cursor pass a lower generation another process is still writing. Reads
without a cursor return everything listed. ``settle_seconds=0`` turns the window off.

Cursor reads: the settle window is the fast path, not the guarantee. Within one process, each
scope of cursor reads (a run and an event type filter for ``get_records_for_run``; a query shape
for ``get_logs_for_all_runs_by_log_id`` and ascending ``get_event_records`` / ``fetch_*`` after a
cursor) keeps the names of the segments it has returned. Every cursor read also looks below its
cursor, ``relist_seconds`` (600 s) of generation deep, for visible segments it has not returned:
a segment that became listable later than any window. Their events are returned once, ahead of
the in-order ones (``late_segments="log"`` only logs them); the returned cursor stays the highest
in-order id. Run reads return them at once; global reads return them with the next read that
also has an in-order event, because some consumers require the cursor to move forward. The
listing already covers the whole scope (listings go by name, not generation), so looking below
the cursor costs no request. The first cursor read of a scope in a process counts everything at
or below its cursor as returned: a fresh process with only an integer cursor relies on the settle
window alone. Several independent tails of one scope in one process share the state, so a late
segment goes to the first of them that reads. Segments this process wrote are never late to it:
a cursor above one of them came from this process's own (possibly provisional) ids.
"""

from __future__ import annotations

import atexit
import gzip
import json
import logging
import os
import random
import signal
import threading
import time
import uuid
import weakref
from collections import OrderedDict, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, unquote

from dagster._core.assets import AssetDetails
from dagster._core.definitions.asset_key import AssetKey
from dagster._core.definitions.freshness import FreshnessStateRecord
from dagster._core.event_api import EventLogCursor, EventLogRecord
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
    PlannedMaterializationInfo,
)
from dagster._serdes import deserialize_value, serialize_value
from dagster._time import get_current_datetime, get_current_timestamp

from dagster_gcs_storage.bucket import BucketStore, ObjectInfo, PreconditionFailed
from dagster_gcs_storage.event_log import (
    EVENTS_PREFIX,
    RUNLESS_DIR,
    WIPES_PREFIX,
    GCSEventLogStorage,
    _cursor_id,
    _Ev,
)
from dagster_gcs_storage.runs_v2 import META_KEY, RunLocator, date_path

log = logging.getLogger(__name__)

LINE_FACTOR = 1000
SEGMENT_MAX_LINES = 1000
PROVISIONAL_BASE = 1 << 62
EVENT_RUNS_PREFIX = "event-runs/"
LATEST_PREFIX = "assets/latest/"
CAS_ATTEMPTS = 30
#: default settle window (seconds), from experiments/generation_order.py on real GCS (RESULTS.md)
DEFAULT_SETTLE_SECONDS = 0.5
#: default stretch below a cursor in which cursor reads look for segments they have not returned
#: (seconds of generation; see "Cursor reads" in the module docstring)
DEFAULT_RELIST_SECONDS = 600.0
GENS_PREFIX = "gens/"
#: digits of a generation in a marker name (zero-padded, so markers list in generation order)
GEN_WIDTH = 19
#: segments one flush writes for one chunk before giving up: one more per lost claim
CLAIM_ATTEMPTS = 20
#: a segment still without a marker this long (server clock) after its generation is read as
#: unclaimed: its writer died between the write and the claim, or it predates markers
CLAIM_DEADLINE_SECONDS = 30.0
#: a cursor read waits this long at most for an undecided claim, polling every CLAIM_POLL_SECONDS
CLAIM_WAIT_SECONDS = 2.0
CLAIM_POLL_SECONDS = 0.1
#: default minimum age (server clock) of the segments ``repair_unclaimed`` touches
REPAIR_MIN_AGE_SECONDS = 3600.0
#: name prefix of a compacted object in a run directory. "~" sorts after every character a
#: segment name starts with, so in one (ordered) listing a compacted object comes after the
#: segments it replaces (see "Compaction" in compaction.py)
COMPACT_MARK = "~c-"
#: times a read lists again when an object it listed is gone before it could be read (a
#: compaction replaced it in between)
RELIST_ATTEMPTS = 5


def is_compacted(key: str) -> bool:
    return key.rsplit("/", 1)[-1].startswith(COMPACT_MARK)


class _Vanished(Exception):
    """A listed segment or compacted object was gone when its body was read."""


class _Container:
    """A parsed compacted object: the segments it replaces (by their original names, with their
    original generations and id ranges) and their events, with their original storage ids."""

    __slots__ = ("events", "key", "replaces", "sources")

    def __init__(self, key: str, sources: list[ObjectInfo], events: dict[str, list[_Ev]],
                 replaces: list[str]) -> None:
        self.key = key
        self.sources = sources
        self.events = events
        self.replaces = replaces


def parse_container(key: str, data: bytes) -> tuple[dict, list[tuple[str, list[str]]]]:
    """(header, [(source name, [raw line, ...]), ...]) of a compacted object's body (gzip).
    Lines are ``<storage_id> TAB <serialized entry>``; header["sources"] rows are
    ``[base name, generation, min id, max id, lines]``, events grouped by source in that order."""
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    lines = data.decode().splitlines()
    header = json.loads(lines[0])
    directory = key.rsplit("/", 1)[0] + "/"
    out, i = [], 1
    for name, _gen, _lo, _hi, n in header["sources"]:
        out.append((directory + name, lines[i : i + n]))
        i += n
    return header, out

#: flushed as soon as they are stored, so they are durable before the run reports success
IMMEDIATE_TYPES = set(EVENT_TYPE_TO_PIPELINE_RUN_STATUS) | {
    DagsterEventType.STEP_SUCCESS,
    DagsterEventType.STEP_FAILURE,
    DagsterEventType.STEP_SKIPPED,
    DagsterEventType.STEP_UP_FOR_RETRY,
    DagsterEventType.ASSET_MATERIALIZATION,
    DagsterEventType.ASSET_OBSERVATION,
    DagsterEventType.ASSET_FAILED_TO_MATERIALIZE,
}
#: event type -> slot in the asset's latest document
LATEST_SLOTS = {
    DagsterEventType.ASSET_MATERIALIZATION: "mat",
    DagsterEventType.ASSET_OBSERVATION: "obs",
    DagsterEventType.ASSET_MATERIALIZATION_PLANNED: "planned",
    DagsterEventType.ASSET_FAILED_TO_MATERIALIZE: "failed",
}
FULL_ENTRY_SLOTS = {"mat", "obs", "failed"}
TAGGED_SLOTS = {"mat", "obs"}
#: entry in a latest document's "top" holding the asset's latest FRESHNESS_STATE_CHANGE event
#: (overall only, no partitions). Not a LATEST_SLOTS slot: it has no "parts" map and does not
#: make the asset exist.
FRESHNESS_SLOT = "fresh"


def generation_id(generation: int, line: int) -> int:
    return generation * LINE_FACTOR + line


def split_id(storage_id: int) -> tuple[int, int]:
    """(generation, line) of a generation-scheme storage id."""
    return divmod(storage_id, LINE_FACTOR)


def marker_key(generation: int) -> str:
    """The claim marker of a generation: whichever segment creates it owns the generation."""
    return f"{GENS_PREFIX}{generation:0{GEN_WIDTH}d}"


def latest_key(asset_key: AssetKey) -> str:
    return LATEST_PREFIX + quote(asset_key.to_string(), safe="")


def _new_doc(asset_key: AssetKey) -> dict:
    return {
        "key": asset_key.to_string(),
        "wiped_at": None,
        "first": None,
        "last_run": None,
        "top": {},
        "parts": {s: {} for s in LATEST_SLOTS.values()},
    }


def _exists(doc: dict) -> bool:
    return any(s in doc["top"] for s in ("mat", "obs", "planned"))


_live: weakref.WeakSet = weakref.WeakSet()


@atexit.register
def _flush_all_at_exit() -> None:
    for storage in list(_live):
        try:
            storage.flush(final=True)
        except Exception:  # never let exit hooks raise
            log.exception("dagster-gcs-storage: flush at exit failed")


_sigterm_pid = 0


def _on_sigterm(signum, frame) -> None:
    _flush_all_at_exit()
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    os.kill(os.getpid(), signal.SIGTERM)


def _install_sigterm_flush() -> None:
    """Flush on SIGTERM, then die of SIGTERM as before. Only when the process has no SIGTERM
    handler of its own (Python's default ends the process without running atexit hooks), and
    only from the main thread."""
    global _sigterm_pid
    if _sigterm_pid == os.getpid() or threading.current_thread() is not threading.main_thread():
        return
    try:
        if signal.getsignal(signal.SIGTERM) == signal.SIG_DFL:
            signal.signal(signal.SIGTERM, _on_sigterm)
        _sigterm_pid = os.getpid()
    except (ValueError, OSError):
        pass


class _Scope:
    """What cursor reads of one scope in this process have returned: the segments whose events
    they have handed out (or that lay at or below the cursor of the scope's first read), keyed
    to their generation. A scope is a run and an event type filter, or a global query shape."""

    __slots__ = ("floor", "reported", "returned")

    def __init__(self) -> None:
        self.returned: dict[str, int] = {}
        self.reported: set[str] = set()  # late segments already logged (global reads hold them)
        self.floor = -1  # generation below which the scope no longer keeps segment names


#: cursor scopes kept per process (least recently used dropped first)
MAX_SCOPES = 1024


class GCSEventLogStorageV2(GCSEventLogStorage):
    """Event log, layout v2 (see module docstring)."""

    def __init__(
        self,
        store: BucketStore,
        id_scheme: str = "generation",
        block_size: int = 100,
        flush_events: int = 50,
        flush_seconds: float = 2.0,
        latest_min_interval: float = 1.0,
        locator: RunLocator | None = None,
        read_mode: str = "buffer",
        flush_on_sigterm: bool = True,
        settle_seconds: float = DEFAULT_SETTLE_SECONDS,
        late_segments: str = "deliver",
        relist_seconds: float = DEFAULT_RELIST_SECONDS,
    ) -> None:
        if id_scheme not in ("generation", "time", "block"):
            raise ValueError(f"event_id_scheme {id_scheme!r} is not supported by layout v2")
        super().__init__(store, id_scheme="time" if id_scheme == "generation" else id_scheme,
                         block_size=block_size)
        if read_mode not in ("buffer", "flush"):
            raise ValueError(f"read_mode must be buffer or flush, not {read_mode!r}")
        self.read_mode = read_mode
        if late_segments not in ("deliver", "log"):
            raise ValueError(f"late_segments must be deliver or log, not {late_segments!r}")
        self.settle_seconds = max(0.0, float(settle_seconds))
        self.late_mode = late_segments
        self.relist_seconds = max(0.0, float(relist_seconds))
        self.id_scheme = id_scheme
        self.allocator = None if id_scheme == "generation" else self.allocator  # type: ignore[assignment]
        self.locator = locator or RunLocator(store)
        self.flush_events = max(1, min(flush_events, SEGMENT_MAX_LINES))
        self.flush_seconds = flush_seconds
        self.latest_min_interval = latest_min_interval
        self.segments_written = 0
        self.latest_writes = 0
        self.latest_conflicts = 0
        self.settle_waits = 0
        self.settle_wait_seconds = 0.0
        self.late_segments_detected = 0
        self.late_events_delivered = 0
        #: claim each segment's generation with a marker (see "Generation claims"); experiments
        #: switch it off to measure what it costs. Off, readers do not check markers either.
        self.claim_generations = True
        self.claims_lost = 0  # writes in this process that lost their claim and were rewritten
        self.claim_marker_lists = 0  # marker listings made by reads
        self.claim_waits = 0  # cursor reads that waited for an undecided claim
        self.segments_ignored = 0  # listed segments skipped because another segment owns the generation
        self.unclaimed_read = 0  # segments read without a marker (past CLAIM_DEADLINE_SECONDS)
        #: segment key -> owns its generation (True) or lost it (False); both are final
        self._claimed: dict[str, bool] = {}
        self._scopes: OrderedDict[tuple, _Scope] = OrderedDict()
        self._known: set[str] = set()  # segment keys listed by any cursor read in this process
        self._own: set[str] = set()  # segments this process wrote: never late to itself
        self._scope_lock = threading.Lock()
        #: compacted objects read by this process (immutable once written)
        self._containers: dict[str, _Container] = {}
        self.containers_read = 0
        self.relists = 0  # reads that listed again because a listed object had gone
        #: tests only: before every read of segments, compact every run (age 0, any status);
        #: see tests/conftest.py COMPACT_EAGER
        self.compact_eager = False
        self._in_compaction = threading.local()

        self._buf_lock = threading.RLock()
        self._flush_lock = threading.RLock()
        self._pending: list[tuple[EventLogEntry, int]] = []  # (entry, provisional or real id)
        self._pending_pid = os.getpid()
        self._oldest_pending = 0.0
        self._prov_next = PROVISIONAL_BASE
        self._prov_map: dict[int, int] = {}
        self._writer = ""
        self._seq = 0
        self._dates: dict[str, str] = {}
        self._segs: dict[str, list[_Ev]] = {}
        self._latest_lock = threading.Lock()
        self._latest_pending: dict[AssetKey, list[_Ev]] = defaultdict(list)
        # batches taken off the queue whose compare-and-swap has not finished yet
        self._latest_inflight: dict[int, tuple[AssetKey, list[_Ev]]] = {}
        self._latest_last_write: dict[AssetKey, float] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        _live.add(self)
        if flush_on_sigterm:
            _install_sigterm_flush()

    # ---- dates and object names ---------------------------------------------------------

    def _writer_id(self) -> str:
        pid = os.getpid()
        if not self._writer.startswith(f"{pid}-"):
            self._writer, self._seq = f"{pid}-{uuid.uuid4().hex[:8]}", 0
        return self._writer

    def _date_for_write(self, run_id: str) -> str:
        if not run_id:
            return date_path(get_current_datetime())
        if run_id in self._dates:
            return self._dates[run_id]
        found = self.locator.locate(run_id)
        if found:
            date = found[0]
        else:
            key = EVENT_RUNS_PREFIX + run_id
            got = self.store.read(key)
            if got is None:
                date = date_path(get_current_datetime())
                try:
                    self.store.write(key, date.encode(), if_generation_match=0)
                except PreconditionFailed:
                    got = self.store.read(key)
            if got is not None:
                date = got[0].decode()
        self._dates[run_id] = date
        return date

    def _run_prefixes(self, run_id: str) -> list[str]:
        """Prefixes that can hold this run's segments."""
        out = []
        found = self.locator.locate(run_id)
        if found:
            out.append(f"{EVENTS_PREFIX}{found[0]}/{run_id}/")
        if run_id in self._dates:
            out.append(f"{EVENTS_PREFIX}{self._dates[run_id]}/{run_id}/")
        return list(dict.fromkeys(out))

    def _event_runs_prefix(self, run_id: str) -> str | None:
        got = self.store.read(EVENT_RUNS_PREFIX + run_id)
        return f"{EVENTS_PREFIX}{got[0].decode()}/{run_id}/" if got else None

    # ---- segments -----------------------------------------------------------------------

    @staticmethod
    def _seg_meta(o: ObjectInfo) -> dict:
        raw = (o.metadata or {}).get(META_KEY)
        return json.loads(raw) if raw else {}

    def _seg_bounds(self, o: ObjectInfo) -> tuple[int, int]:
        m = self._seg_meta(o)
        if "min" in m:
            return m["min"], m["max"]
        n = m.get("n", SEGMENT_MAX_LINES)
        return generation_id(o.generation, 0), generation_id(o.generation, n - 1)

    def _raw_segments(self, prefix: str) -> list[ObjectInfo]:
        """Every segment and compacted object under the prefix, as listed."""
        return [o for o in self.store.list(prefix) if o.key.endswith(".jsonl")]

    def _list_segments(self, prefix: str, need=None) -> list[ObjectInfo]:
        """The segments under the prefix as readers see them: compacted objects are expanded
        into the segments they replace (same names, generations and ids), and a listed segment
        that a compacted object replaces is left out (readers prefer the compacted object).
        ``need(info)`` (default: always) says whether a compacted object has to be read; one that
        is not read stands for its segments as one segment with the object's id range and its
        newest source generation, and must not be loaded (cursor reads pass it only when it lies
        wholly below the stretch they look at)."""
        return self._expand(self._raw_segments(prefix), need)

    def _container(self, o: ObjectInfo) -> _Container:
        hit = self._containers.get(o.key)
        if hit is not None:
            return hit
        got = self.store.read(o.key)
        if got is None:
            raise _Vanished(o.key)
        self.containers_read += 1
        header, groups = parse_container(o.key, got[0])
        sources, events = [], {}
        for (name, lines), (_, gen, lo, hi, n) in zip(groups, header["sources"]):
            meta = {META_KEY: json.dumps({"n": n, "min": lo, "max": hi}, separators=(",", ":"))}
            sources.append(ObjectInfo(name, gen, meta))
            evs = []
            for line in lines:
                sid, s = line.split("\t", 1)
                evs.append(_Ev(int(sid), deserialize_value(s, EventLogEntry)))
            events[name] = evs
        directory = o.key.rsplit("/", 1)[0] + "/"
        c = _Container(o.key, sources, events, [directory + k for k in header.get("replaces", [])])
        self._containers[o.key] = c
        return c

    def _expand(self, infos: Sequence[ObjectInfo], need=None) -> list[ObjectInfo]:
        conts = [o for o in infos if is_compacted(o.key)]
        if not conts:
            return list(infos)
        # Newest name first: a compacted object's name sorts after every object it replaces,
        # so a replaced one is skipped without reading it.
        conts.sort(key=lambda o: o.key, reverse=True)
        covered: set[str] = set()
        skip: set[str] = set()
        virtual: dict[str, ObjectInfo] = {}
        out: list[ObjectInfo] = []
        for o in conts:
            if o.key in skip:
                continue
            if need is not None and not need(o):
                m = self._seg_meta(o)
                out.append(ObjectInfo(o.key, m.get("g1", o.generation), o.metadata))
                self._claimed[o.key] = True
                continue
            c = self._container(o)
            skip.update(c.replaces)
            for src in c.sources:
                covered.add(src.key)
                if src.key not in virtual:
                    virtual[src.key] = src
                    self._claimed[src.key] = True  # compaction took only owners
                    self._segs.setdefault(src.key, c.events[src.key])
        out.extend(o for o in infos if not is_compacted(o.key) and o.key not in covered)
        out.extend(virtual.values())
        return out

    def _relisting(self, fn):
        """Run a read; if an object it listed was gone before it could be read (a compaction
        replaced it in between), list and read again. The compacted object that replaced it was
        written before it was deleted and sorts after it, so the next listing holds it."""
        for attempt in range(RELIST_ATTEMPTS):
            try:
                return fn()
            except _Vanished as e:
                self.relists += 1
                if attempt == RELIST_ATTEMPTS - 1:
                    raise RuntimeError(f"{e.args[0]} kept disappearing between list and read")
        raise AssertionError("unreachable")

    def _maybe_compact_eagerly(self) -> None:
        if not self.compact_eager or getattr(self._in_compaction, "on", False):
            return
        from dagster_gcs_storage.compaction import compact_event_log

        self._in_compaction.on = True
        try:
            compact_event_log(self, None, min_age_seconds=0, require_terminal=False,
                              _allow_young=True)
        finally:
            self._in_compaction.on = False

    def _load_segments(self, infos: Sequence[ObjectInfo]) -> list[_Ev]:
        # A compacted object that stood in for its segments unread (``_list_segments`` with
        # ``need``) is never loaded by the callers; should one be, load all its events.
        whole = [e for o in infos if is_compacted(o.key)
                 for evs in self._container(o).events.values() for e in evs]
        infos = [o for o in infos if not is_compacted(o.key)]
        missing = [o for o in infos if o.key not in self._segs]
        gens = {o.key: o.generation for o in missing}
        for key, val in self.store.read_many([o.key for o in missing]).items():
            if val is None:
                raise _Vanished(key)
            data, gen = val
            evs = []
            for i, line in enumerate(data.decode().splitlines()):
                if line.startswith("["):
                    sid, s = json.loads(line)
                else:
                    sid, s = generation_id(gens.get(key, gen), i), line
                evs.append(_Ev(sid, deserialize_value(s, EventLogEntry)))
            self._segs[key] = evs
        return [e for o in infos if o.key in self._segs for e in self._segs[o.key]] + whole

    def _pending_evs(self, run_id: str | None = None) -> list[_Ev]:
        if self.read_mode == "flush":
            with self._buf_lock:
                any_pending = bool(self._pending) and self._pending_pid == os.getpid()
            if any_pending:
                self.flush()
            return []
        with self._buf_lock:
            if self._pending_pid != os.getpid():
                return []
            return [
                _Ev(sid, e) for e, sid in self._pending if run_id is None or e.run_id == run_id
            ]

    def _run_infos(self, run_id: str) -> list[ObjectInfo]:
        if not run_id:
            return [o for o in self._list_segments(EVENTS_PREFIX) if f"/{RUNLESS_DIR}/" in o.key]
        infos = [o for p in self._run_prefixes(run_id) for o in self._list_segments(p)]
        if not infos:
            extra = self._event_runs_prefix(run_id)
            if extra:
                infos = self._list_segments(extra)
        return infos

    def _run_events(self, run_id: str) -> list[_Ev]:
        local = self._pending_evs(run_id)  # first: in flush mode this writes the buffer
        self._maybe_compact_eagerly()

        def read() -> list[_Ev]:
            t = time.monotonic()
            infos, _ = self._resolve(self._run_infos(run_id), t, complete=False)
            return self._load_segments(infos)

        out = self._relisting(read) + local
        out.sort(key=lambda e: e.storage_id)
        return out

    def _all_events(self, after: int | None = None) -> list[_Ev]:
        """Every event; with ``after``, a cursor read: only settled segments, nothing buffered."""
        local = self._pending_evs() if after is None else []
        self._maybe_compact_eagerly()

        def read() -> list[_Ev]:
            if after is None:
                t = time.monotonic()
                infos, _ = self._resolve(self._list_segments(EVENTS_PREFIX), t, complete=True)
            else:
                infos = self._settled_infos(
                    lambda: self._list_segments(
                        EVENTS_PREFIX, need=lambda c: self._seg_bounds(c)[1] > after
                    ),
                    after, complete=True,
                )
                infos = [o for o in infos if self._seg_bounds(o)[1] > after]
            return self._load_segments(infos)

        out = self._relisting(read) + local
        if after is not None:
            out = [e for e in out if e.storage_id > after]
        out.sort(key=lambda e: e.storage_id)
        return out

    # ---- settle window and late segments -------------------------------------------------

    def _settling(self) -> bool:
        return self.settle_seconds > 0 and self.allocator is None

    def _server_now(self, at: float) -> float:
        """A lower bound on the server's clock (epoch seconds) at monotonic time ``at``."""
        now = self.store.clock.now(at)
        if now is None:  # a store that reports no server time: fall back to the host clock
            now = time.time() - (time.monotonic() - at)
        return now

    def _cutoff(self, at: float) -> int:
        """The highest generation that has settled at monotonic time ``at``: the server's clock
        (lower bound) minus the settle window, in generation units (microseconds)."""
        return int((self._server_now(at) - self.settle_seconds) * 1e6)

    def _settled_infos(self, list_fn, after: int | None, complete: bool) -> list[ObjectInfo]:
        """List segments for a cursor read and keep the ones it may return: settled, and owning
        their generation. When the newest segment the read would return has not settled, wait
        until it has and list again (once). When a settled segment's claim is still undecided,
        wait for it (up to ``CLAIM_WAIT_SECONDS``, listing again each time); if it stays
        undecided, keep only what lies below it, so that no cursor passes it."""

        def above(o: ObjectInfo) -> bool:
            return after is None or self._seg_bounds(o)[1] > after

        waited = False
        deadline = time.monotonic() + CLAIM_WAIT_SECONDS
        while True:
            t = time.monotonic()
            infos = list_fn()
            if self._settling():
                cutoff = self._cutoff(t)
                newest = max((o.generation for o in infos if above(o)), default=None)
                if not waited and newest is not None and newest > cutoff:
                    waited = True
                    wait = min((newest - cutoff) / 1e6, self.settle_seconds + 1.0)
                    self.settle_waits += 1
                    self.settle_wait_seconds += wait
                    time.sleep(wait)
                    deadline = time.monotonic() + CLAIM_WAIT_SECONDS
                    continue
                infos = [o for o in infos if o.generation <= cutoff]
            visible, pending = self._resolve(infos, t, complete)
            pending = [o for o in pending if above(o)]
            if pending and time.monotonic() < deadline:
                self.claim_waits += 1
                time.sleep(CLAIM_POLL_SECONDS)
                continue
            if pending:
                floor = min(o.generation for o in pending)
                visible = [o for o in visible if o.generation < floor]
            return visible

    # ---- generation claims --------------------------------------------------------------

    def _claiming(self) -> bool:
        return self.claim_generations and self.allocator is None

    def _resolve(
        self, infos: Sequence[ObjectInfo], at: float, complete: bool
    ) -> tuple[list[ObjectInfo], list[ObjectInfo]]:
        """Split listed segments into (visible, pending) by who owns their generation.

        Visible: the segment owns its generation (its marker names it), or it is old enough to
        be read without a marker (see below). Ignored: another segment's marker holds the
        generation (a writer that lost the claim and is rewriting or died). Pending: no marker
        yet and too young to tell; a writer is between its segment write and its claim.

        A marker is read (by listing the marker range) only for a segment whose owner this
        process does not know yet, except when ``complete`` (the listing covers every segment
        under the prefix): then a segment whose generation is unique in the listing and at least
        the settle window old (server clock at the listing's start, ``at``) is taken as the
        owner without a read. Any other segment with that generation committed at the same
        instant and was therefore listable, by the window's own assumption, before the listing
        started; there is none, so nothing can take the generation from it.
        """
        if not self._claiming() or not infos:
            return list(infos), []
        now = self._server_now(at)
        rival_cut = int((now - (self.settle_seconds or DEFAULT_SETTLE_SECONDS)) * 1e6)
        unclaimed_cut = int((now - CLAIM_DEADLINE_SECONDS) * 1e6)
        counts = defaultdict(int)
        if complete:
            for o in infos:
                if not is_compacted(o.key):  # an unread compacted object: not a generation
                    counts[o.generation] += 1
        need: list[ObjectInfo] = []
        for o in infos:
            if o.key in self._claimed:
                continue
            if complete and counts[o.generation] == 1 and o.generation <= rival_cut:
                self._claimed[o.key] = True
            else:
                need.append(o)
        unclaimed: set[str] = set()
        pending: list[ObjectInfo] = []
        if need:
            owners = self._markers(min(o.generation for o in need), max(o.generation for o in need))
            for o in need:
                owner = owners.get(o.generation)
                if owner is not None:
                    self._claimed[o.key] = owner == o.key
                elif o.generation <= unclaimed_cut:
                    unclaimed.add(o.key)  # not cached: a repair may claim or rewrite it later
                else:
                    pending.append(o)
        visible = []
        for o in infos:
            if self._claimed.get(o.key) or o.key in unclaimed:
                visible.append(o)
            elif self._claimed.get(o.key) is False:
                self.segments_ignored += 1
        self.unclaimed_read += len(unclaimed)
        return visible, pending

    def _markers(self, lo: int, hi: int) -> dict[int, str]:
        """generation -> owning segment key, for the markers of generations lo..hi (one listing;
        the marker's metadata names its segment)."""
        self.claim_marker_lists += 1
        out = {}
        for o in self.store.list(GENS_PREFIX, start_offset=marker_key(lo),
                                 end_offset=marker_key(hi + 1)):
            seg = self._seg_meta(o).get("seg")
            if seg:
                out[int(o.key[len(GENS_PREFIX):])] = seg
        return out

    def _claim(self, generation: int, key: str) -> bool:
        """Create the generation's marker naming ``key``. True: the segment owns the generation;
        False: another segment does."""
        mk = marker_key(generation)
        unsure = False
        for _ in range(5):
            try:
                self.store.write(
                    mk, key.encode(), if_generation_match=0,
                    metadata={META_KEY: json.dumps({"seg": key}, separators=(",", ":"))},
                )
                return True
            except PreconditionFailed:
                if not unsure:
                    return False
            except Exception as e:  # outcome unknown (5xx, timeout): the marker decides
                log.warning("dagster-gcs-storage: claim of generation %d failed (%s); "
                            "reading the marker", generation, e)
                unsure = True
            got = self.store.read(mk)
            if got is not None:
                return got[0].decode() == key
        raise RuntimeError(f"could not claim generation {generation} for {key}")

    def repair_unclaimed(self, min_age_seconds: float = REPAIR_MIN_AGE_SECONDS) -> dict[str, int]:
        """Make every segment at least ``min_age_seconds`` old (server clock) own its generation,
        without losing or doubling an event. Not called automatically; compaction repairs the
        runs it compacts (``_repair``), and this skips directories that hold a compacted object.

        - A segment with no marker is claimed now. If that claim is lost, it is treated as below.
        - A segment whose generation another segment owns (its writer lost the claim and died
          before rewriting, or before deleting it after the rewrite): if a listed segment
          replaces it (metadata ``re`` names it), the rewrite happened and it is deleted;
          otherwise its lines are written again under a new name in the same run directory,
          claimed, and then it is deleted.

        ``min_age_seconds`` must be longer than any writer takes from a lost claim to deleting
        its losing segment (a rewrite and a claim, normally well under a second); a writer that
        stalls longer than that while a repair runs could have its events written twice.
        Returns counts: segments checked, claimed, rewritten, deleted.
        """
        if not self._claiming():
            return {"checked": 0, "claimed": 0, "rewritten": 0, "deleted": 0}
        t = time.monotonic()
        raw = self._raw_segments(EVENTS_PREFIX)
        # A segment in a directory with a compacted object, no newer than the newest segment
        # that object holds, may be one it replaces (still listed while compaction deletes):
        # its marker may already be gone, and claiming it again would leave a marker behind.
        # Compaction repairs those directories itself (compaction.py), reading the object.
        newest_compacted: dict[str, int] = {}
        for o in raw:
            if is_compacted(o.key):
                d = o.key.rsplit("/", 1)[0]
                g1 = self._seg_meta(o).get("g1", o.generation)
                newest_compacted[d] = max(newest_compacted.get(d, 0), g1)
        infos = [
            o for o in raw
            if not is_compacted(o.key)
            and o.generation > newest_compacted.get(o.key.rsplit("/", 1)[0], -1)
        ]
        return self._repair(infos, raw, min_age_seconds, t)

    def _repair(self, infos: Sequence[ObjectInfo], listed: Sequence[ObjectInfo],
                min_age_seconds: float, t: float, removed: set[str] | None = None
                ) -> dict[str, int]:
        """``repair_unclaimed`` over the segments ``infos`` (``listed``: the listing they came
        from, for rewrites already made). Keys of segments deleted go into ``removed``."""
        cut = int((self._server_now(t) - min_age_seconds) * 1e6)
        old = [o for o in infos if o.generation <= cut]
        replaced = {self._seg_meta(o).get("re") for o in listed} - {None}
        out = {"checked": len(old), "claimed": 0, "rewritten": 0, "deleted": 0}
        if not old:
            return out
        owners = self._markers(min(o.generation for o in old), max(o.generation for o in old))
        for o in sorted(old, key=lambda o: (o.generation, o.key)):
            owner = owners.get(o.generation)
            if owner is None:
                if self._claim(o.generation, o.key):
                    owners[o.generation] = o.key
                    self._claimed[o.key] = True
                    out["claimed"] += 1
                    continue
                owner = "?"
            if owner == o.key:
                continue
            self._claimed[o.key] = False
            if o.key not in replaced:
                got = self.store.read(o.key)
                if got is None:
                    continue
                meta = {k: v for k, v in self._seg_meta(o).items() if k != "re"}
                with self._flush_lock:  # _upload's sequence numbers are the flusher's
                    self._write_claimed(o.key.rsplit("/", 1)[0] + "/", got[0], meta, o.key)
                out["rewritten"] += 1
            self.store.delete(o.key)
            out["deleted"] += 1
            if removed is not None:
                removed.add(o.key)
        return out

    def _scope(self, key: tuple, infos: Sequence[ObjectInfo], after: int) -> _Scope:
        """The scope's state; on its first cursor read in this process, every listed segment at
        or below the cursor counts as returned (the caller had them from somewhere)."""
        with self._scope_lock:
            st = self._scopes.get(key)
            if st is None:
                st = self._scopes[key] = _Scope()
                st.returned = {o.key: o.generation for o in infos if self._seg_bounds(o)[1] <= after}
                while len(self._scopes) > MAX_SCOPES:
                    self._scopes.popitem(last=False)
            else:
                self._scopes.move_to_end(key)
            return st

    def _cursor_segments(
        self, list_fn, after: int, key: tuple, complete: bool
    ) -> tuple[list[ObjectInfo], list[ObjectInfo], _Scope]:
        """Segments for a cursor read after ``after`` in scope ``key``: (in order, late, scope).

        In order: visible, settled segments with ids above the cursor (the fast path). Late:
        visible segments wholly at or below the cursor that no read of this scope has returned,
        within ``relist_seconds`` of generation below the cursor. The listing already holds every
        segment of the scope (listings go by name, not generation), so looking below the cursor
        costs no request; only late segments' bodies are read. A segment that first appears
        further below than the stretch is logged and not returned.
        """
        infos = self._settled_infos(list_fn, after, complete)
        st = self._scope(key, infos, after)
        floor = after // LINE_FACTOR - int(self.relist_seconds * 1e6)
        in_order, late, beyond = [], [], []
        with self._scope_lock:
            for o in infos:
                if self._seg_bounds(o)[1] > after:
                    in_order.append(o)
                elif o.key in st.returned:
                    continue
                elif o.key in self._own:  # given to the caller already, under provisional ids
                    st.returned[o.key] = o.generation
                elif o.generation < max(floor, st.floor):
                    # an unread compacted object stands for segments returned long ago (or
                    # never late): a re-compaction gives it a new name, not new events
                    if o.key not in self._known and not is_compacted(o.key):
                        beyond.append(o)
                    st.returned[o.key] = o.generation
                else:
                    late.append(o)
            self._known.update(o.key for o in infos)
            new_late = [o for o in late if o.key not in st.reported]
            st.reported.update(o.key for o in new_late)
        for o in beyond:
            log.warning(
                "dagster-gcs-storage: segment %s (generation %d) appeared more than %.0f s of "
                "generation below cursor %d; not returned", o.key, o.generation,
                self.relist_seconds, after,
            )
        if new_late:
            self.late_segments_detected += len(new_late)
            for o in new_late:
                log.warning(
                    "dagster-gcs-storage: segment %s (generation %d) appeared %.3f s of generation "
                    "below cursor %d; %s", o.key, o.generation,
                    (after // LINE_FACTOR - o.generation) / 1e6, after,
                    "returning its events now" if self.late_mode == "deliver" else "not returned",
                )
        return in_order, late, st

    def _mark_returned(
        self, st: _Scope, in_order: Sequence[ObjectInfo], late: Sequence[ObjectInfo], cursor: int
    ) -> None:
        """Record what a read handed out: the late segments it returned and every in-order
        segment at or below the cursor it returned. Forget names below the stretch."""
        floor = cursor // LINE_FACTOR - int(self.relist_seconds * 1e6)
        with self._scope_lock:
            for o in late:
                st.returned[o.key] = o.generation
                st.reported.discard(o.key)
            for o in in_order:
                if self._seg_bounds(o)[1] <= cursor:
                    st.returned[o.key] = o.generation
            if floor > st.floor:
                st.floor = floor
                st.returned = {k: g for k, g in st.returned.items() if g >= floor}

    # ---- writes -------------------------------------------------------------------------

    def store_event(self, event: EventLogEntry) -> None:
        self.store_event_batch([event])

    def store_event_batch(self, events: Sequence[EventLogEntry]) -> None:
        if not events:
            return
        immediate = False
        with self._buf_lock:
            if self._pending_pid != os.getpid():  # forked: the parent flushes its own buffer
                self._pending, self._pending_pid = [], os.getpid()
            for e in events:
                if self.allocator is not None:
                    sid = self.allocator.allocate(e.run_id, 1)[0]
                else:
                    sid = self._prov_next
                    self._prov_next += 1
                if not self._pending:
                    self._oldest_pending = time.monotonic()
                self._pending.append((e, sid))
                et = e.dagster_event.event_type if e.dagster_event else None
                if not e.run_id or et in IMMEDIATE_TYPES:
                    immediate = True
            full = len(self._pending) >= self.flush_events
        if immediate or full:
            self.flush()
        else:
            self._ensure_thread()

    def flush(self, final: bool = False) -> int:
        """Write everything buffered in this process. Returns the number of segments written."""
        with self._flush_lock:
            with self._buf_lock:
                if self._pending_pid != os.getpid():
                    self._pending, self._pending_pid = [], os.getpid()
                take, self._pending = self._pending, []
            written = 0
            asset_evs: list[_Ev] = []
            by_run: dict[str, list[tuple[EventLogEntry, int]]] = {}
            for e, sid in take:
                by_run.setdefault(e.run_id, []).append((e, sid))
            done = 0
            try:
                for run_id, items in by_run.items():
                    for start in range(0, len(items), SEGMENT_MAX_LINES):
                        chunk = items[start : start + SEGMENT_MAX_LINES]
                        evs = self._write_segment(run_id, chunk)
                        written += 1
                        done += len(chunk)
                        asset_evs.extend(e for e in evs if e.asset_key is not None)
            except Exception:
                # Put back what was not written, ahead of anything buffered meanwhile.
                written_set = done
                rest = [x for items in by_run.values() for x in items][written_set:]
                with self._buf_lock:
                    self._pending = rest + self._pending
                    self._oldest_pending = time.monotonic()
                raise
            if asset_evs:
                self._queue_latest(asset_evs, force=final)
            if final:
                self._apply_latest(force=True)
            return written

    def _write_segment(self, run_id: str, chunk: list[tuple[EventLogEntry, int]]) -> list[_Ev]:
        date = self._date_for_write(run_id)
        explicit = self.allocator is not None
        lines = [
            json.dumps([sid, serialize_value(e)]) if explicit else serialize_value(e)
            for e, sid in chunk
        ]
        meta: dict = {"n": len(lines)}
        if explicit:
            meta["min"] = min(sid for _, sid in chunk)
            meta["max"] = max(sid for _, sid in chunk)
        body = ("\n".join(lines) + "\n").encode()
        directory = f"{EVENTS_PREFIX}{date}/{run_id or RUNLESS_DIR}/"
        if explicit or not self.claim_generations:
            key, gen = self._upload(directory, body, meta)
        else:
            key, gen = self._write_claimed(directory, body, meta)
        self.segments_written += 1
        with self._scope_lock:
            self._own.add(key)
        evs = []
        for i, (e, sid) in enumerate(chunk):
            real = sid if explicit else generation_id(gen, i)
            if not explicit:
                self._prov_map[sid] = real
            evs.append(_Ev(real, e))
        self._segs[key] = evs
        return evs

    def _upload(self, directory: str, body: bytes, meta: dict) -> tuple[str, int]:
        """Create a new segment under ``directory``; returns (key, generation)."""
        for _ in range(5):
            self._seq += 1
            key = f"{directory}{self._writer_id()}-{self._seq:08d}.jsonl"
            try:
                gen = self.store.write(
                    key, body, if_generation_match=0,
                    metadata={META_KEY: json.dumps(meta, separators=(",", ":"))},
                )
                return key, gen
            except PreconditionFailed:
                self._writer = ""  # name taken (pid reuse): new writer id
        raise RuntimeError("could not find a free segment name")

    def _write_claimed(
        self, directory: str, body: bytes, meta: dict, replaces: str | None = None
    ) -> tuple[str, int]:
        """Write a segment and claim its generation. A lost claim (another segment committed
        with the same generation and claimed it first) writes the same body again under a new
        name, whose metadata ``re`` names the segment it replaces, until a claim succeeds; only
        then are the losing segments deleted. Returns the owning segment's (key, generation).
        On an error, the segments written by this call are deleted (best effort) before it is
        raised: the caller keeps the events and writes them again."""
        losers: list[str] = []
        key = None
        try:
            for _ in range(CLAIM_ATTEMPTS):
                m = dict(meta)
                prev = losers[-1] if losers else replaces
                if prev:
                    m["re"] = prev
                key, gen = self._upload(directory, body, m)
                if self._claim(gen, key):
                    self._claimed[key] = True
                    break
                self._claimed[key] = False
                self.claims_lost += 1
                losers.append(key)
                key = None
                log.info("dagster-gcs-storage: segment %s lost the claim on generation %d; "
                         "writing it again", losers[-1], gen)
            else:
                raise RuntimeError(f"lost {CLAIM_ATTEMPTS} generation claims in a row")
        except BaseException:
            for k in losers + ([key] if key else []):
                try:
                    self.store.delete(k)
                except Exception:
                    log.exception("dagster-gcs-storage: could not delete segment %s", k)
            raise
        for k in losers:  # readers already ignore them; a leftover is for repair_unclaimed
            try:
                self.store.delete(k)
            except Exception:
                log.exception("dagster-gcs-storage: could not delete losing segment %s", k)
        return key, gen

    # ---- background flusher -------------------------------------------------------------

    def _ensure_thread(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        ref = weakref.ref(self)
        tick = max(0.05, min(self.flush_seconds, self.latest_min_interval) / 2)
        stop = self._stop

        def loop() -> None:
            while not stop.wait(tick):
                me = ref()
                if me is None:
                    return
                try:
                    me._tick()
                except Exception:
                    log.exception("dagster-gcs-storage: background flush failed")
                del me

        self._thread = threading.Thread(target=loop, name="gcs-event-flush", daemon=True)
        self._thread.start()

    def _tick(self) -> None:
        with self._buf_lock:
            due = bool(self._pending) and (
                time.monotonic() - self._oldest_pending >= self.flush_seconds
            )
        if due:
            self.flush()
        self._apply_latest(force=False)

    def dispose(self) -> None:
        try:
            self.flush(final=True)
        finally:
            self._stop.set()
            super().dispose()

    # ---- cursors ------------------------------------------------------------------------

    def _settle(self) -> None:
        """Before a cursor read: write this process's buffer so every id it sees is real."""
        if self.allocator is None and self._pending_evs():
            self.flush()

    def _cursor_value(self, storage_id: int | None) -> int | None:
        if storage_id is None or storage_id < PROVISIONAL_BASE or self.allocator is not None:
            return storage_id
        self._settle()
        return self._prov_map.get(storage_id, storage_id)

    def get_records_for_run(
        self, run_id, cursor=None, of_type=None, limit=None, ascending=True
    ) -> EventLogConnection:
        if cursor is not None:
            c = EventLogCursor.parse(cursor)
            if c.is_id_cursor():
                self._settle()
                sid = self._cursor_value(c.storage_id())
                if ascending and self.allocator is None:
                    return self._tail_run(run_id, sid, of_type, limit)  # type: ignore[arg-type]
                cursor = EventLogCursor.from_storage_id(sid).to_string()  # type: ignore[arg-type]
        return super().get_records_for_run(run_id, cursor, of_type, limit, ascending)

    def _tail_run(self, run_id: str, after: int, of_type, limit) -> EventLogConnection:
        """``get_records_for_run`` after an id cursor, ascending: settled segments above the
        cursor, preceded by late segments of the run this process has not returned yet (see
        "Cursor reads" in the module docstring). Late records do not count against ``limit``;
        the returned cursor is the highest in-order id."""
        types = (
            {of_type} if isinstance(of_type, DagsterEventType) else (set(of_type) if of_type else None)
        )
        key = ("run", run_id, frozenset(types) if types else None)
        self._maybe_compact_eagerly()

        def read():
            in_order, late, st = self._cursor_segments(
                lambda: self._run_infos(run_id), after, key, complete=False
            )
            evs = self._load_segments(in_order)
            late_evs = self._load_segments(late) if late and self.late_mode == "deliver" else []
            return in_order, late, st, evs, late_evs

        in_order, late, st, loaded, late_loaded = self._relisting(read)
        evs = sorted(
            (e for e in loaded
             if e.storage_id > after and (not types or e.event_type in types)),
            key=lambda e: e.storage_id,
        )
        has_more = bool(limit and len(evs) > limit)
        if limit:
            evs = evs[:limit]
        cursor = evs[-1].storage_id if evs else after
        late_evs = []
        if late and self.late_mode == "deliver":
            late_evs = sorted(
                (e for e in late_loaded
                 if e.storage_id <= after and (not types or e.event_type in types)),
                key=lambda e: e.storage_id,
            )
            self.late_events_delivered += len(late_evs)
        self._mark_returned(st, in_order, late, cursor)
        return EventLogConnection(
            records=[e.record() for e in late_evs + evs],
            cursor=EventLogCursor.from_storage_id(cursor).to_string(),
            has_more=has_more,
        )

    def _filter(self, f):
        if f.after_cursor is not None or f.before_cursor is not None or f.storage_ids:
            self._settle()
        return super()._filter(f)

    def get_event_records(self, event_records_filter, limit=None, ascending=False):
        f = event_records_filter
        if (
            not ascending or f.after_cursor is None or f.before_cursor is not None
            or f.storage_ids or self.allocator is not None
        ):
            return super().get_event_records(f, limit=limit, ascending=ascending)
        self._settle()
        after = self._cursor_value(_cursor_id(f.after_cursor))
        wipe_ts = self._wipe_timestamps().get(f.asset_key) if f.asset_key is not None else None
        key = ("filter", f.event_type, f.asset_key,
               tuple(sorted(f.asset_partitions)) if f.asset_partitions else None,
               f.after_timestamp, f.before_timestamp)
        evs, late_evs = self._global_cursor_read(
            after, key, limit, lambda evs, a: self._match(f, evs, wipe_ts, a, None, None)
        )
        return [e.record() for e in late_evs + evs]

    def _global_cursor_read(self, after: int, key: tuple, limit, match):
        """A global cursor read: (in-order events, late events, segments). ``match(events,
        after)`` filters events (``after`` None for late ones). Late events go out only together
        with at least one in-order event, ahead of them: consumers take the new cursor from the
        highest or the last record and some require it to move forward; until then they wait."""
        self._maybe_compact_eagerly()
        # Compacted objects wholly below the stretch the read looks at need not be read.
        floor = after // LINE_FACTOR - int(self.relist_seconds * 1e6)

        def need(c: ObjectInfo) -> bool:
            return self._seg_bounds(c)[1] // LINE_FACTOR >= floor

        def read():
            in_order, late, st = self._cursor_segments(
                lambda: self._list_segments(EVENTS_PREFIX, need=need), after, key, complete=True
            )
            loaded = self._load_segments(in_order)
            late_loaded = self._load_segments(late) if late and self.late_mode == "deliver" else []
            return in_order, late, st, loaded, late_loaded

        in_order, late, st, loaded, late_loaded = self._relisting(read)
        evs = sorted(
            match([e for e in loaded if e.storage_id > after], after),
            key=lambda e: e.storage_id,
        )
        if limit:
            evs = evs[:limit]
        cursor = evs[-1].storage_id if evs else after
        late_evs: list[_Ev] = []
        if late and self.late_mode == "deliver":
            if evs:
                late_evs = sorted(
                    match([e for e in late_loaded if e.storage_id <= after], None),
                    key=lambda e: e.storage_id,
                )
                self.late_events_delivered += len(late_evs)
            else:
                late = []  # held for the next read that moves the cursor
        self._mark_returned(st, in_order, late, cursor)
        return evs, late_evs

    def _filter_source(self, after: int | None) -> list[_Ev]:
        if after is not None and self.allocator is None:
            return self._all_events(after=after)
        return self._all_events()

    def get_logs_for_all_runs_by_log_id(self, after_cursor=-1, dagster_event_type=None, limit=None):
        self._settle()
        after = self._cursor_value(after_cursor)
        types = (
            {dagster_event_type}
            if isinstance(dagster_event_type, DagsterEventType)
            else (set(dagster_event_type) if dagster_event_type else None)
        )
        if self.allocator is not None:
            return super().get_logs_for_all_runs_by_log_id(after, dagster_event_type, limit)
        key = ("logs", frozenset(types) if types else None)
        evs, late_evs = self._global_cursor_read(
            after, key, limit,
            lambda evs, a: [e for e in evs if not types or e.event_type in types],
        )
        return {e.storage_id: e.entry for e in late_evs + evs}

    def get_maximum_record_id(self) -> int | None:
        """The highest settled storage id (waits for the newest segment to settle)."""
        self._settle()
        self._maybe_compact_eagerly()
        # Compacted objects are not read: their metadata carries their highest id, and every
        # segment they hold settled long before they were written.
        infos = self._settled_infos(
            lambda: self._list_segments(EVENTS_PREFIX, need=lambda c: False), None, complete=True
        )
        return max((self._seg_bounds(o)[1] for o in infos), default=None)

    # ---- deletes ------------------------------------------------------------------------

    def delete_events(self, run_id: str) -> None:
        with self._buf_lock:
            self._pending = [(e, s) for e, s in self._pending if e.run_id != run_id]
        prefixes = self._run_prefixes(run_id) if run_id else []
        extra = self._event_runs_prefix(run_id) if run_id else None
        if extra:
            prefixes.append(extra)
        if not run_id:
            runless = [o for o in self._raw_segments(EVENTS_PREFIX) if f"/{RUNLESS_DIR}/" in o.key]
            self._delete_with_markers(runless)
            for k in [k for k in list(self._segs) + list(self._containers)
                      if f"/{RUNLESS_DIR}/" in k]:
                self._segs.pop(k, None)
                self._containers.pop(k, None)
        for p in dict.fromkeys(prefixes):
            self._delete_with_markers(self._raw_segments(p))
            self.store.delete_prefix(p)  # anything else left under the run's directory
            for k in [k for k in self._segs if k.startswith(p)]:
                del self._segs[k]
            for k in [k for k in self._containers if k.startswith(p)]:
                del self._containers[k]
        if run_id:
            self.store.delete(EVENT_RUNS_PREFIX + run_id)
            self._dates.pop(run_id, None)
        with self._scope_lock:
            for k in [k for k in self._scopes if k[0] == "run" and k[1] == run_id]:
                del self._scopes[k]

    def _delete_with_markers(self, infos: Sequence[ObjectInfo]) -> None:
        """Delete these segments and compacted objects, then the claim markers that name the
        segments (one marker listing over their generation range). Markers of segments a
        compacted object holds were deleted when it was written."""
        if not infos:
            return
        with ThreadPoolExecutor(max_workers=min(self.store.read_workers, len(infos))) as pool:
            list(pool.map(self.store.delete, [o.key for o in infos]))
        segs = [o for o in infos if not is_compacted(o.key)]
        if segs and self._claiming():
            names = {o.key for o in segs}
            lo, hi = min(o.generation for o in segs), max(o.generation for o in segs)
            doomed = [marker_key(g) for g, seg in self._markers(lo, hi).items() if seg in names]
            if doomed:
                with ThreadPoolExecutor(max_workers=min(self.store.read_workers,
                                                        len(doomed))) as pool:
                    list(pool.map(self.store.delete, doomed))
        for o in infos:
            self._claimed.pop(o.key, None)

    def wipe(self) -> None:
        with self._buf_lock:
            self._pending = []
        with self._latest_lock:
            self._latest_pending.clear()
            self._latest_inflight.clear()
            self._latest_last_write.clear()
        # Markers before segments: a segment written after the segments were deleted claims
        # after the markers were deleted, so it never loses its marker.
        self.store.delete_prefix(GENS_PREFIX)
        super().wipe()
        self.store.delete_prefix(LATEST_PREFIX)
        self.store.delete_prefix(EVENT_RUNS_PREFIX)
        from dagster_gcs_storage.compaction import GATE_KEY

        self.store.delete(GATE_KEY)
        self._segs.clear()
        self._containers.clear()
        self._dates.clear()
        self._prov_map.clear()
        self._claimed.clear()
        with self._scope_lock:
            self._scopes.clear()
            self._own.clear()
            self._known.clear()

    def wipe_asset(self, asset_key: AssetKey) -> None:
        ts = get_current_timestamp()
        self.store.write(
            WIPES_PREFIX + quote(asset_key.to_string(), safe=""),
            json.dumps({"last_wipe_timestamp": ts}).encode(),
        )
        with self._latest_lock:
            self._latest_pending.pop(asset_key, None)

        def reset(doc: dict) -> dict:
            new = _new_doc(asset_key)
            new["wiped_at"] = ts
            return new

        self._cas_latest(asset_key, reset)
        self.wipe_asset_cached_status(asset_key)

    # ---- latest object per asset --------------------------------------------------------

    def _indexed_tags_of(self, e: _Ev) -> dict[str, str]:
        return self._indexed_tags(e)

    def _merge(self, doc: dict, evs: Iterable[_Ev]) -> bool:
        """Fold events into a latest document. Returns whether anything changed."""
        changed = False
        wiped_at = doc.get("wiped_at")
        for e in evs:
            if e.event_type not in ASSET_EVENTS:
                continue
            if wiped_at is not None and e.entry.timestamp <= wiped_at:
                continue
            if doc["first"] is None or e.storage_id < doc["first"]:
                doc["first"], changed = e.storage_id, True
            if e.event_type == DagsterEventType.FRESHNESS_STATE_CHANGE:
                cur = doc["top"].get(FRESHNESS_SLOT)
                if cur is None or cur["id"] < e.storage_id:
                    doc["top"][FRESHNESS_SLOT] = {
                        "id": e.storage_id,
                        "ts": e.entry.timestamp,
                        "entry": serialize_value(e.entry),
                    }
                    changed = True
                continue
            slot = LATEST_SLOTS.get(e.event_type)  # type: ignore[arg-type]
            if slot is None:
                continue
            item = {"id": e.storage_id, "run": e.run_id, "ts": e.entry.timestamp}
            if slot in TAGGED_SLOTS:
                item["tags"] = self._indexed_tags_of(e)
            cur = doc["top"].get(slot)
            if cur is None or cur["id"] < e.storage_id:
                top = dict(item)
                if slot in FULL_ENTRY_SLOTS:
                    top["entry"] = serialize_value(e.entry)
                doc["top"][slot] = top
                changed = True
            if slot in ("mat", "planned"):
                lr = doc.get("last_run")
                if lr is None or lr["id"] < e.storage_id:
                    doc["last_run"] = {"id": e.storage_id, "run": e.run_id}
                    changed = True
            if e.partition is not None:
                parts = doc["parts"][slot]
                pc = parts.get(e.partition)
                if pc is None or pc["id"] < e.storage_id:
                    parts[e.partition] = item
                    changed = True
        return changed

    def _cas_latest(self, asset_key: AssetKey, fn) -> None:
        """Read-modify-write the asset's latest document. ``fn(doc) -> doc | None`` (None: no
        change). Retries lost races (412); rate limits (429) are retried by the store."""
        key = latest_key(asset_key)
        for attempt in range(CAS_ATTEMPTS):
            got = self.store.read(key)
            doc, gen = (json.loads(got[0]), got[1]) if got else (_new_doc(asset_key), 0)
            new = fn(doc)
            if new is None:
                return
            try:
                self.store.write(
                    key,
                    json.dumps(new, separators=(",", ":")).encode(),
                    if_generation_match=gen,
                    metadata={META_KEY: json.dumps({"exists": int(_exists(new))})},
                )
                self.latest_writes += 1
                return
            except PreconditionFailed:
                self.latest_conflicts += 1
                time.sleep(min(1.0, 0.01 * (2**attempt)) * random.random())
        raise RuntimeError(f"latest object for {asset_key.to_user_string()}: CAS failed")

    def _queue_latest(self, evs: list[_Ev], force: bool) -> None:
        with self._latest_lock:
            for e in evs:
                self._latest_pending[e.asset_key].append(e)  # type: ignore[index]
        self._apply_latest(force=force)

    def _apply_latest(self, force: bool) -> None:
        """Write queued latest-document updates. A key written by this process less than
        ``latest_min_interval`` ago waits for the background thread (bursts on one asset are
        coalesced into about one write per second, the per-object rate GCS sustains)."""
        now = time.monotonic()
        with self._latest_lock:
            due = [
                k
                for k, evs in self._latest_pending.items()
                if evs
                and (force or now - self._latest_last_write.get(k, -1e9) >= self.latest_min_interval)
            ]
            batches = {k: self._latest_pending.pop(k) for k in due}
            # Readers in this process keep seeing a batch until its write has landed.
            for k, evs in batches.items():
                self._latest_inflight[id(evs)] = (k, evs)
        for k, evs in batches.items():
            try:
                self._cas_latest(k, lambda doc, evs=evs: doc if self._merge(doc, evs) else None)
                with self._latest_lock:
                    self._latest_last_write[k] = time.monotonic()
            except Exception:
                log.exception("dagster-gcs-storage: latest object update failed; will retry")
                with self._latest_lock:
                    self._latest_pending[k] = evs + self._latest_pending.get(k, [])
            finally:
                with self._latest_lock:
                    self._latest_inflight.pop(id(evs), None)
        with self._latest_lock:
            left = any(self._latest_pending.values())
        if left and not force:
            self._ensure_thread()

    def _docs(self, asset_keys: Sequence[AssetKey]) -> dict[AssetKey, dict]:
        """Latest documents with this process's unwritten updates and buffered events folded in."""
        pending = self._pending_evs()
        if self.read_mode == "flush":
            self._apply_latest(force=True)
        # Snapshot the local queue before reading: an update that lands after the snapshot is
        # in the snapshot, one that landed before it is in the object.
        with self._latest_lock:
            queued = {k: list(v) for k, v in self._latest_pending.items() if v}
            for k, evs in self._latest_inflight.values():
                queued.setdefault(k, []).extend(evs)
        got = self.store.read_many([latest_key(k) for k in asset_keys])
        out = {}
        for k in asset_keys:
            val = got.get(latest_key(k))
            doc = json.loads(val[0]) if val else _new_doc(k)
            extra = queued.get(k, []) + [e for e in pending if e.asset_key == k]
            if extra:
                self._merge(doc, extra)
            if val or extra:
                out[k] = doc
        return out

    def _doc(self, asset_key: AssetKey) -> dict | None:
        return self._docs([asset_key]).get(asset_key)

    @staticmethod
    def _record(item: dict) -> EventLogRecord:
        return EventLogRecord(
            storage_id=item["id"], event_log_entry=deserialize_value(item["entry"], EventLogEntry)
        )

    def all_asset_keys(self) -> Sequence[AssetKey]:
        local_evs = self._pending_evs()
        keys = set()
        for o in self.store.list(LATEST_PREFIX):
            m = json.loads((o.metadata or {}).get(META_KEY, "{}"))
            if m.get("exists"):
                ak = AssetKey.from_db_string(unquote(o.key[len(LATEST_PREFIX) :]))
                if ak:
                    keys.add(ak)
        with self._latest_lock:
            queued = [k for k, v in self._latest_pending.items() if v]
            queued += [k for k, _ in self._latest_inflight.values()]
        local = queued + [e.asset_key for e in local_evs if e.asset_key is not None]
        if local:
            for k, doc in self._docs(list(set(local))).items():
                if _exists(doc):
                    keys.add(k)
        return sorted(keys, key=lambda k: k.to_string())

    def has_asset_key(self, asset_key: AssetKey) -> bool:
        doc = self._doc(asset_key)
        return bool(doc and _exists(doc))

    def get_asset_records(self, asset_keys=None) -> Sequence[AssetRecord]:
        keys = list(self.all_asset_keys()) if asset_keys is None else list(asset_keys)
        docs = self._docs(keys)
        wipes = self._wipe_timestamps() if any(d.get("wiped_at") for d in docs.values()) else {}
        statuses = self._cached_statuses(asset_keys)  # status_cache.py
        out = []
        for k in keys:
            doc = docs.get(k)
            if doc is None or not _exists(doc):
                continue
            top = doc["top"]
            planned = top.get("planned")
            out.append(
                AssetRecord(
                    storage_id=doc["first"],
                    asset_entry=AssetEntry(
                        asset_key=k,
                        last_materialization_record=self._record(top["mat"]) if "mat" in top else None,
                        last_run_id=doc["last_run"]["run"] if doc.get("last_run") else None,
                        asset_details=(
                            AssetDetails(last_wipe_timestamp=wipes.get(k, doc["wiped_at"]))
                            if doc.get("wiped_at")
                            else None
                        ),
                        cached_status=self._status_for(statuses, k),
                        last_observation_record=self._record(top["obs"]) if "obs" in top else None,
                        last_planned_materialization_storage_id=planned["id"] if planned else None,
                        last_planned_materialization_run_id=planned["run"] if planned else None,
                        last_failed_to_materialize_record=(
                            self._record(top["failed"]) if "failed" in top else None
                        ),
                    ),
                )
            )
        return out

    def get_freshness_state_records(
        self, keys: Sequence[AssetKey]
    ) -> Mapping[AssetKey, FreshnessStateRecord]:
        """The asset's latest FRESHNESS_STATE_CHANGE, as the SQL storages answer it (their
        latest such event per asset key, through ``FreshnessStateRecord.from_event_log_entry``),
        read from the latest documents. Keys without one, including documents written before
        freshness state was recorded, are left out. The FreshnessDaemon compares this record's
        state with the one it computes and stores an event only when they differ."""
        docs = self._docs(list(keys))
        out = {}
        for k, doc in docs.items():
            item = doc.get("top", {}).get(FRESHNESS_SLOT)
            if item is not None:
                entry = deserialize_value(item["entry"], EventLogEntry)
                out[k] = FreshnessStateRecord.from_event_log_entry(entry)
        return out

    def get_latest_materialization_events(
        self, asset_keys: Iterable[AssetKey]
    ) -> Mapping[AssetKey, EventLogEntry | None]:
        docs = self._docs(list(asset_keys))
        return {
            k: (self._record(d["top"]["mat"]).event_log_entry if "mat" in d["top"] else None)
            for k, d in docs.items()
            if _exists(d)
        }

    def _parts(self, asset_key: AssetKey, slot: str, after: int | None) -> dict[str, dict]:
        doc = self._doc(asset_key)
        if doc is None:
            return {}
        after = self._cursor_value(after)
        return {
            p: v for p, v in doc["parts"][slot].items() if after is None or v["id"] > after
        }

    def get_materialized_partitions(self, asset_key, before_cursor=None, after_cursor=None):
        if before_cursor:
            return super().get_materialized_partitions(asset_key, before_cursor, after_cursor)
        return set(self._parts(asset_key, "mat", after_cursor or None))

    def get_latest_storage_id_by_partition(
        self, asset_key, event_type, partitions=None, after_cursor=None
    ):
        slot = LATEST_SLOTS.get(event_type)
        if slot is None:
            return super().get_latest_storage_id_by_partition(
                asset_key, event_type, partitions, after_cursor
            )
        parts = self._parts(asset_key, slot, after_cursor)
        return {
            p: v["id"] for p, v in parts.items() if partitions is None or p in set(partitions)
        }

    def get_latest_tags_by_partition(
        self, asset_key, event_type, tag_keys, asset_partitions=None, before_cursor=None,
        after_cursor=None,
    ):
        slot = LATEST_SLOTS.get(event_type)
        if before_cursor is not None or slot not in TAGGED_SLOTS:
            return super().get_latest_tags_by_partition(
                asset_key, event_type, tag_keys, asset_partitions, before_cursor, after_cursor
            )
        if not tag_keys or len(tag_keys) != len(self.get_asset_tags_to_index(set(tag_keys))):
            raise ValueError("Only a limited set of tag keys are whitelisted for this query.")
        wanted = set(asset_partitions) if asset_partitions is not None else None
        out: dict[str, dict[str, str]] = {}
        for p, v in self._parts(asset_key, slot, after_cursor).items():  # type: ignore[arg-type]
            if wanted is not None and p not in wanted:
                continue
            tags = {k: val for k, val in (v.get("tags") or {}).items() if k in tag_keys}
            if tags:
                out[p] = tags
        return out

    def get_latest_asset_partition_materialization_attempts_without_materializations(
        self, asset_key, after_storage_id=None
    ):
        doc = self._doc(asset_key)
        if doc is None:
            return {}
        after = self._cursor_value(after_storage_id)
        mats = doc["parts"]["mat"]
        out = {}
        for p, v in doc["parts"]["planned"].items():
            if after is not None and not v["id"] > after:
                continue
            m = mats.get(p)
            if m is not None and m["id"] > v["id"]:
                continue
            out[p] = (v["run"], v["id"])
        return out

    def get_latest_planned_materialization_info(self, asset_key, partition=None):
        doc = self._doc(asset_key)
        if doc is None:
            return None
        item = doc["parts"]["planned"].get(partition) if partition else doc["top"].get("planned")
        if not item:
            return None
        return PlannedMaterializationInfo(storage_id=item["id"], run_id=item["run"])

    def reindex_assets(self, print_fn=None, force=False) -> None:
        """Rebuild every latest document from the event history (repair after a crash between
        a segment write and its latest-object update)."""
        self._settle()
        wipes = self._wipe_timestamps()
        by_key: dict[AssetKey, list[_Ev]] = defaultdict(list)
        for e in self._all_events():
            if e.asset_key is not None:
                by_key[e.asset_key].append(e)

        for k, evs in by_key.items():
            def rebuild(doc: dict, k=k, evs=evs) -> dict:
                new = _new_doc(k)
                new["wiped_at"] = wipes.get(k)
                self._merge(new, evs)
                return new

            self._cas_latest(k, rebuild)
