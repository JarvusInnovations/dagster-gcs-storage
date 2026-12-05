"""Compaction (layout v2): fold a finished run's segments into one object, delete the rest.

Every flush writes a small immutable segment plus a ``gens/`` claim marker, and nothing else
ever removed them, so a run's directory and ``gens/`` grew with every event. A 90-step run on the
multiprocess executor left about 4,500 segments and 4,500 markers. Compaction brings a finished
run down to one object without changing anything a reader can observe.

Layout of a compacted run::

    events/YYYY/MM/DD/<run dir>/~c-<newest source generation, 19 digits>-<sources, 7 digits>-<hash>.jsonl

        line 1   {"compacted": 1, "sources": [[name, generation, min id, max id, lines], ...],
                  "replaces": [names of compacted objects it supersedes]}
        then     <storage_id> TAB <serialized EventLogEntry>, one per event, grouped by
                 source in header order; the whole body gzip-compressed

    Custom metadata ``dgs`` = {"c": 1, "n": events, "min": id, "max": id, "s": sources,
    "g0": oldest source generation, "g1": newest source generation}.

The sources are the segments the object replaces, by their original names, with their original
generations and id ranges, and every event keeps its original storage id, written out. Ids no
longer come from the compacted object's own generation, so they never change. The name is a
function of the set of source names (the hash), so two compactors that saw the same segments
write the same name and the second create-only write fails harmlessly.

Reader rules (``GCSEventLogStorageV2._list_segments``): a compacted object is expanded into its
sources, which then look to every read path exactly like the segments they were (same name,
generation, id range, events): the claim, settle and cursor logic and the per-process sets of
segments already returned all work on names, and the names have not changed. A listed segment
that a compacted object names is skipped (readers prefer the compacted object); a compacted
object named by a newer one is skipped; two compacted objects that share sources (two compactors
that saw different sets) are merged by source name, so no event is returned twice. If an object
listed is gone when its body is read, the read lists again.

Writing a compaction (``compact_event_log``), per run directory:

    1. ownership: a segment is taken when its marker names it, or when it has no marker and is
       the only segment with its generation in the pass's global listing (the readers'
       shortcut; a marker another compactor just deleted looks like this). Any other segment
       (lost its claim, shares its generation, or no marker and contested) goes through
       ``repair_unclaimed``'s repair for this run (claim, or rewrite under a new generation and
       delete) and is left for a later pass, so no event of the run stays in a losing segment
    2. write the compacted object, create-only (sources: every source of the compacted objects
       already there plus the run's settled, owned segments)
    3. delete the claim markers of the sources whose generation no other segment holds
    4. delete the replaced segments and compacted objects

Why concurrent readers never miss or double an event: a segment is deleted only after a compacted
object holding its events exists, and that object's name sorts after the segment's (``~`` after
every segment name, and a newer compacted object has a newer newest source or more sources than
any it replaces). A listing is ordered by name and GCS listings are strongly consistent, so a
listing that reaches a segment's name before it was deleted reaches the compacted object's name
after it was written: every listing holds one or the other or both, and both is resolved by name.
A read of a body that has gone in between lists again.

Why a crash at any step is finished by the next pass: before step 2 nothing changed. After it,
the directory holds a compacted object and segments it names; the next pass reads the object,
finds them covered, and repeats steps 3 and 4, which are idempotent (deleting what is gone is a
no-op). Markers are deleted before segments, so a crash during step 4 leaves no marker behind.

Why two compactors at once are safe: each deletes an object only after its own compacted object,
which holds every event of that object, exists. By induction every event is always in at least
one object that is not deleted. Same view: same name, one write wins, both delete the same things.
Different views: two compacted objects whose sources overlap; readers merge them by source name
and the next pass folds them into one.

Why markers can go (step 3): a marker decides which of two segments that committed in the same
microsecond owns the generation. A generation is a commit timestamp, so no segment written later
can get an old one. Every segment holding generation ``g`` is listable within the settle window
of ``g`` (the assumption the settle window and the global-listing shortcut already rest on), and
compaction takes only segments at least ``min_age_seconds`` (at least 30 s) old, so the pass's
global listing holds every segment that will ever have generation ``g``. When that listing shows
no other segment with ``g``, nothing can ever contest it: the marker is deleted. When it shows
another (an unrepaired loser in another run), the marker stays, so readers of that run keep
ignoring the loser and ``repair_unclaimed`` rewrites it later. The global-listing shortcut stays
right for the same reason: it counts sources of compacted objects among the listing's segments,
and a loser whose marker was kept still meets its marker.

Who runs it: ``compact`` / ``compact_event_log`` here, ``python -m dagster_gcs_storage compact``
(a Cloud Run job or cron), or ``compact_interval_minutes`` in the storage config (a process that
reads run lists starts a pass in a background thread at most once per interval, across processes
through the ``compaction/last`` object).
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import threading
import time
from collections import defaultdict
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field

from dagster._core.storage.dagster_run import FINISHED_STATUSES

from dagster_gcs_storage.bucket import ObjectInfo, PreconditionFailed
from dagster_gcs_storage.event_log import EVENTS_PREFIX, RUNLESS_DIR
from dagster_gcs_storage.event_log_v2 import (
    CLAIM_DEADLINE_SECONDS,
    COMPACT_MARK,
    DEFAULT_SETTLE_SECONDS,
    GCSEventLogStorageV2,
    _Vanished,
    generation_id,
    is_compacted,
    marker_key,
    parse_container,
)
from dagster_gcs_storage.runs_v2 import META_KEY, RUNS_PREFIX, GCSRunStorageV2, _Idx

log = logging.getLogger(__name__)

#: a run is compacted once its newest segment is this old (server clock), see README
DEFAULT_MIN_AGE_SECONDS = 600.0
#: written by a pass started opportunistically; its generation is when the last one started
GATE_KEY = "compaction/last"
DIR_ATTEMPTS = 3


@dataclass
class CompactionReport:
    """What one pass found and did. Directories are run directories (and ``_runless`` ones)."""

    dirs: int = 0
    already_compact: int = 0
    compacted: int = 0  # directories where a compacted object was written or completed
    waiting_young: int = 0  # newest segment younger than the age: left for a later pass
    waiting_status: int = 0  # run not finished (or unknown to run storage): left alone
    segments_replaced: int = 0
    compacted_replaced: int = 0
    compacted_written: int = 0
    compacted_existed: int = 0  # the same object was already there (another compactor, a crash)
    events_compacted: int = 0
    bytes_written: int = 0
    markers_deleted: int = 0
    markers_kept: int = 0  # another segment holds the generation, or too young to tell
    unowned: int = 0  # segments left out: claim pending or lost (repair rewrote them)
    repair: dict = field(default_factory=lambda: {"claimed": 0, "rewritten": 0, "deleted": 0})
    requests: int = 0
    seconds: float = 0.0
    errors: list = field(default_factory=list)
    dry_run: bool = False

    def as_dict(self) -> dict:
        return asdict(self)


def compact(storage, **kwargs) -> CompactionReport:
    """Compact every eligible run of a ``GCSDagsterStorage`` (layout v2). See
    ``compact_event_log`` for the arguments."""
    el = storage.event_log_storage
    if not isinstance(el, GCSEventLogStorageV2):
        raise ValueError("compaction needs layout v2")
    return compact_event_log(el, storage.run_storage, **kwargs)


def _run_statuses(run_storage) -> dict:
    out = {}
    for o in run_storage.store.list(RUNS_PREFIX):
        i = _Idx.from_info(o) if o.key.endswith(".json") else None
        if i is not None:
            out[i.run_id] = i.status
    return out


def compact_event_log(
    el: GCSEventLogStorageV2,
    run_storage: GCSRunStorageV2 | None,
    min_age_seconds: float = DEFAULT_MIN_AGE_SECONDS,
    require_terminal: bool = True,
    dry_run: bool = False,
    _allow_young: bool = False,
) -> CompactionReport:
    """One compaction pass over the whole event log: every run directory whose run has
    finished (SUCCESS, FAILURE, CANCELED; runless directories by age alone) and whose newest
    segment is at least ``min_age_seconds`` old (server clock) is folded into one compacted
    object, and its segments and their claim markers are deleted. Directories left half done
    by a crashed or concurrent pass are finished whatever their age. Safe to run at any time,
    from several processes at once, next to writers and readers (module docstring).

    ``min_age_seconds`` must be at least ``CLAIM_DEADLINE_SECONDS`` (30 s): younger segments
    may still be between their write and their claim. ``_allow_young`` (tests) lifts that; then
    only segments whose marker already names them are taken.
    """
    if min_age_seconds < CLAIM_DEADLINE_SECONDS and not _allow_young:
        raise ValueError(f"min_age_seconds must be at least {CLAIM_DEADLINE_SECONDS:.0f}")
    store = el.store
    before = store.requests.total
    t0 = time.perf_counter()
    rep = CompactionReport(dry_run=dry_run)
    t = time.monotonic()
    listing = el._raw_segments(EVENTS_PREFIX)
    now = el._server_now(t)
    ctx = _Pass(
        el=el,
        rep=rep,
        # (with no age at all, tests: everything listed, as the clock bound lags the listing)
        cutoff=int((now - min_age_seconds) * 1e6) if min_age_seconds > 0 else 1 << 62,
        settled=int((now - (el.settle_seconds or DEFAULT_SETTLE_SECONDS)) * 1e6),
        dry_run=dry_run,
        t=t,
    )
    for o in listing:
        if not is_compacted(o.key):
            ctx.holders[o.generation].add(o.key)
    by_dir: dict[str, list[ObjectInfo]] = defaultdict(list)
    for o in listing:
        by_dir[o.key.rsplit("/", 1)[0] + "/"].append(o)
    statuses = None
    for d, infos in sorted(by_dir.items()):
        rep.dirs += 1
        real = [o for o in infos if not is_compacted(o.key)]
        if not real and len(infos) <= 1:
            rep.already_compact += 1
            continue
        run_id = d.rstrip("/").rsplit("/", 1)[1]
        terminal = True
        if require_terminal and run_id != RUNLESS_DIR:
            if statuses is None:
                statuses = _run_statuses(run_storage) if run_storage is not None else {}
            terminal = statuses.get(run_id) in FINISHED_STATUSES
        try:
            ctx.compact_dir(d, infos, terminal)
        except Exception as e:  # one directory must not stop the pass
            log.exception("dagster-gcs-storage: compaction of %s failed", d)
            rep.errors.append(f"{d}: {e!r}")
    rep.requests = store.requests.total - before
    rep.seconds = round(time.perf_counter() - t0, 3)
    return rep


@dataclass
class _Pass:
    el: GCSEventLogStorageV2
    rep: CompactionReport
    cutoff: int  # newest generation old enough to compact
    settled: int  # newest generation the pass's global listing proves uncontested
    dry_run: bool
    t: float
    holders: dict = field(default_factory=lambda: defaultdict(set))  # generation -> segments

    def compact_dir(self, d: str, infos: list[ObjectInfo], terminal: bool) -> None:
        for _ in range(DIR_ATTEMPTS):
            try:
                return self._compact_dir(d, infos, terminal)
            except _Vanished:
                infos = self.el._raw_segments(d)  # another compactor got there: look again
        raise RuntimeError(f"{d}: objects kept disappearing")

    def _compact_dir(self, d: str, infos: list[ObjectInfo], terminal: bool) -> None:
        el, rep, store = self.el, self.rep, self.el.store
        conts = sorted((o for o in infos if is_compacted(o.key)), key=lambda o: o.key,
                       reverse=True)
        real = [o for o in infos if not is_compacted(o.key)]

        # Sources already compacted: name -> (header row, raw lines).
        sources: dict[str, tuple[list, list[str]]] = {}
        skip: set[str] = set()
        existing: dict[frozenset, str] = {}
        for o in conts:
            if o.key in skip:
                continue
            got = store.read(o.key)
            if got is None:
                raise _Vanished(o.key)
            header, groups = parse_container(o.key, got[0])
            skip.update(d + k for k in header.get("replaces", []))
            existing[frozenset(name for name, _ in groups)] = o.key
            for row, (name, lines) in zip(header["sources"], groups):
                sources.setdefault(name, (row, lines))
        leftovers = [o for o in real if o.key in sources]
        uncovered = [o for o in real if o.key not in sources]

        take: list[ObjectInfo] = []
        removed: set[str] = set()
        if uncovered and not terminal:
            rep.waiting_status += 1
        elif uncovered and max(o.generation for o in uncovered) > self.cutoff:
            rep.waiting_young += 1
        elif uncovered:
            if el._claiming():
                owners = el._markers(min(o.generation for o in uncovered),
                                     max(o.generation for o in uncovered))
                trouble = []
                for o in uncovered:
                    owner = owners.get(o.generation)
                    if owner == o.key:
                        take.append(o)
                    elif (owner is None and self.holders.get(o.generation) == {o.key}
                          and o.generation <= self.settled):
                        # No marker, but the only segment with its generation in the pass's
                        # global listing, which started after the generation settled: nothing
                        # can contest it (the readers' global-listing shortcut). Its marker
                        # may just have been deleted by another compactor; claiming it again
                        # would leave a marker behind, so no marker is made.
                        take.append(o)
                    else:
                        trouble.append(o)  # lost its claim, shares its generation, or pending
                if trouble and not self.dry_run:
                    # claims and rewrites only past the claim deadline, whatever the age: a
                    # younger segment's writer may be about to claim it. What repair claims
                    # or rewrites is taken by a later pass.
                    r = el._repair(trouble, real, CLAIM_DEADLINE_SECONDS, self.t, removed)
                    for k in ("claimed", "rewritten", "deleted"):
                        rep.repair[k] += r[k]
                rep.unowned += len(trouble)
            else:
                take = list(uncovered)  # ids written on each line (time / block schemes)
        if not take and not leftovers and len(conts) <= 1:
            return

        # Read the segments taken; their lines become [storage_id, entry].
        if take:
            bodies = store.read_many([o.key for o in take])
            for o in take:
                val = bodies.get(o.key)
                if val is None:
                    raise _Vanished(o.key)
                lines, ids = [], []
                for i, line in enumerate(val[0].decode().splitlines()):
                    if line.startswith("["):
                        sid, entry = json.loads(line)
                    else:
                        sid, entry = generation_id(o.generation, i), line
                    lines.append(f"{sid}\t{entry}")
                    ids.append(sid)
                if not lines:
                    continue
                base = o.key.rsplit("/", 1)[1]
                sources[o.key] = ([base, o.generation, min(ids), max(ids), len(lines)], lines)
        if not sources:
            return
        names = frozenset(sources)
        target = existing.get(names)
        order = sorted(sources, key=lambda n: (sources[n][0][2], n))
        if target is None:
            g1 = max(sources[n][0][1] for n in order)
            digest = hashlib.sha1("\n".join(sorted(names)).encode()).hexdigest()[:16]
            target = f"{d}{COMPACT_MARK}{g1:019d}-{len(order):07d}-{digest}.jsonl"
            header = {
                "compacted": 1,
                "sources": [sources[n][0] for n in order],
                "replaces": sorted(o.key.rsplit("/", 1)[1] for o in conts),
            }
            body = gzip.compress(("\n".join(
                [json.dumps(header, separators=(",", ":"))]
                + [line for n in order for line in sources[n][1]]) + "\n").encode(), 6)
            rows = [sources[n][0] for n in order]
            meta = {
                "c": 1,
                "n": sum(r[4] for r in rows),
                "min": min(r[2] for r in rows),
                "max": max(r[3] for r in rows),
                "s": len(rows),
                "g0": min(r[1] for r in rows),
                "g1": g1,
            }
            rep.events_compacted += meta["n"]
            if not self.dry_run:
                try:
                    store.write(target, body, if_generation_match=0,
                                metadata={META_KEY: json.dumps(meta, separators=(",", ":"))})
                    rep.compacted_written += 1
                    rep.bytes_written += len(body)
                except PreconditionFailed:
                    rep.compacted_existed += 1  # same sources, same name: same content
        rep.compacted += 1

        # Markers of every source: the segments replaced now, leftovers of a crashed pass, and
        # markers an earlier pass kept (a rival then, or too young to tell).
        gone = take + leftovers
        doomed_markers = []
        if el._claiming():
            gens = [sources[n][0][1] for n in order]
            owners = el._markers(min(gens), max(gens))
            for g, seg in owners.items():
                if seg not in names:
                    continue
                rivals = self.holders.get(g, set()) - {seg} - removed
                if rivals or g > self.settled:
                    rep.markers_kept += 1
                else:
                    doomed_markers.append(marker_key(g))
        doomed = [o.key for o in gone] + [o.key for o in conts if o.key != target]
        rep.segments_replaced += len(gone)
        rep.compacted_replaced += sum(1 for o in conts if o.key != target)
        rep.markers_deleted += len(doomed_markers)
        if self.dry_run:
            return
        _delete_all(store, doomed_markers)  # markers first: see "crash" in the docstring
        _delete_all(store, doomed)
        for k in doomed:
            el._claimed.pop(k, None)


def _delete_all(store, keys: Sequence[str]) -> None:
    if not keys:
        return
    with ThreadPoolExecutor(max_workers=min(store.read_workers, len(keys))) as pool:
        list(pool.map(store.delete, keys))


class Opportunist:
    """Starts a compaction pass in a background thread from a process that is up anyway, at
    most once per ``interval_seconds`` per process, and across processes at most about once
    per interval: a pass first reads ``compaction/last`` (1 request) and goes ahead only when
    that object is older than the interval and it wins the compare-and-swap that rewrites it
    (1 more). Off unless ``compact_interval_minutes`` is set."""

    def __init__(self, el: GCSEventLogStorageV2, run_storage, interval_seconds: float,
                 min_age_seconds: float) -> None:
        self.el = el
        self.run_storage = run_storage
        self.interval = interval_seconds
        self.min_age = min_age_seconds
        self._lock = threading.Lock()
        self._next = 0.0
        self._running = False
        self.passes = 0
        self.last_report: CompactionReport | None = None

    def poke(self) -> None:
        now = time.monotonic()
        with self._lock:
            if self._running or now < self._next:
                return
            self._running, self._next = True, now + self.interval
        threading.Thread(target=self._run, name="gcs-compaction", daemon=True).start()

    def _run(self) -> None:
        try:
            store = self.el.store
            t = time.monotonic()
            got = store.read(GATE_KEY)
            gen = got[1] if got else 0
            if got and self.el._server_now(t) - gen / 1e6 < self.interval:
                return  # another process ran one recently
            try:
                store.write(GATE_KEY, b"compaction pass started", if_generation_match=gen)
            except PreconditionFailed:
                return  # another process just started one
            self.last_report = compact_event_log(self.el, self.run_storage,
                                                 min_age_seconds=self.min_age)
            self.passes += 1
            r = self.last_report
            log.info("dagster-gcs-storage: compaction pass: %d directories compacted, %d "
                     "segments and %d markers deleted, %d requests, %.1f s", r.compacted,
                     r.segments_replaced, r.markers_deleted, r.requests, r.seconds)
        except Exception:
            log.exception("dagster-gcs-storage: opportunistic compaction failed")
        finally:
            with self._lock:
                self._running = False
