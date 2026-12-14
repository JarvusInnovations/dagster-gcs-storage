"""One-time cleanup: delete event objects that hold nothing but FRESHNESS_STATE_CHANGE events.

Before freshness state was recorded (``get_freshness_state_records`` answered "no record"), the
FreshnessDaemon stored one FRESHNESS_STATE_CHANGE event per asset on every iteration (every 30 s
while the daemon ran), each as its own segment with a claim marker, under the ``_runless``
event directories. Those events carry nothing a reader needs, but every global event query lists
and reads them. This removes them:

    python -m dagster_gcs_storage purge-freshness                  # dry run: counts only
    python -m dagster_gcs_storage purge-freshness --delete         # delete what the dry run counts
    python -m dagster_gcs_storage purge-freshness --bucket B --prefix P [--min-age-seconds 600]

What is deleted, in ``events/YYYY/MM/DD/_runless/`` directories only (layout v2):

- a segment every event of which is a FRESHNESS_STATE_CHANGE;
- a compacted object every event of which, in every segment it holds, is one;
- the claim markers naming the deleted segments (compacted objects have none).

Anything else is kept: an object holding even one other event (an asset event reported without
a run, a log line), anything outside ``_runless`` directories, and any object younger than
``--min-age-seconds`` (server clock; default 600 s, at least 30), which a writer may not have
claimed yet or a compaction pass may be folding. Every object is read and checked before it is
counted, so the dry run reports exactly what ``--delete`` would remove, as of its listing.

Run it with the daemon stopped (for example with the instance scaled to zero), after deploying a
version that records freshness state: with an old version running, the daemon writes new
segments as fast as they are deleted. The asset latest documents are not touched; the freshness
state they hold is self-contained and does not refer to the deleted objects.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import asdict, dataclass, field

from dagster._core.events import DagsterEventType
from dagster._core.events.log import EventLogEntry
from dagster._serdes import deserialize_value

from dagster_gcs_storage.bucket import ObjectInfo
from dagster_gcs_storage.event_log import EVENTS_PREFIX, RUNLESS_DIR
from dagster_gcs_storage.event_log_v2 import (
    CLAIM_DEADLINE_SECONDS,
    GCSEventLogStorageV2,
    is_compacted,
    parse_container,
)

FRESHNESS = DagsterEventType.FRESHNESS_STATE_CHANGE.value
DEFAULT_MIN_AGE_SECONDS = 600.0


@dataclass
class PurgeReport:
    dry_run: bool
    scanned: int = 0  # objects in _runless directories
    young: int = 0  # younger than the age: left alone
    kept: int = 0  # hold at least one other event: left alone
    kept_types: dict[str, int] = field(default_factory=dict)  # event types in kept objects
    segments: int = 0  # freshness-only segments (deleted unless dry run)
    compacted: int = 0  # freshness-only compacted objects (deleted unless dry run)
    events: int = 0  # FRESHNESS_STATE_CHANGE events in them
    bytes: int = 0
    vanished: int = 0  # gone between listing and reading (a compaction pass replaced them)
    requests: int = 0
    seconds: float = 0.0

    def as_dict(self) -> dict:
        return asdict(self)


def _event_types(key: str, data: bytes) -> list[str | None]:
    """Event type of every event in a segment or compacted object (None: not a Dagster event)."""
    if is_compacted(key):
        _, groups = parse_container(key, data)
        lines = [line.split("\t", 1)[1] for _, ls in groups for line in ls]
    else:
        lines = []
        for line in data.decode().splitlines():
            if line.startswith("["):  # [storage_id, entry] (pre-assigned id schemes)
                line = json.loads(line)[1]
            lines.append(line)
    out = []
    for line in lines:
        entry = deserialize_value(line, EventLogEntry)
        out.append(entry.dagster_event.event_type_value if entry.dagster_event else None)
    return out


def purge_freshness_events(
    el: GCSEventLogStorageV2,
    min_age_seconds: float = DEFAULT_MIN_AGE_SECONDS,
    delete: bool = False,
) -> PurgeReport:
    """Find (and with ``delete``, delete) the ``_runless`` objects holding only
    FRESHNESS_STATE_CHANGE events. See the module docstring."""
    if not isinstance(el, GCSEventLogStorageV2):
        raise ValueError("purge-freshness needs layout v2")
    if min_age_seconds < CLAIM_DEADLINE_SECONDS:
        raise ValueError(f"min_age_seconds must be at least {CLAIM_DEADLINE_SECONDS:.0f}")
    store = el.store
    before = store.requests.total
    t0 = time.perf_counter()
    rep = PurgeReport(dry_run=not delete)
    t = time.monotonic()
    listing = [
        o for o in el._raw_segments(EVENTS_PREFIX) if f"/{RUNLESS_DIR}/" in o.key
    ]
    cutoff = int((el._server_now(t) - min_age_seconds) * 1e6)
    rep.scanned = len(listing)
    old = [o for o in listing if o.generation <= cutoff]
    rep.young = len(listing) - len(old)
    kept_types: Counter = Counter()
    doomed: list[ObjectInfo] = []
    bodies = store.read_many([o.key for o in old])
    for o in old:
        got = bodies.get(o.key)
        if got is None:
            rep.vanished += 1
            continue
        types = _event_types(o.key, got[0])
        if types and all(et == FRESHNESS for et in types):
            doomed.append(o)
            rep.events += len(types)
            rep.bytes += len(got[0])
            if is_compacted(o.key):
                rep.compacted += 1
            else:
                rep.segments += 1
        else:
            rep.kept += 1
            kept_types.update(et or "(log line)" for et in types)
    rep.kept_types = dict(kept_types)
    if delete and doomed:
        el._delete_with_markers(doomed)
    rep.requests = store.requests.total - before
    rep.seconds = round(time.perf_counter() - t0, 3)
    return rep
