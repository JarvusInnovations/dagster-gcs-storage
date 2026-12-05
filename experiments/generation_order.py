"""Experiment A (layout v2): are segment generations a safe event cursor?

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/generation_order.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/generation_order.py

WRITERS spawned processes each store EVENTS events through GCSEventLogStorageV2 with
flush_events=FLUSH, so each writer commits EVENTS/FLUSH segments (one object each, distinct
names), all at once. Scenarios: same_run (every writer appends to one run, the multiprocess
executor shape) and different_runs (one run per writer). Meanwhile a reader in this process lists
the events prefix in a loop. Each writer records the wall-clock start and end of every segment
write; all processes run on one host, so those clocks agree.

Measured:
  generation collisions  two segments (different names) with the same generation
  happens-before order   pairs of segment writes where A's write returned before B's started,
                         yet generation(A) > generation(B). Overlapping writes have no defined
                         order and are not counted.
  late segments          a segment that first appeared in a listing after the reader had already
                         seen a higher generation (globally, and within its run): a reader tailing
                         "after cursor N" would skip it for good. "late by" is how far (in
                         generation microseconds, shown as ms) it was below the highest seen
  generation vs clock    generation minus the writer's wall clock (microseconds) at write start
                         and end: where in the request the generation is taken
  events/s, requests/event
Every case writes under a fresh key prefix that is deleted when it ends.
"""

from __future__ import annotations

import bisect
import logging
import multiprocessing as mp
import os
import statistics
import time
import uuid
from collections import defaultdict

from dagster import DagsterRun
from dagster._core.events.log import EventLogEntry

from dagster_gcs_storage import GCSBucketStore
from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2
from dagster_gcs_storage.runs_v2 import GCSRunStorageV2, RunLocator
from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

BUCKET = bucket_for("dagster-gcs-storage-bench")
WRITERS = int(os.environ.get("WRITERS", "6"))
EVENTS = int(os.environ.get("EVENTS", "150"))
FLUSH = int(os.environ.get("FLUSH", "5"))


class TimedStore(GCSBucketStore):
    """Records (key, start, end, generation) of every segment write."""

    def __init__(self, *a, **kw) -> None:
        super().__init__(*a, **kw)
        self.segment_writes: list[tuple[str, float, float, int]] = []

    def write(self, key, data, if_generation_match=None, metadata=None):
        t0 = time.time()
        gen = super().write(key, data, if_generation_match, metadata)
        if key.endswith(".jsonl"):
            self.segment_writes.append((key, t0, time.time(), gen))
        return gen


def writer(args):
    prefix, run_id, w, start_at = args
    store = TimedStore(BUCKET, prefix)
    log = GCSEventLogStorageV2(store, flush_events=FLUSH, flush_seconds=3600)
    while time.time() < start_at:
        time.sleep(0.001)
    t = time.time()
    for i in range(EVENTS):
        log.store_event(
            EventLogEntry(
                error_info=None, level=logging.INFO, user_message=f"w{w}-{i}", run_id=run_id,
                timestamp=time.time(), step_key=None, job_name="gen", dagster_event=None,
            )
        )
    log.flush()
    elapsed = time.time() - t
    log.dispose()
    return store.segment_writes, store.requests.total, elapsed


def run_case(base: str, scenario: str) -> dict:
    prefix = f"{base}/{scenario}"
    try:
        return _run_case(prefix, scenario)
    finally:
        delete_prefix(BUCKET, prefix)


def _run_case(prefix: str, scenario: str) -> dict:
    store = GCSBucketStore(BUCKET, prefix)
    runs = GCSRunStorageV2(store, RunLocator(store))
    run_ids = [str(uuid.uuid4()) for _ in range(1 if scenario == "same_run" else WRITERS)]
    for r in run_ids:
        runs.add_run(DagsterRun(job_name="gen", run_id=r))
    start_at = time.time() + 4.0
    jobs = [(prefix, run_ids[0 if scenario == "same_run" else w], w, start_at) for w in range(WRITERS)]
    store.requests.reset()
    seen: dict[str, int] = {}
    late_g = late_r = polls = 0
    late_by_ms: list[float] = []  # how far below the highest generation already seen
    gmax = -1
    rmax: dict[str, int] = defaultdict(lambda: -1)
    with mp.get_context("spawn").Pool(WRITERS) as pool:
        res = pool.map_async(writer, jobs)
        while True:
            done = res.ready()
            fresh = []
            for o in store.list("events/"):
                if o.key.endswith(".jsonl") and o.key not in seen:
                    seen[o.key] = o.generation
                    fresh.append(o)
            for o in fresh:
                run_dir = o.key.split("/")[-2]
                if o.generation < gmax:
                    late_g += 1
                    late_by_ms.append((gmax - o.generation) / 1000)
                if o.generation < rmax[run_dir]:
                    late_r += 1
            for o in fresh:  # a poll is one listing: raise the cursors after the whole page
                gmax = max(gmax, o.generation)
                run_dir = o.key.split("/")[-2]
                rmax[run_dir] = max(rmax[run_dir], o.generation)
            polls += 1
            if done:
                break
        results = res.get()

    writes = [w for r in results for w in r[0]]
    gens = [w[3] for w in writes]
    collisions = len(gens) - len(set(gens))
    # happens-before violations: A.end < B.start and gen(A) > gen(B)
    by_end = sorted(writes, key=lambda w: w[2])
    ends = [w[2] for w in by_end]
    prefix_max = []
    m = -1
    for w in by_end:
        m = max(m, w[3])
        prefix_max.append(m)
    violations = 0
    hb_pairs = 0
    for b in writes:
        k = bisect.bisect_left(ends, b[1])
        hb_pairs += k
        if k and prefix_max[k - 1] > b[3]:
            violations += sum(1 for a in by_end[:k] if a[3] > b[3])
    off_start = [w[3] - w[1] * 1e6 for w in writes]
    off_end = [w[3] - w[2] * 1e6 for w in writes]
    reqs = sum(r[1] for r in results)
    elapsed = max(r[2] for r in results)
    return {
        "scenario": scenario,
        "segments": len(writes),
        "listed": len(seen),
        "collisions": collisions,
        "hb_pairs": hb_pairs,
        "hb_violations": violations,
        "late_global": late_g,
        "late_run": late_r,
        "late_by_ms": [round(x, 1) for x in late_by_ms],
        "polls": polls,
        "gen_minus_start_ms": statistics.median(off_start) / 1000,
        "gen_minus_end_ms": statistics.median(off_end) / 1000,
        "gen_in_window": sum(1 for w in writes if w[1] * 1e6 <= w[3] <= w[2] * 1e6),
        "events_per_s": WRITERS * EVENTS / elapsed,
        "req_per_event": reqs / (WRITERS * EVENTS),
        "write_ms_median": statistics.median((w[2] - w[1]) * 1000 for w in writes),
    }


def main() -> None:
    base = session_prefix("genorder")
    print(f"target: {target_name()}  writers={WRITERS} events={EVENTS} flush={FLUSH}  prefix={base}", flush=True)
    rows = []
    try:
        for scenario in ("same_run", "different_runs"):
            r = run_case(base, scenario)
            rows.append(r)
            print(r, flush=True)
    finally:
        delete_prefix(BUCKET, base)
    print()
    print(
        "| scenario | segments (listed) | generation collisions | happens-before pairs | "
        "order violations | late segments global | late segments per run | late by (ms) | reader polls | "
        "gen in write window | gen - write start ms | gen - write end ms | events/s | requests/event |"
    )
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in rows:
        print(
            f"| {r['scenario']} | {r['segments']} ({r['listed']}) | {r['collisions']} | {r['hb_pairs']} | "
            f"{r['hb_violations']} | {r['late_global']} | {r['late_run']} | "
            f"{', '.join(map(str, r['late_by_ms'])) or '-'} | {r['polls']} | "
            f"{r['gen_in_window']}/{r['segments']} | {r['gen_minus_start_ms']:.1f} | "
            f"{r['gen_minus_end_ms']:.1f} | {r['events_per_s']:.0f} | {r['req_per_event']:.3f} |"
        )


if __name__ == "__main__":
    main()
