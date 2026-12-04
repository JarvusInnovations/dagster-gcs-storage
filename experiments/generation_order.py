"""Experiment A (layout v2): are segment generations a safe event cursor, and how late can a
segment become visible?

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/generation_order.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/generation_order.py

Knobs (environment): WRITERS writer processes (8), READERS reader processes (3), EVENTS events per
writer per batch (60), FLUSH events per segment (1), BATCHES batches per scenario (1), SCENARIOS
(same_run,different_runs), SEGMENT_LOG (append one JSON line per segment to this path).

Each batch: WRITERS spawned processes store EVENTS events each through GCSEventLogStorageV2 with
flush_events=FLUSH, so each commits EVENTS/FLUSH segments (one object each, distinct names), all
at once, into a fresh run (same_run: every writer appends to one run, the multiprocess executor
shape; different_runs: one run per writer) under a fresh key prefix. Meanwhile READERS separate
processes list the batch's events prefix in a tight loop and record, for every listing, when it
started and ended and which segments it held. The writer and reader pools are spawned once and
reused for every batch. All processes run on one host, so their wall clocks (``time.time()``)
agree; the server's clock is related to them only through the measured offset bounds below.

Per segment:
  generation             server commit timestamp (microseconds)
  write start / return   writer wall clock just before the upload call and just after it returned
  first listed           end of the first listing (any reader) that held it, and start of the last
                         listing (any reader) that did not
  Date                   the Date header of the write's response (whole seconds)

Measured:
  generation collisions  two segments (different names) with the same generation
  happens-before order   pairs where A's write returned before B's started, yet gen(A) > gen(B)
  late segments          strict, per reader: a listing held a segment of higher generation (same
                         scope) and not this one, which a later listing held. A reader tailing
                         "after cursor N" from that listing skips it for good. Scope is global
                         (one tail over all runs) or per run. Lateness = end of the listing that
                         first held it minus end of the listing that first held the higher one.
                         "in flight": its write had not returned when the listing that missed it
                         started
  read-after-write gaps  a listing that started after the segment's write had returned did not
                         hold it (GCS documents strong list-after-write consistency)
  return-order lateness  write return of a segment minus the earliest write return of any
                         higher-generation segment in its scope, floored at 0; > 0 means a lower
                         id was still in flight after a higher one had been acknowledged
  write return - gen     how long after its generation was taken the write call returned
  visible - gen          (first listed) - generation: an upper bound on when it became listable;
                         (last listing without it, start) - generation: a lower bound
  clock offset           server - host clock, bounded by [max(gen - return), min(gen - start)]
                         over all writes (each generation lies inside its own write's window)
Every batch writes under a fresh key prefix that is deleted when it ends.
"""

from __future__ import annotations

import bisect
import email.utils
import json
import logging
import math
import multiprocessing as mp
import os
import threading
import time
import uuid
from collections import defaultdict

WRITERS = int(os.environ.get("WRITERS", "8"))
READERS = int(os.environ.get("READERS", "3"))
EVENTS = int(os.environ.get("EVENTS", "60"))
FLUSH = int(os.environ.get("FLUSH", "1"))
BATCHES = int(os.environ.get("BATCHES", "1"))
SCENARIOS = os.environ.get("SCENARIOS", "same_run,different_runs").split(",")
SEGMENT_LOG = os.environ.get("SEGMENT_LOG")
READ_DEADLINE = 300.0


def _bucket() -> str:
    from dagster_gcs_storage.testing import bucket_for

    return bucket_for("dagster-gcs-storage-bench")


def _timed_store_cls():
    from dagster_gcs_storage import GCSBucketStore

    class TimedStore(GCSBucketStore):
        """Records (key, start, return, generation, Date header) of every segment write."""

        def __init__(self, *a, **kw) -> None:
            super().__init__(*a, **kw)
            self.segment_writes: list[tuple[str, float, float, int, float | None]] = []
            self._tl = threading.local()
            self._client._http.hooks["response"].append(self._keep_date)

        def _keep_date(self, response, *args, **kwargs):
            d = response.headers.get("Date")
            self._tl.date = email.utils.parsedate_to_datetime(d).timestamp() if d else None
            return response

        def write(self, key, data, if_generation_match=None, metadata=None):
            self._tl.date = None
            t0 = time.time()
            gen = super().write(key, data, if_generation_match, metadata)
            t1 = time.time()
            if key.endswith(".jsonl"):
                self.segment_writes.append((key, t0, t1, gen, getattr(self._tl, "date", None)))
            return gen

    return TimedStore


def writer(args):
    from dagster._core.events.log import EventLogEntry

    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2

    prefix, run_id, w, start_at = args
    store = _timed_store_cls()(_bucket(), prefix)
    log = GCSEventLogStorageV2(store, flush_events=FLUSH, flush_seconds=3600, flush_on_sigterm=False)
    log._date_for_write(run_id)  # pointer read before the clock starts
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


def reader(args):
    """List the prefix in a tight loop until every expected segment has been listed."""
    from dagster_gcs_storage import GCSBucketStore

    prefix, expected, start_at = args
    store = GCSBucketStore(_bucket(), prefix)
    list(store.list("events/"))  # warm the connection
    while time.time() < start_at - 0.2:
        time.sleep(0.001)
    polls: list[tuple[float, float]] = []
    first: dict[str, int] = {}
    deadline = time.time() + READ_DEADLINE
    while time.time() < deadline:
        t0 = time.time()
        infos = [o for o in store.list("events/") if o.key.endswith(".jsonl")]
        t1 = time.time()
        i = len(polls)
        polls.append((t0, t1))
        for o in infos:
            if o.key not in first:
                first[o.key] = i
        if len(first) >= expected:
            break
    return polls, first


def warm(kind: str) -> int:
    """Import everything a pool process needs before the first batch's clock starts."""
    if kind == "writer":
        import dagster._core.events.log  # noqa: F401

        import dagster_gcs_storage.event_log_v2  # noqa: F401
    from dagster_gcs_storage import GCSBucketStore

    GCSBucketStore(_bucket(), "warm")
    return os.getpid()


def _q(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(q * len(xs)) - 1))]


def _dist(xs: list[float]) -> dict:
    return {
        "n": len(xs),
        "p50": _q(xs, 0.5),
        "p99": _q(xs, 0.99),
        "p999": _q(xs, 0.999),
        "max": max(xs) if xs else float("nan"),
        "min": min(xs) if xs else float("nan"),
    }


def run_batch(wpool, rpool, base: str, scenario: str, b: int) -> dict:
    from dagster_gcs_storage.testing import delete_prefix

    prefix = f"{base}/{scenario}/{b:03d}"
    try:
        return _run_batch(wpool, rpool, prefix, scenario)
    finally:
        delete_prefix(_bucket(), prefix)


def _run_batch(wpool, rpool, prefix: str, scenario: str) -> dict:
    from dagster import DagsterRun

    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.runs_v2 import GCSRunStorageV2, RunLocator

    store = GCSBucketStore(_bucket(), prefix)
    runs = GCSRunStorageV2(store, RunLocator(store))
    run_ids = [str(uuid.uuid4()) for _ in range(1 if scenario == "same_run" else WRITERS)]
    for r in run_ids:
        runs.add_run(DagsterRun(job_name="gen", run_id=r))
    per_writer = math.ceil(EVENTS / FLUSH)
    start_at = time.time() + 3.0
    jobs = [(prefix, run_ids[0 if scenario == "same_run" else w], w, start_at) for w in range(WRITERS)]
    rres = rpool.map_async(reader, [(prefix, WRITERS * per_writer, start_at)] * READERS)
    results = wpool.map(writer, jobs)
    reads = rres.get()
    return {"writes": [w for r in results for w in r[0]], "reads": reads,
            "requests": sum(r[1] for r in results), "elapsed": max(r[2] for r in results)}


def analyse(scenario: str, batches: list[dict], seglog) -> dict:
    out: dict[str, float] = defaultdict(float)
    lists: dict[str, list[float]] = defaultdict(list)
    late_examples: list[dict] = []
    off_lo, off_hi = -1e18, 1e18
    for bi, bt in enumerate(batches):
        writes = bt["writes"]
        reads = bt["reads"]
        by_key = {w[0]: w for w in writes}
        gens = [w[3] for w in writes]
        out["segments"] += len(writes)
        out["collisions"] += len(gens) - len(set(gens))
        out["requests"] += bt["requests"]
        out["events"] += WRITERS * EVENTS
        out["elapsed"] += bt["elapsed"]
        out["polls"] += sum(len(r[0]) for r in reads)
        lists["listing_ms"].extend((t1 - t0) * 1000 for r in reads for t0, t1 in r[0])
        # happens-before violations: A.end < B.start and gen(A) > gen(B)
        by_end = sorted(writes, key=lambda w: w[2])
        ends = [w[2] for w in by_end]
        prefix_max, m = [], -1
        for w in by_end:
            m = max(m, w[3])
            prefix_max.append(m)
        for w in writes:
            k = bisect.bisect_left(ends, w[1])
            out["hb_pairs"] += k
            if k and prefix_max[k - 1] > w[3]:
                out["hb_violations"] += sum(1 for a in by_end[:k] if a[3] > w[3])
        for key, t0, t1, g, date in writes:
            off_lo = max(off_lo, g - t1 * 1e6)
            off_hi = min(off_hi, g - t0 * 1e6)
            lists["write_ms"].append((t1 - t0) * 1000)
            lists["ret_minus_gen_ms"].append((t1 * 1e6 - g) / 1000)
            lists["gen_minus_start_ms"].append((g - t0 * 1e6) / 1000)
            if date is not None:
                lists["date_minus_gen_ms"].append((date - g / 1e6) * 1000)

        # first listed (end of first listing holding it) and last listing without it (start)
        seen_end: dict[str, float] = {}
        miss_start: dict[str, float] = {}
        for polls, first in reads:
            for key, i in first.items():
                seen_end[key] = min(seen_end.get(key, 1e18), polls[i][1])
                if i > 0:
                    miss_start[key] = max(miss_start.get(key, -1e18), polls[i - 1][0])
                    if polls[i - 1][0] > by_key[key][2]:
                        out["raw_gaps"] += 1
        out["unlisted"] += sum(1 for k in by_key if k not in seen_end)
        for key, t0, t1, g, date in writes:
            if key in seen_end:
                lists["vis_upper_ms"].append((seen_end[key] * 1e6 - g) / 1000)
            if key in miss_start:
                lists["vis_lower_ms"].append((miss_start[key] * 1e6 - g) / 1000)

        late_count: dict[str, int] = defaultdict(int)
        for kind in ("global", "run"):
            scopes: dict[str, list] = defaultdict(list)
            for w in writes:
                scopes["*" if kind == "global" else w[0].split("/")[-2]].append(w)
            for ws in scopes.values():
                ws_desc = sorted(ws, key=lambda w: -w[3])
                # return-order lateness
                best = None
                for w in ws_desc:
                    if best is not None:
                        lists[f"ret_late_{kind}_ms"].append(max(0.0, (w[2] - best) * 1000))
                        out[f"ret_inversions_{kind}"] += int(w[2] > best)
                    best = w[2] if best is None else min(best, w[2])
                # strict per-reader lateness
                for ri, (polls, first) in enumerate(reads):
                    best_i = None
                    for w in ws_desc:
                        i = first.get(w[0])
                        if i is None:
                            continue
                        if best_i is not None and best_i < i:
                            out[f"late_{kind}"] += 1
                            ms = (polls[i][1] - polls[best_i][1]) * 1000
                            lists[f"late_{kind}_ms"].append(ms)
                            prev = polls[i - 1]
                            in_flight = w[2] > prev[0]
                            out[f"late_{kind}_in_flight"] += int(in_flight)
                            higher = max(x[3] for x in ws if first.get(x[0], 10**9) < i)
                            late_examples.append({
                                "scope": kind, "reader": ri, "batch": bi, "late_ms": round(ms, 1),
                                "below_cursor_ms": round((higher - w[3]) / 1000, 1),
                                "write_ms": round((w[2] - w[1]) * 1000, 1),
                                "ret_minus_gen_ms": round((w[2] * 1e6 - w[3]) / 1000, 1),
                                "ret_minus_missing_listing_start_ms": round((w[2] - prev[0]) * 1000, 1),
                                "in_flight": in_flight,
                            })
                            late_count[w[0]] += 1
                        best_i = i if best_i is None else min(best_i, i)
        if seglog is not None:
            for key, t0, t1, g, date in writes:
                seglog.write(json.dumps({
                    "scenario": scenario, "flush": FLUSH, "batch": bi, "key": key, "gen": g,
                    "start": t0, "ret": t1, "date": date, "first_listed": seen_end.get(key),
                    "last_unlisted": miss_start.get(key), "late": late_count[key],
                }) + "\n")
    res: dict = dict(out)
    res["clock_off_lo_ms"] = off_lo / 1000
    res["clock_off_hi_ms"] = off_hi / 1000
    res["scenario"] = scenario
    res["dists"] = {k: _dist(v) for k, v in lists.items()}
    res["late_examples"] = late_examples
    return res


def main() -> None:
    from dagster_gcs_storage.testing import delete_prefix, session_prefix, target_name

    bucket = _bucket()
    base = session_prefix("genorder")
    print(f"target: {target_name()}  writers={WRITERS} readers={READERS} events={EVENTS} "
          f"flush={FLUSH} batches={BATCHES}  prefix={base}", flush=True)
    seglog = open(SEGMENT_LOG, "a") if SEGMENT_LOG else None
    rows = []
    ctx = mp.get_context("spawn")
    try:
        with ctx.Pool(WRITERS) as wpool, ctx.Pool(READERS) as rpool:
            wpool.map(warm, ["writer"] * WRITERS * 2, chunksize=1)
            rpool.map(warm, ["reader"] * READERS * 2, chunksize=1)
            for scenario in SCENARIOS:
                batches = []
                for b in range(BATCHES):
                    t = time.time()
                    bt = run_batch(wpool, rpool, base, scenario, b)
                    batches.append(bt)
                    print(f"  {scenario} batch {b}: {len(bt['writes'])} segments, "
                          f"{sum(len(r[0]) for r in bt['reads'])} listings, {time.time() - t:.1f} s",
                          flush=True)
                r = analyse(scenario, batches, seglog)
                rows.append(r)
                print(json.dumps(r, default=lambda x: round(x, 3)), flush=True)
    finally:
        if seglog:
            seglog.close()
        delete_prefix(bucket, base)
    print()
    print("| scenario | segments | collisions | happens-before pairs | order violations | "
          "late global (in flight) | late per run (in flight) | read-after-write gaps | "
          "listings | events/s | requests/event |")
    print("| --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | ---: |")
    for r in rows:
        print(
            f"| {r['scenario']} | {int(r['segments'])} | {int(r['collisions'])} | "
            f"{int(r['hb_pairs'])} | {int(r.get('hb_violations', 0))} | "
            f"{int(r.get('late_global', 0))} ({int(r.get('late_global_in_flight', 0))}) | "
            f"{int(r.get('late_run', 0))} ({int(r.get('late_run_in_flight', 0))}) | "
            f"{int(r.get('raw_gaps', 0))} | {int(r['polls'])} | "
            f"{r['events'] / r['elapsed']:.0f} | {r['requests'] / r['events']:.3f} |"
        )
    print()
    print("| scenario | quantity (ms) | n | min | p50 | p99 | p99.9 | max |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in rows:
        for k, v in r["dists"].items():
            print(f"| {r['scenario']} | {k} | {v['n']} | {v['min']:.1f} | {v['p50']:.1f} | "
                  f"{v['p99']:.1f} | {v['p999']:.1f} | {v['max']:.1f} |")
        print(f"| {r['scenario']} | clock offset, server - host | | "
              f"{r['clock_off_lo_ms']:.1f} | | | | {r['clock_off_hi_ms']:.1f} |")


if __name__ == "__main__":
    main()
