"""Generation claims through the real write path: are storage ids unique, and is nothing lost?

    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/claimed_ids.py
    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/claimed_ids.py

Knobs (environment): PROCS writer processes (12), THREADS writer threads per process (6),
SEGMENTS segments per scenario (50000), SCENARIOS (same_run,different_runs), TAILERS tail
processes (4), CLAIMS (1; 0 switches claims off on writers and readers, to measure the cost
they add), FINAL (1; 0 skips the final full read).

Each writer thread has its own GCSBucketStore and GCSEventLogStorageV2 (flush_events=1, so every
``store_event`` writes one segment through ``flush`` and returns once it is claimed) and stores
events with unique messages back to back. same_run: every writer appends to one run;
different_runs: one run per process. While they write, TAILERS processes tail by storage-id
cursor: same_run, each tails the run with ``get_records_for_run``; different_runs, each tails a
share of the runs (one thread per run) and the first also tails every run with
``get_logs_for_all_runs_by_log_id``. The tails run until the writers are done and then until a
read past the settle window returns nothing new.

Afterwards a fresh process reads everything (``_all_events``, the global read) and each run
(``get_records_for_run`` without a cursor), and every reader's output is checked against the
messages the writers stored: storage ids returned for two different events, events returned
twice, events never returned, and ids that disagree with the global read. The bucket is listed
to count leftover losing segments and markers. Writers report claims lost (each one a segment
written again), flush latency and requests per event.
"""

from __future__ import annotations

import logging
import math
import multiprocessing as mp
import os
import threading
import time
import uuid
from collections import Counter, defaultdict

PROCS = int(os.environ.get("PROCS", "12"))
THREADS = int(os.environ.get("THREADS", "6"))
SEGMENTS = int(os.environ.get("SEGMENTS", "50000"))
SCENARIOS = os.environ.get("SCENARIOS", "same_run,different_runs").split(",")
TAILERS = int(os.environ.get("TAILERS", "4"))
CLAIMS = os.environ.get("CLAIMS", "1") == "1"
FINAL = os.environ.get("FINAL", "1") == "1"
TAIL_GRACE = 3.0


def _bucket() -> str:
    from dagster_gcs_storage.testing import bucket_for

    return bucket_for("dagster-gcs-storage-bench")


def _log(prefix: str):
    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2

    log = GCSEventLogStorageV2(GCSBucketStore(_bucket(), prefix), flush_events=1,
                               flush_seconds=3600, flush_on_sigterm=False)
    log.claim_generations = CLAIMS
    return log


def _entry(run_id: str, msg: str):
    from dagster._core.events.log import EventLogEntry

    return EventLogEntry(error_info=None, level=logging.INFO, user_message=msg, run_id=run_id,
                         timestamp=time.time(), step_key=None, job_name="claims", dagster_event=None)


def warm(_):
    import dagster._core.events.log  # noqa: F401

    from dagster_gcs_storage import GCSBucketStore

    GCSBucketStore(_bucket(), "warm")
    return os.getpid()


def writer(args):
    prefix, run_id, w, n, start_at = args
    out = {"msgs": [], "lat": [], "claims_lost": 0, "segments": 0, "requests": Counter(),
           "errors": Counter()}
    lock = threading.Lock()

    def run(t: int) -> None:
        log = _log(prefix)
        log._date_for_write(run_id)
        log.store.requests.reset()
        msgs, lat = [], []
        while time.time() < start_at:
            time.sleep(0.001)
        for i in range(n):
            msg = f"w{w}-t{t}-{i}"
            t0 = time.perf_counter()
            try:
                log.store_event(_entry(run_id, msg))
            except Exception as e:  # counted; the event stays buffered and is retried below
                with lock:
                    out["errors"][type(e).__name__] += 1
            lat.append((time.perf_counter() - t0) * 1000)
            msgs.append(msg)
        log.flush()
        with lock:
            out["msgs"] += msgs
            out["lat"] += lat
            out["claims_lost"] += log.claims_lost
            out["segments"] += log.segments_written
            out["requests"].update(log.store.requests.counts)
        log.dispose()

    threads = [threading.Thread(target=run, args=(t,)) for t in range(THREADS)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    out["requests"] = dict(out["requests"])
    return out


def tailer(args):
    from dagster._core.event_api import EventLogCursor

    prefix, tasks, start_at, done = args
    results: dict[str, list[tuple[int, str]]] = {}
    stats = Counter()
    lock = threading.Lock()

    def tail(task: str) -> None:
        log = _log(prefix)
        got: list[tuple[int, str]] = []
        cursor = -1
        done_at = None
        while time.time() < start_at - 0.2:
            time.sleep(0.001)
        while True:
            if done_at is None and done.is_set():
                done_at = time.time()
            if task == "*":
                out = log.get_logs_for_all_runs_by_log_id(after_cursor=cursor, limit=2000)
                new = [(sid, e.user_message) for sid, e in out.items()]
                if out:
                    cursor = max(out)
            else:
                conn = log.get_records_for_run(
                    task, EventLogCursor.from_storage_id(cursor).to_string(), limit=2000
                )
                new = [(r.storage_id, r.event_log_entry.user_message) for r in conn.records]
                cursor = EventLogCursor.parse(conn.cursor).storage_id()
            got += new
            if done_at is not None and not new and time.time() > done_at + log.settle_seconds + TAIL_GRACE:
                break
            if not new:
                time.sleep(0.1)
        with lock:
            results[task] = got
            stats.update({"ignored": log.segments_ignored, "marker_lists": log.claim_marker_lists,
                          "claim_waits": log.claim_waits, "late": log.late_segments_detected,
                          "requests": log.store.requests.total})
        log.dispose()

    threads = [threading.Thread(target=tail, args=(task,)) for task in tasks]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    return results, dict(stats)


def final_read(args):
    prefix, run_ids = args
    from dagster_gcs_storage.event_log_v2 import GENS_PREFIX

    log = _log(prefix)
    log.store.set_read_workers(32)
    t = time.time()
    glob = [(e.storage_id, e.entry.user_message) for e in log._all_events()]
    t_glob = time.time() - t
    runs = {r: [(x.storage_id, x.event_log_entry.user_message)
                for x in log.get_records_for_run(r).records] for r in run_ids}
    listed = list(log.store.list("events/"))
    markers = list(log.store.list(GENS_PREFIX))
    stats = {"global_read_s": t_glob, "ignored": log.segments_ignored,
             "marker_lists": log.claim_marker_lists, "unclaimed_read": log.unclaimed_read,
             "segments_listed": len(listed), "markers": len(markers),
             "segment_generations": len({o.generation for o in listed})}
    log.dispose()
    return glob, runs, stats


def check(name: str, got: list[tuple[int, str]], expected: set[str],
          ids: dict[str, int] | None) -> dict:
    by_id = defaultdict(set)
    for sid, m in got:
        by_id[sid].add(m)
    msgs = Counter(m for _, m in got)
    return {
        "reader": name,
        "returned": len(got),
        "ids_shared_by_2_events": sum(1 for v in by_id.values() if len(v) > 1),
        "events_returned_twice": sum(1 for c in msgs.values() if c > 1),
        "never_returned": len(expected - set(msgs)),
        "unexpected": len(set(msgs) - expected),
        "id_differs_from_global": (sum(1 for sid, m in got if ids.get(m) != sid)
                                   if ids is not None else 0),
    }


def _q(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(q * len(xs)) - 1))] if xs else float("nan")


def run_scenario(pool, tpool, manager, base: str, scenario: str) -> dict:
    from dagster import DagsterRun

    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.runs_v2 import GCSRunStorageV2, RunLocator

    prefix = f"{base}/{scenario}"
    store = GCSBucketStore(_bucket(), prefix)
    runs = GCSRunStorageV2(store, RunLocator(store))
    run_ids = [str(uuid.uuid4()) for _ in range(1 if scenario == "same_run" else PROCS)]
    for r in run_ids:
        runs.add_run(DagsterRun(job_name="claims", run_id=r))
    n = SEGMENTS // (PROCS * THREADS)
    start_at = time.time() + 8.0
    done = manager.Event()
    if TAILERS:
        if scenario == "same_run":
            shares = [[run_ids[0]] for _ in range(TAILERS)]
        else:
            shares = [run_ids[i::TAILERS] for i in range(TAILERS)]
            shares[0] = ["*", *shares[0]]
        tres = tpool.map_async(tailer, [(prefix, s, start_at, done) for s in shares], chunksize=1)
    jobs = [(prefix, run_ids[0 if scenario == "same_run" else w], w, n, start_at)
            for w in range(PROCS)]
    t = time.time()
    parts = pool.map(writer, jobs, chunksize=1)
    wall = time.time() - start_at
    done.set()
    print(f"  {scenario}: writers done in {wall:.0f} s; waiting for tails", flush=True)
    tails = tres.get() if TAILERS else []
    expected = {m for p in parts for m in p["msgs"]}
    lat = [x for p in parts for x in p["lat"]]
    req = Counter()
    for p in parts:
        req.update(p["requests"])
    row = {
        "scenario": scenario, "events": len(expected), "wall_s": wall,
        "segments_written": sum(p["segments"] for p in parts),
        "claims_lost": sum(p["claims_lost"] for p in parts),
        "write_errors": dict(sum((Counter(p["errors"]) for p in parts), Counter())),
        "flush_ms_p50": _q(lat, 0.5), "flush_ms_p99": _q(lat, 0.99), "flush_ms_max": max(lat),
        "requests_per_event": sum(v for k, v in req.items() if not k.startswith("_")) / len(expected),
        "requests_by_op_per_event": {k: round(v / len(expected), 4) for k, v in sorted(req.items())},
        "writes_per_s": len(expected) / wall,
    }
    checks = []
    tail_stats = Counter()
    run_of = {m: run_ids[0 if scenario == "same_run" else int(m.split("-")[0][1:])]
              for m in expected}
    if FINAL:
        glob, per_run, fstats = pool.apply(final_read, ((prefix, run_ids),))
        ids = {m: sid for sid, m in glob}
        checks.append(check("global read (fresh storage)", glob, expected, None))
        for r, got in per_run.items():
            exp = {m for m in expected if run_of[m] == r}
            checks.append(check("run read (fresh storage)", got, exp, ids))
        row.update(fstats)
    else:
        ids = None
    for results, st in tails:
        tail_stats.update(st)
        for task, got in results.items():
            if task == "*":
                checks.append(check("global tail", got, expected, ids))
            else:
                exp = {m for m in expected if run_of[m] == task}
                checks.append(check("run tail", got, exp, ids))
    row["tail_stats"] = dict(tail_stats)
    agg: dict[str, Counter] = defaultdict(Counter)
    for c in checks:
        agg[c["reader"]]["readers"] += 1
        for k, v in c.items():
            if k != "reader":
                agg[c["reader"]][k] += v
    row["checks"] = {k: dict(v) for k, v in agg.items()}
    return row


def main() -> None:
    from dagster_gcs_storage.testing import delete_prefix, session_prefix, target_name

    bucket = _bucket()
    base = session_prefix("claims")
    print(f"target: {target_name()}  procs={PROCS} threads={THREADS} segments/scenario={SEGMENTS} "
          f"tailers={TAILERS} claims={CLAIMS}  prefix={base}", flush=True)
    ctx = mp.get_context("spawn")
    rows = []
    try:
        with ctx.Manager() as manager, ctx.Pool(PROCS) as pool, ctx.Pool(max(1, TAILERS)) as tpool:
            pool.map(warm, range(PROCS * 2), chunksize=1)
            tpool.map(warm, range(max(1, TAILERS) * 2), chunksize=1)
            for scenario in SCENARIOS:
                row = run_scenario(pool, tpool, manager, base, scenario)
                rows.append(row)
                print(row, flush=True)
    finally:
        t = time.time()
        n = delete_prefix(bucket, base)
        print(f"deleted {n} objects in {time.time() - t:.0f} s", flush=True)
    print()
    print("| scenario | events (= segments) | writes/s | claims lost (rewritten) | flush ms p50 / p99 "
          "/ max | requests/event | leftover segments | markers |")
    print("| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |")
    for r in rows:
        print(f"| {r['scenario']} | {r['events']} | {r['writes_per_s']:.0f} | {r['claims_lost']} | "
              f"{r['flush_ms_p50']:.0f} / {r['flush_ms_p99']:.0f} / {r['flush_ms_max']:.0f} | "
              f"{r['requests_per_event']:.3f} | "
              f"{r.get('segments_listed', 0) - r['events'] if FINAL else '-'} | "
              f"{r.get('markers', '-')} |")
    print()
    print("| scenario | reader | readers | events returned | ids shared by 2 events | events "
          "returned twice | never returned | id differs from global read |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in rows:
        for name, c in r["checks"].items():
            print(f"| {r['scenario']} | {name} | {c['readers']} | {c['returned']} | "
                  f"{c['ids_shared_by_2_events']} | {c['events_returned_twice']} | "
                  f"{c['never_returned']} | {c['id_differs_from_global']} |")


if __name__ == "__main__":
    main()
