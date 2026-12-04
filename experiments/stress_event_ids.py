"""Experiment 3: compare event storage_id schemes under concurrent multi-process writers.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/stress_event_ids.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/stress_event_ids.py

Every case writes under a fresh key prefix that is deleted when the case ends.

For each scheme and scenario, WRITERS spawned processes (as Dagster's multiprocess executor
spawns step workers) each store EVENTS events one store_event call at a time, with a small
random pause between calls. Scenarios:

  same_run        every writer appends to one run (multiprocess executor, one run)
  different_runs  each writer appends to its own run (several runs at once)

While they write, a reader in this process lists the event objects continuously. Object keys
carry the storage id, so a listing shows every committed id without reading bodies.

Measured:
  collisions     ids handed out twice: rejected create-only writes (same key) plus duplicate
                 ids across different keys in the final listing
  out-of-order   events whose id is lower than the id of some event that committed earlier
                 (commit = write returned), globally and within each run
  cursor skips   ids that first became visible to the reader after it had already seen a
                 higher id: a reader paging "after cursor N" would never return them.
                 Counted for a global cursor and for a per-run cursor.
"""

from __future__ import annotations

import logging
import os
import multiprocessing as mp
import random
import time
import uuid
from collections import defaultdict

from dagster import DagsterRun
from dagster._core.events.log import EventLogEntry

from dagster_gcs_storage import GCSBucketStore, PreconditionFailed
from dagster_gcs_storage.event_log import GCSEventLogStorage
from dagster_gcs_storage.runs import GCSRunStorage
from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

BUCKET = bucket_for("dagster-gcs-storage-bench")
WRITERS = 6
EVENTS = 60
_ALL_SCHEMES = {"block100": ("block", 100), "block1": ("block", 1), "time": ("time", None), "runseq": ("runseq", None)}
# SCHEMES=block100,time picks a subset
SCHEMES = [_ALL_SCHEMES[s] for s in os.environ.get("SCHEMES", "block100,block1,time,runseq").split(",")]
# 1 = measure the raw schemes; 5 = the storage's default retry on a rejected create-only write
WRITE_ATTEMPTS = int(os.environ.get("WRITE_ATTEMPTS", "5"))


def writer(args):
    prefix, scheme, block_size, run_id, w, start_at = args
    store = GCSBucketStore(BUCKET, prefix)
    log = GCSEventLogStorage(
        store, id_scheme=scheme, block_size=block_size or 100, write_attempts=WRITE_ATTEMPTS
    )
    rng = random.Random(w)
    while time.time() < start_at:
        time.sleep(0.001)
    commits, rejected, failed = {}, 0, []
    t_first = time.time()
    for i in range(EVENTS):
        entry = EventLogEntry(
            error_info=None, level=logging.INFO, user_message=f"w{w}-{i}", run_id=run_id,
            timestamp=time.time(), step_key=None, job_name="stress", dagster_event=None,
        )
        try:
            log.store_event(entry)
            commits[f"w{w}-{i}"] = time.time()
        except PreconditionFailed:
            rejected += 1  # gave up after WRITE_ATTEMPTS: the event is lost
        except Exception as e:  # anything else (e.g. a rate limit or an exhausted CAS budget)
            failed.append(f"{type(e).__name__}: {str(e)[:120]}")
        time.sleep(rng.random() * 0.005)
    elapsed = time.time() - t_first
    return commits, rejected, log.id_conflicts, store.requests.total, failed, elapsed, dict(store.requests.counts)


def key_id(key: str) -> tuple[str, int]:
    _, run_dir, name = key.split("/", 2)
    return run_dir, int(name.split(".")[0])


def run_case(base, scheme, block_size, scenario):
    prefix = f"{base}/{uuid.uuid4().hex[:8]}"
    try:
        return _run_case(prefix, scheme, block_size, scenario)
    finally:
        delete_prefix(BUCKET, prefix)


def _run_case(prefix, scheme, block_size, scenario):
    store = GCSBucketStore(BUCKET, prefix)
    runs = GCSRunStorage(store)
    run_ids = [str(uuid.uuid4()) for _ in range(1 if scenario == "same_run" else WRITERS)]
    for r in run_ids:
        runs.add_run(DagsterRun(job_name="stress", run_id=r))
    start_at = time.time() + 3.0  # let spawned interpreters import before writing
    jobs = [
        (prefix, scheme, block_size, run_ids[0 if scenario == "same_run" else w], w, start_at)
        for w in range(WRITERS)
    ]
    ctx = mp.get_context("spawn")
    with ctx.Pool(WRITERS) as pool:
        async_res = pool.map_async(writer, jobs)
        # reader: list continuously while writers run
        seen: set[tuple[str, int]] = set()
        gmax = -1
        rmax: dict[str, int] = defaultdict(lambda: -1)
        g_skips = r_skips = polls = 0
        while True:
            done = async_res.ready()
            for o in store.list("events/"):
                run_dir, sid = key_id(o.key)
                if (run_dir, sid) in seen:
                    continue
                seen.add((run_dir, sid))
                if sid < gmax:
                    g_skips += 1
                if sid < rmax[run_dir]:
                    r_skips += 1
            # update maxima only after the whole listing: one poll is one page read
            for run_dir, sid in seen:
                gmax = max(gmax, sid)
                rmax[run_dir] = max(rmax[run_dir], sid)
            polls += 1
            if done:
                break
        results = async_res.get()

    commits, lost, rejected, reqs, errors, durations = {}, 0, 0, 0, [], []
    ops: dict[str, int] = defaultdict(int)
    for c, lo, r, q, f, d, counts in results:
        commits.update(c)
        lost += lo
        rejected += r
        reqs += q
        errors += f
        durations.append(d)
        for k, v in counts.items():
            ops[k] += v
    lost += len(errors)

    # map message -> (run, id) by reading the final log
    reader = GCSEventLogStorage(GCSBucketStore(BUCKET, prefix))
    by_msg = {}
    id_counts: dict[int, int] = defaultdict(int)
    for run_id in run_ids:
        for rec in reader.get_records_for_run(run_id).records:
            by_msg[rec.event_log_entry.user_message] = (run_id, rec.storage_id)
            id_counts[rec.storage_id] += 1
    dup_ids = sum(n - 1 for n in id_counts.values() if n > 1)

    ordered = sorted(
        (t, by_msg[m]) for m, t in commits.items() if m in by_msg
    )
    g_ooo = r_ooo = 0
    gmax = -1
    rmax2: dict[str, int] = defaultdict(lambda: -1)
    for _, (run_id, sid) in ordered:
        if sid < gmax:
            g_ooo += 1
        if sid < rmax2[run_id]:
            r_ooo += 1
        gmax = max(gmax, sid)
        rmax2[run_id] = max(rmax2[run_id], sid)

    return {
        "scheme": scheme if block_size is None else f"{scheme}(N={block_size})",
        "scenario": scenario,
        "written": len(commits),
        "attempted": WRITERS * EVENTS,
        "collisions": rejected + dup_ids,
        "rejected": rejected,
        "lost": lost,
        "dup_ids": dup_ids,
        "g_ooo": g_ooo,
        "r_ooo": r_ooo,
        "g_skips": g_skips,
        "r_skips": r_skips,
        "polls": polls,
        "req_per_event": reqs / max(1, WRITERS * EVENTS),
        "events_per_s": len(commits) / max(durations),
        "writer_seconds": max(durations),
        "ops": dict(ops),
        "errors": sorted(set(errors))[:5],
        "n_errors": len(errors),
        "reader_requests": store.requests.total,
    }


def main():
    base = session_prefix("stress")
    print(f"target: {target_name()}  prefix={base}", flush=True)
    rows = []
    for scheme, bs in SCHEMES:
        for scenario in ("same_run", "different_runs"):
            r = run_case(base, scheme, bs, scenario)
            rows.append(r)
            print(r, flush=True)  # noqa: T201
    print()
    print(f"{WRITERS} writer processes x {EVENTS} store_event calls each ({WRITERS * EVENTS} events), write_attempts={WRITE_ATTEMPTS}.")
    print()
    print("| scheme | scenario | stored / attempted | id collisions (rejected writes + duplicate ids) | out-of-order global | out-of-order within run | cursor skips global | cursor skips per run | bucket requests per event | events/s |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in rows:
        print(
            f"| {r['scheme']} | {r['scenario']} | {r['written']} / {r['attempted']} | "
            f"{r['collisions']} ({r['rejected']} + {r['dup_ids']}) | {r['g_ooo']} | {r['r_ooo']} | "
            f"{r['g_skips']} | {r['r_skips']} | {r['req_per_event']:.2f} | {r['events_per_s']:.1f} |"
        )
    for r in rows:
        if r["n_errors"]:
            print(f"{r['scheme']} {r['scenario']}: {r['n_errors']} events failed: {r['errors']}")
    print(f"total cleanup prefix: {base}/ (each case deleted its own sub-prefix)")


if __name__ == "__main__":
    main()
