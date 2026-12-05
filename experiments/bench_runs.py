"""Experiment 2 benchmark: get_runs / get_run_records latency and bucket requests per call.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/bench_runs.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/bench_runs.py

"cold" = a fresh GCSRunStorage (empty generation cache), as in a new process.
"warm" = the same storage object called again; only the listing is re-fetched.
Latency is the median of 5 calls. Emulator latency is not GCS latency.

Runs are seeded by writing run objects directly (create-only, 16 threads, storage ids preset,
counter set once at the end): seeding through add_run serialises on the run counter object,
which real GCS rate-limits. add_run itself is timed separately (median of ADD_RUNS sequential
calls). READ_WORKERS sets the thread pool for per-run GETs (default: the store's default).
Everything is written under a fresh key prefix and deleted at the end.
"""

import os
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from dagster import DagsterRun, RunsFilter

from dagster_gcs_storage import GCSBucketStore
from dagster_gcs_storage.runs import RUN_COUNTER_KEY, GCSRunStorage, _run_key, _RunRow
from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

BUCKET = bucket_for("dagster-gcs-storage-bench")
REPEAT = 5
ADD_RUNS = 5
SIZES = [int(n) for n in os.environ.get("SIZES", "10,100,1000").split(",")]
READ_WORKERS = int(os.environ["READ_WORKERS"]) if os.environ.get("READ_WORKERS") else None
total_requests = 0


def store(prefix: str) -> GCSBucketStore:
    s = GCSBucketStore(BUCKET, prefix)
    if READ_WORKERS:
        s.set_read_workers(READ_WORKERS)
    return s


def measure(make_storage, call):
    global total_requests
    times, reqs = [], []
    for _ in range(REPEAT):
        s = make_storage()
        s.store.requests.reset()
        t = time.perf_counter()
        call(s)
        times.append((time.perf_counter() - t) * 1000)
        reqs.append(s.store.requests.total)
        total_requests += s.store.requests.total
    return statistics.median(times), statistics.median(reqs)


def seed(prefix: str, n: int, jobs: list[str]) -> list[str]:
    global total_requests
    s = store(prefix)
    ids = [str(uuid.uuid4()) for _ in range(n)]
    now = time.time()

    def put(i: int) -> None:
        run = DagsterRun(job_name=jobs[i % 2], run_id=ids[i], tags={"k": str(i % 5)})
        row = _RunRow(
            run_id=run.run_id, storage_id=i + 1, run=run, status=run.status,
            tags=dict(run.tags_for_storage()), create_timestamp=now + i * 1e-3,
            update_timestamp=now + i * 1e-3,
        )
        s.write(_run_key(run.run_id), row.to_bytes(), if_generation_match=0)

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(put, range(n)))
    s.write(RUN_COUNTER_KEY, str(n).encode())
    total_requests += s.requests.total
    return ids


def main() -> None:
    global total_requests
    base = session_prefix("bench")
    print(f"target: {target_name()}  read_workers={READ_WORKERS or 'default'}  prefix={base}", flush=True)
    rows, add_rows = [], []
    try:
        for n in SIZES:
            prefix = f"{base}/n{n}"
            jobs = ["job_a", "job_b"]
            t = time.perf_counter()
            ids = seed(prefix, n, jobs)
            seed_ms = (time.perf_counter() - t) * 1000

            writer = GCSRunStorage(store(prefix))
            add_ms, add_reqs = [], []
            for _ in range(ADD_RUNS):
                writer.store.requests.reset()
                t = time.perf_counter()
                writer.add_run(DagsterRun(job_name="job_a", run_id=str(uuid.uuid4())))
                add_ms.append((time.perf_counter() - t) * 1000)
                add_reqs.append(writer.store.requests.total)
                total_requests += writer.store.requests.total
            add_rows.append((n, statistics.median(add_ms), max(add_ms), statistics.median(add_reqs)))

            cold = lambda: GCSRunStorage(store(prefix))  # noqa: E731
            warm_s = GCSRunStorage(store(prefix))
            warm_s.get_runs()
            total_requests += warm_s.store.requests.total
            warm = lambda: warm_s  # noqa: E731

            cases = {
                "get_runs()": lambda s: s.get_runs(),
                "get_runs(limit=25)": lambda s: s.get_runs(limit=25),
                "get_runs(job_name, tag)": lambda s: s.get_runs(RunsFilter(job_name="job_a", tags={"k": "1"})),
                "get_run_records()": lambda s: s.get_run_records(),
                "get_runs_count()": lambda s: s.get_runs_count(),
                "get_runs(run_ids=[one])": lambda s: s.get_runs(RunsFilter(run_ids=[ids[0]])),
            }
            for name, call in cases.items():
                c_ms, c_req = measure(cold, call)
                w_ms, w_req = measure(warm, call)
                rows.append((n, name, c_ms, c_req, w_ms, w_req))
            print(
                f"n={n}: seeded in {seed_ms:.0f} ms; add_run median {add_rows[-1][1]:.1f} ms "
                f"(max {add_rows[-1][2]:.1f}), {add_rows[-1][3]:.0f} requests",
                flush=True,
            )
    finally:
        deleted = delete_prefix(BUCKET, base)
        print(f"cleanup: deleted {deleted} objects under {base}/")

    print()
    print("| runs | call | cold ms | cold requests | warm ms | warm requests |")
    print("| ---: | --- | ---: | ---: | ---: | ---: |")
    for n, name, c_ms, c_req, w_ms, w_req in rows:
        print(f"| {n} | `{name}` | {c_ms:.1f} | {c_req:.0f} | {w_ms:.1f} | {w_req:.0f} |")
    print()
    print(f"| runs | add_run median ms (of {ADD_RUNS}) | max ms | requests |")
    print("| ---: | ---: | ---: | ---: |")
    for n, med, mx, req in add_rows:
        print(f"| {n} | {med:.1f} | {mx:.1f} | {req:.0f} |")
    print(f"\ntotal bucket requests counted (excluding cleanup): {total_requests}")


if __name__ == "__main__":
    main()
