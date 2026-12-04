"""Experiment 2 benchmark: get_runs / get_run_records latency and bucket requests per call.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/bench_runs.py

"cold" = a fresh GCSRunStorage (empty generation cache), as in a new process.
"warm" = the same storage object called again; only the listing is re-fetched.
Latency is the median of 5 calls. Emulator latency is not GCS latency.
"""

import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from dagster import DagsterRun, RunsFilter
from google.api_core.exceptions import Conflict
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

from dagster_gcs_storage import GCSBucketStore
from dagster_gcs_storage.runs import GCSRunStorage

BUCKET = "dagster-gcs-storage-bench"
REPEAT = 5


def ensure_bucket() -> None:
    try:
        storage.Client(project="emulator", credentials=AnonymousCredentials()).create_bucket(BUCKET)
    except Conflict:
        pass


def measure(make_storage, call):
    times, reqs = [], []
    for _ in range(REPEAT):
        s = make_storage()
        s.store.requests.reset()
        t = time.perf_counter()
        call(s)
        times.append((time.perf_counter() - t) * 1000)
        reqs.append(s.store.requests.total)
    return statistics.median(times), statistics.median(reqs)


def main() -> None:
    ensure_bucket()
    rows = []
    for n in (10, 100, 1000):
        prefix = f"bench/{uuid.uuid4().hex}"
        writer = GCSRunStorage(GCSBucketStore(BUCKET, prefix))
        jobs = ["job_a", "job_b"]
        ids = [str(uuid.uuid4()) for _ in range(n)]
        t = time.perf_counter()
        # 16 threads exhausted the 20-attempt CAS budget on meta/run_counter; 4 do not.
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda i: writer.add_run(DagsterRun(job_name=jobs[i % 2], run_id=ids[i], tags={"k": str(i % 5)})), range(n)))
        add_ms = (time.perf_counter() - t) * 1000
        writer.store.requests.reset()
        writer.add_run(DagsterRun(job_name="job_a", run_id=str(uuid.uuid4())))
        add_reqs = writer.store.requests.total

        cold = lambda: GCSRunStorage(GCSBucketStore(BUCKET, prefix))  # noqa: E731
        warm_s = GCSRunStorage(GCSBucketStore(BUCKET, prefix))
        warm_s.get_runs()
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
        print(f"n={n}: seeded in {add_ms:.0f} ms (4 threads); add_run = {add_reqs} requests", flush=True)

    print()
    print("| runs | call | cold ms | cold requests | warm ms | warm requests |")
    print("| ---: | --- | ---: | ---: | ---: | ---: |")
    for n, name, c_ms, c_req, w_ms, w_req in rows:
        print(f"| {n} | `{name}` | {c_ms:.1f} | {c_req:.0f} | {w_ms:.1f} | {w_req:.0f} |")


if __name__ == "__main__":
    main()
