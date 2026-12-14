"""Experiments B and C (layout v2): read and write costs, layout v1 against layout v2.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/bench_v2.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/bench_v2.py

B. For N in SIZES runs, seed each layout with N runs (two job names, a tag k=0..4) and one
materialization of asset "bench_asset" per run, then time each read call cold (a fresh storage
object, as in a new process) and warm (the same object again). Median of REPEAT calls; request
counts are what the call sent.

Seeding writes objects directly (16 threads) rather than through add_run / store_event, so that
1,000 runs do not serialise on rate-limited objects. v2 runs are spread over dates, RUNS_PER_DAY
runs per UTC day going back from today, with storage ids increasing with date as add_run would
give them; the v2 latest document is built once with reindex_assets().

C. add_run (median of ADD_RUNS sequential calls) on the seeded prefix, and one 500-event run
written through the storage: a run start, 479 log lines, 18 materializations of one asset spread
through the run, a step success and a run success. Events/s is events over wall time; requests
per event counts every request the writer sent, including latest-document updates and the
end-of-run flush.

Everything is written under a fresh key prefix and deleted at the end.
"""

from __future__ import annotations

import datetime
import json
import logging
import os
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from dagster import AssetKey, AssetMaterialization, DagsterEvent, DagsterRun, RunsFilter
from dagster._core.events import DagsterEventType, StepMaterializationData
from dagster._core.execution.plan.objects import StepSuccessData
from dagster._core.events.log import EventLogEntry
from dagster._serdes import serialize_value

from dagster_gcs_storage import GCSBucketStore
from dagster_gcs_storage.event_log import GCSEventLogStorage
from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2
from dagster_gcs_storage.runs import RUN_COUNTER_KEY, GCSRunStorage, _run_key, _RunRow
from dagster_gcs_storage.runs_v2 import (
    BY_ID_PREFIX,
    GCSRunStorageV2,
    RunLocator,
    row_metadata,
    run_key,
)
from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

BUCKET = bucket_for("dagster-gcs-storage-bench")
REPEAT = int(os.environ.get("REPEAT", "3"))
ADD_RUNS = 5
SIZES = [int(n) for n in os.environ.get("SIZES", "10,100,1000").split(",")]
RUNS_PER_DAY = int(os.environ.get("RUNS_PER_DAY", "10"))
ASSET = AssetKey("bench_asset")
JOBS = ["job_a", "job_b"]


def mat_entry(run_id: str, ts: float, partition: str | None = None) -> EventLogEntry:
    return EventLogEntry(
        error_info=None, level=logging.DEBUG, user_message="", run_id=run_id, timestamp=ts,
        step_key="s", job_name="job_a",
        dagster_event=DagsterEvent(
            DagsterEventType.ASSET_MATERIALIZATION.value, "job_a",
            event_specific_data=StepMaterializationData(
                AssetMaterialization(asset_key=ASSET, partition=partition)
            ),
        ),
    )


def log_entry(run_id: str, i: int) -> EventLogEntry:
    return EventLogEntry(
        error_info=None, level=logging.INFO, user_message=f"line {i}", run_id=run_id,
        timestamp=time.time(), step_key="s", job_name="job_a", dagster_event=None,
    )


def status_entry(run_id: str, et: DagsterEventType) -> EventLogEntry:
    return EventLogEntry(
        error_info=None, level=logging.DEBUG, user_message="", run_id=run_id,
        timestamp=time.time(), step_key="s" if et.value.startswith("STEP") else None,
        job_name="job_a",
        dagster_event=DagsterEvent(
            et.value, "job_a", step_key="s",
            event_specific_data=StepSuccessData(1.0) if et == DagsterEventType.STEP_SUCCESS else None,
        ),
    )


def make_run(i: int, run_id: str) -> DagsterRun:
    return DagsterRun(job_name=JOBS[i % 2], run_id=run_id, tags={"k": str(i % 5)})


def seed_v1(prefix: str, n: int) -> list[str]:
    s = GCSBucketStore(BUCKET, prefix)
    ids = [str(uuid.uuid4()) for _ in range(n)]
    now = time.time()

    def put(i: int) -> None:
        run = make_run(i, ids[i])
        ts = now - (n - i) * 60
        row = _RunRow(run.run_id, i + 1, run, run.status, dict(run.tags_for_storage()), ts, ts)
        s.write(_run_key(run.run_id), row.to_bytes(), if_generation_match=0)
        sid = int(ts * 1e6) << 10
        body = {"events": [[sid, serialize_value(mat_entry(run.run_id, ts))]]}
        s.write(f"events/{run.run_id}/{sid:020d}.json", json.dumps(body).encode(), if_generation_match=0)

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(put, range(n)))
    s.write(RUN_COUNTER_KEY, str(n).encode())
    return ids


def seed_v2(prefix: str, n: int) -> list[str]:
    s = GCSBucketStore(BUCKET, prefix)
    ids = [str(uuid.uuid4()) for _ in range(n)]
    today = datetime.datetime.now(datetime.UTC).replace(hour=12, minute=0, second=0, microsecond=0)

    def put(i: int) -> None:
        run = make_run(i, ids[i])
        day = today - datetime.timedelta(days=(n - 1 - i) // RUNS_PER_DAY)
        date = day.strftime("%Y/%m/%d")
        ts = day.timestamp() + (i % RUNS_PER_DAY) * 60
        s.write(BY_ID_PREFIX + run.run_id, date.encode(), if_generation_match=0)
        row = _RunRow(run.run_id, int(ts * 1e6), run, run.status, dict(run.tags_for_storage()), ts, ts)
        s.write(run_key(date, run.run_id), row.to_bytes(), if_generation_match=0, metadata=row_metadata(row))
        s.write(
            f"events/{date}/{run.run_id}/seed-00000001.jsonl",
            (serialize_value(mat_entry(run.run_id, ts)) + "\n").encode(),
            if_generation_match=0, metadata={"dgs": json.dumps({"n": 1})},
        )

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(put, range(n)))
    GCSEventLogStorageV2(GCSBucketStore(BUCKET, prefix), flush_on_sigterm=False).reindex_assets()
    return ids


def storages(layout: str, prefix: str):
    store = GCSBucketStore(BUCKET, prefix)
    if layout == "v1":
        return GCSRunStorage(store), GCSEventLogStorage(store)
    loc = RunLocator(store)
    return GCSRunStorageV2(store, loc), GCSEventLogStorageV2(store, locator=loc, flush_on_sigterm=False)


def measure(make, call):
    times, reqs = [], []
    for _ in range(REPEAT):
        runs, events = make()
        runs.store.requests.reset()
        t = time.perf_counter()
        call(runs, events)
        times.append((time.perf_counter() - t) * 1000)
        reqs.append(runs.store.requests.total)
    return statistics.median(times), statistics.median(reqs)


CASES = {
    "get_runs(limit=25)": lambda r, e, ids: r.get_runs(limit=25),
    "get_runs()": lambda r, e, ids: r.get_runs(),
    "get_run_records(limit=25)": lambda r, e, ids: r.get_run_records(limit=25),
    "get_run_records()": lambda r, e, ids: r.get_run_records(),
    "get_runs(job_name, tag k=1, limit=25)": lambda r, e, ids: r.get_runs(
        RunsFilter(job_name="job_b", tags={"k": "1"}), limit=25
    ),
    "get_runs_count()": lambda r, e, ids: r.get_runs_count(),
    "get_runs(run_ids=[one])": lambda r, e, ids: r.get_runs(RunsFilter(run_ids=[ids[len(ids) // 2]])),
    "get_latest_materialization_events([asset])": lambda r, e, ids: e.get_latest_materialization_events([ASSET]),
    "get_asset_records([asset])": lambda r, e, ids: e.get_asset_records([ASSET]),
}


def write_run(layout: str, prefix: str) -> dict:
    runs, events = storages(layout, prefix)
    run_id = str(uuid.uuid4())
    runs.add_run(DagsterRun(job_name="job_a", run_id=run_id))
    runs.store.requests.reset()
    seq: list[EventLogEntry] = [status_entry(run_id, DagsterEventType.RUN_START)]
    mats = set(range(25, 475, 25))  # 18 materializations
    for i in range(479):
        seq.append(log_entry(run_id, i))
        if i in mats:
            seq.append(mat_entry(run_id, time.time()))
    seq.append(status_entry(run_id, DagsterEventType.STEP_SUCCESS))
    seq.append(status_entry(run_id, DagsterEventType.RUN_SUCCESS))
    assert len(seq) == 500, len(seq)
    t = time.perf_counter()
    for ev in seq:
        events.store_event(ev)
    events.dispose()  # v2: flushes and applies coalesced latest updates
    wall = time.perf_counter() - t
    counts = dict(runs.store.requests.counts)
    total = runs.store.requests.total
    out = {
        "layout": layout,
        "events": len(seq),
        "wall_s": wall,
        "events_per_s": len(seq) / wall,
        "requests": total,
        "req_per_event": total / len(seq),
        "counts": counts,
    }
    if layout == "v2":
        out["segments"] = events.segments_written
        out["latest_writes"] = events.latest_writes
    stored = len(storages(layout, prefix)[1].get_records_for_run(run_id).records)
    out["stored"] = stored
    return out


def main() -> None:
    base = session_prefix("benchv2")
    print(f"target: {target_name()}  repeat={REPEAT}  prefix={base}", flush=True)
    rows, adds, writes = [], [], []
    try:
        for n in SIZES:
            for layout in ("v1", "v2"):
                prefix = f"{base}/{layout}-n{n}"
                t = time.perf_counter()
                ids = (seed_v1 if layout == "v1" else seed_v2)(prefix, n)
                print(f"{layout} n={n}: seeded in {time.perf_counter() - t:.1f} s", flush=True)

                writer, _ = storages(layout, prefix)
                add_ms, add_req = [], []
                for _ in range(ADD_RUNS):
                    writer.store.requests.reset()
                    t = time.perf_counter()
                    writer.add_run(DagsterRun(job_name="job_a", run_id=str(uuid.uuid4())))
                    add_ms.append((time.perf_counter() - t) * 1000)
                    add_req.append(writer.store.requests.total)
                adds.append((n, layout, statistics.median(add_ms), max(add_ms), statistics.median(add_req)))

                warm = storages(layout, prefix)
                for name, call in CASES.items():
                    call(*warm, ids)  # prime the warm caches
                for name, call in CASES.items():
                    c_ms, c_req = measure(lambda: storages(layout, prefix), lambda r, e: call(r, e, ids))
                    w_ms, w_req = measure(lambda: warm, lambda r, e: call(r, e, ids))
                    rows.append((n, name, layout, c_ms, c_req, w_ms, w_req))
                    print(f"  {layout} n={n} {name}: cold {c_ms:.1f} ms / {c_req:.0f} req, warm {w_ms:.1f} ms / {w_req:.0f} req", flush=True)
                delete_prefix(BUCKET, prefix)
        for layout in ("v1", "v2"):
            prefix = f"{base}/write-{layout}"
            writes.append(write_run(layout, prefix))
            print(writes[-1], flush=True)
            delete_prefix(BUCKET, prefix)
    finally:
        deleted = delete_prefix(BUCKET, base)
        print(f"cleanup: deleted {deleted} leftover objects under {base}/")

    print()
    print("| runs | call | v1 cold ms | v1 cold req | v2 cold ms | v2 cold req | v1 warm ms | v1 warm req | v2 warm ms | v2 warm req |")
    print("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    table = {(n, name, layout): (c, cr, w, wr) for n, name, layout, c, cr, w, wr in rows}
    for n in SIZES:
        for name in CASES:
            a, b = table[(n, name, "v1")], table[(n, name, "v2")]
            print(
                f"| {n} | `{name}` | {a[0]:.1f} | {a[1]:.0f} | {b[0]:.1f} | {b[1]:.0f} | "
                f"{a[2]:.1f} | {a[3]:.0f} | {b[2]:.1f} | {b[3]:.0f} |"
            )
    print()
    print(f"| runs | layout | add_run median ms (of {ADD_RUNS}) | max ms | requests |")
    print("| ---: | --- | ---: | ---: | ---: |")
    for n, layout, med, mx, req in adds:
        print(f"| {n} | {layout} | {med:.1f} | {mx:.1f} | {req:.0f} |")
    print()
    print("| layout | events | stored | wall s | events/s | requests | requests/event | segments | latest writes | by kind |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |")
    for w in writes:
        print(
            f"| {w['layout']} | {w['events']} | {w['stored']} | {w['wall_s']:.2f} | {w['events_per_s']:.0f} | "
            f"{w['requests']} | {w['req_per_event']:.3f} | {w.get('segments', '-')} | "
            f"{w.get('latest_writes', '-')} | {w['counts']} |"
        )


if __name__ == "__main__":
    main()
