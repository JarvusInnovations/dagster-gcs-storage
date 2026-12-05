"""End-to-end smoke test: materialize via the CLI with both executors, read back fresh.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python examples/two_assets/smoke.py [scheme] [io] [layout]
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python examples/two_assets/smoke.py [scheme] [io] [layout]

layout is the storage layout (v2, the default, or v1). scheme is the event id scheme (v2:
generation, time, block; v1: time, block, runseq; default: the layout's default). io is ``gcs`` (default:
asset outputs go through dagster-gcp's GCSPickleIOManager into the same bucket) or ``fs``
(Dagster's default filesystem IO manager under $DAGSTER_HOME).

Each step runs `dagster job execute` in its own process, so every read-back below comes from a
fresh DagsterInstance with an empty cache. Every GCS request made by the job processes and
their step workers is counted through ``_reqcount/sitecustomize.py``. Afterwards the script lists
what was left in $DAGSTER_HOME besides dagster.yaml, then deletes its bucket prefix.
"""

import collections
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from dagster_gcs_storage.testing import bucket_for, client, delete_prefix, session_prefix, target_name

HERE = Path(__file__).resolve().parent


def count_requests(path: Path) -> tuple[int, int, dict[str, int]]:
    if not path.exists():
        return 0, 0, {}
    rows = [line.split() for line in path.read_text().splitlines() if line.strip()]
    return len(rows), len({r[0] for r in rows}), dict(collections.Counter(r[2] for r in rows))


def main() -> int:
    io = sys.argv[2] if len(sys.argv) > 2 else "gcs"
    layout = sys.argv[3] if len(sys.argv) > 3 else "v2"
    scheme = sys.argv[1] if len(sys.argv) > 1 else ("generation" if layout == "v2" else "time")
    keep = os.environ.get("SMOKE_KEEP")  # leave the bucket prefix in place (for the webserver walk)
    bucket = bucket_for("dagster-gcs-storage-smoke")
    prefix = session_prefix("smoke")
    print(f"target: {target_name()}  layout={layout}  scheme={scheme}  io={io}  prefix={prefix}")

    home = tempfile.mkdtemp(prefix="dagster-home-")
    counts_dir = Path(tempfile.mkdtemp(prefix="smoke-requests-"))
    (Path(home) / "dagster.yaml").write_text(
        (HERE / "dagster.yaml.template")
        .read_text()
        .format(bucket=bucket, prefix=f"{prefix}/dagster", scheme=scheme, layout=layout)
    )
    pythonpath = [str(HERE / "_reqcount")]
    if os.environ.get("PYTHONPATH"):
        pythonpath.append(os.environ["PYTHONPATH"])
    env = {**os.environ, "DAGSTER_HOME": home, "PYTHONPATH": os.pathsep.join(pythonpath)}
    if io == "gcs":
        env["SMOKE_IO_BUCKET"] = bucket
        env["SMOKE_IO_PREFIX"] = f"{prefix}/io"
    steps = [
        ("raw_inproc", "a"),
        ("raw_multi", "b"),
        ("summary_inproc", None),
        ("summary_multi", None),
    ]
    failures = 0
    try:
        print("\n| job | result | wall s | bucket requests | processes | by kind |")
        print("| --- | --- | ---: | ---: | ---: | --- |")
        for job, partition in steps:
            log = counts_dir / f"{job}.log"
            cmd = ["dagster", "job", "execute", "-f", str(HERE / "defs.py"), "-j", job]
            if partition:
                cmd += ["--tags", f'{{"dagster/partition": "{partition}"}}']
            t = time.perf_counter()
            p = subprocess.run(
                cmd, env={**env, "SMOKE_REQUEST_LOG": str(log)}, capture_output=True, text=True
            )
            wall = time.perf_counter() - t
            n, procs, kinds = count_requests(log)
            status = "SUCCESS" if p.returncode == 0 else f"exit {p.returncode}"
            label = f"`{job}`" + (f" {partition}" if partition else "")
            print(f"| {label} | {status} | {wall:.1f} | {n} | {procs} | {kinds} |", flush=True)
            if p.returncode != 0:
                failures += 1
                tail = (p.stderr or p.stdout).strip().splitlines()[-25:]
                print("\n".join("   " + line for line in tail))

        # Fresh process-level instance: read everything back.
        os.environ["DAGSTER_HOME"] = home
        import dagster as dg
        from dagster._core.events import DagsterEventType

        with dg.DagsterInstance.get() as instance:
            print("\n== read back through a fresh DagsterInstance")
            print("storage:", type(instance._run_storage).__name__, type(instance._event_storage).__name__)
            for rec in reversed(instance.get_run_records()):
                run = rec.dagster_run
                logs = instance.all_logs(run.run_id)  # ordered by storage_id
                ts_inversions = sum(1 for a, b in zip(logs, logs[1:]) if b.timestamp < a.timestamp)
                types = [e.dagster_event.event_type_value for e in logs if e.dagster_event]
                stats = instance.get_run_stats(run.run_id)
                print(
                    f"run {run.job_name:15s} status={run.status.value:8s} "
                    f"partition={run.tags.get('dagster/partition', '-'):2s} events={len(logs):3d} "
                    f"steps_ok={stats.steps_succeeded} mats={stats.materializations} "
                    f"pids={len({e.dagster_event.pid for e in logs if e.dagster_event and e.dagster_event.pid})} "
                    f"run_success={'PIPELINE_SUCCESS' in types} timestamp_inversions={ts_inversions}"
                )
            print("asset keys:", [k.to_user_string() for k in instance.get_asset_keys()])
            print(
                "materialized partitions of raw:",
                sorted(instance.get_materialized_partitions(dg.AssetKey("raw"))),
            )
            latest = instance.get_latest_materialization_event(dg.AssetKey("summary"))
            print("latest summary materialization run:", latest.run_id if latest else None)
            recs = instance.fetch_materializations(dg.AssetKey("raw"), limit=10).records
            print("raw materialization records:", [(r.storage_id, r.partition_key) for r in recs])
            planned = instance.event_log_storage.get_event_records(
                dg.EventRecordsFilter(DagsterEventType.ASSET_MATERIALIZATION_PLANNED), limit=50
            )
            print("planned events:", len(planned))
            print("bucket requests in this read-back:", instance.run_storage.store.requests.total)

        objs = list(client().list_blobs(bucket, prefix=f"{prefix}/"))
        io_objs = sorted(b.name[len(prefix) + 1 :] for b in objs if b.name.startswith(f"{prefix}/io/"))
        print(f"\nobjects in the bucket: {len(objs)} ({len(io_objs)} IO manager outputs: {io_objs})")

        left = sorted(
            str(p.relative_to(home)) + ("/" if p.is_dir() else f" ({p.stat().st_size} B)")
            for p in Path(home).rglob("*")
            if p.name != "dagster.yaml"
        )
        print(f"DAGSTER_HOME besides dagster.yaml: {left or 'nothing'}")
    finally:
        if keep:
            print(f"kept: {prefix}/ (SMOKE_KEEP set; delete it when done)")
            Path(keep).write_text(f"{bucket}\n{prefix}\n")
        else:
            print(f"cleanup: deleted {delete_prefix(bucket, prefix)} objects under {prefix}/")
        shutil.rmtree(home, ignore_errors=True)
        shutil.rmtree(counts_dir, ignore_errors=True)
    print(f"failures={failures}")
    return failures


if __name__ == "__main__":
    sys.exit(main())
