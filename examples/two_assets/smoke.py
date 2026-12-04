"""End-to-end smoke test: materialize via the CLI with both executors, read back fresh.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python examples/two_assets/smoke.py [scheme]

Each step runs `dagster job execute` in its own process, so every read-back below comes from a
fresh DagsterInstance with an empty cache. The IO manager is Dagster's default filesystem one,
under $DAGSTER_HOME: outputs still touch local disk; only Dagster's own storage is in the bucket.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    from google.api_core.exceptions import Conflict
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage

    scheme = sys.argv[1] if len(sys.argv) > 1 else "time"
    try:
        storage.Client(project="emulator", credentials=AnonymousCredentials()).create_bucket(
            "dagster-gcs-storage-smoke"
        )
    except Conflict:
        pass

    home = tempfile.mkdtemp(prefix="dagster-home-")
    prefix = f"smoke/{uuid.uuid4().hex[:8]}"
    (Path(home) / "dagster.yaml").write_text(
        (HERE / "dagster.yaml.template").read_text().format(prefix=prefix, scheme=scheme)
    )
    env = {**os.environ, "DAGSTER_HOME": home}
    steps = [
        ("raw_inproc", "a"),
        ("raw_multi", "b"),
        ("summary_inproc", None),
        ("summary_multi", None),
    ]
    failures = 0
    for job, partition in steps:
        cmd = ["dagster", "job", "execute", "-f", str(HERE / "defs.py"), "-j", job]
        if partition:
            cmd += ["--tags", f'{{"dagster/partition": "{partition}"}}']
        p = subprocess.run(cmd, env=env, capture_output=True, text=True)
        status = "ok" if p.returncode == 0 else f"exit {p.returncode}"
        print(f"== {job} partition={partition}: {status}")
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
    print(f"\nprefix={prefix} failures={failures}")
    shutil.rmtree(home, ignore_errors=True)
    return failures


if __name__ == "__main__":
    sys.exit(main())
