"""Experiment D (layout v2): what a killed run leaves behind.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/crash_test.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/crash_test.py

For each signal (SIGKILL, then SIGTERM) a fresh `dagster job execute` process runs
experiments/crash/defs.py: its op logs one asset materialization (flushed at once), then
CRASH_LINES log lines (buffered: fewer than flush_events, and the signal arrives well inside
flush_seconds), then writes a marker file and sleeps. When the marker appears the script sends
the signal to the process group, waits for it to die, and reads everything back from a fresh
DagsterInstance: run status, which events survived, the asset's latest document against its
history, and the objects in the bucket. Every case uses its own key prefix, deleted at the end.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from dagster_gcs_storage.testing import bucket_for, client, delete_prefix, session_prefix, target_name

HERE = Path(__file__).resolve().parent
LINES = 20
YAML = """storage:
  custom:
    module: dagster_gcs_storage
    class: GCSDagsterStorage
    config:
      bucket: {bucket}
      prefix: {prefix}
compute_logs:
  module: dagster._core.storage.noop_compute_log_manager
  class: NoOpComputeLogManager
telemetry:
  enabled: false
"""


def case(bucket: str, base: str, sig: signal.Signals) -> dict:
    prefix = f"{base}/{sig.name.lower()}"
    home = tempfile.mkdtemp(prefix="dagster-home-")
    marker = Path(home) / "marker"
    (Path(home) / "dagster.yaml").write_text(YAML.format(bucket=bucket, prefix=prefix))
    env = {**os.environ, "DAGSTER_HOME": home, "CRASH_MARKER": str(marker), "CRASH_LINES": str(LINES)}
    try:
        p = subprocess.Popen(
            ["dagster", "job", "execute", "-f", str(HERE / "crash" / "defs.py"), "-j", "crash_job"],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True,
        )
        deadline = time.time() + 120
        while not marker.exists():
            if p.poll() is not None or time.time() > deadline:
                raise RuntimeError(f"run did not reach the marker: {p.stderr.read().decode()[-2000:]}")
            time.sleep(0.05)
        time.sleep(0.3)  # inside flush_seconds (2 s): the log lines are still buffered
        t_sig = time.time()
        os.killpg(p.pid, sig)
        rc = p.wait(timeout=60)
        died_after = time.time() - t_sig

        env_read = {**os.environ, "DAGSTER_HOME": home}
        out = subprocess.run(
            [sys.executable, str(Path(__file__)), "--read"], env=env_read, capture_output=True,
            text=True, timeout=300,
        )
        result = {"signal": sig.name, "returncode": rc, "died_after_s": round(died_after, 2)}
        if out.returncode != 0:
            result["read_error"] = out.stderr[-2000:]
        for line in out.stdout.splitlines():
            if line.startswith("RESULT "):
                k, v = line[7:].split("=", 1)
                result[k] = v
        names = sorted(b.name[len(prefix) + 1 :] for b in client().list_blobs(bucket, prefix=f"{prefix}/"))
        result["objects"] = len(names)
        result["object_kinds"] = sorted({n.split("/")[0] for n in names})
        return result
    finally:
        delete_prefix(bucket, prefix)
        shutil.rmtree(home, ignore_errors=True)


def read_back() -> None:
    import dagster as dg

    with dg.DagsterInstance.get() as instance:
        recs = instance.get_run_records()
        assert len(recs) == 1, recs
        run = recs[0].dagster_run
        logs = instance.all_logs(run.run_id)
        msgs = [e.user_message for e in logs if e.user_message.startswith("line ")]
        types = [e.dagster_event.event_type_value for e in logs if e.dagster_event]
        key = dg.AssetKey("crash_early")
        latest = instance.get_latest_materialization_event(key)
        history = instance.fetch_materializations(key, limit=10).records
        for k, v in {
            "run_status": run.status.value,
            "run_end_time": recs[0].end_time,
            "events_stored": len(logs),
            "log_lines_stored": f"{len(msgs)}/{LINES}",
            "dagster_events": ",".join(types),
            "latest_doc_has_materialization": latest is not None,
            "history_materializations": len(history),
            "latest_matches_history": bool(latest and history and history[0].event_log_entry == latest),
        }.items():
            print(f"RESULT {k}={v}")


def main() -> None:
    if "--read" in sys.argv:
        read_back()
        return
    bucket = bucket_for("dagster-gcs-storage-crash")
    base = session_prefix("crash")
    print(f"target: {target_name()}  prefix={base}", flush=True)
    rows = []
    try:
        for sig in (signal.SIGKILL, signal.SIGTERM):
            r = case(bucket, base, sig)
            rows.append(r)
            print(r, flush=True)
    finally:
        delete_prefix(bucket, base)
    print()
    for r in rows:
        print(f"## {r['signal']}")
        for k, v in r.items():
            print(f"- {k}: {v}")


if __name__ == "__main__":
    main()
