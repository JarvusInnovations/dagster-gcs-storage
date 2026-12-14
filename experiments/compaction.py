"""Compaction on a realistic shape: one 90-step multiprocess run plus a 21-partition backfill's
runs, then a compaction pass; objects per prefix and read costs before and after.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/compaction.py [min_age_s]
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/compaction.py [min_age_s]

1. ``dagster job execute`` runs the ``wide`` job (experiments/compaction_defs.py: 90 assets,
   multiprocess executor, up to 8 step processes at once), counting every bucket request of the
   run's processes (examples/two_assets/_reqcount), then the 21 runs of ``daily`` in this process.
2. Objects and bytes per prefix; read costs from fresh storage objects (cold, nothing cached)
   and again on the same objects (warm): open the big run's logs, the runs list, an asset's
   materialization history, ``get_maximum_record_id``, a run tail poll and a global tail poll,
   and every event of every run (global read).
3. Waits until the newest segment is ``min_age_s`` (default 60) old and runs
   ``python -m dagster_gcs_storage compact`` once, then once more (nothing left to do: the
   steady-state cost of a pass).
4. The same inventory and reads again, and checks that the run reads and the global read return
   the same ids and entries as before. Deletes the prefix at the end.
"""

from __future__ import annotations

import collections
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFS = ROOT / "experiments" / "compaction_defs.py"
REQCOUNT = ROOT / "examples" / "two_assets" / "_reqcount"

from dagster_gcs_storage.testing import (  # noqa: E402
    bucket_for, client, delete_prefix, session_prefix, target_name,
)

YAML = """\
storage:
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


def inventory(bucket: str, prefix: str) -> dict[str, tuple[int, int]]:
    """objects and bytes per prefix kind"""
    out: dict[str, list[int]] = collections.defaultdict(lambda: [0, 0])
    for b in client().list_blobs(bucket, prefix=prefix + "/"):
        rel = b.name[len(prefix) + 1 :]
        parts = rel.split("/")
        if parts[0] == "events":
            kind = "events/ (compacted objects)" if parts[-1].startswith("~c-") else (
                "events/ (segments)")
        elif parts[0] == "assets" or parts[0] == "schedules" or parts[0] == "daemons":
            kind = "/".join(parts[:2]) + "/"
        else:
            kind = parts[0] + "/"
        out[kind][0] += 1
        out[kind][1] += b.size or 0
    return {k: (v[0], v[1]) for k, v in sorted(out.items())}


def storage(bucket: str, prefix: str):
    from dagster_gcs_storage import GCSDagsterStorage

    return GCSDagsterStorage(bucket=bucket, prefix=prefix)


def measure(bucket: str, prefix: str, wide_run: str) -> tuple[dict, dict]:
    """(costs, results): per call, cold and warm (requests, ms); the results for comparison."""
    import dagster as dg
    from dagster._core.event_api import EventLogCursor

    def timed(s, fn):
        before = s.store.requests.total
        t = time.perf_counter()
        out = fn()
        return out, s.store.requests.total - before, (time.perf_counter() - t) * 1000

    calls = {
        "open the 90-step run's logs (`get_records_for_run`)":
            lambda s: s.event_log_storage.get_records_for_run(wide_run),
        "runs list (`get_run_records(limit=25)`)":
            lambda s: s.run_storage.get_run_records(limit=25),
        "asset materialization history (`fetch_materializations(daily, limit=25)`)":
            lambda s: s.event_log_storage.fetch_materializations(dg.AssetKey("daily"), limit=25),
        "`get_maximum_record_id`":
            lambda s: s.event_log_storage.get_maximum_record_id(),
        "every event of every run (`get_logs_for_all_runs_by_log_id`)":
            lambda s: s.event_log_storage.get_logs_for_all_runs_by_log_id(-1),
    }
    costs, results = {}, {}
    for name, fn in calls.items():
        s = storage(bucket, prefix)
        out, n1, ms1 = timed(s, lambda: fn(s))
        _, n2, ms2 = timed(s, lambda: fn(s))
        costs[name] = (n1, round(ms1), n2, round(ms2))
        results[name] = out
        s.dispose()
    # Tail polls: a tailer that has read to the end polls once more (nothing new).
    s = storage(bucket, prefix)
    el = s.event_log_storage
    conn = el.get_records_for_run(wide_run, EventLogCursor.from_storage_id(-1).to_string())
    while conn.has_more:
        conn = el.get_records_for_run(wide_run, conn.cursor)
    _, n1, ms1 = timed(s, lambda: el.get_records_for_run(wide_run, conn.cursor))
    _, n2, ms2 = timed(s, lambda: el.get_records_for_run(wide_run, conn.cursor))
    costs["run tail poll, nothing new (`get_records_for_run` after the last id)"] = (
        n1, round(ms1), n2, round(ms2))
    top = el.get_maximum_record_id()
    el.get_logs_for_all_runs_by_log_id(top)
    _, n1, ms1 = timed(s, lambda: el.get_logs_for_all_runs_by_log_id(top))
    _, n2, ms2 = timed(s, lambda: el.get_logs_for_all_runs_by_log_id(top))
    costs["global tail poll, nothing new (`get_logs_for_all_runs_by_log_id` after the max)"] = (
        n1, round(ms1), n2, round(ms2))
    s.dispose()
    return costs, results


def comparable(results: dict) -> dict:
    from dagster._serdes import serialize_value

    out = {}
    for k, v in results.items():
        if "logs" in k and hasattr(v, "records"):
            out[k] = [(r.storage_id, serialize_value(r.event_log_entry)) for r in v.records]
        elif isinstance(v, dict):
            out[k] = sorted((i, serialize_value(e)) for i, e in v.items())
        elif hasattr(v, "records"):
            out[k] = [(r.storage_id, serialize_value(r.event_log_entry)) for r in v.records]
        elif isinstance(v, int) or v is None:
            out[k] = v
    return out


def table(title: str, rows: dict) -> None:
    print(f"\n{title}\n")
    print("| call | cold requests | cold ms | warm requests | warm ms |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for k, (a, b, c, d) in rows.items():
        print(f"| {k} | {a} | {b} | {c} | {d} |")


def main() -> int:
    min_age = float(sys.argv[1]) if len(sys.argv) > 1 else 60.0
    bucket = bucket_for("dagster-gcs-storage-compaction")
    root = session_prefix("compaction")
    prefix = f"{root}/dagster"
    print(f"target: {target_name()}  prefix={root}  min_age={min_age:.0f} s")
    home = Path(tempfile.mkdtemp(prefix="dagster-home-"))
    reqlog = home / "requests.log"
    (home / "dagster.yaml").write_text(YAML.format(bucket=bucket, prefix=prefix))
    env = {
        **os.environ,
        "DAGSTER_HOME": str(home),
        "PYTHONPATH": os.pathsep.join([str(REQCOUNT), os.environ.get("PYTHONPATH", "")]),
        "SMOKE_REQUEST_LOG": str(reqlog),
    }
    failures = 0
    try:
        # ---- workload --------------------------------------------------------------------
        t = time.perf_counter()
        p = subprocess.run(["dagster", "job", "execute", "-f", str(DEFS), "-j", "wide"],
                           env=env, capture_output=True, text=True)
        wall = time.perf_counter() - t
        rows = [ln.split() for ln in reqlog.read_text().splitlines()] if reqlog.exists() else []
        print(f"\nwide (90 steps, multiprocess): exit {p.returncode}, {wall:.0f} s, "
              f"{len(rows)} bucket requests from {len({r[0] for r in rows})} processes "
              f"{dict(collections.Counter(r[2] for r in rows))}")
        if p.returncode:
            failures += 1
            print("\n".join((p.stderr or p.stdout).splitlines()[-30:]))
        os.environ["DAGSTER_HOME"] = str(home)
        import dagster as dg

        sys.path.insert(0, str(DEFS.parent))
        import compaction_defs  # noqa: E402

        t = time.perf_counter()
        with dg.DagsterInstance.get() as instance:
            for key in compaction_defs.daily_parts.get_partition_keys():
                r = dg.materialize([compaction_defs.daily], instance=instance, partition_key=key)
                failures += 0 if r.success else 1
            runs = instance.get_run_records()
            wide_run = next(r.dagster_run.run_id for r in runs if r.dagster_run.job_name == "wide")
            statuses = collections.Counter(r.dagster_run.status.value for r in runs)
        print(f"daily: 21 runs in {time.perf_counter() - t:.0f} s; runs by status {dict(statuses)}")

        # ---- before --------------------------------------------------------------------------
        inv_before = inventory(bucket, prefix)
        costs_before, res_before = measure(bucket, prefix, wide_run)

        # ---- compact -------------------------------------------------------------------------
        s = storage(bucket, prefix)
        newest = max(o.generation for o in s.event_log_storage._raw_segments("events/"))
        s.dispose()
        wait = newest / 1e6 + min_age + 2 - time.time()
        if wait > 0:
            print(f"\nwaiting {wait:.0f} s for the newest segment to be {min_age:.0f} s old")
            time.sleep(wait)
        cli = [sys.executable, "-m", "dagster_gcs_storage", "compact", "--bucket", bucket,
               "--prefix", prefix, "--min-age-seconds", str(min_age)]
        reports = []
        for label in ("first pass", "second pass (nothing to do)"):
            t = time.perf_counter()
            p = subprocess.run(cli, capture_output=True, text=True,
                               env={k: v for k, v in env.items() if k != "SMOKE_REQUEST_LOG"})
            wall = time.perf_counter() - t
            if p.returncode:
                failures += 1
                print(p.stderr[-3000:])
            rep = json.loads(p.stdout)
            reports.append((label, wall, rep))
        print("\ncompaction passes (CLI)\n")
        print("| pass | wall s (process) | requests | pass s | run dirs | compacted | segments "
              "deleted | markers deleted / kept | compacted objects written | bytes written "
              "| errors |")
        print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |")
        for label, wall, r in reports:
            print(f"| {label} | {wall:.1f} | {r['requests']} | {r['seconds']} | {r['dirs']} | "
                  f"{r['compacted']} | {r['segments_replaced']} | {r['markers_deleted']} / "
                  f"{r['markers_kept']} | {r['compacted_written']} | {r['bytes_written']} | "
                  f"{len(r['errors'])} |")
        print("\nfirst pass report:", json.dumps(reports[0][2]))

        # ---- after ---------------------------------------------------------------------------
        inv_after = inventory(bucket, prefix)
        costs_after, res_after = measure(bucket, prefix, wide_run)

        print("\nobjects and bytes per prefix, before -> after\n")
        print("| prefix | objects before | objects after | bytes before | bytes after |")
        print("| --- | ---: | ---: | ---: | ---: |")
        for k in sorted(set(inv_before) | set(inv_after)):
            a, b = inv_before.get(k, (0, 0)), inv_after.get(k, (0, 0))
            print(f"| `{k}` | {a[0]:,} | {b[0]:,} | {a[1]:,} | {b[1]:,} |")
        ta = sum(v[0] for v in inv_before.values()), sum(v[1] for v in inv_before.values())
        tb = sum(v[0] for v in inv_after.values()), sum(v[1] for v in inv_after.values())
        print(f"| all | {ta[0]:,} | {tb[0]:,} | {ta[1]:,} | {tb[1]:,} |")
        table("reads before compaction (fresh storage object: cold; same object again: warm)",
              costs_before)
        table("reads after compaction", costs_after)
        same = comparable(res_before) == comparable(res_after)
        n = len(res_after["open the 90-step run's logs (`get_records_for_run`)"].records)
        print(f"\nsame records, ids and order before and after: {same} "
              f"(90-step run: {n} events; all runs: "
              f"{len(res_after['every event of every run (`get_logs_for_all_runs_by_log_id`)'])})")
        failures += 0 if same else 1
    finally:
        print(f"\ncleanup: deleted {delete_prefix(bucket, root)} objects under {root}/")
        shutil.rmtree(home, ignore_errors=True)
    print(f"failures={failures}")
    return failures


if __name__ == "__main__":
    sys.exit(main())
