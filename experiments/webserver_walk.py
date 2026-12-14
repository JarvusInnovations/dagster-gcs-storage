"""Experiment G (layout v2): walk a read-only dagster-webserver over the bucket through GraphQL.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/webserver_walk.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/webserver_walk.py

1. Seed: run examples/two_assets/smoke.py with SMOKE_KEEP set (4 runs, 2 assets, both executors),
   which leaves its key prefix in place.
2. Start `dagster-webserver --read-only` on a free localhost port, with a temporary DAGSTER_HOME
   whose dagster.yaml points at that prefix, and the smoke example's definitions loaded.
3. Send GraphQL queries shaped like the ones the UI's main pages send (runs list, one run with its
   logs, asset catalog, one asset with partitions and materializations, instance and health), each
   REPEAT times, and record latency (median), bucket requests (counted in the webserver process
   through examples/two_assets/_reqcount), GraphQL errors and Python errors with the storage method
   named in them.
4. Stop the webserver, delete the temporary home and the bucket prefix.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from dagster_gcs_storage.testing import delete_prefix, target_name

ROOT = Path(__file__).resolve().parent.parent
SMOKE = ROOT / "examples" / "two_assets"
REPEAT = int(os.environ.get("REPEAT", "3"))

RUN_FIELDS = """
  id runId status jobName pipelineName mode canTerminate creationTime startTime endTime updateTime
  tags { key value } assetSelection { path } rootRunId parentRunId
"""

QUERIES: dict[str, tuple[str, dict]] = {
    "runs list (runsOrError, limit 25)": (
        f"""query RunsRoot($limit: Int) {{
          runsOrError(limit: $limit) {{
            __typename
            ... on Runs {{ results {{ {RUN_FIELDS} }} }}
            ... on PythonError {{ message stack }}
          }}
        }}""",
        {"limit": 25},
    ),
    "runs feed (runsFeedOrError + count)": (
        """query RunsFeed($limit: Int!) {
          runsFeedOrError(limit: $limit, view: ROOTS) {
            __typename
            ... on RunsFeedConnection { cursor hasMore results { __typename id
              ... on Run { runId status creationTime startTime endTime tags { key value } } } }
            ... on PythonError { message stack }
          }
          runsFeedCountOrError(view: ROOTS) { __typename ... on RunsFeedCount { count }
            ... on PythonError { message stack } }
        }""",
        {"limit": 25},
    ),
    "run tags (runTagKeysOrError)": (
        """query RunTags { runTagKeysOrError { __typename ... on RunTagKeys { keys }
          ... on PythonError { message stack } } }""",
        {},
    ),
    "one run (runOrError + stats + stepStats)": (
        f"""query RunRoot($runId: ID!) {{
          runOrError(runId: $runId) {{
            __typename
            ... on Run {{ {RUN_FIELDS}
              stats {{ __typename ... on RunStatsSnapshot {{ stepsSucceeded stepsFailed materializations expectations startTime endTime }}
                ... on PythonError {{ message stack }} }}
              stepStats {{ stepKey status startTime endTime attempts {{ startTime endTime }} }}
              assets {{ key {{ path }} }}
              executionPlan {{ steps {{ key kind }} }}
              capturedLogs(fileKey: "x") {{ stdout }}
            }}
            ... on RunNotFoundError {{ message }}
            ... on PythonError {{ message stack }}
          }}
        }}""",
        {"runId": "<run>"},
    ),
    "one run logs (logsForRun, first page)": (
        """query RunLogs($runId: ID!, $after: String) {
          logsForRun(runId: $runId, afterCursor: $after, limit: 1000) {
            __typename
            ... on EventConnection { cursor hasMore events { __typename
              ... on MessageEvent { message timestamp level stepKey eventType }
              ... on MaterializationEvent { assetKey { path } partition }
            } }
            ... on PythonError { message stack }
          }
        }""",
        {"runId": "<run>", "after": None},
    ),
    "one run logs (logsForRun, tail after cursor)": (
        """query RunLogsTail($runId: ID!, $after: String) {
          logsForRun(runId: $runId, afterCursor: $after, limit: 1000) {
            __typename
            ... on EventConnection { cursor hasMore events { __typename } }
            ... on PythonError { message stack }
          }
        }""",
        {"runId": "<run>", "after": "<cursor>"},
    ),
    "asset catalog (assetsOrError + assetNodes)": (
        """query AssetCatalog {
          assetsOrError { __typename
            ... on AssetConnection { nodes { id key { path }
              definition { id groupName isPartitioned description } } }
            ... on PythonError { message stack } }
          assetNodes { id assetKey { path } isPartitioned hasMaterializePermission }
        }""",
        {},
    ),
    "asset catalog latest info (assetsLatestInfo)": (
        """query AssetsLatest($keys: [AssetKeyInput!]!) {
          assetsLatestInfo(assetKeys: $keys) { assetKey { path } unstartedRunIds inProgressRunIds
            latestMaterialization { runId timestamp partition }
            latestRun { id status } }
        }""",
        {"keys": [{"path": ["raw"]}, {"path": ["summary"]}]},
    ),
    "asset records (assetRecordsOrError)": (
        """query AssetRecords { assetRecordsOrError { __typename
          ... on AssetRecordConnection { assets { id key { path } } }
          ... on PythonError { message stack } } }""",
        {},
    ),
    "one asset (assetOrError, materializations)": (
        """query AssetView($key: AssetKeyInput!) {
          assetOrError(assetKey: $key) { __typename
            ... on Asset { id key { path }
              assetMaterializations(limit: 25) { runId timestamp partition stepKey
                metadataEntries { label } }
              assetObservations(limit: 25) { runId timestamp }
              assetEventHistory(limit: 25, eventTypeSelectors: [MATERIALIZATION, OBSERVATION, FAILED_TO_MATERIALIZE]) {
                cursor results { __typename } }
            }
            ... on AssetNotFoundError { message }
          }
        }""",
        {"key": {"path": ["raw"]}},
    ),
    "one asset (assetNodeOrError, partitions)": (
        """query AssetNode($key: AssetKeyInput!) {
          assetNodeOrError(assetKey: $key) { __typename
            ... on AssetNode { id isPartitioned partitionKeys
              partitionStats { numMaterialized numPartitions numFailed numMaterializing }
              assetPartitionStatuses { __typename
                ... on DefaultPartitionStatuses { materializedPartitions failedPartitions
                  unmaterializedPartitions materializingPartitions } }
              latestMaterializationByPartition(partitions: ["a", "b"]) { partition runId timestamp }
              dataVersion staleStatus
              assetChecksOrError { __typename }
            }
            ... on AssetNotFoundError { message }
          }
        }""",
        {"key": {"path": ["raw"]}},
    ),
    "unpartitioned asset node (summary)": (
        """query AssetNode2($key: AssetKeyInput!) {
          assetNodeOrError(assetKey: $key) { __typename
            ... on AssetNode { id dataVersion staleStatus staleCauses { reason }
              assetMaterializationUsedData(timestampMillis: "9999999999999") { __typename } }
          }
        }""",
        {"key": {"path": ["summary"]}},
    ),
    "instance concurrency limits (deployment page)": (
        """query Concurrency { instance { id concurrencyLimits { concurrencyKey slotCount } } }""",
        {},
    ),
    "instance and health": (
        """query InstanceHealth {
          version
          instance { id hasInfo info runLauncher { name } runQueuingSupported
            daemonHealth { id allDaemonStatuses { daemonType required healthy lastHeartbeatTime } }
            useAutoMaterializeSensors }
          workspaceOrError { __typename ... on Workspace { locationEntries { name loadStatus } } }
        }""",
        {},
    ),
}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def post(port: int, query: str, variables: dict) -> tuple[float, dict]:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/graphql",
        data=json.dumps({"query": query, "variables": variables}).encode(),
        headers={"Content-Type": "application/json"},
    )
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            body = json.loads(r.read())
    except urllib.error.HTTPError as e:  # GraphQL validation errors come back as HTTP 400
        body = json.loads(e.read() or b"{}")
    return (time.perf_counter() - t) * 1000, body


STUB_RE = re.compile(r"(GCS\w+Storage\w*)\.(\w+): ([^\n\"]+)")


def problems(body) -> list[str]:
    """GraphQL errors and PythonError payloads, with the storage method when one is named."""
    out = []
    text = json.dumps(body)
    for m in STUB_RE.finditer(text):
        out.append(f"NotSupportedByGCSStorage {m.group(1)}.{m.group(2)}")
    for err in body.get("errors") or []:
        msg = err.get("message", "")
        out.append("GraphQL error: " + msg.splitlines()[0][:200])

    def walk(x):
        if isinstance(x, dict):
            if x.get("__typename") == "PythonError" or ("stack" in x and "message" in x):
                out.append("PythonError: " + str(x.get("message", "")).splitlines()[0][:200])
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(body.get("data"))
    return sorted(set(out))


def main() -> int:
    marker = Path(tempfile.mkdtemp(prefix="walk-")) / "kept"
    env = {**os.environ, "SMOKE_KEEP": str(marker)}
    print(f"target: {target_name()}; seeding with the smoke example ...", flush=True)
    seed = subprocess.run(
        [sys.executable, str(SMOKE / "smoke.py")], env=env, capture_output=True, text=True
    )
    if seed.returncode != 0 or not marker.exists():
        print(seed.stdout[-3000:], seed.stderr[-3000:])
        return 1
    bucket, prefix = marker.read_text().split()
    home = tempfile.mkdtemp(prefix="dagster-home-")
    reqlog = Path(home) / "requests.log"
    (Path(home) / "dagster.yaml").write_text(
        (SMOKE / "dagster.yaml.template")
        .read_text()
        .format(bucket=bucket, prefix=f"{prefix}/dagster", scheme="generation", layout="v2")
    )
    port = free_port()
    wenv = {
        **os.environ,
        "DAGSTER_HOME": home,
        "PYTHONPATH": os.pathsep.join([str(SMOKE / "_reqcount"), os.environ.get("PYTHONPATH", "")]),
        "SMOKE_REQUEST_LOG": str(reqlog),
    }
    wenv.pop("SMOKE_KEEP", None)
    stderr_path = Path(home) / "webserver.stderr"
    proc = subprocess.Popen(
        ["dagster-webserver", "--read-only", "-h", "127.0.0.1", "-p", str(port),
         "-f", str(SMOKE / "defs.py")],
        env=wenv, stdout=subprocess.DEVNULL, stderr=open(stderr_path, "w"), start_new_session=True,
    )
    rows = []
    try:
        deadline = time.time() + 180
        while True:
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/server_info", timeout=2).read()
                break
            except Exception:
                if proc.poll() is not None or time.time() > deadline:
                    print(stderr_path.read_text()[-3000:])
                    return 1
                time.sleep(0.5)
        print(f"webserver up on 127.0.0.1:{port} (pid {proc.pid})", flush=True)

        _, body = post(port, QUERIES["runs list (runsOrError, limit 25)"][0], {"limit": 25})
        runs = body["data"]["runsOrError"]["results"]
        run = next(r for r in runs if r["jobName"] == "summary_multi")
        _, body = post(port, QUERIES["one run logs (logsForRun, first page)"][0], {"runId": run["runId"], "after": None})
        cursor = body["data"]["logsForRun"]["cursor"]

        for name, (query, variables) in QUERIES.items():
            v = {
                k: (run["runId"] if val == "<run>" else cursor if val == "<cursor>" else val)
                for k, val in variables.items()
            }
            times, reqs, probs = [], [], set()
            for _ in range(REPEAT):
                before = len(reqlog.read_text().splitlines()) if reqlog.exists() else 0
                ms, body = post(port, query, v)
                time.sleep(0.05)
                after = len(reqlog.read_text().splitlines()) if reqlog.exists() else 0
                times.append(ms)
                reqs.append(after - before)
                probs.update(problems(body))
            rows.append((name, times[0], statistics.median(times), reqs[0], statistics.median(reqs), sorted(probs)))
            print(rows[-1], flush=True)
    finally:
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        log_text = stderr_path.read_text() if stderr_path.exists() else ""
        stubs = sorted(set(f"{a}.{b}" for a, b, _ in STUB_RE.findall(log_text)))
        tracebacks = log_text.count("Traceback (most recent call last)")
        shutil.rmtree(home, ignore_errors=True)
        shutil.rmtree(marker.parent, ignore_errors=True)
        print(f"cleanup: deleted {delete_prefix(bucket, prefix)} objects under {prefix}/")

    print()
    print(f"| query | first ms | median ms (of {REPEAT}) | bucket requests first / median | errors |")
    print("| --- | ---: | ---: | --- | --- |")
    for name, first, med, rf, rm, probs in rows:
        print(f"| {name} | {first:.0f} | {med:.0f} | {rf} / {rm:.0f} | {'; '.join(probs) or 'none'} |")
    print(f"\nwebserver stderr: {tracebacks} tracebacks; stub methods named: {stubs or 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
