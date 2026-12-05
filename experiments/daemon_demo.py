"""Daemon demo: a real dagster-webserver and dagster-daemon over the bucket, driven over GraphQL.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/daemon_demo.py [phase ...]
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/daemon_demo.py [phase ...]

Phases (default: all of them, in this order):

- ``backfill``: launch a partition backfill over all 21 keys of a multi-partitioned asset with
  GraphQL ``launchPartitionBackfill``, as the UI does, and wait for the daemon (BackfillDaemon,
  then the QueuedRunCoordinator's dequeuer) to carry it to a terminal status.

Every phase ends with the daemon health the UI shows. Instance: examples/daemon_demo
(dagster.yaml.template rendered into a temporary DAGSTER_HOME, QueuedRunCoordinator, in-process
executor). The webserver binds to 127.0.0.1 only. Bucket requests are counted in every process
(webserver, daemon, code servers, runs) through examples/daemon_demo/_reqcount. At the end both
processes are stopped, the temporary home is deleted and the bucket prefix is emptied.
"""

from __future__ import annotations

import collections
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

ROOT = Path(__file__).resolve().parent.parent
DEMO = ROOT / "examples" / "daemon_demo"
ASSET = "grid_asset"
PHASES = ["backfill"]
STUB_RE = re.compile(r"(GCS\w+Storage\w*)\.(\w+): ([^\n\"]+)")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Demo:
    def __init__(self) -> None:
        self.bucket = bucket_for("dagster-gcs-storage-demo")
        self.prefix = session_prefix("demo")
        self.home = Path(tempfile.mkdtemp(prefix="dagster-home-"))
        self.reqlog = self.home / "requests.log"
        (self.home / "dagster.yaml").write_text(
            (DEMO / "dagster.yaml.template")
            .read_text()
            .format(bucket=self.bucket, prefix=f"{self.prefix}/dagster")
        )
        self.port = free_port()
        self.env = {
            **os.environ,
            "DAGSTER_HOME": str(self.home),
            "PYTHONPATH": os.pathsep.join(
                [str(DEMO / "_reqcount"), os.environ.get("PYTHONPATH", "")]
            ),
            "DEMO_REQUEST_LOG": str(self.reqlog),
        }
        self.procs: dict[str, subprocess.Popen] = {}
        self.report: list[str] = []

    # ---- processes ----------------------------------------------------------------------

    def start(self, name: str, argv: list[str]) -> None:
        err = open(self.home / f"{name}.stderr", "w")
        self.procs[name] = subprocess.Popen(
            argv, env=self.env, stdout=err, stderr=subprocess.STDOUT, start_new_session=True
        )

    def start_all(self) -> None:
        defs = str(DEMO / "defs.py")
        self.start(
            "webserver",
            ["dagster-webserver", "-h", "127.0.0.1", "-p", str(self.port), "-f", defs],
        )
        self.start("daemon", ["dagster-daemon", "run", "-f", defs])
        deadline = time.time() + 180
        while True:
            try:
                urllib.request.urlopen(
                    f"http://127.0.0.1:{self.port}/server_info", timeout=2
                ).read()
                break
            except Exception:
                if self.procs["webserver"].poll() is not None or time.time() > deadline:
                    raise RuntimeError(self.stderr("webserver")[-3000:]) from None
                time.sleep(0.5)
        self.say(f"webserver up on 127.0.0.1:{self.port}; daemon pid {self.procs['daemon'].pid}")

    def stop_all(self) -> None:
        for p in self.procs.values():
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for p in self.procs.values():
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()

    def stderr(self, name: str) -> str:
        path = self.home / f"{name}.stderr"
        return path.read_text(errors="replace") if path.exists() else ""

    # ---- helpers ------------------------------------------------------------------------

    def say(self, line: str) -> None:
        print(line, flush=True)
        self.report.append(line)

    def gql(self, query: str, variables: dict | None = None) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/graphql",
            data=json.dumps({"query": query, "variables": variables or {}}).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                body = json.loads(r.read())
        except urllib.error.HTTPError as e:
            body = json.loads(e.read() or b"{}")
        if body.get("errors"):
            raise RuntimeError(json.dumps(body["errors"])[:2000])
        return body["data"]

    def requests(self) -> list[list[str]]:
        if not self.reqlog.exists():
            return []
        return [ln.split() for ln in self.reqlog.read_text().splitlines() if ln.strip()]

    def by_role(self, rows: list[list[str]]) -> str:
        c = collections.Counter(r[1] for r in rows)
        return ", ".join(f"{k} {v}" for k, v in sorted(c.items())) or "none"

    def wait_for_workspace(self) -> None:
        q = """{ workspaceOrError { __typename ... on Workspace { locationEntries { name loadStatus
                 locationOrLoadError { __typename } } } } }"""
        deadline = time.time() + 120
        while time.time() < deadline:
            d = self.gql(q)["workspaceOrError"]
            ents = d.get("locationEntries") or []
            if ents and all(e["loadStatus"] == "LOADED" for e in ents):
                return
            time.sleep(1)
        raise RuntimeError("workspace did not load")

    # ---- phases -------------------------------------------------------------------------

    def phase_backfill(self) -> None:
        self.say("\n## backfill")
        keys = self.gql(
            """query($k: AssetKeyInput!) { assetNodeOrError(assetKey: $k) {
                 ... on AssetNode { partitionKeys } } }""",
            {"k": {"path": [ASSET]}},
        )["assetNodeOrError"]["partitionKeys"]
        self.say(f"partition keys: {len(keys)} ({keys[0]} .. {keys[-1]})")
        start_rows = len(self.requests())
        t0 = time.time()
        res = self.gql(
            """mutation($p: LaunchBackfillParams!) { launchPartitionBackfill(backfillParams: $p) {
                 __typename ... on LaunchBackfillSuccess { backfillId }
                 ... on PythonError { message stack } ... on InvalidSubsetError { message }
                 ... on UnauthorizedError { message } } }""",
            {"p": {"assetSelection": [{"path": [ASSET]}], "partitionNames": keys,
                   "fromFailure": False}},
        )["launchPartitionBackfill"]
        if res["__typename"] != "LaunchBackfillSuccess":
            self.say(f"launchPartitionBackfill FAILED: {json.dumps(res)[:1500]}")
            return
        bid = res["backfillId"]
        launch_rows = self.requests()[start_rows:]
        self.say(f"launchPartitionBackfill -> {bid} ({len(launch_rows)} bucket requests)")
        q = """query($id: String!) { partitionBackfillOrError(backfillId: $id) { __typename
                 ... on PartitionBackfill { id status isAssetBackfill numPartitions
                   numCancelable timestamp endTimestamp }
                 ... on PythonError { message stack } } }"""
        seen = []
        status = None
        deadline = time.time() + float(os.environ.get("DEMO_BACKFILL_TIMEOUT", "900"))
        while time.time() < deadline:
            b = self.gql(q, {"id": bid})["partitionBackfillOrError"]
            if b["__typename"] != "PartitionBackfill":
                self.say(f"partitionBackfillOrError: {json.dumps(b)[:1500]}")
                return
            status = b["status"]
            if not seen or seen[-1][1] != status:
                seen.append((round(time.time() - t0, 1), status))
                print(f"  {seen[-1][0]:7.1f}s {status}", flush=True)
            if status in ("COMPLETED", "COMPLETED_SUCCESS", "COMPLETED_FAILED", "FAILED",
                          "CANCELED"):
                break
            time.sleep(3)
        elapsed = time.time() - t0
        self.say("backfill status transitions: " + " -> ".join(f"{s} ({t}s)" for t, s in seen))
        runs = self.gql(
            """query($f: RunsFilter) { runsOrError(filter: $f) { ... on Runs { results {
                 runId status tags { key value } } } } }""",
            {"f": {"tags": [{"key": "dagster/backfill", "value": bid}]}},
        )["runsOrError"]["results"]
        statuses = collections.Counter(r["status"] for r in runs)
        self.say(f"runs launched by the backfill: {len(runs)} {dict(statuses)}")
        stats = self.gql(
            """query($k: AssetKeyInput!) { assetNodeOrError(assetKey: $k) { ... on AssetNode {
                 partitionStats { numMaterialized numPartitions numFailed numMaterializing } } } }""",
            {"k": {"path": [ASSET]}},
        )["assetNodeOrError"]["partitionStats"]
        self.say(f"asset partition stats: {stats}")
        listed = self.gql(
            """{ partitionBackfillsOrError(limit: 10) { __typename ... on PartitionBackfills {
                 results { id status } } } }"""
        )["partitionBackfillsOrError"]
        self.say(f"partitionBackfillsOrError: {listed.get('results')}")
        rows = self.requests()[start_rows:]
        self.say(
            f"bucket requests from launch to {status} ({elapsed:.0f} s): {len(rows)} "
            f"({self.by_role(rows)})"
        )

    def health(self) -> None:
        d = self.gql(
            """{ instance { daemonHealth { allDaemonStatuses { daemonType required healthy
                 lastHeartbeatTime lastHeartbeatErrors { message } } } } }"""
        )["instance"]["daemonHealth"]["allDaemonStatuses"]
        self.say("\n## daemon health")
        for s in d:
            if not s["required"]:
                continue
            err = (s["lastHeartbeatErrors"] or [{}])[0].get("message", "")
            self.say(
                f"- {s['daemonType']}: healthy={s['healthy']}"
                + (f" error={err.splitlines()[0][:160]}" if err else "")
            )

    def stderr_summary(self) -> None:
        self.say("\n## process logs")
        for name in self.procs:
            text = self.stderr(name)
            stubs = sorted({f"{a}.{b}" for a, b, _ in STUB_RE.findall(text)})
            errs = collections.Counter(
                m.group(1)[:140]
                for m in re.finditer(r"^\s*(\w+(?:Error|Exception|Violation)\b[^\n]*)", text, re.M)
            )
            self.say(
                f"- {name}: {text.count('Traceback (most recent call last)')} tracebacks; "
                f"stub methods named: {stubs or 'none'}"
            )
            for msg, n in errs.most_common(5):
                self.say(f"    {n}x {msg}")


def main() -> int:
    phases = sys.argv[1:] or PHASES
    demo = Demo()
    demo.say(f"target: {target_name()}; phases: {', '.join(phases)}")
    try:
        demo.start_all()
        demo.wait_for_workspace()
        for phase in phases:
            getattr(demo, f"phase_{phase}")()
        demo.health()
    finally:
        demo.stop_all()
        demo.stderr_summary()
        keep = os.environ.get("DEMO_KEEP_HOME")
        if keep:
            shutil.copytree(demo.home, keep, dirs_exist_ok=True)
        shutil.rmtree(demo.home, ignore_errors=True)
        n = delete_prefix(demo.bucket, demo.prefix)
        print(f"cleanup: deleted {n} objects under {demo.prefix}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
