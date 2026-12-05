"""Daemon demo: a real dagster-webserver and dagster-daemon over the bucket, driven over GraphQL.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/daemon_demo.py [phase ...]
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/daemon_demo.py [phase ...]

Phases (default: all of them, in this order):

- ``backfill``: launch a partition backfill over all 21 keys of a multi-partitioned asset with
  GraphQL ``launchPartitionBackfill``, as the UI does, and wait for the daemon (BackfillDaemon,
  then the QueuedRunCoordinator's dequeuer) to carry it to a terminal status.
- ``schedule``: measure the daemon's idle request rate; start a sensor that ticks every 30 s and
  always skips (``startSensor``) and measure again; then start a schedule on the shortest
  cron, every minute (``startSchedule``), and wait for it to fire twice and its runs to succeed;
  read the ticks back (``schedulesOrError``, ``scheduleOrError``, ``sensorOrError``, one tick by
  id) and count the tick objects in the bucket.
- ``checks``: launch a job for an asset with two checks (one passes, one fails) with GraphQL
  ``launchRun``, wait for the run, then read the checks back with ``assetChecksOrError`` and
  ``assetCheckExecutions``, counting the webserver's bucket requests for each query.
- ``partitions``: after ``backfill``, restart the webserver (a cold process, as after Cloud Run
  scales it from zero) and read the partitioned asset's status (``assetNodeOrError`` with
  ``assetPartitionStatuses`` and ``partitionStats``) three times, counting bucket requests.
- ``compact``: count objects per prefix, run ``python -m dagster_gcs_storage compact`` against
  the instance while the webserver and the daemon keep running, count again, and check that the
  logs of every run that had finished and the asset's partition status read the same through
  GraphQL (the schedule from ``schedule`` keeps starting runs meanwhile).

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
PHASES = ["backfill", "schedule", "checks", "partitions", "compact"]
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

    def start_webserver(self) -> None:
        defs = str(DEMO / "defs.py")
        self.start(
            "webserver",
            ["dagster-webserver", "-h", "127.0.0.1", "-p", str(self.port), "-f", defs],
        )

    def start_all(self) -> None:
        self.start_webserver()
        self.start("daemon", ["dagster-daemon", "run", "-f", str(DEMO / "defs.py")])
        self.wait_for_webserver()

    def wait_for_webserver(self) -> None:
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

    def restart_webserver(self) -> None:
        p = self.procs.pop("webserver")
        os.killpg(p.pid, signal.SIGTERM)
        p.wait(timeout=60)
        old = self.home / "webserver.stderr"
        old.rename(self.home / f"webserver-{int(time.time())}.stderr")
        self.port = free_port()
        self.start_webserver()
        self.wait_for_webserver()
        self.wait_for_workspace()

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

    def repo(self) -> tuple[str, str]:
        d = self.gql(
            """{ repositoriesOrError { ... on RepositoryConnection { nodes { name
                 location { name } } } } }"""
        )["repositoriesOrError"]["nodes"][0]
        return d["name"], d["location"]["name"]

    def daemon_requests(self, since: int) -> list[list[str]]:
        return [r for r in self.requests()[since:] if r[1] == "daemon"]

    def window(self, seconds: float) -> tuple[int, int]:
        """(daemon requests, of which writes) over the next ``seconds``; logs them by kind."""
        start = len(self.requests())
        time.sleep(seconds)
        rows = self.daemon_requests(start)
        kinds = collections.Counter(r[3] for r in rows)
        self.say(f"  daemon requests by kind over {seconds:.0f} s: {dict(sorted(kinds.items()))}")
        return len(rows), kinds["upload"]

    def ticks(self, kind: str, sel: dict) -> list[dict]:
        if kind == "sensor":
            q = """query($s: SensorSelector!) { sensorOrError(sensorSelector: $s) { __typename
                     ... on Sensor { sensorState { status ticks(limit: 50) { id tickId status
                       timestamp runIds } } } ... on PythonError { message } } }"""
            d = self.gql(q, {"s": sel})["sensorOrError"]
        else:
            q = """query($s: ScheduleSelector!) { scheduleOrError(scheduleSelector: $s) {
                     __typename ... on Schedule { scheduleState { status ticks(limit: 50) { id
                       tickId status timestamp runIds } } } ... on PythonError { message } } }"""
            d = self.gql(q, {"s": sel})["scheduleOrError"]
        if "message" in d:
            raise RuntimeError(f"{kind}OrError: {d['message'][:500]}")
        state = d.get("sensorState") or d.get("scheduleState")
        return state["ticks"]

    def phase_schedule(self) -> None:
        self.say("\n## schedule and sensor")
        repo, loc = self.repo()
        listed = self.gql(
            """query($r: RepositorySelector!) { schedulesOrError(repositorySelector: $r) {
                 __typename ... on Schedules { results { name scheduleState { status } } }
                 ... on PythonError { message } } }""",
            {"r": {"repositoryName": repo, "repositoryLocationName": loc}},
        )["schedulesOrError"]
        self.say(f"schedulesOrError: {listed.get('results') or listed}")
        idle_s = float(os.environ.get("DEMO_IDLE_SECONDS", "120"))
        n, w = self.window(idle_s)
        self.say(
            f"daemon idle (no schedule or sensor running): {n} requests ({w} writes) in "
            f"{idle_s:.0f} s = {n / idle_s * 60:.1f} per minute"
        )
        sensor = {"repositoryName": repo, "repositoryLocationName": loc, "sensorName": "every_30s"}
        res = self.gql(
            """mutation($s: SensorSelector!) { startSensor(sensorSelector: $s) { __typename
                 ... on Sensor { sensorState { status } } ... on PythonError { message } } }""",
            {"s": sensor},
        )["startSensor"]
        self.say(f"startSensor -> {res.get('sensorState') or res}")
        sensor_s = float(os.environ.get("DEMO_SENSOR_SECONDS", "300"))
        before = len(self.ticks("sensor", sensor))
        n2, w2 = self.window(sensor_s)
        ticks = self.ticks("sensor", sensor)
        new = len(ticks) - before
        extra = n2 / sensor_s - n / idle_s
        extra_w = w2 / sensor_s - w / idle_s
        self.say(
            f"sensor every_30s: {new} ticks in {sensor_s:.0f} s "
            f"({collections.Counter(t['status'] for t in ticks)}); daemon {n2} requests "
            f"({w2} writes); above idle: {extra * sensor_s / max(new, 1):.1f} requests and "
            f"{extra_w * sensor_s / max(new, 1):.1f} writes per tick"
        )
        if ticks:
            one = self.gql(
                """query($i: InstigationSelector!, $t: ID!) { instigationStateOrError(
                     instigationSelector: $i) { __typename ... on InstigationState {
                     tick(tickId: $t) { tickId status } } ... on PythonError { message } } }""",
                {"i": {"repositoryName": repo, "repositoryLocationName": loc,
                       "name": "every_30s"}, "t": ticks[0]["tickId"]},
            )["instigationStateOrError"]
            self.say(f"tick by id {ticks[0]['tickId']}: {one.get('tick') or one}")
        sched = {"repositoryName": repo, "repositoryLocationName": loc,
                 "scheduleName": "every_minute"}
        res = self.gql(
            """mutation($s: ScheduleSelector!) { startSchedule(scheduleSelector: $s) {
                 __typename ... on ScheduleStateResult { scheduleState { status } }
                 ... on PythonError { message } } }""",
            {"s": sched},
        )["startSchedule"]
        self.say(f"startSchedule -> {res.get('scheduleState') or res}")
        t0 = time.time()
        deadline = t0 + float(os.environ.get("DEMO_SCHEDULE_TIMEOUT", "240"))
        done: list[dict] = []
        while time.time() < deadline:
            ticks = self.ticks("schedule", sched)
            done = [t for t in ticks if t["status"] == "SUCCESS"]
            if len(done) >= 2:
                break
            time.sleep(5)
        self.say(
            f"schedule every_minute: {len(done)} SUCCESS ticks after {time.time() - t0:.0f} s; "
            f"ticks {[(t['status'], len(t['runIds'])) for t in ticks]}"
        )
        run_ids = [r for t in done for r in t["runIds"]]
        deadline = time.time() + 120
        statuses: dict = {}
        while run_ids and time.time() < deadline:
            runs = self.gql(
                """query($f: RunsFilter) { runsOrError(filter: $f) { ... on Runs { results {
                     runId status } } } }""",
                {"f": {"runIds": run_ids}},
            )["runsOrError"]["results"]
            statuses = dict(collections.Counter(r["status"] for r in runs))
            if statuses.get("SUCCESS", 0) == len(run_ids):
                break
            time.sleep(3)
        self.say(f"schedule runs: {len(run_ids)} {statuses}")
        from dagster_gcs_storage.bucket import GCSBucketStore

        store = GCSBucketStore(self.bucket, f"{self.prefix}/dagster")
        objs = collections.Counter(
            "/".join(o.key.split("/")[:2]) for o in store.list("schedules/")
        )
        self.say(f"schedule storage objects: {dict(objs)}")

    def timed(self, query: str, variables: dict | None = None) -> tuple[dict, int, float]:
        """(data, webserver bucket requests, ms) for one query."""
        start = len(self.requests())
        t = time.perf_counter()
        data = self.gql(query, variables)
        ms = (time.perf_counter() - t) * 1000
        time.sleep(0.2)
        n = sum(1 for r in self.requests()[start:] if r[1] == "webserver")
        return data, n, ms

    def phase_checks(self) -> None:
        self.say("\n## asset checks")
        repo, loc = self.repo()
        res = self.gql(
            """mutation($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
                 ... on LaunchRunSuccess { run { runId } } ... on PythonError { message }
                 ... on InvalidSubsetError { message } ... on RunConfigValidationInvalid {
                 errors { message } } } }""",
            {"p": {"selector": {"repositoryName": repo, "repositoryLocationName": loc,
                                "jobName": "checked_job"}}},
        )["launchRun"]
        if res["__typename"] != "LaunchRunSuccess":
            self.say(f"launchRun FAILED: {json.dumps(res)[:1500]}")
            return
        run_id = res["run"]["runId"]
        deadline = time.time() + 300
        status = None
        while time.time() < deadline:
            status = self.gql(
                """query($r: ID!) { runOrError(runId: $r) { ... on Run { status } } }""",
                {"r": run_id},
            )["runOrError"]["status"]
            if status in ("SUCCESS", "FAILURE", "CANCELED"):
                break
            time.sleep(2)
        self.say(f"launchRun checked_job -> {run_id[:8]} {status}")
        key = {"path": ["checked_asset"]}
        q_checks = """query($k: AssetKeyInput!) { assetNodeOrError(assetKey: $k) {
             ... on AssetNode { assetChecksOrError { __typename
               ... on AssetChecks { checks { name executionForLatestMaterialization {
                 runId status evaluation { success } } } }
               ... on AssetCheckNeedsMigrationError { message }
               ... on AssetCheckNeedsUserCodeUpgrade { message } } } } }"""
        for attempt in ("first", "second"):
            d, n, ms = self.timed(q_checks, {"k": key})
            checks = d["assetNodeOrError"]["assetChecksOrError"]
            self.say(f"assetChecksOrError ({attempt}: {n} requests, {ms:.0f} ms): "
                     f"{json.dumps(checks)[:600]}")
        for name in ("is_positive", "is_small"):
            d, n, ms = self.timed(
                """query($k: AssetKeyInput!, $c: String!) { assetCheckExecutions(assetKey: $k,
                     checkName: $c, limit: 10) { id runId status partition
                     evaluation { success } } }""",
                {"k": key, "c": name},
            )
            self.say(f"assetCheckExecutions {name} ({n} requests, {ms:.0f} ms): "
                     f"{json.dumps(d['assetCheckExecutions'])[:400]}")

    def phase_partitions(self) -> None:
        self.say("\n## partition status, cold webserver")
        self.restart_webserver()
        q = """query($k: AssetKeyInput!) { assetNodeOrError(assetKey: $k) { ... on AssetNode {
             partitionStats { numMaterialized numPartitions numFailed numMaterializing }
             assetPartitionStatuses { __typename
               ... on MultiPartitionStatuses { primaryDimensionName
                 ranges { primaryDimStartKey primaryDimEndKey } } } } } }"""
        for attempt in ("cold", "warm", "warm again"):
            d, n, ms = self.timed(q, {"k": {"path": [ASSET]}})
            self.say(
                f"{attempt}: {n} webserver requests, {ms:.0f} ms; "
                f"{d['assetNodeOrError']['partitionStats']}"
            )

    def inventory(self) -> dict[str, int]:
        from dagster_gcs_storage.testing import client

        out: collections.Counter = collections.Counter()
        root = f"{self.prefix}/dagster/"
        for b in client().list_blobs(self.bucket, prefix=root):
            parts = b.name[len(root):].split("/")
            if parts[0] == "events":
                kind = "events/ (compacted)" if parts[-1].startswith("~c-") else "events/ (segments)"
            elif parts[0] in ("assets", "schedules", "daemons"):
                kind = "/".join(parts[:2]) + "/"
            else:
                kind = parts[0] + "/"
            out[kind] += 1
        return dict(sorted(out.items()))

    def run_logs(self) -> dict:
        runs = self.gql("{ runsOrError { ... on Runs { results { runId status } } } }")
        out = {}
        for r in runs["runsOrError"]["results"]:
            d = self.gql(
                """query($r: ID!) { logsForRun(runId: $r) { ... on EventConnection {
                     events { __typename ... on MessageEvent { message timestamp } } } } }""",
                {"r": r["runId"]},
            )
            out[r["runId"]] = (r["status"], json.dumps(d["logsForRun"]["events"]))
        return out

    def phase_compact(self) -> None:
        self.say("\n## compaction while the webserver and the daemon run")
        before_inv = self.inventory()
        before = self.run_logs()
        q = """query($k: AssetKeyInput!) { assetNodeOrError(assetKey: $k) { ... on AssetNode {
             partitionStats { numMaterialized numPartitions numFailed numMaterializing } } } }"""
        stats_before = self.gql(q, {"k": {"path": [ASSET]}})
        time.sleep(35)  # every run's newest segment past the 30 s minimum age
        t = time.time()
        p = subprocess.run(
            [sys.executable, "-m", "dagster_gcs_storage", "compact", "--min-age-seconds", "30"],
            env={**self.env, "PYTHONPATH": ""}, capture_output=True, text=True,
        )
        if p.returncode:
            raise RuntimeError(f"compact failed: {p.stderr[-2000:]}")
        rep = json.loads(p.stdout)
        self.say(f"compaction pass: {time.time() - t:.1f} s, {rep['requests']} requests, "
                 f"{rep['compacted']} of {rep['dirs']} run directories compacted, "
                 f"{rep['segments_replaced']} segments and {rep['markers_deleted']} markers "
                 f"deleted, {rep['markers_kept']} kept, {rep['waiting_young']} too young, "
                 f"{rep['waiting_status']} not finished, errors {rep['errors']}")
        after_inv = self.inventory()
        self.say("objects per prefix, before -> after:")
        for k in sorted(set(before_inv) | set(after_inv)):
            self.say(f"- `{k}` {before_inv.get(k, 0)} -> {after_inv.get(k, 0)}")
        self.say(f"- all {sum(before_inv.values())} -> {sum(after_inv.values())}")
        after = self.run_logs()
        # The schedule keeps starting runs: compare the runs that had finished before the pass.
        done = {r for r, (st, _) in before.items() if st in ("SUCCESS", "FAILURE", "CANCELED")}
        same = (all(after.get(r) == before[r] for r in done)
                and stats_before == self.gql(q, {"k": {"path": [ASSET]}}))
        self.say(f"logs of the {len(done)} runs finished before the pass and the partition "
                 f"stats unchanged: {same} ({len(after)} runs now)")
        if not same:
            raise RuntimeError("reads changed across compaction")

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
