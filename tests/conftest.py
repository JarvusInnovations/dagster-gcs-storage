"""Test harness: GCS emulator lifecycle, per-test bucket prefixes, per-suite scores.

If STORAGE_EMULATOR_HOST is set, tests use that emulator. Otherwise the controller process
starts fake-gcs-server in docker for the session and stops it afterwards.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import urllib.request
import uuid
from collections import defaultdict
from pathlib import Path

import pytest

TEST_BUCKET = "dagster-gcs-storage-test"
SCORES_PATH = Path(__file__).resolve().parent.parent / ".pytest-scores.json"
_container: str | None = None


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(host: str, timeout: float = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(f"{host}/storage/v1/b", timeout=1).read()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"emulator at {host} not ready")


def _ensure_bucket(host: str) -> None:
    req = urllib.request.Request(
        f"{host}/storage/v1/b?project=emulator",
        data=json.dumps({"name": TEST_BUCKET}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        urllib.request.urlopen(req).read()
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise


def pytest_configure(config):
    global _container
    if hasattr(config, "workerinput"):
        return  # xdist worker: controller already set the environment up
    if not os.environ.get("STORAGE_EMULATOR_HOST"):
        port = _free_port()
        _container = f"dagster-gcs-storage-test-{uuid.uuid4().hex[:8]}"
        subprocess.run(
            [
                "docker", "run", "-d", "--rm", "--name", _container,
                "-p", f"127.0.0.1:{port}:4443", "fsouza/fake-gcs-server",
                "-scheme", "http", "-backend", "memory", "-port", "4443",
                "-public-host", f"127.0.0.1:{port}",
            ],
            check=True, capture_output=True,
        )
        os.environ["STORAGE_EMULATOR_HOST"] = f"http://127.0.0.1:{port}"
    host = os.environ["STORAGE_EMULATOR_HOST"]
    _wait_ready(host)
    _ensure_bucket(host)


def pytest_unconfigure(config):
    if _container:
        subprocess.run(["docker", "stop", _container], capture_output=True)


@pytest.fixture
def storage_config():
    """Config for GCSDagsterStorage with a unique prefix per test.

    EVENT_ID_SCHEME (block | time | runseq) overrides the storage's default id scheme.
    """
    config = {"bucket": TEST_BUCKET, "prefix": f"t/{uuid.uuid4().hex}"}
    if os.environ.get("EVENT_ID_SCHEME"):
        config["event_id_scheme"] = os.environ["EVENT_ID_SCHEME"]
    return config


# ---- per-suite scoring -------------------------------------------------------------------

_outcomes: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
_seen: dict[str, str] = {}


def _suite(nodeid: str) -> str:
    parts = nodeid.split("::")
    return parts[1] if len(parts) > 2 else parts[0]


def pytest_runtest_logreport(report):
    # One final outcome per test: failure/error in any phase wins, then skip, then pass.
    prev = _seen.get(report.nodeid)
    if report.failed:
        outcome = "failed"
    elif report.skipped:
        outcome = "skipped"
    elif report.when == "call":
        outcome = "passed"
    else:
        return
    if prev == "failed" or (prev == "skipped" and outcome == "passed"):
        return
    _seen[report.nodeid] = outcome


def pytest_terminal_summary(terminalreporter, config):
    if hasattr(config, "workerinput"):
        return
    scores: dict[str, dict[str, int]] = defaultdict(lambda: {"passed": 0, "failed": 0, "skipped": 0})
    for nodeid, outcome in _seen.items():
        scores[_suite(nodeid)][outcome] += 1
    if not scores:
        return
    terminalreporter.section("per-suite score")
    for suite, s in sorted(scores.items()):
        total = sum(s.values())
        terminalreporter.write_line(
            f"{suite:40s} passed={s['passed']:4d} failed={s['failed']:4d} "
            f"skipped={s['skipped']:4d} total={total:4d}"
        )
    failed = sorted(n for n, o in _seen.items() if o == "failed")
    SCORES_PATH.write_text(json.dumps({"scores": scores, "failed": failed}, indent=1))
