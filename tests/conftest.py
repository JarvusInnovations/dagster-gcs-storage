"""Test harness: bucket target, per-test bucket prefixes, per-suite scores.

Target (see ``dagster_gcs_storage.testing``):

- ``STORAGE_EMULATOR_HOST`` set: tests use that emulator.
- ``DAGSTER_GCS_TEST_BUCKET`` set (and no emulator host): tests run against that real GCS bucket
  with Application Default Credentials. Every test writes under
  ``t/<session timestamp>-<random>/<uuid>/`` and deletes its prefix afterwards; the session
  prefix is swept once more at the end.
- Neither: the controller process starts fake-gcs-server in docker for the session and stops it
  afterwards. This is the default.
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

from dagster_gcs_storage.testing import delete_prefix, real_bucket, session_prefix

EMULATOR_BUCKET = "dagster-gcs-storage-test"
SESSION_PREFIX_ENV = "DAGSTER_GCS_TEST_SESSION_PREFIX"
REQUEST_LOG_ENV = "DAGSTER_GCS_TEST_REQUEST_LOG"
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
        data=json.dumps({"name": EMULATOR_BUCKET}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        urllib.request.urlopen(req).read()
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise


def _bucket() -> str:
    return real_bucket() or EMULATOR_BUCKET


def pytest_configure(config):
    global _container
    if hasattr(config, "workerinput"):
        return  # xdist worker: controller already set the environment up
    if real_bucket():
        os.environ[SESSION_PREFIX_ENV] = session_prefix("t")
        return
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
    if hasattr(config, "workerinput"):
        return
    if _container:
        subprocess.run(["docker", "stop", _container], capture_output=True)
    if real_bucket() and os.environ.get(SESSION_PREFIX_ENV):
        left = delete_prefix(real_bucket(), os.environ[SESSION_PREFIX_ENV])
        print(f"\nreal GCS: swept {left} leftover objects under {os.environ[SESSION_PREFIX_ENV]}/")


@pytest.fixture
def storage_config():
    """Config for GCSDagsterStorage with a unique prefix per test.

    LAYOUT (v1 | v2) overrides the storage's default layout and EVENT_ID_SCHEME its default id
    scheme (v2: generation | time | block; v1: time | block | runseq); READ_MODE (buffer | flush)
    sets v2's read mode,
    SETTLE_SECONDS its settle window and COMPACT_EAGER=1 compacts every run (age 0, whatever
    its status) before every read of the event log, to run the suites over compacted runs. Against
    a real bucket the test's prefix is deleted when the test ends.
    """
    base = os.environ.get(SESSION_PREFIX_ENV, "t")
    config = {"bucket": _bucket(), "prefix": f"{base}/{uuid.uuid4().hex}"}
    if os.environ.get("EVENT_ID_SCHEME"):
        config["event_id_scheme"] = os.environ["EVENT_ID_SCHEME"]
    if os.environ.get("LAYOUT"):
        config["layout"] = os.environ["LAYOUT"]
    if os.environ.get("READ_MODE"):
        config["read_mode"] = os.environ["READ_MODE"]
    if os.environ.get("SETTLE_SECONDS"):
        config["settle_seconds"] = float(os.environ["SETTLE_SECONDS"])
    if os.environ.get("COMPACT_EAGER"):
        config["compact_eager"] = True
    yield config
    if real_bucket():
        delete_prefix(config["bucket"], config["prefix"])


def record_requests(instance) -> None:
    """Append this test's bucket request count to $DAGSTER_GCS_TEST_REQUEST_LOG, if set."""
    path = os.environ.get(REQUEST_LOG_ENV)
    store = getattr(instance.run_storage, "store", None)
    if path and store is not None:
        with open(path, "a") as f:
            f.write(json.dumps(store.requests.counts) + "\n")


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
