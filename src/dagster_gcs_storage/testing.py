"""Pick where tests and experiments run: the fake-gcs-server emulator (default) or a real bucket.

    DAGSTER_GCS_TEST_BUCKET=<bucket>   run against that real GCS bucket with Application Default
                                       Credentials (STORAGE_EMULATOR_HOST must be unset)
    STORAGE_EMULATOR_HOST=<url>        run against that emulator

With neither set, ``uv run pytest`` starts an emulator in docker; the experiment scripts need
one of the two. Against a real bucket every run writes under its own key prefix
(``<kind>/<UTC timestamp>-<random>/``) and deletes it when done; the bucket itself is never
created, changed or deleted.
"""

from __future__ import annotations

import datetime
import os
import uuid

REAL_BUCKET_ENV = "DAGSTER_GCS_TEST_BUCKET"


def real_bucket() -> str | None:
    """The real bucket to use, or None when running against an emulator."""
    if os.environ.get("STORAGE_EMULATOR_HOST"):
        return None
    return os.environ.get(REAL_BUCKET_ENV) or None


def target_name() -> str:
    return "real GCS" if real_bucket() else "emulator"


def bucket_for(emulator_bucket: str) -> str:
    """The bucket to use: the real one, or ``emulator_bucket`` (created on the emulator)."""
    real = real_bucket()
    if real:
        return real
    if not os.environ.get("STORAGE_EMULATOR_HOST"):
        raise SystemExit(f"set STORAGE_EMULATOR_HOST (emulator) or {REAL_BUCKET_ENV} (real GCS)")
    from google.api_core.exceptions import Conflict
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage

    try:
        storage.Client(project="emulator", credentials=AnonymousCredentials()).create_bucket(
            emulator_bucket
        )
    except Conflict:
        pass
    return emulator_bucket


def client():
    from google.cloud import storage

    if os.environ.get("STORAGE_EMULATOR_HOST"):
        from google.auth.credentials import AnonymousCredentials

        return storage.Client(project="emulator", credentials=AnonymousCredentials())
    return storage.Client()


#: optional key prefix put in front of every session prefix, so that several people or agents
#: can run the suites and experiments against one bucket at once without sharing a prefix
ROOT_PREFIX_ENV = "DAGSTER_GCS_TEST_ROOT"


def session_prefix(kind: str) -> str:
    """A key prefix unique to this run, e.g. ``bench/20261204T151000-3fa2c1`` (under
    ``$DAGSTER_GCS_TEST_ROOT/`` when that is set)."""
    ts = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S")
    root = os.environ.get(ROOT_PREFIX_ENV, "").strip("/")
    return f"{root + '/' if root else ''}{kind}/{ts}-{uuid.uuid4().hex[:6]}"


def delete_prefix(bucket: str, prefix: str) -> int:
    """Delete every object under ``prefix/``. Returns how many were deleted."""
    from dagster_gcs_storage.bucket import GCSBucketStore

    return GCSBucketStore(bucket, prefix).delete_prefix("")
