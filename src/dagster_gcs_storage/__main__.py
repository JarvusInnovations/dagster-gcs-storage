"""Command line: ``python -m dagster_gcs_storage compact``.

    python -m dagster_gcs_storage compact                    # storage from $DAGSTER_HOME/dagster.yaml
    python -m dagster_gcs_storage compact --bucket B --prefix P [--min-age-seconds 600] [--dry-run]

Runs one compaction pass over the event log (layout v2) and exits: every finished run whose
newest segment is old enough is folded into one object, and its segments and claim markers are
deleted. Prints the report as JSON. Exit status 1 when a directory failed (the rest were still
done; a later pass retries it). Suitable for a Cloud Run job or a cron.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from dagster_gcs_storage.compaction import DEFAULT_MIN_AGE_SECONDS


def _storage(args):
    from dagster_gcs_storage.storage import GCSDagsterStorage

    if args.bucket:
        return GCSDagsterStorage(bucket=args.bucket, prefix=args.prefix or "",
                                 project=args.project), None
    from dagster import DagsterInstance

    instance = DagsterInstance.get()
    storage = getattr(instance, "_storage", None)
    if not isinstance(storage, GCSDagsterStorage):
        raise SystemExit("the instance in $DAGSTER_HOME does not use GCSDagsterStorage; "
                         "pass --bucket and --prefix")
    return storage, instance


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m dagster_gcs_storage")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("compact", help="compact every eligible run and exit")
    c.add_argument("--bucket", help="bucket (default: the storage in $DAGSTER_HOME/dagster.yaml)")
    c.add_argument("--prefix", help="key prefix inside the bucket (with --bucket)")
    c.add_argument("--project", help="GCP project for the client (with --bucket)")
    c.add_argument("--min-age-seconds", type=float, default=DEFAULT_MIN_AGE_SECONDS,
                   help="compact a finished run once its newest segment is this old "
                        f"(default {DEFAULT_MIN_AGE_SECONDS:.0f}, at least 30)")
    c.add_argument("--dry-run", action="store_true", help="report what would be done, change nothing")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")

    storage, instance = _storage(args)
    try:
        report = storage.compact(min_age_seconds=args.min_age_seconds, dry_run=args.dry_run)
    finally:
        if instance is not None:
            instance.dispose()
        else:
            storage.dispose()
    print(json.dumps(report.as_dict(), indent=1))
    return 1 if report.errors else 0


if __name__ == "__main__":
    sys.exit(main())
