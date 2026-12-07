"""Command line: ``python -m dagster_gcs_storage compact`` and ``purge-freshness``.

    python -m dagster_gcs_storage compact                    # storage from $DAGSTER_HOME/dagster.yaml
    python -m dagster_gcs_storage compact --bucket B --prefix P [--min-age-seconds 600] [--dry-run]
    python -m dagster_gcs_storage purge-freshness [--bucket B --prefix P] [--delete]

Runs one compaction pass over the event log (layout v2) and exits: every finished run whose
newest segment is old enough is folded into one object, and its segments and claim markers are
deleted. Prints the report as JSON. Exit status 1 when a directory failed (the rest were still
done; a later pass retries it). Suitable for a Cloud Run job or a cron.

``purge-freshness`` is a one-time cleanup (``purge.py``): it finds the event objects with no run
that hold only FRESHNESS_STATE_CHANGE events, which versions that did not record freshness state
left behind, prints their counts as JSON, and deletes them (with their claim markers) only when
given ``--delete``.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from dagster_gcs_storage.compaction import DEFAULT_MIN_AGE_SECONDS, compact_event_log
from dagster_gcs_storage.event_log_v2 import CLAIM_DEADLINE_SECONDS
from dagster_gcs_storage.purge import DEFAULT_MIN_AGE_SECONDS as PURGE_MIN_AGE_SECONDS
from dagster_gcs_storage.purge import purge_freshness_events


def _storages(args):
    """(event log storage, run storage, close) of the bucket to compact."""
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2
    from dagster_gcs_storage.storage import GCSDagsterStorage

    if args.bucket:
        s = GCSDagsterStorage(bucket=args.bucket, prefix=args.prefix or "", project=args.project)
        return s.event_log_storage, s.run_storage, s.dispose
    from dagster import DagsterInstance

    instance = DagsterInstance.get()
    if not isinstance(instance.event_log_storage, GCSEventLogStorageV2):
        instance.dispose()
        raise SystemExit("the instance in $DAGSTER_HOME does not use GCSDagsterStorage with "
                         "layout v2; pass --bucket and --prefix")
    return instance.event_log_storage, instance.run_storage, instance.dispose


def _target_args(c) -> None:
    c.add_argument("--bucket", help="bucket (default: the storage in $DAGSTER_HOME/dagster.yaml)")
    c.add_argument("--prefix", help="key prefix inside the bucket (with --bucket)")
    c.add_argument("--project", help="GCP project for the client (with --bucket)")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m dagster_gcs_storage")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("compact", help="compact every eligible run and exit")
    _target_args(c)
    c.add_argument("--min-age-seconds", type=float, default=DEFAULT_MIN_AGE_SECONDS,
                   help="compact a finished run once its newest segment is this old "
                        f"(default {DEFAULT_MIN_AGE_SECONDS:.0f}, at least 30)")
    c.add_argument("--dry-run", action="store_true", help="report what would be done, change nothing")
    f = sub.add_parser("purge-freshness",
                       help="count (and with --delete, delete) event objects with no run that "
                            "hold only FRESHNESS_STATE_CHANGE events; one-time cleanup")
    _target_args(f)
    f.add_argument("--min-age-seconds", type=float, default=PURGE_MIN_AGE_SECONDS,
                   help="leave objects younger than this alone "
                        f"(default {PURGE_MIN_AGE_SECONDS:.0f}, at least 30)")
    f.add_argument("--delete", action="store_true",
                   help="delete what is found (default: dry run, counts only)")
    args = p.parse_args(argv)
    if args.min_age_seconds < CLAIM_DEADLINE_SECONDS:
        (c if args.cmd == "compact" else f).error(
            f"--min-age-seconds must be at least {CLAIM_DEADLINE_SECONDS:.0f}: a younger "
            "segment's writer may not have claimed it yet")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")

    el, runs, close = _storages(args)
    try:
        if args.cmd == "purge-freshness":
            report = purge_freshness_events(el, min_age_seconds=args.min_age_seconds,
                                            delete=args.delete)
            print(json.dumps(report.as_dict(), indent=1))
            return 0
        report = compact_event_log(el, runs, min_age_seconds=args.min_age_seconds,
                                   dry_run=args.dry_run)
    finally:
        close()
    print(json.dumps(report.as_dict(), indent=1))
    return 1 if report.errors else 0


if __name__ == "__main__":
    sys.exit(main())
