# Experiment results

All numbers here were measured against fake-gcs-server (in-memory backend, docker, same host)
driven through the real `google-cloud-storage` client. Emulator latency is not GCS latency;
bucket request counts are the numbers that transfer.

## Upstream suite scores

Suites vendored from Dagster 1.13.31 (`tests/upstream/`). Cells are passed / failed / skipped.
A test that errors in setup counts as failed.

| date | stage | TestRunStorage (53 items) | TestEventLogStorage (150 items, 141 test functions) |
| --- | --- | --- | --- |
| 2026-12-04 | baseline (exp 1 skeleton, all methods stubbed) | 1 / 46 / 6 | 4 / 125 / 21 |
| 2026-12-04 | after exp 2 (run storage) | 32 / 16 / 5 | 4 / 125 / 21 |
<!-- scores:end -->

## Emulator check (`experiments/emulator_probe.py`)

fake-gcs-server 1.56.1 (`fsouza/fake-gcs-server:latest`, `-scheme http -backend memory`):

| behaviour | result |
| --- | --- |
| object generation returned on create, get and list | yes |
| `if_generation_match=0` (create-only) rejects an existing object with 412 | yes |
| `if_generation_match=<gen>` on upload rejects a stale generation with 412 | yes |
| 6 processes x 40 CAS increments on one object end at exactly 240 | yes (405 retried conflicts) |
| `if_generation_match` on GET (download) | **ignored** |
| `if_generation_match` on DELETE | **ignored** (stale-generation delete removed the object) |
| compose, delimiter listing, lexicographic listing, `start_offset` | yes |

The backend only relies on upload preconditions, which the emulator enforces, so the tests run
against the emulator through the real client. Conditional deletes are not used.

## Experiment 2: runs as objects

### Request cost and latency (`experiments/bench_runs.py`)

Median of 5 calls. "cold" is a fresh storage object (empty generation cache, as in a new
process); "warm" reuses the storage object, so only the listing is fetched. `add_run` costs
3 requests (read counter, CAS counter, create run object), plus 1 when the run has a snapshot id.
Real GCS returns at most 1,000 objects per list page, so a listing costs ceil(N/1000) requests
there; the emulator returned all objects in one page.

| runs | call | cold ms | cold requests | warm ms | warm requests |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | `get_runs()` | 135.8 | 12 | 13.8 | 1 |
| 10 | `get_runs(limit=25)` | 127.7 | 12 | 10.4 | 1 |
| 10 | `get_runs(job_name, tag)` | 105.7 | 12 | 10.8 | 1 |
| 10 | `get_run_records()` | 117.0 | 12 | 14.3 | 1 |
| 10 | `get_runs_count()` | 109.6 | 12 | 10.1 | 1 |
| 10 | `get_runs(run_ids=[one])` | 18.3 | 1 | 9.9 | 1 |
| 100 | `get_runs()` | 757.8 | 102 | 22.0 | 1 |
| 100 | `get_runs(limit=25)` | 781.7 | 102 | 26.3 | 1 |
| 100 | `get_runs(job_name, tag)` | 599.4 | 102 | 11.0 | 1 |
| 100 | `get_run_records()` | 625.3 | 102 | 13.4 | 1 |
| 100 | `get_runs_count()` | 692.1 | 102 | 13.4 | 1 |
| 100 | `get_runs(run_ids=[one])` | 13.7 | 1 | 4.9 | 1 |
| 1000 | `get_runs()` | 4517.3 | 1002 | 74.0 | 1 |
| 1000 | `get_runs(limit=25)` | 5353.4 | 1002 | 83.4 | 1 |
| 1000 | `get_runs(job_name, tag)` | 4341.0 | 1002 | 66.0 | 1 |
| 1000 | `get_run_records()` | 4521.5 | 1002 | 105.3 | 1 |
| 1000 | `get_runs_count()` | 4911.9 | 1002 | 91.8 | 1 |
| 1000 | `get_runs(run_ids=[one])` | 12.4 | 1 | 4.9 | 1 |

(The "runs" column is the seeded count; one extra run was added to time `add_run`, so the
listing held N+1 objects.) Cold cost is one read per run: `limit` does not help, because run
ordering lives inside the objects. A cold read of 1,000 runs is 1,000+ GETs.

Seeding with 16 concurrent `add_run` threads failed: the single `meta/run_counter` object lost
the compare-and-swap 20 times in a row (`CASConflict`). 4 threads worked. Run creation is not
16-way concurrent in the target use, but the counter is a hot spot.

### Stubs in GCSRunStorage

| method | behaviour |
| --- | --- |
| `add_backfill`, `update_backfill`, `get_backfills`, `get_backfills_count` | raise `NotSupportedByGCSStorage` (flag `SUPPORTS_BACKFILLS = False`) |
| `get_backfill` | returns `None` |
| `add_daemon_heartbeat`, `wipe_daemon_heartbeats` | raise `NotSupportedByGCSStorage` (flag `SUPPORTS_DAEMON_HEARTBEATS = False`) |
| `get_daemon_heartbeats` | returns `{}` |
| `alembic_version` | not overridden (base returns `None`); `test_alembic_stamp` fails by design |

Implemented beyond the abstract set: `get_run_storage_id` (only `SqlRunStorage` defines it, but
the upstream suite calls it), `get_cursor_values` / `set_cursor_values`, bucketed queries.
