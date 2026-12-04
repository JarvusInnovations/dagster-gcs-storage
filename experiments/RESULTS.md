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
| 2026-12-04 | after exp 3 (event log, time ids default) | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | after exp 3, EVENT_ID_SCHEME=block | 40 / 8 / 5 | 105 / 21 / 24 |
| 2026-12-04 | after exp 3, EVENT_ID_SCHEME=runseq | 40 / 8 / 5 | 102 / 24 / 24 |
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

## Experiment 3: event ordering and the event log

### Event id schemes under concurrent writers (`experiments/stress_event_ids.py`)

6 spawned writer processes x 60 `store_event` calls each (360 events), a 0 to 5 ms random
pause between calls, all against one emulator. A reader in the parent lists the event objects
continuously while they write (about 1,100 to 1,900 listings per case). "same_run" is the
multiprocess-executor shape (all writers append to one run); "different_runs" is several runs
at once, one writer each, which is the supported model.

Raw schemes (`WRITE_ATTEMPTS=1`: a create-only write that finds its id taken fails):

| scheme | scenario | stored / attempted | id collisions (rejected writes + duplicate ids) | out-of-order global | out-of-order within run | cursor skips global | cursor skips per run | bucket requests per event |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| block(N=100) | same_run | 360 / 360 | 0 (0 + 0) | 284 | 284 | 284 | 284 | 1.06 |
| block(N=100) | different_runs | 360 / 360 | 0 (0 + 0) | 284 | 0 | 284 | 0 | 1.06 |
| block(N=1) | same_run | 360 / 360 | 0 (0 + 0) | 1 | 1 | 1 | 1 | 7.73 |
| block(N=1) | different_runs | 360 / 360 | 0 (0 + 0) | 0 | 0 | 0 | 0 | 8.10 |
| time | same_run | 360 / 360 | 0 (0 + 0) | 35 | 35 | 32 | 32 | 1.00 |
| time | different_runs | 360 / 360 | 0 (0 + 0) | 61 | 0 | 52 | 0 | 1.00 |
| runseq | same_run | 86 / 360 | 274 (274 + 0) | 0 | 0 | 0 | 0 | 1.31 |
| runseq | different_runs | 360 / 360 | 0 (0 + 0) | 279 | 0 | 279 | 0 | 1.03 |

With the storage's retry (`WRITE_ATTEMPTS=5`: on a rejected write, take fresh ids and retry;
for runseq, re-seed the sequence from what is stored):

| scheme | scenario | stored / attempted | id collisions (rejected writes + duplicate ids) | out-of-order global | out-of-order within run | cursor skips global | cursor skips per run | bucket requests per event |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| block(N=100) | same_run | 360 / 360 | 0 (0 + 0) | 278 | 278 | 278 | 278 | 1.06 |
| block(N=100) | different_runs | 360 / 360 | 0 (0 + 0) | 286 | 0 | 286 | 0 | 1.04 |
| block(N=1) | same_run | 360 / 360 | 0 (0 + 0) | 1 | 1 | 1 | 1 | 8.73 |
| block(N=1) | different_runs | 360 / 360 | 0 (0 + 0) | 0 | 0 | 0 | 0 | 8.38 |
| time | same_run | 360 / 360 | 0 (0 + 0) | 45 | 45 | 36 | 36 | 1.00 |
| time | different_runs | 360 / 360 | 0 (0 + 0) | 63 | 0 | 52 | 0 | 1.00 |
| runseq | same_run | 287 / 360 | 374 (374 + 0) | 0 | 0 | 0 | 0 | 6.19 |
| runseq | different_runs | 360 / 360 | 0 (0 + 0) | 292 | 0 | 292 | 0 | 1.03 |

How to read it:

- **Collisions.** Only runseq collided: in a shared run every process seeds its sequence from
  the same stored maximum. Raw, 274 of 360 writes were rejected and lost (in Dagster that
  raises out of `store_event` in a step worker). With 5 attempts it still lost 73 events and
  cost 6.19 requests per event. block and time had no collisions in either run.
- **Out-of-order and cursor skips.** Every scheme that assigns the id before the write commits
  lets a reader paging "after cursor N" skip events when there are several writers. Within one
  writer per run (different_runs) all schemes kept per-run order perfectly: 0 out-of-order and
  0 per-run skips. Globally, block(N=100) and runseq reorder by whole blocks or runs (about 280
  of 360 events), time by write latency (about 30 to 60), block(N=1) almost never (0 to 1).
- **Cost.** block(N=1) gets its near-perfect order by doing a compare-and-swap on one counter
  object per event: 7.7 to 8.7 requests per event here, all on one object. Real GCS throttles
  sustained writes to a single object name (documented at about one per second), which the
  emulator does not model, so this would not hold up on GCS. time needs no requests at all for
  ids; block(N=100) needs one CAS per 100 events per process.

**Default: `time`.** For the supported model (one writer per run) every scheme keeps each
run's own log in order, so the choice is about cost and about the case Dagster actually
produces, the multiprocess executor writing one run from several processes. There, runseq
breaks (collisions, lost events), block(N=100) reorders most of the run (226 to 284 per-run
skips: a live log tail by cursor misses them until a full reload), and block(N=1) is ordered but
hammers one object. time costs nothing per event, never touches a shared object, and reorders
only events written within a few milliseconds of each other (32 to 45 per-run skips out of
360). Its weaknesses: uniqueness is probabilistic (a collision needs two writers drawing the
same 10-bit suffix in the same microsecond; a collision inside one run is caught by the
create-only write and retried), ids are large (about 1.8e18), and order depends on clocks, so
writers on different hosts with skewed clocks would reorder more. If the operator wants
guaranteed-unique ids, `block` is the fallback.

The smoke test below shows the same thing on a real run: with `block`, each multiprocess run
had 1 timestamp inversion in its storage-id order (the step worker claimed a later block than
the run process); with `time`, none.

### Upstream suite scores by scheme

Same code, `EVENT_ID_SCHEME` overriding the default in the test fixture (rows in the table at
the top). block passes 3 more event log tests than time and runseq. All 3 assert that storage
ids are dense, consecutive small integers, which neither time nor runseq gives:

- `test_get_maximum_record_id`: `assert storage.get_maximum_record_id() == index + 10`
  (`tests/upstream/event_log_storage.py:5246`)
- `test_get_latest_asset_partition_materialization_attempts_without_materializations_event_ids`:
  expects `bar_event_id + 1` to be the next event's id (`:4601`)
- `test_get_materialized_partitions`: uses `after_cursor=9999999999` as "after everything"
  (`:3412`, `:3427`)

### Remaining failures (default scheme `time`, 32 failed)

| category | count | representative test |
| --- | ---: | --- |
| asset checks stubbed (incl. duplicate-planned-event validation) | 11 | `test_asset_checks` |
| dynamic partitions stubbed (incl. `[dynamic]` variants of check tests) | 7 | `test_has_dynamic_partition` |
| backfills stubbed | 5 | `test_backfill` |
| data version partition tracking stubbed | 3 | `test_previous_materialization_data_versions` |
| test assumes dense consecutive storage ids | 3 | `test_get_maximum_record_id` |
| daemon heartbeats stubbed | 2 | `test_add_heartbeat` |
| SQL alembic revision expected | 1 | `test_alembic_stamp` |

24 event log tests are skipped; the suite skips them on its own capability flags
(`can_wipe_asset_partitions` and `can_write_cached_status` set False here; upstream's own default
of False for `can_set_concurrency_defaults` and `has_asset_partitions_table`; plus tests specific
to sqlite or to other storages).

### Stubs in GCSEventLogStorage

All raise `NotSupportedByGCSStorage` (a `NotImplementedError`):

| area | methods | flag |
| --- | --- | --- |
| dynamic partitions | `add_dynamic_partitions`, `delete_dynamic_partition`, `get_dynamic_partitions`, `get_paginated_dynamic_partitions`, `has_dynamic_partition` | `SUPPORTS_DYNAMIC_PARTITIONS = False` |
| concurrency slots and pools | `initialize_concurrency_limit_to_default`, `set_concurrency_slots`, `delete_concurrency_limit`, `get_concurrency_keys`, `get_concurrency_info`, `claim_concurrency_slot`, `check_concurrency_claim`, `get_concurrency_run_ids`, `free_concurrency_slots_for_run`, `free_concurrency_slot_for_step`, `get_pool_limits` | `SUPPORTS_CONCURRENCY_LIMITS = False` (base `supports_global_concurrency_limits` is already False) |
| asset checks | `get_asset_check_execution_history`, `get_latest_asset_check_execution_by_key`, `get_asset_check_partition_info`, `get_asset_check_summary_records` | `SUPPORTS_ASSET_CHECKS = False`; `supports_asset_checks` property returns False |
| asset status cache | `update_asset_cached_status_data` (`can_read/can_write_asset_status_cache` return False; `wipe_asset_cached_status` is a no-op) | |
| other asset state | `wipe_asset_partitions`, `get_updated_data_version_partitions`, `get_freshness_state_records` | |

Implemented: `store_event`, `store_event_batch` (one object per call per run),
`get_records_for_run` (offset and storage-id cursors), `get_logs_for_run` and the stats
methods (base implementations on top), `get_event_records`, `fetch_materializations`,
`fetch_observations`, `fetch_failed_materializations`, `fetch_run_status_changes` (no job-name
filter), `get_logs_for_all_runs_by_log_id`, `get_maximum_record_id`, `delete_events`, `wipe`,
`wipe_asset` (tombstone object), `all_asset_keys`, `has_asset_key`, `get_asset_records`
(latest materialization, observation, planned and failed records),
`get_latest_materialization_events`, `get_event_tags_for_asset`, `get_materialized_partitions`,
`get_latest_storage_id_by_partition`, `get_latest_tags_by_partition`,
`get_latest_asset_partition_materialization_attempts_without_materializations`,
`get_latest_planned_materialization_info`, and `watch`/`end_watch` (a polling thread per run,
every 0.25 s). Every global query lists all event objects; with the cache warm that is the
listing only, but a fresh process reads every event object once.

## End-to-end smoke (`examples/two_assets/smoke.py`)

Two assets: `raw` (static partitions a, b) and `summary` (unpartitioned, reads all of `raw`).
Each job ran with `dagster job execute` in its own process; the read-back used a fresh
`DagsterInstance` built from the same `dagster.yaml`. Compute logs went to
`NoOpComputeLogManager`; asset outputs went through Dagster's default filesystem IO manager
under `$DAGSTER_HOME`, so outputs still touched local disk (only Dagster's own storage was in the
bucket).

| job | executor | result | events | worker pids | RUN_SUCCESS stored |
| --- | --- | --- | ---: | ---: | --- |
| `raw_inproc` partition a | in_process | SUCCESS | 16 | 1 | yes |
| `raw_multi` partition b | multiprocess (default) | SUCCESS | 18 | 2 | yes |
| `summary_inproc` | in_process | SUCCESS | 21 | 1 | yes |
| `summary_multi` | multiprocess (default) | SUCCESS | 23 | 2 | yes |

Read back through the fresh instance: `get_run_records`, `all_logs`, `get_run_stats` (1 step
succeeded, 1 materialization per run), `get_asset_keys` = [raw, summary],
`get_materialized_partitions(raw)` = {a, b}, `get_latest_materialization_event(summary)`,
`fetch_materializations(raw)` (2 records with partitions b, a), 4 planned-materialization events.
The same run with `block` ids also succeeded end to end. Nothing broke: no exception from any
storage method in either executor. The read-back cost 100 bucket requests.

## Where Dagster assumes something a bucket backend cannot give

Paths are in the installed `dagster` 1.13.31 package (`python_modules/dagster/dagster/...` in
the source tree at tag 1.13.31).

| place | assumption | effect here |
| --- | --- | --- |
| `_core/executor/multiprocess.py:78`, `:100` | each step worker opens its own instance from the ref and writes its events directly | one run has several writers; ids are assigned before commit, so per-run order by storage id can differ from commit order (experiment 3) |
| `_core/storage/runs/sql_run_storage.py:283` (cursor by `RunsTable.c.id`) and `RunRecord.storage_id` | runs have a dense insertion-ordered integer id | a CAS counter object (`meta/run_counter`); 16 concurrent `add_run` exhausted its 20-attempt retry budget |
| `_core/definitions/declarative_automation/automation_condition_evaluator.py:57`, `_core/execution/asset_backfill.py:1488` | `get_maximum_record_id()` is a high-water mark: every event at or below it is already visible | false for any id-before-commit scheme with concurrent writers; out of scope here (no daemon), but it would matter |
| `_core/event_api.py` `EventLogCursor` storage-id cursors, used by `get_records_for_run` and `watch` | ids increase in commit order | same as above: a live tail can skip late events from another process |
| `_core/storage/runs/sql_run_storage.py:669` `get_run_storage_id` | defined only on `SqlRunStorage`; `_core/telemetry.py:213` guards with `isinstance`, but the upstream suite calls it on any storage | implemented here as a create-once object |
| `_core/instance/instance.py:885`-`886` | `upgrade()` calls `self._schedule_storage.upgrade()` with a `# type: ignore (possible none)` | `dagster instance migrate` would raise `AttributeError` with schedule storage None (not run here) |
| `_core/storage/daemon_cursor.py` with `runs/base.py:37` | `get_cursor_values`/`set_cursor_values` are `@abstractmethod` on a non-ABC mixin, so nothing enforces them; the base bodies return None silently | implemented explicitly |
| upstream tests: `event_log_storage.py:5246`, `:4601`, `:3412`; `run_storage.py:1989` (`test_alembic_stamp`) | dense small event ids; an alembic revision | 3 event log failures under time/runseq; 1 run storage failure under all |
