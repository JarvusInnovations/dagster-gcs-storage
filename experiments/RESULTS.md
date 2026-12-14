# Experiment results

The sections up to "End-to-end smoke" were measured against fake-gcs-server (in-memory backend,
docker, same host) driven through the real `google-cloud-storage` client. The "Real GCS" section
at the end repeats the probe, the suites and experiments 2 and 3 against a real GCS bucket in
us-east4, client in the US northeast, and lists what changed.

## Upstream suite scores

Suites vendored from Dagster 1.13.31 (`tests/upstream/`). Cells are passed / failed / skipped.
A test that errors in setup counts as failed. The schedule storage suite was added with schedule
storage (empty cells before that).

| date | stage | TestRunStorage (53 items) | TestEventLogStorage (150 items, 141 test functions) | TestScheduleStorage (37 items) |
| --- | --- | --- | --- | --- |
| 2026-12-04 | baseline (exp 1 skeleton, all methods stubbed) | 1 / 46 / 6 | 4 / 125 / 21 |
| 2026-12-04 | after exp 2 (run storage) | 32 / 16 / 5 | 4 / 125 / 21 |
| 2026-12-04 | after exp 3 (event log, time ids default) | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | after exp 3, EVENT_ID_SCHEME=block | 40 / 8 / 5 | 105 / 21 / 24 |
| 2026-12-04 | after exp 3, EVENT_ID_SCHEME=runseq | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | real GCS bucket, time ids (default) | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | real GCS bucket, EVENT_ID_SCHEME=block | not run | 105 / 21 / 24 |
| 2026-12-04 | layout v2 (default: generation ids, read_mode buffer) | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | layout v2, READ_MODE=flush | not run | 102 / 24 / 24 |
| 2026-12-04 | layout v1 re-run on the v2 branch | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | real GCS bucket, layout v2 (default) | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | real GCS bucket, layout v2, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | late-segment fix (settle 0.5 s), emulator | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | late-segment fix, emulator, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | late-segment fix, real GCS bucket | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | late-segment fix, real GCS bucket, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | generation claims, emulator | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | generation claims, emulator, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | generation claims, real GCS bucket | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | generation claims, real GCS bucket, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | cursor relist, emulator | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | cursor relist, emulator, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | cursor relist, real GCS bucket | 40 / 8 / 5 | 101 / 25 / 24 |
| 2026-12-04 | cursor relist, real GCS bucket, READ_MODE=flush | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-05 | backfills (PR 1), emulator | 50 / 3 / 0 | 101 / 25 / 24 |
| 2026-12-05 | backfills, emulator, READ_MODE=flush | 50 / 3 / 0 | 102 / 24 / 24 |
| 2026-12-05 | backfills, real GCS bucket | 50 / 3 / 0 | 101 / 25 / 24 |
| 2026-12-05 | backfills, real GCS bucket, READ_MODE=flush | 50 / 3 / 0 | 102 / 24 / 24 |
| 2026-12-05 | schedule storage and heartbeats (PR 2), emulator | 52 / 1 / 0 | 101 / 25 / 24 | 37 / 0 / 0 |
| 2026-12-05 | schedule storage, emulator, READ_MODE=flush | 52 / 1 / 0 | 102 / 24 / 24 | 37 / 0 / 0 |
| 2026-12-05 | schedule storage, real GCS bucket | 52 / 1 / 0 | 101 / 25 / 24 | 37 / 0 / 0 |
| 2026-12-05 | schedule storage, real GCS bucket, READ_MODE=flush | 52 / 1 / 0 | 102 / 24 / 24 | 37 / 0 / 0 |
| 2026-12-05 | asset check reads (PR 3), emulator | 52 / 1 / 0 | 109 / 17 / 24 | 37 / 0 / 0 |
| 2026-12-05 | asset check reads, emulator, READ_MODE=flush | 52 / 1 / 0 | 110 / 16 / 24 | 37 / 0 / 0 |
| 2026-12-05 | asset check reads, real GCS bucket | 52 / 1 / 0 | 109 / 17 / 24 | 37 / 0 / 0 |
| 2026-12-05 | asset check reads, real GCS bucket, READ_MODE=flush | 52 / 1 / 0 | 110 / 16 / 24 | 37 / 0 / 0 |
| 2026-12-05 | status cache and quiet stubs (PR 4), emulator | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-05 | status cache, emulator, READ_MODE=flush | 52 / 1 / 0 | 111 / 16 / 23 | 37 / 0 / 0 |
| 2026-12-05 | status cache, real GCS bucket | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-05 | status cache, real GCS bucket, READ_MODE=flush | 52 / 1 / 0 | 111 / 16 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction (PR 5), emulator | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction, emulator, READ_MODE=flush | 52 / 1 / 0 | 111 / 16 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction, real GCS bucket | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction, real GCS bucket, READ_MODE=flush | 52 / 1 / 0 | 111 / 16 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction, emulator, COMPACT_EAGER=1 | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-05 | compaction, emulator, COMPACT_EAGER=1, READ_MODE=flush | 52 / 1 / 0 | 111 / 16 / 23 | 37 / 0 / 0 |
| 2026-12-13 | dagster 1.13.32 (pyproject range 1.13.31 to 1.13.33), emulator | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
| 2026-12-13 | dagster 1.13.33 (pyproject range 1.13.31 to 1.13.33), emulator | 52 / 1 / 0 | 110 / 17 / 23 | 37 / 0 / 0 |
<!-- scores:end -->

## Emulator check (`experiments/precondition_probe.py`, formerly `emulator_probe.py`)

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

## Real GCS

Everything below ran against a real GCS bucket in us-east4, client in the US northeast, through
the same `google-cloud-storage` client with Application Default Credentials
(`DAGSTER_GCS_TEST_BUCKET` set, `STORAGE_EMULATOR_HOST` unset). Every run wrote under its own key
prefix and deleted it afterwards. The emulator columns are fresh runs of the same scripts on the
same day, so the two sides are directly comparable. The client host was shared and busy (load
average 6 to 16 on 8 cores), which adds noise to every wall-clock number on both sides.

### Precondition probe (`experiments/precondition_probe.py`)

| behaviour | emulator | real GCS |
| --- | --- | --- |
| generation returned on create, get, plain download and list | yes | yes |
| `if_generation_match=0` (create-only) rejects an existing object | 412 | 412 |
| `if_generation_match=<stale>` on upload | 412 | 412 |
| `if_generation_match=<stale>` on GET (download) | **ignored** (200) | 412 |
| `if_generation_match=<stale>` on DELETE | **ignored** (object deleted) | 412, object kept |
| delete of an absent object | 404 | 404 |
| compose, delimiter listing, lexicographic listing, `start_offset` | yes | yes |
| 6 processes x 40 CAS increments on one object end at exactly 240 | yes | yes |
| ... failed attempts retried (412 lost race / 429 rate limited) | 112 / 0 | 207 / 1,384 |
| ... wall time, successful writes per second on the one object | 10.4 s, 23.2/s | 250.7 s, **0.96/s** |
| one process overwriting one object back to back for 20 s | 262.9 writes/s, no 429 | **1.75 writes/s**; first 429 after 10 writes (1.3 s); 120 x 429 |

Real GCS honours every precondition, including the GET and DELETE ones the emulator ignores.
The new fact is the per-object write rate: about one write per second sustained on one object
name, after a burst of about 10. Writes over the limit get HTTP 429 and are not applied. The CAS
counter stayed exact under contention, but most of the 250 s was backoff after 429s.

### Bug found and fixed

- **429 escaped every write path.** `GCSBucketStore.write` passed `retry=None` (so a conditional
  write is never retried blindly), which also meant a 429 propagated as
  `google.api_core.exceptions.TooManyRequests`. The CAS loops only catch `PreconditionFailed`, so
  the 11th quick `add_run` in a row failed on `meta/run_counter`. Fix: retry 429 only, with
  exponential backoff (0.25 s doubling, capped at 8 s, jittered, up to 12 attempts); a 429 is
  never applied, so this is safe for conditional writes. 5xx errors are still not retried. After
  the fix, 30 sequential `add_run` calls took 23.6 s (about 1.3 per second, 10 retried 429s).
  Retried 429s are tallied under `_write_429` in the store's request counter.

No other bug showed up: every suite outcome matched the emulator.

### Upstream suites

`uv run pytest -n 8`, cells are passed / failed / skipped.

| suite | emulator | real GCS | emulator wall | real GCS wall | requests made by the test instances (real) |
| --- | --- | --- | ---: | ---: | ---: |
| TestRunStorage, time ids | 40 / 8 / 5 | 40 / 8 / 5 | 48.6 s for both suites together | 77.6 s | 555 |
| TestEventLogStorage, time ids | 102 / 24 / 24 | 102 / 24 / 24 | (included above) | 225.0 s | 4,713 |
| TestEventLogStorage, block ids | 105 / 21 / 24 | 105 / 21 / 24 | 40.0 s (pytest time) | 225.0 s | 5,003 |

The failing test ids are identical on both targets, for all three runs (diffed name by name), so
no test changed outcome and the failure categories under "Remaining failures" above stand as
they are. The request column counts what each test's `DagsterInstance` sent, not the per-test
prefix cleanup. No test hit a 429 (`_write_429` stayed 0): each test writes under its own prefix,
so no single object gets more than a handful of writes. The two default suites took 303 s on
real GCS against 48.6 s on the emulator (about 6 times), the block event log suite 225 s against
40 s; the slowest single event log tests took 10 to 16 s
(`test_get_materialized_partitions` 16.1 s, `test_asset_wipe` 15.0 s), against well under a
second on the emulator.

### Experiment 2 on real GCS (`experiments/bench_runs.py`)

Median of 5. Runs are now seeded by writing run objects directly (create-only, 16 threads), since
seeding 1,000 runs through `add_run` would serialise on the rate-limited run counter; 5 more runs
are then added through `add_run` to time it, so each listing holds N+5 objects (cold requests =
N+5 reads + 1 list per 1,000 objects).

| runs | call | emulator cold ms | real cold ms | cold requests | emulator warm ms | real warm ms | warm requests (emulator / real) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 10 | `get_runs()` | 163.0 | 921.7 | 16 | 7.8 | 46.1 | 1 / 1 |
| 10 | `get_runs(limit=25)` | 89.7 | 756.8 | 16 | 5.2 | 43.6 | 1 / 1 |
| 10 | `get_runs(job_name, tag)` | 97.1 | 644.4 | 16 | 5.5 | 48.5 | 1 / 1 |
| 10 | `get_run_records()` | 105.5 | 627.3 | 16 | 6.4 | 54.4 | 1 / 1 |
| 10 | `get_runs_count()` | 151.2 | 713.5 | 16 | 11.0 | 46.4 | 1 / 1 |
| 10 | `get_runs(run_ids=[one])` | 36.4 | 284.3 | 1 | 8.8 | 44.7 | 1 / 1 |
| 100 | `get_runs()` | 790.9 | 1571.6 | 106 | 39.7 | 65.0 | 1 / 1 |
| 100 | `get_runs(limit=25)` | 1033.3 | 1743.9 | 106 | 19.7 | 68.6 | 1 / 1 |
| 100 | `get_runs(job_name, tag)` | 779.3 | 1425.2 | 106 | 15.5 | 87.3 | 1 / 1 |
| 100 | `get_run_records()` | 540.4 | 1315.1 | 106 | 13.4 | 62.6 | 1 / 1 |
| 100 | `get_runs_count()` | 683.8 | 1395.2 | 106 | 12.8 | 69.5 | 1 / 1 |
| 100 | `get_runs(run_ids=[one])` | 16.3 | 375.0 | 1 | 4.3 | 47.6 | 1 / 1 |
| 1000 | `get_runs()` | 5282.3 | 6192.6 | 1006 / 1007 | 97.1 | 194.4 | 1 / 2 |
| 1000 | `get_runs(limit=25)` | 5131.0 | 5110.3 | 1006 / 1007 | 162.0 | 189.3 | 1 / 2 |
| 1000 | `get_runs(job_name, tag)` | 6617.7 | 4826.2 | 1006 / 1007 | 112.9 | 192.4 | 1 / 2 |
| 1000 | `get_run_records()` | 6507.1 | 5151.5 | 1006 / 1007 | 143.5 | 189.7 | 1 / 2 |
| 1000 | `get_runs_count()` | 5752.1 | 4817.3 | 1006 / 1007 | 92.2 | 179.6 | 1 / 2 |
| 1000 | `get_runs(run_ids=[one])` | 9.1 | 250.3 | 1 | 4.0 | 37.2 | 1 / 1 |

| runs | `add_run` median ms (of 5), emulator | real GCS | real max ms | requests |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 17.0 | 233.8 | 635.7 | 3 |
| 100 | 37.3 | 232.9 | 451.8 | 3 |
| 1000 | 40.7 | 250.8 | 873.2 | 3 |

Reading it:

- **A cold process pays about 0.2 to 0.3 s before its first useful byte** (one point read cold:
  250 to 375 ms, against 37 ms median for a GET on a warm connection): credential token fetch and
  TLS setup. That fixed cost dominates at 10 and 100 runs.
- **At 1,000 runs, cold reads cost the same on real GCS as on the emulator (about 5 to 6 s).**
  The per-run GETs do dominate, but they are bound by client CPU, not by GCS latency.
- **Warm reads are listing-only** on both targets: 40 to 90 ms at 10 to 100 runs, about 190 ms at
  1,000 runs, where real GCS pages the listing (2 requests; the emulator returns one page).
- **`add_run` is about 0.23 s** (3 requests: read counter, CAS counter, create the run object). The
  run counter caps sustained run creation at about one per second (see the probe).

#### Tried: more parallel GETs (not kept)

Cold `get_runs()` and `get_run_records()` at 1,000 runs, real GCS, after sizing the requests
connection pool to the thread count (requests keeps 10 connections per host by default, fewer
than the 16 reader threads):

| reader threads | HTTP pool | `get_runs()` ms | `get_run_records()` ms |
| ---: | --- | ---: | ---: |
| 16 | default (10) | 6192.6 | 5151.5 |
| 16 | 16 | 6261.4 | 6817.8 |
| 32 | 32 | 7140.4 | 6171.9 |
| 64 | 64 | 9671.2 | 6349.1 |

No win, so the change was dropped (the thread count stays configurable through
`BucketStore.set_read_workers`, which the bench uses as `READ_WORKERS`). A direct measurement
says why: reading the 1,000 run objects (no parsing) took 4.5 to 5.2 s of wall time with 5.3 to
5.5 s of CPU time at 16 threads; at 64 threads, 4.8 s wall and 8.1 s CPU; at 8 threads, 6.3 to
7.8 s wall. Bare `requests` GETs through the same session, skipping the library's media layer,
still took 3.7 s wall and 4.4 s CPU. Parsing all 1,000 bodies took 0.25 s. So each GET costs
about 4.5 ms of Python CPU in the HTTP and TLS stack, the GIL serialises it, and threads beyond
about 16 add contention instead of throughput. The lever that would help is fewer GETs, not
faster ones: for example, copying the indexed columns (status, job name, tags, timestamps,
storage id) into each run object's custom metadata, which the listing returns, so that filters,
counts and `limit` only fetch the bodies they return. Not tried here.

### Experiment 3 on real GCS (`experiments/stress_event_ids.py`)

6 writer processes x 60 `store_event` calls (360 events), `WRITE_ATTEMPTS=5` (the storage's
default retry). Events/s is events stored divided by the slowest writer's elapsed time.

| scheme | scenario | target | stored / attempted | id collisions (rejected + duplicate) | out-of-order global | out-of-order within run | cursor skips global | cursor skips per run | requests per event | events/s |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| block(N=100) | same_run | emulator | 360 / 360 | 0 (0 + 0) | 225 | 225 | 221 | 221 | 1.03 | 305.5 |
| block(N=100) | same_run | real GCS | 360 / 360 | 0 (0 + 0) | 268 | 268 | 268 | 268 | 1.03 | 54.5 |
| block(N=100) | different_runs | emulator | 360 / 360 | 0 (0 + 0) | 216 | 0 | 210 | 0 | 1.03 | 322.6 |
| block(N=100) | different_runs | real GCS | 360 / 360 | 0 (0 + 0) | 280 | 0 | 280 | 0 | 1.04 | 55.3 |
| block(N=1) | same_run | emulator | 360 / 360 | 0 (0 + 0) | 8 | 8 | 1 | 1 | 5.15 | 91.5 |
| block(N=1) | same_run | real GCS | 360 / 360 | 0 (0 + 0) | 0 | 0 | 0 | 0 | 9.15 | **0.9** |
| block(N=1) | different_runs | emulator | 360 / 360 | 0 (0 + 0) | 8 | 0 | 0 | 0 | 5.48 | 79.8 |
| block(N=1) | different_runs | real GCS | 360 / 360 | 0 (0 + 0) | 0 | 0 | 0 | 0 | 8.83 | **0.9** |
| time | same_run | emulator | 360 / 360 | 0 (0 + 0) | 70 | 70 | 6 | 6 | 1.00 | 309.9 |
| time | same_run | real GCS | 360 / 360 | 0 (0 + 0) | 84 | 84 | 8 | 8 | 1.00 | 58.8 |
| time | different_runs | emulator | 360 / 360 | 0 (0 + 0) | 61 | 0 | 1 | 0 | 1.00 | 296.0 |
| time | different_runs | real GCS | 360 / 360 | 0 (0 + 0) | 68 | 0 | 12 | 0 | 1.00 | 54.4 |
| runseq | same_run | emulator | 337 / 360 | 126 (126 + 0) | 0 | 0 | 0 | 0 | 4.32 | 50.1 |
| runseq | same_run | real GCS | 308 / 360 | 275 (275 + 0) | 0 | 0 | 0 | 0 | 5.20 | 12.0 |
| runseq | different_runs | emulator | 360 / 360 | 0 (0 + 0) | 219 | 0 | 214 | 0 | 1.03 | 344.4 |
| runseq | different_runs | real GCS | 360 / 360 | 0 (0 + 0) | 283 | 0 | 281 | 0 | 1.03 | 60.7 |

- **block(N=1) collapses on real GCS: 0.9 events per second** for all 6 writers together, about
  6.5 minutes for 360 events, with 1,102 and 1,074 retried 429s on the counter object
  (`meta/event_id_counter`) and 9 requests per event. No event was lost and order was perfect,
  but a Dagster run emits tens of events per step, so this scheme is unusable on GCS. It is not
  the default and is not exposed as a config value (`block` uses N=100).
- **block(N=100) is unaffected by the limit**: one counter write per 100 events per process is
  far below one per second. Its reordering is the same as on the emulator.
- **time** stays at 1.00 requests per event with no shared object. Its per-run cursor skips in
  the multiprocess shape stayed small (8 of 360). Note that the reader on real GCS completes
  fewer listings (about 300 to 450 per case, against 1,100 to 1,900 in the first emulator run),
  so the cursor-skip counts depend on how often the reader looks, not only on the scheme.
- **runseq same_run** still breaks: 52 of 360 events lost even with 5 attempts.
- Every scheme without a counter object reached about 55 to 60 events per second per 6 writers,
  limited by write latency (each process writes sequentially, about 100 ms per event).

### End-to-end smoke on real GCS (`examples/two_assets/smoke.py`)

Now with dagster-gcp's `GCSPickleIOManager` writing asset outputs into the same bucket (under
`<prefix>/io/`), `NoOpComputeLogManager` for compute logs, and every GCS request of each job
counted across the job process and its step workers (`_reqcount/sitecustomize.py`). Time id
scheme. Wall time is the whole `dagster job execute` process; importing `dagster` alone takes
about 2 s on this host and `dagster` plus `dagster_gcp.gcs` 4.3 to 5 s, per process.

| job | executor | result | emulator wall s | real GCS wall s | bucket requests (emulator / real) |
| --- | --- | --- | ---: | ---: | --- |
| `raw_inproc` partition a | in_process | SUCCESS | 6.1 | 12.3 | 39 / 39 |
| `raw_multi` partition b | multiprocess | SUCCESS | 14.1 | 18.3 | 41 / 40 |
| `summary_inproc` | in_process | SUCCESS | 5.9 | 12.2 | 84 / 83 |
| `summary_multi` | multiprocess | SUCCESS | 11.9 | 18.7 | 112 / 112 |

(An earlier real run under heavier host load took 23.0 / 38.8 / 23.2 / 44.7 s with the same
request counts; a real run with `block` ids took 21.3 / 29.9 / 17.7 / 27.1 s, 40 / 44 / 85 / 116
requests, and again had 1 timestamp inversion in each multiprocess run.)

Read-back through a fresh instance gave the same results as on the emulator: 4 runs SUCCESS
with 16 / 18 / 21 / 23 events, 2 processes in each multiprocess run, materialized partitions of
`raw` = {a, b}, 4 planned-materialization events, 100 bucket requests for the read-back. The
bucket held 94 objects per smoke run, 3 of them IO manager outputs (`io/raw/a`, `io/raw/b`,
`io/summary`).

**Local disk:** `$DAGSTER_HOME` held nothing but `dagster.yaml` after all four jobs and the
read-back, on both targets. A search for files modified during the run under `/tmp`,
`/var/tmp`, `~/.dagster` and the repository found nothing from these runs (only files of
unrelated processes on the shared host). The only local writes are the temporary
`DAGSTER_HOME` with its `dagster.yaml` and the request-count logs, both deleted by the script.

### What real GCS changed

- **Per-object write rate limit (about 1 write per second after a burst of about 10, HTTP 429).**
  The emulator does not model it. It exposed the 429 bug above, caps `add_run` at about one run
  per second through `meta/run_counter`, and makes block(N=1) ids unusable (0.9 events/s). Every
  design that funnels writes through one object is capped at that rate.
- **Preconditions on GET and DELETE are enforced** (the emulator ignores them). Nothing here
  depends on them yet, but conditional deletes are now an option on GCS.
- **Suite outcomes did not change** (identical failing tests for time and block ids); the suites
  ran about 5 to 6 times slower (303 s against 48.6 s for the two default suites).
- **Latency is per request, 37 ms median warm and 0.25 to 0.3 s for a cold process's first
  request.** Small cold reads went from about 0.1 s to 0.6 to 0.9 s; event writes from about
  300 to about 55 to 60 events per second for 6 writers.
- **Cold reads of 1,000 runs did not get slower** (5 to 6 s on both): they are bound by client
  CPU per GET, and more threads or a bigger connection pool did not help.
- **Listings page at 1,000 objects**, so a warm listing of 1,000+ runs costs 2 requests.

## Layout v2

Layout v2 is the default from this section on (`layout: v2`; `layout: v1` keeps everything
above). The emulator is fake-gcs-server as above; "real GCS" is a real GCS bucket in us-east4,
client in the US northeast, on a shared host (load average 5 to 24 on 8 cores during these runs,
so wall-clock numbers are noisy on both targets). Every script writes under its own key prefix and
deletes it when it ends.

### What changed and why

- **Events are buffered and written as JSONL segments.** Each process keeps a buffer and writes
  one new immutable object per run per flush: at 50 events, when the oldest buffered event is 2 s
  old (a background thread checks), and at once for run status changes, step terminal events
  (success, failure, skipped, up for retry), asset materializations, observations and failed
  materializations, events with no run, `dispose()`, interpreter exit and SIGTERM. An immediate
  event takes everything buffered before it along, so order within a process is kept. Why: one
  object per event meant one request per event (13 events/s for one writer on real GCS) and
  hundreds of GETs to read a run back.
- **Event ids come from the segment's generation.** `storage_id = generation * 1000 + line`
  (details below). Why: an id assigned by the server at commit cannot be reordered by client
  clocks or by a slow writer holding an id it took earlier, which is what made the `time` and
  `block` schemes skip events (experiment 3).
- **Runs live under date paths with their indexed columns in object metadata**, and a create-only
  `by-id/<run_id>` pointer per run. The pointer's generation is the run's `storage_id`, so
  `meta/run_counter` is gone. Why: the counter capped `add_run` at about one per second on real
  GCS, and every cold run query read every run body because order and filters lived inside the
  bodies. Listings now return status, job, tags, timestamps and storage id; only the returned
  runs' bodies are read.
- **A latest document per asset key** (`assets/latest/<key>`) holds the latest materialization,
  observation, planned and failed materialization, overall and per partition. Why: every asset
  lookup used to scan the whole event history.
- **Two UI-facing stubs now return empty results** (`get_backfills`, `get_backfills_count`,
  `get_concurrency_keys`): the webserver's runs feed and deployment page failed outright on them
  (experiment G).

### Event id encoding and its limits

`storage_id = generation(segment) * 1000 + line`, with `line` the event's 0-based position in the
segment. Ids sort by segment generation, then by line.

- A segment holds at most 1,000 events; a longer flush is split into several segments.
- Ids are unique: two segments that commit in the same microsecond get the same generation (about
  1 segment in 1,900 at 500 writes/s), and each generation is claimed by one of them; the other is
  written again (see "Generation claims").
- The id fits a signed 64-bit integer while the generation is below 9.22e15. GCS generations are
  today microsecond timestamps (about 1.8e15; the emulator does the same), which reach 9.22e15 in
  the year 2262.
- Events buffered and not yet written have no generation. Inside the writing process, reads include
  them with provisional ids from `2**62` up, above every real id until generations pass 4.6e15
  (year 2116). Any read that takes a storage-id cursor first writes the buffer and maps a
  provisional cursor to the real id. Provisional ids are not stable: the same event reads back
  with its real id after the flush. `read_mode: flush` writes the buffer before any read in the
  writing process instead, so ids are always final.
- `event_id_scheme: time` and `block` still work in v2 (the id is written on each line); `runseq`
  does not (run ordinals are now generations, too large to shift).
- `store_event` returns `None` in Dagster's interface (`_core/storage/event_log/base.py:435`), and
  no caller reads an id back from it, so nothing needs the id at store time.

### A. Generation ordering (`experiments/generation_order.py`)

6 spawned writer processes store events through `GCSEventLogStorageV2` at the same time; each
flush is one segment (one object, distinct names). FLUSH=5 is 150 events per writer in 30 segments
each; FLUSH=1 is 100 events per writer, one segment each. same_run: all writers append to one run
(the multiprocess executor's shape); different_runs: one run per writer. A reader in the parent
lists the events prefix in a loop. "Happens-before pairs" are pairs of segment writes where one
write returned before the other started; an order violation is such a pair where the earlier
write got the higher generation. A late segment first appeared in a listing after the reader had
already seen a higher generation: a reader tailing "after cursor N" would never return it.
"gen - write start/end" is the generation minus the writer's wall clock (median, ms).

| target | FLUSH | scenario | segments | generation collisions | happens-before pairs | order violations | late segments global / per run | reader polls | gen inside the write's time window | gen - write start ms | gen - write end ms | events/s (6 writers) | requests/event |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| emulator | 5 | same_run | 180 | 0 | 15,787 | 0 | 0 / 0 | 1,548 | 180/180 | 9.0 | -2.6 | 1,435 | 0.207 |
| emulator | 5 | different_runs | 180 | 0 | 15,948 | 0 | 0 / 0 | 1,623 | 180/180 | 10.7 | -2.8 | 1,243 | 0.207 |
| emulator | 1 | same_run | 600 | 0 | 178,394 | 0 | 0 / 0 | 1,217 | 600/600 | 9.2 | -4.0 | 305 | 1.010 |
| emulator | 1 | different_runs | 600 | 0 | 178,555 | 0 | 0 / 0 | 1,538 | 600/600 | 8.4 | -3.7 | 350 | 1.010 |
| real GCS | 5 | same_run | 180 | 0 | 15,249 | 0 | 0 / 0 | 239 | 180/180 | 68.9 | -15.4 | 256 | 0.207 |
| real GCS | 5 | different_runs | 180 | 0 | 15,303 | 0 | 0 / 0 | 276 | 180/180 | 63.1 | -15.2 | 286 | 0.207 |
| real GCS | 1 | same_run | 600 | 0 | 176,870 | 0 | **1 / 1** | 294 | 600/600 | 59.9 | -15.0 | 70 | 1.010 |
| real GCS | 1 | different_runs | 600 | 0 | 176,815 | 0 | 0 / 0 | 260 | 600/600 | 54.1 | -14.9 | 73 | 1.010 |
| real GCS (repeat 1) | 1 | same_run | 600 | 0 | 176,944 | 0 | 0 / 0 | 272 | 600/600 | 57.9 | -13.6 | 69 | 1.010 |
| real GCS (repeat 1) | 1 | different_runs | 600 | 0 | 176,997 | 0 | 0 / 0 | 301 | 600/600 | 54.7 | -13.8 | 74 | 1.010 |
| real GCS (repeat 2) | 1 | same_run | 600 | 0 | 176,879 | 0 | 0 / 0 | 250 | 600/600 | 51.7 | -13.4 | 82 | 1.010 |
| real GCS (repeat 2) | 1 | different_runs | 600 | 0 | 176,955 | 0 | 0 / 0 | 273 | 600/600 | 52.7 | -13.4 | 82 | 1.010 |
| real GCS (repeat 3) | 1 | same_run | 600 | 0 | 176,859 | 0 | 0 / 0 | 294 | 600/600 | 52.2 | -13.7 | 81 | 1.010 |
| real GCS (repeat 3) | 1 | different_runs | 600 | 0 | 176,862 | 0 | 0 / 0 | 286 | 600/600 | 52.2 | -13.8 | 79 | 1.010 |

Requests per event: 0.207 at FLUSH=5 is one segment write per 5 events plus each writer's one
pointer read; 1.010 at FLUSH=1 is one write per event.

What this shows:

- **Emulator.** fake-gcs-server takes the generation from its own microsecond clock while it
  handles the upload (always between the request's start and end, about 3 to 4 ms before the
  response), and in 1,560 concurrently written segments it gave no collision, no order violation
  and no late segment. That is the emulator's behaviour, not a statement about GCS.
- **Real GCS, proven in these runs:** generations were unique across object names (0 collisions
  in 5,160 segments over ten cases), always inside the write's own time window, and consistent
  with real-time order: no pair where one write finished before the other started got the
  reverse order (about 1.45 million such pairs). Generations behave as microsecond commit timestamps,
  taken about 15 ms before the response arrives.
- **Real GCS, disproven:** "a reader paging after cursor N never misses an event" does not hold.
  In the first FLUSH=1 same_run case, 1 of 600 segments showed up in a listing after the reader
  had already listed a segment of the same run with a higher generation. Three repeat runs (3,600
  more segments) and the FLUSH=5 run (360) had none, so it is rare, but it happened. (The first
  run did not yet record how far below the cursor that segment was; the repeats that record it saw
  none.) The measurements fit this explanation: the generation is taken about 15 ms before the
  write returns, so a write still in flight can carry a lower generation than a segment the
  reader has already seen. Only writes that overlap in time are affected, so it needs several
  processes writing at once (the multiprocess executor shape, or a reader tailing while two runs
  write).
- **Still open for real GCS:** whether generations can ever collide across object names (none
  seen here, not documented as impossible; since answered: they do, see "Generation collisions"); the upper bound on how late a segment can appear; and
  whether the generation stays a microsecond timestamp (the encoding only needs it below 9.22e15).

Consequence for the design: a run's storage-id cursor is exact when one process writes the run
(its segments commit one after another), and any reader that re-reads instead of tailing sees
everything; a tail across concurrent writers can skip a segment that
committed within milliseconds of another. Fixed with a settle window and a detector: see "Late
segments" below, which also replaces this table with 21,120 segments read by separate processes.

### B. Read costs (`experiments/bench_v2.py`)

Seeded runs (two job names, a tag `k` with 5 values) and one materialization of one asset per
run. v2 runs are spread 10 per UTC day going back from today, as low-volume pipelines would
produce them. Median of 3 calls; cold is a fresh storage object (new process), warm is the same
object again. "v1" is the old layout measured in the same script run, so the two columns are
comparable (the older tables above are from other days).

| runs | call | cold ms v1 → v2, emulator | cold ms v1 → v2, real GCS | cold requests v1 → v2 (real) | warm ms v1 → v2, real GCS | warm requests v1 → v2 (real) |
| ---: | --- | --- | --- | --- | --- | --- |
| 10 | `get_runs(limit=25)` | 136 → 132 | 545 → 947 | 16 → 19 | 42 → 181 | 1 → 4 |
| 10 | `get_runs()` | 111 → 131 | 742 → 848 | 16 → 16 | 44 → 57 | 1 → 1 |
| 10 | `get_run_records(limit=25)` | 121 → 162 | 670 → 979 | 16 → 19 | 46 → 180 | 1 → 4 |
| 10 | `get_run_records()` | 83 → 95 | 757 → 651 | 16 → 16 | 48 → 49 | 1 → 1 |
| 10 | `get_runs(job_name, tag k=1, limit=25)` | 77 → 30 | 623 → 584 | 16 → 5 | 42 → 190 | 1 → 4 |
| 10 | `get_runs_count()` | 61 → 8 | 750 → 295 | 16 → 1 | 44 → 44 | 1 → 1 |
| 10 | `get_runs(run_ids=[one])` | 8 → 16 | 298 → 339 | 1 → 2 | 41 → 44 | 1 → 1 |
| 10 | `get_latest_materialization_events([asset])` | 65 → 11 | 587 → 316 | 12 → 1 | 90 → 50 | 2 → 1 |
| 10 | `get_asset_records([asset])` | 66 → 16 | 633 → 286 | 13 → 1 | 120 → 41 | 3 → 1 |
| 100 | `get_runs(limit=25)` | 606 → 226 | 1233 → 1012 | 106 → 31 | 71 → 227 | 1 → 6 |
| 100 | `get_runs()` | 476 → 677 | 1302 → 1025 | 106 → 106 | 74 → 77 | 1 → 1 |
| 100 | `get_run_records(limit=25)` | 484 → 189 | 1109 → 926 | 106 → 31 | 64 → 248 | 1 → 6 |
| 100 | `get_run_records()` | 647 → 638 | 1273 → 1041 | 106 → 106 | 65 → 74 | 1 → 1 |
| 100 | `get_runs(job_name, tag k=1, limit=25)` | 585 → 204 | 1121 → 1145 | 106 → 24 | 76 → 595 | 1 → 14 |
| 100 | `get_runs_count()` | 645 → 47 | 1095 → 297 | 106 → 1 | 66 → 72 | 1 → 1 |
| 100 | `get_runs(run_ids=[one])` | 16 → 20 | 275 → 332 | 1 → 2 | 38 → 39 | 1 → 1 |
| 100 | `get_latest_materialization_events([asset])` | 394 → 16 | 1100 → 268 | 102 → 1 | 106 → 36 | 2 → 1 |
| 100 | `get_asset_records([asset])` | 436 → 16 | 1134 → 258 | 103 → 1 | 140 → 38 | 3 → 1 |
| 1000 | `get_runs(limit=25)` | 5295 → 259 | 5871 → 765 | 1007 → 31 | 208 → 298 | 2 → 6 |
| 1000 | `get_runs()` | 4905 → 4632 | 6045 → 5396 | 1007 → 1007 | 258 → 284 | 2 → 2 |
| 1000 | `get_run_records(limit=25)` | 4790 → 155 | 5667 → 902 | 1007 → 31 | 215 → 263 | 2 → 6 |
| 1000 | `get_run_records()` | 5043 → 4113 | 5407 → 5849 | 1007 → 1007 | 198 → 261 | 2 → 2 |
| 1000 | `get_runs(job_name, tag k=1, limit=25)` | 4772 → 310 | 5445 → 2021 | 1007 → 55 | 182 → 1316 | 2 → 30 |
| 1000 | `get_runs_count()` | 4733 → 122 | 5154 → 687 | 1007 → 2 | 208 → 269 | 2 → 2 |
| 1000 | `get_runs(run_ids=[one])` | 12 → 12 | 277 → 405 | 1 → 2 | 36 → 41 | 1 → 1 |
| 1000 | `get_latest_materialization_events([asset])` | 4201 → 8 | 5294 → 277 | 1002 → 1 | 204 → 40 | 2 → 1 |
| 1000 | `get_asset_records([asset])` | 3838 → 11 | 4910 → 276 | 1003 → 1 | 226 → 41 | 3 → 1 |

Reading it:

- **Default-order queries with a limit no longer read every run.** At 1,000 runs on real GCS a
  cold `get_runs(limit=25)` is 31 requests and about 0.8 s against 1,007 requests and 5.9 s
  (v1). The 31 are 3 directory listings (years, months, days), 3 date listings (the page fills
  after two dates, then one more date is read) and 25 bodies.
- **Counts and filters are answered from listing metadata.** `get_runs_count()` is one listing
  (2 requests at 1,000 runs, where GCS pages at 1,000). The filtered query walks back through dates
  until 25 runs match: 55 requests cold at 1,000 runs (2.0 s on real GCS, against 5.4 s).
- **Asset lookups read one object.** `get_latest_materialization_events` and `get_asset_records`
  for one asset are 1 request (about 0.28 s cold, 0.04 s warm on real GCS) at every size, against
  one GET per stored event in v1 (5.3 s cold at 1,000 runs).
- **What got worse.** Warm limited and filtered queries re-list the date directories every call:
  4 to 6 requests warm for `get_runs(limit=25)` (v1: 1 to 2), and 30 for the filtered walk at
  1,000 runs (1.3 s on real GCS against 0.18 s for v1's one cached listing). Single-run lookup is
  2 requests cold (pointer, then run) instead of 1; the pointer is cached after that. Unfiltered,
  unlimited `get_runs()` still reads every body, as it must return them all.

### C. Write costs (`experiments/bench_v2.py`)

`add_run` (median of 5 sequential calls on the seeded prefix):

| runs | layout | emulator median ms | real GCS median ms | real GCS max ms | requests |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | v1 | 12.5 | 197.1 | 447.4 | 3 |
| 10 | v2 | 8.4 | 184.7 | 415.5 | 2 |
| 100 | v1 | 16.4 | 218.2 | 450.5 | 3 |
| 100 | v2 | 11.5 | 141.2 | 417.8 | 2 |
| 1000 | v1 | 53.2 | 190.7 | 464.2 | 3 |
| 1000 | v2 | 36.5 | 130.8 | 335.5 | 2 |

v2 `add_run` is 2 requests (create the `by-id/` pointer, create the run object) instead of 3
(read counter, CAS counter, create the run object), and no request goes to a shared object, so the
1-per-second cap on `meta/run_counter` is gone.

A 500-event run written through the storage by one process: run start, 479 log lines, 18
materializations of one asset spread through the run, step success and run success.

| layout | target | events stored | wall s | events/s | requests | requests/event | segments | latest-document writes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| v1 | emulator | 500 | 3.20 | 156 | 500 | 1.000 | - | - |
| v2 | emulator | 500 | 0.14 | 3526 | 25 | 0.050 | 21 | 2 |
| v1 | real GCS | 500 | 37.86 | 13 | 500 | 1.000 | - | - |
| v2 | real GCS | 500 | 1.97 | 254 | 27 | 0.054 | 21 | 3 |

v2 wrote 21 segments: one at run start, one per materialization (each flushes immediately with
the log lines buffered before it), one for the step success and one for the run success. The 18
materializations of the same asset cost 2 to 3 latest-document writes instead of 18: a key updated
less than 1 s ago by this process waits for the background thread, which folds the queued events
into one compare-and-swap (the end-of-run `dispose()` forces the rest out). On real GCS that is
254 events/s against 13 (v1, one request per event), and 0.054 requests per event against 1.

### D. Crash test (`experiments/crash_test.py`)

A `dagster job execute` process (in-process executor) logs one asset materialization, then 20
log lines, then sleeps; 0.3 s after the last log line (inside `flush_seconds`) the script signals
its process group and reads back from a fresh process. Emulator and real GCS gave the same
result.

| signal | exit | run status after | events stored | the 20 log lines | materialization | latest document vs history | repair needed |
| --- | --- | --- | ---: | --- | --- | --- | --- |
| SIGKILL | -9 | `STARTED`, no end time | 7 (run start, engine and resource events, step start, materialization) | all 20 lost | stored | consistent | the run stays `STARTED` until someone marks it failed (as with any storage and no run monitoring); nothing in the bucket is corrupt |
| SIGTERM | 1, after 1.2 s | `FAILURE`, end time set | 31 | all 20 stored | stored | consistent | none |

- **SIGKILL** loses exactly the buffered events: everything after the last immediate flush. The
  materialization was written at once (with the step start and everything before it), and the
  latest document matched the history. The run record is readable; it just never reaches a final
  status. Up to `flush_seconds` (2 s) of non-critical events can be lost this way, plus up to
  `flush_events` - 1 if they arrived faster.
- **SIGTERM** is handled by Dagster itself during execution: `capture_interrupts` maps SIGTERM to
  the SIGINT handler (`_utils/interrupts.py:18`, via `_replace_interrupt_signal`), so the step
  fails, the run writes `STEP_FAILURE` and `PIPELINE_FAILURE` (both immediate flushes, which take
  the buffered log lines along) and `dispose()` runs. The storage's own SIGTERM hook (flush, then
  die of SIGTERM) only matters in processes where nothing else handles SIGTERM.
- A crash between a segment write and its latest-document update would leave the document behind
  the history; `reindex_assets()` rebuilds every latest document from the segments. That window
  was not hit in these runs.

### E. Upstream suites

`uv run pytest -n 8`, cells are passed / failed / skipped (TestRunStorage 53 items,
TestEventLogStorage 150).

| layout | read mode | target | TestRunStorage | TestEventLogStorage |
| --- | --- | --- | --- | --- |
| v1 (before this work) | - | emulator and real GCS | 40 / 8 / 5 | 102 / 24 / 24 |
| v1 (re-run on this branch) | - | emulator | 40 / 8 / 5 | 102 / 24 / 24 |
| v2 (default) | buffer (default) | emulator | 40 / 8 / 5 | 101 / 25 / 24 |
| v2 | flush | emulator | not run | 102 / 24 / 24 |
| v2 (default) | buffer | real GCS, before the in-flight fix below | 40 / 8 / 5 | 100 / 26 / 24 |
| v2 (default) | buffer | real GCS | 40 / 8 / 5 | 101 / 25 / 24 |
| v2 | flush | real GCS (before the in-flight fix) | 40 / 8 / 5 | 102 / 24 / 24 |

The failing test ids are identical on the emulator and real GCS for every row after the fix
(diffed name by name). The real-GCS suites took about 5 minutes each (`-n 8`).

Changed tests, v2 against v1:

- **Bug found on real GCS and fixed:** `test_get_latest_tags_by_partition[ASSET_OBSERVATION]`
  failed on real GCS only (`:3747`). A coalesced latest-document update taken off the local queue
  was invisible to readers in the same process until its compare-and-swap landed; real GCS writes
  are slow enough for a read to fall into that window. Readers now merge in-flight batches and
  snapshot the queue before reading the object; the test passes on both targets.

- **TestRunStorage: no change.** Same 8 failures (5 backfill and 2 heartbeat stubs, the alembic
  revision). No run storage test needs a dense, counter-based `storage_id`: the pointer generation
  orders runs correctly for every test. The stubbed `get_backfills` now returns `[]`, but the
  backfill tests still fail on `add_backfill`.
- **TestEventLogStorage, `test_event_log_storage_watch`: newly failing in `read_mode: buffer`.**
  The test reads four events (three of them still buffered, so provisional ids), then pages with a
  storage-id cursor, which flushes the buffer, and compares the records it gets with the earlier
  ones: the events now carry their real ids, so the `EventLogRecord`s differ
  (`tests/upstream/event_log_storage.py:609`). It passes with `read_mode: flush`. This is the cost
  of the provisional ids that "include the unflushed buffer in reads" needs.
- **`test_get_latest_asset_partition_materialization_attempts_without_materializations_event_ids`:
  still failing, now earlier.** In buffer mode it fails at `:4571` (a planned event's provisional
  id is compared after a cursor read flushed it, same cause as above); in flush mode it fails where
  it did before, at `:4596`, on `bar_event_id + 1` (dense ids).
- **`test_get_materialized_partitions`, `test_get_maximum_record_id`: still failing, same cause
  as before** (`after_cursor=9999999999` as "after everything" at `:3412`; `index + 10` at
  `:5246`): generation ids are about 1.8e18 and not consecutive.
- Every other failure is a stub, as before (asset checks 11, dynamic partitions 7, data version
  partitions 3).

Tests that the latest documents now serve: 34 upstream test functions (42 items with
parametrization) call a method that v2 answers from the latest documents (`all_asset_keys`,
`has_asset_key`, `get_asset_records`, `get_latest_materialization_events`,
`get_materialized_partitions`, `get_latest_storage_id_by_partition`, `get_latest_tags_by_partition`,
`get_latest_asset_partition_materialization_attempts_without_materializations`,
`get_latest_planned_materialization_info`). Run on their own: 37 passed, 2 failed, 3 skipped; the 2
failures are the dense-id tests above and the 3 skips are capability skips that were skipped
before. All 37 passed in v1 too, by scanning history. Among them: `test_asset_wipe`,
`test_asset_record_run_id_wiped`, `test_last_run_id_updates_on_materialization_planned`,
`test_get_latest_storage_ids_by_partition`, `test_get_latest_tags_by_partition`,
`test_get_latest_data_version_by_partition`,
`test_partitions_methods_on_materialization_planned_event_with_partitions_subset`,
`test_external_asset_event`. Queries with a `before_cursor` (materialized partitions, latest tags)
still scan history: the document only knows the latest event per partition.

### F. Smoke example (`examples/two_assets/smoke.py`, v2, GCS IO manager)

| job | executor | emulator: result, wall s, requests (v1 / v2) | real GCS: result, wall s, requests (v2) |
| --- | --- | --- | --- |
| `raw_inproc` partition a | in_process | SUCCESS, 5.2 / 6.0 s, 39 / 31 | SUCCESS, 9.9 s, 31 |
| `raw_multi` partition b | multiprocess | SUCCESS, 10.8 / 11.0 s, 41 / 33 | SUCCESS, 16.5 s, 33 |
| `summary_inproc` | in_process | SUCCESS, 5.9 / 5.6 s, 83 / 35 | SUCCESS, 10.1 s, 34 |
| `summary_multi` | multiprocess | SUCCESS, 11.8 / 11.1 s, 112 / 37 | SUCCESS, 16.6 s, 37 |

Read-back through a fresh instance on both targets: 4 runs SUCCESS with 16 / 18 / 21 / 23 events
(the same counts as v1), 2 processes in each multiprocess run, no timestamp inversion in
storage-id order, asset keys [raw, summary], materialized partitions of `raw` = {a, b}, 4 planned
events. The read-back cost 45 to 47 requests (v1: 100); the bucket held 43 to 45 objects per smoke
run (v1: 94). The `summary` jobs fell from 83 / 112 requests to 35 / 37 because Dagster's input
version lookups now read the latest document instead of every event.

### G. Read-only webserver (`experiments/webserver_walk.py`)

Seeded with one smoke run (4 runs, 2 assets), then `dagster-webserver --read-only` on a free
localhost port with a temporary `DAGSTER_HOME`, queried through `/graphql` with queries shaped
like the UI pages' (runs list and runs feed, one run with stats, step stats and logs, the asset
catalog, one asset with materializations, partitions and staleness, instance and daemon health).
Latency is the HTTP round trip (first call, then median of 3); requests are bucket requests made
by the webserver process for that query.

| query (UI page) | emulator ms first / median | real GCS ms first / median | bucket requests first / median (real) | failures |
| --- | --- | --- | --- | --- |
| runs list (runsOrError, limit 25) | 37 / 37 | 187 / 191 | 4 / 4 | none |
| runs feed (runsFeedOrError + count) | 47 / 58 | 240 / 240 | 5 / 5 | none |
| run tags (runTagKeysOrError) | 23 / 23 | 48 / 48 | 1 / 1 | none |
| one run (runOrError + stats + stepStats) | 81 / 66 | 329 / 448 | 6 / 6 | none |
| one run logs (logsForRun, first page) | 32 / 38 | 154 / 110 | 2 / 2 | none |
| one run logs (logsForRun, tail after cursor) | 30 / 22 | 95 / 98 | 2 / 2 | none |
| asset catalog (assetsOrError + assetNodes) | 18 / 18 | 77 / 67 | 1 / 1 | none |
| asset catalog latest info (assetsLatestInfo) | 33 / 41 | 179 / 113 | 5 / 4 | none |
| asset records (assetRecordsOrError) | 14 / 14 | 44 / 44 | 1 / 1 | none |
| one asset (assetOrError, materializations) | 143 / 69 | 762 / 499 | 28 / 10 | none |
| one asset (assetNodeOrError, partitions) | 57 / 57 | 366 / 368 | 8 / 8 | none |
| unpartitioned asset node (summary) | 52 / 52 | 313 / 332 | 7 / 7 | none |
| instance concurrency limits (deployment page) | 11 / 11 | 16 / 15 | 0 / 0 | none |
| instance and health | 20 / 20 | 44 / 44 | 0 / 0 | none |

Before the `get_backfills` / `get_concurrency_keys` change, two queries failed outright:
`runsFeedOrError` / `runsFeedCountOrError` (the UI's Runs page) on
`GCSRunStorageV2.get_backfills` (`NotSupportedByGCSStorage`), and `instance.concurrencyLimits` (the
deployment page) on `GCSEventLogStorageV2.get_concurrency_keys`. After it, no query raised and the
webserver logged no traceback. The most expensive page is one asset's event history (28 requests
cold): `assetMaterializations` and `assetEventHistory` still list and read every segment.

### Dagster's assumptions about event ids and visibility (layout v2)

Paths are in the installed `dagster` 1.13.31 package.

| place | what it assumes | v2 |
| --- | --- | --- |
| `_core/storage/event_log/base.py:435`, `_core/instance/methods/event_methods.py:272`-`275` | `store_event` / `store_event_batch` return nothing | the id is not needed at store time |
| `_core/execution/plan/execute_step.py:706`-`711`, `:739`; `_core/execution/context/data_version_cache.py:105`, `:146` | inside a step, the storage id of a materialization stored moments earlier is read back (through `get_asset_records`) and written into the next asset's `dagster/input_event_pointer/...` tag | materializations and observations flush immediately, so the id read back is real; a buffered event's provisional id would have been persisted into tags |
| `_core/execution/plan/plan.py:1229` (`should_skip_step`, used when steps run without a run-level process) | a step sees the upstream step's `STEP_OUTPUT` events, written by another process | the upstream step's terminal event flushes immediately and takes its outputs along, and each step worker flushes on `dispose()` (`_core/executor/multiprocess.py:78`, `with DagsterInstance.from_ref(...)`) |
| `_core/instance/methods/event_methods.py:296`-`299` | after storing a run status event, `handle_run_event` and `get_run_by_id` read the run back | run storage, unbuffered; status events also flush immediately |
| `_core/executor/step_delegating/step_delegating_executor.py:93` | the run worker tails its own run with a storage-id cursor while step workers write | provisional cursors are mapped to real ids after a flush; cursor reads wait out a settle window so a late segment is not skipped (see "Late segments") |
| `_core/definitions/declarative_automation/automation_condition_evaluator.py:57`, `_core/execution/asset_backfill.py:1488` | `get_maximum_record_id()` is a high-water mark | returns the highest settled id (see "Late segments") |
| `_core/event_api.py` `EventLogCursor` (used by `get_records_for_run` and `watch`) | ids increase in commit order | true for generation ids within the precision of experiment A; not for buffered events, which get their id only at flush |

### Design decisions

- **Flush thresholds 50 events / 2 s**: small enough that a hard kill loses at most 2 s of logs,
  large enough that a chatty step costs about one write per 50 lines; segments stay far below the
  1,000-line cap.
- **Events keyed by date, then run** (`events/YYYY/MM/DD/<run_id>/`), with the run's creation date
  from its `by-id/` pointer: a run and its events share one date, so a date prefix can be expired
  as a unit, and a run past midnight is never split. Writers read the pointer once per process per
  run (1 GET); events for a run with no pointer get an `event-runs/<run_id>` date pointer.
- **A `by-id/<run_id>` pointer object** rather than the date in metadata: metadata can only be
  found by listing, the pointer is one GET (cached forever, it never changes), and it doubles as
  the create-only uniqueness check and, through its generation, the run's `storage_id`.
- **Run date = date of the `add_run` call, also for `add_historical_run`**: `storage_id` is
  insertion order, and newest-first early stop needs date order and id order to agree.
- **One extra date after the page is full**: covers a writer clock that disagrees with the server
  near midnight (the date is the writer's, the id the server's).
- **Indexed run columns in custom metadata** (tags only when under 4,000 bytes of JSON, else the
  body is read for tag filters): makes sorting, counting and filtering listing-only.
- **Latest documents coalesced to about one write per second per asset per process** under
  compare-and-swap (412: re-read and merge, up to 30 attempts; 429: the store's backoff). The merge
  keeps the higher storage id per slot and partition, so two runs updating the same asset in either
  order converge on the newest event. Under sustained contention each writer gets about one write
  per second on that object, and coalescing keeps one writer's burst to a few writes. Readers in
  the writing process merge queued updates and buffered events, so they never see the lag; other
  processes can see a document up to about 1 s behind for a burst of materializations of one asset.
- **`read_mode: buffer` by default**, as specified; `read_mode: flush` passes one more upstream test
  and keeps every id final, at the cost of a write before reads in a writing process.
- **SIGTERM hook only when the process has none**: never overrides Dagster's or the
  application's handler.
- **Compaction (item 5) not done** here; built later, see "Compaction" at the end.

## Late segments

Experiment A found a segment that became listable after a higher-generation segment of the same
run had already been listed, so a tail by storage-id cursor would have skipped it. This section
measures why and how late, adds a settle window and a detector, and checks both end to end. All
numbers are real GCS (same bucket region and client as above, shared host, load average 5 to 10
on 8 cores), FLUSH is events per segment.

### Measurement (`experiments/generation_order.py`, reworked)

8 writer processes and 3 separate reader processes, all spawned once and reused. Each batch is a
fresh run (or 8 runs) under a fresh prefix; each writer commits 60 segments while the readers list
the batch's events prefix back to back and record when each listing started and ended and what it
held. 11 batches per case: 5,280 segments per case, 21,120 in all. Per segment the script records
the generation, the writer's clock just before the upload and just after it returned, the Date
header of the write's response, and when it was first listed.

| FLUSH | scenario | segments | collisions | happens-before pairs | order violations | late, global scope (write in flight) | late, per run (in flight) | read-after-write gaps | listings |
| ---: | --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |
| 1 | same_run | 5,280 | 0 | 1,231,747 | 0 | 13 (13) | 13 (13) | 0 | 1,739 |
| 1 | different_runs | 5,280 | 0 | 1,232,080 | 0 | 4 (4) | 0 (0) | 0 | 1,722 |
| 5 | same_run | 5,280 | 0 | 1,232,787 | 0 | 4 (4) | 4 (4) | 0 | 1,738 |
| 5 | different_runs | 5,280 | 0 | 1,231,685 | 0 | 8 (8) | 0 (0) | 0 | 1,701 |

"Late" here is strict and per reader: one listing held a higher-generation segment of the same
scope and not this one, and a later listing held it. The 29 observations are 26 distinct segments
(1 in 812), far more than experiment A's 1 in 5,160 because these readers list about every 100 ms
with three of them. "In flight": the segment's write had not yet returned when the listing that
missed it started. A read-after-write gap would be a listing that started after the write
returned and still missed the segment; there were none in 63,360 segment-reader pairs.

Distributions over all 21,120 segments (ms):

| quantity | p50 | p99 | p99.9 | max |
| --- | ---: | ---: | ---: | ---: |
| write return - generation | 16.2 | 37.8 | 65.7 | 203.1 |
| write duration | 72 to 77 | 111 to 129 | 151 to 216 | 184 to 961 |
| first listed - generation (upper bound, includes the listing's own 33 to 670 ms) | 102 | 342 | 1,007 | 1,801 |

Lateness of the 26 late segments (29 observations), the time from the listing that first held a
higher-generation segment to the listing that first held the late one: 41.6 to 188.5 ms, median
about 81 ms; with this few samples p99 and p99.9 are the maximum, 188.5 ms. How far below the
higher generation they were: 0.0 to 10.4 ms of generation. Return-order lateness (a segment's
write return minus the earliest return of any higher-generation segment of its scope), which
needs no reader: p99 11 to 17 ms, p99.9 35 to 62 ms, max 175 ms.

Clocks: every generation lay inside its own write's window, which bounds the server's clock
minus the host's to [-11.3, +36.7] ms (the host is NTP-synchronised, offset under 1 ms). No Date
header was behind its write's generation (0 of 21,120 below the truncated generation second).

**Cause, confirmed.** GCS takes the generation when the write starts committing, a median 16 ms
(max 203 ms) before the write call returns, and the object becomes listable somewhere in between.
Every one of the 29 late observations was a write still in flight when the listing that missed it
started (it returned 33 to 73 ms after that listing began), and no listing ever missed a segment
whose write had returned before the listing started. So a lower-generation write that is still
committing can become visible after a higher-generation one that finished first. Generation order
itself held: 0 happens-before violations in 4.9 million pairs.

**Is it bounded?** By these measurements, a segment is listable by the time its write returns, so
its lateness is at most (write return - generation): 203 ms worst case in 21,120 writes, 66 ms at
p99.9. Nothing documents an upper bound: a request that stalls server-side between taking its
generation and committing would be later still. A settle window makes a cursor safe against what
was measured, with a margin, not against an arbitrary stall; the detector below is the second line.
A design that needs no bound would stop treating the generation as a cursor: remember the segment
names already returned (what the detector does within one process), or have every tail re-list a
window below its cursor and drop ids it has already returned (Dagster's step-delegating executor
supports this through `default_run_scoped_event_tailer_offset`, not used here).

### Settle window and detector (`event_log_v2.py`)

- **Window.** Every read after a storage-id cursor (`get_records_for_run` with an id cursor,
  ascending; `get_event_records`/`fetch_*` with `after_cursor`; `get_logs_for_all_runs_by_log_id`)
  and `get_maximum_record_id` returns only segments whose generation is at least `settle_seconds`
  below the server's clock at the start of the listing. If the newest segment it would return is
  younger, it sleeps until that one has settled and lists once more, so a read right after a write
  returns everything written before it, just later. Reads without a cursor are unchanged.
- **Default 0.5 s**: 2.5 times the largest (write return - generation) measured (203 ms) and
  7.6 times its p99.9 (66 ms). The bound on the clock lags the server by the listing's duration,
  which widens the effective window further.
- **Clock.** The window is measured against a lower bound on the server's clock, never the host's
  wall clock: `bucket.ServerClock` keeps `max(sample - monotonic())` over the Date header of every
  response (truncated to the second, so never ahead), the generation of every object written and
  the newest generation in every listing page. Both clocks advance at the same rate, so the bound
  holds at any moment and a skewed or stepped host clock cannot make a segment look older. A
  generation more than 3 s ahead of the Date-header bound is not used.
- **Own writes wait too.** A segment this process just wrote can have a higher generation than
  another process's segment that is still committing; returning it at once would let the cursor
  pass the other one. So it waits like any other.
- **Detector.** Per run, and once for global reads, the process keeps the names of the segments it
  has listed and the highest storage id it has handed out or been given as a cursor. A segment
  that first appears with ids at or below that is logged as a warning and counted
  (`late_segments_detected`). With `late_segments: deliver` (the default) its events are appended,
  once, to the next `get_records_for_run` tail of that run in this process whose cursor has passed
  them; the returned cursor stays the highest in-order id. Why deliver: the run tail is how the
  step-delegating executor and `watch` learn that a step finished, and a lost step success leaves
  a run waiting; an event delivered out of id order is a smaller harm than one never delivered.
  Global cursor reads only log: their consumers (sensors, automation) keep one cursor per query
  and an out-of-order record would be counted against the wrong one. Segments this process wrote
  are never reported late to it (a cursor above them came from its own, possibly provisional, ids).

### End to end (`experiments/cursor_tail.py`)

8 writer processes write a fresh run per batch (same_run) or 8 fresh runs (different_runs), one
event per segment, while 3 separate tail processes read by storage-id cursor from -1 every 0.1 s:
same_run with `get_records_for_run(run_id, cursor)`, different_runs with
`get_logs_for_all_runs_by_log_id(after_cursor)`. After the writers finish the tails keep going for
the window plus 3 s, then a fresh process lists the batch and each tail's ids are checked against
it. 21 batches per scenario: 20,160 segments per configuration.

| settle s | scenario | segments | events x tails | returned in order | returned late (detector) | never returned | late segments detected | tail latency ms p50 / p99 / max | settle waits (mean) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 0 | same_run | 10,080 | 30,240 | 30,239 | 1 | 0 | 1 | 2,190 / 6,687 / 8,765 | - |
| 0 | different_runs | 10,080 | 30,240 | 30,239 | 0 | **1** | 1 | 2,304 / 6,448 / 8,039 | - |
| 0.5 | same_run | 10,080 | 30,240 | 30,240 | 0 | 0 | 0 | 3,073 / 5,421 / 6,196 | 173 (0.76 s) |
| 0.5 | different_runs | 10,079 | 30,237 | 30,237 | 0 | 0 | 0 | 2,882 / 5,176 / 6,012 | 183 (0.71 s) |

- **Without the window** two tails skipped an event each in 60,480 deliveries: the run tail got its
  event late from the detector (with the warning), the global tail lost it (warning logged, not
  delivered). These tails are slow (each poll lists and reads every new segment, about 2 s per
  read on this host), so they gave the race fewer chances than the readers above.
- **With the window** no tail missed an event and no detector fired.
- **Tail latency** (event received by a tail minus its segment's write return) is dominated by the
  tails' own read cost here; the window added about 0.6 to 0.9 s at p50, close to its mean wait
  (0.71 to 0.76 s: the window plus the listing time the clock bound lags by). The p99 and max fell,
  within the noise of a loaded host.
- One different_runs batch with the window ended with 479 distinct ids for 480 one-event segments
  that were all written without error. Two segments had the same generation: that version of the
  script keyed writes and ids by generation, and a failed write would have stopped the batch, so
  nothing else lowers both counts by one. The batch was gone before it could be examined, but the
  next section reproduces the collision 63 times. The script now counts collisions by segment name.

### Costs

Upstream suites, `uv run pytest -n 8` (cells passed / failed / skipped; TestRunStorage,
TestEventLogStorage):

| read mode | target | before | with the fix | wall time with the fix |
| --- | --- | --- | --- | --- |
| buffer | emulator | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 69 s (56 s before) |
| flush | emulator | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 83 s |
| buffer | real GCS | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 272 s |
| flush | real GCS | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 336 s |

The failing test ids are the same as before, name by name, in all four. No test changed: tests
that write and then read after a cursor still see every event, because a cursor read waits for
the segments it would return instead of leaving them out; they only take up to about 0.5 s longer
per such read. A first version flagged this process's own just-flushed segment as late when a
provisional cursor was mapped to it (`test_event_log_storage_storage_id_pagination` returned the
event twice); own segments are now never reported late to their writer.

Smoke example (`examples/two_assets/smoke.py`, v2, GCS IO manager), with the fix:

| job | executor | emulator: result, wall s, requests | real GCS: result, wall s, requests |
| --- | --- | --- | --- |
| `raw_inproc` partition a | in_process | SUCCESS, 39.0, 31 | SUCCESS, 10.6, 30 |
| `raw_multi` partition b | multiprocess | SUCCESS, 47.3, 33 | SUCCESS, 17.3, 34 |
| `summary_inproc` | in_process | SUCCESS, 16.5, 35 | SUCCESS, 9.6, 34 |
| `summary_multi` | multiprocess | SUCCESS, 38.0, 38 | SUCCESS, 16.3, 37 |

Read-back on both: 4 runs SUCCESS with 16 / 18 / 21 / 23 events, 2 processes in each multiprocess
run, no timestamp inversion, 47 requests, no late-segment warning. The emulator wall times were
taken while the real-GCS suites ran on the same host and are not comparable; the real-GCS times
match the earlier run (9.9 / 16.5 / 10.1 / 16.6 s).

## Generation collisions (`experiments/generation_collisions.py`)

The 479 of 480 above asked whether two segments can get the same generation. Real GCS, one run of
the script: 12 writer processes with 4 threads each (48 concurrent writers) create segment objects
exactly as `_write_segment` does (create-only upload of a one-line JSONL body with the `dgs`
metadata, under `events/<date>/<run>/<writer>-<seq>.jsonl`), 60,000 into one run directory
(same_run) and 60,000 into one run directory per process (different_runs), about 450 to 510
writes per second. Every object's name, generation, metageneration, size, process, thread and
write start and return were recorded; nothing was deleted until the analysis was done, and a full
listing of the prefix was compared against the writers' records.

| scenario | segments | generations shared by 2 names | within one run directory | across runs | same process (other thread) | expected if commits were spread uniformly |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| same_run | 60,000 | 32 | 32 | 0 | 2 | 15.5 |
| different_runs | 60,000 | 31 | 2 | 29 | 2 | 16.6 |
| all | 120,000 | 63 | 34 | 29 | 4 | |

- **Confirmed: generations collide.** 120,000 distinct object names carried 119,937 distinct
  generations. The listing agreed with the writers' records object for object (none missing, no
  generation different). Every collision was a pair, never three; all 63 pairs were writes that
  overlapped in time, each generation inside both writes' windows, returning within 26 ms of each
  other. Every metageneration was 1: these are first versions of new objects, not overwrites.
- Example (same_run): two segments of one run written by two processes, 212 bytes each,
  metageneration 1, both generation 1796432402577013. One write ran from 1796432402.409 to
  .638 s (host clock), the other from .471 to .633 s, so they overlapped by 162 ms and the
  generation lies inside both.
- **The events really get the same storage id.** Read through `GCSEventLogStorageV2` (listing and
  `_seg_bounds`, the code that assigns ids), all 34 within-run pairs gave both segments the same
  ids. Within a run, `get_records_for_run` then returns two events with one id, a cursor at that
  id skips the second, and anything keyed by id (`get_logs_for_all_runs_by_log_id` returns a dict)
  keeps one. Across runs (29 pairs) per-run reads are unaffected but global reads by id are.
- **Rate.** About 1 segment in 1,900 at 450 to 510 writes per second from 48 writers, roughly
  twice what uniformly spread commit times would give (writes from many threads bunch). It falls
  with the write rate and the number of concurrent writers: the earlier runs at 70 to 100 writes
  per second from 6 to 8 processes saw 1 collision in about 66,000 segments (the 479 of 480).
  Writes from one process are serialised by the storage's flush lock, so a collision needs two
  processes (or two storage objects) writing at the same moment.

**Proposal (built since: see "Generation claims" below): claim each generation with a create-only marker.** After a segment write
returns generation `g`, the writer creates `gens/<g>` with `if_generation_match=0` and the segment
name as its body. If that succeeds (all but about 1 in 1,900 at this rate) nothing else happens.
If it fails with 412, another segment holds `g`: the writer writes the same body again under a new
name (a new generation), then deletes its losing segment, all before `flush()` returns. Readers
already have every generation in their listing; when two listed segments share one, they read the
marker and ignore the segment it does not name. Cost: one extra create-only request per segment
(requests per event 1.0 to 2.0 at one event per segment, 0.054 to about 0.096 for the 500-event
run of experiment C), about one write latency more per flush (median 70 ms on real GCS), one GET
per collision on reads, and one marker object per segment, deleted by the writer once the settle
window has passed (another request) or by a lifecycle rule on `gens/` (a bucket setting). A writer
killed between losing a claim and rewriting leaves a segment readers ignore, so up to one segment
of events is lost, the same class of loss as a hard kill with a full buffer. Cheaper changes do
not remove the collision: spending id bits on a hash of the name only makes it rarer (the id has
room for about 5,100 values per generation, of which 1,000 are lines), and breaking ties by name
at read time cannot give global ids, because a reader of one run never lists the other run's
segment.

## Generation claims (`event_log_v2.py`, `experiments/claimed_ids.py`)

The proposal above, built, with one change to the reader rule (below). Real GCS numbers are the
same bucket and client host as before (shared, load average 13 to 60 on 8 cores during these runs).

### What was built

- **Writer.** After a segment write returns generation `g`, the writer creates `gens/<g>` (19
  zero-padded digits, so markers list in generation order) create-only, with the segment's key as
  body and as metadata `dgs = {"seg": <key>}` (so a listing of markers names the owners without a
  GET). On 412 the writer has lost: it writes the same body again under a new name, with metadata
  `re` naming the segment it replaces, claims that, and only then deletes the loser. It loops until
  a claim succeeds (at most 20 times). `flush()` returns only after that. A claim whose outcome is
  unknown (5xx, timeout) is settled by reading the marker. If the write path fails, the segments it
  wrote are deleted before the error is raised and the events go back to the buffer, as before.
- **Readers.** A segment is used only when it owns its generation. In the order the reader tries:
  (1) its owner is already known in this process (segments it wrote, or decided earlier; both
  are final); (2) the listing covers every segment (global reads list all of `events/`), its
  generation appears once in that listing, and it is at least the settle window old against the
  server clock at the start of the listing; (3) one listing of the markers for the generation range
  of the undecided segments: the marker names it (use it), names another segment (ignore it), or
  does not exist. No marker and younger than 30 s (`CLAIM_DEADLINE_SECONDS`): pending, a writer is
  between write and claim. Cursor reads then wait (polling every 0.1 s, up to 2 s) and list again,
  and if it is still pending return only segments below it, so no cursor passes it; reads without a
  cursor leave it out, as if not yet written (its `flush()` has not returned). No marker and older
  than that: read as it is (its writer died between the write and the claim, or it predates
  markers).
- **Repair.** `repair_unclaimed(min_age_seconds=3600)` (not called automatically; compaction, built
  later, repairs the runs it compacts): for every segment older than the age, claim it if it has no marker; if another segment
  owns its generation, delete it when a listed segment replaces it (`re`), otherwise write it again
  under a new name in the same run directory, claim that and delete it.
- **Markers are not deleted.** One object of about 100 bytes per segment, `gens/` grows with the
  event log (for the 500-event run of experiment C: 21 segments, 21 markers). Compaction, or a
  lifecycle rule on `gens/`, will remove them, but only for generations `repair_unclaimed` has
  already passed over: without its marker, a leftover losing segment would be read again.

### Why the proposal's reader rule was not enough, and the argument for the one built

The proposal said a segment whose generation is unique in the reader's listing needs no marker
read. That holds only when the listing covers every segment that could share the generation. A
run read lists one run directory; the rival segment of a cross-run collision (29 of the 63 pairs
measured) is in another run's directory and invisible to it. If that rival claims first, the
reader has handed out ids from a segment that then loses, is written again under new ids and
deleted; if the loser's writer died, the run read keeps returning events whose ids belong to
another run's events. So run reads (and reads of runless events, which filter a listing) always
learn the owner from the marker listing; only complete listings use the uniqueness shortcut.

Why the shortcut is safe for a complete listing: segments share a generation only when they
committed at the same instant. The settle window already rests on the measurement that a segment
is listable no later than `settle_seconds` (0.5 s; largest gap measured 203 ms) after its
generation. A listing that starts at least that long after `g` (measured against the lower bound
on the server clock) therefore holds every segment with generation `g`. If it holds one, no other
exists or can appear (later commits get later generations), so the claim of `g` cannot be lost.
This is the same assumption as the window itself, not a new one; with `settle_seconds: 0` the
shortcut still uses 0.5 s.

Why a reader never hands out an id from a segment that could still lose: it uses a segment only
when (a) the marker names it (the claim is decided and markers are never rewritten), (b) the
shortcut above shows no rival exists, or (c) no marker exists 30 s after the generation. Case (c)
can be wrong only if two segments share the generation, neither writer has claimed within 30 s of
its write and one of them later claims: two writers stalled between write and claim at once, on a
collision that happens to about 1 segment in 1,900 at 500 writes/s. That is the one residual case;
`repair_unclaimed` settles it afterwards, but a reader may already have handed out the ids.

The settle window did not need to change: rule (a) waits for the claim itself rather than for
time, and rule (b) uses the window that cursor reads already wait out.

### Run ids and other generation-derived ids (item 7)

- **Run storage ids** are the generation of the run's `by-id/<run_id>` pointer, so two runs created
  in the same microsecond share one. The mechanism is the same (any two object names, any
  directory: 29 of the 63 measured pairs were in different directories), so it is possible, at a
  far lower rate since `add_run` is rare. Effect: the v2 listing path already sorted and paged by
  `(storage_id, run_id)`, a total order, and Dagster's run cursors are run ids, so pagination
  cannot skip a run. The inherited v1 path (used for `run_ids` filters with a cursor) and
  `get_run_group` compared `storage_id` alone; both now break ties by run id. In the installed
  Dagster 1.13.31, `RunRecord.storage_id` is not read outside the storages themselves (searched
  `dagster` and `dagster_graphql`), so a shared run storage id has no other effect. Not claimed:
  no consumer needs run storage ids unique.
- **Latest-asset documents** (`assets/latest/<key>`) store event storage ids, which now come only
  from claimed segments; the document's own generation is used only for its compare-and-swap.
- **Event ids under `time` and `block` schemes** are written into each line, not taken from the
  generation, so those schemes skip claims.
- **Clock samples** take generations as server-time lower bounds; a shared generation is harmless.

### Real GCS: 100,000 segments through the write path

`experiments/claimed_ids.py`, 12 writer processes x 6 threads, each thread with its own
`GCSEventLogStorageV2` writing one event per segment through `store_event` and `flush` (so every
segment goes through the claim), 49,968 segments per scenario (99,936 in all; the per-thread split
rounds down). While they wrote, 4 tail processes read by storage-id cursor: same_run, each tailed
the run; different_runs, they shared the 12 runs (one thread per run) and one also tailed every
run with `get_logs_for_all_runs_by_log_id`. Afterwards a fresh storage object read everything
(`_all_events`) and each run (`get_records_for_run`), and every reader's output was checked against
the messages the writers stored.

| scenario | segments | segments/s | claims lost (each written again) | leftover losing segments | markers | flush ms p50 / p99 / max | requests per event |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| same_run | 49,968 | 168 | 10 | 0 | 49,968 | 332 / 911 / 14,096 | 2.0006 |
| different_runs | 49,968 | 210 | 6 | 0 | 49,968 | 274 / 660 / 2,113 | 2.0004 |

| scenario | reader | readers | events returned | ids shared by 2 events | events returned twice | never returned | id differs from the global read |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| same_run | global read, fresh storage | 1 | 49,968 | 0 | 0 | 0 | - |
| same_run | run read, fresh storage | 1 | 49,968 | 0 | 0 | 0 | 0 |
| same_run | run tail during the writes | 4 | 199,872 | 0 | 0 | 0 | 0 |
| different_runs | global read, fresh storage | 1 | 49,968 | 0 | 0 | 0 | - |
| different_runs | run read, fresh storage | 12 | 49,968 | 0 | 0 | 0 | 0 |
| different_runs | run tail during the writes | 12 | 49,968 | 0 | 0 | 0 | 0 |
| different_runs | global tail during the writes | 1 | 49,968 | 0 | 0 | 0 | 0 |

The pilot of the cost table below (5,976 segments per scenario, same script) adds 11,952 claimed
segments with 2 claims lost and the same zeros: 111,888 segments through the claim in all, 18 claims
lost and rewritten, no duplicate id and no lost event in any reader. The same pilot with claims off
gave duplicate ids to every reader and lost 2 events from the global tail.

- **Collision rate.** 16 lost claims in 99,936 segments at 168 to 210 segments/s (about 1 in 6,200),
  against about 1 in 1,900 at 450 to 510 writes/s in the bare-upload experiment: the rate falls with
  the write rate, as expected. The host could not drive the write path faster (each segment is two
  writes plus serialisation, on a loaded host).
- **Every lost claim was resolved by the writer.** The listing afterwards had exactly one segment per
  event and one marker per segment; no losing segment was left.
- **No reader ever listed a losing segment** (`segments_ignored` stayed 0 for every reader): the
  writers rewrote and deleted the losers within milliseconds, before a reader that had settled
  past their generation looked. The ignore path is covered by `tests/test_claims.py` (an in-memory
  bucket that hands out colliding generations): a loser rewritten by its writer, a crashed loser
  ignored by run and global readers and then repaired, a loser already rewritten and only deleted
  by the repair, a pending claim that holds a cursor back, an old unclaimed segment, and a run read
  that must not trust a generation unique in its own listing.
- The tails' 205,291 and 102,195 requests were mostly segment reads; marker listings were 15 and 72.

### Cost

Same script, same host and bucket, back to back, 5,976 one-event segments per scenario (12
processes x 6 threads), claims off (`CLAIMS=0`: writers and readers as before this change) and on.
The host was loaded (load average 13 to 60), so latencies are noisy; the request counts are exact.

| claims | scenario | segments/s | flush ms p50 / p99 / max | requests per event (writes + deletes) | duplicate ids seen by readers | events a reader never returned |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| off | same_run | 182 | 133 / 343 / 585 | 1.000 | 1 pair (every reader) | 0 |
| off | different_runs | 164 | 152 / 457 / 919 | 1.000 | 1 to 2 pairs | 2 (the global tail: `get_logs_for_all_runs_by_log_id` returns a dict by id) |
| on | same_run | 131 | 257 / 820 / 1,533 | 2.001 | 0 | 0 |
| on | different_runs | 131 | 289 / 598 / 930 | 2.000 | 0 | 0 |

- **Writes: one more request per segment**, the marker, plus a rewrite and a delete per lost claim
  (2 lost in 5,976 here: 2.001). Requests per event are 1.0 to 2.0 at one event per segment and
  about 0.054 to 0.096 for the 500-event run of experiment C (21 segments, 21 more requests).
- **Flush latency roughly doubles** at one event per segment (median 133 to 152 ms without, 257
  to 289 ms with): the claim is a second sequential write. The 100,000-segment run below, on a
  host that was also swapping, had a median of 332 ms and a maximum of 14 s (swap stalls).
- **Reads.** Readers in the writing process and global reads of segments older than the window
  make no extra request. A run read in another process makes one marker listing per read that
  sees segments it has not decided yet (1 page per 1,000 markers in the generation range). Above,
  the 4 same_run tails made 13 marker listings for 23,904 events, the 12 different_runs run tails
  66 for 5,976. A global read of segments younger than the window lists their markers
  too.
- **Smoke example**: requests per job 36 / 39 / 40 / 44 on the emulator (31 / 33 / 35 / 38 before)
  and 38 / 43 / 42 / 46 on real GCS (30 / 34 / 34 / 37 before), one marker per segment; the read-back
  through a fresh instance 50 and 55 requests (47 before), the run reads' marker listings.
- **Bucket objects:** one marker per segment, about 100 bytes each.

### Upstream suites and smoke

| read mode | target | before | with claims | wall time |
| --- | --- | --- | --- | ---: |
| buffer | emulator | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 202 s |
| flush | emulator | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 137 s |
| buffer | real GCS | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 731 s |
| flush | real GCS | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 713 s |

"Before" is `develop` re-run on the emulator the same day. The failing test ids are the same as
`develop`'s, name by name, in all four runs; no test changed outcome. Tests write and read in one
process, where a reader knows its own segments' claims, so they make no marker reads. The wall
times are 2 to 3 times the earlier ones because the real-GCS suites ran next to the 100,000-segment
run on a host that was swapping. `tests/test_claims.py` (7 tests, in-memory bucket) passes in every
run. The smoke example (`examples/two_assets/smoke.py`) passed on both targets: 4 runs SUCCESS with
16 / 18 / 21 / 23 events, 2 processes per multiprocess run, no timestamp inversion, no claim lost.

## Cursor reads without a time bound (`event_log_v2.py`, `experiments/cursor_tail.py`)

The settle window makes a cursor safe against the lateness that was measured (at most 203 ms),
not against a segment that becomes listable later than the window. This section makes cursor
reads in one process correct for any lateness up to a large, chosen stretch, and keeps the window
as the fast path.

### What was built

- **Per scope, the segments returned.** A scope is a run with an event type filter
  (`get_records_for_run` after an id cursor, ascending), or a global query shape
  (`get_logs_for_all_runs_by_log_id` by event types; ascending `get_event_records` and `fetch_*`
  after a cursor, by event type, asset key, partitions and timestamps). Each process keeps, per
  scope, the names of the segments whose events its cursor reads have returned. The first cursor
  read of a scope counts every segment at or below its cursor as returned: the caller had those
  events from somewhere. At most 1,024 scopes are kept, least recently used dropped first.
- **Every cursor read looks below its cursor.** It returns the settled, owned segments above the
  cursor as before, and also every visible segment wholly at or below the cursor that the scope has
  not returned and whose generation is within `relist_seconds` of the cursor's. Their events go
  out once, ahead of the in-order records; the returned cursor stays the highest in-order id (it
  never moves back). `late_segments: log` logs them instead.
- **The stretch costs no request.** GCS lists by name, not generation, so a run read already lists
  the whole run directory and a global read the whole `events/` prefix. Looking below the cursor
  reads only the bodies of segments that turn out to be late.
- **Global reads hand late events out only with an in-order one.** The auto-reexecution daemon
  takes `max()` of the ids returned and asserts that it is above its cursor
  (`_daemon/auto_run_reexecution/event_log_consumer.py:169`); a result of late events alone would
  fail that check. So a global read holds late segments until a read that also has a new event.
  Run reads return them at once.
- **Fixes on the way.** `watch` polling (`event_log.py`) set each callback's cursor to the last
  record's id, which would move it back when late records come first; it now keeps the maximum.
  `fetch_*` results set `has_more` when late records take a page past its limit.

### The stretch: 600 s

The stretch only bounds what the process remembers (the names of returned segments within the
stretch, per scope) and how deep it looks; it adds no latency and no listing. It has to exceed the
longest time a segment can take from its generation to becoming listable. Measured: 203 ms at most
in 21,120 writes. A write that has not committed after the client's request timeout (60 s by
default in `google-cloud-storage`) has been given up by the writer, whose flush then fails and
puts the events back; 600 s is ten times that. A segment that first appears deeper than the
stretch is logged and not returned. At the measured write rates the per-scope memory is a few
thousand names.

### What holds across processes and after a restart

Only the settle window. A fresh process has an integer cursor and no record of what was returned:
it cannot tell a segment that appeared late below the cursor from one the previous process
returned, so it counts everything at or below the cursor as returned (anything else would return
duplicates). A segment that becomes listable later than the window after the previous process
passed it, and after that process stopped, is not returned to a cursor reader. A full read without
a cursor always returns it.

Dagster's `default_run_scoped_event_tailer_offset` (event log storage hook, `base.py:943`, read
by the step-delegating executor at `step_delegating_executor.py:88`) does not help across a
restart either: the executor applies it by re-reading `offset` storage ids below its cursor and
dropping ids it has in its in-memory `seen_storage_ids`, which a restart loses too, and it is used
only by that executor (run workers that launch steps in separate processes), not by `watch`, the
GraphQL log queries or any global reader. Within one run worker it would do what this change does
for its own tail, in storage-id units (1 s of generation is 1e9 ids); this change covers every
cursor reader in the process, so the hook is left at 0.

Several independent tails of one scope inside one process (two GraphQL subscriptions to the same
run in one webserver) share the scope's state, so a late segment goes to whichever reads first.

### Which Dagster consumers tolerate late events out of id order

Installed Dagster 1.13.31. "Late first" is the order this change returns them in.

| consumer | read | how it uses the result | late events |
| --- | --- | --- | --- |
| step-delegating executor `_pop_events` (`step_delegating_executor.py:93`) | run, id cursor, all types | handles the events as a list, dedups by `seen_storage_ids`, next cursor = `conn.cursor` | tolerated |
| `watch` / `watch_event_logs`, GraphQL run log subscription (`dagster_graphql/implementation/execution/__init__.py:293`) | run, id cursor | callback per record with a cursor | tolerated after the `watch` fix (cursor never moves back); the UI shows the event where it arrives, out of position until a reload |
| GraphQL `logsForRun`, `eventConnection` (`fetch_runs.py:393`, `schema/pipelines/pipeline.py:867`) | run, cursor from the client | returns records and `conn.cursor` | tolerated; order within the page is not id order |
| auto run reexecution daemon (`event_log_consumer.py:72`) | `get_logs_for_all_runs_by_log_id` | new cursor = `max(ids)`, must exceed the old one | tolerated because late events come only with an in-order one |
| run status sensors (`run_status_sensor_definition.py`, `fetch_run_status_changes` ascending) | global, after cursor | updates the cursor to each record's id in turn | tolerated because late records come first, so the last record is the highest |
| multi-asset sensors (`multi_asset_sensor_definition.py:453`, `:564`) | `fetch_materializations` ascending after the consumed id | keeps the newest record per partition in arrival order; pages with `result.cursor` | tolerated: a late (older) record comes first and is replaced by newer ones |
| asset sensors (`asset_sensor_definition.py:124`) | `fetch_materializations` descending, limit 1 | the newest record only | not delivered (descending reads do not look below the cursor); matches what the sensor wants |
| data version lookups (`_utils/caching_instance_queryer.py:481` `next_version_record`) | `fetch_observations` ascending after a cursor | returns the first record whose data version differs | tolerated in effect: it answers whether any newer version exists, but may name an older record |
| automation and asset backfill high-water marks (`get_maximum_record_id`) | not a cursor read | treats every id below the mark as seen | not covered (daemon, out of scope here) |
| queued run coordinator (`queued_run_coordinator_daemon.py:444`) | run, no cursor | counts enqueue events | unaffected |

### End to end with injected lateness (`experiments/cursor_tail.py`)

The natural lateness measured above is too rare (1 segment in 812) and too short (under the
window) to test a mechanism meant for lateness beyond the window. So `cursor_tail.py` now injects
it on the reader side: each tail's bucket store leaves 5% of the segments (picked per tail by a hash
of the name) out of its listings for 2 s after it first lists them, keeping their generation, so
that to that tail they become visible 2 s late, four times the window. Otherwise the experiment is
the one in "Late segments": 8 writer processes, 60 one-event segments each per batch, 3 tail
processes reading by cursor every 0.1 s (same_run: `get_records_for_run`; different_runs:
`get_logs_for_all_runs_by_log_id`), 2 batches per scenario, every tail's ids checked against a
full listing afterwards. After the writers finish, the parent writes one sentinel event a second
(left out of the counts) until the tails stop, because a global read hands late events out only
with a new one. "Returned late" counts events whose id was at or below the tail's cursor when it
got them; "duplicates" counts ids a tail got twice.

| target | settle s | relist s | scenario | segments | events x tails | returned in order | returned late | never returned | duplicates | segments hidden from tails |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| emulator | 0.5 | 600 | same_run | 960 | 2,880 | 2,772 | 108 | **0** | 0 | 135 |
| emulator | 0.5 | 600 | different_runs | 960 | 2,880 | 2,761 | 119 | **0** | 0 | 143 |
| emulator | 0 | 600 | same_run | 960 | 2,880 | 2,746 | 134 | **0** | 0 | 134 |
| emulator | 0 | 600 | different_runs | 960 | 2,880 | 2,739 | 141 | **0** | 0 | 143 |
| emulator | 0.5 | 0 (off) | same_run | 960 | 2,880 | 2,749 | 0 | 131 | 0 | 148 |
| emulator | 0.5 | 0 (off) | different_runs | 960 | 2,880 | 2,759 | 0 | 121 | 0 | 143 |
| real GCS | 0.5 | 600 | same_run | 960 | 2,880 | 2,750 | 130 | **0** | 0 | 149 |
| real GCS | 0.5 | 600 | different_runs | 960 | 2,880 | 2,770 | 110 | **0** | 0 | 140 |
| real GCS | 0 | 600 | same_run | 960 | 2,880 | 2,727 | 153 | **0** | 0 | 155 |
| real GCS | 0 | 600 | different_runs | 960 | 2,880 | 2,752 | 128 | **0** | 0 | 128 |
| real GCS | 0.5 | 0 (off) | same_run | 960 | 2,880 | 2,731 | 0 | 149 | 0 | 169 |
| real GCS | 0.5 | 0 (off) | different_runs | 960 | 2,880 | 2,759 | 0 | 121 | 0 | 153 |
| emulator, `develop` library | 0.5 | - | same_run | 960 | 2,880 | 2,785 | 95 | **0** | 0 | 133 |
| emulator, `develop` library | 0.5 | - | different_runs | 960 | 2,880 | 2,768 | 0 | **112** | 0 | 146 |

Reading it:

- **With the relist, no tail missed or repeated an event**, on both targets, with the window on
  or off, in both scenarios (11,520 deliveries on each target): every segment a tail could not see when its cursor passed was returned once when it
  appeared.
- **Without it** (`relist_seconds: 0`, the window alone) the tails missed 121 to 149 events per
  scenario on both targets: a window cannot cover lateness longer than itself.
- **Against `develop`** (the same script run against the library before this change), run tails
  already got every event: the late-segment detector delivered late run segments to the next run
  tail in the process. Global tails missed 112, because global reads only logged them. So for
  run-scoped tails this change adds the bound on memory, the per-filter scopes, late records
  ahead of the in-order ones and the `watch` fix; for global cursor reads it is new.

### Upstream suites and smoke

| read mode | target | before (generation claims) | with this change | wall time |
| --- | --- | --- | --- | ---: |
| buffer | emulator | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 144 s |
| flush | emulator | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 121 s |
| buffer | real GCS | 40 / 8 / 5, 101 / 25 / 24 | 40 / 8 / 5, 101 / 25 / 24 | 588 s |
| flush | real GCS | 40 / 8 / 5, 102 / 24 / 24 | 40 / 8 / 5, 102 / 24 / 24 | 596 s |

The failing test ids are `develop`'s, name by name, in all four; no test changed outcome. The
suites' cursor reads come from the writing process (its own segments are never late to it) or
start a scope fresh, so the relist finds nothing in them. `tests/test_cursor_relist.py` (5 tests,
in-memory bucket) covers a run tail returning a late segment once without moving its cursor back,
`late_segments: log`, a segment beyond the stretch, global reads holding late events until a new
one comes and ascending `get_event_records` putting them first, and a fresh reader with only an
integer cursor returning nothing below it. Wall times are inflated by a loaded, swapping host.

The smoke example passed on both targets: 4 runs SUCCESS with 16 / 18 / 21 / 23 events, 2
processes per multiprocess run, no timestamp inversion, no late-segment warning; 36 / 41 / 40 / 44
requests per job on the emulator and 37 / 42 / 41 / 46 on real GCS, read-back 51 and 55 (as with
generation claims alone, within one request).
## Daemon gaps

A trial of a real pipeline (dbt through Dagster, 21 static multi-partition keys, the in-process
executor, a 6-hourly schedule, runs and partition backfills launched over GraphQL, the
QueuedRunCoordinator and a daemon) ran on this backend. Materializations from the command line
worked end to end; backfills, schedules, sensors, daemon heartbeats, asset check reads and the
queued coordinator's concurrency reads did not. This section records what was built to close
those gaps and what it measured. The demonstrations use `experiments/daemon_demo.py`: a real
`dagster-webserver` (bound to 127.0.0.1) and `dagster-daemon run` over the bucket, driven over
GraphQL the way the UI drives them, with the QueuedRunCoordinator (`max_concurrent_runs: 4`) and
the definitions in `examples/daemon_demo/`.

### Backfills (`backfills.py`)

```
backfills/<quoted backfill id>.json   serialized PartitionBackfill; status, timestamp, job name,
                                      partition set selector id, tags (when under 4,000 bytes as
                                      JSON) and insertion order in custom metadata
```

`add_backfill` is one create-only write (a second add of the same id raises). `update_backfill`
lists the object (1 request, which gives its generation and insertion order) and writes it back
with that generation as the precondition, retrying on a conflict; updating a backfill that is
not stored raises, as with the SQL storages. Semantics stay last-writer-wins, as in SQL: the
precondition makes sure the update never recreates a deleted backfill. `get_backfill` is one
read. `get_backfills` and `get_backfills_count` list `backfills/` (1 request per 1,000
backfills), filter and order from metadata, and read only the bodies they return that are not
cached at their current generation; a tag filter reads bodies only for backfills whose tags did
not fit in metadata. Order is insertion order, newest first, from the add time in nanoseconds on
the adding host (ties by id). The BackfillDaemon writes a backfill about once per iteration
(every 30 s), far under the one-write-per-second limit on an object.

Upstream run storage suite: `test_backfill`, `test_backfill_status_filtering`,
`test_backfill_selector_id_filtering`, `test_backfill_created_time_filtering` and
`test_get_runs_not_in_backfills` went from failed to passed. The test class now also declares the
backfill filters the backend supports (tags, job name, backfill ids, counts), so
`test_backfill_simple_tags_filtering`, `test_backfill_tags_on_runs_not_backfills_filtering`,
`test_backfill_tags_filtering_multiple_results`, `test_backfill_simple_job_name_filtering` and
`test_backfill_id_filtering` went from skipped to passed. Run storage: 40 / 8 / 5 to 50 / 3 / 0
on the emulator and on real GCS, in both read modes. The event log suite is unchanged (101 / 25 /
24 buffer, 102 / 24 / 24 flush), with the same failing tests as before. Remaining run storage
failures: `test_add_heartbeat`, `test_wipe_heartbeats` (heartbeats, next section) and
`test_alembic_stamp` (expects a SQL alembic revision; by design).

Partition backfill over all 21 keys of the multi-partitioned asset, launched with GraphQL
`launchPartitionBackfill` and carried by `dagster-daemon run` (BackfillDaemon, then the
QueuedRunCoordinator's dequeuer):

| target | launch | REQUESTED to COMPLETED_SUCCESS | runs | partitions materialized | bucket requests, launch to done |
| --- | --- | ---: | --- | --- | --- |
| emulator | 2 requests | 143 s | 21, all SUCCESS | 21 of 21 | 1,427 (daemon 735, runs 399, webserver 224, code servers 69) |
| real GCS | 8 requests | 725 s | 21, all SUCCESS | 21 of 21 | 1,965 (daemon 1,083, runs 399, webserver 401, code servers 82) |

The host was heavily loaded during the real GCS run (load average above 40 from other work), so
the 725 s is mostly run process start-up, not storage; each run costs 19 bucket requests in both
targets.

`partitionBackfillsOrError` lists the backfill with its final status. The daemon still logged
errors from the gaps that the next sections close (heartbeats, schedule storage, `get_pool_limits`,
`get_freshness_state_records`); none stopped the backfill.

### Schedule storage and daemon heartbeats (`schedules.py`, `heartbeats.py`)

`GCSDagsterStorage.schedule_storage` is now a `GCSScheduleStorage` over the same bucket (both
layouts), and the run storages keep daemon heartbeats.

```
schedules/instigators/<quoted selector id>.json   InstigatorState; type, status, repository ids in metadata
schedules/tick-slots/<nnnn>                       create-only claim of tick slot nnnn by a selector id
schedules/ticks/<nnnn>/<first tick id>.json       a page of up to 100 ticks of one instigator
schedules/evaluations/<evaluation id>.json        automation condition evaluations of one evaluation id
daemons/heartbeats/<daemon type>                  latest heartbeat (also in metadata)
```

**Tick volume.** One object per tick would leave 2,880 small objects a day for a sensor on a
30 s interval, 20,160 under Dagster's default 7-day retention of skipped sensor ticks, and every
success forever. Ticks are kept in pages of 100 per instigator instead; only the newest page takes
new ticks, so a 30 s sensor leaves 29 page objects a day. `purge_ticks` (which the sensor daemon
calls after every tick) lists the instigator's pages at most once per 5 minutes per process,
rewrites or deletes the pages whose ticks it removes, and merges neighbouring rewritten pages
while they fit in one, so the page count follows the ticks that survive retention, not the ticks
ever written. Tick ids are `(milliseconds << 20) | (slot << 8) | sequence`: increasing within an
instigator, unique across instigators (each claims its own slot, 4,096 in all), below 2**63, and
`get_tick(id)` finds the page from the slot in the id. The page holding the newest ticks takes two
writes per tick (create, then update), each a compare-and-swap with the generation the writer
cached from its last write, so no read is needed; under one write per second per object a single
instigator can tick about every 2 s before GCS starts answering 429 (retried).

`experiments/tick_cost.py` drives the storage the way the SensorDaemon does on each tick of one
sensor (read the latest tick, create a tick, update it, write the instigator state with the new
cursor, purge) over 2 simulated days of 30 s ticks, keeping skipped ticks 1 day (Dagster keeps
them 7; the shorter retention scales the run down, the purge behaves the same) and one tick in
100 a success (kept forever). Emulator; request counts are real, timestamps simulated:

| simulated time | ticks written | tick objects |
| ---: | ---: | ---: |
| 0.5 day | 1,440 | 15 |
| 1 day | 2,880 | 29 |
| 1.5 days | 4,320 | 30 |
| 2 days | 5,760 | 30 |

Once retention starts purging, the count stays at the pages of the last day plus one page of
merged successes (2,918 ticks kept at the end). Before page compaction across purges was added,
the same run ended with 58 objects: each purge thinned one page to its single success and left it.

| call (once per tick) | requests per tick | by kind |
| --- | ---: | --- |
| `get_ticks(limit=1)` | 1.000 | list 1.000 |
| `create_tick` | 1.001 | write 1.000 (plus a list when a new page starts) |
| `update_tick` | 1.000 | write 1.000 |
| `update_instigator_state` | 1.000 | write 1.000 |
| `purge_ticks` (lists at most every 5 min) | 0.155 | list 0.100, write 0.050, delete 0.005 |
| all | 4.155 | list 1.100, write 3.050, delete 0.005 |

So a 30 s sensor costs about 4.2 requests per tick, all class A operations (writes and lists),
about 12,000 a day, and writes about one small object's worth of new state per tick into a
rewritten page of up to 100 ticks.

Daemon demo (`daemon_demo.py schedule`, after the backfill phase on the emulator): GraphQL
`schedulesOrError` answers (it raised `Schedule storage not available` before);
`startSensor` and `startSchedule` write instigator state; the sensor ticked every 30 s
(SKIPPED) and one tick read back by id through `instigationStateOrError { tick(tickId) }`; the
`* * * * *` schedule fired twice with SUCCESS ticks and both runs succeeded; every daemon was
healthy in `daemonHealth`.

| target | daemon requests per minute, idle | sensor: requests (writes) per tick above idle | schedule | daemon health |
| --- | ---: | --- | --- | --- |
| emulator | 135.5 (11 writes) | 5.9 (3.7) | 2 SUCCESS ticks, 2 runs SUCCESS | all 6 healthy |
| real GCS | 91.5 (10.5 writes; per minute: 53 lists, 16 reads, 12 other) | 11.5 (4.4) | 2 SUCCESS ticks after 88 s, 2 runs SUCCESS | all 6 healthy |

"Idle" is `dagster-daemon run` with no schedule or sensor running and nothing queued; on real GCS
more than half of it is listings (the run queue every few seconds, backfills, instigator state)
and the writes are the six heartbeats. At list prices that idle polling is about 130,000 requests
a day, most of them class A: the daemon is the part of the deployment that is never at rest
while it is up. With the sensor running, the daemon's own requests per tick (11.5 on real GCS)
are higher than the storage calls `tick_cost.py` counts (4.2), because the SensorDaemon also
re-reads instigator state and ticks around each evaluation. Both demo windows are short (10 and 11
ticks) and the host was loaded, so the per-tick figures from the demo are rough.

Heartbeats: `add_daemon_heartbeat` overwrites one object per daemon type (1 write; six daemons
every 30 s is 12 writes a minute, each to its own object); `get_daemon_heartbeats` is 1 list,
because the heartbeat rides in custom metadata (a read only for one too large for metadata).

Automation condition evaluations are one object per evaluation id, keyed by entity key inside,
with the keys in metadata for filtering; `purge_asset_evaluations` deletes by creation time. They
are written only when the AssetDaemon evaluates assets with automation conditions. Nothing in this
part is stubbed: every `ScheduleStorage` method is implemented. Simplifications: `get_ticks` keys
ticks by selector id (the SQL storages fall back to the origin id for ticks written before
selector ids existed), and one writer per instigator is assumed, as Dagster's daemons guarantee
(two processes creating ticks for one instigator at once could each start a page with the same
first id).

Suites: run storage 50 / 3 / 0 to 52 / 1 / 0 on all four targets (`test_add_heartbeat` and
`test_wipe_heartbeats` failed to passed; `test_alembic_stamp` still fails by design); event log
unchanged with the same failing tests; schedule storage 37 / 0 / 0 everywhere (new). The upstream
`TestScheduleStorage` suite ships in the dagster wheel
(`dagster/_utils/test/schedule_storage.py`); it is vendored as `tests/upstream/schedule_storage.py`
from the 1.13.31 tag like the other two and runs against `instance.schedule_storage`.

### Asset check reads (`asset_checks.py`)

Runs that emit check events already stored them; what was missing were the reads.
`get_latest_asset_check_execution_by_key`, `get_asset_check_execution_history`,
`get_asset_check_summary_records` and `get_asset_check_partition_info` now replay the SQL
storages' `asset_check_executions` rules over the stored events: a planned event opens a row per
partition (one row when unpartitioned), the evaluation for the same check, run and partition
completes it, and an evaluation with no planned event opens and completes its own row. Events
from before the asset's last wipe are dropped (the SQL storages delete the rows). A row's id is
the storage id of the event that opened it. `SUPPORTS_ASSET_CHECKS` is True and
`supports_asset_checks` is no longer overridden, so GraphQL stops answering
`AssetCheckNeedsMigrationError`.

No objects are added. Cost: two event queries (planned events, evaluation events), each listing
the event segments (layout v2 reads only segments it has not cached), plus one list of the wipe
tombstones, whatever the number of checks asked for.

Daemon demo, `checks` phase: an asset with two checks (`is_positive` passes, `is_small` fails),
materialized by a run launched with GraphQL `launchRun` through the queue. Webserver bucket
requests per query:

| target | `assetChecksOrError` first / again | `assetCheckExecutions` (each check) | answers |
| --- | --- | --- | --- |
| emulator | 12 / 4 requests (302 / 92 ms) | 3 requests | both checks, SUCCEEDED and FAILED, with the run id and evaluation |
| real GCS | 13 / 4 requests (538 / 189 ms) | 3 requests | the same |

Before this change the same query answered `AssetCheckNeedsMigrationError`.

Upstream event log suite: 101 / 25 / 24 to 109 / 17 / 24 (buffer) and 102 / 24 / 24 to
110 / 16 / 24 (flush), emulator and real GCS alike. Failed to passed, in both modes:
`test_asset_checks`, `test_asset_check_summary_record`, `test_asset_check_evaluation_without_planned_event`,
`test_asset_check_partitioned_multiple_runs_same_partition`,
`test_asset_check_partitioned_with_target_materialization`,
`test_get_latest_asset_check_execution_by_key_partitioned_lifecycle[static]` and `[time_window]`,
`test_yield_asset_check_evaluation_from_op`. The first buffer-mode run passed only four of these:
the planned and evaluation queries are two reads, and a timed flush between them could leave a
planned event with its provisional id and the evaluation with its stored id, so the evaluation was
replayed first. The replay now maps provisional ids to the ids they were stored under before
ordering. Run and schedule storage suites unchanged (52 / 1 / 0, 37 / 0 / 0).

Still not supported: the duplicate-planned-event check that SQL does at write time
(`test_duplicate_asset_check_planned_events` expects `store_event` to raise; that would put a
read into the event write path) and the `[dynamic]` variants, which need dynamic partitions.
`test_asset_check_partitioned_planned_and_evaluation[static]` and `[time_window]` pass every
assertion up to `get_asset_check_partition_info(after_storage_id=99999999999999)`, which assumes
small dense storage ids (this backend's ids are about 1.8e18), the same assumption as the three
id tests in "Upstream suite scores by scheme"; the rest of each test does not run.
### Quiet stubs and the partition status cache (`status_cache.py`)

**Concurrency and freshness reads.** The QueuedRunCoordinator reads concurrency keys and pool
limits on every dequeue; `get_pool_limits` raised, which it logged as "Failed to initialize op
concurrency counter" (the run still dequeued). The FreshnessDaemon failed on
`get_freshness_state_records`. These reads now give the "nothing configured" answer:
`get_pool_limits` `[]`, `get_concurrency_infos` `{}` (a pool with no info is unlimited to the
coordinator; one with zero slots would block), `get_concurrency_info` zero slots,
`get_concurrency_run_ids` an empty set, `get_freshness_state_records` `{}`. Writes still raise:
`set_concurrency_slots`, `delete_concurrency_limit`, `claim_concurrency_slot`,
`check_concurrency_claim`, `free_concurrency_slot*`, and `initialize_concurrency_limit_to_default`
(called only when `concurrency.pools.default_limit` is set; its message now says to remove it).
Dynamic partitions, `wipe_asset_partitions` and `get_updated_data_version_partitions` still raise.

**Partition status cache.**

```
assets/status/<quoted asset key>   AssetStatusCacheValue: materialized, failed and in-progress
                                   subsets and the storage id they are current to
```

The SQL storages keep this value on the asset row and return it on the asset record; Dagster's
own logic (`partition_status_cache`) starts from it and fetches only what changed after its
storage id. It is now kept per asset in the bucket and put on the asset records
(`get_asset_records(keys)` reads one small object per asset asked for, in parallel; for all assets
one list plus reads of values not cached at their generation); a changed value is 1 write;
`wipe_asset` and `wipe` delete it. `can_read_asset_status_cache` and
`can_write_asset_status_cache` are True. Without it, a cold webserver works the status of a
multi-partitioned asset out from the tags of every materialization, which in layout v2 means
listing and reading every event segment.

Partition status of the 21-key multi-partitioned asset after the backfill, read through GraphQL
(`assetNodeOrError` with `partitionStats` and `assetPartitionStatuses`) from a webserver that was
just restarted, as after Cloud Run scales it from zero; webserver bucket requests per read:

| | target | cold read | warm read | warm again |
| --- | --- | ---: | ---: | ---: |
| before (no cache) | emulator | 155 (975 ms) | 7 | 7 |
| before (trial) | real GCS | 268 (5.7 s) | 7 | |
| after | emulator | 3 (52 ms) | 2 | 2 |
| after | real GCS | 3 (398 ms) | 2 | 2 |

The value the cold read found had been written by the webserver's earlier reads while the
backfill ran; an asset whose status was never read pays the old cost once, to build it, plus one
write. The cache adds one small read per asset to every `get_asset_records(keys)` call: during
the backfill the 21 runs made 504 bucket requests instead of 399 (5 more per run). The daemon and
webserver logged no tracebacks in these runs: the "Failed to initialize op concurrency counter"
and FreshnessDaemon errors are gone.

Suites: the event log suite's `test_store_and_wipe_cached_status` runs now (the test class
declares `can_write_cached_status`) and passes, so event log goes from 109 / 17 / 24 to
110 / 17 / 23 (buffer) and 110 / 16 / 24 to 111 / 16 / 23 (flush), on the emulator and real GCS,
with the same failing tests. Run and schedule storage unchanged (52 / 1 / 0, 37 / 0 / 0).

## Compaction (`compaction.py`, `experiments/compaction.py`)

A real deployment ran one job of 90 steps on the multiprocess executor and left 8,985 objects
(6.2 MB) in its state bucket: thousands of small segments and one claim marker each, never
merged or deleted. Every read lists by prefix, so listing cost and read latency grew with every
run. Compaction folds a finished run into one object and deletes its segments and their
markers, without changing anything a reader can observe.

### What was built

```
events/YYYY/MM/DD/<run_id>/~c-<newest source generation>-<sources>-<hash>.jsonl   (gzip)
    line 1   {"compacted":1,"sources":[[name,generation,min id,max id,lines],...],"replaces":[...]}
    then     <storage_id> TAB <serialized EventLogEntry>, grouped by source
    metadata dgs = {"c":1,"n":events,"min":id,"max":id,"s":sources,"g0":gen,"g1":gen}
```

- **Ids never change.** Every event keeps its storage id, written out on its line; the compacted
  object's own generation is not used for ids. The sources keep their original names,
  generations and id ranges.
- **Reader rules.** A compacted object is expanded into its sources, which then look to every read
  path exactly like the segments they were, so the claim, settle and cursor logic and the
  per-process sets of returned segment names (all keyed by name) work unchanged. A listed segment
  a compacted object names is skipped (readers prefer the compacted object); a compacted object
  named by a newer one is skipped; overlapping compacted objects are merged by source name. If an
  object listed is gone when its body is read, the read lists again (`relists`). Cursor reads do
  not read compacted objects that lie wholly below the 600 s stretch they look at, and
  `get_maximum_record_id` reads none (their metadata carries the highest id).
- **Writing.** Per run directory: take the segments that own their generation (marker names them,
  or no marker and the only segment with that generation in the pass's global listing); send
  anything else (lost claim, shared generation) through `repair_unclaimed`'s repair and leave it
  for a later pass; write the compacted object create-only under a name derived from the set of
  source names; delete the markers of sources whose generation no other segment holds; delete the
  replaced segments and compacted objects.
- **Eligibility.** The run has finished (SUCCESS, FAILURE, CANCELED; `_runless` directories by
  age alone) and its newest uncompacted segment is `min_age_seconds` old (default 600, at least
  30). Directories a crashed or concurrent pass left half done are finished whatever their age.
- **Who runs it.** `python -m dagster_gcs_storage compact` (one pass, JSON report, exit 1 if a
  directory failed), `GCSDagsterStorage.compact()`, or `compact_interval_minutes` (off by default).
- **Deletes.** `delete_events` (and so `delete_run`) deletes the run directory with its compacted
  object, the claim markers of its segments and its `event-runs/` pointer; `wipe` deletes `gens/`
  (markers first, so a segment written during a wipe keeps its marker) and `compaction/last`.

### Why it is correct

- **Concurrent readers.** A segment is deleted only after a compacted object holding its events
  exists, and that object's name sorts after the segment's (`~` after every segment name; a newer
  compacted object has a newer newest source or more sources than any it replaces, both
  zero-padded). GCS listings are ordered by name and strongly consistent, so a listing that
  reaches a segment's name before it was deleted reaches the compacted object's name after it was
  written: every listing holds one, the other or both, and both is resolved by name, so no event
  is missed or returned twice. A body read that finds the object gone lists again.
- **Crashes.** Before the compacted write nothing has changed. After it, the run directory holds
  a compacted object and segments it names; readers skip those, and the next pass finds them
  covered and repeats the deletes, which are idempotent. Markers are deleted before segments, so a
  crash during the segment deletes leaves no marker behind.
- **Two compactors.** Each deletes an object only after its own compacted object, which holds
  every event of that object, exists; by induction every event always sits in an object that is
  not deleted. Same view: the same name, one create wins, the other gets 412 and goes on to the
  same deletes. Different views (one saw a late segment the other did not): two compacted objects
  whose sources overlap; readers merge them by source name and the next pass keeps the larger.
  A compactor that finds a segment without a marker (another compactor just deleted it) takes it
  by the global-listing rule and does not claim it again, so no marker is recreated.
- **Markers.** A marker decides which of two segments that committed in the same microsecond owns
  the generation. Generations are commit timestamps: no segment written later can get an old one.
  Every segment with generation `g` is listable within the settle window of `g` (the assumption
  the settle window and the readers' global-listing shortcut already rest on), and compaction
  only takes segments at least 30 s old, so the pass's listing of every segment holds every
  segment that will ever have `g`. If it shows no other, nothing can contest `g` and the marker
  goes. If it shows another (an unrepaired loser in another run), the marker stays, so readers
  of that run keep ignoring the loser; `tests/test_compaction.py` covers that case. The readers'
  shortcut stays right after markers go: it counts the sources of compacted objects with the
  listing's segments, a loser whose marker was kept still meets it, and a deleted marker's
  generation has, by the argument above, no other segment. Markers kept this way (or kept
  because the segment was younger than the window, possible only with the test-only age 0) are
  removed when that run is compacted again, not before.
- **Cursor re-list state.** The per-process "segments already returned" sets are keyed by segment
  name and the sources keep their names, so a tail that returned none, some or all of the
  replaced segments returns exactly the rest after the compaction, once; a segment that became
  visible late and was compacted before the tail saw it is returned as late, once. Covered for run
  tails and the global `get_logs_for_all_runs_by_log_id` tail.

### Tests

`tests/test_compaction.py` (16 tests, emulator and real GCS, plus the in-memory bucket of
`test_claims.py` where generations can be forced):

- every read method (run reads with and without cursors, offsets, limits, type filters and
  paging; stats; global reads by id, type, cursor and limit; `get_maximum_record_id`; event
  records by type, cursors, ids and partitions; `fetch_*` both directions with paging; asset
  records, keys, latest materializations, materialized partitions with and without cursors,
  latest ids and tags by partition, planned info and attempts, event tags; asset check history,
  latest and summary) over 7 real runs (partitioned materializations with a check, an
  observation, a failed step) returns the same records, ids and order before and after, from the
  compacting process and a fresh one; a second pass changes nothing
- the finished-status and age gates, and the 30 s floor
- a crash right after the compacted write and after 3 and 12 deletes: reads unchanged in between,
  the next pass finishes
- two compactors at once with the same view, and with different views (one stalled between
  reading and writing while the other also folded in a second late segment): overlapping
  compacted objects read correctly, the next pass leaves one
- tails that returned none, some or all of the replaced segments; a tail half way through a
  run with a limit; a global tail holding a late event across the compaction
- a reader whose listing is followed at once by the compaction deleting what it listed (lists
  again, returns everything)
- late events after compaction, compacted again; delete and wipe after compaction
- a marker kept while a rival loser exists; the CLI (age floor, dry run) and the opportunistic
  gate

With `EVENT_ID_SCHEME=time` the equivalence and late-event tests pass too (that scheme writes
no markers, so the marker assertion of the delete test does not apply).

### The shape that hurt, on real GCS (`experiments/compaction.py`)

Same bucket region and client host as above (shared host, load average 7 to 17 during these
runs, so wall times are noisy; request counts are exact). Workload: the `wide` job of
`experiments/compaction_defs.py`, 90 assets in 9 layers of 10 on the multiprocess executor (up to
8 step processes at once, 91 processes in all), each step logging 30 lines and recording 30
observations of its asset (an observation flushes at once); then the 21 runs of a 21-partition
asset (one run per partition, in-process executor: the runs a 21-partition backfill launches).
22 runs, 6,768 events; the 90-step run alone wrote 3,000 segments and as many markers with 9,411
bucket requests in 372 s. Then a compaction pass through the CLI with `--min-age-seconds 60` (the
script waits until the newest segment is 60 s old; the default 600 would only have meant a longer
wait), and a second pass with nothing left to do.

Objects and bytes per prefix:

| prefix | objects before | objects after | bytes before | bytes after |
| --- | ---: | ---: | ---: | ---: |
| `events/` segments | 3,058 | 0 | 5,478,184 | 0 |
| `events/` compacted objects | 0 | 22 | 0 | 261,154 |
| `gens/` | 3,058 | 0 | 262,988 | 0 |
| `assets/latest/` | 91 | 91 | 457,276 | 457,276 |
| `runs/` | 22 | 22 | 30,808 | 30,808 |
| `by-id/` | 22 | 22 | 220 | 220 |
| `snapshots/` | 4 | 4 | 16,973 | 16,973 |
| all | 6,255 | 161 | 6,246,449 | 766,431 |

**6,255 objects to 161 (39 times fewer) and 6.2 MB to 0.77 MB.** The event log went from 6,116
objects (5.7 MB) to 22 objects (0.26 MB; compacted bodies are gzip). What is left is one object
per run in each of `events/`, `runs/` and `by-id/`, one latest document per asset, and the
snapshots. The emulator gave the same counts (3,019 segments; the number varies with flush
timing).

Reads, cold (a fresh storage object, nothing cached: what a Cloud Run instance started from zero
pays) and warm (the same object again):

| call | before: cold requests / ms | after: cold requests / ms | before: warm requests / ms | after: warm requests / ms |
| --- | --- | --- | --- | --- |
| open the 90-step run's logs (`get_records_for_run`, 6,306 events) | 2,981 / 18,128 | **3 / 2,356** | 3 / 519 | 1 / 71 |
| runs list (`get_run_records(limit=25)`) | 26 / 748 | 26 / 825 | 4 / 147 | 4 / 167 |
| an asset's materialization history (`fetch_materializations(daily, limit=25)`) | 3,063 / 18,165 | **24 / 3,896** | 5 / 625 | 2 / 100 |
| `get_maximum_record_id` | 4 / 867 | **1 / 318** | 4 / 596 | 1 / 67 |
| every event of every run (`get_logs_for_all_runs_by_log_id`) | 3,062 / 16,178 | **23 / 3,675** | 4 / 667 | 1 / 166 |
| run tail poll, nothing new (`get_records_for_run` after the last id) | 3 / 549 | **1 / 104** | 3 / 527 | 1 / 123 |
| global tail poll, nothing new (`get_logs_for_all_runs_by_log_id` after the max) | 4 / 628 | **1 / 109** | 4 / 637 | 1 / 116 |

Every read returned the same records, ids and order before and after (checked by the script for
the run read, the materialization history and the global read). Reading it:

- **Requests fall about 130 times for anything that reads the event history cold**: opening the
  big run's logs is 3 requests (run pointer, run listing, one compacted object) instead of 2,981,
  and 2.4 s instead of 18 s. Most of what is left of the 2.4 s is decompressing and deserializing
  6,306 events on a loaded host, not the bucket.
- **Every listing of the event log shrinks** with the object count: polls that list (tails,
  `get_maximum_record_id`, the daemon's run-status and asset sensors) need one listing page
  instead of 3 or 4 (GCS pages at 1,000 objects), so a warm poll falls from about 0.55 s to about
  0.1 s. Before compaction this cost grows with every run; after, with the number of runs (one
  object each), 1,000 runs per page.
- **The runs list does not change**: run objects were already one per run.

Emulator, same script (local, so latency is mostly CPU): open the run's logs cold 2,938 requests
/ 15.1 s before, 3 / 1.7 s after; materialization history 3,021 / 15.8 s, 24 / 2.3 s; every event
of every run 3,020 / 17.0 s, 23 / 2.7 s; tail polls 1 request before and after (the emulator
pages larger listings).

**The compaction pass itself**, real GCS: 9,249 requests, 48 s for 22 runs and 3,058 segments
(about 3 requests per segment: read it, delete it, delete its marker; plus per run a marker
listing and the compacted write), 261 KB written. A second pass with nothing to do: **1 request**
(the listing of `events/`, 161 objects), 0.3 s.

### Global reads by date: no per-day object (item 6)

After compaction a cold global read (every event, an asset's history through `_all_events`) is 1
listing of `events/` plus one GET per run, read in parallel (16 at a time): 23 requests for 22
runs above. A per-day merged object would cut the GETs to one per day, but not the bytes to
download and deserialize, which is where the 3.7 s went; and it needs a second, cross-run merge
with its own crash and race rules. For the target (runs on demand or a few times a day) one
object per run is enough; a deployment with thousands of runs pays one GET per run on a cold
global read, which is the point to revisit (an index per asset would serve the asset pages better
than one per day). `get_maximum_record_id` and cursor polls already read no compacted object (the
id range is in its metadata, and cursor reads skip objects wholly below the 600 s stretch), so
they cost one listing whatever the history.

### Who runs it, and what the opportunistic mode costs (item 7)

- **Scheduled job (recommended for a deployment that scales to zero):** `python -m
  dagster_gcs_storage compact` reads the storage from `$DAGSTER_HOME/dagster.yaml` (or `--bucket`
  and `--prefix`), runs one pass and exits; for example a Cloud Run job started daily by Cloud
  Scheduler. Cost per run when there is nothing to do: one listing page per 1,000 event objects.
- **Opportunistic (`compact_interval_minutes`, off by default):** chosen trigger: run-list queries
  (`get_runs`, `get_run_records`, `get_runs_count`, ...), which the daemon's run queue makes every
  few seconds and the webserver's runs pages make on every visit, and which run workers rarely
  make. A query starts a pass in a background thread at most once per interval per process; the
  pass first reads `compaction/last` (1 request) and goes ahead only if that object is older than
  the interval and it wins a compare-and-swap rewriting it (1 more), so across processes passes
  run about once per interval. With nothing to compact a pass is then 1 listing: **3 requests per
  interval for the process that runs it and 1 for every other process** (at a 60-minute interval
  that is about 72 requests a day, against about 130,000 for an idle daemon). The first pass after
  a run finishes costs about 3 requests per segment of that run (9,249 for the 90-step run above),
  spread over a background thread. Off by default because it adds requests and background deletes
  to processes that should be cheap at rest, and because a webserver that scales to zero may never
  be up when a run is old enough; the scheduled job does not have either problem.

### Daemon demo: compaction while the webserver and the daemon run

`experiments/daemon_demo.py` has a `compact` phase at the end: it counts objects per prefix, runs
the CLI against the instance (`--min-age-seconds 30`, 35 s after the last run) while the webserver
and the daemon keep running, counts again, and checks through GraphQL that the logs of every run
that had finished, and the asset's partition stats, read the same.

### Upstream suites and smoke

| read mode | target | before (develop) | with compaction | wall time |
| --- | --- | --- | --- | ---: |
| buffer | emulator | 52 / 1 / 0, 110 / 17 / 23, 37 / 0 / 0 | the same | 138 s |
| flush | emulator | 52 / 1 / 0, 111 / 16 / 23, 37 / 0 / 0 | the same | 281 s |
| buffer | real GCS | 52 / 1 / 0, 110 / 17 / 23, 37 / 0 / 0 | the same | 537 s |
| flush | real GCS | 52 / 1 / 0, 111 / 16 / 23, 37 / 0 / 0 | the same | 490 s |
| buffer, every run compacted before every read (`COMPACT_EAGER=1`) | emulator | | the same | 97 s |
| flush, `COMPACT_EAGER=1` | emulator | | the same | 160 s |

Cells are run storage, event log, schedule storage. The failing tests are `develop`'s, name by
name, in all six; no upstream test changed outcome. `COMPACT_EAGER=1` (storage config
`compact_eager`, tests only) compacts every run directory before every read of the event log,
whatever the run's status and age (only segments whose marker already names them are taken, so
a writer between its write and its claim is never raced), so the suites read compacted objects,
compacted objects with late segments beside them, and repeated re-compactions: nothing broke.
`tests/test_compaction.py` passes on the emulator and real GCS in both modes (16 tests; one of
them, the CLI dry run, first failed on the emulator in flush mode because the slow host had let
the first run age past the 30 s it checked; the assertion now allows for that).

The smoke example passed on both targets: 4 runs SUCCESS with 16 / 18 / 21 / 23 events, 2
processes per multiprocess run, no timestamp inversion; 36 / 40 / 41 / 47 requests per job on the
emulator and 37 / 43 / 43 / 48 on real GCS (the write path is unchanged; within a few requests
of the earlier runs).

Daemon demo, all phases (21-partition backfill through the BackfillDaemon, a sensor and an
every-minute schedule still running, an asset check run), then the `compact` phase:

| target | pass | run directories compacted | segments and markers deleted | left: too young / not finished | objects, all prefixes | finished runs' logs and partition stats |
| --- | --- | ---: | ---: | --- | --- | --- |
| real GCS | 16.2 s, 584 requests | 24 of 26 | 170 + 170 | 2 / 0 | 568 -> 280 | unchanged (24 runs) |
| emulator, `backfill checks compact` only | 14.2 s, 536 requests | 22 of 23 | 156 + 156 | 1 / 0 | 402 -> 118 | unchanged (22 runs) |
| emulator, all phases | 6.7 s, 584 requests | 24 of 26 | 170 + 170 | 2 / 0 | 550 -> 256 | unchanged (24 runs) |

The directories left are the schedule's newest runs and the runless events the daemon keeps
writing (a `_runless` directory is compacted once it has been quiet for the age). The webserver
and the daemon logged no traceback, and every daemon stayed healthy. A first emulator run of all
phases reported "changed": the check compared the runs list, and the schedule had started a run
during the phase; the check now compares the runs that had finished before the pass, and the
emulator re-runs (above and all phases, below) pass.

### Other prefixes (item 8)

Objects per prefix after the workloads above (real GCS; the compaction experiment and the daemon
demo), and how each grows:

| prefix | after the experiment | after the demo | grows with | bounded by |
| --- | ---: | ---: | --- | --- |
| `events/` | 22 | 24 + segments of runs not yet compacted | runs | compaction: 1 object per run |
| `gens/` | 0 | markers of runs not yet compacted | segments | compaction deletes them (kept ones: see "Markers") |
| `runs/`, `by-id/` | 22, 22 | 25, 25 | runs | run deletion only (as in SQL storages) |
| `event-runs/` | 0 | 0 | runs with events and no run record | now deleted with the run's events (was left behind) |
| `assets/latest/`, `assets/status/` | 91, 0 | 3, 1 | asset keys | number of assets |
| `assets/wipes/` | 0 | 0 | wiped asset keys | number of assets |
| `snapshots/` | 4 | 7 | distinct job and execution plan snapshots | code versions, not runs |
| `backfills/` | 0 | 1 | backfills | backfill deletion only |
| `schedules/instigators/`, `schedules/tick-slots/` | | 2, 2 | schedules and sensors | number of instigators |
| `schedules/ticks/` | | 2 | ticks | retention purge, pages of 100 ("Tick volume": 30 objects for a 30 s sensor) |
| `schedules/evaluations/` | | 0 | automation evaluations | `purge_asset_evaluations` |
| `daemons/heartbeats/` | | 6 | | one per daemon type |
| `kv/`, `meta/`, `compaction/` | | 0 to a few | | fixed keys |

Fixed here: `delete_events` (so `delete_run`) left the claim markers of the deleted segments and
the run's `event-runs/` pointer behind; `wipe` left every marker. Both now delete them. What
remains unbounded is per run or per backfill (3 objects per compacted run: run object, pointer,
compacted events), which is the history itself and is only removed by deleting runs, as with the
SQL storages. Outside this package: dagster-gcp's compute log manager writes objects per step
(not used in these runs) and IO managers write per output; neither is compacted here.

### Limits and open points

- **Kept markers stay until the run is compacted again.** A marker kept because another segment
  had the same generation (an unrepaired loser elsewhere; about 1 segment in 6,000 at high write
  rates) is not revisited unless that run gets late events. Harmless, one small object each.
- **A run deleted while a pass compacts it** can get its compacted object back (the pass read
  the segments before the delete and writes after it). Rare (deletes are manual) and visible as a
  run directory with no run record; a later `delete_events` removes it.
- **Repair's own rewrite is not covered by the ordering argument.** `repair_unclaimed` writes a
  losing segment's events again under a writer-style name and then deletes the loser; that name
  can sort before the loser's, so one unlucky listing could miss both for an instant. The loser is
  ignored by readers anyway (its marker names another segment), so only the rewrite matters, and
  it exists before the delete. Unchanged by this work.
- **The pass reads every segment it compacts and deletes it and its marker**: about 3 requests per
  segment once per run, 9,249 for the 90-step run. Batch deletes (the JSON API batch endpoint)
  would cut the delete requests' latency, not their count.
- **Global reads still read one object per run** cold (see item 6); no per-day object.

## Freshness state (`get_freshness_state_records`)

**What a deployment showed.** The quiet stub above answered `get_freshness_state_records` with
`{}`. The FreshnessDaemon (Dagster 1.13.31, `dagster/_daemon/freshness.py`) evaluates every asset
every 30 seconds and stores a `FRESHNESS_STATE_CHANGE` event whenever the stored record is missing
or holds another state, so with no record it stored one event per asset per pass. On a deployed
on-demand instance with 163 assets and no freshness policies (every event UNKNOWN to
NOT_APPLICABLE) that was 320 to 340 new `_runless` segments a minute while the daemon ran, each
with a claim marker and a read of the asset's latest document. Two days' `_runless` compacted
objects held 8,767 and 9,973 events, all of them `FRESHNESS_STATE_CHANGE`, while the instance
had one run; one session's uncompacted `_runless` directory passed 10,000 segments
(it is never compacted while the daemon writes to it, since its newest segment is never 600 s
old). Every global event query lists and reads them: on the cold webserver (0.25 vCPU) the asset
graph's `AssetGraphLiveQuery` ran into the 300 s request timeout three times, and other requests
were refused (HTTP 429) for about five minutes, which also stalled the run timeline, the landing
page, although its own run-storage queries answer in under a second.

**What changed.** Layout v2 keeps the asset's latest `FRESHNESS_STATE_CHANGE` in its latest
document (`top.fresh`: storage id, timestamp, the serialized entry), filled by the same
compare-and-swap that keeps the other latest events, and answers
`get_freshness_state_records` with `FreshnessStateRecord.from_event_log_entry` of it, as the SQL
storages do from their latest such event. A document written before has no `top.fresh` and reads
as no record. Freshness state alone does not make an asset exist (`all_asset_keys`), and an asset
wipe clears it. Layout v1 answers from a scan of the event log. `tests/test_freshness.py` runs the
daemon's own iteration against the storage: the first pass stores one event per asset, further
passes store none, a pass after a state change stores exactly one, and a new instance (a daemon
started again) stores none. `python -m dagster_gcs_storage purge-freshness` (`purge.py`,
`tests/test_purge.py`) removes what older versions left: `_runless` objects whose every event is
a freshness change, with their markers; dry run by default.
