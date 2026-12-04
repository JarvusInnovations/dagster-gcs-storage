# Experiment results

The sections up to "End-to-end smoke" were measured against fake-gcs-server (in-memory backend,
docker, same host) driven through the real `google-cloud-storage` client. The "Real GCS" section
at the end repeats the probe, the suites and experiments 2 and 3 against a real GCS bucket in
us-east4, client in the US northeast, and lists what changed.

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
| 2026-12-04 | real GCS bucket, time ids (default) | 40 / 8 / 5 | 102 / 24 / 24 |
| 2026-12-04 | real GCS bucket, EVENT_ID_SCHEME=block | not run | 105 / 21 / 24 |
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
