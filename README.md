# dagster-gcs-storage

An experimental Dagster storage backend that keeps run storage and the event log in one Google
Cloud Storage bucket. No SQL database and no disk or block storage.

It is meant for low-volume pipelines that run on demand or a few times a year and scale to
zero between runs, where keeping a Postgres instance alive costs more than the pipeline.

## Status

**Experimental.** This repository is a set of experiments, not a supported package. See
[`experiments/RESULTS.md`](experiments/RESULTS.md) for what works, what is stubbed and what was
measured. Everything has been run against the `fake-gcs-server` emulator and against a real GCS
bucket. On real GCS, writes to one object name are rate-limited to about one per second after a
burst of about ten, so the default layout (v2) avoids funnelling routine writes through a single
object.

Two layouts are selectable with `layout`:

- **v2 (default):** runs under date paths with their indexed columns in object metadata, a
  create-only pointer per run id, no run counter object; events buffered per process and written
  as immutable JSONL segments, with ids taken from the segment's GCS generation; one small
  "latest" object per asset key for asset lookups.
- **v1:** one object per run and one object per `store_event` call, a run counter object, and
  event ids assigned before the write (`time`, `block` or `runseq`). Kept for comparison.

## Supported model

- **Single writer per run.** Concurrent writers to one run are not a supported model, and the
  backend does not bring in SQL or block storage to support them. Dagster's multiprocess
  executor does write events for one run from several processes; with v2 each process writes its
  own segments and ids follow segment commit order. On real GCS a segment's generation is taken
  about 15 ms before its write completes, so a segment still being written can carry a lower id
  than one a reader has already listed (26 of 21,120 concurrent segments were seen that way; see
  `RESULTS.md`, "Late segments"). Cursor reads wait out a **settle window**
  (`settle_seconds`, 0.5 s by default): they never return or pass a segment younger than that
  against the server's clock, which costs a tail about that much latency. That is the fast path.
  Beyond it, each process remembers which segments its cursor reads have returned, per run and
  event type filter and per global query shape. Every cursor read also looks `relist_seconds`
  (600 s) of generation below its cursor for visible segments it has not returned, and returns
  their events once, ahead of the in-order ones (`late_segments: deliver`; global reads hold them
  until they have a new event to send them with). So within one process a tail misses nothing
  that becomes visible up to 10 minutes late. A process that starts from an integer cursor has
  only the settle window (see `RESULTS.md`, "Cursor reads without a time bound"). A full re-read
  always sees every event.
- **Storage ids are unique (v2): every segment claims its generation.** Two segments that commit
  in the same microsecond get the same GCS generation (63 of 120,000 segments written by 48
  concurrent writers, about 500 writes per second). After each segment write the writer creates
  a create-only marker `gens/<generation>` naming the segment; a writer that loses that race
  writes the same events again under a new name and deletes the losing segment before `flush()`
  returns. Readers use a segment only when its marker names it, or when a listing of every
  segment shows its generation once and the settle window has passed. This costs one more write
  per segment and one marker listing per read of a run that has new segments from other
  processes; see `RESULTS.md`, "Generation claims". A writer killed between losing a claim and
  rewriting leaves a segment that readers ignore until `repair_unclaimed()` (not run
  automatically; compaction does it for the runs it compacts) writes it again. Compaction deletes
  the markers of the segments it replaces (see "Compaction").
- **Buffered events (v2).** Each process buffers events and writes them every `flush_events`
  events or `flush_seconds` seconds (50 and 2 s by default). Run status changes, step terminal
  events (success, failure, skip, retry) and asset materializations, observations and failed
  materializations are written at once, together with everything buffered before them, so they
  are durable before the run reports success. Everything else is written on the next flush, on
  `dispose()`, at interpreter exit and on SIGTERM. **A hard kill (SIGKILL, OOM kill, machine loss)
  loses up to `flush_seconds` of non-critical events (log lines, engine events) from the killed
  process**, and leaves the run in its last status (`STARTED`), as any Dagster storage would without
  run monitoring. Within the writing process, reads include its unwritten events
  (`read_mode: buffer`, with provisional ids that change once written) or write them first
  (`read_mode: flush`).
- **The daemon works.** Backfills, schedule storage (schedules, sensors, ticks, automation
  evaluations) and daemon heartbeats are kept in the bucket (see "Layout"), so `dagster-daemon
  run` drives backfills, schedules and sensors and the UI shows daemon health. A daemon that is
  up polls the bucket continuously; see `RESULTS.md`, "Daemon gaps". No concurrency pools.
- Reads list objects and filter in memory. v2 sorts and filters runs from listing metadata and
  reads only the run bodies it returns; event history queries list every segment, or one
  compacted object per run once runs are compacted. That is fine for hundreds or a few thousand
  runs, not for high-volume deployments.

## What a deployment needs

The target is a Dagster instance that costs nothing at rest: webserver, daemon and code server on
Cloud Run scaling to zero, all state in one bucket. `examples/on_demand_instance/` has the
instance config. What this backend now covers, and what it does not:

**Supported**

- Runs, run tags, snapshots, run groups, the run queue (QueuedRunCoordinator) and the daemon's
  cursor key-value store.
- The event log for one writer per run (several processes per run with the multiprocess
  executor, see "Supported model"), asset records, partitions materialized, planned and failed.
- Partition backfills (job and asset backfills) launched from the UI or GraphQL and run by the
  BackfillDaemon.
- Schedule storage: schedules and sensors (instigator state, ticks with retention purge),
  automation condition evaluations, so the scheduler, sensor and asset daemons run.
- Daemon heartbeats: the UI's daemon health page.
- Asset check reads: checks and their executions in the UI and GraphQL.
- The asset partition status cache, so a cold webserver reads a partitioned asset's status in a
  few requests (3 instead of 155 for 21 multi-partition keys, `RESULTS.md`).
- Concurrency reads answer "nothing configured" (no pool limits), so the queued run coordinator
  runs quietly.
- Freshness state: the latest `FRESHNESS_STATE_CHANGE` per asset is kept in the asset's latest
  document (`assets/latest/`), and `get_freshness_state_records` answers from it as the SQL
  storages do. The FreshnessDaemon evaluates every asset every 30 seconds and stores an event
  only when an asset's state changes. Versions before this answered "no record", so the daemon
  stored one event per asset on every pass (one segment and one claim marker each, about 330 a
  minute for 160 assets), and every global event query listed and read them. To remove the
  ones an older version left in a bucket, see "Freshness cleanup".
- Compute logs: not this package, but dagster-gcp's `GCSComputeLogManager` keeps them in the same
  bucket; asset outputs can go there through a GCS IO manager.

**Not supported**

- Concurrency pools (`concurrency.pools`, op or run pool limits): setting or claiming slots raises.
  Leave pool limits unset.
- Dynamic partitions (`DynamicPartitionsDefinition`): all five methods raise.
- Data version tracking across partitions (`get_updated_data_version_partitions`) raises, and
  so does `wipe_asset_partitions`.
- The asset check write-time check for duplicate planned events (the SQL storages raise from
  `store_event`).
- High volume. Every global query lists objects and filters in memory; storage ids are large
  (about 1.8e18), so anything that assumes small dense ids misreads them.

**What the deployment itself still has to provide**

- A daemon only when there is work for it: the QueuedRunCoordinator, schedules, sensors and
  backfills need `dagster-daemon run`, and a running daemon is not at rest (it polls the bucket:
  about 90 requests a minute on real GCS with nothing scheduled, more than half of them listings).
  Without a daemon use the DefaultRunCoordinator: UI runs start at once, nothing else does.
- Runs live in the code server's container (the default run launcher starts them as
  subprocesses), so the code server needs CPU allocated outside requests and a timeout longer
  than the longest run; a container stopped mid-run leaves the run STARTED unless the daemon's run
  monitoring is on to fail it.
- Waking the daemon for a schedule: the daemon is not a request-driven server, so something
  outside Dagster has to start it before a schedule is due (for example Cloud Scheduler starting a
  Cloud Run job that runs `dagster-daemon run` for a while).
- Compaction: a scheduled job that runs `python -m dagster_gcs_storage compact` (see
  "Compaction"), or the opt-in `compact_interval_minutes`. Without either, every finished run
  keeps its segments and claim markers.

## Configuration

```yaml
# dagster.yaml
storage:
  custom:
    module: dagster_gcs_storage
    class: GCSDagsterStorage
    config:
      bucket: my-bucket
      prefix: dagster        # optional; every object lives under this prefix
      layout: v2             # v2 (default) | v1
      event_id_scheme: generation  # v2: generation (default) | time | block
                                   # v1: time (default) | block | runseq (see RESULTS.md)
      flush_events: 50       # v2: write the event buffer at this many events ...
      flush_seconds: 2.0     # ... or when its oldest event is this old
      read_mode: buffer      # v2: buffer | flush (see "Supported model")
      settle_seconds: 0.5    # v2: cursor reads skip segments younger than this (0: off)
      late_segments: deliver # v2: deliver | log, for segments that appear below a passed cursor
      relist_seconds: 600    # v2: how far below its cursor a cursor read looks for them
      compact_interval_minutes: 0    # v2: >0 compacts from a process that lists runs (see "Compaction")
      compact_min_age_seconds: 600   # v2: compact a finished run once its newest segment is this old
```

The bucket is reached with Application Default Credentials. When `STORAGE_EMULATOR_HOST` is set,
the client talks to that emulator with anonymous credentials instead. Writes rate-limited by GCS
(HTTP 429) are retried with exponential backoff.

Asset outputs are not Dagster storage: to keep them in the bucket too, use a GCS IO manager such
as dagster-gcp's `GCSPickleIOManager` (the smoke example does).

## Compaction

Every flush writes a small segment and a claim marker, so a finished run leaves many small
objects (a 90-step multiprocess run: about 4,500 segments and 4,500 markers), and every read
that lists them pays for them. Compaction folds a finished run into one object and deletes its
segments and markers. Readers see exactly the same events, storage ids and order before, during
and after (`src/dagster_gcs_storage/compaction.py` has the layout, the reader rules and why
concurrent readers, crashes and two compactors at once are safe; `RESULTS.md`, "Compaction", the
measurements).

A run is compacted once it has finished (SUCCESS, FAILURE, CANCELED) and its newest segment is
`min_age_seconds` old (default 600 s, at least 30 s): the daemon and the webserver can still add
events to a run shortly after it ends. Events that arrive later still work; they sit beside the
compacted object until a later pass folds them in. A pass is safe at any time, next to running
writers and readers and other passes.

Run it in a deployment as a scheduled job (one pass, then exit):

```bash
python -m dagster_gcs_storage compact                     # storage from $DAGSTER_HOME/dagster.yaml
python -m dagster_gcs_storage compact --bucket my-bucket --prefix dagster [--min-age-seconds 600] [--dry-run]
```

for example a Cloud Run job with the same image and `DAGSTER_HOME` as the code server, started
by Cloud Scheduler once a day or after the pipeline's usual run time. It prints a JSON report
and exits 1 if a run directory failed (the next pass retries it). From Python:
`GCSDagsterStorage.compact(min_age_seconds=600)` or
`dagster_gcs_storage.compaction.compact_event_log(event_log_storage, run_storage)`.

Or, in a deployment that has a process up anyway, set `compact_interval_minutes`: a process
that lists runs (the daemon's run queue, the webserver's runs page) starts a pass in a
background thread at most once per interval, and across processes about once per interval (a
compare-and-swap on `compaction/last`). It is off by default because it adds requests to
processes that should be cheap at rest; see `RESULTS.md`, "Compaction", for what a pass costs.

## Freshness cleanup

Versions that did not record freshness state left one `FRESHNESS_STATE_CHANGE` event per asset
per FreshnessDaemon pass under `events/YYYY/MM/DD/_runless/` (as segments with claim markers, or
folded into compacted objects). Compaction keeps them, and every global event query still lists
and reads them. A one-time command removes them (layout v2):

```bash
python -m dagster_gcs_storage purge-freshness            # dry run (default): prints counts as JSON
python -m dagster_gcs_storage purge-freshness --delete   # deletes what the dry run counts
python -m dagster_gcs_storage purge-freshness --bucket my-bucket --prefix dagster [--min-age-seconds 600]
```

It reads every object in the `_runless` directories and deletes a segment or compacted object
only when every event in it is a `FRESHNESS_STATE_CHANGE`, together with the claim markers of the
deleted segments. An object holding any other event (an asset event reported without a run, a log
line) is kept whole and counted under `kept` / `kept_types`; nothing outside `_runless`
directories and nothing younger than `--min-age-seconds` (600 s by default, at least 30) is
touched. Run it after deploying a version that records freshness state, with the daemon stopped
(the instance scaled to zero, for example as a Cloud Run job with the code server's image and
`DAGSTER_HOME`): an older daemon writes new events as fast as they are deleted. Run the dry run
first and check its counts. The asset latest documents are not touched; the freshness state they
hold does not refer to the deleted objects.

## Layout in the bucket

Layout v2 (default):

```
by-id/<run_id>                               run pointer: date path; its generation is the run's storage_id
runs/YYYY/MM/DD/<run_id>.json                one object per run; indexed columns in custom metadata
events/YYYY/MM/DD/<run_id>/<writer>-<n>.jsonl  one immutable segment per flush per run
events/YYYY/MM/DD/_runless/<writer>-<n>.jsonl  events with no run
event-runs/<run_id>                          date of a run's events when the run has no by-id pointer
assets/latest/<asset key>                    latest materialization/observation/planned/failed, per partition;
                                             latest freshness state change
assets/wipes/<asset key>                     asset wipe tombstones
assets/status/<asset key>                    partition status cache value per asset
snapshots/<snapshot_id>                      job and execution plan snapshots, content-addressed
kv/<key>                                     daemon cursor key-value pairs
events/YYYY/MM/DD/<run_id>/~c-<g>-<n>-<hash>.jsonl  compacted run: replaces the run's segments, ids kept
gens/<generation>                            claim marker: names the segment that owns the generation
compaction/last                              when the last opportunistic compaction pass started
backfills/<backfill_id>.json                 one object per backfill; filter columns in custom metadata
schedules/instigators/<selector_id>.json     schedule and sensor state
schedules/tick-slots/<nnnn>                  tick id slot claimed by one schedule or sensor
schedules/ticks/<nnnn>/<first tick id>.json  ticks, up to 100 per object, compacted by retention purges
schedules/evaluations/<evaluation_id>.json   automation condition evaluations
daemons/heartbeats/<daemon type>             latest heartbeat per daemon
```

`YYYY/MM/DD` is the UTC date the run was added; a run that runs past midnight keeps its events
under that date. An event's `storage_id` is `generation(segment) * 1000 + line`. A compacted
object writes each event's storage id out, so ids do not change when a run is compacted.

Layout v1:

```
runs/<run_id>.json                 one object per run
events/<run_id>/<storage_id>.json  one object per store_event / store_event_batch call
assets/wipes/<asset key>           asset wipe tombstones
meta/run_counter                   run ordinal counter (compare-and-swap)
meta/event_id_counter              event id block counter (compare-and-swap)
snapshots/, kv/                    as above
```

## Running the experiments

Requirements: [uv](https://docs.astral.sh/uv/), and Docker for the emulator.

Everything runs against one of two targets, picked by environment variable:

| target | set | notes |
| --- | --- | --- |
| fake-gcs-server emulator | `STORAGE_EMULATOR_HOST=http://127.0.0.1:4443` | default for `pytest`, which starts one in Docker if neither variable is set |
| a real GCS bucket | `DAGSTER_GCS_TEST_BUCKET=<bucket>` (and `STORAGE_EMULATOR_HOST` unset) | Application Default Credentials; each run writes under its own key prefix (`t/`, `bench/`, `stress/`, `smoke/`, `probe/` plus a timestamp and a random suffix, all under `$DAGSTER_GCS_TEST_ROOT/` when that is set, so that several people can share a bucket) and deletes it when done. The bucket itself is never created, changed or deleted |

```bash
uv sync

# Upstream Dagster storage test suites (vendored in tests/upstream/) against this backend.
# Starts fake-gcs-server in Docker for the session unless STORAGE_EMULATOR_HOST or
# DAGSTER_GCS_TEST_BUCKET is set, and prints a per-suite passed/failed/skipped score.
uv run pytest -n 8
uv run python experiments/record_score.py "label"   # append the score to RESULTS.md

# The rest need a target: an emulator ...
docker run -d --rm --name fake-gcs -p 127.0.0.1:4443:4443 fsouza/fake-gcs-server \
  -scheme http -backend memory -port 4443 -public-host 127.0.0.1:4443
export STORAGE_EMULATOR_HOST=http://127.0.0.1:4443
# ... or a real bucket:
#   unset STORAGE_EMULATOR_HOST; export DAGSTER_GCS_TEST_BUCKET=<bucket>

uv run python experiments/precondition_probe.py  # preconditions, contention and rate limits
uv run python experiments/bench_runs.py          # experiment 2: get_runs cost at 10/100/1000 runs (v1)
uv run python experiments/stress_event_ids.py    # experiment 3: event id schemes under concurrency (v1)
uv run python experiments/generation_order.py    # v2 A: segment generations as an event cursor
uv run python experiments/cursor_tail.py         # late segments: cursor tails while writers run
uv run python experiments/claimed_ids.py         # generation claims: unique ids under concurrent writers
uv run python experiments/bench_v2.py            # v2 B and C: read and write costs, v1 against v2
uv run python experiments/crash_test.py          # v2 D: kill -9 and SIGTERM mid-run
uv run python examples/two_assets/smoke.py       # v2 F: end-to-end materialization, both executors
uv run python experiments/webserver_walk.py      # v2 G: read-only webserver queried through GraphQL
uv run python experiments/daemon_demo.py         # webserver + daemon driven over GraphQL (backfill, ...)
uv run python experiments/tick_cost.py 2 1       # sensor tick volume: requests per tick, tick objects
uv run python experiments/compaction.py 60       # 90-step run + 21 runs, compacted: objects and read costs

# Suites with the old layout, v2 flushing before reads, or every run compacted before each read:
LAYOUT=v1 uv run pytest -n 8
READ_MODE=flush uv run pytest -n 8
COMPACT_EAGER=1 uv run pytest -n 8
```

## License

The vendored test suites in `tests/upstream/` are Dagster's, under Apache-2.0
(`tests/upstream/LICENSE`).
