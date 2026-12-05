# dagster-gcs-storage

An experimental Dagster storage backend that keeps run storage and the event log in one Google
Cloud Storage bucket. No SQL database and no disk or block storage.

It is meant for low-volume pipelines that run on demand or a few times a year and scale to
zero between runs, where keeping a Postgres instance alive costs more than the pipeline.

## Status

**Experimental.** This repository is a set of experiments, not a supported package. See
[`experiments/RESULTS.md`](experiments/RESULTS.md) for what works, what is stubbed and what was
measured. Everything has been run against the `fake-gcs-server` emulator and against a real GCS
bucket; the upstream suite scores are the same on both. On real GCS, writes to one object name
are rate-limited to about one per second, so anything that funnels writes through a single
object (the run counter, the `block` event id counter) is capped at that rate.

## Supported model

- **Single writer per run.** Concurrent writers to one run are not a supported model, and the
  backend does not bring in SQL or block storage to support them. Dagster's multiprocess
  executor does write events for one run from several processes; see the event-id results in
  `RESULTS.md` for what that means here.
- **No daemon.** No schedules, sensors, backfills, run queue, concurrency pools or daemon
  heartbeats. Schedule storage is `None`.
- Reads list objects and filter in memory. That is fine for hundreds or a few thousand runs, not
  for high-volume deployments.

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
      event_id_scheme: time  # time (default) | block | runseq (see RESULTS.md)
```

The bucket is reached with Application Default Credentials. When `STORAGE_EMULATOR_HOST` is set,
the client talks to that emulator with anonymous credentials instead. Writes rate-limited by GCS
(HTTP 429) are retried with exponential backoff.

Asset outputs are not Dagster storage: to keep them in the bucket too, use a GCS IO manager such
as dagster-gcp's `GCSPickleIOManager` (the smoke example does).

## Layout in the bucket

```
runs/<run_id>.json                 one object per run
snapshots/<snapshot_id>            job and execution plan snapshots, content-addressed
kv/<key>                           daemon cursor key-value pairs
events/<run_id>/<storage_id>.json  one object per store_event / store_event_batch call
assets/wipes/<asset key>           asset wipe tombstones
meta/run_counter                   run ordinal counter (compare-and-swap)
meta/event_id_counter              event id block counter (compare-and-swap)
```

## Running the experiments

Requirements: [uv](https://docs.astral.sh/uv/), and Docker for the emulator.

Everything runs against one of two targets, picked by environment variable:

| target | set | notes |
| --- | --- | --- |
| fake-gcs-server emulator | `STORAGE_EMULATOR_HOST=http://127.0.0.1:4443` | default for `pytest`, which starts one in Docker if neither variable is set |
| a real GCS bucket | `DAGSTER_GCS_TEST_BUCKET=<bucket>` (and `STORAGE_EMULATOR_HOST` unset) | Application Default Credentials; each run writes under its own key prefix (`t/`, `bench/`, `stress/`, `smoke/`, `probe/` plus a timestamp and a random suffix) and deletes it when done. The bucket itself is never created, changed or deleted |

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
uv run python experiments/bench_runs.py          # experiment 2: get_runs cost at 10/100/1000 runs
uv run python experiments/stress_event_ids.py    # experiment 3: event id schemes under concurrency
uv run python examples/two_assets/smoke.py       # end-to-end materialization, both executors
```

## License

The vendored test suites in `tests/upstream/` are Dagster's, under Apache-2.0
(`tests/upstream/LICENSE`).
