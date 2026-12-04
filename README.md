# dagster-gcs-storage

An experimental Dagster storage backend that keeps run storage and the event log in one Google
Cloud Storage bucket. No SQL database and no disk or block storage.

It is meant for low-volume pipelines that run on demand or a few times a year and scale to
zero between runs, where keeping a Postgres instance alive costs more than the pipeline.

## Status

**Experimental.** This repository is a set of experiments, not a supported package. See
[`experiments/RESULTS.md`](experiments/RESULTS.md) for what works, what is stubbed and what was
measured. It has only been run against the `fake-gcs-server` emulator, never a real bucket.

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
the client talks to that emulator with anonymous credentials instead.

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

Requirements: [uv](https://docs.astral.sh/uv/) and Docker.

```bash
uv sync

# Upstream Dagster storage test suites (vendored in tests/upstream/) against this backend.
# Starts fake-gcs-server in Docker for the session unless STORAGE_EMULATOR_HOST is set,
# and prints a per-suite passed/failed/skipped score.
uv run pytest -n 8
uv run python experiments/record_score.py "label"   # append the score to RESULTS.md

# The rest need an emulator running:
docker run -d --rm --name fake-gcs -p 127.0.0.1:4443:4443 fsouza/fake-gcs-server \
  -scheme http -backend memory -port 4443 -public-host 127.0.0.1:4443
export STORAGE_EMULATOR_HOST=http://127.0.0.1:4443

uv run python experiments/emulator_probe.py    # does the emulator enforce preconditions?
uv run python experiments/bench_runs.py        # experiment 2: get_runs cost at 10/100/1000 runs
uv run python experiments/stress_event_ids.py  # experiment 3: event id schemes under concurrency
uv run python examples/two_assets/smoke.py     # end-to-end materialization, both executors
```

## License

The vendored test suites in `tests/upstream/` are Dagster's, under Apache-2.0
(`tests/upstream/LICENSE`).
