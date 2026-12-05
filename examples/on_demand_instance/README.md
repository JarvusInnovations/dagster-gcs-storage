# On-demand instance

Instance config (`dagster.yaml`) for the deployment this backend is for: Dagster's webserver,
daemon and code server on Cloud Run, each scaling to zero, with every piece of state in one GCS
bucket, so that nothing costs money while nothing runs.

| piece | where it lives |
| --- | --- |
| runs, event log, schedules, sensors, backfills, daemon heartbeats | `dagster_gcs_storage.GCSDagsterStorage`, under `dagster/state/` |
| step stdout and stderr | dagster-gcp's `GCSComputeLogManager`, under `dagster/compute-logs/` |
| asset outputs | your IO manager (for example dagster-gcp's `GCSPickleIOManager`) |
| run queue | `QueuedRunCoordinator`, drained by `dagster-daemon run` |

Every process reads the same file as `$DAGSTER_HOME/dagster.yaml` and the bucket name from
`DAGSTER_BUCKET`. The service accounts need to read, create and delete objects in the bucket.

**With a daemon** (this file as is): runs from the UI, schedules, sensors and backfills all go
through the queue, so the daemon has to be up whenever one of them should start. The daemon polls
the bucket while it is up, so it is the one piece that is not free while idle; scale it up for
the work (for example on a schedule from Cloud Scheduler) and down afterwards.

**Without a daemon**: switch `run_coordinator` to the `DefaultRunCoordinator` (commented in the
file). Runs launched from the UI start at once; schedules, sensors and backfills do not run.
Dagster 1.13 uses the QueuedRunCoordinator when `run_coordinator` is left out, so set it
explicitly.

Runs start as subprocesses of the code server (`DefaultRunLauncher`), so the code server's
Cloud Run service needs CPU allocated outside requests and a request timeout longer than the
longest run. What the backend supports and what it does not is listed in the top-level README,
"What a deployment needs".

**Compaction**: every finished run leaves many small event segments and claim markers until it
is compacted. Run `python -m dagster_gcs_storage compact` as a Cloud Run job with the same image
and `DAGSTER_HOME` (Cloud Scheduler, for example once a day), or set `compact_interval_minutes`
under the storage config so that a process that is up anyway (the daemon) compacts from time to
time. See "Compaction" in the top-level README.
