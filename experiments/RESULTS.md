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
<!-- scores:end -->
