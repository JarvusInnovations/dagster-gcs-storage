"""Definitions for the daemon demo (experiments/daemon_demo.py).

One asset with 21 static multi-partition keys (3 regions x 7 days), the shape of the trial
pipeline, run with the in-process executor. Outputs go to Dagster's default filesystem IO manager
under $DAGSTER_HOME. A schedule on the shortest cron (every minute) and a sensor that ticks every
30 s and always skips, both stopped until the demo starts them over GraphQL. An asset with two
checks, one that passes and one that fails.
"""

import time

import dagster as dg

REGIONS = ["east", "north", "west"]
DAYS = [f"d{i}" for i in range(1, 8)]

grid = dg.MultiPartitionsDefinition(
    {"region": dg.StaticPartitionsDefinition(REGIONS), "day": dg.StaticPartitionsDefinition(DAYS)}
)


@dg.asset(partitions_def=grid)
def grid_asset(context: dg.AssetExecutionContext) -> str:
    time.sleep(0.2)
    return context.partition_key


@dg.asset
def clock_asset() -> float:
    return time.time()


clock_job = dg.define_asset_job("clock_job", selection=[clock_asset])

every_minute = dg.ScheduleDefinition(name="every_minute", job=clock_job, cron_schedule="* * * * *")


@dg.sensor(name="every_30s", job=clock_job, minimum_interval_seconds=30)
def every_30s(context: dg.SensorEvaluationContext):
    return dg.SkipReason("nothing to do")


@dg.asset
def checked_asset() -> int:
    return 42


@dg.asset_check(asset=checked_asset)
def is_positive(checked_asset: int) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=checked_asset > 0, metadata={"value": checked_asset})


@dg.asset_check(asset=checked_asset)
def is_small(checked_asset: int) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=checked_asset < 10, metadata={"value": checked_asset})


checked_job = dg.define_asset_job("checked_job", selection=[checked_asset])

defs = dg.Definitions(
    assets=[grid_asset, clock_asset, checked_asset],
    asset_checks=[is_positive, is_small],
    jobs=[clock_job, checked_job],
    schedules=[every_minute],
    sensors=[every_30s],
    executor=dg.in_process_executor,
)
