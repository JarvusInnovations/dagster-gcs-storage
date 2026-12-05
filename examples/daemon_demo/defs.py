"""Definitions for the daemon demo (experiments/daemon_demo.py).

One asset with 21 static multi-partition keys (3 regions x 7 days), the shape of the trial
pipeline, run with the in-process executor. Outputs go to Dagster's default filesystem IO manager
under $DAGSTER_HOME.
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


defs = dg.Definitions(assets=[grid_asset], executor=dg.in_process_executor)
