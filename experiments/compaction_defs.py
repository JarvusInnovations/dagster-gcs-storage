"""Definitions for experiments/compaction.py.

``wide``: 90 assets in a chain of 9 layers of 10, run on the multiprocess executor (every step
in its own process, up to 8 at once), so one run has many writer processes, as a dbt project
materialized step by step does. Each step logs lines and records observations of its own
asset; an observation flushes the buffer at once, so each step leaves a few dozen small
segments, the shape a real deployment's 90-step run left (about 4,500 segments and as many
claim markers).

``daily``: one asset with 21 static partitions, in-process executor, one run per partition (a
21-partition backfill's runs).
"""

import time

import dagster as dg

LAYERS, WIDTH = 9, 10
OBSERVATIONS = 30
LINES = 30


def make_layer(i: int, upstream: list[dg.AssetKey]) -> list[dg.AssetsDefinition]:
    out = []
    for j in range(WIDTH):
        name = f"m_{i}_{j}"

        @dg.asset(name=name, deps=upstream)
        def step(context) -> None:
            for k in range(max(OBSERVATIONS, LINES)):
                if k < LINES:
                    context.log.info(f"{context.asset_key.to_user_string()} line {k}")
                if k < OBSERVATIONS:
                    context.log_event(dg.AssetObservation(
                        asset_key=context.asset_key, metadata={"rows": k}))
                time.sleep(0.01)

        out.append(step)
    return out


wide_assets: list[dg.AssetsDefinition] = []
prev: list[dg.AssetKey] = []
for i in range(LAYERS):
    layer = make_layer(i, prev)
    wide_assets += layer
    prev = [a.key for a in layer]

daily_parts = dg.StaticPartitionsDefinition([f"p{n:02d}" for n in range(21)])


@dg.asset(partitions_def=daily_parts)
def daily(context) -> None:
    for k in range(10):
        context.log.info(f"daily {context.partition_key} line {k}")


defs = dg.Definitions(
    assets=[*wide_assets, daily],
    jobs=[
        dg.define_asset_job(
            "wide", selection=dg.AssetSelection.assets(*wide_assets),
            executor_def=dg.multiprocess_executor.configured({"max_concurrent": 8}),
        ),
        dg.define_asset_job("daily_job", selection=[daily], executor_def=dg.in_process_executor),
    ],
)
