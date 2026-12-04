"""Two assets, one partitioned, and jobs for both executors."""

import dagster as dg

letters = dg.StaticPartitionsDefinition(["a", "b"])


@dg.asset(partitions_def=letters)
def raw(context: dg.AssetExecutionContext) -> list[int]:
    return [ord(context.partition_key)] * 3


@dg.asset
def summary(raw: dict[str, list[int]]) -> int:
    return sum(sum(v) for v in raw.values())


defs = dg.Definitions(
    assets=[raw, summary],
    jobs=[
        dg.define_asset_job("raw_inproc", selection=[raw], executor_def=dg.in_process_executor),
        dg.define_asset_job("raw_multi", selection=[raw]),  # default: multiprocess executor
        dg.define_asset_job("summary_inproc", selection=[summary], executor_def=dg.in_process_executor),
        dg.define_asset_job("summary_multi", selection=[summary]),
    ],
)
