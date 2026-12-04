"""A job for the crash test: one materialization, LINES log lines, then a long sleep."""

import os
import time
from pathlib import Path

import dagster as dg

LINES = int(os.environ.get("CRASH_LINES", "20"))


@dg.op
def slow(context: dg.OpExecutionContext) -> None:
    context.log_event(dg.AssetMaterialization(asset_key="crash_early"))
    for i in range(LINES):
        context.log.info(f"line {i}")
    Path(os.environ["CRASH_MARKER"]).write_text(str(os.getpid()))
    time.sleep(120)


@dg.job(executor_def=dg.in_process_executor)
def crash_job() -> None:
    slow()
