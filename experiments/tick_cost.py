"""Tick volume: what a sensor ticking every 30 s costs the schedule storage, in requests and objects.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/tick_cost.py [days] [retention days]

Drives ``GCSScheduleStorage`` the way the SensorDaemon does on every tick of one sensor (read the
latest tick, create a tick, update it to SKIPPED, write the instigator state with the new cursor,
purge skipped ticks older than the retention, 7 days by default as in Dagster) for ``days`` days
of simulated 30 s ticks (default 10, so the purge has something to do; a shorter retention
scales the run down and the purge behaves the same; tick timestamps are simulated, request counts
are real). One tick in 100 is a SUCCESS, which Dagster keeps forever.
Prints the requests per tick by call and kind and the number of tick objects at the end of each
day. Meant for the emulator: it writes far faster than one sensor would, and real GCS limits
writes to one object to about one per second.
"""

from __future__ import annotations

import collections
import sys
import time

from dagster._core.definitions.run_request import InstigatorType
from dagster._core.remote_origin import (
    ManagedGrpcPythonEnvCodeLocationOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.scheduler.instigation import (
    InstigatorState,
    InstigatorStatus,
    SensorInstigatorData,
    TickData,
    TickStatus,
)
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin

from dagster_gcs_storage import schedules
from dagster_gcs_storage.bucket import GCSBucketStore
from dagster_gcs_storage.schedules import GCSScheduleStorage
from dagster_gcs_storage.testing import bucket_for, delete_prefix, session_prefix, target_name

TICK = 30.0
DAY = 86400.0
RETENTION_DAYS = 7.0


def main() -> int:
    days = float(sys.argv[1]) if len(sys.argv) > 1 else 10
    retention = float(sys.argv[2]) if len(sys.argv) > 2 else RETENTION_DAYS
    bucket = bucket_for("dagster-gcs-storage-ticks")
    prefix = session_prefix("ticks")
    store = GCSBucketStore(bucket, prefix)
    storage = GCSScheduleStorage(store)
    # Simulated time: the purge throttle runs on the monotonic clock, so scale it to sim time.
    schedules.PURGE_INTERVAL = 0.0
    origin = RemoteRepositoryOrigin(
        ManagedGrpcPythonEnvCodeLocationOrigin(
            LoadableTargetOrigin(executable_path=sys.executable, module_name="m", attribute="d")
        ),
        "repo",
    ).get_instigator_origin("every_30s")
    state = InstigatorState(
        origin, InstigatorType.SENSOR, InstigatorStatus.RUNNING, SensorInstigatorData()
    )
    storage.add_instigator_state(state)
    sel, oid = state.selector_id, state.instigator_origin_id
    per_call: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)

    def counted(name, fn, *args, **kwargs):
        before = dict(store.requests.counts)
        out = fn(*args, **kwargs)
        for k, v in store.requests.counts.items():
            if not k.startswith("_") and v - before.get(k, 0):
                per_call[name][k] += v - before.get(k, 0)
        return out

    print(f"target: {target_name()}; {days} days of 30 s ticks, skipped ticks kept {retention} "
          f"days; prefix {prefix}", flush=True)
    start = time.time() - days * DAY
    n = int(days * DAY / TICK)
    last_purge = -1e18
    t0 = time.perf_counter()
    for i in range(n):
        ts = start + i * TICK
        counted("get_ticks(limit=1)", storage.get_ticks, oid, sel, limit=1)
        tick = counted(
            "create_tick",
            storage.create_tick,
            TickData(oid, "every_30s", InstigatorType.SENSOR, TickStatus.STARTED, ts,
                     selector_id=sel),
        )
        status = TickStatus.SUCCESS if i % 100 == 99 else TickStatus.SKIPPED
        counted("update_tick", storage.update_tick, tick.with_status(status))
        state = state.with_data(
            SensorInstigatorData(last_tick_timestamp=ts, cursor=str(i), last_sensor_start_timestamp=start)
        )
        counted("update_instigator_state", storage.update_instigator_state, state)
        # the daemon calls purge after every tick; the storage lists at most every
        # PURGE_INTERVAL (300 s): simulate that on simulated time
        if ts - last_purge >= 300:
            last_purge = ts
            counted(
                "purge_ticks",
                storage.purge_ticks,
                oid, sel, ts - retention * DAY, [TickStatus.SKIPPED],
            )
        if (i + 1) % int(DAY / TICK / 4) == 0:
            pages = [o for o in store.list(schedules.TICKS_PREFIX)]
            print(f"  day {(i + 1) * TICK / DAY:5.2f}: {i + 1} ticks, {len(pages)} tick "
                  f"objects, {sum(1 for _ in store.list(''))} objects in all", flush=True)
    elapsed = time.perf_counter() - t0
    kept = storage.get_ticks(oid, sel)
    print(f"\n{n} ticks in {elapsed:.0f} s; {len(kept)} ticks kept after purges")
    print("\n| call | requests per tick | by kind |")
    print("| --- | ---: | --- |")
    total = collections.Counter()
    for name, c in per_call.items():
        total.update(c)
        kinds = ", ".join(f"{k} {v / n:.3f}" for k, v in sorted(c.items()))
        print(f"| {name} | {sum(c.values()) / n:.3f} | {kinds} |")
    kinds = ", ".join(f"{k} {v / n:.3f}" for k, v in sorted(total.items()))
    print(f"| all | {sum(total.values()) / n:.3f} | {kinds} |")
    print(f"\ncleanup: deleted {delete_prefix(bucket, prefix)} objects under {prefix}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
