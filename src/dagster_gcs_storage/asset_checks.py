"""Asset check execution reads, rebuilt from the stored check events.

The SQL storages keep an ``asset_check_executions`` table that ``store_event`` fills: a row per
``ASSET_CHECK_EVALUATION_PLANNED`` event (one per partition of a planned subset), updated in
place by the matching ``ASSET_CHECK_EVALUATION`` (same check, run and partition), or a new row
for an evaluation that was never planned. This backend writes no such index. The reads here
replay the same rules over the check events, read through ``get_event_records`` (so they see
what that sees, including, in layout v2, the writing process's buffered events), drop events from
before the asset's last wipe (the SQL storages delete the rows on a wipe), and return the same
records.

A row's id is the storage id of the event that created it, so ids follow event order and a
cursor is a storage id. The rows a planned event creates for several partitions share that id;
a cursor equal to it skips the siblings (the SQL storages give each row its own id).

Cost: two event queries (planned, evaluation), each of which lists the event segments, however
many checks are asked for, and one list of the wipe tombstones; no extra objects are written. That is the backend's global-query cost model, and is
fine for the low-volume deployments it targets.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from dagster._core.definitions.asset_key import AssetCheckKey, AssetKey
from dagster._core.event_api import EventRecordsFilter
from dagster._core.events import DagsterEventType
from dagster._core.events.log import EventLogEntry
from dagster._core.storage.asset_check_execution_record import (
    COMPLETED_ASSET_CHECK_EXECUTION_RECORD_STATUSES,
    AssetCheckExecutionRecord,
    AssetCheckExecutionRecordStatus,
    AssetCheckPartitionInfo,
)
from dagster._core.storage.event_log.base import AssetCheckSummaryRecord

PLANNED = DagsterEventType.ASSET_CHECK_EVALUATION_PLANNED
EVALUATION = DagsterEventType.ASSET_CHECK_EVALUATION


@dataclass
class _Row:
    id: int
    key: AssetCheckKey
    run_id: str
    partition: str | None
    status: AssetCheckExecutionRecordStatus
    event: EventLogEntry
    event_storage_id: int
    create_timestamp: float
    materialization_storage_id: int | None = None

    def record(self) -> AssetCheckExecutionRecord:
        return AssetCheckExecutionRecord(
            key=self.key,
            id=self.id,
            run_id=self.run_id,
            status=self.status,
            event=self.event,
            create_timestamp=self.create_timestamp,
            partition=self.partition,
        )


def _status(evaluation) -> AssetCheckExecutionRecordStatus:
    return (
        AssetCheckExecutionRecordStatus.SUCCEEDED
        if evaluation.passed
        else AssetCheckExecutionRecordStatus.FAILED
    )


class AssetCheckReadsMixin:
    """EventLogStorage asset check reads over ``get_event_records``."""

    SUPPORTS_ASSET_CHECKS = True

    def _check_rows(self, asset_keys: Sequence[AssetKey]) -> dict[AssetCheckKey, list[_Row]]:
        """Execution rows per check key of these assets, oldest first."""
        # Check events carry their asset key in the event data, not in DagsterEvent.asset_key,
        # so an asset_key filter would not match them: query by type, filter here.
        wanted = set(asset_keys)
        # An asset wipe hides the asset's check executions, as the SQL storages delete them.
        wipes = self._wipe_timestamps()  # type: ignore[attr-defined]
        records = []
        for et in (PLANNED, EVALUATION):
            for r in self.get_event_records(  # type: ignore[attr-defined]
                EventRecordsFilter(event_type=et), ascending=True
            ):
                de = r.event_log_entry.dagster_event
                ak = getattr(de.event_specific_data, "asset_key", None) if de else None
                if ak not in wanted:
                    continue
                if ak in wipes and r.event_log_entry.timestamp <= wipes[ak]:
                    continue
                records.append(r)
        # Layout v2 in buffer read mode returns this process's unwritten events with provisional
        # ids above every stored one; a flush between the two queries above can leave a planned
        # event provisional and its evaluation already stored. Map provisional ids to the stored
        # ids they became, so the replay sees the events in the order they were written.
        to_stored = getattr(self, "_cursor_value", None) or (lambda sid: sid)
        records = [(to_stored(r.storage_id), r) for r in records]
        records.sort(key=lambda sr: sr[0])
        rows: dict[AssetCheckKey, list[_Row]] = {}
        open_rows: dict[tuple[AssetCheckKey, str, str | None], _Row] = {}
        for sid, rec in records:
            entry = rec.event_log_entry
            de = entry.dagster_event
            if de is None:
                continue
            data = de.event_specific_data
            key = AssetCheckKey(data.asset_key, data.check_name)  # type: ignore[union-attr]
            if de.event_type == PLANNED:
                subset = data.partitions_subset  # type: ignore[union-attr]
                parts = subset.get_partition_keys() if subset else [None]
                for p in parts:
                    row = _Row(
                        id=sid,
                        key=key,
                        run_id=entry.run_id,
                        partition=p,
                        status=AssetCheckExecutionRecordStatus.PLANNED,
                        event=entry,
                        event_storage_id=sid,
                        create_timestamp=entry.timestamp,
                    )
                    rows.setdefault(key, []).append(row)
                    open_rows[(key, entry.run_id, p)] = row
            else:
                p = data.partition  # type: ignore[union-attr]
                target = data.target_materialization_data  # type: ignore[union-attr]
                row = open_rows.get((key, entry.run_id, p))
                if row is None:
                    row = _Row(
                        id=sid,
                        key=key,
                        run_id=entry.run_id,
                        partition=p,
                        status=_status(data),
                        event=entry,
                        event_storage_id=sid,
                        create_timestamp=entry.timestamp,
                    )
                    rows.setdefault(key, []).append(row)
                    open_rows[(key, entry.run_id, p)] = row
                row.status = _status(data)
                row.event = entry
                row.event_storage_id = sid
                row.materialization_storage_id = target.storage_id if target else None
        for rs in rows.values():
            rs.sort(key=lambda r: r.id)
        return rows

    @staticmethod
    def _partition_ok(row: _Row, partition_filter) -> bool:
        return partition_filter is None or row.partition == partition_filter.key

    def get_asset_check_execution_history(
        self, check_key, limit, cursor=None, status=None, partition_filter=None
    ) -> Sequence[AssetCheckExecutionRecord]:
        rows = self._check_rows([check_key.asset_key]).get(check_key, [])
        out = []
        for row in reversed(rows):
            if cursor and not row.id < cursor:
                continue
            if status and row.status not in status:
                continue
            if not self._partition_ok(row, partition_filter):
                continue
            out.append(row.record())
            if len(out) >= limit:
                break
        return out

    def get_latest_asset_check_execution_by_key(
        self, check_keys, partition_filter=None
    ) -> Mapping[AssetCheckKey, AssetCheckExecutionRecord]:
        if not check_keys:
            return {}
        by_key = self._check_rows([k.asset_key for k in check_keys])
        out = {}
        for k in check_keys:
            rows = [r for r in by_key.get(k, []) if self._partition_ok(r, partition_filter)]
            if rows:
                out[k] = rows[-1].record()
        return out

    def get_asset_check_summary_records(
        self, asset_check_keys
    ) -> Mapping[AssetCheckKey, AssetCheckSummaryRecord]:
        by_key = self._check_rows([k.asset_key for k in asset_check_keys])
        out = {}
        for k in asset_check_keys:
            rows = by_key.get(k, [])
            last = rows[-1] if rows else None
            completed = next(
                (
                    r
                    for r in reversed(rows)
                    if r.status in COMPLETED_ASSET_CHECK_EXECUTION_RECORD_STATUSES
                ),
                None,
            )
            out[k] = AssetCheckSummaryRecord(
                asset_check_key=k,
                last_check_execution_record=last.record() if last else None,
                last_run_id=last.run_id if last else None,
                last_completed_check_execution_record=completed.record() if completed else None,
            )
        return out

    def get_asset_check_partition_info(
        self, keys, after_storage_id=None, partition_keys=None
    ) -> Sequence[AssetCheckPartitionInfo]:
        by_key = self._check_rows([k.asset_key for k in keys])
        unpartitioned = self._get_latest_unpartitioned_materialization_storage_ids(  # type: ignore[attr-defined]
            list({k.asset_key for k in keys})
        )
        out = []
        for k in keys:
            latest: dict[str | None, _Row] = {}
            for r in by_key.get(k, []):
                if partition_keys is not None and r.partition not in partition_keys:
                    continue
                latest[r.partition] = r
            if not latest:
                continue
            mats = self.get_latest_storage_id_by_partition(  # type: ignore[attr-defined]
                k.asset_key, DagsterEventType.ASSET_MATERIALIZATION
            )
            for p, r in latest.items():
                mat = mats.get(p) if p is not None else None
                if (
                    after_storage_id is not None
                    and not r.event_storage_id > after_storage_id
                    and not (mat is not None and mat > after_storage_id)
                ):
                    continue
                out.append(
                    AssetCheckPartitionInfo(
                        check_key=k,
                        partition_key=p,
                        latest_execution_status=r.status,
                        latest_target_materialization_storage_id=r.materialization_storage_id,
                        latest_planned_run_id=r.run_id,
                        latest_check_event_storage_id=r.event_storage_id,
                        latest_materialization_storage_id=max(
                            filter(None, [mat, unpartitioned.get(k.asset_key)]), default=None
                        ),
                    )
                )
        return out
