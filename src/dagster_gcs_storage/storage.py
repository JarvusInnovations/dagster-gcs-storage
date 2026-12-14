"""``GCSDagsterStorage``: the unified storage entry point wired through dagster.yaml.

    storage:
      custom:
        module: dagster_gcs_storage
        class: GCSDagsterStorage
        config:
          bucket: my-bucket
          prefix: dagster/prod
          layout: v2               # v2 (default) | v1
          event_id_scheme: generation  # v2: generation (default) | time | block
                                       # v1: time (default) | block | runseq
          flush_events: 50         # v2: flush the event buffer at this many events ...
          flush_seconds: 2.0       # ... or when the oldest buffered event is this old
          read_mode: buffer        # v2: buffer (reads include unflushed events, provisional
                                   # ids) | flush (flush before reading in the writer)
          settle_seconds: 0.5      # v2: cursor reads skip segments younger than this
          late_segments: deliver   # v2: deliver | log (segments seen below a passed cursor)
          relist_seconds: 600      # v2: how far below a cursor reads look for late segments
          compact_interval_minutes: 0     # v2: >0 starts a compaction pass from a process that
                                          # lists runs, at most once per this many minutes
          compact_min_age_seconds: 600    # v2: compact a finished run once its newest segment
                                          # is this old
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from dagster import Field, StringSource
from dagster._core.storage.base_storage import DagsterStorage
from dagster._serdes import ConfigurableClass, ConfigurableClassData

from dagster_gcs_storage.bucket import BucketStore, GCSBucketStore
from dagster_gcs_storage.compaction import DEFAULT_MIN_AGE_SECONDS, Opportunist, compact
from dagster_gcs_storage.event_log import GCSEventLogStorage
from dagster_gcs_storage.event_log_v2 import (
    DEFAULT_RELIST_SECONDS,
    DEFAULT_SETTLE_SECONDS,
    GCSEventLogStorageV2,
)
from dagster_gcs_storage.runs import GCSRunStorage
from dagster_gcs_storage.runs_v2 import GCSRunStorageV2, RunLocator
from dagster_gcs_storage.schedules import GCSScheduleStorage

if TYPE_CHECKING:
    from dagster._core.instance import DagsterInstance


class GCSDagsterStorage(DagsterStorage, ConfigurableClass):
    """Run, event log and schedule storage kept entirely in one GCS bucket."""

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        project: str | None = None,
        event_id_scheme: str | None = None,
        layout: str = "v2",
        flush_events: int = 50,
        flush_seconds: float = 2.0,
        read_mode: str = "buffer",
        settle_seconds: float = DEFAULT_SETTLE_SECONDS,
        late_segments: str = "deliver",
        relist_seconds: float = DEFAULT_RELIST_SECONDS,
        compact_interval_minutes: float = 0.0,
        compact_min_age_seconds: float = DEFAULT_MIN_AGE_SECONDS,
        compact_eager: bool = False,
        inst_data: ConfigurableClassData | None = None,
        store: BucketStore | None = None,
    ) -> None:
        self._inst_data = inst_data
        self.store = store or GCSBucketStore(bucket=bucket, prefix=prefix, project=project)
        self.layout = layout
        self.compactor: Opportunist | None = None
        self._run_storage: GCSRunStorage
        self._event_log_storage: GCSEventLogStorage
        if layout == "v2":
            locator = RunLocator(self.store)
            self._run_storage = GCSRunStorageV2(self.store, locator)
            self._event_log_storage = GCSEventLogStorageV2(
                self.store,
                id_scheme=event_id_scheme or "generation",
                flush_events=flush_events,
                flush_seconds=flush_seconds,
                locator=locator,
                read_mode=read_mode,
                settle_seconds=settle_seconds,
                late_segments=late_segments,
                relist_seconds=relist_seconds,
            )
            self._event_log_storage.compact_eager = compact_eager  # tests only
            if compact_interval_minutes and compact_interval_minutes > 0:
                self.compactor = Opportunist(
                    self._event_log_storage, self._run_storage,
                    interval_seconds=compact_interval_minutes * 60,
                    min_age_seconds=compact_min_age_seconds,
                )
                self._run_storage.on_list = self.compactor.poke
        elif layout == "v1":
            self._run_storage = GCSRunStorage(self.store)
            self._event_log_storage = GCSEventLogStorage(
                self.store, id_scheme=event_id_scheme or "time"
            )
        else:
            raise ValueError(f"unknown layout {layout!r}")
        self._schedule_storage = GCSScheduleStorage(self.store)
        super().__init__()

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls) -> Any:
        return {
            "bucket": StringSource,
            "prefix": Field(StringSource, is_required=False, default_value=""),
            "project": Field(StringSource, is_required=False),
            "event_id_scheme": Field(str, is_required=False),
            "layout": Field(str, is_required=False, default_value="v2"),
            "flush_events": Field(int, is_required=False, default_value=50),
            "flush_seconds": Field(float, is_required=False, default_value=2.0),
            "read_mode": Field(str, is_required=False, default_value="buffer"),
            "settle_seconds": Field(
                float, is_required=False, default_value=DEFAULT_SETTLE_SECONDS
            ),
            "late_segments": Field(str, is_required=False, default_value="deliver"),
            "relist_seconds": Field(
                float, is_required=False, default_value=DEFAULT_RELIST_SECONDS
            ),
            "compact_interval_minutes": Field(float, is_required=False, default_value=0.0),
            "compact_min_age_seconds": Field(
                float, is_required=False, default_value=DEFAULT_MIN_AGE_SECONDS
            ),
            # tests only: compact every run before every event read (age 0, any status)
            "compact_eager": Field(bool, is_required=False, default_value=False),
        }

    @classmethod
    def from_config_value(cls, inst_data: ConfigurableClassData, config_value: Any):  # ty: ignore[invalid-method-override]
        return cls(inst_data=inst_data, **config_value)

    def register_instance(self, instance: DagsterInstance) -> None:
        super().register_instance(instance)
        if not self._run_storage.has_instance:
            self._run_storage.register_instance(instance)
        if not self._event_log_storage.has_instance:
            self._event_log_storage.register_instance(instance)
        if not self._schedule_storage.has_instance:
            self._schedule_storage.register_instance(instance)

    @property
    def run_storage(self) -> GCSRunStorage:
        return self._run_storage

    @property
    def event_log_storage(self) -> GCSEventLogStorage:
        return self._event_log_storage

    @property
    def schedule_storage(self) -> GCSScheduleStorage:
        return self._schedule_storage

    def compact(self, **kwargs):
        """One compaction pass over this storage (``compaction.compact``)."""
        return compact(self, **kwargs)

    def dispose(self) -> None:
        self._event_log_storage.dispose()  # flushes buffered events first
        self._run_storage.dispose()
        self._schedule_storage.dispose()
