"""``GCSDagsterStorage``: the unified storage entry point wired through dagster.yaml.

    storage:
      custom:
        module: dagster_gcs_storage
        class: GCSDagsterStorage
        config:
          bucket: my-bucket
          prefix: dagster/prod
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from dagster import Field, StringSource
from dagster._core.storage.base_storage import DagsterStorage
from dagster._serdes import ConfigurableClass, ConfigurableClassData

from dagster_gcs_storage.bucket import BucketStore, GCSBucketStore
from dagster_gcs_storage.event_log import GCSEventLogStorage
from dagster_gcs_storage.runs import GCSRunStorage

if TYPE_CHECKING:
    from dagster._core.instance import DagsterInstance


class GCSDagsterStorage(DagsterStorage, ConfigurableClass):
    """Run + event log storage kept entirely in one GCS bucket. No schedule storage."""

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        project: str | None = None,
        event_id_scheme: str = "block",
        inst_data: ConfigurableClassData | None = None,
        store: BucketStore | None = None,
    ) -> None:
        self._inst_data = inst_data
        self.store = store or GCSBucketStore(bucket=bucket, prefix=prefix, project=project)
        self._run_storage = GCSRunStorage(self.store)
        self._event_log_storage = GCSEventLogStorage(self.store, id_scheme=event_id_scheme)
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
            "event_id_scheme": Field(str, is_required=False, default_value="block"),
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

    @property
    def run_storage(self) -> GCSRunStorage:
        return self._run_storage

    @property
    def event_log_storage(self) -> GCSEventLogStorage:
        return self._event_log_storage

    @property
    def schedule_storage(self):  # type: ignore[override]
        # The instance accepts schedule_storage=None (instance/instance.py, opt_inst_param).
        # Schedules, sensors and the daemon are out of scope for this backend.
        return None

    def dispose(self) -> None:
        self._run_storage.dispose()
        self._event_log_storage.dispose()
