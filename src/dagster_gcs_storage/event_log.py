"""Event log storage: events appended as objects under events/<run_id>/."""

from __future__ import annotations

from dagster._core.storage.event_log.base import EventLogStorage

from dagster_gcs_storage._stubs import fill_abstract_with_stubs
from dagster_gcs_storage.bucket import BucketStore


@fill_abstract_with_stubs
class GCSEventLogStorage(EventLogStorage):
    def __init__(self, store: BucketStore, id_scheme: str = "block") -> None:
        self.store = store
        self.id_scheme = id_scheme
        super().__init__()

    @property
    def is_persistent(self) -> bool:
        return True

    def can_read_asset_status_cache(self) -> bool:
        return False

    def can_write_asset_status_cache(self) -> bool:
        return False
