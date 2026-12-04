"""Run storage: one JSON object per run."""

from __future__ import annotations

from dagster._core.storage.runs.base import RunStorage

from dagster_gcs_storage._stubs import fill_abstract_with_stubs, stub
from dagster_gcs_storage.bucket import BucketStore


@fill_abstract_with_stubs
class GCSRunStorage(RunStorage):
    def __init__(self, store: BucketStore) -> None:
        self.store = store
        super().__init__()

    @stub("not implemented yet")
    def get_cursor_values(self, keys):  # DaemonCursorStorage, not enforced by ABC
        ...

    @stub("not implemented yet")
    def set_cursor_values(self, pairs):
        ...
