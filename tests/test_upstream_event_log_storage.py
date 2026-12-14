"""Upstream TestEventLogStorage (vendored from dagster 1.13.31) against GCSEventLogStorage."""

import pytest
from conftest import record_requests
from event_log_storage import TestEventLogStorage
from test_upstream_run_storage import gcs_instance


class TestGCSEventLogStorage(TestEventLogStorage):
    __test__ = True

    # Capability toggles the upstream suite offers; these match what the backend declares.
    def can_wipe_asset_partitions(self) -> bool:
        return False

    def can_write_cached_status(self) -> bool:
        return True  # status_cache.py

    @pytest.fixture(name="instance", scope="function")
    def instance(self, storage_config):
        with gcs_instance(storage_config) as instance:
            yield instance
            record_requests(instance)

    @pytest.fixture(name="storage", scope="function")
    def event_log_storage(self, instance):
        yield instance.event_log_storage
