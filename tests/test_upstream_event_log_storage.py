"""Upstream TestEventLogStorage (vendored from dagster 1.13.31) against GCSEventLogStorage."""

import pytest
from event_log_storage import TestEventLogStorage
from test_upstream_run_storage import gcs_instance


class TestGCSEventLogStorage(TestEventLogStorage):
    __test__ = True

    @pytest.fixture(name="instance", scope="function")
    def instance(self, storage_config):
        with gcs_instance(storage_config) as instance:
            yield instance

    @pytest.fixture(name="storage", scope="function")
    def event_log_storage(self, instance):
        yield instance.event_log_storage
