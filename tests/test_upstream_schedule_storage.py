"""Upstream TestScheduleStorage (vendored from dagster 1.13.31) against GCSScheduleStorage."""

import pytest
from conftest import record_requests
from schedule_storage import TestScheduleStorage
from test_upstream_run_storage import gcs_instance


class TestGCSScheduleStorage(TestScheduleStorage):
    __test__ = True

    @pytest.fixture(name="instance", scope="function")
    def instance(self, storage_config):
        with gcs_instance(storage_config) as instance:
            yield instance
            record_requests(instance)

    @pytest.fixture(name="storage", scope="function")
    def schedule_storage(self, instance):
        yield instance.schedule_storage
