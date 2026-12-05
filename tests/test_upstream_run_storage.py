"""Upstream TestRunStorage (vendored from dagster 1.13.31) against GCSRunStorage."""

import dagster as dg
import pytest
from conftest import record_requests
from run_storage import TestRunStorage


def gcs_instance(storage_config):
    return dg.instance_for_test(
        overrides={
            "storage": {
                "custom": {
                    "module": "dagster_gcs_storage",
                    "class": "GCSDagsterStorage",
                    "config": storage_config,
                }
            }
        }
    )


class TestGCSRunStorage(TestRunStorage):
    __test__ = True

    def supports_add_historical_run(self) -> bool:
        return True

    # Backfill filters the backend implements (backfills.py); the suite skips these by default.
    def supports_backfill_tags_filtering_queries(self) -> bool:
        return True

    def supports_backfill_job_name_filtering_queries(self) -> bool:
        return True

    def supports_backfill_id_filtering_queries(self) -> bool:
        return True

    def supports_backfills_count(self) -> bool:
        return True

    @pytest.fixture(name="instance", scope="function")
    def instance(self, storage_config):
        with gcs_instance(storage_config) as instance:
            yield instance
            record_requests(instance)

    @pytest.fixture(name="storage", scope="function")
    def run_storage(self, instance):
        yield instance.run_storage
