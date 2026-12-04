# Vendored upstream test suites

Copied unmodified from the Dagster repository at tag `1.13.31` (the version pinned in
`pyproject.toml`), because these modules do not ship in the PyPI wheel:

| file | upstream path |
| --- | --- |
| `run_storage.py` | `python_modules/dagster/dagster_tests/storage_tests/utils/run_storage.py` |
| `event_log_storage.py` | `python_modules/dagster/dagster_tests/storage_tests/utils/event_log_storage.py` |
| `dagster_test/utils/data_factory.py` | `python_modules/dagster-test/dagster_test/utils/data_factory.py` |

Fetched with `curl` from `https://raw.githubusercontent.com/dagster-io/dagster/1.13.31/<path>`.
`dagster_test/__init__.py` and `dagster_test/utils/__init__.py` are empty files added here so the
import `from dagster_test.utils.data_factory import ...` resolves. `pytest` puts this directory on
`sys.path` (`pythonpath` in `pyproject.toml`). Apache-2.0, see `LICENSE`.

When bumping Dagster, re-fetch these at the new tag.
