"""Asset partition status cache: one small object per asset.

    assets/status/<quoted asset key>   serialized AssetStatusCacheValue: the materialized, failed
                                       and in-progress partition subsets and the storage id they
                                       are current to

The SQL storages keep this value in a column of the asset row and return it on the asset record
(``AssetEntry.cached_status``); Dagster's own cache logic (``partition_status_cache``) starts
from it, fetches only what changed after its storage id, and writes it back when it changed. This
backend keeps it in its own object and puts it on the asset records it returns, so the same logic
runs unchanged. ``wipe_asset`` deletes the object, as SQL clears the column.

Without the cache, the webserver works out a partitioned asset's status from the event log on
every read: for a multi-partitioned asset it reads the tags of every materialization (a fresh
process lists and reads every event segment for that), then the runs of materializations that
never finished.

Cost: ``get_asset_records(keys)`` reads one status object per asset asked for, in parallel (a
404 for an asset that has none); ``get_asset_records()`` for all assets lists ``assets/status/``
once and reads the values not cached in process at their generation. A changed value is 1 write
to that asset's own object.
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from urllib.parse import quote

from dagster._core.storage.partition_status_cache import AssetStatusCacheValue
from dagster._serdes import deserialize_value, serialize_value

from dagster_gcs_storage.bucket import BucketStore

STATUS_PREFIX = "assets/status/"


def status_key(asset_key) -> str:
    return STATUS_PREFIX + quote(asset_key.to_string(), safe="")


class StatusCacheMixin:
    """EventLogStorage asset status cache methods over ``self.store`` (module docstring)."""

    store: BucketStore
    _status_lock = threading.Lock()

    def can_read_asset_status_cache(self) -> bool:
        return True

    def can_write_asset_status_cache(self) -> bool:
        return True

    def _status_values(self) -> dict:
        return self.__dict__.setdefault("_status_value_cache", {})

    def update_asset_cached_status_data(self, asset_key, cache_values) -> None:
        key = status_key(asset_key)
        gen = self.store.write(key, serialize_value(cache_values).encode())
        with self._status_lock:
            self._status_values()[key] = (gen, cache_values)

    def wipe_asset_cached_status(self, asset_key) -> None:
        key = status_key(asset_key)
        self.store.delete(key)
        with self._status_lock:
            self._status_values().pop(key, None)

    def _parse_status(self, key: str, data: bytes, gen: int) -> AssetStatusCacheValue | None:
        cache = self._status_values()
        with self._status_lock:
            hit = cache.get(key)
        if hit is not None and hit[0] == gen:
            return hit[1]
        try:
            value = deserialize_value(data.decode(), AssetStatusCacheValue)
        except Exception:
            return None  # unreadable: Dagster rebuilds it
        with self._status_lock:
            cache[key] = (gen, value)
        return value

    def _cached_statuses(self, asset_keys: Sequence | None) -> dict:
        """Stored status values keyed by status object key, for these assets (None: all)."""
        out: dict = {}
        if asset_keys is None:
            infos = list(self.store.list(STATUS_PREFIX))
            cache = self._status_values()
            with self._status_lock:
                stale = [o.key for o in infos if cache.get(o.key, (None,))[0] != o.generation]
                for o in infos:
                    if o.key not in stale:
                        out[o.key] = cache[o.key][1]
            got = self.store.read_many(stale)
        else:
            got = self.store.read_many([status_key(k) for k in dict.fromkeys(asset_keys)])
        for key, val in got.items():
            if val is not None:
                value = self._parse_status(key, *val)
                if value is not None:
                    out[key] = value
        return out

    @staticmethod
    def _status_for(statuses: dict, asset_key) -> AssetStatusCacheValue | None:
        return statuses.get(status_key(asset_key))
