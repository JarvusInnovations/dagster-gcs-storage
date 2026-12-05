"""Daemon heartbeats: one object per daemon type, overwritten on every heartbeat.

    daemons/heartbeats/<daemon type>   serialized DaemonHeartbeat; also in custom metadata when
                                       it fits, so that one listing returns them all

Each daemon writes its heartbeat about every 30 s (``add_daemon_heartbeat``: 1 write, to its own
object, so far below the one-write-per-second-per-object limit). ``get_daemon_heartbeats`` is 1
list request, plus a read for any heartbeat too large for metadata (one carrying long errors).
"""

from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import quote

from dagster._daemon.types import DaemonHeartbeat
from dagster._serdes import deserialize_value, serialize_value

from dagster_gcs_storage.bucket import BucketStore

HEARTBEATS_PREFIX = "daemons/heartbeats/"
HB_META = "dgh"
MAX_META = 7000


class HeartbeatMixin:
    """RunStorage daemon heartbeat methods over ``self.store``."""

    SUPPORTS_DAEMON_HEARTBEATS = True
    store: BucketStore

    def add_daemon_heartbeat(self, daemon_heartbeat: DaemonHeartbeat) -> None:
        body = serialize_value(daemon_heartbeat)
        self.store.write(
            HEARTBEATS_PREFIX + quote(daemon_heartbeat.daemon_type, safe=""),
            body.encode(),
            metadata={HB_META: body} if len(body) <= MAX_META else None,
        )

    def get_daemon_heartbeats(self) -> Mapping[str, DaemonHeartbeat]:
        out: dict[str, DaemonHeartbeat] = {}
        missing = []
        for o in self.store.list(HEARTBEATS_PREFIX):
            raw = (o.metadata or {}).get(HB_META)
            if raw:
                hb = deserialize_value(raw, DaemonHeartbeat)
                out[hb.daemon_type] = hb
            else:
                missing.append(o.key)
        for val in self.store.read_many(missing).values():
            if val is not None:
                hb = deserialize_value(val[0].decode(), DaemonHeartbeat)
                out[hb.daemon_type] = hb
        return out

    def wipe_daemon_heartbeats(self) -> None:
        self.store.delete_prefix(HEARTBEATS_PREFIX)
