"""Thin bucket interface over the handful of object operations this backend uses.

Everything above this module talks to ``BucketStore`` only. ``GCSBucketStore`` is the one
implementation; it runs against real GCS or, in tests, against fake-gcs-server through
``STORAGE_EMULATOR_HOST``. Keys passed in and returned are relative to the configured prefix.
"""

from __future__ import annotations

import email.utils
import logging
import os
import random
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass


log = logging.getLogger(__name__)

#: a generation more than this far ahead of the Date-header bound is not taken as a clock sample
GENERATION_SAMPLE_SLACK = 2.0


class ServerClock:
    """A lower bound on the server's clock, kept against this host's monotonic clock.

    Every sample is a server time (seconds since the epoch) that the server had certainly reached
    when the sample was taken: the ``Date`` header of a response (whole seconds, truncated, so
    never ahead of the server), the generation of an object a write just created, or the
    generation of an object a listing just returned (GCS generations are microsecond commit
    timestamps). ``offset = sample - monotonic()`` taken when the response is handled is a lower
    bound on ``server time - monotonic()`` at any moment, before or after, because both clocks
    run at the same rate; the clock keeps the largest one. ``now()`` is then never ahead of the
    server, whatever the host's wall clock says: the host's wall clock is not used at all, so a
    skewed or stepped local clock cannot make a segment look older than it is. A sample taken
    late (response handled after it arrived) only makes the bound more conservative.

    Generation samples are tighter (microseconds, no truncation) but trust that generations are
    timestamps; one more than ``GENERATION_SAMPLE_SLACK`` seconds ahead of the Date-header bound
    is ignored (and logged once), so a change in how GCS assigns generations cannot push the
    bound ahead of the server.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._date_off: float | None = None
        self._gen_off: float | None = None
        self._warned = False
        self.samples = 0

    def observe_date(self, server_seconds: float, at: float | None = None) -> None:
        off = server_seconds - (time.monotonic() if at is None else at)
        with self._lock:
            self.samples += 1
            if self._date_off is None or off > self._date_off:
                self._date_off = off

    def observe_generation(self, generation: int, at: float | None = None) -> None:
        off = generation / 1e6 - (time.monotonic() if at is None else at)
        with self._lock:
            if self._date_off is not None and off > self._date_off + 1.0 + GENERATION_SAMPLE_SLACK:
                if not self._warned:
                    self._warned = True
                    log.warning(
                        "dagster-gcs-storage: object generation %s is not a timestamp near the "
                        "server's Date header; generations are not used as clock samples",
                        generation,
                    )
                return
            self.samples += 1
            if self._gen_off is None or off > self._gen_off:
                self._gen_off = off

    def offset(self) -> float | None:
        """Lower bound on server time minus ``time.monotonic()``, or None before any sample."""
        with self._lock:
            offs = [o for o in (self._date_off, self._gen_off) if o is not None]
        return max(offs) if offs else None

    def now(self, at: float | None = None) -> float | None:
        """Lower bound on the server's time (epoch seconds) at monotonic time ``at`` (default:
        now), or None before any sample."""
        off = self.offset()
        if off is None:
            return None
        return (time.monotonic() if at is None else at) + off


class PreconditionFailed(Exception):
    """A generation precondition did not hold (HTTP 412)."""


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    generation: int
    #: custom object metadata, as returned by the listing (None when the object has none)
    metadata: dict[str, str] | None = None


class RequestCounter:
    """Counts bucket API requests, by operation. Thread-safe."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counts: dict[str, int] = {}

    def add(self, op: str, n: int = 1) -> None:
        with self._lock:
            self.counts[op] = self.counts.get(op, 0) + n

    @property
    def total(self) -> int:
        """All requests sent, including retried ones. Tallies whose name starts with ``_`` are
        breakdowns of requests already counted, not requests of their own."""
        with self._lock:
            return sum(v for k, v in self.counts.items() if not k.startswith("_"))

    def reset(self) -> None:
        with self._lock:
            self.counts = {}


class BucketStore(ABC):
    #: thread pool size for read_many / delete_prefix
    read_workers = 16

    def __init__(self) -> None:
        self.requests = RequestCounter()
        #: lower bound on the server's clock; implementations feed it from their responses
        self.clock = ServerClock()

    def set_read_workers(self, n: int) -> None:
        self.read_workers = n

    @abstractmethod
    def read(self, key: str) -> tuple[bytes, int] | None:
        """Return (data, generation), or None if absent."""

    @abstractmethod
    def write(
        self,
        key: str,
        data: bytes,
        if_generation_match: int | None = None,
        metadata: dict[str, str] | None = None,
    ) -> int:
        """Write and return the new generation.

        ``if_generation_match=0`` means create-only. Raises PreconditionFailed when the
        precondition does not hold. ``metadata`` is stored as custom object metadata, which
        listings return without reading the object.
        """

    @abstractmethod
    def delete(self, key: str) -> None:
        """Delete if present. Unconditional (the emulator ignores delete preconditions)."""

    @abstractmethod
    def list(
        self, prefix: str, start_offset: str | None = None, end_offset: str | None = None
    ) -> Iterator[ObjectInfo]:
        """List objects under prefix in lexicographic key order, from ``start_offset``
        (inclusive) to ``end_offset`` (exclusive) when given."""

    @abstractmethod
    def list_dirs(self, prefix: str) -> list[str]:
        """List immediate 'sub-directories' under prefix (delimiter '/')."""

    def read_many(self, keys: list[str]) -> dict[str, tuple[bytes, int] | None]:
        if not keys:
            return {}
        if len(keys) == 1:
            return {keys[0]: self.read(keys[0])}
        with ThreadPoolExecutor(max_workers=min(self.read_workers, len(keys))) as pool:
            return dict(zip(keys, pool.map(self.read, keys)))

    def delete_prefix(self, prefix: str) -> int:
        """Delete every object under prefix. Returns how many objects were listed."""
        keys = [o.key for o in self.list(prefix)]
        if not keys:
            return 0
        with ThreadPoolExecutor(max_workers=min(self.read_workers, len(keys))) as pool:
            list(pool.map(self.delete, keys))
        return len(keys)


class GCSBucketStore(BucketStore):
    """``google-cloud-storage`` implementation, for real GCS and fake-gcs-server.

    Real GCS limits writes to one object name to about one per second, with a short burst
    allowance, and answers a write over the limit with HTTP 429. A 429 means the write was not
    applied, so ``write`` retries it with exponential backoff (up to ``RATE_LIMIT_ATTEMPTS``).
    Other write errors are not retried: a retried conditional write that had in fact been
    applied would come back as a spurious 412.
    """

    RATE_LIMIT_ATTEMPTS = 12

    def __init__(self, bucket: str, prefix: str = "", project: str | None = None) -> None:
        super().__init__()
        from google.cloud import storage

        if os.environ.get("STORAGE_EMULATOR_HOST"):
            from google.auth.credentials import AnonymousCredentials

            self._client = storage.Client(
                project=project or "emulator", credentials=AnonymousCredentials()
            )
        else:
            self._client = storage.Client(project=project)
        self._bucket = self._client.bucket(bucket)
        # Every response (uploads, listings, reads) passes its Date header to the server clock.
        self._client._http.hooks.setdefault("response", []).append(self._on_response)
        self.bucket_name = bucket
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""

    def _on_response(self, response, *args, **kwargs):
        at = time.monotonic()
        date = response.headers.get("Date")
        if date:
            try:
                self.clock.observe_date(email.utils.parsedate_to_datetime(date).timestamp(), at)
            except (TypeError, ValueError):
                pass
        return response

    def _full(self, key: str) -> str:
        return self.prefix + key

    def _rel(self, name: str) -> str:
        return name[len(self.prefix) :]

    def read(self, key: str) -> tuple[bytes, int] | None:
        from google.api_core.exceptions import NotFound

        blob = self._bucket.blob(self._full(key))
        self.requests.add("read")
        try:
            data = blob.download_as_bytes()
        except NotFound:
            return None
        return data, int(blob.generation)

    def write(
        self,
        key: str,
        data: bytes,
        if_generation_match: int | None = None,
        metadata: dict[str, str] | None = None,
    ) -> int:
        from google.api_core.exceptions import PreconditionFailed as GPreconditionFailed
        from google.api_core.exceptions import TooManyRequests

        blob = self._bucket.blob(self._full(key))
        if metadata:
            blob.metadata = metadata
        for attempt in range(self.RATE_LIMIT_ATTEMPTS):
            self.requests.add("write")
            try:
                # retry=None: the library's own retry would also retry 5xx, where a conditional
                # write may have been applied (double-apply, or a spurious 412).
                blob.upload_from_string(
                    data,
                    content_type="application/octet-stream",
                    if_generation_match=if_generation_match,
                    retry=None,
                )
                gen = int(blob.generation)
                self.clock.observe_generation(gen)
                return gen
            except GPreconditionFailed as e:
                raise PreconditionFailed(key) from e
            except TooManyRequests:
                # Rate limited on this object: not applied, safe to retry after a backoff.
                self.requests.add("_write_429")  # already counted as a write
                if attempt == self.RATE_LIMIT_ATTEMPTS - 1:
                    raise
                time.sleep(min(8.0, 0.25 * (2**attempt)) * (0.5 + random.random()))
        raise AssertionError("unreachable")

    def delete(self, key: str) -> None:
        from google.api_core.exceptions import NotFound

        self.requests.add("delete")
        try:
            self._bucket.blob(self._full(key)).delete()
        except NotFound:
            pass

    def list(
        self, prefix: str, start_offset: str | None = None, end_offset: str | None = None
    ) -> Iterator[ObjectInfo]:
        kwargs = {"prefix": self._full(prefix)}
        if start_offset is not None:
            kwargs["start_offset"] = self._full(start_offset)
        if end_offset is not None:
            kwargs["end_offset"] = self._full(end_offset)
        it = self._client.list_blobs(self._bucket, **kwargs)
        for page in it.pages:
            self.requests.add("list")
            at = time.monotonic()
            infos = [ObjectInfo(self._rel(b.name), int(b.generation), b.metadata) for b in page]
            if infos:
                self.clock.observe_generation(max(o.generation for o in infos), at)
            yield from infos

    def list_dirs(self, prefix: str) -> list[str]:
        it = self._client.list_blobs(self._bucket, prefix=self._full(prefix), delimiter="/")
        out: list[str] = []
        for page in it.pages:
            self.requests.add("list")
            out.extend(self._rel(p) for p in page.prefixes)
        return sorted(out)
