"""Three ways to hand out the event log's global integer ``storage_id`` without SQL.

All three implement ``EventIdAllocator.allocate(run_id, n) -> list[int]``; ids returned by one
call are increasing. Which one a storage uses is the ``event_id_scheme`` config value.

block    Block-allocated from one counter object under compare-and-swap. A writer claims a block
         of ``block_size`` ids and hands them out locally; unused ids are skipped. Ids are
         unique as long as the CAS holds. One CAS round trip per block.
time     Microsecond wall clock shifted left 10 bits, plus a random 10-bit writer suffix chosen
         per process. Monotonic within a writer; no bucket requests. Unique unless two writers
         draw the same suffix and land on the same microsecond.
runseq   Run ordinal shifted left 24 bits, plus a per-run sequence kept in the writer's memory
         (seeded from the highest id already stored for the run). Correct only with exactly
         one writer per run.
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable

from dagster_gcs_storage.bucket import BucketStore, PreconditionFailed

EVENT_COUNTER_KEY = "meta/event_id_counter"
RUN_ORDINALS_PREFIX = "meta/run_ordinals/"
TIME_SUFFIX_BITS = 10
RUNSEQ_BITS = 24


class EventIdAllocator(ABC):
    name: str

    @abstractmethod
    def allocate(self, run_id: str, n: int) -> list[int]: ...

    def reset(self) -> None:
        """Forget local state (after a wipe)."""

    def on_conflict(self, run_id: str) -> None:
        """A create-only write found the id already taken in this run."""


class BlockIdAllocator(EventIdAllocator):
    name = "block"

    def __init__(self, store: BucketStore, block_size: int = 100, max_attempts: int = 50) -> None:
        self.store = store
        self.block_size = block_size
        self.max_attempts = max_attempts
        self._lock = threading.Lock()
        self._next = 0
        self._end = 0  # exclusive
        self._pid = os.getpid()
        self.cas_conflicts = 0

    def reset(self) -> None:
        with self._lock:
            self._next = self._end = 0

    def _claim(self, at_least: int) -> None:
        size = max(self.block_size, at_least)
        for attempt in range(self.max_attempts):
            got = self.store.read(EVENT_COUNTER_KEY)
            current, gen = (int(got[0]), got[1]) if got else (0, 0)
            try:
                self.store.write(EVENT_COUNTER_KEY, str(current + size).encode(), if_generation_match=gen)
            except PreconditionFailed:
                self.cas_conflicts += 1
                time.sleep(min(0.1, 0.002 * (2**attempt)) * random.random())
                continue
            self._next, self._end = current + 1, current + size + 1
            return
        raise RuntimeError(f"could not claim an id block after {self.max_attempts} attempts")

    def allocate(self, run_id: str, n: int) -> list[int]:
        with self._lock:
            if os.getpid() != self._pid:  # forked: never reuse the parent's block
                self._pid, self._next, self._end = os.getpid(), 0, 0
            if self._end - self._next < n:
                self._claim(n)
            ids = list(range(self._next, self._next + n))
            self._next += n
            return ids


class TimeIdAllocator(EventIdAllocator):
    name = "time"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pid = -1
        self._suffix = 0
        self._last_us = 0

    def allocate(self, run_id: str, n: int) -> list[int]:
        with self._lock:
            if os.getpid() != self._pid:
                self._pid = os.getpid()
                self._suffix = random.SystemRandom().randrange(1 << TIME_SUFFIX_BITS)
            out = []
            for _ in range(n):
                us = max(time.time_ns() // 1000, self._last_us + 1)
                self._last_us = us
                out.append((us << TIME_SUFFIX_BITS) | self._suffix)
            return out


class RunSeqIdAllocator(EventIdAllocator):
    name = "runseq"

    def __init__(
        self,
        store: BucketStore,
        run_ordinal: Callable[[str], int | None],
        max_stored_id: Callable[[str], int | None],
    ) -> None:
        self.store = store
        self._run_ordinal = run_ordinal
        self._max_stored_id = max_stored_id
        self._lock = threading.Lock()
        self._state: dict[str, tuple[int, int]] = {}  # run_id -> (ordinal, next seq)

    def reset(self) -> None:
        with self._lock:
            self._state.clear()

    def on_conflict(self, run_id: str) -> None:
        # Another writer is appending to this run: re-seed the sequence from what is stored.
        with self._lock:
            self._state.pop(run_id, None)

    def _ordinal(self, run_id: str) -> int:
        if not run_id:
            return 0
        found = self._run_ordinal(run_id)
        if found is not None:
            return found
        # Events for a run that is not in run storage: give it an ordinal of its own, once.
        key = RUN_ORDINALS_PREFIX + run_id
        got = self.store.read(key)
        if got:
            return json.loads(got[0])
        from dagster_gcs_storage.runs import RUN_COUNTER_KEY, cas_update

        new = int(cas_update(self.store, RUN_COUNTER_KEY, lambda d: str(int(d or b"0") + 1).encode()))  # type: ignore[arg-type]
        try:
            self.store.write(key, json.dumps(new).encode(), if_generation_match=0)
            return new
        except PreconditionFailed:
            return json.loads(self.store.read(key)[0])  # type: ignore[index]

    def allocate(self, run_id: str, n: int) -> list[int]:
        with self._lock:
            if run_id not in self._state:
                ordinal = self._ordinal(run_id)
                top = self._max_stored_id(run_id)
                seq = (top & ((1 << RUNSEQ_BITS) - 1)) + 1 if top is not None else 1
                self._state[run_id] = (ordinal, seq)
            ordinal, seq = self._state[run_id]
            self._state[run_id] = (ordinal, seq + n)
            return [(ordinal << RUNSEQ_BITS) | s for s in range(seq, seq + n)]
