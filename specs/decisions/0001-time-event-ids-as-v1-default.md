---
status: accepted
date: 2026-12-04
supersedes: []
superseded_by:
governs: []
---

# 0001: Use time-based event ids as the default scheme in layout v1

Decided by the project owner. This record was written after the fact from commit 209f46e
("make the time-based event id scheme the default") and `experiments/RESULTS.md`, "Experiment 3:
event ordering and the event log"; no pull request carried the decision.

## Question

In the first layout, where every `store_event` call writes one object and the id is assigned
before the write, which event id scheme should be the default when several processes write at
once?

## Constraints

- The supported model is one writer per run, but Dagster's multiprocess executor writes one run
  from several processes, so that shape has to work.
- A create-only write rejects a taken id; a rejected write raises out of `store_event` in a step
  worker unless it is retried.
- Real GCS throttles sustained writes to one object name (documented at about one per second);
  the emulator does not model that.
- Measured with `experiments/stress_event_ids.py`: 6 writers x 60 events, same run and different
  runs, on the emulator, with and without the storage's retry.

## Options

### A: `time` (a timestamp with a random suffix)

- **Buys:** no request and no shared object for ids (1.00 requests per event); only events written
  within a few milliseconds of each other reorder (32 to 45 per-run cursor skips of 360 in the
  multiprocess shape).
- **Costs:** uniqueness is probabilistic (two writers drawing the same 10-bit suffix in the same
  microsecond; a collision inside one run is caught by the create-only write and retried); ids are
  large (about 1.8e18); order depends on clocks, so writers on hosts with skewed clocks reorder
  more; fails 3 upstream tests that expect dense small ids.

### B: `block` with N=100 (a compare-and-swap counter hands out blocks of 100)

- **Buys:** guaranteed-unique ids; one counter write per 100 events per process; passes the 3
  dense-id upstream tests.
- **Costs:** reorders whole blocks: 226 to 284 per-run cursor skips of 360 in the multiprocess
  shape, so a live tail by cursor misses them until a full reload; the smoke run showed 1
  timestamp inversion per multiprocess run.

### C: `block` with N=1 (one counter compare-and-swap per event)

- **Buys:** near-perfect order (0 to 1 out of order).
- **Costs:** 7.7 to 8.7 requests per event, all on one object, which real GCS's per-object write
  limit would not sustain.

### D: `runseq` (a per-run sequence seeded from the stored maximum)

- **Buys:** perfect order within a run when one process writes it.
- **Costs:** in a shared run every process seeds from the same maximum: 274 of 360 writes rejected
  without retry, and 73 events still lost with 5 attempts at 6.19 requests per event.

## Choice

A, `time`. Every scheme keeps each run's log in order under one writer per run, so the choice came
down to cost and to the multiprocess executor's shape. There `time` costs nothing per event,
touches no shared object and reorders only near-simultaneous events.

- B lost because it reorders most of a multiprocess run, which a cursor tail misses. It stays the
  fallback for an operator who wants guaranteed-unique ids.
- C lost because it funnels every event through one object.
- D lost because it collides and loses events when several processes write one run.

Consequences: the upstream event log suite keeps 3 failures that only dense ids pass, and later
real-GCS runs measured C at 0.9 events per second, so C was never exposed as a config value.

## Revisit if

- Writers run on hosts whose clocks are not synchronized, so time order stops tracking commit order.
- An id scheme appears that is assigned at commit, not before the write. (Layout v2 took that path;
  see [0003](0003-event-ids-from-segment-generations.md).)
