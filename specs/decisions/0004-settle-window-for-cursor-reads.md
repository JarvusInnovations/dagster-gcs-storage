---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0004: Guard cursor reads with a settle window measured on the server's clock

Decided by the project owner. This record was written after the fact from pull requests #2
(its open question on late segments) and #3 ("settle window and late-segment detector for cursor
reads"), and `experiments/RESULTS.md`, "Late segments".

## Question

A segment whose write is still committing can carry a lower generation, and so lower storage
ids, than a segment a reader has already listed. How should cursor reads keep from skipping it?

## Constraints

- Measured on real GCS over 21,120 segments: the generation is taken a median 16 ms (max 203 ms)
  before the write returns, and the object becomes listable in between. Every late segment was
  still in flight when the listing that missed it started; no listing that started after a write
  returned ever missed it.
- Lateness of the late segments: 41.6 to 188.5 ms. No documented upper bound exists; a
  server-side stall could exceed any window.
- Writer hosts' clocks can be skewed or stepped.

## Options

These are the options pull request #2 and RESULTS name.

### A: A settle window, with a detector as the second line

Cursor reads and `get_maximum_record_id` return only segments at least `settle_seconds` old,
waiting once for the newest so a read right after a write still sees it; a detector logs segments
that show up below an id already passed and delivers them once to the next run tail.

- **Buys:** safe against the lateness that was measured, with a margin; no extra request; works
  for every reader, in any process.
- **Costs:** adds latency to every tail (about 0.6 to 0.9 s at p50 with 0.5 s); not safe against
  an arbitrary stall.

### B: Remember the segment names already returned

Stop treating the generation as a cursor and track which segments each reader has returned.

- **Buys:** needs no bound on lateness.
- **Costs:** holds only within one process; the RESULTS text notes the detector already does this
  within a process.

### C: Re-list a window below the cursor and drop ids already returned

Dagster's step-delegating executor supports this through
`default_run_scoped_event_tailer_offset`.

- **Buys:** needs no bound on lateness for that executor's tail.
- **Costs:** not named in the sources at this point.

## Choice

A, with a default of 0.5 s: 2.5 times the largest write-return-minus-generation measured (203 ms)
and 7.6 times its p99.9 (66 ms). The window is measured against a lower bound on the server's
clock built from Date headers and generations, never the host's wall clock, so a skewed or
stepped host clock cannot make a segment look older. Own writes wait too, because returning a
just-written segment at once could let the cursor pass another process's segment still
committing. The detector delivers late events to run tails, because a lost step success leaves a
run waiting, and only logs for global reads, whose consumers keep one cursor per query.

- B: reason not recorded for not building it at this point; the detector covered part of it
  within one process.
- C: reason not recorded at this point. Pull request #7 later gave one; see
  [0006](0006-per-process-relist-below-cursor.md).

Consequences: end to end on real GCS, tails missed 0 events in 60,480 deliveries with the window,
against 2 without it; the event log suite's wall time rose from 56 s to 69 s on the emulator with
no change in outcomes.

## Revisit if

- A write is measured taking longer than the window to become listable after its generation.
- Tail latency of half a second or more becomes a problem for a consumer.
