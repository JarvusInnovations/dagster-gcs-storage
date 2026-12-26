---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0006: Re-list below the cursor per process for segments later than the settle window

Decided by the project owner. This record was written after the fact from pull request #7
("cursor reads that stay correct beyond the settle window") and `experiments/RESULTS.md`, "Cursor
reads without a time bound".

## Question

The settle window ([0004](0004-settle-window-for-cursor-reads.md)) makes a cursor safe only
against lateness shorter than the window. How should cursor reads handle a segment that becomes
visible later than that?

## Constraints

- GCS lists by name, not by generation, so a run read already lists the whole run directory and a
  global read the whole `events/` prefix.
- A fresh process starts from an integer cursor and has no record of what an earlier process
  returned.
- Dagster's auto-reexecution daemon asserts that the new `max()` id is above its old cursor, so a
  global result made only of late events would fail that check.
- A write that has not committed after the client's request timeout (60 s by default in
  `google-cloud-storage`) has been given up by the writer, whose flush then fails.

## Options

### A: Keep the window alone (with the earlier detector)

- **Buys:** nothing new to build or remember.
- **Costs:** with 5% of segments hidden for 2 s (four times the window), tails missed 131 and 121
  events on the emulator and 149 and 121 on real GCS; the earlier detector delivered only to run
  tails and only logged for global reads.

### B: Dagster's `default_run_scoped_event_tailer_offset`

The step-delegating executor re-reads `offset` storage ids below its cursor and drops ids in its
in-memory `seen_storage_ids`.

- **Buys:** already in Dagster; within one run worker it would do this for that worker's own tail.
- **Costs:** it does not help across a restart either, since `seen_storage_ids` is lost too; only
  that executor uses it, not `watch`, the GraphQL log queries or any global reader.

### C: Per scope, remember the segments returned and re-list below the cursor

Each process keeps, per scope (a run with an event-type filter, or a global query shape), the
names of segments its cursor reads returned, and every cursor read also looks `relist_seconds` of
generation below its cursor for visible segments not yet returned.

- **Buys:** within one process, a segment up to the stretch late is returned to each scope exactly
  once; covers every cursor reader in the process; costs no extra request, only the late segments'
  bodies.
- **Costs:** the guarantee holds only within one process; memory grows with the names kept per
  scope; late events arrive out of id order; a global consumer waiting on a held late event gets it
  only when a new event arrives in its scope.

## Choice

C, keeping the window as the fast path. It covers every cursor reader in the process at no extra
request, where B covers only one executor's tail and no more across a restart than C does. The
stretch is 600 s, ten times the client's request timeout. Global reads release late events only
together with an in-order one, to satisfy the reexecution daemon's check. Every cursor-read
consumer in the installed Dagster 1.13.31 was checked for tolerating late-first delivery; the
table is in RESULTS.

- A lost because it misses every segment later than the window.
- B lost because it serves one executor only and does not survive a restart; it is left at 0.

Consequences: `late_segments: log` now logs a late segment once, replacing the old detector; with
the re-list, tails missed 0 and duplicated 0 events on both targets under injected lateness. A
process that starts from an integer cursor relies on the settle window alone, and
`get_maximum_record_id` high-water users are not covered.

## Revisit if

- A consumer needs the guarantee across processes or restarts.
- A segment is seen becoming visible deeper than the 600 s stretch.
- Per-scope memory becomes a problem at the write rates of a real deployment.
