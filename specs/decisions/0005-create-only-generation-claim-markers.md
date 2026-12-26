---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0005: Claim each segment's generation with a create-only marker

Decided by the project owner. This record was written after the fact from pull requests #4
("generation collisions in layout v2 storage ids", the proposal) and #5 ("claim each segment
generation so storage ids are unique", the build), and `experiments/RESULTS.md`, "Generation
collisions" and "Generation claims".

## Question

Real GCS gives two objects the same generation when they commit in the same microsecond, so two
segments can hand out the same storage ids. How should layout v2 make storage ids unique?

## Constraints

- Measured with `experiments/generation_collisions.py`: 120,000 segment objects from 48
  concurrent writers at about 500 writes per second carried 119,937 distinct generations, so 63
  pairs collided. 34 pairs were inside one run directory, 29 across runs.
- Within a run, a collision means two events with one id: a cursor at that id skips the second,
  and `get_logs_for_all_runs_by_log_id`, which returns a dict by id, keeps one.
- A reader of one run lists only that run's directory, so it cannot see a rival segment in another
  run.
- The id has room for about 5,100 values per generation, of which 1,000 are lines.

## Options

### A: Claim each generation with a create-only marker

After a segment write returns generation `g`, create `gens/<g>` create-only, naming the segment.
On 412, write the same lines again under a new name and delete the loser; readers ignore a
segment whose generation is claimed by another name.

- **Buys:** removes the collision outright.
- **Costs:** one extra request per segment, about one more write latency per flush, one marker
  object per segment to clean up later; a writer killed between losing a claim and rewriting
  leaves a segment readers ignore.

### B: Spend id bits on a hash of the segment name

- **Buys:** no extra request.
- **Costs:** only makes a collision rarer; it does not remove it.

### C: Break ties by segment name at read time

- **Buys:** no extra request or object.
- **Costs:** cannot give global ids, because a reader of one run never lists the other run's
  segment.

## Choice

A, because it is the only option of the three that removes the collision. RESULTS ("Generation
collisions") names B and C as the cheaper changes that do not.

The build changed the proposal in two places:

- The proposal let a reader skip the marker read when a segment's generation is unique in its
  listing. That holds only for a listing that covers every segment, and a run read cannot see a
  cross-run rival. So run reads always learn the owner from a marker listing, and only complete
  listings use the uniqueness shortcut, after the settle window
  ([0004](0004-settle-window-for-cursor-reads.md)), which already assumes a segment is listable
  within the window of its generation.
- The proposal had the writer delete its marker once the window passed. The build keeps markers,
  because without its marker a leftover losing segment would be read again; compaction or a
  lifecycle rule may remove them only after `repair_unclaimed` has passed over those segments.

Run storage ids (the `by-id/` pointer's generation) can collide the same way but are not claimed,
because no consumer needs them unique; ties are broken by run id instead.

- B lost because a rarer collision is still a collision.
- C lost because per-run readers cannot see across runs, so ties broken by name cannot be global.

Consequences, measured on real GCS: 99,936 segments through the write path with 16 claims lost and
rewritten, and 0 duplicate ids, 0 events twice and 0 events missing for every reader; with claims
off, the same pilot gave duplicate ids to every reader. Requests per event at one event per
segment rose from 1.000 to 2.000, flush latency p50 from 133 to 152 ms to 257 to 289 ms, and the
smoke example from 31 to 38 to 36 to 44 requests per job. One residual case remains: two colliding
writers that both stall more than 30 s between write and claim.

## Revisit if

- GCS documents unique generations across object names.
- The extra write per segment becomes the limiting cost of the write path.
