---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0003: Take event ids from the segment's GCS generation

Decided by the project owner. This record was written after the fact from pull requests #1 and
# 2 and `experiments/RESULTS.md`, "Experiment 3 on real GCS", "Layout v2" ("What changed and
why", "Event id encoding and its limits", "A. Generation ordering").

## Question

With several processes writing events at once (the multiprocess executor writes one run from
several processes), how should layout v2 assign event storage ids so a reader paging "after
cursor N" does not skip events?

## Constraints

- Real GCS allows about one write per second to one object name, so a shared counter on the
  write path caps throughput.
- Dagster's `store_event` returns nothing and no caller reads an id back from it, so the id is
  not needed at store time.
- Dagster's `EventLogCursor` assumes ids increase in commit order.
- Ids must fit a signed 64-bit integer.

## Options

Measured on real GCS with `experiments/stress_event_ids.py` (6 writers x 60 events, the
storage's retry on) for the v1 schemes, and `experiments/generation_order.py` for generations.

### A: `time` (assigned by the writer before the write)

- **Buys:** 1.00 requests per event, no shared object, about 55 to 60 events per second for 6
  writers.
- **Costs:** order follows client clocks and write latency: 84 out of order within the shared
  run and 8 per-run cursor skips of 360.

### B: `block` with N=100

- **Buys:** unique ids, unaffected by the per-object limit.
- **Costs:** 268 per-run cursor skips of 360 in the shared run: a slow writer holds a block it
  took earlier.

### C: `block` with N=1

- **Buys:** perfect order.
- **Costs:** 0.9 events per second for all 6 writers on real GCS, with over a thousand retried
  429s on the counter object.

### D: `runseq`

- **Buys:** perfect order under one writer per run.
- **Costs:** loses 52 of 360 events in a shared run even with 5 attempts; its run ordinals cannot
  be built from generations, so it does not work in v2.

### E: The segment's generation (`storage_id = generation * 1000 + line`)

- **Buys:** the server assigns the id when the write commits, so neither a client clock nor a
  slow writer can reorder it; no request and no shared object for ids. Real GCS: 0 happens-before
  order violations in about 1.45 million pairs.
- **Costs:** at most 1,000 lines per segment; fits int64 only while the generation is below
  9.22e15 (year 2262 for a microsecond clock); buffered events have no id until their flush, so
  reads in the writing process use provisional ids from 2**62 or flush first; the generation is
  taken about 15 ms before the write returns, and one segment of 5,160 became listable after a
  higher generation of the same run.

## Choice

E. An id assigned by the server at commit cannot be reordered by client clocks or by a slow writer
holding an id it took earlier, which is what made `time` and `block` skip events.

- A lost because its order depends on clocks and write latency.
- B lost because it reorders whole blocks within a run.
- C lost because one counter object cannot take one write per event on real GCS.
- D lost because it loses events in a shared run and cannot work with generation-sized ordinals.

`time` and `block` still work in v2 through `event_id_scheme`; `runseq` does not.

Consequences: two questions were left open by pull request #2 and became their own decisions.
The late segment led to the settle window ([0004](0004-settle-window-for-cursor-reads.md)), and
the open question whether generations can collide across object names was answered yes, which led
to claim markers ([0005](0005-create-only-generation-claim-markers.md)).

## Revisit if

- GCS stops issuing generations as increasing commit timestamps, or documents that it may.
- Segments need more than 1,000 events each, or the int64 limit comes within the life of a bucket.
