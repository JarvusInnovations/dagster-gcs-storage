---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0002: Make layout v2 the default and keep v1 only for comparison

Decided by the project owner. This record was written after the fact from pull request #2
("layout v2 with JSONL event segments, generation ids, date paths and latest asset objects"),
`experiments/RESULTS.md`, "Layout v2" (with "What real GCS changed" before it), and the README's
"Choosing a layout".

## Question

How should runs, events and asset lookups be laid out in the bucket: keep the first layout (one
object per run, one object per `store_event` call, counter objects), or move to a layout built
around what real GCS measured?

## Constraints

- Real GCS allows about one write per second to one object name after a burst of about ten
  (HTTP 429). Any design that funnels writes through one object is capped at that rate.
- Real-GCS latency is per request (37 ms median warm, 0.25 to 0.3 s for a cold process's first
  request), and cold reads are bound by client CPU per GET (about 4.5 ms each).
- The target deployment scales to zero, so cold reads are the common case.
- The two layouts name objects differently; a bucket prefix can hold only one.

## Options

### A: Keep layout v1

- **Buys:** already built and measured; every event is durable the moment `store_event` returns;
  ids are final at once.
- **Costs:** `meta/run_counter` caps `add_run` at about one run per second; a cold
  `get_runs(limit=25)` over 1,000 runs takes 5.9 s and 1,007 requests because order and filters
  live inside the run bodies; the latest materialization of one asset takes 5.3 s and 1,002
  requests because every asset lookup scans history; one request per event caps a writer at about
  13 events per second; event ids assigned before the write can be read out of order with several
  writers.

### B: Layout v2

Runs under date paths with indexed columns in object metadata and a create-only `by-id/<run_id>`
pointer whose generation is the run's storage id; events buffered per process and written as
immutable JSONL segments; a latest document per asset key.

- **Buys:** no shared object on the run or event write path; cold `get_runs(limit=25)` 0.76 s and
  31 requests, `get_runs_count` 0.69 s, latest materialization 0.28 s and 1 request; a 500-event
  run at 254 events per second and 0.054 requests per event; `add_run` in 2 requests.
- **Costs:** a hard kill loses the buffered events of that process (up to 2 s; SIGKILL lost 20 of
  20 buffered log lines in the crash test); buffered events read back with provisional ids that
  change after the flush (`read_mode: buffer`), or a write before reads (`read_mode: flush`); warm
  limited and filtered run queries re-list date prefixes and cost more than before; a latest
  document can lag about 1 s for other processes under a burst on one asset.

## Choice

B, as the default; `layout: v1` keeps A. Each part of v2 answers a measured cost of v1: segments
because one object per event meant one request per event and hundreds of GETs to read a run back;
date paths with listing metadata and the `by-id/` pointer because the counter capped `add_run`
and cold queries read every run body; the latest document because every asset lookup scanned the
whole event history.

- A lost on every cold read and on its run counter. It is kept for comparison (README, "Choosing a
  layout"), not as a supported alternative.

Consequences: the upstream event log suite lost one test in buffer mode
(`test_event_log_storage_watch`, provisional ids change after a flush) and kept its score in flush
mode; the critical events (run status, step results, asset events) are flushed at once so they are
durable before a run reports success. The event-id part of v2 has its own record,
[0003](0003-event-ids-from-segment-generations.md).

## Revisit if

- Real GCS stops limiting writes to a single object name, or cold reads stop being the common
  case, so the costs that ruled out v1 no longer apply.
- Warm filtered run queries become the dominant cost (pull request #2 noted that past-date
  listings could be cached).
