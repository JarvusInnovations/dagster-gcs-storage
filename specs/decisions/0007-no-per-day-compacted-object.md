---
status: accepted
date: 2026-12-05
supersedes: []
superseded_by:
governs: []
---

# 0007: Compact to one object per run, with no per-day merged object

Decided by the project owner. This record was written after the fact from pull request #12
("compact finished runs into one object per run") and `experiments/RESULTS.md`, "Compaction",
in particular "Global reads by date: no per-day object (item 6)".

## Question

After compaction, should finished runs also be merged across runs into one object per day, so a
cold global read (every event, an asset's history) reads fewer objects?

## Constraints

- The target deployment runs pipelines on demand or a few times a day.
- After compaction a cold global read is 1 listing of `events/` plus one GET per run, read 16 at a
  time: 23 requests and 3.7 s for 22 runs on real GCS, most of it spent downloading and
  deserializing, not on requests.
- `get_maximum_record_id` and cursor polls already read no compacted object, so they cost one
  listing whatever the history.

## Options

### A: One compacted object per run

- **Buys:** one merge per run directory, with crash and race rules already argued and tested.
- **Costs:** a cold global read pays one GET per run.

### B: Also merge runs into one object per day

- **Buys:** a cold global read needs one GET per day instead of one per run.
- **Costs:** does not cut the bytes to download and deserialize, where the time goes; needs a
  second, cross-run merge with its own crash and race rules.

## Choice

A. For the target, one object per run is enough, and B would add a second merge with its own crash
and race rules to save requests that are not where a cold global read spends its time.

- B lost because it does not reduce the download and deserialize cost and adds a cross-run merge.

Consequences: a deployment with thousands of runs pays one GET per run on a cold global read;
RESULTS lists this under the limits of compaction.

## Revisit if

- A deployment reaches thousands of runs and cold global reads become slow. RESULTS notes that an
  index per asset would then serve the asset pages better than one object per day.
