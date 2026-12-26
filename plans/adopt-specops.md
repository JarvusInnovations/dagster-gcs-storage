---
status: planned
depends: []
specs: []
---

# Plan: Extract the first specs from the README and the experiment results

## Scope

The project adopted specops after its first release. What should be true of the backend is
written today in `README.md` ("Status and limits", "Supported model", "Layout in the bucket",
"Compaction") and in `experiments/RESULTS.md`. This plan moves those statements into specs under
`specs/`, so each rule has one home and links to the decision record that explains it.

In scope, the specs to extract:

- **`specs/architecture.md`**: what the package is (a Dagster storage backend with run storage,
  event log and schedule storage in one bucket), the target deployment (on demand, scales to
  zero), the two layouts and that they do not read each other's data.
- **`specs/storage-layout.md`**: the object names of layout v2 (`by-id/`, `runs/YYYY/MM/DD/`,
  `events/YYYY/MM/DD/<run_id>/`, `_runless`, `event-runs/`, `assets/latest/`, `gens/`, compacted
  `~c-` objects, `backfills/`, `schedules/`, `daemons/`, `kv/`, `snapshots/`, `compaction/last`),
  which date a run and its events are keyed by, what each object holds and which writes are
  create-only or compare-and-swap. Layout v1 as the kept-for-comparison layout.
- **`specs/behaviors/event-ids-and-ordering.md`**: `storage_id = generation * 1000 + line`, the
  1,000-line segment cap, provisional ids for buffered events and the two read modes, that ids
  never change on compaction, the v1 schemes (`time` default, `block`, `runseq`) and run storage
  ids from the `by-id/` pointer's generation with ties broken by run id.
- **`specs/behaviors/concurrency.md`**: the single-writer-per-run model and what the multiprocess
  executor is allowed to do; the settle window and the server-clock lower bound it is measured
  against; the per-process re-list below a cursor and what holds across processes and restarts;
  generation claims and how readers decide a segment owns its generation; what a hard kill can
  lose and the flush thresholds; compaction's guarantee that every read returns the same records,
  ids and order before, during and after.
- **`specs/behaviors/experimental-status.md`** (or a section of `architecture.md`): the supported
  Dagster range and how a release joins it, what is not supported (concurrency pools, dynamic
  partitions, cross-partition data versions, high volume), the write-rate limit per object, and
  the known-failures list as the test gate.
- **`specs/principles.md`**: only principles the README and results already state decisively
  (for example: no shared object on the routine write path, because real GCS allows about one
  write per second to one object name).

Out of scope: any change to product code, tests or experiments; new measurements; specs for
behavior the README and results do not already state (raise an issue instead).

## Implements

No spec exists yet; this plan creates them. Each spec above, once written, goes in this plan's
`specs:` field.

## Approach

1. Write each spec from the current README and `experiments/RESULTS.md`, stating rules, not
   measurements. Cite the RESULTS section a rule rests on instead of copying its numbers.
2. Link each governed rule in one line to its decision record. The records were accepted with
   `governs: []` because no spec existed yet, and accepted records are frozen, so the link runs
   from the spec to the record only.
3. Trim the README sections whose rules moved into specs down to a user-facing summary that
   points at the spec, so the rule keeps one home.
4. Read each spec against `src/dagster_gcs_storage/` (or set up the spec drift auditor from the
   skill's references and run it) to confirm each spec matches the code.

Decisions the specs must link to:
[0001 time as the v1 event-id default](../specs/decisions/0001-time-event-ids-as-v1-default.md),
[0002 layout v2 over v1](../specs/decisions/0002-layout-v2-over-v1.md),
[0003 event ids from segment generations](../specs/decisions/0003-event-ids-from-segment-generations.md),
[0004 settle window for cursor reads](../specs/decisions/0004-settle-window-for-cursor-reads.md),
[0005 create-only generation claim markers](../specs/decisions/0005-create-only-generation-claim-markers.md),
[0006 per-process re-list below the cursor](../specs/decisions/0006-per-process-relist-below-cursor.md),
[0007 no per-day merged object](../specs/decisions/0007-no-per-day-compacted-object.md).

## Validation

- [ ] Each spec listed in Scope exists and is listed in this plan's `specs:` field
- [ ] Every rule taken from a decision has a one-line link to its record
- [ ] A read of each spec against `src/dagster_gcs_storage/` finds no conflict, or each conflict
      is filed as an issue
- [ ] The README points at the specs for the rules that moved
- [ ] `.agents/skills/specops/scripts/specops` and `specops decisions` show no warnings
- [ ] CI passes

## Risks / unknowns

- **Measurements mistaken for rules.** RESULTS mixes what was measured with what the code
  guarantees. A spec states only the guarantee; a number such as the 203 ms worst-case lateness
  stays in RESULTS.
- **README and specs drifting.** Until step 3 is done the same rule is written twice.

## Notes

## Follow-ups
