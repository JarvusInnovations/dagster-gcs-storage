# Specs

`specs/` is the source of truth for what *should be true* of dagster-gcs-storage. The code is
brought into conformance with it, not the other way round. The method is the vendored
[specops](../.agents/skills/specops/SKILL.md) skill; read it before writing or changing a spec.

## State of this directory

The project adopted specops after its first release, so most of what should be true is still
written in `README.md` and `experiments/RESULTS.md` rather than here. Extracting it into specs is
tracked by [`plans/adopt-specops.md`](../plans/adopt-specops.md). Until a spec exists for an area,
the README's "Status and limits", "Supported model" and "Layout in the bucket" sections are the
nearest statement of intended behavior.

## Layout

```
specs/
├── README.md        # this file
└── decisions/       # decision records: the options weighed for one question, frozen once accepted
    └── NNNN-<slug>.md
```

Specs added by the adoption plan go beside `decisions/`, organized by what they describe (for
example the bucket layout, event ids and ordering, concurrency guarantees), not by when they were
written.

## Conventions

- A spec states **what** must be true (object names, id rules, ordering and visibility
  guarantees, what a call returns), not how the code achieves it.
- Every spec on `develop` is either implemented or carries a committed plan in `plans/`.
- When a rule came out of weighing real alternatives, it links in one line to its decision
  record in `decisions/`. The record holds the reasoning and the rejected options; the spec holds
  the rule. Where they disagree, the spec wins.
- Measurements stay in `experiments/RESULTS.md`; specs and decision records cite them rather than
  copy them.

List and check the decision records with `.agents/skills/specops/scripts/specops decisions`.
