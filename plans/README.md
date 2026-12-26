# Plans

Specs describe **state**: what should be true of the backend. Plans describe **motion**: one
chunk of work bringing the code (or the specs) to that state. Each plan is one file,
`plans/<slug>.md`, with frontmatter naming its status, the plans it depends on and the specs it
implements, and a body with Scope, Implements, Approach, Validation, Risks, Notes and Follow-ups.
A plan freezes at `done` once its pull request merges, as the record of what was built.

The full protocol (frontmatter, body template, status lifecycle, the closeout commit, the
follow-ups taxonomy) is in the vendored skill:
[`.agents/skills/specops/references/plans-protocol.md`](../.agents/skills/specops/references/plans-protocol.md).

This file keeps no status table or DAG drawing; both would go stale. Query them from the plan
frontmatter instead:

```bash
.agents/skills/specops/scripts/specops          # dashboard: ready, in progress, blocked, recently done
.agents/skills/specops/scripts/specops next     # what to work on next
.agents/skills/specops/scripts/specops dag      # Mermaid graph of the plans
```

The issue tracker, not `plans/`, is the backlog. A plan is written when its work starts.
