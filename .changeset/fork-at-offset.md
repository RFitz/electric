---
'@electric-ax/agents-server': patch
---

feat: fork subtree at a stream offset with optional state bootstrap

`forkSubtree` now accepts two new options:

- `forkPoint: { mainOffset: string }` — fork the root entity's main stream at a specific durable-stream offset rather than always at head. Error and shared-state streams continue to fork at head. Rejected with a 400 for subtrees with child entities.
- `bootstrap: { state: Record<string, Array<{ key: string; row: unknown }>> }` — upsert state rows into the forked entity's main stream before the first wake, enabling atomic fork-and-mutate (e.g. pointing the fork at a new sandbox). Rows are validated against the entity type's state schema and written before reconciliation events so the handler sees bootstrapped state on its first run.

The HTTP `POST /{type}/{id}/fork` route accepts the corresponding `fork_point: { main_offset }` and `bootstrap: { state }` body fields.
