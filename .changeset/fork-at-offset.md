---
'@electric-ax/agents-server': patch
---

feat: fork subtree at a stream offset

`forkSubtree` now accepts an optional `forkPoint: { mainOffset: string }` to fork the root entity's main stream at a specific durable-stream offset rather than always at head. The offset is an opaque token obtained from a prior stream read. Error and shared-state streams continue to fork at head. Passing `forkPoint` for a subtree with child entities is rejected with a 400.

The HTTP `POST /{type}/{id}/fork` route accepts the corresponding `fork_point: { main_offset }` body field.
