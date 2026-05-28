---
'@electric-ax/agents-runtime': patch
---

Add an optional `fetchClient` field to `RuntimeRouterConfig`, `ProcessWakeConfig`, and `PullWakeRunnerConfig`. When provided, the runtime routes all outbound HTTP calls — entity-type registration, subscription registration, server-client requests, durable-stream reads/writes, claim callbacks, heartbeats, and the wake-done callback — through the custom fetch instead of `globalThis.fetch`. Use this to swap the transport (e.g. a Cloudflare Workers Service binding, custom retries, mTLS). For adding headers to outbound calls, continue to use `serverHeaders` / `claimHeaders`.
