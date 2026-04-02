# Project Context

## What Housegate Is

Housegate is intended to become an open-source ClickHouse gateway/proxy focused on the native TCP protocol.

The current design direction is:

- native ClickHouse TCP protocol, not HTTP proxy first
- per-shard sidecar deployment
- shard-local replica routing and failover
- AST-based SQL rewrite through an external gRPC rewriter service
- ordered middleware/plugin chain for auth, rate limiting, concurrency, audit, metrics, and access control

## Source Of Truth

Primary design reference:

- `docs/architecture.md`

Condensed working summary:

- `codex.md`

## Non-Goals For v1

- HTTP-first proxy architecture
- regex-based SQL rewrite as core strategy
- query result caching
- proxy-side distributed join execution

## Current Stage

This repo is still in design-heavy phase. Most implementation structure described in `docs/architecture.md` does not exist yet.

That means every future task should clearly state which of these it is:

- design refinement
- repo scaffolding
- protocol implementation
- plugin framework work
- rewrite integration
- observability / ops support

## Architectural Invariants

- pass-through by default, selective parsing when needed
- parse `Hello` and `Query` packets when feature logic requires it
- avoid touching `Data` blocks unless there is a concrete reason
- keep routing concerns separate from rewrite concerns
- keep policy in proxy, AST mechanics in external rewriter
- keep plugin execution order explicit

## Expected Near-Term Implementation Order

1. single-shard single-replica TCP proxy
2. protocol correctness for handshake and query relay
3. backend connection pooling
4. multi-replica routing and health checks
5. plugin chain skeleton
6. gRPC rewrite integration
7. production hardening
