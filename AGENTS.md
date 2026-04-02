# Housegate Codex Context

## Purpose

Housegate aims to be an open-source gateway/proxy for ClickHouse, centered on the native TCP protocol rather than HTTP translation.

The current source of truth is [architecture.md](/Users/uranuswch/Dev/housegate/docs/docs/architecture.md). This file is a compact working brief for Codex and other agents operating in this repository.

## Project Intent

- Act as a transparent ClickHouse native TCP proxy on port `9000`
- Run in a per-shard sidecar deployment model
- Support shard-local replica routing, health checking, and failover
- Provide AST-based SQL rewriting through an external gRPC `RewriterService`
- Expose an ordered plugin chain for auth, signing, rate limiting, concurrency control, audit, metrics, and access control
- Keep pass-through performance high, targeting near-zero-copy forwarding for packets that do not need inspection

## Non-Goals For v1

- HTTP proxying
- Query result caching
- Proxy-side distributed join execution

## Architectural Baseline

The design currently assumes:

1. The proxy does not parse all traffic eagerly.
2. `Hello` and `Query` packets are parsed when needed.
3. `Data`, `Progress`, and similar packets should stay in pass-through mode whenever possible.
4. SQL parsing and AST transforms are delegated to an external gRPC rewriter service.
5. Policy lives in the proxy; AST mechanics live in the rewriter backend.

Core modules expected by the design:

- `protocol`: native ClickHouse codec, packet parsing, compression handling
- `proxy`: listener, sessions, relay loop
- `cluster`: replica topology, health checks, pooling, routing
- `rewrite`: rewriter abstraction, operator pipeline, schema provider, plugin wrapper
- `plugin` and `plugins`: chain execution plus built-in middleware
- `config`: config model, validation, hot reload

## Rewrite Model

The rewrite subsystem is intentionally split into three layers:

- Operator layer: programmable policy and per-query decisions
- Rewriter interface: stable proxy-side abstraction
- RewriterService: external AST parser/transformer

Operators produce mergeable `RewriteArgs`, which are converted into `[]RewriteOption` and sent in a single gRPC rewrite call.

Default behavior should remain fail-open unless there is an explicit reason to fail closed.

## Recommended Implementation Order

When expanding this repository beyond docs, prefer this sequence:

1. MVP pass-through proxy for a single shard and single replica
2. Native protocol correctness for handshake, query, exception, and stream termination
3. Connection pooling and session lifecycle
4. Multi-replica health checking and shard-local routing
5. Plugin chain skeleton
6. gRPC rewriter integration
7. Built-in plugins such as auth, rate limit, concurrency, metrics, and audit
8. Production hardening: TLS, graceful shutdown, benchmarks, integration tests

## Performance Expectations

- Pass-through first, full parsing only when a feature requires it
- Prefer zero-copy or low-copy relay paths for large blocks
- Avoid decompressing and recompressing data blocks unless a plugin truly needs block contents
- Treat `<1ms p99` proxy hop overhead as a design target, not a nice-to-have

## Repo Guidance For Agents

- Treat `docs/architecture.md` as the primary design reference unless a newer design doc supersedes it
- Preserve the distinction between shard-local routing and optional cross-shard awareness
- Do not collapse the design into an HTTP proxy or MySQL-wire translation model
- Do not replace AST rewriting with regex rewriting in core architecture
- Keep plugin ordering explicit and deterministic
- Prefer clear interfaces and narrow modules over premature abstraction
- If code is added, keep config examples and docs in sync

## Current Repo State

At the moment this repository is documentation-heavy and appears to be in early design stage. The documented target layout includes Go packages such as `cmd/`, `pkg/`, `internal/`, `configs/`, and `docs/`, but most of that implementation has not been created yet.

## Open Design Risks To Keep Visible

- Compression negotiation strategy between client, proxy, and backend
- Correct propagation of query cancellation
- Rewriter availability and latency budget
- INSERT flow handling when SQL header is rewritten but data stream follows
- Coordination mechanism for peer proxies in multi-shard deployments

## Working Rule

If future tasks conflict with this summary, prefer the more detailed behavior in [architecture.md](/Users/uranuswch/Dev/housegate/docs/docs/architecture.md) and update this file to match.
