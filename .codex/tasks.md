# Tasks

Use this file as a lightweight backlog and current-session tracker.

## Template

```md
## Task: <short name>
- Type: docs | scaffold | protocol | routing | rewrite | plugin | ops | test
- Status: todo | doing | blocked | done
- Why: <why this matters now>
- Scope: <files / modules / boundaries>
- Constraints: <hard constraints>
- Verification: <how success is checked>
- Notes: <risks / follow-ups>
```

## Suggested Initial Backlog

## Task: repo scaffolding
- Type: scaffold
- Status: todo
- Why: turn the design doc into a buildable Go project skeleton
- Scope: `cmd/`, `pkg/`, `internal/`, `configs/`, `README.md`, `go.mod`
- Constraints: keep package layout aligned with `docs/architecture.md`
- Verification: project tree exists and builds at skeleton level
- Notes: no protocol implementation required yet

## Task: protocol MVP plan
- Type: protocol
- Status: todo
- Why: de-risk ClickHouse native protocol handling
- Scope: handshake, query, exception, end-of-stream packet coverage
- Constraints: pass-through first, no unnecessary full parsing
- Verification: mock server integration tests
- Notes: treat compression separately

## Task: rewrite integration contract
- Type: rewrite
- Status: todo
- Why: define proxy-to-rewriter interface before implementation
- Scope: `Rewriter`, `RewriteArgs`, operator pipeline, fail-open behavior
- Constraints: keep AST parsing out of the proxy
- Verification: interface doc plus config example
- Notes: latency budget must stay visible
