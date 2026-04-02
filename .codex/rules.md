# Engineering Rules

## Default Operating Mode

Prefer small, composable, reviewable changes. Do not let broad ideas turn into broad edits.

## Architecture Guardrails

- Do not redesign the system into an HTTP-only proxy
- Do not replace AST rewriting with regex rewriting
- Do not mix shard-local routing logic with global coordination without making that boundary explicit
- Do not introduce full packet parsing on the hot path unless there is a measured need
- Do not couple plugin implementations tightly to transport details if a stable context object can carry the data

## Documentation Rules

- Keep `docs/architecture.md` as the detailed design source until superseded
- Keep `codex.md` concise and repo-global
- Use `.codex/` for execution guidance, prompts, and active planning
- When architecture changes, update docs in the same change set

## Coding Rules For Future Go Work

- prefer narrow interfaces over prematurely generic abstractions
- keep protocol parsing and business policy in separate packages
- keep hot-path allocations visible and intentional
- write integration-style tests for protocol behavior where mocks are insufficient
- use fail-open vs fail-close deliberately and document the choice

## Decision Rule

When a task creates tension between elegance and operability, prefer the more operable design unless it clearly harms correctness.
