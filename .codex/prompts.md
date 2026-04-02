# Prompt Patterns

These prompts are intended to reduce context loss across sessions.

## 1. Start A Scoped Task

```text
Read `docs/architecture.md`, `codex.md`, and `.codex/`.
Work on this task: <task>.

Constraints:
- stay aligned with the current TCP proxy architecture
- keep changes minimal and reviewable
- update docs if conventions change

Before editing, state:
1. task type
2. files you expect to touch
3. verification plan
```

## 2. Design Review

```text
Review the proposed change against `docs/architecture.md` and `.codex/rules.md`.
Focus on architectural regressions, hidden coupling, hot-path cost, and mismatch with project goals.
Do not optimize for politeness over clarity.
```

## 3. Scaffold Generation

```text
Generate only the minimum project skeleton needed for <scope>.
Do not implement speculative features.
Every created package or file must map back to `docs/architecture.md`.
```

## 4. Docs Sync

```text
Update `codex.md` and `.codex/` to reflect the latest architectural decisions.
Keep `docs/architecture.md` as the detailed source unless explicitly replacing it.
```
