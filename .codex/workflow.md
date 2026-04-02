# Workflow

## Goal

Turn open-ended "build this" requests into constrained execution that an agent can follow without losing architectural consistency.

## Standard Loop

1. Read `docs/architecture.md`, `codex.md`, and relevant `.codex/*.md`
2. Restate the task in one sentence
3. Classify the task
4. Identify constraints and non-goals
5. Propose or apply the smallest useful change
6. Verify the change
7. Update docs or task state if the change affects project direction

## Task Classification

Use one primary label:

- `design`
- `scaffold`
- `protocol`
- `routing`
- `rewrite`
- `plugin`
- `ops`
- `docs`
- `test`

## Definition Of Done

A task is only done when all relevant items are true:

- requested files or edits exist
- the change is consistent with `docs/design.md`
- any newly introduced conventions are documented
- obvious follow-up risks are called out
- verification status is explicit

## Change Size Guidance

- Prefer one focused concern per change
- If a task spans design plus implementation plus docs, break it into phases
- If a feature cannot be validated cheaply, land scaffolding first and note the missing verification
