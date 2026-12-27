# ADR 0044: One definition, two ways to author, predefined steps

**Tags:** authoring, designer, templates, formulas

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-86 to TO-89. Builds on ADR 0013, 0020 decision 5, 0021 and 0023.

## Context

Engineers and non-engineers must both be able to define workflows. The designer exists, but its blocks expose connectors, paths and JSON, which suits engineers. The engine already supports `for_each`, `await_signal`, `on_error`, `compensate` and `quorum`; the designer offers none of them.

## Decision

1. The flow definition stays the only format. The designer and Git files both produce it and pass the same validation.
2. A flow is managed in the console or in Git, not both. Git flows are read-only in the designer. Engineers run `manage.py rule_engine_flows plan` to see changes and `apply` to submit them.
3. **Predefined steps** (`StepTemplate`) are the building blocks for non-engineers. An engineer wraps an action, request, publish, signal wait or sub-workflow, fixes its technical fields, and exposes a few typed parameters with labels and help. Each has a category and a risk: `READ`, `WRITE` or `EXTERNAL`.
4. Drafts refer to `slug@version`. Submission expands the reference into a plain step and records its origin. The runtimes need no change, and live flows never move when a template does. The console lists flows on an older version and offers an upgrade.
5. Flow templates are ordinary flows marked as a starting point. Using one makes a copy.
6. Two authoring levels: `rule_engine.compose` for predefined steps and logic, `rule_engine.author` for everything. The check covers nested parts too, so an undo step written by a `compose` author must be a predefined step.
7. Conditions and formulas keep the restricted evaluators. New pure functions: `sum`, `count`, `when`, `coalesce`, `floor`, `ceil`, `concat`, `lower`, `upper`, `days_between`. Formulas may also read `input.x`, `vars.x` and `run.started_at`; the parser refuses all other attribute access. Conditions over lists and named definitions come from ADR 0021. The console offers field pickers and a preview that is computed by the engine.
8. The designer gains blocks for loop, wait for signal or approval, sub-workflow, error route and undo.

## Alternatives

- **A simplified format for non-engineers.** Two formats to validate, version and audit.
- **Resolve predefined steps at run time.** Fixes reach every flow at once, and so do mistakes. The approved version would no longer be what runs.
- **Copy steps between flows.** No way to know which flows use an old copy.
- **BPMN.** A known notation, but the engine's steps do not map to it cleanly and it brings its own tools.
- **A scripting language in formulas.** More power, but author code would run on our workers.

## Consequences

- A fix to a predefined step needs a new approval for each flow that uses it. A bulk upgrade creates one submission per flow.
- Someone must own the step catalogue. Without good predefined steps, non-engineers cannot do much.
