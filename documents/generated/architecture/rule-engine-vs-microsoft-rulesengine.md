# Comparison with Microsoft RulesEngine

Status: review only; nothing here is built. Decisions: `../adr/0021-adopt-selected-ideas-from-microsoft-rulesengine.md`.

Source read today: the [microsoft/RulesEngine](https://github.com/microsoft/RulesEngine/tree/main) README, wiki pages `Getting-Started` and `Use-Case`, `schema/workflow-schema.json`, `ReSettings.cs`, `ActionInfo.cs`, the `Actions` folder listing and `CHANGELOG.md` (unreleased section and 6.0.1). I did not read the C# engine internals or run it. Statements about what it does come from those files.

## 1. What it is

A .NET library that evaluates a list of rules against inputs in memory and returns a result tree. A rule is a C# lambda-style expression string (System.Linq.Dynamic). Rules are plain JSON that the host stores wherever it wants. It has no persistence, no waiting, no HTTP calls, no versions and no audit store; the host wraps all of that. We are a durable orchestrator with decisions inside. The overlap is the decision part.

## 2. Feature comparison

| Feature | Microsoft RulesEngine | rule-engine-core | Verdict |
| --- | --- | --- | --- |
| Rule shape | Flat or nested rules with `And`/`AndAlso`/`Or`/`OrElse` | `decision` cases with `all` / `any` / `not` conditions | Equal |
| Expression language | Full lambda expressions, LINQ (`Where`, `Any`), custom types | Restricted evaluator: Decimal, `min`, `max`, `abs`, `round` | They are more expressive; we are safer (section 4). Gap G1 |
| Named intermediate values (`LocalParams`, `GlobalParams`) | Yes; a rule is broken into named parts | `compute` steps only; a condition cannot reuse a named condition | **Adopt** (I2) |
| List predicates (`Where(...).Any()`) | Yes | None | **Adopt** as a condition operator (I3) |
| Explain why a rule failed | `RuleResultTree` with `IsSuccess`, nested `ChildResults`, `ErrorMessage` | Decision records the chosen target only | **Adopt** (I1) |
| Message with values (`ErrorMessage` formatting) | Yes, `EnableFormattedErrorMessage` | `end` has an outcome and an error code only | **Adopt**, restricted (I4) |
| Free metadata on a rule (`Properties`) | Yes, object | Tags on the flow, nothing on steps | Small; I6 |
| Enable/disable a rule (`Enabled`) | Per rule | Flow active flag; ADR 0019 binding active flag | Covered; a per-step switch would create untested paths, not adopted |
| Success and failure actions with context (`Actions.OnSuccess`) | Named action plus `Context` dictionary; built-ins `OutputExpression`, `EvaluateRule` | `action` and `request` steps; outcome `end`; detached steps | Covered. `call_rule` (planned) matches `EvaluateRule` |
| Include another workflow (`WorkflowsToInject`) | Yes | `call_rule` planned; named definitions (I2) cover sharing conditions | Covered once I2 and `call_rule` exist |
| Several named inputs (`RuleParameter`) | `input1`, `input2`, … or named | One input object with typed fields | Equal; we validate types |
| Exception policy (`IgnoreException`, `EnableExceptionAsErrorMessage`) | Global settings | Missing value is false in a condition; a failing step has retry and `on_error` | Make the policy explicit per decision (I5) |
| Published schema | `schema/workflow-schema.json` for editors | None for the flow definition; schemas for input and output only | **Adopt** (I7), cheap |
| Performance work | Compiled-expression cache, rule cache, parallel compilation, benchmarks, CancellationToken | Definition parsed on every claim (review finding 1), no benchmarks | **Adopt** (I8) |
| Durable state, waits, signals, retry, parallel, saga | No | Yes | Our advantage |
| Versions, audit, tenants, auth, secrets | No (host's job) | Yes | Our advantage |

## 3. Lessons from their changelog

Their 6.0.1 and unreleased notes record problems that apply to us once we cache:

| Their fix | Lesson for us |
| --- | --- |
| #749: a cache keyed by object identity (`ReferenceEquals`) was defeated when a setting was reassigned each time, so every registration scanned all assemblies again | Key caches by the definition hash, never by object identity |
| #739, #740: scanning for custom types on every expression made warm-up about 6.6 times slower | Build parsed definitions once per version and reuse them |
| #673, #727: restoring the compiled-expression cache gave 100 to 1900 times speed-ups on paths without the rule cache | Measure before and after; keep a benchmark in the repository |
| #596: `AutoExecuteActions=false` to evaluate without running actions | Our dry run (G5) and the Express type should have the same property: evaluate with no side effects |
| #609: cooperative cancellation between rules | We already cancel runs; confirm that a decision loop checks the cancel flag |
| Duplicate parameter names and collisions: clear errors (#714, #743) | Validate name collisions between input, vars and named definitions at publish |

## 4. What not to copy

| Their choice | Why not |
| --- | --- |
| Rules are code strings compiled by Dynamic LINQ, with `CustomTypes` and an optional scan of every loaded assembly for `[DynamicLinqType]` | An author-controlled string that can call any registered type is a code-execution surface; an expression language that can only compute is not. Keep the restricted evaluator and add functions one by one |
| Case-insensitive expressions by default (`IsExpressionCaseSensitive=false`) | `Status` and `status` meaning the same thing hides typos; our paths are exact |
| Settings on a mutable engine instance | Our behavior is fixed by the published version, so a run can be replayed |
| No version, no audit, no persistence | The host must build them; here they are part of the model |

## 5. Improvements

| ID | Improvement | Size | Priority |
| --- | --- | --- | --- |
| I1 | Decision trace: record, for each decision, the index of the case taken and a bitmask of the leaf conditions evaluated (true or false, no values). In the sealed trail it is 4 bytes on the decision event. `evaluate` with `ALL_MATCH` returns per-rule results with the failed leaves, like a result tree | Medium | High |
| I2 | Named definitions: a `defs` map of named conditions and named expressions on the flow, referenced as `{"ref": "name"}` in conditions and `$.defs.name` in expressions. Checked at publish: no cycles, no name collisions, evaluated lazily and once per step | Medium | High |
| I3 | List conditions: `{"list": "$.input.items", "any": <condition on $.item>}`, plus `all` and `count`; replaces LINQ `Any` and `Where`. With I2 this covers the training example from their docs | Medium | High |
| I4 | Outcome message: `end.message` with `{$.vars.x}` placeholders. Publish rejects references to sensitive input fields and to secrets. The text is stored in the run and returned by the API | Small | Medium |
| I5 | Explicit missing-value policy per decision: `on_missing: false` (default) or `fail`; evaluation errors always fail the step with `EXPRESSION_ERROR` | Small | Medium |
| I6 | Free `meta` object on steps, returned in the run and trail export, never interpreted | Small | Low |
| I7 | Publish the JSON Schema of the flow definition from the pydantic model at `GET /catalog/definition-schema` and as a file; a test fails when the file is stale. Editors, the FE designer and other languages can validate before publish | Small | High |
| I8 | Performance: parsed-definition cache keyed by `definition_hash`; a benchmark that runs a 200-step flow and a 20-case decision, with a stored baseline. I8 is the same as review finding 1 plus the benchmark | Small | High |

Relation to earlier work: G1 (expression functions and list access) is split into I3 (conditions over lists) and the function set; I1 extends the audit trail of ADR 0020; I8 extends phase 0.

## 6. Answer

The comparison does not call for a redesign. The core decision logic is sound, and our restricted evaluator is the right side of the security trade. The library does show five gaps that matter for reuse across domains: no reusable named conditions, no list predicates, no explanation of why a decision went one way, no message with values, and no published schema. Four of them are small to medium; none changes the data model except I1 (trail event size).

## 7. Tests that must fail first

- A decision with three leaves records the case taken and the leaf bitmask; the API returns the same leaves.
- A cyclic or duplicate `defs` entry is rejected at publish, and a valid one is evaluated once per step.
- `list.any` is true for one matching item, false for an empty list, and refuses a non-list.
- `end.message` renders `{$.vars.x}` and publish rejects `{$.input.patient_id}` when the field is sensitive.
- `on_missing: fail` fails the step; the default evaluates a missing value as false.
- The generated JSON Schema equals the committed file.
- A second claim of the same version does not parse the definition again (count parse calls), and a new version does.
