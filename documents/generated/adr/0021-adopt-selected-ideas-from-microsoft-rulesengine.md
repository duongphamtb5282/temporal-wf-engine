# Adopt selected ideas from Microsoft RulesEngine

**Tags:** rule engine, conditions, explainability, schema, performance

Status: Proposed. Mode: Fast path. Refines ADR 0020 (trail event) and ADR 0019 (evaluate results). Nothing is built. Evidence and the full comparison: `../architecture/rule-engine-vs-microsoft-rulesengine.md`.

You asked whether Microsoft RulesEngine suggests improvements. It does, in the decision layer only. The durable orchestration, versioning and audit parts have no counterpart there.

## Decision

1. **Explainable decisions.** Each decision records the case taken and a bitmask of the leaf conditions that were evaluated, without values. The sealed trail carries it as 4 extra bytes on the decision event; `evaluate` returns per-rule leaf results.
2. **Named definitions.** A flow has `defs`, named conditions and expressions, referenced by name. Publish rejects cycles and name collisions.
3. **List conditions** (`any`, `all`, `count` over a list with a condition on `$.item`) instead of a general expression language.
4. **Outcome messages** with placeholders; publish rejects placeholders that point at sensitive fields or secrets.
5. **Explicit missing-value policy** per decision (`false` or `fail`).
6. **Publish the definition JSON Schema** from the pydantic model, with a test that the committed file is current.
7. **Cache parsed definitions by `definition_hash`** and keep a benchmark with a stored baseline.
8. **Keep** the restricted expression evaluator and exact, case-sensitive paths. Do not adopt string-compiled lambda expressions, registered custom types or assembly scanning.

## Alternatives

Adopt their expression engine (Dynamic LINQ, or Python `eval` with a sandbox). Maximum expressiveness; the cost is the code-execution surface and a language every author can break.

Do nothing. The engine already covers the orchestration cases; reuse across domains is then limited by repeated conditions, no list tests and no way to explain a decision to an auditor.

Add a general expression language of our own (a parser with functions and indexing). More power than I2 and I3 together; a parser to fuzz and version. Revisit if authors keep asking for more than conditions over lists can express.

## Consequences

The trail event grows from 18 to 22 bytes on decision steps only; ADR 0020's estimate of 300 to 400 bytes per execution still holds.

`defs` and list conditions change the definition schema; old versions stay valid because the new fields are optional, and the manifest gate must treat them as additions.

A leaf bitmask holds 32 leaves per decision; a larger decision must be split, which publish enforces.
