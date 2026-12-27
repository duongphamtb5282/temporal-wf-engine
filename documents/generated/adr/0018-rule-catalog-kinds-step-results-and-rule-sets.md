# Rule management: catalog, kinds, step results, rule sets

**Tags:** flows, rule engine, catalog, observability

Status: Superseded by ADR 0019 (decisions 2, 3 and 4 replaced; 1, 5 and 6 kept). Kept for history; nothing in it was built.

ADRs 0013 to 0017 made the engine run one rule well. Managing many rules is the next gap. Today a rule is a `Flow` with a slug, a name and a version list. Nothing says what kind of rule it is, who owns it, or which rules apply together. A run records which step ran and how it ended, but not what the step produced, so "why did this order go to review?" cannot be answered from the data.

## Vocabulary

One concept per word, used in the API, the UI and the tables:

| Word | Meaning | Stored as |
| --- | --- | --- |
| Rule | A named, owned, versioned unit an operator manages. A rule is a flow. | `Flow` (no new table) |
| Version | An immutable definition of a rule. | `FlowVersion` |
| Step | One block of a definition: request, action, decision, compute, delay, await, parallel, for_each. | key in `definition.steps` |
| Execution | One run of one version with one input. | `FlowRun` |
| Step result | What one step attempt produced. | `FlowStepRun.result` (new) |
| Rule set | An ordered group of rules evaluated together for one input. | `RuleSet`, `RuleSetMember` (new) |

## Decision

1. **A rule has a kind, a category, tags and an owner.** `Flow` gains `kind` (`WORKFLOW`, `DECISION`, `VALIDATION`, `INTEGRATION`), `category` (a slug), `tags` (up to 10), `owner` (a principal id, never an email), `deprecated_at` and `replaced_by`. The list API filters by kind, category, tag, owner, enabled and a name search. Kind cannot change once a version is published.
2. **A kind is a profile, enforced at publish.** A profile lists the step types a rule of that kind may contain and whether it must run synchronously. `DECISION`: only `decision`, `compute` and `end`, always synchronous, must declare an `output`. `VALIDATION`: a decision rule whose output must contain `valid` (boolean) and `errors` (list). `INTEGRATION`: must contain a `request` or `action` step. `WORKFLOW`: anything. Profiles live in code and a host can add its own through a setting. The kind tells the designer which blocks to offer and tells the engine which limits to apply.
3. **Every step records its result.** `FlowStepRun` gains a nullable `result` JSON column. Capture has three levels, set per flow in the definition and overridable per step: `none`, `result` (the default) and `full`.
   - `result` stores the values the step saved and, for a decision, the values it compared and the case it chose. It never stores a whole request or response.
   - `full` also stores a request summary (method, path, header names) and a response body cut to 16 KB. Publishing a flow that uses it needs the permission `rule_engine.capture_full`.
   - Fields marked `sensitive` in the input and any ref listed in a step's `redact` are replaced with `***` before storage. A result larger than 8 KB is replaced with `{"_truncated": true, "size": N}`.
   - Only the final attempt of a step stores a result. A retrying attempt stores its error only.
   - Reading results needs a separate permission, `rule_engine.view_results`. Step timelines without results stay on `rule_engine.author`.
   - A retention task sets `result` to NULL after `RESULT_RETENTION_DAYS` (default 14) in batches. The step row stays.
4. **Rule sets evaluate many rules for one input.** A `RuleSet` has a strategy, `FIRST_MATCH` or `ALL_MATCH`. `RuleSetMember` links a rule with a position and an optional guard, a condition on the input in the same grammar as a decision. `POST rule-sets/<slug>/evaluate/` walks members in position order, skips members whose guard is false, and runs each remaining rule as a normal synchronous execution. `FIRST_MATCH` stops after the first member that runs and succeeds. `ALL_MATCH` runs them all. The response lists each member's rule, version, outcome and output. Executions of one evaluation share an `evaluation_id` (new indexed column on `FlowRun`) and an `evaluation_position`, so no separate evaluation table exists. Only `DECISION` and `VALIDATION` rules may be members. A set has at most 20 members.
5. **Retiring and restoring are first-class.** A rule is deprecated with `deprecated_at` and an optional `replaced_by`; a deprecated rule still runs but the API and designer warn. Restoring an old version creates a new draft from its definition; publishing still goes through the normal validation and breaking-change gate. The rule detail response lists the rule sets that use the rule.
6. **Triggers stay as ADR 0015 describes.** Which event starts which rule is not changed here. A trigger row will reference a rule by `Flow`, so it gets kind, owner and lifecycle for free.

## Alternatives

A separate `Rule` table above `Flow` gives clean names and doubles the concepts, joins and migrations for no new capability. Renaming `Flow` to `Rule` in the code is churn with a breaking API change.

Free-form tags only, with no kind, cannot tell the engine to refuse a `request` step in a pricing rule or to force a synchronous answer.

Storing full request and response bodies for every step gives the best debugging and copies customer data into run tables (TO-8).

A rule set as a flow that calls other flows needs sub-flows (not built) and gives up the simple "first match wins" semantics, which would have to be rebuilt from decisions.

An `Evaluation` table for rule sets adds a write and a table per evaluation; an id on the run rows is enough to group them.

## Consequences

`Flow` gets six columns and two indexes. `FlowStepRun.result` is a nullable column, so the migration is metadata-only on Postgres. No index is added to the step table. `FlowRun` gains two columns and one index. Existing rules become `WORKFLOW` and keep working.

Result storage grows the step table. [ASSUMPTION] about 300 bytes per step, 8 steps per run and 1 million runs a day is about 2.4 GB a day, about 34 GB at 14 days of retention. Retention is therefore part of this change, not a follow-up.

A rule set runs its members one after another in one request. The 20-member cap and the per-rule step limits bound that time. A set that needs more has to wait for async evaluation, which this ADR does not provide.

A kind profile can reject a rule that was valid before. It only applies at publish, so published versions keep running.
