# Rule library, use-case bindings, and lean step results

**Tags:** flows, rule engine, catalog, bindings, storage

Status: Proposed. Mode: Fast path. Supersedes decisions 2, 3 and 4 of ADR 0018. Decision 5 (where results are stored) is refined by ADR 0020: results become one row per execution, and the audit trail is a separate sealed record. Nothing is built yet.

Your answers set the shape. A rule is condition in, outcome out. A rule is defined first, with its steps, and is applied later to a specific use case, as the health-care project does. An application owns each rule. Storage and query cost must stay low. The article on the MirAIe rule engine adds the scaling ideas.

The health-care `rules-service` already has this shape: `Rule` → `Flow` → `Step` → `Execution` → `StepExecution`. Its step table copies the step configuration, all input facts, the API request, the API response and all output facts for every step of every execution. Facts accumulate, so the stored size grows with the square of the step count. That is the cost this ADR avoids.

## Vocabulary

| Word | Meaning | Stored as |
| --- | --- | --- |
| Rule | Facts in, outcome out. Has steps. Knows nothing about where it is used. | `Flow` |
| Version | An immutable definition of a rule. | `FlowVersion` |
| Step | One block of the definition. | key in `definition.steps` |
| Use case | A named place where an application asks for a decision, for example `eligibility.estimate`. | `UseCase` (new) |
| Binding | Applies one rule to one use case, with parameters and a selector. | `RuleBinding` (new) |
| Execution | One run of one rule version. | `FlowRun` |
| Step result | What one step produced. | `FlowStepResult` (new) |

## Decision

1. **A rule has a contract.** The contract is its input fields, its set of outcomes and its output. The engine already derives the outcomes from the `end` steps and treats a removed outcome as a breaking change. A rule also gets `params`: typed values the definition reads as `$.params.<name>`, with defaults. Parameters are what make one rule reusable: the same rule runs with a limit of 500 in one use case and 1000 in another.
2. **An application owns a rule.** `Flow` gets `owner_app` (an application key such as `eligibility-service`), `visibility` (`PRIVATE` or `SHARED`), `category` and `tags`. Only the owning application, or a principal with `rule_engine.admin`, may edit, publish, deprecate or delete the rule. A `SHARED` rule can be bound by other applications; a `PRIVATE` rule cannot. The owner is an application key, never a person.
3. **A binding applies a rule to a use case.** A `UseCase` is registered by an application and states its input facts, the outcomes it can act on, and whether it needs an answer in the request. A `RuleBinding` links a use case to a rule and carries:
   - `version_policy`: pin to a version number or track the active version;
   - `params`: values for the rule's parameters, checked against the rule's declared types;
   - `fact_map`: how use-case facts become the rule's input fields;
   - `selector`: a condition on the use-case facts that says when the binding applies, such as payer or clinic;
   - `priority`, `enabled`, `effective_from`, `effective_to`.
   Binding is refused when the rule's outcomes are not all in the use case's allowed outcomes, when the rule needs async and the use case needs a synchronous answer, or when the owner application may not bind it.
4. **A use case is evaluated, not a rule set.** `POST use-cases/<key>/evaluate` picks the enabled bindings whose selector matches the facts, orders them by priority, runs each as a normal execution, and combines them by the use case's strategy: `FIRST_MATCH` (stop at the first binding that succeeds) or `ALL_MATCH` (run all and return every result). The reply names the chosen outcome and lists each binding's rule, version, outcome and output. All executions of one evaluation share an `evaluation_id`, along with `use_case` and `binding` references. This replaces rule sets and kinds from ADR 0018; a rule needs no kind because the use case, not the rule, says whether the answer is needed in the request.
5. **Step results are lean, sampled and stored apart.** Each step attempt that finishes writes at most one row to `FlowStepResult`, a table separate from `FlowStepRun`.
   - It holds only what the step produced: the saved values, and for a decision the compared values and the case chosen. It does not hold input facts, the step configuration or whole request and response bodies.
   - Capture is `none`, `result` or `full`, set per flow and overridable per step. `full` adds a request summary and a response body cut to 16 KB, and needs the permission `rule_engine.capture_full`.
   - Failures are always captured. Successes are captured at the sampling rate in `capture.sample` (default 1.0; a high-volume rule sets 0.05). The choice is deterministic from the execution id, so every step of one execution is kept or dropped together.
   - Sensitive fields and refs listed in `redact` are replaced with `***`. A result over 8 KB is replaced with `{"_truncated": true, "size": N}`.
   - The table is range-partitioned by week on `created_at`. Retention drops whole partitions, which is instant and leaves no dead rows. A maintenance command creates the next partitions and drops expired ones. Optionally it exports a partition to compressed files before dropping it.
   - Reading results needs `rule_engine.view_results`.
6. **Reading stays cheap.** The execution list uses keyset paging on `(created_at, id)`, never offset. Partial indexes cover failed executions. The large append-only tables get a BRIN index on `created_at`. A periodic rollup writes daily counts and p50 and p95 duration per rule and outcome, so dashboards never scan executions. List, timeline and statistics reads go to a read replica.
7. **Scaling follows the article.** Three changes borrow its separation of concerns.
   - Actions and connectors get a `queue` name, and the dispatcher sends work to that queue, so a slow connector scales on its own workers.
   - The sweeper claims due rows with `FOR UPDATE SKIP LOCKED` in batches instead of listing the same first rows on every worker.
   - Triggers become a plugin interface with register, update and deregister, as in the article. A schedule trigger stores `next_run_at` and a window query picks due rows, the same pattern the article uses for its timer service. Trigger types are built after bindings.
8. **Reuse between rules is a step that calls a rule.** A `call_rule` step runs another rule pinned to a version at publish and routes on its outcome, as TO-20 already decided for sub-flows. It is built after bindings.
9. **Deprecate and restore** from ADR 0018 stay: a deprecated rule still runs but warns, and restore creates a new draft through the normal publish gate.

## Alternatives

Keeping `kind` profiles would limit what a rule may contain, and the real need is the use case's latency and outcome limits, which bindings already express.

Storing results in `FlowStepRun.result` and clearing them with a batch `UPDATE` rewrites every row and leaves dead tuples and write-ahead log volume; dropping partitions does neither.

Storing step results in object storage only is the cheapest and makes the timeline slow and hard to query; it is kept as an optional archive of dropped partitions.

Copying the rule into each use case removes parameters and bindings and makes a fix a change in every copy.

Selecting rules by name in the calling code, as the health-care service does today, keeps the choice inside application code, where operators cannot see or change it.

## Consequences

`Flow` gets five columns and one index. `FlowRun` gets `use_case`, `binding`, `evaluation_id`, `evaluation_position` and one partial index. Three new tables exist: `UseCase`, `RuleBinding` and `FlowStepResult`. `FlowStepResult` is partitioned, which needs raw SQL in the migration and a maintenance command; Django does not manage partitions.

The engine changes in three places: `$.params` becomes a fourth reference root, a run records its resolved parameters, and the runner writes results through one capture function that applies sampling, redaction and truncation.

Sampling means a successful execution may have no stored results. Operators who need every result for one rule set `sample: 1.0` for it and pay for it.

Because bindings track the active version, publishing a rule changes every use case that tracks it. The breaking-change gate protects them, and a binding can pin when that is too risky.
