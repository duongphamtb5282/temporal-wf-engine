# Managing many rules: library, use-case bindings, lean results

Status: design v2, not built. Storage and audit are refined by `rule-engine-evaluation-and-db-review.md` (ADR 0020). Decisions: `../adr/0019-rule-library-use-case-bindings-and-lean-step-results.md` (replaces parts of ADR 0018). Trade-offs: TO-40..TO-48 in `../trade-offs/flow-engine-trade-offs.md`. Builds on `rule-engine-core-design.md`; this adds migrations 0003 and 0004.

## 0. What changed from the first proposal

| You said | Effect on the design |
| --- | --- |
| A rule is condition in, outcome out | Every rule has a contract: input fields, outcomes, output. No rule `kind` any more. |
| Define the rule with steps first, then apply it to a use case (health-care) | Rules live in a library. A **binding** applies a rule to a **use case** with parameters and a selector. |
| Storage and query performance | Lean results, sampling, partitioned result table, keyset paging, rollups (section 7). |
| Owner is an application | `owner_app` on the rule; owner or admin edits; `PRIVATE` or `SHARED`. |
| Article: distributed rule engine | Queue per integration, fair sweeper, trigger plugins (section 8). |

## 1. Model

```mermaid
flowchart LR
    App["Application<br/>(owner)"] -->|owns| Rule
    App -->|registers| UC["Use case<br/>eligibility.estimate"]
    Rule["Rule<br/>contract + params<br/>= Flow"] --> Ver["Version<br/>immutable steps"]
    UC --> Bind["Binding<br/>selector, params,<br/>fact_map, priority"]
    Bind -->|applies| Rule
    UC -->|evaluate| Exec["Execution<br/>= FlowRun"]
    Ver --> Exec
    Exec --> SR["Step result<br/>lean, sampled"]
```

One application owns many rules and many use cases. One use case has many bindings. One rule can be bound to many use cases. One execution runs one rule version for one binding. One execution has many step results.

### Rule contract

| Part | Where it comes from |
| --- | --- |
| Input | `definition.input.fields` (exists) |
| Outcomes | derived from `end` steps (exists in the manifest; removing one is a breaking change) |
| Output | `definition.output` (exists) |
| Params | `definition.params`: typed values with defaults, read as `$.params.<name>` (new) |

### Binding

| Field | Meaning |
| --- | --- |
| `use_case`, `rule` | what is applied to what |
| `version_policy` | `PIN` to a version number, or `TRACK_ACTIVE` |
| `params` | values for the rule's parameters |
| `fact_map` | use-case fact to rule input field, for example `patient.payer_id` to `payer` |
| `selector` | condition on the use-case facts; the binding applies only when true |
| `priority`, `enabled`, `effective_from`, `effective_to` | order and lifetime |

Bind-time checks: the rule's outcomes are inside the use case's allowed outcomes; a synchronous use case does not bind a rule that needs async; the binding application may bind the rule (`SHARED`, or same owner); params match their declared types; every rule input field is covered by the `fact_map` or by a default.

## 2. Health-care example

How the health-care `rules-service` concepts land here, and what the eligibility use case looks like.

| health-care today | here |
| --- | --- |
| `RuleEntity` | `Flow` (rule) |
| `FlowEntity` with steps and routing | `FlowVersion.definition` (steps and routing in one document) |
| `RuleStepExecutionEntity` with inputFacts, apiRequest, apiResponse, outputFacts, stepConfiguration | `FlowStepRun` (status, timing) plus `FlowStepResult` (what the step produced) |
| `ruleId` or `ruleName` chosen by calling code | a binding chosen by selector |

```mermaid
sequenceDiagram
    participant E as eligibility-service
    participant API as evaluate API
    participant DB as Postgres
    participant R as Engine
    E->>API: POST use-cases/eligibility.estimate/evaluate {facts}
    API->>DB: load enabled bindings (cached per version)
    API->>API: selector on facts: payer = "X" and clinic in [...]
    loop bindings by priority
        API->>R: start_run(rule, version, params, mapped facts, evaluation_id)
        R->>DB: FlowRun, FlowStepRun, sampled FlowStepResult
        R-->>API: outcome + output
        opt strategy FIRST_MATCH and succeeded
            API-->>API: stop
        end
    end
    API-->>E: outcome, results[{binding, rule, version, outcome, output}]
```

Example bindings for one use case:

| Priority | Rule | Selector | Params | Policy |
| --- | --- | --- | --- | --- |
| 10 | `awv-eligibility` | `visit_type = "AWV"` | `age_floor = 65` | TRACK_ACTIVE |
| 20 | `payer-x-copay` | `payer = "X"` | `copay_cap = 40` | PIN v3 |
| 100 | `default-estimate` | always | none | TRACK_ACTIVE |

With `FIRST_MATCH`, an AWV visit gets the first rule and stops. Any other payer-X visit gets the second. Everything else gets the default. Changing which rule serves payer X is a data change, not a deploy.

## 3. Ownership and access

| Action | Owner application | Another application | Admin |
| --- | --- | --- | --- |
| Create, edit draft, publish, deprecate a rule | yes | no | yes |
| Bind a `SHARED` rule | yes | yes, to its own use cases | yes |
| Bind a `PRIVATE` rule | yes | no | yes |
| Register or edit a use case and its bindings | owner of the use case only | no | yes |
| Evaluate a use case | per use-case run permission | same | yes |
| Read step results | needs `rule_engine.view_results` | same | yes |

`owner_app` is an application key. People act through the application's permissions, so no personal data sits in these tables.

## 4. Data changes

```mermaid
erDiagram
    FLOW ||--o{ FLOW_VERSION : has
    FLOW ||--o{ RULE_BINDING : "applied by"
    USE_CASE ||--o{ RULE_BINDING : has
    FLOW ||--o{ FLOW_RUN : executes
    RULE_BINDING ||--o{ FLOW_RUN : "runs as"
    FLOW_RUN ||--o{ FLOW_STEP_RUN : records
    FLOW_STEP_RUN ||--o| FLOW_STEP_RESULT : "may have"
    FLOW {
        string owner_app "new"
        string visibility "new"
        string category "new"
        json tags "new"
        datetime deprecated_at "new"
    }
    USE_CASE {
        string scope
        string key
        string owner_app
        json input_fields
        json allowed_outcomes
        bool needs_sync
        string strategy
    }
    RULE_BINDING {
        string version_policy
        int pinned_version
        json params
        json fact_map
        json selector
        int priority
        bool enabled
    }
    FLOW_RUN {
        fk use_case "new"
        fk binding "new"
        uuid evaluation_id "new"
        json params "new, resolved"
    }
    FLOW_STEP_RESULT {
        datetime created_at "partition key"
        uuid run_id
        string step_key
        string branch_key
        int attempt
        json result
    }
```

| Table | Change | Constraint or index |
| --- | --- | --- |
| `rule_engine_flow` | five columns | index `(scope, owner_app)`, index `(scope, category)` |
| `rule_engine_usecase` (new) | table | unique `(scope, key)` |
| `rule_engine_rulebinding` (new) | table | index `(use_case, enabled, priority)`; unique `(use_case, rule, priority)` |
| `rule_engine_flowrun` | `use_case`, `binding`, `evaluation_id`, `params` | partial index on `evaluation_id` where not null |
| `rule_engine_flowstepresult` (new) | weekly range partitions | primary key `(created_at, run_id, step_key, branch_key, attempt)`; no foreign key (partitioned) |

## 5. What a step result holds

| Step type | Stored at `result` level | Added at `full` level |
| --- | --- | --- |
| request, action | the saved variables | request summary; response or return value cut to 16 KB |
| compute | the variables it set | nothing |
| decision | the compared values, the case chosen, the next step | nothing |
| parallel, for_each | each branch's status and error code | nothing |
| delay, await_signal | `resume_at`, or the signal name | signal payload keys |

Never stored: input facts, step configuration (the version already holds it), headers with secrets, whole bodies. Sensitive fields and `redact` refs become `***`. Over 8 KB becomes `{"_truncated": true, "size": N}`.

Capture policy, set per flow and overridable per step:

```json
{"capture": {"level": "result", "sample": 0.05}}
```

Failures are always captured. A success is captured when `hash(run_id) mod 1000 < sample × 1000`, so one execution is kept or dropped whole.

## 6. Query paths

| Question | Query | Support |
| --- | --- | --- |
| Executions of a rule, newest first | keyset on `(created_at, id)` with `flow_id` | existing index `(flow, created_at)`; no offset paging |
| Failed executions of a rule | same, `status in FAILED..` | partial index on failed statuses |
| One execution's timeline | step rows by `run_id` | existing foreign key index |
| One execution's results | partition-pruned lookup by `run_id` with the run's `created_at` as a hint | primary key; the API passes the run's creation time |
| All executions of one evaluation | by `evaluation_id` | partial index |
| Dashboard: counts and latency per rule | rollup table, not executions | `RuleDailyStat(flow, day, outcome, count, p50_ms, p95_ms)` filled by a periodic task from the previous interval |
| Which bindings serve a use case | bindings by use case | index; the evaluate path caches the binding list per use case, invalidated by a version stamp read from Valkey |

List, timeline, results and dashboard reads use the replica. Starting an execution and writing results use the primary.

## 7. Storage

[ASSUMPTION] 1 million executions a day, 8 steps each, 5% failures, 300 bytes per result row. Every figure is an estimate to size the choice, not a measurement.

| Approach | Stored per day | At 14 days |
| --- | --- | --- |
| Health-care style: facts in and out, config, request and response per step (about 11 KB per step) | about 88 GB | about 1.2 TB |
| Result for every step, no sampling | about 2.4 GB | about 34 GB |
| Failures always, 10% of successes | about 0.35 GB | about 4.9 GB |
| Failures always, 5% of successes | about 0.23 GB | about 3.3 GB |

Options, and what each is for:

| Technique | Saves | Cost | Use |
| --- | --- | --- | --- |
| Store only what the step produced | order of magnitude vs facts per step | cannot replay from the row alone | always |
| Sampling successes | 85 to 95% | some successes have no result | per rule, high-volume rules |
| Separate result table | keeps the step table small and hot | one more table | always |
| Weekly partitions, drop for retention | no bloat, instant delete | raw SQL, maintenance command | always for results; also for step rows |
| TOAST compression `lz4` | about 2x on JSON over 2 KB, cheaper than the default | Postgres 14 or later | enable on the result column |
| Archive dropped partitions to compressed files | audit at object-storage price | export job | only when audit needs longer than 14 days |
| BRIN index on `created_at` | an index a thousand times smaller than a B-tree | coarse, good for range scans only | result and step tables |
| Rollup table | dashboards stop scanning executions | lag of one interval | always |

Other tables at the same volume:

| Table | Row | Per day | Retention proposed | Note |
| --- | --- | --- | --- | --- |
| `FlowStepRun` | about 150 bytes plus indexes | about 1.7 GB | 30 days, weekly partitions | partition like results |
| `FlowRun` | about 600 bytes plus indexes | about 0.8 GB | 180 days | has foreign keys and updates, so it is not partitioned in this design; old finished runs are deleted in keyset batches. At this volume partitioning it becomes the next decision. |

## 8. What the article contributes

| Article idea | Here |
| --- | --- |
| Decouple triggers, processing, execution | Triggers (later), the engine, actions and connectors are already separate modules. Add a `queue` name to actions and connectors so a slow integration scales on its own workers. |
| Pluggable trigger and action types with register, update, deregister | A trigger plugin interface with those three calls. Built after bindings. |
| Timer service stores the next run time and loads a time window | Same pattern as our `resume_at` rows. A schedule trigger stores `next_run_at`; a window query picks due rows. |
| Spread timer work evenly | The sweeper lists the same first rows on every worker today. Change it to claim batches with `FOR UPDATE SKIP LOCKED`. |
| At-least-once delivery | Already: idempotency keys, `claim_epoch` fencing. |
| Persistent trigger status combined with AND/OR | Not needed now: a rule's condition reads the current facts. Revisit when a use case needs "true between 6 pm and 6 am" without the caller sending it. |

## 9. API

| Endpoint | Purpose |
| --- | --- |
| `GET flows/?owner=&category=&tag=&visibility=&q=` | rule library |
| `PATCH flows/<slug>/` | metadata, visibility, deprecation |
| `POST flows/<slug>/versions/<n>/restore/` | new draft from an old version |
| `GET/POST use-cases/`, `GET/PUT use-cases/<key>/` | register and edit use cases |
| `GET/POST use-cases/<key>/bindings/`, `PUT/DELETE .../<id>/` | manage bindings, with the bind-time checks |
| `POST use-cases/<key>/evaluate/` | evaluate a use case |
| `GET runs/?use_case=&evaluation=&flow=&cursor=` | keyset-paged executions |
| `GET runs/<id>/steps/` | timeline; `result` only with `view_results` |
| `GET flows/<slug>/stats/?days=` | from the rollup |

## 10. Frontend

- **Rules**: library with owner application, category, tags, visibility, deprecation; designer unchanged apart from a Params section.
- **Use cases** (new sub-menu): list, and per use case an ordered binding table with selector editor, params form generated from the rule's params, version policy, and a **Try it** panel that calls evaluate with sample facts and shows each binding's result.
- **Runs**: filter by use case or evaluation; timeline with a Result column and a "not captured (sampled)" marker.

## 11. Build order

| Phase | Content | Done when |
| --- | --- | --- |
| 1 | `owner_app`, `visibility`, category, tags; ownership checks; `params` and `$.params`; library filters; restore | rules carry an owner, and a rule runs with different params |
| 2 | `UseCase`, `RuleBinding`, bind-time checks, evaluate with both strategies, `evaluation_id` | the health-care eligibility example runs through three bindings |
| 3 | `FlowStepResult` partitioned table, capture policy, sampling, redaction, truncation, maintenance command, `view_results` | results are written, sampled, and old partitions drop |
| 4 | keyset paging, partial and BRIN indexes, rollup task, stats endpoint, replica reads | list and dashboard time does not grow with volume |
| 5 | `queue` routing, `SKIP LOCKED` sweeper, `call_rule` step, trigger plugins | an integration scales on its own queue |

Tests per phase (each must fail before the change): a non-owner cannot edit or publish; a `PRIVATE` rule cannot be bound by another application; bind refuses an outcome outside the use case; bind refuses an async rule for a sync use case; params with the wrong type are refused; selector decides which bindings run; `FIRST_MATCH` stops at the first success; `ALL_MATCH` continues past a failed binding; the same sampled decision is kept or dropped for all steps of one execution; redacted fields never appear in a stored result; an oversize result is truncated; dropping a partition removes its results and nothing else; a caller without `view_results` gets no `result` key; keyset paging returns each execution once while new ones arrive; two workers never claim the same due row.

## 12. Quality attributes

| Attribute | Measure | Mechanism |
| --- | --- | --- |
| Reuse | one rule, many use cases | params and bindings |
| Operability | change which rule serves a payer without a deploy | binding selector and priority |
| Security | no customer data copied by default | lean results, redaction, `full` needs a permission |
| Storage | about 3 to 5 GB of results at 14 days for the assumed load | sampling, partitions, lean rows |
| Query time | does not grow with history | keyset paging, partition pruning, rollups, replica |
| Compatibility | existing rules keep running | new columns default; bindings are optional; direct `start_run` still works |

## 13. Open questions

1. Is 180 days of `FlowRun` enough, and should it be partitioned from the start? At 1 million a day it is the largest table.
2. Does the eligibility use case need `ALL_MATCH` with a combined outcome, or only `FIRST_MATCH`? A combining rule (for example "worst outcome wins") would be a use-case setting.
3. Should the use-case registration live in code (the application declares it at startup) or only in the API? Code keeps the contract next to the caller; the API lets operators add use cases.
4. May another application bind a `SHARED` rule without the owner's approval, or does the owner need to approve each consumer?
