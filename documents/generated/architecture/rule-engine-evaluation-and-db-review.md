# Rule engine: Step Functions fit, generic evaluation, audit storage, database review

Status: evaluation and design; nothing in this file is built except one new test file, `tests/test_domain_portability.py` (3 tests, passing). Decisions: `../adr/0020-step-functions-model-sealed-audit-trail-and-schema-corrections.md`. Spike for the storage numbers: `audit-storage-spike.sql`.

How to read the evidence: **Verified** means I ran it or read the code. **Estimate** means arithmetic on stated assumptions. AWS figures come from the AWS Step Functions documentation (service quotas and workflow-type pages) read today.

## 1. A rule as a Step Functions state machine

| Step Functions | Here | Fit |
| --- | --- | --- |
| Task (Lambda, service call) | `action` (allowlisted `Class.method`), `request` (REST or GraphQL through a connector) | Verified: both run in tests |
| Choice | `decision` with `all` / `any` / `not` conditions | Verified |
| Pass | `compute` (expressions) | Partial: scalars only, see G1 |
| Wait | `delay` | Verified |
| Succeed, Fail | `end` with an outcome and error code | Verified |
| Parallel | `parallel` with `all`, `any`, `quorum`, `all_settled` | Verified; richer than Step Functions on join policy |
| Map | `for_each`, max 100 items | Partial: Step Functions inline Map is larger; Distributed Map allows 10,000 parallel children |
| Retry (interval, attempts, backoff, jitter) | retry policy with `Retry-After` and polling | Verified; richer |
| Catch with error info in the state | `on_error` routing by code or category | Gap G2: the handler is routed but the code does not receive the error |
| `.waitForTaskToken` | `await_signal` with timeout, permission and buffered signals | Verified |
| `.sync` job run | polling through `retry_when` | Verified |
| StartExecution nested | `call_rule` | Not built (planned) |
| Compensation (saga) | declared `compensate`, reverse unwind | Verified; Step Functions has no built-in saga |
| Versions and aliases | immutable versions; bindings pin or track | Partial: no weighted alias, G3 |
| Redrive from the failed state | operator retry on compensation only | Gap G4 |
| TestState (try one state) | publish-time validation only | Gap G5 |
| Standard vs Express | one durable mode | Gap: add `execution_type` (decision 1) |
| 25,000 event history cap, 90-day history, 256 KiB payload | no cap, no stated limit | decide: payload cap per step, see section 5 |

Two Step Functions facts shape this design. Standard keeps history for 90 days (30 on request), so long-term audit is the customer's problem there. Express keeps no state between transitions and writes history only to logs, which is why it scales to high volume. Both ideas are adopted: a durable mode, and a cheap mode with sealed audit only.

## 2. How generic is it?

### 2.1 Test with two unrelated domains

I added `tests/test_domain_portability.py`. The same engine, with no code change, runs:

| Domain | Flow | Passing check |
| --- | --- | --- |
| Commerce | risk score from an API, branch on it, then tax and stock in parallel, join, approve | approved order returns tax 4 through `$.vars.checkout.tax.vars.tax`; score 95 goes to `manual_review` |
| Health care | eligibility call that is rate limited (429 then 200), Decimal coverage rule | retried twice, result 40, patient id masked as `***` in the run API and absent from stored variables |

Full suite: 99 passed on Postgres. These show the core has no domain assumption. They do not show scale or compliance.

### 2.2 Gaps the evaluation found

| ID | Gap | Evidence | Why a generic engine needs it | Proposed fix |
| --- | --- | --- | --- | --- |
| G1 | Expressions cannot read lists or nested values | probe: `sum(items)`, `len(items)`, `items[0]`, `order.total`, `upper(name)` all rejected; only `min`, `max`, `abs`, `round` | Commerce needs basket totals; health care needs counts over benefit lines | A fixed set of safe functions (`sum`, `len`, `count`, `any`, `all`, `concat`, `lower`, `upper`) and `$.` refs allowed inside expressions, resolved before evaluation |
| G2 | The `on_error` handler cannot see the error | `routed target` code picks a step by code or category and passes nothing | A handler that explains or branches on the cause | Add `$.error.code`, `$.error.category` for the handler step |
| G3 | No gradual rollout | bindings pin or track, no weights | Commerce changes pricing rules under load | `traffic` weights on bindings, sticky by execution key |
| G4 | No redrive | only compensation retry exists | Fix a bad downstream and continue | Redrive creates a continuation run from the failed step, linked by `replay_of` |
| G5 | No dry run | only publish validation | Authors in any domain need to try a rule with mocked integrations | Simulate endpoint with canned responses per step |
| G6 | Saved values are stored in plain JSON | `vars` is a plain column | A saved patient name or card token is regulated data | Encrypt values saved with `sensitive: true` using the existing Fernet key set |
| G7 | Money loses its scale | `round(x, 2)` of 40 returned the number 40, not `"40.00"` | Invoices and claims need exact scale | Decimal values serialize as strings when the field type is `decimal` |
| G8 | `for_each` capped at 100 | `MAX_ITEMS` 100 | Claim lines, order lines, bulk import | Raise the cap with concurrency limits; large fan-out from a stored list is later work |
| G9 | Python only | the library is a Django app | The health-care project is NestJS | Standalone service and OpenAPI (decision 4) |

### 2.3 Verdict

| Layer | Ready for several domains? |
| --- | --- |
| Core engine (steps, retry, parallel, waits, compensation) | Yes, shown by the two-domain test |
| Expressions | Not yet (G1) |
| Contract and API | Partly: needs an OpenAPI document and the error and redrive additions |
| Non-Python systems | Only through a standalone service (G9) |
| Regulated data (PHI, card data) | Partly: masking exists; saved values and audit retention need decisions 2 and 5 |
| High-volume short rules | Not yet: every step is a durable write (section 5) |

## 3. Database review of the current schema

Severity: High means wrong at scale or wrong today; Medium means measurable cost; Low means tidy-up. Evidence is from `models.py`, `runner.py`, `authoring.py` and the SQL generated for migration 0001.

| # | Finding | Evidence | Severity | Fix |
| --- | --- | --- | --- | --- |
| 1 | The runner loads the whole version row and parses the whole definition on every claim | `runner.py` lines 935 and 959 `select_related("version")`; lines 967 and 1003 `parse_definition(run.version.definition)`; no cache. **Measured later: 0.02 ms per 8 steps, 0.29 ms per 99 steps, so Low** (see `rule-engine-scalability-traceability-and-db-performance.md`) | Low | Defer `layout` and `manifest`. Cache the parsed definition by version id and `definition_hash`. Versions are immutable, so the cache cannot go stale |
| 2 | `FlowRun` carries about ten indexes; some are waste | SQL for 0001 and 0002: `correlation_key` plain and `_like` (two indexes on a column that is usually `''`), `flow_id` (already the first column of `flowrun_flow_created`), `replay_of_id` and `parent_run_id` (mostly NULL), `version_id` | Medium | Make `correlation_key` nullable with a partial index where not null; drop the duplicate `flow_id` index; make the NULL-heavy foreign key indexes partial; drop `version_id` unless "runs of a version" is a real query |
| 3 | `flowrun_status_resume` is on columns changed at every transition | index on `(status, resume_at)`; every claim updates both | Medium | Partial index `WHERE resume_at IS NOT NULL`, so finished runs leave it, and the table can use in-page updates more often |
| 4 | Redundant foreign key indexes | `flowsteprun_run_id` and `flowbranchrun_run_id` duplicate the first column of their unique constraints; `flow.slug` and `flowconnector.name` get single-column indexes plus `_like` copies although lookups use the scope as well | Medium | `db_index=False` on those fields |
| 5 | The run list has no supporting index | `authoring.runs` filters `scope` and orders by `created_at` descending; existing indexes start with `flow_id` or `status`. **Measured later: 383 ms at 200,000 rows, so High** | High | Index `(scope, created_at DESC)` |
| 6 | Random UUID primary keys | `FlowRun.id` and `FlowBranchRun.id` use `uuid4` | Medium | Time-ordered UUIDv7: better index locality, creation time readable from the id (used to find audit partitions) |
| 7 | No database-level state rules | statuses are `CharField` choices; nothing ties a terminal status to `finished_at` | Medium | `CheckConstraint`: terminal status requires `finished_at`; waiting status requires `resume_at` or `awaiting_signal` |
| 8 | Published versions are protected only in Python | `FlowVersion.save` blocks edits; `queryset.update()` bypasses it | Medium | A database trigger that refuses changes to `definition` once published (a trigger, not a Django signal) |
| 9 | Wide, mixed rows | `FlowRun` has about 35 columns: immutable request data (`input`, `principal_permissions`, trace, requester) beside the hot cursor (`status`, `current_step`, `vars`, `claim_epoch`, `heartbeat_at`) | Low until measured | Do not split yet. Lower the fill factor of the table so in-page updates work, and measure update cost with the spike harness first |
| 10 | Each run copies the caller's permission list | `principal_permissions` JSON per run | Low | Store a snapshot id pointing to a deduplicated table when run counts make it visible |
| 11 | No retention for signals and branch rows | `FlowSignal`, `FlowBranchRun` are removed only through run deletion, which is not built | Medium | Part of the hot-table retention command |
| 12 | Tenant isolation is application filtering only | every query filters `scope`; no database policy | Low for most, High for regulated tenants | Optional row-level security keyed on a session setting, for hosts that need it |
| 13 | Version step index missing | needed for the packed trail | Needed for decision 2 | Store the sorted list of step keys on `FlowVersion` at publish |

Good as it is: partial unique key for idempotency, conditional updates for claims, the `claim_epoch` fence, per-version immutability intent, unique constraints that include the scope.

Not reviewed: write amplification of `FlowRun` updates and vacuum behavior under sustained load. Finding 9 stays open until that is measured.

## 4. Audit storage

### 4.1 Requirements

| Need | Meaning |
| --- | --- |
| Complete | every execution, outcome, step path, timing and error code |
| Long | years for some tenants (health care often six or more) |
| Cheap | storage grows with executions, not with step payloads |
| Tamper evident | a changed record is detectable |
| No regulated data | the trail holds no patient or customer values |
| Queryable | by rule, version, outcome, time, error, use case, evaluation |

### 4.2 Measured comparison

Spike on Postgres 16, 100,000 executions of 8 steps each, synthetic step names of 13 characters, indexes included.

| Layout | Bytes per execution | Total for 100k | Relative |
| --- | --- | --- | --- |
| A. One row per step attempt (today's `FlowStepRun` shape) | 2,086 | 199 MB | 1.0x |
| B. One row per execution, verbose JSON per step | 1,410 | 134 MB | 0.68x |
| C. One row per execution, compact JSON arrays | 863 | 82 MB | 0.41x |
| D. One row per execution, packed binary trail (12 bytes per step) | 249 | 24 MB | 0.12x |

The summary columns in B to D include a 32-byte digest per row; dropping it for hourly anchors saves about 13% of D.

Caveats: the packed layout used fixed dummy bytes, so a real trail with timestamps and branch indexes will be somewhat larger, expect 300 to 400 bytes; vacuum and write-ahead log cost were not measured; step names in real flows may be longer, which makes A worse than shown.

### 4.3 Projection (estimate: 1 million executions a day, 8 steps)

| Layout | Per day | 35 days hot | 7 years |
| --- | --- | --- | --- |
| A. Row per step, kept the whole time | 2.1 GB | 73 GB | 5.3 TB |
| D. Sealed packed trail (250 to 400 bytes) | 0.25 to 0.40 GB | not needed | 0.65 to 1.0 TB, then exported and compressed |

Hot step rows are still needed while an execution runs, so the hot table remains (about 73 GB at 35 days under A's shape). `EXPRESS` rules skip it entirely.

### 4.4 Design

```mermaid
flowchart LR
    Run["Execution<br/>(STANDARD)"] -->|each step| Hot["Hot tables<br/>FlowRun, FlowBranchRun, FlowStepRun<br/>weekly partitions, 35 days"]
    Exp["Execution<br/>(EXPRESS, in memory)"] -->|one insert, by log level| Audit
    Hot -->|"terminal state, same transaction"| Audit["FlowAudit<br/>monthly partitions<br/>summary + packed trail"]
    Run -.->|"sampled / failures"| Res["FlowRunResult<br/>one row per execution<br/>14 days"]
    Audit --> Anchor["AuditAnchor<br/>hourly root hash, chained"]
    Audit -->|"after 13 months"| Cold["Compressed files<br/>object storage + manifest"]
    Anchor --> Worm["Write-once copy<br/>(optional)"]
```

`FlowAudit` columns: finish time (partition key), execution id, scope, rule id, version id, outcome id, status, error code id, failed step index, duration, use case id, binding id, evaluation id, trail format, trail (bytea). Optional: `subject_hash`, a keyed hash of the subject id, only for use cases that must answer "everything done for this person"; it is not reversible without the key.

`trail` event, version 1 (about 18 bytes): time since start (4), step index (2), branch index (2), attempt (1), status (1), HTTP status (2), error code id (2), duration (4). Step and branch indexes refer to the version's sorted step list (finding 13), so the trail never repeats names.

Finding an execution by id: the id is a UUIDv7, which carries its creation time. The finish time lies between that and the creation time plus `MAX_DEADLINE` (30 days by default), so a lookup reads at most two monthly partitions instead of all of them.

Retention tiers:

| Tier | Holds | Default | How it ends |
| --- | --- | --- | --- |
| Hot | step rows, branch rows, signals | `MAX_DEADLINE` + 5 days (35) | drop the weekly partition once its runs are sealed |
| Results | sampled step outputs, one row per execution | 14 days | drop the weekly partition |
| Audit | sealed record | 13 months online | export month to compressed files, verify count and root, drop |
| Cold | compressed files | up to the tenant's period (default 7 years) | delete the files; optional object lock for write-once |

Tamper evidence: every hour a job writes `AuditAnchor(scope, hour, count, root, previous_root)`. `root` is a hash over that hour's records in id order. The anchor chain is cheap and has one writer per scope per hour. Copying anchors to write-once storage makes later change provable. Verification recomputes the root for a window and compares.

Regulated data: the trail has no values. Results are redacted, sampled and short-lived, and sensitive saved values are encrypted (G6), so deleting a tenant's key makes them unreadable without touching the trail. This lets an erasure request and a retention duty both hold.

### 4.5 Query paths

| Question | Path |
| --- | --- |
| Executions of a rule, newest first | `FlowAudit` by rule id and finish time, keyset paging; BRIN on finish time |
| Failures of a rule this week | partial index on non-success status per partition |
| One execution's full trail | by id, partition pruned through the UUIDv7 time |
| What happened for one person | `subject_hash` index, only where enabled |
| Dashboard | the rollup from ADR 0019, never the audit table |
| Older than 13 months | the API answers "archived" with the file location and restore time; analytics query the files directly |

## 5. Express type

| Property | `STANDARD` | `EXPRESS` |
| --- | --- | --- |
| Duration | up to `MAX_DEADLINE` (30 days default) | up to `SYNC_TIMEOUT_SECONDS` |
| Persistence | every step, in the hot tables | none while running |
| Allowed steps | all | `action`, `request`, `decision`, `compute`, `end` |
| Retry | with delays, `Retry-After`, polling | immediate re-attempt only; no delay, because a worker thread must not sleep |
| Delivery | claimed once per step, fenced | at most once; the caller may retry with the idempotency key |
| Record | hot rows, then sealed audit | sealed audit only, at log level `ALL`, `ERROR` or `OFF` |
| Typical use | claims, onboarding, approvals | price, eligibility check, fraud score, routing |

Estimate: an Express execution of 8 steps does one insert (about 250 to 400 bytes) instead of about 10 writes in separate transactions. Not measured; the refactor to run step handlers without the durable cursor is the main build risk.

## 6. Build order

| Phase | Content | Why first |
| --- | --- | --- |
| 0 | Schema corrections (findings 1 to 8, 13): cache and defer the version, trim indexes, add the run list index, UUIDv7, check constraints, immutability trigger | cheap, removes waste before volume exists |
| 1 | ADR 0019 phase 1 (owner, visibility, params, library) | needed by bindings |
| 2 | Bindings, use cases, evaluate | ADR 0019 phase 2 |
| 3 | `FlowAudit`, trail encoder, sealing in the terminal transaction, partitions, maintenance command, anchors | storage and audit, on `STANDARD` first |
| 4 | `EXPRESS` type | needs the sealed record to exist |
| 5 | G1, G2, G6, G7 (expressions, error info, sensitive values, decimals) | what real rules in both domains need soonest |
| 6 | G3, G4, G5 (weights, redrive, dry run), `call_rule`, standalone host with OpenAPI | rollout and reach |

Tests that must fail before each change: the cached definition is reused across claims and rebuilt for a new version; the run list uses the new index (query plan assertion); a terminal run without `finished_at` is refused by the database; a published definition cannot be changed even by `queryset.update`; a sealed record exists exactly once per terminal execution even when the finish is retried; the trail decodes to the same steps as the hot rows; the same execution is found by id across a month boundary; changing one record changes its hour's root; an Express rule with a delay step is refused at publish; an Express execution writes no hot rows; dropping a hot partition never removes unsealed runs.

## 7. Open questions

1. Audit period: is seven years the right default? Health care may need longer, and e-commerce usually needs far less.
2. Should `STANDARD` also seal at terminal state only, or also write a partial seal when a run waits longer than a week?
3. Is a standalone service acceptable for the NestJS project, with its own Postgres, or must the engine share the project's database?
4. Which log level should Express default to: `ERROR` (cheapest) or `ALL`?
