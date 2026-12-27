# Generic workflow platform

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path; unconfirmed inputs are marked `[ASSUMPTION]`.

Readers: engineers who will build it, and `/plan` and `/qa`. Binding rules: [platform spine](workflow-platform-spine/ARCHITECTURE-SPINE.md) (AD-19 to AD-30, AD-32, AD-34, AD-36 to AD-38) and [Temporal spine](temporal-runtime-spine/ARCHITECTURE-SPINE.md) (AD-1 to AD-18). How runs execute at scale is in [temporal-runtime.md](temporal-runtime.md). Consistency, rollback, concurrency and recovery are in [reliability-guarantees.md](reliability-guarantees.md).

## 0. Business value

Operations staff can build and change workflows from approved building blocks. Engineers supply those blocks and handle complex flows. Every change has a second person, and every run can be explained later.

| Request | Today | This design adds |
| --- | --- | --- |
| Generic | Works in any Django host, no Saleor code | Committed API and definition contracts, ready for a service |
| Synchronous and asynchronous | Both, started by API only | Start or wake a flow from Kafka and CDC events |
| Tracing | Trace context in and out, span hook | One trace from event to child runs, ready-made exporter |
| Monitoring | None | Metrics, dashboards, alerts |
| Engineers and non-engineers | Designer suited to engineers; author publishes alone | Predefined steps, Git workflow, two permission levels, approval, tests |
| Audit | Operator actions on runs | Change and approval history, sealed run trail |
| Predefined steps | Actions and connectors in code or admin | Versioned step catalogue, flow templates |
| Condition and formula | Conditions; arithmetic, `min`, `max`, `abs`, `round` | List conditions, named definitions, more functions, preview |
| Parallel and sub-workflow | Parallel and `for_each` in the engine | Sub-workflow step; loops and waits in the designer |

**Success measures:** a non-engineer builds, tests and submits a flow without an engineer; an auditor answers "who approved the version that handled this order, and why was it refused?" in under 5 minutes; no event starts the same work twice.

## 1. Overview

![Containers](workflow-platform-c4-container.png)

System context: [workflow-platform-c4-context.png](workflow-platform-c4-context.png).

The engine keeps one service layer. New parts sit in front of it (authoring, approval, event consumer) or behind it (audit, telemetry). The runtimes change only for sub-workflows.

## 2. Authoring

| | Non-engineer | Engineer |
| --- | --- | --- |
| Permission | `rule_engine.compose` | `rule_engine.author` |
| Tool | Designer | Designer or Git files |
| Can use | Predefined steps, conditions, formulas, delay, parallel, loop, sub-workflow | Also raw actions, requests, publish and signals |
| Creates predefined steps | No | Yes |
| Goes live | After a second person approves | Same |

### 2.1 A predefined step

An engineer publishes this once:

```json
{
  "slug": "notify-customer", "version": 3,
  "title": "Notify customer", "category": "Messaging", "risk": "EXTERNAL",
  "help": "Sends the chosen message to the customer of this order.",
  "params": [
    {"name": "order_id", "type": "string", "required": true, "label": "Order"},
    {"name": "message", "type": "enum", "choices": ["approved", "refused"], "label": "Message"}
  ],
  "outputs": [{"name": "message_id", "type": "string", "label": "Message id"}],
  "step": {
    "type": "action", "action": "messaging.notify",
    "with": {"order_id": "{{params.order_id}}", "template": "{{params.message}}"},
    "save": {"message_id": "message_id"}
  }
}
```

An author sees a block with two fields. The draft stores:

```json
{"uses": "notify-customer@3", "with": {"order_id": "$.input.order_id", "message": "approved"}, "next": "end"}
```

At submission it becomes a plain `action` step with `"origin": "notify-customer@3"`. `{{params.x}}` replaces whole values only, never part of a string, so a parameter cannot change a path or add a field. When the value is a reference, it is checked against the parameter's type and choices as the step runs.

### 2.2 Conditions and formulas

A condition is built from rows (field, comparison, value) joined by all, any and not. A formula sets a value:

```text
when(total > 1000, round(total * 0.95), total)
days_between(input.ordered_at, run.started_at)
```

Lists use conditions such as "any item where quantity > 10", and `sum` or `count`. Money stays exact because numbers are decimals. `POST expressions/preview/` evaluates against a sample and returns the value or a readable error.

### 2.3 From draft to live

```mermaid
stateDiagram-v2
  [*] --> DRAFT
  DRAFT --> SUBMITTED: submit (valid, tests pass)
  SUBMITTED --> DRAFT: reject, or any edit
  SUBMITTED --> PUBLISHED: approve (different person)
  PUBLISHED --> ARCHIVED: newer version approved
  ARCHIVED --> PUBLISHED: restore (audited)
```

### 2.4 Changing rules without downtime

Temporal does not provide this by itself: it normally keeps workflow logic in code. Here a rule is data that one generic workflow reads (AD-3), so publishing a rule is not a deploy.

| Change | Deploy? | Takes effect |
| --- | --- | --- |
| Formula, condition, threshold, route, delay or retry | No | Next run, once published |
| Load a field through an existing action or connector | No | Next run, once published |
| Add an optional input field | No | Next run, once published |
| Add a required input field, or remove one | No, but callers must change | Refused until the breaking change is accepted |
| New connector | No | When a published flow uses it |
| Edit a connector | No | Once approved, at the next request. **Open runs are affected too** |
| New action, or new formula function | Rolling deploy, without downtime | After every worker has it and a version that uses it is published |

**Deploy first, then publish.** Each worker records what it can run. Approval is refused while any live worker lacks something the version needs (AD-36), and the message names the action and the worker.

**Open runs keep the version they started with**, which keeps the audit correct and the replay safe. When a version turns out to be faulty (AD-37):

1. Publish the fix, or restore the earlier version. New runs are now correct.
2. List the open runs of the faulty version. The list shows the current step of each, what would be undone, and which runs have passed the point of no return.
3. Choose *leave*, *cancel*, or *replace*, and give a reason. Replacing undoes the old run and then starts a new one with the same input. Approvals must be given again.
4. Follow the batch. Runs that need a person are listed separately.

**Values that must change for open runs too**, such as a tax rate or a credit limit, do not belong in a formula. Load them in a step just before they are used.

### 2.5 How rules are versioned

The version lives in the engine's database, not in Temporal. When a run starts, the published definition is copied into the workflow's input, so later versions cannot affect it. Every kind of change has its own version:

| What changes | Version | Do open runs change? |
| --- | --- | --- |
| Formula, condition, route, field loading | Flow version: 7, 8, 9. Published versions cannot be edited | No |
| Predefined step, sub-workflow | Pinned at submission, such as `notify-customer@3` | No |
| Input or output contract | Contract number, raised by a breaking change. Callers can state the one they expect | No |
| How the engine evaluates, such as rounding | `semantics_version`, fixed at start (AD-13) | No |
| Order of Temporal commands in the generic workflow | `workflow.patched()` and replay tests (AD-13) | No |
| Meaning or models of an action | New action name, such as `pricing.quote.v2` (AD-38) | No |
| Fix inside an action that keeps its meaning | Build id in the audit trail (AD-38) | **Yes**, after the deploy |
| Connector | Its own approved versions (AD-23) | **Yes**, at the next request |

Only `workflow.patched()` is a Temporal feature, and rule authors never see it.

To change an action: add the new one beside the old, deploy, publish flow versions that use it, and remove the old one when `rule_engine_action_usage` shows that nothing needs it.

Keep business calculations in formulas, where they are versioned and approved. Use actions to load and save data.

## 3. Starting a flow

| Way | Mode | Answer |
| --- | --- | --- |
| HTTP API, `mode=sync` | Within the request, up to 10 s, no waiting steps | Result |
| HTTP API, `mode=async` | On a worker | 202 with run id |
| Kafka or CDC event | On a worker | Offset committed |
| Parent flow | On a worker | Result as a signal to the parent |

### 3.1 From event to run

```mermaid
sequenceDiagram
  participant K as Kafka topic
  participant C as Consumer
  participant S as Engine service
  participant P as Host Postgres
  participant R as Runtime
  K->>C: batch of records
  C->>C: decode, check age, resolve scope
  C->>C: match triggers, map fields to input
  C->>S: start_run or send_signal, key from the event id
  S->>P: insert run (existing key: already handled)
  P-->>C: committed
  C->>K: commit offset
  S->>R: start after commit
  Note over C,P: database down: pause the partition
  Note over C,S: scope over its limit: retry 30 s, then record for replay
```

### 3.2 A CDC trigger

```json
{
  "source": "orders-cdc", "flow": "order-review", "effect": "START",
  "operations": ["update"], "changed": ["status"],
  "when": {"ref": "$.event.after.status", "op": "eq", "value": "paid"},
  "input": {"order_id": "$.event.after.id"},
  "run_as": "app:order-automation", "enabled": true
}
```

The host decides which applications may appear in `run_as` for each scope, and the approver sees the permissions this gives.

Only `order_id` is kept. The rest of the row is dropped in memory.

## 4. Parallel and sub-workflow

```json
"check_payment": {
  "type": "subflow", "flow": "payment-check", "version": 4,
  "input": {"order_id": "$.input.order_id"},
  "save": {"score": "score"},
  "on_error": {"SUBFLOW_FAILED": "manual_review"},
  "next": "decide"
}
```

- `version` is filled in at submission.
- Three checks at once are a `parallel` step with one `subflow` per branch. A list is a `for_each` with a `subflow` in its body.
- When a join, timeout or cancel ends the wait, the child is cancelled, and the parent waits for its undo steps.
- A child starts only if it is enabled and the caller may run it.
- The run graph shows a child as one node with its status, which opens the child's graph.

## 5. Audit

For one run, `GET audit/runs/<id>/` returns:

| Question | Source |
| --- | --- |
| What started it? | Caller, trigger with topic position, or parent run |
| Which rules applied? | Version number and hash |
| Which code ran? | Worker build id of each step with an effect |
| Who wrote, submitted and approved them? | `FlowChangeEvent` |
| What happened, and when? | Sealed trail: step, attempt, result code, time |
| Why this path? | Case chosen and which checks were true |
| Who intervened? | `FlowControlEvent` |
| Has it been changed since? | Hourly anchor, compared with the write-once copy |

`GET audit/changes/?flow=` lists changes. Both need `rule_engine.audit`.

## 6. Monitoring and tracing

| Metric | Type | Labels |
| --- | --- | --- |
| `rule_engine_runs_total` | Counter | flow, runtime, outcome, trigger kind |
| `rule_engine_run_duration_seconds` | Histogram | flow, runtime |
| `rule_engine_step_duration_seconds` | Histogram | step type, outcome |
| `rule_engine_step_failures_total` | Counter | flow, step type, error code |
| `rule_engine_waiting_runs` | Gauge | runtime |
| `rule_engine_start_delay_seconds` | Histogram | runtime |
| `rule_engine_event_lag_seconds` | Gauge | source |
| `rule_engine_events_total` | Counter | source, result (matched, unmatched, duplicate, rejected, too old) |
| `rule_engine_outbox_oldest_seconds` | Gauge | none |

| Alert | Condition `[ASSUMPTION]` | First action |
| --- | --- | --- |
| Runs are not starting | Start delay p95 over 30 s for 5 minutes | Check workers and runtime |
| Events are delayed | Lag over 5 minutes | Check for a paused partition |
| A flow is failing | Failures over 5% for 10 minutes, at least 20 runs | Open the flow's failed runs |
| Undo failed | Any `COMPENSATION_FAILED` | Operator resolves the run |
| Trigger paused itself | Any | Look for a loop |
| Audit gap | Anchor missing for 2 hours | Check the anchor job |

Each alert links to the run list, and each run links to its trace.

## 7. Data model

| Table | Change |
| --- | --- |
| `Flow` | Add `managed_by`, `is_template` |
| `FlowVersion` | Add `source` (unexpanded draft), `submitted_by`, `submitted_at`; new `SUBMITTED` status. Deleting a flow no longer deletes versions |
| `FlowReview` | New: version, hash, decision, reviewer, reason, time |
| `FlowDraftEditor` | New: version, editor. Used to refuse self-approval |
| `FlowTestCase` | New: version, input, mocks, expected result |
| `StepTemplate`, `StepTemplateVersion` | New |
| `EventSource`, `FlowTrigger`, each with a version table | New. The version holds the settings and approval; the parent row keeps the permanent id |
| `EventRejection` | New: position, reason, replayed time |
| `FlowConnector` | Add a version table for approval |
| `FlowStepRun`, `StepReceipt`, `FlowAudit` | Add the worker build id |
| `WorkerCapability` | New: process, build id, runtime, queues, actions with model hashes, functions, `semantics_version`, last seen |
| `RunReplacement` | New: batch, old run, new run, state, reason. `FlowRun` gets `replaced_by` |
| `FlowRun` | Reuse `parent_run`; add `parent_step`, `parent_branch`, `trigger`, `start_ref` (topic position), `chain_depth`. Index `(flow, correlation_key)` for open runs |
| `FlowChangeEvent`, `AuditAnchor` | New, append-only. `FlowAudit` as in ADR 0041 |
| `FlowControlEvent` | Run id becomes a plain value, so purging a run keeps the record |

## 8. API

| Endpoint | Permission |
| --- | --- |
| `POST flows/<slug>/submit/` | `compose` or `author` |
| `POST flows/<slug>/approve/`, `/reject/` | `approve`, not an editor |
| `POST flows/<slug>/restore/`, `/disable/` | `operate` |
| `GET flows/<slug>/versions/<n>/open-runs/` | `operate` |
| `POST flows/<slug>/versions/<n>/open-runs/cancel/`, `/replace/` | `operate` |
| `GET flows/<slug>/diff/` | `compose`, `author` or `approve` |
| `POST flows/<slug>/tests/run/` | `compose` or `author` |
| `GET, POST step-templates/` | read: `compose`; write: `author` |
| `GET, POST triggers/`, `event-sources/` | read: `author`; write: `author`; live after approval |
| `POST event-sources/<name>/replay/` | `operate` |
| `POST expressions/preview/` | `compose` |
| `GET audit/runs/<id>/`, `audit/changes/` | `audit` |

`publish/` stays and returns 409 `APPROVAL_REQUIRED` until the submission is approved.

## 9. Quality targets

| Quality | Target | Mechanism | Check |
| --- | --- | --- | --- |
| Event to first step | p95 under 5 s | AD-24 | Load test |
| Event throughput | 1,000 events/s per consumer, 5% matched `[ASSUMPTION]` | Filter before any write | Load test |
| Repeated events | No second run for one event | AD-24 | Kill the consumer between database commit and offset commit; re-send at a new offset |
| Separation of duties | No path to publish alone | AD-23 | Tests on service, API, admin and command, for submitter, editor, commit author and approver. Host settings that turn approval off are the only exceptions |
| Tenant isolation | No template, trigger, event or audit record crosses scopes | AD-10, AD-21, AD-24 | Security tests per endpoint |
| Audit completeness | Every terminal run has one record | AD-7, AD-27 | Daily comparison of run and audit counts |
| Rule change | No downtime and no failed step from a missing action | AD-36 | Publish during a rolling deploy: refused. Publish after it, under load: no failed runs |
| Same behaviour | Sub-workflows equal on both runtimes | AD-14 | Conformance suite |
| Usability | 4 of 5 non-engineers build and submit a sample flow unaided | Step catalogue, tests | Moderated test |

## 10. Failure modes

| Failure | What happens |
| --- | --- |
| Consumer crashes after the database commit | The event is read again and its key already exists |
| Malformed event | Recorded without payload, topic continues |
| Consumer stopped longer than the maximum age | Old events are recorded as skipped; operator replays them |
| Kafka unavailable | No new event starts; open runs and the API continue |
| Flow triggers itself through CDC | Trigger pauses at 10 starts a minute or 200 a day for one key, and records where it stopped |
| One tenant is over its limit | Its events are recorded for replay after 30 seconds; other tenants continue |
| Predefined step has a bug | New version; the console lists flows to upgrade |
| Child run lost | Marked `RUNTIME_LOST`; its parent receives `SUBFLOW_FAILED` |
| Metrics or trace backend down | Runs continue; telemetry is dropped |
| Action changed in place in a way that alters its models | CI fails; if it is deployed anyway, new workers report not ready |
| Flow published before all workers have its action | Refused with `WORKERS_NOT_READY` |
| Worker image rolled back below what live flows need | New processes report not ready; the old ones keep working |
| Faulty version has open runs | An operator replaces them in a batch; runs past `no_return` are left for a person |
| Service stops during a replacement batch | The batch continues; no run is replaced twice |
| Definition edited during review | Approval fails because the hash changed |

## 11. Sizing and cost

- Every sub-workflow is a run. Count children in the 1 to 50 million runs a month. At an average of one child per run, 25 million starts fill the 50 million tier.
- Extra load per cell: 2 consumer processes, small metadata tables, and one write-once bucket for anchors. Rough cost $50 to $150 a month `[ASSUMPTION]`, unquoted. Kafka, Debezium and the metrics backend are not included.
- The tier costs in [temporal-runtime.md](temporal-runtime.md) section 8a still apply. **The monthly ceiling is still not set, so `/infra` stays blocked.**

## 12. Build order for both designs

| Phase | Content | Why here |
| --- | --- | --- |
| P0 | Semantics core, conformance suite, sealed trail, undo of uncertain steps | Everything else builds on it |
| P1 | Approval, change history, permission levels, finding M-02, one run at a time per record, worker check before publishing, replacing open runs, `actions.lock` and build ids | Closes the gap that one person can publish alone |
| P2 | Predefined steps, tests with mocks, formula functions, new designer blocks | Opens authoring to non-engineers |
| P3 | Run graph, metrics, trace exporter, audit view | Visible value on the current runtime |
| P4 | Sub-workflow on the Postgres runner | Used by the Temporal workflow later |
| P5 | Kafka and CDC triggers, starting with the re-sent event test; outbox sources and their repair job | Raises volume, so monitoring comes first |
| P6 | Temporal runtime (P1, P3 and P4 of its own plan) | Needed when volume or cost justifies it |

P0 to P5 need no Temporal cluster and no infrastructure budget beyond the consumers. P1 to P3 can run in parallel with two teams.

## 13. Decisions register

| ADR | Decision | Trade-offs |
| --- | --- | --- |
| [0044](../adr/0044-one-definition-and-predefined-steps.md) | One definition, predefined steps | TO-86 to 89 |
| [0045](../adr/0045-submission-tests-and-approval.md) | Submission, tests, approval | TO-90 to 92, 104 |
| [0046](../adr/0046-event-triggers-from-kafka-and-cdc.md) | Event triggers | TO-93 to 96, 103 |
| [0047](../adr/0047-sub-workflow-as-a-linked-run.md) | Sub-workflow | TO-97, 98 |
| [0048](../adr/0048-audit-of-change-approval-and-execution.md) | Audit | TO-99, 100 |
| [0055](../adr/0055-changing-rules-without-downtime.md) | Changing rules without downtime | TO-120 to 122 |
| [0056](../adr/0056-versioning-of-action-code.md) | Versioning of action code | TO-123, 124 |
| [0049](../adr/0049-telemetry-and-neutral-contracts.md) | Telemetry, contracts | TO-101, 102 |

## 14. Open questions

Q1 to Q5 are in [temporal-runtime.md](temporal-runtime.md) section 12.

| # | Question | Needed for |
| --- | --- | --- |
| Q6 | Which topics come first, in what format, and will table owners allow full previous values? | P5 |
| Q7 | Who approves in each scope? At least two people are needed | P1 |
| Q8 | Does a merged Git review count as the second person? Off by default | P1 |
| Q9 | May audit records stay after a tenant is deleted? | P1 |

## 15. Sources

Checked 2026-12-26: [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), [Debezium event flattening](https://debezium.io/documentation/reference/transformations/event-flattening.html) (tombstones), [Temporal Python observability](https://docs.temporal.io/develop/python/observability), [confluent-kafka releases](https://packagetrack.dev/pypi/confluent-kafka) (third-party tracker). Debezium's behaviour on repeated events could not be confirmed from its page.
