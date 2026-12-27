---
name: 'workflow-platform'
type: architecture-spine
purpose: build-substrate
altitude: feature
paradigm: 'one flow definition language; many ways to author it and many ways to start it, all through one service layer'
scope: 'Authoring, predefined steps, conditions and formulas, approval, event triggers, sub-workflows, audit and monitoring in rule-engine-core and its Angular console'
status: final
created: '2026-12-26'
updated: '2026-12-26'
binds: [WP-AUTHORING, WP-LIFECYCLE, WP-TRIGGERS, WP-SUBFLOW, WP-AUDIT, WP-OBSERVABILITY, UI-DESIGNER]
sources: [.memlog.md]
companions: [../workflow-platform.md, ../temporal-runtime-spine/ARCHITECTURE-SPINE.md, ../../trade-offs/workflow-platform-trade-offs.md, ../reliability-guarantees.md, ../../adr/0051-consistency-from-source-change-to-run.md, ../../adr/0053-concurrent-runs-on-one-record.md, ../../adr/0055-changing-rules-without-downtime.md, ../../adr/0056-versioning-of-action-code.md]
---

# Architecture Spine: generic workflow platform

Rule numbers continue from the Temporal runtime spine (AD-1 to AD-18), which stays in force.

## Design Paradigm

**One language, one service layer.** Every authoring method produces the same flow definition. Every way of starting a run calls the same service functions. The runtimes never know who wrote a flow or what started it.

```mermaid
flowchart LR
  D["Designer<br/>non-engineers"] --> L
  G["Files in Git<br/>engineers"] --> L
  L["Lifecycle<br/>expand · validate · test · approve"] --> V[("Published version")]
  H["HTTP API"] --> S
  K["Kafka consumer"] --> S
  P["Parent flow"] --> S
  S["rule_engine service<br/>start · signal · cancel"] --> R{{"Runtime port"}}
  V --> S
  R --> E["Audit trail, spans, metrics"]
```

## Inherited Invariants

| Inherited | From parent | Binds here |
| --- | --- | --- |
| AD-1 to AD-18 | temporal-runtime spine | Runtime port, receipts, sealed trail, scope binding, conformance |
| ADR 0013 | rule-engine-core | Definitions are data. No author code is executed |
| ADR 0015 decision 4 | rule-engine-core | Triggers are data with a key that names the occurrence |
| ADR 0020, 0021 | rule-engine-core | Sealed trail, hourly anchors, decision bitmask, named definitions, list conditions |
| ADR 0020 decision 2 | rule-engine-core | Audit retention |
| ADR-0027, 0028 | Saleor | Hosts connect through an adapter. Flow data carries ids, not personal data |

## Invariants & Rules

### AD-19: One definition, whoever wrote it

- **Binds:** WP-AUTHORING
- **Prevents:** a designer dialect and a code dialect that drift apart
- **Rule:** the designer, Git files and templates all produce a `FlowDefinition` checked by the same server-side validator. A flow has one source of edits, `managed_by`: `console` or `git`. Git-managed flows are read-only in the designer. Changing `managed_by` is an audited action.

### AD-20: Predefined steps are versioned data that expand at submission

- **Binds:** WP-AUTHORING, UI-DESIGNER
- **Prevents:** a live flow changing because a shared step changed; new step kinds in the runtimes
- **Rule:** a `StepTemplate` wraps one existing step type with a title, help text, category, risk (`READ`, `WRITE`, `EXTERNAL`), fixed fields and typed parameters. Drafts refer to it as `slug@version`. Submission replaces it with a plain step carrying `origin: slug@version` and the parameter rules. A parameter given as a reference is checked against its type and choices when the step runs; a bad value fails the step. Published template versions never change. Step types themselves are a closed list in engine code.

### AD-21: What an author may use depends on permission, checked on the server

- **Binds:** WP-AUTHORING, WP-LIFECYCLE
- **Prevents:** a non-engineer reaching a raw request or action by editing the payload
- **Rule:** `rule_engine.compose` allows predefined steps, `decision`, `compute`, `delay`, `parallel`, `for_each`, `subflow` and `end`. Raw `action`, `request`, `publish` and `await_signal` need `rule_engine.author`. The server applies this to the unexpanded draft on submission, including every nested part: with `compose`, a `compensate` must also be a predefined step. An `origin` sent by a client is refused. A flow may only use connectors, actions and sub-flows visible to its scope.

### AD-22: Conditions and formulas stay a restricted, pure language

- **Binds:** WP-AUTHORING, WP-SUBFLOW
- **Prevents:** code execution by authors; a formula giving different results on replay or in the browser
- **Rule:** the existing evaluators grow only by named, pure functions with a fixed result for fixed input, and by read-only names: `input.x`, `vars.x`, `run.started_at` (the run's `created_at`), and list names as arguments of `sum` and `count`. No other attribute access is allowed. The current time is not a function. Numbers are decimals. Each decision and formula states what a missing value means: `fail` or a default. New behaviour is selected by `semantics_version` (AD-13). The console never evaluates a formula itself; it calls the engine.

### AD-23: Nothing goes live without a second person

- **Binds:** WP-LIFECYCLE
- **Prevents:** self-approval; approving one thing and publishing another
- **Rule:** a version moves `DRAFT → SUBMITTED → PUBLISHED → ARCHIVED`; rejection returns it to `DRAFT`. An approval is tied to the hash of the expanded definition. The approver needs `rule_engine.approve` and must not be the submitter or anyone who edited that draft. For Git flows, the authors of all commits since the last published version count as editors; if one cannot be matched to a host user, submission is refused. The service enforces this under a lock on the flow. `start_run` refuses a version without a matching approval, and a database constraint protects the active version, so the admin site cannot skip it. Lifecycle fields and `run_permission` are read-only in the admin. `StepTemplate`, `FlowTrigger`, `EventSource`, `FlowConnector` and changes to `run_permission` have their own versions and the same approval; a flow's hash excludes them. One person with `rule_engine.operate` may disable or re-enable a flow, restore a version approved before, or rotate a secret; all are audited. The only exceptions are the host settings `REQUIRE_APPROVAL=False` and `TRUST_GIT_REVIEW=True`; each use is written to the audit.

### AD-24: Events enter through one consumer and the normal service functions

- **Binds:** WP-TRIGGERS
- **Prevents:** duplicate or lost starts; one bad event stopping a topic; replaying old events into new runs
- **Rule:** the consumer turns a record into an `Event` (id, key, operation, before, after, time, trace), matches triggers and calls `start_run` or `send_signal`. It commits the Kafka offset only after the database commit. The occurrence key comes from the trigger's permanent id and the event id. An existing key means "already handled", even if the input differs. `SIGNAL` goes to every open run of the named flow with that correlation key. A bad event is recorded without its payload and skipped. An unavailable database pauses the partition. A 429 for one scope is retried for up to 30 seconds; then the event's position is recorded for replay, so one tenant cannot stop the others. Age is measured when the event is first read; one older than the source's maximum, always shorter than run retention, is recorded and skipped. An operator replay ignores age but takes only recorded positions, each once. `run_as` must be an application from the host's allowlist for the event's scope, and the submitter needs permission to act as it. Its permissions are loaded for that scope at each start; without `PRINCIPAL_LOADER`, triggers are refused.

### AD-25: A sub-workflow is a linked run

- **Binds:** WP-SUBFLOW
- **Prevents:** different behaviour per runtime; unbounded trees; undo of a child nobody asked for
- **Rule:** `subflow` starts a child run with key `sub:run:branch:step`. Only a version that is or was published can be pinned, at the parent's submission. Starting a child checks that its flow is enabled and that the inherited principal has its `run_permission`; otherwise the step fails with `SUBFLOW_FAILED`. The child inherits scope, principal, trace, chain depth and runtime (the one exception to `Flow.runtime` in AD-2, so AD-8 is checked for every pinned child), and a deadline no later than the parent's. Its final transaction writes an internal signal to the parent, delivered as in AD-4. When a join, join timeout, deadline or cancel ends the wait, the child is cancelled, and the parent neither finalises nor compensates until the child is terminal. A child that succeeded anyway counts as a completed step for undo. Locks are taken parent first, then child. A failed or cancelled child undoes itself. The parent undoes a successful child only through the step's own `compensate`. A child that ends after its `no_return` step reports it, and the parent then undoes nothing (AD-33). Submission refuses depth above 3 or a worst case above 1,000 runs. A child's run row is kept until its parent has ended.

### AD-26: Events cannot start an endless loop

- **Binds:** WP-TRIGGERS, WP-SUBFLOW
- **Prevents:** a flow that changes a row, which triggers the same flow again
- **Rule:** a CDC trigger must name its operations, and for updates the fields that must have changed. A `START` trigger needs a flow with `correlation`, and an event with an empty value is rejected. A trigger pauses itself and raises an alert above 10 starts a minute or 200 a day for one correlation key (both adjustable per trigger, with approval). A paused trigger records the position where it stopped, for replay. Chain depth is stored on the run, set only by the engine, passed to children and sent as `x-chain-depth`; a start above 5 is refused. CDC events carry no depth, so slow CDC loops are limited, not prevented. Engine tables are never event sources.

### AD-27: Audit covers change, approval and execution, without values

- **Binds:** WP-AUDIT
- **Prevents:** a run that cannot be traced to who approved its version; personal data in long-lived records
- **Rule:** three append-only records: `FlowChangeEvent` (who changed, submitted, approved, rejected, published, restored or disabled what, with hashes), `FlowControlEvent` (operator actions) and `FlowAudit` (sealed run trail with start cause, version hash, decision bitmask and `origin` of steps). They hold run, flow and parent ids as plain values, not foreign keys, so purging a run never touches them. They hold ids, codes, times and hashes, never business values. The application's database role can only insert and read them; a maintenance role drops expired partitions. Hourly anchors cover all three and are copied to write-once storage outside the database. Versions and templates are kept as long as an audit record names them. Deleting a scope removes its flows' drafts, runs, triggers and secrets through the maintenance role; audit records, the versions they name and the anchors stay until their retention ends.

### AD-28: Telemetry is neutral, cheap and harmless

- **Binds:** WP-OBSERVABILITY
- **Prevents:** a metrics store overloaded by labels; telemetry that fails a run or leaks data
- **Rule:** the core emits spans through `TRACE_EXPORTER` and measurements through a new `METRICS` hook, both no-op by default; the `otel` extra implements them. Metric labels are limited to flow slug, runtime, step type, outcome, error code, trigger kind and source. Run ids, scopes and correlation keys appear only in spans and logs. A telemetry error is logged and ignored.

### AD-29: The core stays host-neutral and language-neutral

- **Binds:** all
- **Prevents:** a rewrite when a non-Django product needs the engine
- **Rule:** every feature here is reachable through the HTTP API, described by a committed OpenAPI file and definition JSON Schema that CI checks. No contract names a Python type, a Django model or Saleor. Host behaviour enters only through hooks. Products in other languages integrate with `request` steps, events and signals.

### AD-30: Flows are tested without side effects

- **Binds:** WP-LIFECYCLE
- **Prevents:** a test run that sends a real order or email
- **Rule:** a `FlowTestCase` holds an input, a mocked result per effect step and the expected outcome, output and path. The test runner uses `rule_engine.semantics` only and cannot call an action, connector, broker or runtime. An effect step without a mock fails the test. Submission needs at least one test and all tests passing.

### AD-32: An event is a notice, and a business fact arrives whole

- **Binds:** WP-TRIGGERS, authoring
- **Prevents:** a flow acting on half of a transaction, on old data, or never starting because an event was lost
- **Rule:** host code that changes data in the engine's database starts the run inside the same transaction, with `mode="async"`. An event source is `outbox` or `row`; a change that spans several rows needs `outbox`. A flow started by an event takes the record's id and version, and first reads the current record from its owner. An older version than the event's is a retryable failure; a condition that no longer holds ends the run as `stale`. Outbox rows are kept for the maximum event age, and a repair job passes them through normal matching again, only to `START` triggers published before the event. Events recorded as skipped or rejected count as handled. A source whose heartbeat stops raises an alert.

### AD-34: One record, one writer at a time where the flow asks for it

- **Binds:** WP-TRIGGERS, WP-AUTHORING, WP-SUBFLOW
- **Prevents:** two runs changing the same record; a lost update between a run and a person
- **Rule:** `concurrency` is `allow`, `refuse`, `queue` or `latest` for each `correlation` key. It is enforced in the host database above the runtime port, with an advisory lock per scope, flow and key and a unique index on the run that holds the key. A waiting run is never given to a runtime: signals to it are saved for later, cancel ends it in the database, and `begin_run` refuses it. Every path that ends a run passes the key on in the same transaction, except that a run marked for attention keeps it until an operator releases it. Locks are taken in the order ending run, key, waiting runs. The deadline of a waiting run starts when it gets the key. Sub-workflow children neither take nor wait for a key. No database lock is held between steps: an action that changes a record compares its version and reports `CONFLICT`.

### AD-36: Only what every worker can run is published

- **Binds:** WP-LIFECYCLE, RT-OPERATIONS
- **Prevents:** a new rule reaching a worker that lacks its action or function; a worker rollback breaking live flows
- **Rule:** every process that can execute steps records its actions (with a hash of their models), formula functions and `semantics_version` in the host database, and refreshes this while it lives. Approving or restoring a version is refused with `WORKERS_NOT_READY` unless every live process has all that the version and its pinned sub-workflows need. A process that lacks something an active version or open run needs reports itself as not ready. Code is deployed first, then the flow is published.

### AD-37: Open runs keep their rules; a faulty version is replaced run by run

- **Binds:** WP-LIFECYCLE, WP-AUDIT
- **Prevents:** a run changing rules halfway; open runs left on a formula known to be wrong; a bulk action that undoes work nobody expected
- **Rule:** a run never changes version. An operator with `rule_engine.operate` lists a version's open runs, sees what would be undone, and cancels or replaces them in one audited batch. Replacing means cancel, undo, then a new run on the active version, started in the transaction that ends the old run, with the same input, requester and correlation key, and the key `replace:<old run id>`. It is refused when the active version is still faulty or does not accept the input. Runs past `no_return` or already undoing are left for a person, and no new run starts after a failed undo. The batch is stored, limited in rate, and continues after a crash. Children are replaced only through their parent.

### AD-38: A changed action gets a new name, and the audit names the build

- **Binds:** WP-LIFECYCLE, WP-AUDIT, authoring
- **Prevents:** open runs changing behaviour after a deploy while the audit still shows the same version
- **Rule:** an action whose meaning or models change is registered under a new name (`pricing.quote.v2`); only fixes that keep the meaning change it in place. CI compares the code with a committed `actions.lock` and fails on a changed model under the same name. An old action is removed only when no active version, pinned sub-workflow or open run needs it. Each effect step records the worker's build id, from `RULE_ENGINE_BUILD_ID`, and the sealed trail keeps it. Workflow code never reads the build id.

## Consistency Conventions

| Concern | Convention |
| --- | --- |
| Optional packages | `rule_engine_kafka` (extra `kafka`), `rule_engine_otel` (extra `otel`). They import `rule_engine`, never the reverse |
| Permissions | `compose`, `author`, `approve`, `operate`, `audit`, each prefixed `rule_engine.` |
| Definition changes | New fields are optional, so published versions stay valid |
| Occurrence keys | SHA-256 of the parts, prefixed by kind (`evt:`, `sub:`, `detach:`), at most 200 characters |
| New error codes | `SUBFLOW_FAILED`, `SUBFLOW_LIMIT`, `EVENT_REJECTED`, `APPROVAL_REQUIRED`, `SELF_APPROVAL`, `STEP_NOT_ALLOWED`, `KEY_BUSY`, `KEY_QUEUE_FULL`, `SUPERSEDED`, `WORKERS_NOT_READY` |
| Metric names | `rule_engine_<noun>_<unit>` |

## Stack

| Name | Version |
| --- | --- |
| confluent-kafka (Python) | 2.16.2 |
| Debezium event format | 3.8 |
| Temporal and other versions | See the temporal-runtime spine |

## Structural Seed

```text
rule_engine/
  lifecycle.py      # submit, approve, reject, publish, restore
  templates.py      # StepTemplate, expansion
  triggers.py       # Event, matching, input mapping, loop guard
  subflow.py        # pinning, limits, parent notification
  dry_run.py        # test cases on the semantics core
  audit.py          # change events, trail reader, anchors
  telemetry.py      # METRICS hook, metric names
rule_engine_kafka/  # consumer, decoders: json, debezium, cloudevents
rule_engine_otel/   # span and metric exporters
```

```mermaid
erDiagram
  FLOW ||--o{ FLOW_VERSION : has
  FLOW_VERSION ||--o{ FLOW_TEST_CASE : "tested by"
  FLOW_VERSION ||--o{ FLOW_REVIEW : "decided by"
  STEP_TEMPLATE ||--o{ STEP_TEMPLATE_VERSION : has
  FLOW_VERSION }o--o{ STEP_TEMPLATE_VERSION : "expanded from"
  EVENT_SOURCE ||--o{ EVENT_SOURCE_VERSION : has
  FLOW_TRIGGER ||--o{ FLOW_TRIGGER_VERSION : has
  EVENT_SOURCE ||--o{ FLOW_TRIGGER : feeds
  FLOW ||--o{ FLOW_TRIGGER : "started by"
  EVENT_SOURCE ||--o{ EVENT_REJECTION : records
  FLOW_VERSION ||--o{ FLOW_RUN : "pinned by"
  FLOW_RUN ||--o{ FLOW_RUN : "parent of"
  FLOW_RUN ||--o| FLOW_AUDIT : "sealed as"
  FLOW ||--o{ FLOW_CHANGE_EVENT : records
```

## Capability → Architecture Map

| Capability / Area | Lives in | Governed by |
| --- | --- | --- |
| Generic, sync and async | service, runtime port | AD-1, AD-19, AD-29 |
| Kafka and CDC | `triggers.py`, `rule_engine_kafka` | AD-24, AD-26, AD-32 |
| Concurrent runs on one record | service, `FlowRun` | AD-34 |
| Tracing and monitoring | `telemetry.py`, `rule_engine_otel` | AD-28 |
| Engineers and non-engineers | designer, Git import, permissions | AD-19, AD-21, AD-23, AD-30 |
| Rule changes and versions | `lifecycle.py` | AD-3, AD-13, AD-20, AD-36, AD-37, AD-38 |
| Audit | `audit.py` | AD-7, AD-27 |
| Predefined steps | `templates.py` | AD-20 |
| Condition and formula | `rule_engine.semantics` | AD-22 |
| Parallel and sub-workflow | semantics, `subflow.py` | AD-17, AD-25 |

## Deferred

| Deferred | Why it can wait | Revisit when |
| --- | --- | --- |
| Avro, Protobuf and schema registry | A `decode` hook covers it per host | A chosen topic is not JSON |
| Joining row events by transaction | An outbox gives one complete event | A source team cannot add an outbox |
| Decision table editor | Cases and formulas cover it | Authors maintain more than 10 cases in one decision |
| Synchronous sub-workflows | Making them wait is simpler and works everywhere | A decision-only child is needed inside a request |
| Nested parallel steps | A sub-workflow in a branch does the same | Sub-workflow overhead is visible |
| Standalone service | User chose library first | A non-Django product commits to use it |
| Free-form graph editor | ADR 0023 | Authors need arbitrary edges |
