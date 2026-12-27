# Flow engine — what WorkflowMaster and FlowX add

Status: Proposed. Mode: Fast path. Extends `flow-engine.md` and `flow-engine-requests-retry-parallel.md`. Decisions: `docs/adr/0015-flow-engine-failure-waiting-iteration-and-triggers.md`. Trade-offs: TO-17 to TO-24 in `documents/generated/trade-offs/flow-engine-trade-offs.md`.

## 0. Purpose

Two outside projects were read to find patterns that make the engine more generic without making it heavier.

- **WorkflowMaster** (`Downloads/WorkflowMaster`): Java Spring Boot and React Flow. About 1,500 lines of backend.
- **FlowX** (`Downloads/test/FlowX`): a .NET platform with 78 ADRs and 27 design documents. Its docs mark what is built and what is only specified; only the built parts were treated as evidence.

## 1. WorkflowMaster

### 1.1 What it is

- Nodes (`trigger`, `condition`, `action`, `approval`, `end`) and edges stored per workflow. A visual builder draws them.
- Triggers: `webhook`, `schedule`, `manual`, `form`. Inbound endpoints for n8n and generic callers: `/n8n/trigger/{id}` and `/generic/trigger/{id}`.
- An `ExecutionLog` and a `Task` row per node; WebSocket notifications.

### 1.2 Take

| Pattern | How it applies |
| --- | --- |
| Visual graph of nodes and edges | The engine stays definition-first. Add a computed `FlowVersion.graph` (nodes and labelled edges derived from `next`, `goto`, `default`, `on_error`, branches) and a stored `layout` (positions). Any React Flow editor renders it without knowing the rules. The editor itself stays deferred (X3) |
| Inbound webhook triggers | Adopted as signed triggers (section 4.4) |
| `approval` node | Adopted as a step that waits for a human decision (section 3.2) |
| n8n and other tools | No special case. n8n receives calls through a connector and a `request` step, and starts flows through a webhook trigger |
| `form` trigger | The flow's input fields already describe a form. The manifest (section 5) is enough for a client to render one |

### 1.3 Mistakes visible in the source, and where our design already avoids them

| In WorkflowMaster | Our design |
| --- | --- |
| `executeFromNode` recurses with no depth or cycle guard | Acyclic graph proven at publish; iterative loop with a step bound |
| An edge whose condition is unknown counts as true (`shouldExecuteEdge`) | Unknown operators fail publish; a runtime evaluator error is terminal, never "true" |
| The condition node picks true or false from the clock | Conditions are evaluated from data only |
| `Thread.sleep` inside the node executor | Waits are rows with `resume_at` |
| Approval auto-approves | Approval waits for a real signal from an authorized sender |
| Webhook endpoints are open and CORS is `*` | Signed triggers, token plus HMAC, timestamp window, size cap, rate limit |
| Runs happen inside the HTTP request; the run is logged as `payload.toString()` | Async runs; only declared non-sensitive values are stored |
| Each node saves a task and a log row outside a transaction; a failure leaves `RUNNING` rows | One short transaction per step; claim and fencing (section 3.5) |

## 2. FlowX

### 2.1 What it is

`Application = Trigger + Flow + Capability + Policy + Runtime`. Flows and capabilities are C# code compiled into a plan and a manifest. The runtime has a journal, leases, an outbox, and a fixed policy order.

### 2.2 Adopt, adapt, decline

| FlowX idea | Decision | Why |
| --- | --- | --- |
| Compile-time C# DSL, source generators, zero-allocation budgets | Decline | Our flows are data edited by operators. Publish-time validation plays the compiler's role |
| Flat step array where targets only point forward | Already equivalent | Acyclic graph check at publish |
| Capability with typed input, output and declared errors | Adapt | Actions declare `errors`; routing is by error code (3.1) |
| Result over exceptions; error categories | Adapt | Six categories; HTTP and GraphQL failures map onto them (3.1) |
| Fixed policy stage order | Adopt | Order is fixed in section 3.3 and never author-configurable |
| Retry never outlives the deadline; same idempotency key on every attempt | Adopt | Run deadline (3.5). Same key already adopted |
| Full-jitter backoff | Adopt | `jitter: "full"` becomes the default |
| Retry refused for non-idempotent capability | Already adopted | Section 3.4 of the requests design |
| Circuit breaker keyed by capability and downstream | Keep deferred | FlowX keeps it per process because sharing needs a store. Ours would use the shared cache. Key: connector plus site (X5) |
| Compensation (`CompensateWith`), strict reverse unwind, own retry policy, journaled, dead-letter on exhaustion | Adopt | Supersedes "no automatic rollback" in ADR 0013 (3.3) |
| `AwaitSignal`, `Delay`, `PollUntil`; parked instance holds nothing | Adopt | Our `resume_at` mechanism already parks; add `delay` and `await_signal` (3.2) |
| `ForEach` bounded by construction, body once in the graph, element scoped to its pass | Adopt | Replaces deferred X6. Same runtime as `parallel` (3.4) |
| Merge strategies `AllMustSucceed`, `AllSettled`, `FirstSuccess`, `Quorum(n)` | Adopt `all_settled` | We had all, any, quorum |
| Drain every branch before the fork returns, so compensation sees all work | Adopt | Our early join could miss a late side effect (3.3) |
| Sub-flows: inline, detached; child inherits correlation and can only shorten the deadline | Adopt, with `await` | Pinned versions make cycles impossible (3.6) |
| Leases and fencing | Adopt fencing | Our claim had no protection against a paused worker waking up (3.5) |
| Trigger envelope: source, body, correlation id, tenant, principal, idempotency key, deadline, traceparent | Adopt | One start path for every trigger (4.1) |
| One occurrence names one instance; a missed schedule fires late once | Adopt | Deterministic keys (4.2) |
| Manifest as a build artifact; `flowx diff` marks breaking changes | Adopt | Publish produces a manifest and gates breaking changes (5) |
| Idempotency record keyed by the invocation key; replay only if nothing was lost | Adapt | Key plus input hash (3.5) |
| Audit is the journal payload redacted | Already adopted | `sensitive` fields never stored |
| Poison message dead-lettered; replay from a step | Adapt | Dead-letter status and replay from the start; from-step replay deferred (X10) |
| Transactional outbox for emitted events | Decline for now | Saleor already schedules events with `on_commit` and `call_event`. Revisit if event loss is observed (X13) |
| Journal, lease store, event publisher as plugin contracts; Kafka, RabbitMQ, Service Bus plugins | Decline | Postgres, Celery and Saleor webhooks are the fixed platform here |
| Row-level security per tenant | Already equivalent | Site scoping, `Site.objects.get_current()` |
| Studio, AI agent trigger, MCP tool surface | Defer | The manifest keeps the door open (5) |

One thing we do better: FlowX's retry diagram sleeps between attempts. Ours parks the run in a row and holds no worker.

## 3. Changes to the engine

### 3.1 Error codes and routing

- An action declares `errors: ["stock.out_of_stock", ...]`. A request step maps responses with `error_map`, for example `{"status:404": "customer.not_found", "graphql:NOT_FOUND": "customer.not_found"}`. Unmapped failures get `upstream.unavailable`, `upstream.rejected`, or `upstream.invalid_response`.
- Every failure has a category: `VALIDATION`, `NOT_FOUND`, `FORBIDDEN`, `CONFLICT`, `UNAVAILABLE`, `INTERNAL`.
- Default mapping: network error, timeout, 408, 425, 429, 502, 503, 504 → `UNAVAILABLE`; other 5xx → `INTERNAL`; 401, 403 → `FORBIDDEN`; 404, 410 → `NOT_FOUND`; 409 → `CONFLICT`; other 4xx → `VALIDATION`.
- `retry_on` gains `categories` (default `["UNAVAILABLE"]`). `status` stays as an override.
- `on_error` is a step key or a map: `{"stock.out_of_stock": "end_backorder", "UNAVAILABLE": "end_retry_later", "*": "end_failed"}`. The most specific match wins: code, then category, then `*`.
- Publish checks that every mapped code is declared by the action or `error_map`.

### 3.2 Waiting: `delay`, `await_signal`, `approval`

```json
"wait_payment": {
  "type": "await_signal",
  "signal": "payment.confirmed",
  "payload": {"fields": [{"name": "reference", "type": "string", "required": true}]},
  "send_permission": "MANAGE_ORDERS",
  "timeout_seconds": 86400,
  "on_timeout": "cancel_order",
  "save": {"payment_reference": "reference"},
  "next": "ship"
},
"manager_ok": {
  "type": "approval",
  "assignee_permission": "MANAGE_ORDERS",
  "timeout_seconds": 172800,
  "on_timeout": "end_expired",
  "on_approved": "ship",
  "on_rejected": "end_rejected"
},
"cool_off": {"type": "delay", "seconds": 3600, "next": "send_followup"}
```

- A waiting run is a row: `status = WAITING`, `awaiting_signal`, `resume_at` (the timeout). No worker, no lease.
- `approval` is `await_signal` with the fixed payload `{approved: boolean, comment?: string}` and routing on the answer. WorkflowMaster's approval node was a placeholder; this one waits for a person.
- Delivery: `flowSignalSend(runId, signal, payload, dedupeKey)`. It checks `send_permission`, validates the payload against the declared fields, and stores a `FlowSignal` row with a unique `(run, signal, dedupe_key)`.
- Early signals are buffered. A signal that arrives before the run reaches the wait is stored; entering the wait consumes it.
- Consuming is a conditional `UPDATE … WHERE status='WAITING' AND awaiting_signal=%s AND claim_epoch=%s`. One consumer wins.
- Timeout: the sweeper finds due `WAITING` rows (the same sweeper as retries). `on_timeout` routes; with no route the run fails with `SIGNAL_TIMEOUT`.
- Limits: `FLOW_MAX_WAIT_SECONDS` (default 30 days). Retention never purges a non-terminal run.
- This resolves A6: waits of hours or days are in scope. Retry delays stay minutes-scale.

### 3.3 Failure model: compensation

A step may declare how to undo it:

```json
"reserve_stock": {
  "type": "request", "connector": "wms", "kind": "rest", "method": "POST",
  "path": "/reservations", "body": {"sku": "$.input.sku", "qty": "$.input.qty"},
  "save": {"reservation_id": "$.response.body.id"},
  "compensate": {
    "type": "request", "connector": "wms", "kind": "rest", "method": "DELETE",
    "path": "/reservations/{id}", "path_params": {"id": "$.vars.reservation_id"},
    "retry": {"max_attempts": 5}
  },
  "next": "charge"
}
```

Rules, taken from FlowX and fitted to this engine:

1. A compensation is registered only after its step succeeds. A failed step is never compensated.
2. The unwind runs when the run ends in failure: an unrouted error, a deadline, or an `end` step with `error_code`. It undoes completed compensable steps in strict reverse order of completion.
3. Each compensation has its own retry policy. The default is 5 attempts, exponential, full jitter. The first attempt always runs even when the deadline has passed; only waits are refused.
4. Compensations are journaled as `FlowStepRun` rows with `kind = COMPENSATION`. A crash during the unwind resumes the unwind and never re-runs forward steps.
5. A compensating step must be idempotent. Publishing rejects a `compensate` that is not. Its key is `<run pk>:<step key>:compensate`.
6. A compensation reads the saved variables of its forward step, such as `$.vars.reservation_id`.
7. Exhaustion sets the run to `COMPENSATION_FAILED` and fires the `FLOW_RUN_COMPENSATION_FAILED` webhook event through `call_event`. An operator retries with `flowRunCompensationRetry(id)`.
8. Across branches there is no order. Within a branch, and between a branch and the steps around it, the order is strict.
9. **Drain before unwinding.** A branch cancelled by an early join may finish a call that was already in flight. The unwind therefore starts only when every branch row is terminal, and it works from the step rows, so a late completion is included. The earlier design let such a result be discarded; the side effect would have been missed.
10. A flow with any `compensate` step is `requires_async`.

Statuses after the unwind: `COMPENSATED` (failed, effects undone), `COMPENSATION_FAILED` (needs an operator). `FAILED` means nothing needed undoing.

```mermaid
flowchart TD
  S1["step 1 done"] --> S2["step 2 done"] --> S3["step 3 fails"]
  S3 --> D{"All branches terminal?"}
  D -- no --> W["Wait; late completions are recorded"]
  W --> D
  D -- yes --> C2["compensate step 2<br/>own retry policy"]
  C2 --> C1["compensate step 1"]
  C1 --> OK["status COMPENSATED"]
  C2 -- "attempts exhausted" --> BAD["status COMPENSATION_FAILED<br/>webhook event, operator retry"]
```

### 3.4 One fan-out runtime: `parallel` and `for_each`

`parallel` has fixed branches. `for_each` has one body run per item. Both use `FlowBranchRun`, the same fork transaction, the same join, and the same drain.

```json
"reserve_lines": {
  "type": "for_each",
  "items": "$.input.lines",
  "item_var": "line",
  "max_items": 50,
  "concurrency": 5,
  "body": {"start": "reserve_line"},
  "join": {"policy": "all_settled"},
  "next": "summarize"
}
```

- **Bounded by construction.** `max_items` and `concurrency` are required. Platform caps: 100 items, concurrency 10. More items at run time fail the step with `LIMIT_EXCEEDED`. The list is read once at entry.
- **The body appears once in the definition.** The graph and manifest do not grow with the data. Acyclicity still holds.
- **Scoped item.** The item is stored in that branch's own variables under `item_var`. FlowX found that items sharing a state bag race above concurrency 1; branch-local variables rule that out.
- **Rows.** One `FlowBranchRun` per item (`branch_key = "reserve_lines[3]"`, `item_index = 3`), created with `bulk_create` at entry. Only the first `concurrency` are queued. When a branch finishes, `finish_branch` (already holding the run-row lock) queues the next pending item.
- **Merge.** Policies: `all`, `any`, `quorum`, and new `all_settled`. `all_settled` never fails the join. The next step reads `$.vars.<step>.outcomes`, an ordered list of `{index, status, error_code, vars}`. This is FlowX's `ForEachOutcome`.
- **Compensation.** Strict reverse inside each item. Items compensate in no fixed order.
- **Nested fan-out** stays refused (X7).

### 3.5 Run-level safety

| Item | Rule |
| --- | --- |
| Deadline | `FlowRun.deadline_at` from `limits.deadline_seconds` (async default 1 hour, cap 30 days). A retry or poll whose next attempt would land after the deadline fails with `DEADLINE_EXCEEDED` instead of being scheduled. Compensation's first attempt ignores the deadline |
| Fencing | Each claim increments `claim_epoch` (`UPDATE … SET status='RUNNING', claim_epoch=claim_epoch+1 … RETURNING claim_epoch`). Every write in that execution says `WHERE pk=%s AND claim_epoch=%s`. A worker that was paused, re-queued by the sweeper, and then woke up updates zero rows and stops. Its repeated outbound call is safe because of the idempotency key |
| One transaction per step | The step row and the cursor update are written in one short transaction, so they cannot disagree. This corrects the first design, which described two statements |
| Idempotent start | `(flow, idempotency_key)` unique, plus `input_hash`. Same key and same input returns the existing run. Same key and different input fails with `IDEMPOTENCY_CONFLICT` |
| Dead letter | A run re-queued by the sweeper more than `max_attempts` times ends `FAILED` with `ATTEMPTS_EXHAUSTED` and raises `FLOW_RUN_COMPLETED` with that status |
| Replay | `flowRunReplay(id)` starts a new run, linked by `replay_of`, with the original non-sensitive input and a new key. Replay from a given step needs per-step variable snapshots that TO-8 chose not to store, so it is deferred (X10) |
| Admission | Optional per-flow rate limit kept in the shared cache, never in process memory |

### 3.6 Sub-flows

```json
"fulfil": {
  "type": "subflow",
  "flow": "fulfil-order",
  "input": {"order_id": "$.input.order_id"},
  "mode": "await",
  "save": {"tracking": "tracking_number"},
  "next": "notify"
}
```

- **Pinned at publish.** The version of the child that is active at publish time is recorded in the parent's definition. A version can therefore only refer to versions published earlier, so a cycle between flows cannot be built. A flow may not refer to itself.
- **`await`.** The parent becomes `WAITING` on the child's run. When the child ends, one conditional update wakes the parent. The child's output is mapped by `save`.
- **`detached`.** The parent continues. The child has its own deadline and result.
- **Inheritance.** The child gets the parent's trace id, correlation key, site, requester, and a deadline of `min(parent remaining, child limit)`, so composition only shortens time. Idempotency key: `<parent run pk>:<step key>`.
- **Permissions.** The child's actions are checked against the original requester.
- **Compensation.** If the parent fails after an `await` child succeeded, the parent's unwind compensates the child's completed steps. Not for `detached`.
- Depth limit: `FLOW_MAX_SUBFLOW_DEPTH` (default 3).

## 4. Triggers

### 4.1 Envelope and one start path

Every way of starting a run builds the same envelope and calls one function, `start_run(flow, input, envelope)`:

| Field | Meaning |
| --- | --- |
| `kind` | `API`, `WEBHOOK`, `SCHEDULE`, `SALEOR_EVENT`, `SUBFLOW`, `REPLAY` |
| `source` | For example `graphql:flowExecute`, `webhook:<trigger pk>` |
| `site` | Resolved with `Site.objects.get_current()` |
| `correlation_id` | Created if absent, always propagated |
| `requested_by` | User or app pk |
| `idempotency_key` | Deterministic per trigger (4.2) |
| `deadline_at` | From the caller or the flow's limits |
| `traceparent` | W3C trace context, carried to the run's trace id |
| `occurred_at` | When the cause happened |

A trigger maps its body into the flow input with `input_map`, for example `{"order_id": "$.envelope.body.order.id"}`. The result is validated against the same compiled input model as an API call.

### 4.2 Trigger data and deterministic instances

`FlowTrigger`: `flow` FK, `kind`, `config` JSONB, `input_map` JSONB, `enabled`. A trigger belongs to the flow, not the version, so enabling or disabling it needs no publish.

| Kind | Idempotency key |
| --- | --- |
| `API` | Caller's `idempotencyKey` |
| `WEBHOOK` | The sender's delivery id header, else a hash of body and timestamp |
| `SCHEDULE` | `<trigger pk>:<occurrence time in UTC>` |
| `SALEOR_EVENT` | `<event type>:<object pk>:<event id>` |

A key that names one occurrence makes a duplicate firing harmless. A schedule missed because nothing was running fires once, late, within a bounded catch-up window (default 1 hour), and older occurrences are skipped and counted.

### 4.3 Schedule

Celery beat emits occurrences. Because the key is deterministic, two beat processes cannot start two runs for one occurrence.

### 4.4 Inbound webhook

`POST /flows/hooks/<token>/` answers `202` with the run id and never runs the flow in the request.

- The token is 32 random bytes, stored hashed.
- Optional HMAC-SHA256 header with a secret from configuration; a timestamp header outside a 5-minute window is refused.
- Body size cap, JSON only, per-trigger rate limit in the shared cache.
- A `SIGNAL` webhook delivers an `await_signal` signal. The run is found by `correlation_key` (declared in the flow as `"correlation": "$.input.order_id"` and indexed), so an external system need not know the run id.

This is the one case where X1's revisit condition is met, for inbound calls only. The full REST client API stays deferred.

### 4.5 Saleor events

A built-in flows plugin reacts to Saleor events through the plugin manager, not Django signals, and starts matching `SALEOR_EVENT` triggers. Phase 4 [ASSUMPTION].

## 5. Manifest and breaking-change gate

At publish the engine writes `FlowVersion.manifest`: structure, never values.

| Section | Content |
| --- | --- |
| Contract | `slug`, `contract_major`, `input_schema`, `output_schema`, `outcomes`, `error_codes` |
| Behavior | `requires_async`, signals (name, payload schema, timeout), triggers (kind only) |
| Steps | Ids, types, action or connector names, retry and timeout settings, compensation presence, declared side effects |
| Security | Required permissions per step, `sensitive` field names |

`flowVersionPublish` diffs the new manifest against the active one.

| Change | Class |
| --- | --- |
| Input field removed, type changed, required added without default; output key, outcome, error code, or signal removed; signal payload changed; SYNC flow becomes ASYNC | Breaking |
| Optional input field added, output key added, step internals changed | Compatible |

A breaking publish needs `acknowledgeBreakingChanges: true` and increments `contract_major`. `flowExecute` accepts an optional `contractMajor`; a mismatch fails with `CONTRACT_MISMATCH`. Existing clients keep working until they opt in.

The manifest is also the source for later OpenAPI fragments, form rendering, and agent tool descriptions (all deferred).

## 6. Data model changes

| Model | Change |
| --- | --- |
| `FlowRun` | `status` adds `COMPENSATING`, `COMPENSATED`, `COMPENSATION_FAILED`. New: `claim_epoch`, `deadline_at`, `correlation_key` (indexed), `awaiting_signal`, `input_hash`, `parent_run` FK null, `parent_step_key`, `replay_of` FK null, `trigger` FK null |
| `FlowBranchRun` | New: `claim_epoch`, `item_index` null |
| `FlowStepRun` | New: `kind` (`FORWARD`, `COMPENSATION`), `error_category`, `error_code` |
| `FlowSignal` | `run` FK, `name`, `payload` JSONB (non-sensitive), `dedupe_key`, `received_at`, `consumed_at` null. Unique `(run, name, dedupe_key)`. Retention follows the run |
| `FlowTrigger` | Section 4.2 |
| `FlowVersion` | New: `manifest` JSONB, `layout` JSONB (ignored by the engine), `contract_major` |

New user-referencing fields are registered with the anonymizer app. Signals store no free text from users beyond the declared payload fields.

## 7. Full run states

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> RUNNING: claim (epoch + 1)
  RUNNING --> WAITING: retry, delay, signal, child run
  WAITING --> RUNNING: resume_at due or signal consumed
  RUNNING --> FORKED: parallel or for_each
  FORKED --> PENDING: join decided
  RUNNING --> SUCCEEDED: end
  RUNNING --> FAILED: error, nothing to undo
  RUNNING --> COMPENSATING: error, compensable steps done
  COMPENSATING --> COMPENSATED
  COMPENSATING --> COMPENSATION_FAILED
  RUNNING --> PENDING: stale heartbeat, bounded
  SUCCEEDED --> [*]
  FAILED --> [*]
  COMPENSATED --> [*]
  COMPENSATION_FAILED --> [*]
```

## 8. Security additions

| Boundary | Threat | Control |
| --- | --- | --- |
| Signal sender | Forged approval or confirmation | `send_permission` checked on every delivery; dedupe key; payload validated against declared fields |
| Inbound webhook | Unauthenticated trigger, replay | Hashed token, HMAC, timestamp window, size and rate limits |
| Sub-flow | Privilege escalation through a child | Child actions checked against the original requester |
| Compensation | Undo repeats a side effect | Compensating steps must be idempotent; fixed key |
| Stale worker | Writes after losing the run | `claim_epoch` on every write |
| Fan-out | Queue flood | `max_items`, `concurrency`, platform caps, dedicated queue |
| Contract drift | Clients broken by an edit | Manifest diff, `contract_major`, `contractMajor` check |

## 9. Phasing (replaces the earlier table)

| Phase | Scope |
| --- | --- |
| 1 | Core from `flow-engine.md`, plus error codes and routing (3.1), manifest and breaking-change gate (5), `graph` and `layout` |
| 2a | Async runtime with `claim_epoch`, deadline, one-transaction steps, connectors, `request` steps, retries with full jitter and categories |
| 2b | `delay`, `await_signal`, `approval`, signals; triggers: API envelope, schedule, signed inbound webhook |
| 2c | Compensation and the operator retry; replay from the start; dead letter |
| 3 | `parallel` and `for_each` on one fan-out runtime, `all_settled`, drain before unwinding |
| 4 | Sub-flows, `SIGNAL` webhook by correlation key, Saleor-event trigger, editor support, REST client adapter if X1 triggers |

## 10. Decisions register (changes)

| ID | Decision | Status |
| --- | --- | --- |
| D9 | Failure model: error codes and categories, declarative compensation, dead letter, replay (ADR 0015 #1) | Proposed |
| D10 | Waiting and composition: `delay`, `await_signal`, `approval`, pinned sub-flows (ADR 0015 #2) | Proposed |
| D11 | One bounded fan-out runtime for `parallel` and `for_each`; run deadline, fencing (ADR 0015 #3) | Proposed |
| D12 | Triggers as data with one envelope and deterministic keys; manifest with breaking-change gate (ADR 0015 #4) | Proposed |
| A6 | Resolved: waits of up to `FLOW_MAX_WAIT_SECONDS` are in scope | Resolved |
| A7 | [ASSUMPTION] Approvals and signals are delivered by staff or apps through GraphQL or signed webhooks. No task inbox in the first release | Open |
| A8 | [ASSUMPTION] Celery beat may run more than once; deterministic keys make that safe | Open |
| X1 | Narrowed: inbound webhooks are planned (phase 2b). The full REST client API stays deferred | Deferred |
| X6 | Resolved: `for_each` planned in phase 3 | Planned |
| X10 | Deferred: replay from a chosen step. Needs per-step variable snapshots. Revisit if operators need it | Deferred |
| X11 | Deferred: Saleor-event triggers through a plugin (phase 4) | Deferred |
| X12 | Declined for now: WebSocket live status. Webhook events and polling cover it | Declined |
| X13 | Declined for now: transactional outbox for emitted events. Revisit if event loss is observed | Declined |

## 11. Tests (additions)

- Error routing: exact code beats category beats `*`; unmapped failures get the default codes; unknown operator fails publish.
- Compensation: strict reverse order; failed step not compensated; crash during unwind resumes the unwind; exhaustion sets `COMPENSATION_FAILED` and fires the event; late completion of a cancelled branch is compensated; non-idempotent `compensate` rejected at publish.
- Waiting: signal before and after the wait both work; duplicate dedupe key consumed once; wrong permission delivers nothing and changes no row; timeout routes; payload with a bad type rejected.
- Fan-out: more items than `max_items` fails; `concurrency` is never exceeded; ordered `outcomes`; `all_settled` never fails the join; item variable not visible to siblings.
- Fencing: a stale epoch write updates zero rows; sweeper re-queue followed by the old worker waking up leaves one result.
- Deadline: a retry beyond the deadline fails with `DEADLINE_EXCEEDED`; compensation's first attempt still runs.
- Idempotency: same key and input returns the run; same key and different input is `IDEMPOTENCY_CONFLICT`.
- Triggers: webhook with bad signature, old timestamp, oversized body; duplicate delivery id; schedule fired twice for one occurrence yields one run; missed occurrence fires once.
- Sub-flow: pinned version stays after the child is republished; child cannot exceed the parent's deadline; permission failure inside the child fails the parent step.
- Manifest: each breaking and compatible change from section 5; `contractMajor` mismatch.
