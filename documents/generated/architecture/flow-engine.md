# Flow engine (Django) — system design

Status: Proposed. Mode: Fast path. Decisions: `docs/adr/0013-flow-engine-typed-payloads-and-allowlisted-actions.md`. Trade-offs: `documents/generated/trade-offs/flow-engine-trade-offs.md` (TO-1 to TO-9).

Source studied: `health-care-project/apps/rules-service/src/modules/rule-engine/`.

## 0. Business value

- Operators change decisions, calculations and routing as data, with no deploy.
- A client team calls one operation with one payload and learns that payload from the flow itself.
- Every run can be explained: which version, which steps, how long, which trace.

## 1. What the health-care engine does

| Concept | Health-care behaviour | Where |
| --- | --- | --- |
| Definitions | Three shapes: single rule (`conditions` + `apiConfig` + `formula`), multi-step rule, flow of reusable steps | `rules/entities/rule.entity.ts`, `flows/entities/flow.entity.ts`, `routers/legacy.router.ts` |
| Step operation | `api`, `formula`, `service`, `condition` | `steps/entities/step.entity.ts` |
| Routing | By integer step number; `success`, `failure`, `conditional` with priority; default routes | `routers/flow.router.ts` |
| Conditions | `json-rules-engine` `all` / `any` | `evaluators/condition.evaluator.ts` |
| Service call | Registered class, method called by string name | `service-call.service.ts`, `service-registration.service.ts` |
| Audit | One execution row and one row per step | `executions/`, `step-executions/` |
| Client call | Rule id or name plus a free-form `facts` object | `rules/rules.controller.ts` |

Keep: reusable steps, explicit routing, conditions as data, per-step audit, tenant scope.

## 2. Problems we will not port

1. `new Function(...)` runs stored formula text (`evaluators/formula.evaluator.ts`). Anyone who can save a formula can run code in the service.
2. A service step calls `serviceInstance[methodName]` for any name in stored data (`service-call.service.ts`).
3. `while (currentStepNumber !== null)` has no step budget and no cycle check (`executors/flow-rule.executor.ts`).
4. The graph is checked only when it runs. Missing steps and bad targets surface to the caller at run time.
5. The whole run sits in one database transaction while it calls external APIs (`rule-engine.service.ts`).
6. The payload contract is "these fact names exist" (`validators/step-input.validator.ts`). Types and outputs are undiscoverable.
7. Step data holds raw URLs and headers (`apiConfig`), so secrets and SSRF targets live in editable data.
8. Every step stores its full input facts, which copies personal data into execution rows.
9. `version` is a number on an editable row, so a past run cannot be tied to the definition it used.
10. `ApiConfig` and `ServiceCallConfig` are defined three times (`types/flow.types.ts`, `types/service-call.types.ts`, rule entity).

## 3. Proposed design

### 3.1 Concepts

| Concept | Meaning |
| --- | --- |
| Flow | Named, site-scoped. Points at its active version. |
| FlowVersion | Immutable once published. Holds the whole definition. |
| Step | `action`, `request`, `decision`, `compute`, `parallel`, `branch_end`, or `end`. Routing is on the step. `request` and `parallel` are specified in `flow-engine-requests-retry-parallel.md`. |
| Action | A registered, typed Python function. The only way a step reaches Saleor code. |
| Connector | A named outbound HTTP target configured by an admin. Flows refer to it by name. |
| Run | One execution of one version, with its steps. |

### 3.2 Definition: the payload and the steps

Example: hold high-value orders for review.

```json
{
  "input": {
    "fields": [
      {"name": "order_id", "type": "string", "required": true},
      {"name": "threshold", "type": "decimal", "required": false, "default": "1000"}
    ]
  },
  "output": {
    "total": "$.vars.total",
    "reviewed": "$.vars.reviewed"
  },
  "limits": {"max_steps": 20, "timeout_seconds": 8},
  "start": "load_order",
  "steps": {
    "load_order": {
      "type": "action",
      "action": "order.summary",
      "with": {"order_id": "$.input.order_id"},
      "save": {"total": "total_gross", "currency": "currency"},
      "next": "check_total",
      "on_error": "end_failed"
    },
    "check_total": {
      "type": "decision",
      "cases": [
        {"when": {"all": [{"var": "total", "op": "gte", "value": "$.input.threshold"}]}, "goto": "hold"}
      ],
      "default": "end_approved"
    },
    "hold": {
      "type": "action",
      "action": "order.add_note",
      "with": {"order_id": "$.input.order_id", "message": "Held for manual review"},
      "save": {"reviewed": "created"},
      "next": "end_held",
      "on_error": "end_failed"
    },
    "end_approved": {"type": "end", "outcome": "approved"},
    "end_held": {"type": "end", "outcome": "held"},
    "end_failed": {"type": "end", "outcome": "failed", "error_code": "ACTION_FAILED"}
  }
}
```

Rules:

- Field types: `string`, `integer`, `decimal`, `boolean`, `date`, `datetime`, `enum`, `list`, `object`. Each field may have `required`, `default`, `min`, `max`, `max_length`, `choices`, `sensitive`.
- The input fields compile into a pydantic model (`create_model`, `extra="forbid"`). The same model gives validation and the JSON Schema clients read. No new dependency.
- `decimal` is sent as a string or number, parsed to `Decimal`, and returned as a string, so the JSON scalar never turns money into a float.
- References are `$.input.<name>` and `$.vars.<name>`. A reference is a path, not string templating.
- `save` maps a variable name to a field of the action's declared output.
- An `end` step sets a business `outcome` (`approved`, `held`). That is separate from run `status`, which says whether the engine finished.

### 3.3 Conditions and expressions

- Conditions are `all` / `any` / `not` groups of `{var, op, value}`. Operators: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `not_in`, `contains`, `exists`. About 60 lines.
- `compute` steps hold expressions such as `price * quantity / 100`. They are parsed with `ast.parse(mode="eval")` and walked against an allowlist: numbers, variable names, `+ - * / %`, comparisons, `and` / `or` / `not`, parentheses, and `min`, `max`, `round`, `abs`.
- Everything else is rejected at publish time: attribute access, subscripts, lambdas, comprehensions, `**`, any other call, and expressions longer than 500 characters. Math uses `Decimal`.

### 3.4 Actions and connectors

```python
class OrderSummaryIn(BaseModel):
    order_id: str


class OrderSummaryOut(BaseModel):
    total_gross: Decimal
    currency: str


@flow_action(
    "order.summary",
    input=OrderSummaryIn,
    output=OrderSummaryOut,
    permission=OrderPermissions.MANAGE_ORDERS,
    timeout_seconds=3,
    idempotent=True,
)
def order_summary(context: ActionContext, data: OrderSummaryIn) -> OrderSummaryOut: ...
```

- The registry is filled by an explicit list of action modules in settings. No signals and no autodiscovery.
- An action declares input and output models, the permission it needs, a timeout, and whether it is safe to repeat.
- The engine checks the action's permission against the caller, not the flow author. A flow cannot give a caller more access than they already have.
- `context.idempotency_key` is `"<run pk>:<step key>"`. Actions that write or call out must pass it on.
- A connector is an admin-managed outbound target. A `request` step names it and supplies the method, path, payload, retry policy and response mapping, for REST or GraphQL. The full specification is in `flow-engine-requests-retry-parallel.md`.

### 3.5 Client contract (GraphQL)

```graphql
type Query {
  flow(slug: String!): Flow
  flows(first: Int, after: String): FlowCountableConnection
  flowRun(id: ID!): FlowRun
}

type Mutation {
  flowExecute(
    slug: String!
    input: JSON!
    idempotencyKey: String
    mode: FlowRunModeEnum = SYNC
  ): FlowExecute
  flowCreate(input: FlowCreateInput!): FlowCreate
  flowVersionCreate(flow: ID!, definition: JSON!): FlowVersionCreate
  flowVersionPublish(id: ID!): FlowVersionPublish
}
```

- `Flow.activeVersion.inputSchema` and `.outputSchema` return JSON Schema. A client reads them once, or generates types from them.
- New types carry `ADDED_IN_324` on `Meta.description` only. `saleor/graphql/schema.graphql` is regenerated.
- Management mutations need `FlowPermissions.MANAGE_FLOWS` through `PermissionsField`. Execution needs the flow's own `run_permission`.
- Errors use the usual payload `errors` with `FlowErrorCode`: `INVALID_INPUT`, `NOT_FOUND`, `INACTIVE`, `TIMEOUT`, `LIMIT_EXCEEDED`, `ACTION_FAILED`, `GRAPHQL_ERROR`. `extensions.traceId` is set by ADR 0012.

Client call:

```graphql
mutation Run($input: JSON!) {
  flowExecute(slug: "order-review", input: $input, idempotencyKey: "order-1042-review") {
    run { id status outcome output startedAt finishedAt traceId }
    errors { field code message }
  }
}
```

```json
{"input": {"order_id": "T3JkZXI6MTA0Mg==", "threshold": "500"}}
```

```json
{"data": {"flowExecute": {
  "run": {"id": "Rmxvd1J1bjox", "status": "SUCCEEDED", "outcome": "held",
          "output": {"total": "742.00", "reviewed": true},
          "startedAt": "2026-10-17T09:00:00Z", "finishedAt": "2026-10-17T09:00:01Z",
          "traceId": "4bf92f3577b34da6a3ce929d0e0e4736"},
  "errors": []}}}
```

Invalid input never starts a run:

```json
{"data": {"flowExecute": {"run": null,
  "errors": [{"field": "input.order_id", "code": "INVALID_INPUT", "message": "Field required."}]}}}
```

An async call returns at once with `status: PENDING`. The client polls `flowRun(id)` or subscribes to the `FLOW_RUN_COMPLETED` webhook event, dispatched with `call_event`.

### 3.6 Data model

New app `saleor/flows/`. Models use `pk`, never `id`.

| Model | Fields | Constraints |
| --- | --- | --- |
| `Flow` | `site` FK, `slug`, `name`, `description`, `active_version` FK null, `run_permission`, `enabled` | Unique `(site, slug)` |
| `FlowVersion` | `flow` FK, `number`, `status` (`DRAFT`, `PUBLISHED`, `ARCHIVED`), `definition` JSONB, `published_at` | Unique `(flow, number)`; a published row rejects edits in the service and `save()` |
| `FlowRun` | `flow` FK, `flow_version` FK, `idempotency_key` null, `status`, `outcome`, `input` JSONB (non-sensitive fields only), `vars` JSONB, `output` JSONB, `current_step`, `error_code`, `trace_id`, `requested_by_user` FK null, `requested_by_app` FK null, `attempts`, `heartbeat_at`, `created_at`, `finished_at` | Unique `(flow, idempotency_key)` where key is not null; index `(flow, created_at)`; index `(status, heartbeat_at)` |
| `FlowStepRun` | `run` FK, `step_key`, `attempt`, `status`, `duration_ms`, `error_code`, `next_step_key`, `created_at` | Unique `(run, step_key, attempt)` (extended with `branch_key` in the companion design) |
| `FlowConnector`, `FlowBranchRun` | Specified in `flow-engine-requests-retry-parallel.md` | |

- User references use `on_delete=PROTECT` and are registered with the anonymizer app. Only the id is stored, never an email or name.
- These are new, empty tables, so indexes are built in the same migration. The concurrent-index rule is for existing large tables.
- A periodic task deletes runs and step runs older than a retention setting, in batches, with bulk `delete()`.

### 3.7 Execution

1. Resolve the site with the `get_site_promise` dataloader in GraphQL, or `Site.objects.get_current()` in the domain layer.
2. Load the active version through a cache keyed `flow-version:<pk>`. Versions are immutable, so the entry never goes stale.
3. Check the flow's `run_permission`, the payload size cap, then validate input with the compiled model.
4. Create the `FlowRun`. With an idempotency key, a repeat returns the existing run instead of running again.
5. Loop `for _ in range(max_steps)` until an `end` step. Before each step, check the deadline. Pass the remaining time as the action timeout.
6. After each step, write the `FlowStepRun` row and update `current_step`, `vars`, `heartbeat_at` together in one short transaction. No transaction spans a step.
7. On `end`, set `status`, `outcome`, `output` in one `UPDATE`.

Sync mode is capped by `min(limits.timeout_seconds, FLOW_SYNC_TIMEOUT_SECONDS)`. There is no `time.sleep` and no retry loop in the request path. A flow that uses retries or `parallel` is marked `requires_async` at publish time and can only run in async mode (see the companion design).

Async mode creates the run as `PENDING` and schedules `execute_flow_run(run_pk)` with `on_commit` on the dedicated `flows` queue. The task claims the run with `UPDATE ... SET status='RUNNING' WHERE pk=%s AND status='PENDING'`. One claim wins, so a redelivered task exits. It resumes from `current_step`. A sweeper re-queues `RUNNING` runs whose heartbeat is stale, up to `max_attempts`, then marks them `FAILED`.

Failure handling: a failed step routes by error code to an explicit step. Earlier side effects are undone by declared compensation, in reverse order (see `flow-engine-reference-review.md` section 3.3 and ADR 0015). Publishing rejects `on_error` routes that retry a non-idempotent action.

Publish-time validation: schema parses with `extra="forbid"`; `start` exists; every `next`, `goto`, `default`, `on_error` target exists; every step is reachable; the graph has no cycle; every path ends at an `end` step; every action exists and its `with` fields match its input model; every `save` field exists in its output model; every expression passes the allowlist; `max_steps` is at least the longest path and at most a global cap.

### 3.8 Run states

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> RUNNING: claim (conditional UPDATE)
  RUNNING --> SUCCEEDED: end step reached
  RUNNING --> FAILED: action error, limit, timeout
  RUNNING --> PENDING: stale heartbeat, bounded attempts
  RUNNING --> WAITING: retry scheduled (resume_at)
  WAITING --> RUNNING: claim when resume_at is due
  RUNNING --> FORKED: parallel step creates branches
  FORKED --> PENDING: join satisfied, continuation queued
  SUCCEEDED --> [*]
  FAILED --> [*]
```

## 4. Security

Untrusted inputs and where each is checked:

| Boundary | Threat | Control |
| --- | --- | --- |
| Client payload | Oversized, wrong type, extra keys | Size cap, compiled model with `extra="forbid"`, exact-type fields |
| Flow author | Code execution, privilege escalation, SSRF | Allowlisted evaluator, registered actions only, per-action permission checked against the caller, connectors by name, publish-time validation |
| Connector response | Huge or hostile body | Status check before body, size cap, timeout, parsed against the declared output model |
| Caller identity | Using a flow to exceed access | Flow permission and every action permission checked against the caller; async runs store the caller's pk and re-check on resume |
| Data at rest | Personal data copied into run rows | `sensitive` fields never persisted, logged, or traced; retention task; anonymizer registration |
| Abuse | Run floods | Existing GraphQL rate limit and bulkhead apply; per-flow limits cap steps and time |

- `MANAGE_FLOWS` is a new permission in `saleor/permission/enums.py`, assigned to no group by default.
- Async runs with `sensitive` fields are refused in release one, because resuming needs the values stored. [ASSUMPTION]

## 5. Scalability and concurrency

- Pods hold no run state. Everything needed to continue is in `FlowRun`.
- Reads: flow lookup through a dataloader; version definition from the shared cache, falling back to the replica.
- Writes: only `FlowRun` and `FlowStepRun`, in short statements. Step writes are small inserts, not per-row loops.
- Idempotency: unique constraint on `(flow, idempotency_key)`; claim by conditional `UPDATE`; per-step key `"<run pk>:<step key>"` for outbound writes.
- Isolation: async runs use the `flows` queue, so a burst of runs cannot starve order or payment tasks.
- `allow_writer()` wraps only the statements that write, not the whole run.

## 6. Observability and errors

- `FlowRun.trace_id` is `current_trace_id()` from ADR 0012. Log lines already carry `traceId`.
- Each step runs inside a `flow.step` span with attributes `flow.slug`, `flow.version`, `flow.step`, `flow.action`. Variable values are never attributes.
- Failures set a stable `error_code` on the step and the run. The GraphQL error carries `extensions.traceId`.
- Metrics: runs by status and outcome, step duration by action, sweeper re-queues.

## 7. Non-functional requirements

| NFR | Target [ASSUMPTION] | How |
| --- | --- | --- |
| Latency (sync) | p95 under 2 s for flows of up to 10 steps | Step limit, deadline, cached definitions |
| Throughput | A few hundred runs per minute across pods | Stateless pods, short writes |
| Availability | Same as the API | No new infrastructure |
| Safety | No code execution from data | Allowlist evaluator, registry |
| Traceability | Every run resolved by trace id | Section 6 |
| Data retention | Runs purged after a setting (default 30 days) | Batch purge task |

## 8. Cost

No new infrastructure. Storage for run rows is bounded by retention: at 300 runs per minute with 8 step rows each, 30 days is about 100 million step rows, so the retention default may need tightening or step rows may need sampling for successful runs. Decide when a real volume is known.

## 9. Decisions register

| ID | Decision | Status |
| --- | --- | --- |
| D1 | One typed definition, immutable versions (ADR 0013 #1) | Proposed |
| D2 | Flow declares payload; GraphQL contract (ADR 0013 #2) | Proposed |
| D3 | Allowlisted actions, restricted evaluator, named connectors (ADR 0013 #3) | Proposed |
| D4 | Bounded runs, no transaction across calls, sync or async (ADR 0013 #4) | Proposed |
| A1 | [ASSUMPTION] Clients are staff users and apps. Customer-facing execution is out of scope | Open |
| A2 | [ASSUMPTION] First flows: operator-defined order review and checkout validation. Not chosen | Open |
| A3 | [ASSUMPTION] Volume is modest, so sync is the default | Open |
| A4 | [ASSUMPTION] Existing Postgres, Celery and Redis are enough | Open |
| X1 | Deferred: REST adapter. Revisit when a non-GraphQL client must call flows | Deferred |
| X2 | Deferred: loops. Revisit when a flow needs one; add a loop step with an iteration cap | Deferred |
| X3 | Deferred: dashboard flow editor. Revisit after phase 1 | Deferred |
| X4 | Deferred: async runs with sensitive fields. Revisit if personal-data flows are needed | Deferred |

The harness `spine`/`memlog` tooling and a `kernel/` directory do not exist in this repository, so this register is the decision log.

## 10. Converting health-care definitions

| Health-care | Flow engine |
| --- | --- |
| `operation.type = "api"` with `apiConfig.url` | `action` step calling a connector (phase 2) |
| `operation.type = "service"`, `serviceName` + `methodName` | `action` step naming a registered action; each service method used becomes one action with typed input and output |
| `operation.type = "formula"`, `"(${price} * ${quantity}) / 100"` | `compute` step, `"price * quantity / 100"` |
| `operation.type = "condition"` and conditional routes | `decision` step with `cases` |
| `input.required: ["services"]` | `input.fields` with types |
| `${facts.x}` | `$.vars.x` or `$.input.x` |
| `output.facts` and `resultKey` | `save` on the step and the flow's `output` |
| Routing to `null` | An `end` step with an `outcome` |
| `routing[].priority` | Order of `cases` (first match wins) |
| `stepNumber` | Step key (a string) |

Example: the 7-step visit-processing flow becomes `load_visit` (action) → `load_history` (action) → `check_cpt` (decision, `end_rejected` when no CPT above 50) → `payment` (compute) → `audit` (action) → `apply_rate` (action) → `reduce_multiple` (action) → `end_done`. The conversion is a one-off script, run once per tenant.

## 11. Phasing and tests

| Phase | Scope |
| --- | --- |
| 1 | Models, definition schema, publish validator, evaluators, action registry with a few reference actions, sync `flowExecute`, discovery queries, management mutations, permissions, `ADDED_IN_324`, regenerated schema |
| 2 | Async runs, claim and sweeper, `FLOW_RUN_COMPLETED` webhook, retention task, tracing spans, connectors, `request` steps (REST and GraphQL), retries |
| 3 | `parallel` fork and join |
| 4 | REST adapter if X1 triggers, editor support, conversion script |

Tests, following the repository rules:

- Evaluator: parametrized accept and reject cases (`__import__('os')`, attribute access, `**`, huge literals, long expressions); exact `Decimal` results.
- Publish validation: missing target, unreachable step, cycle, missing end, bad action field, over-limit steps, each asserting the exact error message.
- Authorization on every new query and mutation for unauthenticated, non-staff, staff without permission, staff with permission. Each also asserts no run row and no action side effect on denial.
- Idempotency: same key twice gives one run and one set of side effects.
- Claim: two concurrent claims, one winner. Redelivery after a crash resumes at `current_step`.
- Sync deadline: a slow action returns `TIMEOUT` and no further step runs.
- Input: omitted and explicit `null` optional fields; unknown keys rejected.
- Site isolation: a flow on one site is invisible from another.

## 12. Diagrams

```mermaid
flowchart LR
  Client -->|flowExecute, flow schema| GQL["GraphQL layer<br/>saleor/graphql/flows"]
  GQL --> Svc["flows.services.run_flow"]
  Svc --> Cache[("FlowVersion cache")]
  Svc --> Exec[Executor]
  Exec --> Eval["Condition and expression<br/>evaluators"]
  Exec --> Act["Action registry<br/>typed, allowlisted"]
  Act --> Dom["Saleor domain services<br/>order, checkout, ..."]
  Act --> Con["Connectors<br/>hardened HTTPClient"]
  Exec --> Rec[("FlowRun, FlowStepRun")]
  Svc -->|ASYNC, on_commit| Q[["Celery queue: flows"]]
  Q --> Exec
```

```mermaid
sequenceDiagram
  participant C as Client
  participant G as flowExecute
  participant S as run_flow
  participant E as Executor
  participant A as Action
  participant D as Postgres
  C->>G: slug, input, idempotencyKey
  G->>G: permission and size check
  G->>S: run_flow(slug, input, requester)
  S->>D: read active version (cache or replica)
  S->>S: validate input against compiled model
  S->>D: insert FlowRun (unique flow + key)
  loop until end step, bounded by max_steps and deadline
    S->>E: next step
    E->>A: typed call, remaining time as timeout
    A->>D: own short transaction if it writes
    E->>D: insert FlowStepRun, update cursor
  end
  S->>D: update status, outcome, output
  S-->>G: run
  G-->>C: run or errors, with traceId
```
