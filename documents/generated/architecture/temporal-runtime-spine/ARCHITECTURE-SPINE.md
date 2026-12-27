---
name: 'temporal-runtime'
type: architecture-spine
purpose: build-substrate
altitude: feature
paradigm: 'ports and adapters: one flow semantics core, two interchangeable runtimes (Postgres runner, Temporal interpreter workflow)'
scope: 'rule_engine_temporal package, the runtime port and semantics core it needs in rule_engine, and the run graph contract used by the Angular console'
status: final
created: '2026-12-26'
updated: '2026-12-26'
binds: [RT-PORT, RT-INTERPRETER, RT-ACTIVITIES, RT-STORAGE, RT-SECURITY, RT-OPERATIONS, UI-RUN-GRAPH]
sources: [.memlog.md]
companions: [../temporal-runtime.md, ../../trade-offs/temporal-runtime-trade-offs.md, ../../adr/0039-temporal-as-a-second-runtime.md, ../../adr/0040-durable-handoff-and-action-receipts.md, ../../adr/0041-run-state-by-query-and-sealed-trail.md, ../../adr/0042-temporal-security-boundary.md, ../../adr/0043-run-graph-view.md, ../../adr/0050-worker-topology-timeouts-and-replay-checks.md, ../../adr/0052-undo-of-uncertain-steps-and-point-of-no-return.md, ../../adr/0054-continuing-after-a-runtime-outage.md, ../../adr/0057-one-wrapper-around-temporal.md, ../reliability-guarantees.md]
---

# Architecture Spine: Temporal runtime for rule-engine-core

## Design Paradigm

**Ports and adapters.** A flow definition means the same thing on every runtime. The meaning lives in a pure semantics core. A runtime decides only how work is scheduled, retried and remembered.

```mermaid
flowchart TB
  API["rule_engine API and service<br/>validate · authorise · record"] --> PORT{{"Runtime port<br/>start · signal · cancel · describe"}}
  PORT --> PG["Postgres runtime<br/>existing runner and sweeper"]
  PORT --> TW["rule_engine_temporal<br/>client · workflow · activities · codec"]
  PG --> SEM["rule_engine.semantics<br/>pure: no Django, clock, settings or random"]
  TW --> SEM
  TW --> SVC["rule_engine effects<br/>actions · requests · outbox"]
  PG --> SVC
```

Arrows are the allowed import directions. `rule_engine` never imports `rule_engine_temporal` or `temporalio`; the port is resolved from a setting. Only `rule_engine_temporal` imports `temporalio` (AD-39).

## Inherited Invariants

| Inherited | From parent | Binds here |
| --- | --- | --- |
| ADR-0025 | Saleor | The engine is a pinned dependency. Schema changes ship as engine releases |
| ADR-0027 | Saleor | Hosts connect only through their adapter package. The engine never imports a host |
| ADR-0028 | Saleor | Flow input, signals and outputs carry ids, never personal data |
| AD-1 regional cells | saas-org-tenancy spine | One Temporal cluster per cell. Runs never cross cells |
| AD-5 org context binding | saas-org-tenancy spine | Every activity binds the run's scope before it touches the database |
| ADR 0020 decision 2 | rule-engine-core | One sealed audit record per finished run |
| ADR 0022 decision 1 | rule-engine-core | Span ids are derived from run, step, branch and attempt |

## Invariants & Rules

### AD-1: The runtime is a port, and only asynchronous flows may use Temporal

- **Binds:** RT-PORT
- **Prevents:** Temporal calls spread through services and views; short synchronous flows paying for a workflow
- **Rule:** `service.start_run`, `send_signal` and `cancel_run` stay the only entry points and call `Runtime.start`, `signal`, `cancel` or `describe`. A run executed inline always uses `postgres`. Authorisation, input validation and idempotency happen before the port.

### AD-2: A run keeps the runtime it started on

- **Binds:** RT-PORT, RT-OPERATIONS
- **Prevents:** two runtimes executing one run; a cluster that cannot be replaced
- **Rule:** `Flow.runtime` chooses the runtime for new runs. `FlowRun.runtime` records it and never changes. Values are `postgres` or `temporal:<cluster>`. Every Postgres claim query filters on `runtime = 'postgres'`. There is no automatic fallback between runtimes. A sub-workflow child takes its parent's runtime (AD-25).

### AD-3: One interpreter workflow over a pure semantics core

- **Binds:** RT-INTERPRETER
- **Prevents:** generated or per-flow workflow code; two meanings of one definition; non-deterministic replay
- **Rule:** the only workflow type for flows is `FlowRunWorkflow`. It evaluates pure steps in workflow code using `rule_engine.semantics`, which imports no Django, settings, clock, random or I/O. The definition and every limit are frozen into the workflow input at start. Time comes from `workflow.now()`. Retry delay, including jitter, is computed in the activity and returned.

### AD-4: Postgres first, Temporal after commit, sweeper as backstop

- **Binds:** RT-PORT
- **Prevents:** a run recorded but never started; a signal or cancel lost during a Temporal outage
- **Rule:** the row (`FlowRun`, `FlowSignal`, `FlowControlEvent`) commits first. `on_commit` then calls Temporal once with a 1 second limit. A sweeper re-sends anything not acknowledged, except for terminal runs. The workflow id is `run:<run id>`, with conflict policy `USE_EXISTING` and reuse policy `REJECT_DUPLICATE`. Signals use signal-with-start and are deduplicated in the workflow by row id. The first activity, `begin_run`, sets `RUNNING` and `runtime_run_id` (the workflow's first execution run id) when `runtime_run_id` is empty and the run is not terminal. It succeeds again if the id matches; otherwise the workflow stops and leaves the row alone. A closed workflow whose row is still open goes to the reconciler.

### AD-5: Actions commit a receipt with their effect

- **Binds:** RT-ACTIVITIES
- **Prevents:** a database effect applied twice after a crash or timeout; a late worker writing to a finished run
- **Rule:** `run_action`, `queue_message`, `spawn_child` and action-type `run_compensation` run in one transaction that locks the run `FOR SHARE`, checks it is not terminal and belongs to this workflow, performs the effect and inserts a receipt unique on `(run, branch, step, kind, attempt)` with the saved values. `attempt` is the flow's business attempt, passed in the input, never Temporal's attempt number. An existing receipt is returned without running the effect. `finalize_run` and the reconciler lock the run `FOR UPDATE` before writing a terminal status. `finalize_run` deletes the receipts.

### AD-6: Business retries belong to the flow, infrastructure retries to Temporal

- **Binds:** RT-INTERPRETER, RT-ACTIVITIES
- **Prevents:** retries multiplying; a non-idempotent call silently sent twice
- **Rule:** an activity returns a business failure as data and never raises it. `send_request` returns the whole retry decision (retry or not, delay, code, category), because it holds the response. The workflow first checks that the delay ends before the run deadline, then waits on a durable timer. `run_action` measures its own time and returns `ACTION_TIMEOUT`; its Temporal timeout is longer. Temporal retries only infrastructure loss: without limit while the database is unavailable, and up to 6 attempts for a lost worker or a Temporal timeout. After that `resolve_step` runs: it returns the receipt if one exists, or inserts a void receipt that blocks any late attempt, and the step fails with `RUN_ABANDONED`. An unsafe request (not `idempotent` and not in `SAFE_METHODS`) is never sent twice after an infrastructure failure (AD-35); an unknown outcome fails with `REQUEST_OUTCOME_UNKNOWN`, which `on_error` can route.

### AD-7: No row per step; live state by query, closed state by trail

- **Binds:** RT-STORAGE, UI-RUN-GRAPH
- **Prevents:** step writes returning to the host's primary; the UI depending on Temporal retention
- **Rule:** while a run is open, step state is served by the workflow query `run_state`. When it ends, `finalize_run` writes the terminal `FlowRun` fields and one sealed trail in one transaction. After the commit it calls `EVENT_SINK` and exports the run's spans from the trail. It is retried until all of this succeeds, so the sink can receive an event more than once. `FlowRun.status` on Temporal is only `PENDING`, `RUNNING`, `COMPENSATING` or terminal. Product code never reads Temporal visibility or history.

### AD-8: History stays bounded

- **Binds:** RT-INTERPRETER, authoring
- **Prevents:** a run ended by the server's history limit
- **Rule:** the Temporal runtime is refused for a flow whose worst case inside one fork exceeds 1,000 activities, counting retries. Larger loops put the body in a sub-workflow, which has its own history (AD-25). The check runs at publish and when `Flow.runtime` changes. The workflow adds up the encoded size of activity inputs and results: a step fails with `PAYLOAD_TOO_LARGE` when one payload exceeds 256 KB, when run state exceeds 1 MB, or when an open fork has used 20 MB. The workflow continues as new when the server suggests it or after 3,000 events, only when no fork is open and no activity is in flight, and carries its state, undelivered signals, seen signal ids and `semantics_version`.

### AD-9: Compensation and cancel are flow semantics

- **Binds:** RT-INTERPRETER
- **Prevents:** Temporal cancellation or timeouts skipping undo steps
- **Rule:** cancel and the run deadline interrupt timers, signal waits, retry delays and open joins at once. A started activity is never abandoned: its result is awaited before compensation starts. Cancel is a signal and ends in `RUN_CANCELLED`; it is refused with 409 once the run is `COMPENSATING`. Compensation undoes completed and uncertain steps (AD-33) in reverse order with their own branch's variables, treats undo requests as idempotent, adds `:compensate` to the idempotency key, and stops at the first undo step that finally fails (`COMPENSATION_FAILED`). No Temporal execution or run timeout is set. Operators use Temporal terminate only through the runbook, which reconciles the row.

### AD-10: The scope travels in the payload and is bound in every activity

- **Binds:** RT-ACTIVITIES, RT-SECURITY
- **Prevents:** one tenant's step running with another tenant's context
- **Rule:** activities receive `run_id` and `scope`, load the run by both, bind the host's tenant context through the `SCOPE_CONTEXT` hook and reload the principal before any forward effect. A revoked principal fails the run with `PRINCIPAL_REVOKED`. Compensation still runs without a principal or permission check, as it does today; scope is always checked. A missing hook on a multi-tenant host is a startup error. Context is cleared in a `finally` block, since activity threads are reused.

### AD-11: Temporal sees ciphertext and ids only

- **Binds:** RT-SECURITY
- **Prevents:** business data readable in the Temporal database, UI or logs
- **Rule:** every client and worker uses the compress-then-encrypt AES-256-GCM codec and the encoded-failure converter; a process without a codec key refuses to start. Workflow ids and search attributes are not treated as encrypted, so they hold only the run id, scope id, flow slug and runtime cluster. Connector secrets are read inside the activity and never appear in arguments, results, errors or logs.

### AD-12: Only the wrapper talks to Temporal

- **Binds:** RT-SECURITY, UI-RUN-GRAPH
- **Prevents:** browsers or services bypassing scope and permission checks
- **Rule:** the frontend service is private, uses mTLS and an authorizer, and grants access per namespace. Users reach runs only through the engine API. The Temporal UI is for operators, behind SSO, read-only by default. No codec server is deployed.

### AD-13: Interpreter changes are replay-gated

- **Binds:** RT-INTERPRETER, CI
- **Prevents:** a deploy that breaks runs already in flight, which can last 30 days
- **Rule:** `semantics_version` is frozen in the workflow input and passed to every call into `rule_engine.semantics`, where it selects behaviour on both runtimes. `workflow.patched()` is used only for changes of command order in `workflow.py`. Every change to either must replay the stored history corpus in CI, which uses synthetic data. Before a rollout, one instance of the new worker image runs in verify mode inside the cell, where the codec key is available, and replays recent open and closed runs. A failure stops the rollout. An old version or patch is removed only after the longest run deadline plus compensation has passed.

### AD-14: Both runtimes pass one conformance suite

- **Binds:** all
- **Prevents:** authors getting different results from the same flow
- **Rule:** behaviour tests are parametrised over both runtimes and compare status, outcome, output, error code, step sequence, compensation order, lifecycle events and spans. The only permitted differences, each with its own test, are: `REQUEST_OUTCOME_UNKNOWN` for versions published before AD-33 and AD-35; deadline and join extension after a runtime outage (AD-35); `RUNTIME_LOST`; the payload and state limits (AD-8); `WAITING` and `FORKED` visible on graph nodes but not in `FlowRun.status` (AD-7); 7-day idempotency keys (ADR 0041); and an empty `claimed_by`.

### AD-15: Queues separate work by risk

- **Binds:** RT-OPERATIONS
- **Prevents:** a slow external API or one tenant starving every other run
- **Rule:** task queues are `flow` (workflow tasks), `effects` (actions, outbox, begin, finalize), `requests` (outbound HTTP) and optional `requests.<connector>` with a queue rate limit. Activities set the scope as fairness key. A connector gets its own queue only when it needs a rate limit or isolation, because each queue needs at least two workers. Starts pass the `ADMISSION` hook; a refused start returns 429 with `Retry-After`.

### AD-16: Workers drain on SIGTERM and own their signal handling

- **Binds:** RT-OPERATIONS
- **Prevents:** steps cut off during deploys
- **Rule:** on SIGTERM the worker stops polling and waits up to its graceful shutdown timeout, 75 seconds, which is longer than the longest activity timeout (60 seconds, AD-31) and shorter than the pod's termination grace period (105 seconds). Pods are replaced one at a time, so workflow caches do not all empty at once. No imported module may replace the worker's signal handlers.

### AD-17: Fork and join follow the Postgres runner

- **Binds:** RT-INTERPRETER
- **Prevents:** a branch's effect lost after an `any` or `quorum` join, and never undone
- **Rule:** the join decision comes from `rule_engine.semantics`. When it is made, branches that are held, pending or waiting are cancelled, and running ones stop after their current step. The main path continues without waiting for them. Their results are still recorded and are compensated if the run later fails. The run does not finalise, compensate or continue as new until every branch activity has ended. Each branch keeps its own variables. A branch waiting for a sub-workflow cancels that child and counts as active until the child has ended (AD-25).

### AD-18: A detached step starts one child run

- **Binds:** RT-INTERPRETER, RT-ACTIVITIES
- **Prevents:** a child that repeats the parent's steps or detaches again
- **Rule:** `spawn_child` inserts a run with the key `detach:run:branch:step`, the parent's version, input, variables, principal and runtime, `current_step` and `detached_step` set to the step, and a fresh deadline. The child executes that step only and ends with `detached_done`. It starts through AD-4.

### AD-31: Workers are sized by slots and connections, and every activity has a timeout

- **Binds:** RT-ACTIVITIES, RT-OPERATIONS
- **Prevents:** Django or `requests` calls blocking the event loop; workers using up database connections; a lost worker noticed too late
- **Rule:** activities are synchronous functions run in a `ThreadPoolExecutor`. Slots are fixed-size and equal to the threads. The threads of all workers that use the host database stay within its connection budget. Each queue in AD-15 has its own deployment with at least two processes on different hosts, and pollers use autoscaling. Every activity sets start-to-close to its own limit plus 10 seconds, at most 60 seconds. Schedule-to-start is never set, only measured. Activities are too short to need heartbeats. The Temporal runtime is refused for an action or request limit above 50 seconds; longer work runs in its own system and reports back with a signal.

### AD-33: Undo covers what may have happened, and stops at the point of no return

- **Binds:** RT-INTERPRETER, RT-ACTIVITIES, authoring
- **Prevents:** a charge that timed out but went through and is never refunded; undoing work that a later step made final
- **Rule:** a request that can change something has failed for certain only if every attempt was not sent, or was refused with a 4xx other than 408; any other failure leaves it uncertain. Before undo starts, every `SENT` receipt becomes `UNKNOWN`. `confirm`, a GET, may turn an uncertain step into a success and is asked again before its undo. An action whose `save` fails is rolled back. Undo covers succeeded and uncertain steps. Undo steps accept that there is nothing to undo, and retry for up to 24 hours while the service is unavailable. After a step marked `no_return` succeeds, nothing is undone, cancel is refused with 409, and a failure ends the run `FAILED`, marked for attention. The same applies when a `no_return` request is still uncertain, so it must declare `confirm`. `no_return` is allowed only on the main path, and a `subflow` step whose child contains one must carry it too. Every step with an effect declares `compensate`, `no_return` or `undo: "none"` with a reason; submission checks this. Both runtimes behave the same, selected by `semantics_version`.

### AD-35: After an outage, saved facts win over expired timers

- **Binds:** RT-INTERPRETER, RT-ACTIVITIES, RT-OPERATIONS
- **Prevents:** an approval given on time losing to its timeout; a mass undo after an outage; an answered request treated as unknown
- **Rule:** every request except GET, HEAD and OPTIONS commits a `SENT` receipt before it is sent and `DONE` with the saved values after the answer. A repeated attempt returns `DONE`. On `SENT`, an unsafe request becomes `UNKNOWN`, tries `confirm` and is never sent again. Before taking a signal timeout, a join timeout or the run deadline, the workflow calls `check_wait`. A cancel wins, then a signal with the awaited name saved before the wait's deadline. The sweeper records runtime outages, and expired joins and run deadlines are extended by that time, up to 24 hours in total. A child uses its parent's extended deadline. The sweeper re-sends at a limited rate, fairly by scope.

### AD-39: Temporal is reached only through the wrapper, and a check proves it

- **Binds:** RT-PORT, RT-ACTIVITIES, RT-SECURITY
- **Prevents:** a direct SDK call that skips the permission check, the saved row or the encryption; an SDK change that spreads through the engine
- **Rule:** `temporalio` is imported only in `rule_engine_temporal` and in tests. The engine uses the runtime port, which the Postgres runner also implements. Port methods take and return engine types, and no Temporal type, handle or queue name appears in a signature, an API answer or an error message. Only `client.py` opens a connection, with TLS, codec and time limit; the sweeper and the worker command use it. It turns every SDK error into `RuntimeUnavailable`, `RunClosed` or `RuntimeMisconfigured`. Actions get the engine's context object and never the SDK. An import check in `scripts/check.sh` fails on any other import, direct or through another module, and the core tests run without `temporalio` installed.

## Consistency Conventions

| Concern | Convention |
| --- | --- |
| Settings | `RULE_ENGINE_TEMPORAL_<NAME>`, read once at process start, never inside workflow code |
| Activity names | `begin_run`, `run_action`, `send_request`, `queue_message`, `spawn_child`, `finalize_run`, `run_compensation`, `resolve_step`, `check_wait` |
| Activity input | One versioned model per activity. Fields are added as optional, never renamed |
| Errors | Existing `Failure` codes and categories. New: `REQUEST_OUTCOME_UNKNOWN`, `PAYLOAD_TOO_LARGE`, `RUNTIME_LOST` |
| Idempotency key sent to services | Unchanged: `run:branch:step`, with `:compensate` added for undo calls |
| Trace | `traceparent` and derived span ids as in ADR 0022 |
| Logs | JSON with `run_id`, `scope`, `flow`, `step`, `attempt`, `trace_id`. Never payloads |

## Stack

| Name | Version |
| --- | --- |
| Python | 3.12 |
| temporalio (Python SDK) | 1.38.0 |
| Temporal server | 1.32.4 |
| PostgreSQL (engine tables, and separately Temporal) | 16 |
| @foblex/flow (console) | 19.3 |

## Structural Seed

```text
rule_engine/
  semantics/        # routing, joins, save, retry decision, trail codec: pure
  runtime.py        # Runtime port, resolver, postgres implementation
  graph.py          # definition + run state -> run graph document
rule_engine_temporal/
  workflow.py       # FlowRunWorkflow
  activities.py     # the nine activities
  client.py         # Runtime implementation, start, signal, cancel, describe
  codec.py          # compress, AES-256-GCM, key ring
  sweeper.py        # unacknowledged starts, signals, cancels; lost runs
  worker.py         # queues, limits, graceful shutdown
  management/commands/rule_engine_temporal_worker.py
tests/conformance/  # one suite, two runtimes
tests/replay/       # history corpus
```

```mermaid
erDiagram
  FLOW ||--o{ FLOW_VERSION : has
  FLOW_VERSION ||--o{ FLOW_RUN : "pinned by"
  FLOW_RUN ||--o{ STEP_RECEIPT : "until finalized"
  FLOW_RUN ||--o{ FLOW_SIGNAL : receives
  FLOW_RUN ||--o{ FLOW_CONTROL_EVENT : records
  FLOW_RUN ||--o{ FLOW_OUTBOX : queues
  FLOW_RUN ||--o| FLOW_AUDIT : "sealed as"
```

Environments: local (Temporal dev server), test (time-skipping environment, no cluster), staging, and production with one cluster per cell. Workers run from the host project's image, because actions are host code.

## Capability → Architecture Map

| Capability / Area | Lives in | Governed by |
| --- | --- | --- |
| Wrapper around Temporal | `runtime.py`, `client.py` | AD-1, AD-12, AD-39 |
| Scalability | queues, trail storage, cluster naming | AD-2, AD-7, AD-8, AD-15, AD-31 |
| Security | codec, activities, private frontend | AD-10, AD-11, AD-12 |
| Flowgraph UI | `graph.py`, console run page | AD-7, AD-12 |
| Resilience | sweeper, receipts, replay gate, drain | AD-4, AD-5, AD-6, AD-9, AD-13, AD-16, AD-17, AD-33, AD-35 |

## Deferred

| Deferred | Why it can wait | Revisit when |
| --- | --- | --- |
| Retry, signal and resume from the graph | User chose view-only first | Operators ask for it, or the runbook is used weekly |
| Restarting a failed undo from the console | Operators finish it by hand with the list in the alert | More than one `COMPENSATION_FAILED` a week |
| Free-form visual editor | Changes ADR 0023 | Authors need arbitrary edges |
| Per-organisation codec keys | History holds ids and expires after 3 days | A dedicated-tier contract, or sensitive values in flow state |
| Worker Versioning | Temporal recommends it, but runs can last 30 days, so every release would keep its old workers that long. Version switching and replay checks cover the same risk | More than two live patches, a replay failure in production, or a maximum run length under 3 days |
| OpenSearch visibility | Product code does not use visibility | Visibility write lag over 1 minute, or operators need heavy search |
| Multi-region replication | Residency keeps each cell separate | A cell needs RTO under 1 hour for flows |
| Exact sizing, BOM, IaC, CI/CD | Owned by `/infra` | `/infra` run |
