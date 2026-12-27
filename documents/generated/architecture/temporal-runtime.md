# Temporal runtime for the rule engine

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path; unconfirmed inputs are marked `[ASSUMPTION]`.

Readers: engineers who will build it, and `/infra` and `/plan`. The binding rules are in the [spine](temporal-runtime-spine/ARCHITECTURE-SPINE.md) (AD-1 to AD-18, AD-31, AD-33, AD-35, AD-39). Consistency, rollback, concurrency and recovery are explained in [reliability-guarantees.md](reliability-guarantees.md).

## 0. Business value

| Goal | What the design gives | How we will know |
| --- | --- | --- |
| Scalability | Step state leaves the host's primary database. Workers scale by queue | 100 runs a second for 1 hour in the load test, with start delay p95 under 2 s |
| Security | Temporal stores only encrypted payloads and ids. Users never reach it directly | Security tests in section 7 pass |
| Flowgraph UI | A live, read-only graph of each run in the existing console | An operator finds the failed step without reading logs |
| Resilience | Runs survive worker, Temporal and database outages without lost runs or repeated database effects | Failure tests in section 6 pass |

**Out of scope:** a new visual editor, new flow features, Temporal Cloud, and moving existing runs.

**When this is not worth building.** If volume stays near 1 million runs a month (0.4 a second on average), measure the Postgres runner first. Its production limit is unknown, and staying on it avoids operating a Temporal cluster.

## 1. How it works

![Containers](temporal-runtime-c4-container.png)

The engine keeps its API, flow format and designer. A flow marked for Temporal is executed by one generic workflow that reads the published definition. Pure steps (`compute`, `decision`) run inside the workflow. Steps with effects run as activities in worker processes built from the host project's image, because actions are host code.

System context: [temporal-runtime-c4-context.png](temporal-runtime-c4-context.png). Inside the wrapper: [temporal-runtime-c4-component.png](temporal-runtime-c4-component.png).

### 1.1 One run

```mermaid
sequenceDiagram
  participant C as Caller
  participant A as Engine API
  participant P as Host Postgres
  participant T as Temporal
  participant W as Worker
  C->>A: start flow (input, idempotency key)
  A->>P: insert run, PENDING
  A-->>C: 202 with run id
  A->>T: start workflow run:{id} (after commit)
  Note over A,T: if this fails, the sweeper sends it again
  T->>W: begin_run
  W->>P: RUNNING, and record which workflow owns the run
  loop each step
    Note over T,W: pure steps run in the workflow
    T->>W: run_action
    W->>P: effect and receipt in one transaction
    W-->>T: saved values, or a failure as data
  end
  T->>W: finalize_run
  W->>P: final status and sealed trail, delete receipts
  W->>W: after commit, send lifecycle event and spans
```

### 1.2 Mapping the flow format

| Step | On Temporal |
| --- | --- |
| `compute`, `decision` | Workflow code, shared with the Postgres runner |
| `action` | `run_action` on the `effects` queue |
| `request` | `send_request` on `requests`, or a connector's own queue |
| `publish` | `queue_message` writes the existing outbox |
| `delay`, step retry delay, run deadline | Workflow timers |
| `await_signal` | Workflow signal with a timer |
| `parallel`, `for_each` | Concurrent branches in the workflow. `for_each` also applies its concurrency limit. Joins follow AD-17 |
| `end`, `branch_end` | Workflow code. An `end` with an error code fails the run and compensates |
| Detached step | `spawn_child` creates a run that executes only that step (AD-18) |
| Compensation | Undo steps in reverse order, each a `run_compensation` activity |

## 2. Data model

| Table | Change |
| --- | --- |
| `Flow` | Add `runtime`, default `postgres` |
| `FlowRun` | Add `runtime` (default `postgres`), `runtime_ack_at` (Temporal accepted the start), `runtime_run_id` (the workflow that owns the run) and `semantics_version`. Postgres claim indexes become partial on `runtime = 'postgres'` |
| `FlowSignal`, `FlowControlEvent` | Add `runtime_ack_at` |
| `StepReceipt` | New: run, branch, step, kind, attempt (unique together), saved values, state (`SENT`, `DONE`, `UNKNOWN`, `VOID`), created time. Lives until the run is finalised |
| `FlowAudit` | New, from ADR 0020: one sealed trail per run, partitioned by month |

New columns and indexes follow the engine's migration rules: nullable or defaulted columns, and concurrent index builds in their own migration.

## 3. Technology and quality targets

### 3.0 Technology

| Choice | Version | Why | Cost effect |
| --- | --- | --- | --- |
| Temporal server, self-hosted | 1.32.4 | Durable timers, signals and history. 1.33.0 is nine days old | Cluster per cell, section 8a |
| `temporalio` Python SDK | 1.38.0 | Official SDK; runs beside Django | None |
| Postgres for Temporal | 16 | Known to the team. Separate from the application database | One more database per cell |
| `@foblex/flow` | 19.3 | Already in the console | None |

### 3a. Quality targets

| Quality | Target | Mechanism | Check |
| --- | --- | --- | --- |
| Throughput | 100 runs/s for 1 hour `[ASSUMPTION]` | AD-7, AD-15 | Load test |
| Start delay | p95 under 2 s from 202 to first step | `flow` queue scaling | Load test |
| Availability of starting runs | 99.9%, including a Temporal outage of up to 15 minutes `[ASSUMPTION]` | AD-4 | Failure test |
| Database effects | Applied at most once per business attempt | AD-5 | Failure test |
| Recovery | RPO 5 minutes or less, RTO 1 hour or less per cell | Point-in-time recovery, section 6.1 | Restore drill |
| Graph freshness | Under 3 s behind | Query and 2 s polling | UI test |
| Tenant isolation | No run readable or executable under another scope | AD-10, AD-12 | Security tests |
| Compatibility | Same results on both runtimes | AD-14 | Conformance suite in CI |

## 4. Run graph

`GET /runs/<id>/graph/` returns the published graph with the state of the run on it. It needs the run's scope and `rule_engine.author` or `rule_engine.operate`.

```json
{
  "run": {
    "id": "0b8e…", "flow": "order-review", "version": 7, "runtime": "temporal:eu-1",
    "status": "RUNNING", "live": true,
    "started_at": "2026-12-26T09:00:00Z", "finished_at": null, "error": null
  },
  "nodes": [
    {"id": "score", "type": "compute", "status": "SUCCEEDED", "attempts": 1,
     "started_at": "2026-12-26T09:00:00Z", "duration_ms": 1, "error": null, "compensation": null, "items": null},
    {"id": "notify", "type": "for_each", "status": "RUNNING", "attempts": 1,
     "started_at": "2026-12-26T09:00:01Z", "duration_ms": null, "error": null, "compensation": null,
     "items": {"total": 40, "succeeded": 27, "failed": 1, "running": 8, "held": 4, "cancelled": 0}}
  ],
  "edges": [
    {"from": "score", "to": "notify", "kind": "next", "label": null, "taken": true}
  ]
}
```

| Field | Values |
| --- | --- |
| Node `status` | `NOT_STARTED`, `RUNNING`, `WAITING`, `RETRYING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `SKIPPED` |
| Node `compensation` | `null`, `SUCCEEDED`, `FAILED` |
| Edge `kind` | `next`, `case`, `default`, `branch`, `on_error`, `on_timeout` |
| `live` | `false` when step detail could not be read because no worker answered within 2 s. The run row is still correct |

Rules for building it:

- A node shows its latest attempt. A timed-out wait shows `FAILED` with its code, or `SUCCEEDED` if `on_timeout` routed it.
- `SKIPPED` means the run is terminal and the step never started. Before that it is `NOT_STARTED`.
- Steps inside a `for_each` body show the worst state across items, in the order failed, running, retrying, waiting, cancelled, succeeded.
- `taken` uses the recorded edge, not only the target step. Step rows on Postgres store only the target, so when two edges share one, both are marked taken there.
- `step_edges()` merges edge kinds today, so `graph.py` reads kinds from the definition itself.

Behaviour:

- **Codes:** 200, 304 (ETag matches), 401, 403 (no permission), 404 (unknown run or other scope).
- **After 7 days** (up to 90 for runs that need attention) the run row is gone. The graph is then built from the trail until the audit period ends.
- **Item detail:** `GET /runs/<id>/graph/<step>/items/?cursor=` returns 50 items a page.
- **Existing `trace/` and `steps/` endpoints** keep their shape. On Temporal they read the same source as the graph, with `claimed_by` empty.

## 5. Contracts

**Runtime port** (`rule_engine/runtime.py`):

```python
class Runtime(Protocol):
    def start(self, run: FlowRun) -> None: ...
    def signal(self, signal: FlowSignal) -> None: ...
    def cancel(self, event: FlowControlEvent) -> None: ...
    def describe(self, run: FlowRun) -> RunState: ...
```

`start`, `signal` and `cancel` can be called any number of times for the same row. They raise `RuntimeUnavailable`, which the sweeper retries, or `RunClosed`, which counts as acknowledged if the run row is terminal and otherwise goes to the reconciler. `RuntimeMisconfigured` means a retry cannot help, such as a refused certificate. The row stays and an alert is raised at once.

**The wrapper.** Nothing outside `rule_engine_temporal` calls Temporal (AD-39, [ADR 0057](../adr/0057-one-wrapper-around-temporal.md)).

| Part | May use the Temporal SDK | Uses instead |
| --- | --- | --- |
| API, service, authoring, audit, run graph | No | The runtime port, with engine types |
| Host project and its actions | No | `start_run`, and the engine's context object |
| Console | No | The engine API |
| `client.py` | Yes. The only place that opens a connection | |
| `workflow.py`, `activities.py`, `codec.py`, `worker.py` | Yes, but they never connect by themselves | The connection from `client.py` |
| `sweeper.py` | No | The runtime port |
| Tests | Yes | |

An import check in `scripts/check.sh` enforces the table, and the core tests run without the SDK installed.

**Host settings**

| Setting | Purpose |
| --- | --- |
| `RULE_ENGINE_RUNTIMES` | Runtime name to class and connection |
| `RULE_ENGINE_SCOPE_CONTEXT` | Binds the tenant context in an activity. Required on multi-tenant hosts |
| `RULE_ENGINE_ADMISSION` | Per-scope limit on starts. Default: 10,000 pending runs, as today. Set it to 15 minutes of the scope's peak; 10,000 lasts under 2 minutes at 96 runs a second |
| `RULE_ENGINE_TEMPORAL_CODEC_KEYS` | Key ring; the first key encrypts |
| `RULE_ENGINE_TEMPORAL_TLS` | Client certificate, key and CA paths |

Workers start with `manage.py rule_engine_temporal_worker --queues flow,effects`.

## 6. Failure modes

| Failure | What happens | Who acts |
| --- | --- | --- |
| Temporal down | New runs are saved and queue. Open runs pause | Sweeper sends them on recovery at a limited rate. Saved signals win over expired timers, and run deadlines are extended (AD-35). Alert after 5 minutes |
| Worker dies before commit | Transaction rolls back; Temporal retries the activity | Nobody |
| Worker dies after commit | The retry finds the receipt and returns it | Nobody |
| Worker dies during a non-idempotent request | A saved answer is returned. Without one, `confirm` is asked; if that finds nothing, the step fails with `REQUEST_OUTCOME_UNKNOWN` and is undone if the run fails (AD-33, AD-35) | The flow's `on_error`, or an operator |
| Host Postgres down | Activities retry with backoff. New starts fail with 503 | Database failover |
| Signal arrives before the workflow | Signal-with-start creates the workflow | Nobody |
| Deploy during a run | Worker drains; unfinished work moves to another worker | Nobody |
| Incompatible interpreter change | CI replay fails. If it reaches production, affected runs stall and are not lost | Roll back the worker |
| Workflow missing or closed, but row open | Reconciler sets `RUNTIME_LOST` | Operator checks effects, then starts a new run |
| A step crashes its worker every time | After 6 attempts the step is settled and fails with `RUN_ABANDONED` | Operator |
| Codec key missing | Worker refuses to start | Restore the key |
| One slow external service | Only its queue fills | Queue rate limit; alert on queue age |

### 6.1 Restoring Temporal from a backup

A restore returns Temporal to an earlier moment, while the host database keeps later effects. Starts, signals and cancels accepted after the restore point are gone from Temporal but marked acknowledged in the host database. `check_wait` (AD-35) finds saved approvals only if the workflow has not already moved on, so the order below still matters.

Restore order:

1. Keep workers, sweeper and reconciler stopped.
2. For open runs, clear `runtime_ack_at` on every start, signal and control event acknowledged after the restore point minus 10 minutes. Clear `runtime_run_id` on runs whose workflow no longer exists.
3. Re-send them in row order.
4. Start workers with `requests` paused, then the sweeper and reconciler.

What happens to steps that already ran:

- Actions and outbox messages return their receipts while the run is open.
- Runs that already finished are stopped by the terminal check in every activity.
- In open runs, request receipts return the saved answer or mark the request uncertain, so an unsafe request is not sent again. The runbook still pauses `requests` workers and lists affected runs first.

The restore drill must include an approval given inside the lost window.

## 7. Security

| Threat | Control | Test |
| --- | --- | --- |
| Reading business data in Temporal | Encrypted payloads and failures (AD-11) | Search the Temporal database for a known input value; expect none |
| Starting or signalling workflows directly | Private frontend, mTLS, authorizer | Connect without a certificate, and with another namespace's; expect refusal |
| Cross-tenant execution | Load by id and scope, bind context | Activity called with another scope; expect refusal and no write |
| Cross-tenant reading of a run graph | Scope and permission check | Test every client type in scope, out of scope, and without permission |
| Revoked user's run continues | Principal reloaded before each effect | Revoke during a run; expect stop at the next step |
| Secret leakage | Secrets read inside the activity, redaction | Fail a request; search history, logs and trail for the secret |
| Tampering with history | AES-GCM authentication | Change one stored byte; expect a decode failure |

**Prerequisite:** fix finding M-02, where reading a run checks scope but not permission.

## 8. Operations

Metrics: runs waiting to be acknowledged and the age of the oldest; schedule-to-start delay and free slots per queue; workflow cache size; activity failures by code; workflow task failures (alert on any, since they usually mean a replay error); persistence delay; finalise retries; `RUNTIME_LOST` count.

### 8.0 Workers

| Deployment | Runs | Slots per process `[ASSUMPTION]` | At 10M a month | At 50M a month |
| --- | --- | --- | --- | --- |
| `flow` | Workflow code. Limited by CPU, so one process per core | Set in the load test | 2 | 6 |
| `effects` | Actions, outbox, begin, finalise. Limited by database connections | 16 threads | 2 | 3 |
| `requests` | Outbound HTTP. Limited by waiting | 32 threads | 2 | 2 or more, by request volume |

How the 50M column was reached, all `[ASSUMPTION]` until the load test: 96 runs a second × 6 activities × 50 ms is about 29 busy threads, or 48 at 60% use. For workflow code, about 7 tasks a run × 5 ms is about 3.4 cores at peak, or 6 processes at 60%.

| Start delay | Free slots | CPU and memory | Do this |
| --- | --- | --- | --- |
| High | None | High | Add processes |
| High | None | Low | Add threads, within the connection budget |
| High | Some | Low | Check pollers and the Temporal server |
| Low | Many | Low | Remove processes, never below two |

| Activity | Start-to-close | Temporal retries |
| --- | --- | --- |
| `begin_run`, `finalize_run`, `resolve_step`, `check_wait` | 10 s | No limit |
| `run_action`, `queue_message`, `spawn_child` | Action limit + 10 s, at most 60 s | 6 for a lost worker, no limit while the database is down |
| `send_request` | Request limit + 10 s, at most 60 s | 6. An unsafe request is still sent only once |
| `run_compensation` | As the step it undoes | As above, always safe to repeat |

Rollout of a new worker image: replay recent histories in verify mode, then replace pods one at a time.

### 8.1 Moving flows

Rollout is per flow: set `Flow.runtime`, start with one low-risk flow, compare with the Postgres runner, then add more. To roll back, set the flow to `postgres`; open runs finish where they started.

### 8a. Sizing and cost

Reference flow `[ASSUMPTION]`: 8 steps, 6 activities, 41 history events, 18 KB of history. Peak is 5 times the average `[ASSUMPTION]`.

| | 10M runs/month | 50M runs/month |
| --- | --- | --- |
| Runs per second, average / peak | 4 / 19 | 19 / 96 |
| Temporal state changes per second, average / peak | 110 / 540 | 540 / 2,700 |
| Closed history at 3 days | 18 GB | 90 GB |
| Host database commits per second at peak (8 per run) | 155 | 770 |
| `FlowRun` rows at 7 days | 2.3M | 11.7M |
| Audit trail per month | 2.5 GB | 12.5 GB |
| Cost per cell per month `[ASSUMPTION]`, unquoted | $600 to $900 | $1,500 to $2,500 |

- The 8 commits are insert, acknowledge, begin, finalise and 4 effects. Requests that only read commit nothing; other requests commit twice (AD-35). If all 4 effects are such requests, the total is 12 commits a run, or about 1,150 a second at the 50M peak.
- Workers add about 11 processes at 50M a month. The cost range assumes about one core each.
- The cost range covers the Temporal services, its Postgres with a standby, workers and storage. Staging, support and operator time are extra. Three cells cost about three times as much.
- The published documents give no throughput limit for Temporal on Postgres, so the 50M column must be proven by a load test before production. If it fails, options are a larger database, Cassandra, or a second cluster per cell.
- Shard count starts at 1,024 `[ASSUMPTION]` and is fixed at cluster creation, so the load test comes before the production cluster.

**Monthly ceiling: not set.** `/infra` is blocked until one is named.

## 9. Decisions register

| ADR | Decision | Trade-offs |
| --- | --- | --- |
| [0039](../adr/0039-temporal-as-a-second-runtime.md) | Temporal as a second runtime | TO-70, 71, 72, 82, 83 |
| [0040](../adr/0040-durable-handoff-and-action-receipts.md) | Durable handoff and action receipts | TO-73, 74, 75, 85 |
| [0041](../adr/0041-run-state-by-query-and-sealed-trail.md) | Live state by query, history by trail | TO-76, 77, 84 |
| [0042](../adr/0042-temporal-security-boundary.md) | Security boundary | TO-78, 79 |
| [0043](../adr/0043-run-graph-view.md) | Run graph view | TO-80, 81 |
| [0050](../adr/0050-worker-topology-timeouts-and-replay-checks.md) | Workers, timeouts, replay checks | TO-105 to 108 |
| [0057](../adr/0057-one-wrapper-around-temporal.md) | One wrapper around Temporal | TO-125 |

## 10. Build order

| Phase | Content | Gate |
| --- | --- | --- |
| P0 | Extract `semantics`, build the conformance suite against the Postgres runner, build `FlowAudit`, prove the semantics core runs in the Temporal sandbox | Existing tests and conformance pass |
| P1 | Port, workflow, activities, receipts, codec, sweeper | Conformance passes on both runtimes |
| P2 | Graph API with M-02 fixed, console view | Works for both runtimes |
| P3 | Load, failure, security and restore tests on staging | Targets in 3a met; shard count fixed |
| P4 | Production cluster, one low-risk flow, then more | 2 weeks without a lost run |

P2 does not depend on P1: the graph works on the Postgres runner first.

## 11. Handoff to `/infra`

- One cluster per cell with its own Postgres, private frontend, mTLS and an authorizer.
- One namespace per environment, 3-day retention, `matching.enableFairness` on.
- Separate worker deployments per queue, at least two processes on different hosts, scaled on schedule-to-start delay and free slots. The maximum respects the database connection budget.
- Termination grace period of 105 seconds. A verify-mode job before each worker rollout.
- Backups with point-in-time recovery, codec key backup, and a restore drill.
- Codec key rotation every 3 months, in two releases.
- Server upgrades one minor version at a time.
- Budget ceiling: open.

## 12. Open questions

| # | Question | Owner | Needed for |
| --- | --- | --- | --- |
| Q1 | What is the monthly cost ceiling per cell? | Product owner | `/infra` |
| Q2 | What are the real peak and the usual step mix? | Product owner | Load test |
| Q3 | Is the earlier Temporal workflow-service draft in `arch-design-system` stopped, or does it become a client of this engine? | Architect | `/plan` |
| Q4 | How many cells run flows at launch? | Product owner | `/infra` |
| Q5 | Is 7 days enough for finished run rows, against 30 in Saleor ADR-0028? | Saleor owner | P1 |

## 13. Sources

Checked 2026-12-26: [production checklist](https://docs.temporal.io/self-hosted-guide/production-checklist) (shards), [defaults and limits](https://docs.temporal.io/self-hosted-guide/defaults), [visibility](https://docs.temporal.io/self-hosted-guide/visibility), [security](https://docs.temporal.io/self-hosted-guide/security), [payload codec](https://docs.temporal.io/payload-codec), [messages and queries](https://docs.temporal.io/sending-messages), [Python sandbox](https://docs.temporal.io/develop/python/python-sdk-sandbox), [priority and fairness](https://docs.temporal.io/develop/task-queue-priority-fairness), [worker versioning](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning), [worker performance](https://docs.temporal.io/develop/worker-performance), [worker best practices](https://docs.temporal.io/best-practices/worker), [activity timeouts](https://docs.temporal.io/encyclopedia/detecting-activity-failures), [sync and async activities in Python](https://docs.temporal.io/develop/python/python-sdk-sync-vs-async), [safe deployments](https://docs.temporal.io/develop/safe-deployments).

Six Medium articles supplied as references could not be read (HTTP 403) and are not a source for this design.
