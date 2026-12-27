# Consistency, rollback, concurrency and recovery

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path; unconfirmed inputs are marked `[ASSUMPTION]`.

Readers: engineers who will build it, flow authors, and `/plan` and `/qa`. This document answers four questions across both designs. Its binding rules are AD-32 and AD-34 in the [platform spine](workflow-platform-spine/ARCHITECTURE-SPINE.md), and AD-33 and AD-35 in the [Temporal spine](temporal-runtime-spine/ARCHITECTURE-SPINE.md).

## 1. The short answers

| Question | Answer | What it does not give |
| --- | --- | --- |
| How does CDC stay ACID? | Each database write is ACID on its own. Hops between systems repeat until they succeed, and repeats are recognised. When the data is in the engine's own database, the start can be part of the same transaction | One transaction across the source, Kafka, the engine, Temporal and outside services. That does not exist |
| What if a middle step fails? | Completed steps are undone in reverse order, each by its own undo step. Steps that *may* have happened are undone too | A database rollback. Others can see the work before it is undone |
| How is concurrent work kept safe? | Database constraints and row locks for the engine's own state, an optional "one run at a time per record" for each flow, and a version check when a step writes business data | Protection from an action that writes without checking the version |
| What happens after a Temporal outage? | Finished steps are not run again. The run continues at the first step without a recorded result | Certainty about an outside call that was cut off in the middle. That case is detected and handled, not guessed |

## 2. CDC and ACID

### 2.1 Choose the way in

| Situation | Use | Guarantee |
| --- | --- | --- |
| Our code changes a row in the database that also holds the engine's tables | Call `start_run(mode="async")` inside the same transaction | Atomic: both are saved or neither is. No Kafka involved. The code supports this today |
| Another system changes several rows or tables as one business fact | An outbox table in that system, read by Debezium | One complete event per transaction, with a permanent id |
| Another system changes one row, and that row says everything | Row-level CDC | One event per row change, only after it was committed |

Row-level CDC sends one event for each row. If an order and its lines are saved in one transaction, the order event can start a flow before the line events arrive. That is why a change across several rows needs an outbox.

```python
with transaction.atomic():
    order.status = "paid"
    order.save(update_fields=["status"])
    start_run(scope, "order-review", {"order_id": str(order.pk)},
              principal=principal, mode="async",
              idempotency_key=f"order:{order.pk}:paid")
```

Both writes must use the same database connection. Always pass `mode="async"`: `sync`, and often the default `auto`, would run the whole flow inside the transaction.

### 2.2 What holds at each hop

```mermaid
sequenceDiagram
  participant S as Source database
  participant K as Debezium and Kafka
  participant C as Consumer
  participant P as Engine database
  participant T as Temporal
  Note over S: transaction 1: business rows and outbox row
  S->>K: committed changes only, may repeat
  K->>C: event, may repeat
  Note over C,P: transaction 2: the run
  C->>P: insert run, unique on trigger and event id
  C->>K: commit offset, after transaction 2
  P->>T: start, after commit, may repeat (same workflow id)
  Note over P,T: transaction 3: each action with its receipt
  T->>P: run_action
```

| Property | Inside one transaction | Across the whole path |
| --- | --- | --- |
| Atomic | Yes | Every hop finishes in the end, or the run undoes its work (section 3) |
| Consistent | Constraints and validation | The flow reads the current record and checks its version before acting |
| Isolated | Yes, by Postgres | **No.** Other users see intermediate states. Section 4 limits the damage |
| Durable | Yes | Yes, while Kafka keeps the event or the outbox keeps the row |

### 2.3 Old, repeated and missing events

- **Repeated.** Debezium can send a change again after a crash. The event id is the outbox row's id, or the source position (LSN), table, key and operation. The unique key on the run stops a second start.
- **Old or out of order.** The event is a notice, not the truth. The first step reads the record by id and compares its version with the event's. If the copy read is older than the event, as on a lagging replica, the step retries. If the condition no longer holds, the flow ends with the outcome `stale` and changes nothing.
- **Missing.** A lost replication slot or expired topic can drop events silently. For outbox sources, a job reads the last hours of the outbox table again through the normal matching. Events that already started a run, or were recorded as skipped or refused, are recognised, so only missing ones start a run. The job handles `START` triggers only: sending an old approval again could approve a newer run. A lost signal shows up as a wait that times out. Row-level sources cannot be repaired this way: they only raise an alert when the source's heartbeat stops.

## 3. Undoing a failed run

A distributed run cannot be rolled back like a database transaction. Each step commits, and the engine keeps the list of what to undo. This is the saga pattern, and the workflow coordinates it.

### 3.1 Example

The flow reserves stock, charges a card, books a shipment, then sends a receipt. Booking the shipment fails.

```mermaid
sequenceDiagram
  participant W as Workflow
  participant I as Stock (host database)
  participant Y as Payment service
  participant H as Shipping service
  W->>I: reserve stock
  I-->>W: done, receipt saved
  W->>Y: charge card
  Y--xW: no answer (timeout)
  W->>Y: confirm: is there a charge for this order?
  Y-->>W: yes, charge 81
  W->>H: book shipment
  H-->>W: refused, final after retries
  Note over W: status COMPENSATING, new steps stop
  W->>Y: undo: refund charge 81
  Y-->>W: done
  W->>I: undo: release stock
  I-->>W: done
  Note over W: status COMPENSATED
```

### 3.2 What is undone

| Result of the step | Undone? |
| --- | --- |
| Succeeded | Yes |
| Request that failed for certain: every attempt was not sent, or refused with a 4xx other than 408 | No |
| Action that failed or was abandoned | No. Its transaction rolled back, or its void receipt blocks it |
| Uncertain request: **any** attempt ended another way. Examples are a timeout, a lost connection, a 5xx, a lost worker, or a success whose answer could not be used | Yes. If `confirm` finds the result first, the step counts as succeeded |
| `no_return` step that is uncertain | Nothing is undone, because the step may be final. A person decides |

Before undo starts, every request still marked as sent without an answer becomes uncertain. This matters when a run is cancelled just after its worker died.

The engine today undoes only steps recorded as succeeded. A charge that timed out but went through is never refunded. The same happens when an action works but its `save` fails: today the write is committed and the step is recorded as failed. In this design a failed `save` rolls the action back. Both gaps close on both runtimes, for flow versions published after the change.

### 3.3 What the author declares

```json
"charge": {
  "type": "request", "connector": "payments", "kind": "rest",
  "method": "POST", "path": "/charges",
  "body": {"order": "$.input.order_id", "amount": "$.vars.total"},
  "save": {"charge_id": "$.response.body.id"},
  "confirm": {"path": "/charges/by-order/{order}", "path_params": {"order": "$.input.order_id"}},
  "compensate": {"type": "request", "connector": "payments", "kind": "rest",
    "method": "POST", "path": "/refunds/by-order/{order}", "path_params": {"order": "$.input.order_id"}},
  "next": "ship"
},
"ship": {
  "type": "request", "connector": "shipping", "kind": "rest",
  "method": "POST", "path": "/shipments", "body": {"order": "$.input.order_id"},
  "confirm": {"path": "/shipments/by-order/{order}", "path_params": {"order": "$.input.order_id"}},
  "no_return": true, "next": "receipt"
}
```

- `compensate` undoes the step. It must be safe to repeat, and must succeed when there is nothing to undo.
- `confirm` is a GET that finds out whether an uncertain request happened. It returns the same shape as the original answer, so `save` works. It is required when `compensate` needs a value that the step itself saves, and on every request marked `no_return`. It is asked again before an uncertain step is undone. If the service then says the result does not exist and the undo needs a saved value, that undo is skipped.
- `no_return` marks the point after which undoing would be wrong, such as refunding an order that has shipped. Once it succeeds, a later failure undoes nothing. Later steps retry, and if they still fail the run ends `FAILED`, marked for attention. A sub-workflow that contains such a step makes the parent's `subflow` step a `no_return` step too.
- A step with an effect and neither of these must say `"undo": "none"` with a reason, which the approver sees. This includes `publish`, because a sent message cannot be recalled.

**Order steps like this:** checks first, then steps that can be undone, then the one that cannot, then steps that can be repeated until they work.

### 3.4 When an undo fails

An undo step is retried for up to 24 hours when the service is unavailable. A definite refusal, or the end of the 24 hours, stops the undo with `COMPENSATION_FAILED`. Steps before it are not undone, because their undo may depend on it. An alert names what was undone and what was not, and an operator finishes the work by hand.

## 4. Concurrent work

### 4.1 Where two things can collide

| Collision | Protection |
| --- | --- |
| The same request or event arrives twice | Unique key on flow and idempotency key |
| Two sweepers or consumers handle the same row | Same workflow id; claims skip rows that are locked |
| An old and a new attempt of one action overlap | Unique receipt in the action's transaction; the second returns the first's result |
| A late step writes to a finished run | The action locks the run `FOR SHARE` and finishing locks it `FOR UPDATE` |
| Parallel branches change the same variable | Each branch has its own variables |
| A signal and its timeout arrive together | The time the signal was saved decides (AD-35) |
| Two runs work on the same order | `concurrency` on the flow (4.2) |
| A run and a person change the same order | Version check in the write (4.3) |
| One tenant uses all the workers | Fairness by scope, separate queues, a limit on waiting runs |

### 4.2 One run at a time per record

The key belongs to one flow. Two different flows can still work on the same order, so writes also need the check in 4.3.

```json
"correlation": "$.input.order_id",
"concurrency": "queue"
```

| Value | A second start for the same key |
| --- | --- |
| `allow` (default) | Runs at the same time, as today |
| `refuse` | Is refused with 409 `KEY_BUSY`. An event is recorded as skipped |
| `queue` | Waits its turn, in the order starts were saved. At most 100 wait `[ASSUMPTION]` |
| `latest` | Waits, and replaces any run already waiting. Best for "the record changed, look again" |

```mermaid
sequenceDiagram
  participant A as Event 1
  participant B as Event 2
  participant P as Engine database
  participant T as Runtime
  A->>P: lock key order 7, insert run 1 as holder
  P->>T: start run 1, after commit
  B->>P: lock key order 7, insert run 2 as waiting
  Note over B,P: run 2 is not sent to any runtime yet
  T->>P: finish run 1: lock key, final status, run 2 becomes holder
  P->>T: start run 2, after commit
```

- The key is held until the run is final, including its undo steps. A run waiting 3 days for approval holds it for 3 days.
- A run that ends marked for attention, such as `COMPENSATION_FAILED`, keeps the key until an operator releases it. Otherwise the next run would start on a half-repaired record.
- A signal for a waiting run is saved and delivered when the run gets the key. Cancelling a waiting run ends it at once.
- The same request arriving twice returns the existing run, even with `refuse`.
- Waiting runs do not count towards the scope's limit on pending runs.
- A waiting run's deadline starts when it gets the key.
- Events stay in order per record only if the topic uses the record's id as its key, and none of them was set aside for replay.
- Sub-workflow children neither take nor wait for a key. Otherwise a parent and child could wait for each other forever. A child can therefore overlap a separate run of the same flow.
- Different keys never wait for each other, so throughput grows with the number of records.

### 4.3 Version check when writing

A flow never holds a database lock between steps. It reads the record's version, and the action that writes checks it:

```python
updated = Order.objects.filter(pk=order_id, version=expected_version).update(
    status="approved", version=F("version") + 1
)
if updated != 1:
    raise Conflict  # the action reports category CONFLICT
```

A flow cannot loop back, so `on_error` routes the conflict to a second read-and-write pair later in the flow, or to a person. Counters use `F()` and need no version. If others must not touch a record while a flow works on it, the first step sets a visible status such as `IN_REVIEW`, and both the last step and the undo clear it.

## 5. Continuing after a Temporal outage

### 5.1 How it finds the exact step

Two records together show where a run stopped: Temporal's history lists every finished step with its result, and receipts in the engine database cover a step that finished but could not be reported.

```mermaid
sequenceDiagram
  participant T as Temporal
  participant W as Worker
  participant P as Engine database
  T->>W: run step 3
  W->>P: effect and receipt, committed
  Note over T: Temporal goes down
  W--xT: result cannot be delivered
  Note over P: new starts, signals and cancels are still saved here
  Note over T: Temporal is back
  T->>T: step 3 timed out, try again
  T->>W: run step 3 (second attempt)
  W->>P: receipt exists
  W-->>T: saved result, effect not repeated
  T->>W: run step 4
```

| Where the outage hit | On recovery |
| --- | --- |
| Before the run was sent | The sweeper sends it. It starts at step 1 |
| Between steps | History is replayed, and the next step runs |
| `compute` or `decision` | Calculated again, with the same result (AD-3) |
| Action, before its commit | It rolled back. It runs again |
| Action, after its commit | The receipt is returned |
| Safe or idempotent request | Sent again with the same idempotency key |
| Unsafe request, answer received | The saved answer is returned (5.2) |
| Unsafe request, no answer recorded | `confirm` is asked. If that finds nothing, the step fails as uncertain |
| `delay` | A timer that expired fires at once; otherwise the remaining time is waited |
| Waiting for an approval | An approval saved during the outage counts (5.3) |
| `parallel` or `for_each` | Each branch continues at its own step |
| Undoing | Continues at the next undo step |

This holds while Temporal's own database survives. If it must be restored from a backup, follow the restore order in [temporal-runtime.md](temporal-runtime.md) section 6.1.

### 5.2 Requests are written down first

Before sending any request that can change something (all but GET, HEAD and OPTIONS), the worker commits a `SENT` receipt. After the answer, it saves the values and marks the receipt `DONE`. A second attempt returns the saved answer if there is one. If there is none, an idempotent request is sent again, and an unsafe one is treated as uncertain and never sent again. If the engine database is also down, the worker still reports the answer to Temporal; either record is enough.

This costs two small commits for each such request. Requests that only read do not need it.

### 5.3 Time that passed during the outage

Timers expire while Temporal is down, and all fire when it returns, often before the sweeper has delivered what was saved. Without care, an approval given on time would lose to its own timeout, and many healthy runs would pass their deadline and start undoing work.

- **Waits.** Before taking a timeout, the workflow asks the engine database for a cancel, or for a signal with the awaited name that was saved **before the wait's deadline**. If there is one, it wins. A signal saved after the deadline is too late, outage or not, so a signal timeout can carry a real limit such as an offer that expires.
- **Run deadline and join timeout.** The sweeper records when each runtime was unreachable. When one of these limits passes, the run is given that time back, up to 24 hours in total. A child uses its parent's extended deadline. These two are safety limits, so do not use them for business limits.
- **Restart load.** The sweeper sends the backlog at a limited rate, 200 a second `[ASSUMPTION]`, shared fairly between scopes. A backlog of 15 minutes at 96 runs a second clears in about 7 minutes at that rate, or about 14 if new runs keep arriving at peak.

## 6. Changes to the other designs

| Item | Change |
| --- | --- |
| Definition | Add `confirm`, `no_return`, `undo` and `undo_reason` to steps; add `concurrency` to the flow. All optional, so published versions stay valid. The new checks apply when a version is submitted |
| `StepReceipt` | Add a state: `SENT`, `DONE`, `UNKNOWN` or `VOID`. Used for requests on both runtimes |
| `FlowRun` | Add `key_state`: empty, `HOLDING` or `WAITING`, with a unique index on flow and correlation key where it is `HOLDING`. Add `no_return_passed` and `deadline_extended_seconds` |
| `RuntimeOutage` | New: runtime, start, end |
| `EventRejection` | Add the event id, so the repair job recognises skipped events |
| API | Add `POST runs/<id>/release-key/`, which needs `operate` and is audited |
| `EventSource` | Add `kind` (`row` or `outbox`) and a heartbeat limit |
| Activities | Add `check_wait`, which returns a cancel, a signal saved in time, a later limit or "expired" |
| Hooks | Add `OUTBOX_READER`, used by the repair job |
| Error codes | Add `KEY_BUSY`, `KEY_QUEUE_FULL`, `SUPERSEDED` |

Metrics to add: steps with an unknown outcome, runs that failed past `no_return`, age of the oldest run waiting for a key, minutes of outage, and events repaired from an outbox.

## 7. Tests that prove it

| Test | Expect |
| --- | --- |
| Roll back the host transaction after `start_run` | No order change and no run |
| Kill the consumer between the database commit and the offset commit | One run |
| Send one change twice at different offsets, using a real Debezium restart | One run |
| Delete 100 events from a test topic, then run the repair job | Exactly the missing runs start |
| Fail each step of a 5-step flow in turn, with a definite refusal | Exactly the steps before it are undone, in reverse |
| The payment service charges but never answers; or answers without the expected field | The charge is confirmed or refunded, never forgotten |
| Kill the worker after it sends a charge, then cancel the run | The charge is confirmed or refunded |
| The shipping service books but never answers, and `confirm` is down | Nothing is refunded, and a person is alerted |
| An action works but its `save` path is missing | The action's write is rolled back |
| A child fails after its own `no_return` step | The parent undoes nothing |
| `confirm` says the charge does not exist, and the undo needs its id | That undo is skipped, and the stock is still released |
| Fail a step after `no_return` | Nothing is undone, and an alert is raised |
| Start 100 runs for one key at once with `queue` | Never two at the same time; all finish in order |
| Signal and cancel a run that is waiting for its key | It does not start early; cancel ends it |
| Send one request twice at once to a `refuse` flow | Both callers get the same run |
| Finish one run while cancelling the next one waiting | No deadlock; the key passes on or is free |
| Finish a run while another start for its key is being saved | The new run is never left waiting without a holder |
| Stop Temporal at each point in the table in 5.1 | Every effect exists once; every run ends as it would without the outage |
| Approve during an outage, before the wait's deadline | The approval counts, even if Temporal returns after the deadline |
| Approve during an outage, after the wait's deadline | The timeout is taken |
| Send another signal first, then the approval, during an outage | The approval is found |
| Keep Temporal down longer than the run deadline and an open join's timeout | Runs continue; none is undone because of the outage |
| Repair an outbox after a run was approved and a newer one waits | The newer run is not approved |

## 8. Build order

| Part | Phase in the combined order | Needs Temporal |
| --- | --- | --- |
| Undo of uncertain steps, `confirm`, `no_return`, request receipts | P0, with the semantics core, on the Postgres runner | No |
| `concurrency` per record | P1 | No |
| Outbox sources, repair job, version check in the first step | P5 | No |
| `check_wait`, outage record, limited re-send | P6 | Yes |

## 9. Decisions register

| ADR | Decision | Trade-offs |
| --- | --- | --- |
| [0051](../adr/0051-consistency-from-source-change-to-run.md) | Consistency from source change to run | TO-109 to 111 |
| [0052](../adr/0052-undo-of-uncertain-steps-and-point-of-no-return.md) | Undo of uncertain steps, point of no return | TO-112 to 114 |
| [0053](../adr/0053-concurrent-runs-on-one-record.md) | Concurrent runs on one record | TO-115, 116 |
| [0054](../adr/0054-continuing-after-a-runtime-outage.md) | Continuing after a runtime outage | TO-117 to 119 |

## 10. Open questions

| # | Question | Needed for |
| --- | --- | --- |
| Q10 | Can the teams that own the first topics add an outbox table and keep its rows for the maximum event age? | P5 |
| Q11 | Which steps in the first flows cannot be undone, such as shipping or email? | P0 |

## 11. Sources

Checked 2026-12-26 through search results, not by reading each page in full: [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) (at least once after a fault; LSN to recognise duplicates), [Debezium exactly-once delivery](https://debezium.io/documentation/reference/stable/configuration/eos.html), [Temporal activity failures](https://docs.temporal.io/encyclopedia/detecting-activity-failures) (attempts can overlap), [Temporal durable execution](https://docs.temporal.io/durable-execution) (replay), [saga pattern, Azure Architecture Center](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga) (point of no return, lack of isolation), [saga pattern, microservices.io](https://microservices.io/patterns/data/saga.html). Statements about today's engine come from its code: `engine/service.py`, `engine/runner.py` and `dispatch.py`.
