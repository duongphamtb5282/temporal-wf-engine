# ADR 0040: Durable handoff and action receipts

**Tags:** runtime, resilience, idempotency, retries

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-73 to TO-75, TO-85.

## Context

Postgres and Temporal cannot share a transaction. A run can be saved and never started, and an activity can commit its effect and crash before Temporal hears about it. The Postgres runner avoids the second problem by saving the step and the action's effect in one transaction. Authors rely on that.

## Decision

1. The API writes `FlowRun`, `FlowSignal` or `FlowControlEvent` first and calls Temporal after commit. A sweeper re-sends whatever is not acknowledged.
2. The workflow id is `run:{run id}`, so repeated starts reach the same workflow. `begin_run` records the workflow's first execution id in `runtime_run_id`, so its own retry succeeds and any other workflow stops.
3. Signals use signal-with-start and carry the row id. The workflow ignores ids it has seen. Cancel is also a signal, so compensation still runs. Cancel and the deadline interrupt waits at once, but a started activity is always awaited.
4. `run_action`, `queue_message`, `spawn_child` and undo actions insert a `StepReceipt` in the same transaction as the effect, unique on run, branch, step, kind and business attempt, with the saved values. If the receipt already exists, the activity returns it and does nothing else.
5. The same transaction locks the run `FOR SHARE` and checks that it is not terminal. `finalize_run` takes `FOR UPDATE`. A key-share lock would not work, because Postgres lets a status update pass it.
6. The workflow owns business retries and waits with durable timers. Temporal's own retries cover only infrastructure: without limit while the database is unavailable, and 6 attempts for a lost worker or timeout. Then `resolve_step` returns the receipt, or inserts a void receipt and fails the step with `RUN_ABANDONED`. A late attempt meets the void receipt and rolls back.
7. *(Replaced by ADR 0054, decision 1: the request is recorded before it is sent.)* A request that is not marked `idempotent` and does not use GET, HEAD, OPTIONS, PUT or DELETE is never sent again after an infrastructure failure. If the outcome is unknown, the step fails with `REQUEST_OUTCOME_UNKNOWN`, which `on_error` can route.
8. `finalize_run` retries until it succeeds. A reconciler marks a run `RUNTIME_LOST` when its row is open and the workflow is missing or closed. An operator decides whether to start it again.

## Alternatives

- **Start in Temporal first.** Faster by one insert, but an outage would refuse all starts.
- **Require idempotent actions.** Every existing action would need review, and a mistake would be silent.
- **Send non-idempotent requests again after a crash.** This is what the Postgres runner does today after a stale claim. It risks duplicate orders and payments.

## Consequences

- During a Temporal outage, new runs queue in Postgres and callers still get 202. Open runs pause and continue afterwards.
- Actions must keep their effects in the host database. An action that calls an external system is not covered and should be a request step.
- Point 7 differs from the Postgres runner. Changing that runner to match is a separate decision.
- `EVENT_SINK` can receive an event more than once, so hosts must accept repeats.
