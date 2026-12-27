# ADR 0041: Run state by query, history by sealed trail

**Tags:** runtime, storage, retention, scalability

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-76, TO-77, TO-84. Depends on ADR 0020 decision 2, which is not built yet. Proposes changes to ADR 0020 decision 2 (hot rows kept for the longest deadline plus 5 days) and Saleor ADR-0028 (30-day run retention).

## Context

At 50 million runs a month, one row per step would be about 400 million rows a month in the host's primary. ADR 0020 measured 2,086 bytes a run for step rows and 249 bytes for a packed trail.

## Decision

1. On Temporal, no step row is written. While a run is open, its step state comes from the workflow query `run_state`.
2. When a run ends, `finalize_run` writes the terminal `FlowRun` fields and one sealed `FlowAudit` record in one transaction, and deletes the run's receipts. It then calls `EVENT_SINK` and exports the spans.
3. `FlowAudit` is partitioned by month and dropped by partition.
4. Closed `FlowRun` rows are kept 7 days and deleted in batches. Runs in `COMPENSATION_FAILED` or `RUNTIME_LOST`, and runs with `PENDING` or `DEAD` outbox messages, are kept up to 90 days, because deleting a run also deletes its messages.
5. For each attempt the trail keeps step, branch, kind, attempt, status, error code, HTTP status, retry delay, edge taken, start and duration. It also keeps control events with actor and reason, and signal names with received and consumed times. It holds no input, variables or payloads.
6. Idempotency keys therefore last 7 days for flows on Temporal. This is part of the API contract.
7. Temporal keeps closed histories for 3 days, for operators only. Product code never reads Temporal history or visibility.
8. History is bounded by count and by size: payloads up to 256 KB, run state up to 1 MB, 20 MB inside one fork, continue-as-new after 3,000 events when nothing is in flight, and a check on activities inside one fork.

## Alternatives

- **Keep step rows.** Simple to query, but it moves the bottleneck back to the primary.
- **Read Temporal history from the UI.** Ties the product to Temporal's retention, access rules and format.
- **Partition `FlowRun`.** Signals, control events and the outbox reference it, and its idempotency constraint is not on the partition key.

## Consequences

- The trail holds more than the 249 bytes ADR 0020 measured. Measured in P0 (T16, 2026-12-26) on the reference flow of 8 steps, copied 100,000 times: 424 bytes a run on disk (373 table, 51 index). One row is 358 bytes, of which 178 are the trail. `tests/test_audit_trail.py` fails above 358 bytes plus 20%.
- `FlowAudit` is a prerequisite and comes first in the plan.
- Live step detail is unavailable while no worker is running. The API then returns the run row with `live: false`.
- Saleor ADR-0028 keeps finished runs 30 days. Saleor must accept 7 days for flows on Temporal, or keep 30 days and carry about 50 million rows.
