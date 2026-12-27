# ADR 0051: Consistency from source change to run

**Tags:** cdc, kafka, consistency, outbox

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-109 to TO-111. Extends ADR 0046.

## Context

The user asks for CDC with ACID data. No transaction covers the source database, Kafka, the engine database and Temporal. ADR 0046 handles repeated events, but not changes that span several rows, events that are out of date when read, or events that never arrive.

## Decision

1. Host code that changes data in the engine's own database calls `start_run(mode="async")` inside its transaction. The run and the change commit together. The code already allows this: the insert joins the open transaction and dispatch waits for the commit.
2. An `EventSource` is of kind `outbox` or `row`. A business change that spans several rows or tables needs `outbox`. `row` is for changes that one row describes completely.
3. The event is a notice. The flow keeps the record's id and version, and its first step reads the current record from the primary database or the owner's API. An older version than the event's is a retryable failure. A condition that no longer holds ends the run with the outcome `stale`.
4. For `outbox` sources, a repair job reads recent outbox rows through the `OUTBOX_READER` hook and passes them through normal matching. It handles `START` triggers only, because an old signal could reach a newer run with the same key. Event ids that started a run, or were recorded as skipped or rejected, start nothing. A trigger only sees events newer than its own publication, so a new trigger does not start runs for old events. Repeats do not count towards loop limits.
5. Outbox rows are kept at least as long as the source's maximum event age. Row-level sources only get an alert when their heartbeat stops.

## Alternatives

- **Two-phase commit across systems.** Kafka and Temporal do not take part in it, and it holds locks while any participant is down.
- **Kafka exactly-once delivery.** It covers Kafka to Kafka. The last step into our database still needs a unique key.
- **Join row events using Debezium's transaction topic.** Works without changing the source, but the consumer must hold partial transactions in memory and wait for the end marker.

## Consequences

- Lost `SIGNAL` events are not repaired. They appear as waits that time out.
- Source teams must add an outbox table for multi-row facts. If they refuse, the flow must wait until the record is complete, which the first step can check.
- The first step adds one read to the owner of the data for each run.
- Isolation across systems is not provided. ADR 0053 limits the effects.
