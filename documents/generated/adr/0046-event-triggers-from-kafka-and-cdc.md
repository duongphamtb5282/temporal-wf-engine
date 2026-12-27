# ADR 0046: Event triggers from Kafka and CDC

**Tags:** triggers, kafka, cdc, events

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-93 to TO-96, TO-103. Builds the trigger design of ADR 0015 decision 4.

## Context

Runs start only from the HTTP API and service calls. Messages can go out to a broker through the outbox, but nothing comes in. The user wants workflows to react to existing Kafka topics, including Debezium change events. Kafka and Debezium are run by others.

## Decision

1. `rule_engine_kafka` adds a consumer process, `manage.py rule_engine_consume`. It works the same for both runtimes, because it calls the engine's service functions.
2. An `EventSource` names a topic, a format (`json`, `debezium`, `cloudevents`), the scope and a maximum event age. A shared topic resolves its scope through the `EVENT_SCOPE_RESOLVER` hook. Events with no scope are rejected.
3. A `FlowTrigger` links a source to a flow: a condition, an input mapping, and one of two effects. `START` starts a run. `SIGNAL` goes to every open run of that flow with the same `correlation_key`.
4. A trigger runs as a named application identity, never as the author. The host lists which applications each scope may use, and the submitter needs permission to act as the chosen one. Approvers of the trigger and of its flow see that identity and its permissions.
5. Delivery is at least once with safe repeats: the offset is committed after the database, and the run's idempotency key comes from the trigger and event id.
6. The event id is the message id header if present. For Debezium it is source position, table, key and operation, so a change sent again at a new offset is still recognised. `[ASSUMPTION]`: this must be confirmed against real re-sent events before it is built. Otherwise it is topic, partition and offset.
7. Debezium snapshot records and tombstones are ignored unless the trigger asks for snapshots.
8. Bad events go to `EventRejection` with position and reason, not the payload. Operators can replay a recorded position once while Kafka still holds it, whatever its age.
9. When the database is down, the consumer pauses the partition and waits. When one scope is over its limit, its events are retried for 30 seconds and then recorded for replay, so other scopes continue.
10. Loop protection: named operations and changed fields, a chain depth, a required correlation key, and limits per key per minute and per day that pause the trigger.
11. Only mapped fields are kept. A full row is never stored or logged.

## Alternatives

- **Kafka Connect HTTP sink to the API.** No consumer to write, but scope, filters, authority and pausing would live outside the engine.
- **Start Temporal workflows straight from the consumer.** Skips validation, idempotency, audit and the Postgres runtime.
- **Store every event, then match.** Simple to debug, but it copies whole rows of customer data and adds a write per event.
- **Celery with a Kafka broker.** Not a consumer of other teams' topics.

## Consequences

- Runs started by two events for the same key can overlap or finish out of order, unless the flow sets `concurrency` (ADR 0053). Flows should take an id from the event and read the current state.
- A `SIGNAL` event with no open run is recorded as unmatched. If the event can arrive before the run starts, use `START`.
- `changed` needs the previous values. In Postgres the source table must use `REPLICA IDENTITY FULL`, which its owner has to agree to.
- A slow loop through CDC is limited by the daily limit, not prevented.
- A scope that is over its limit needs an operator to replay its recorded events.
