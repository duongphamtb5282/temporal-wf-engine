# Publish step, transactional outbox, and the flow designer

**Tags:** reliability, scalability, fire-and-forget, designer

Status: Built (see Implementation status). Mode: Fast path. Refines ADR 0014 (outbound calls) and ADR 0022 (sweeper). Evidence: `tests/test_outbox.py`, `tests/test_operations.py`.

Fire-and-forget work is a broker message (Kafka or the host's equivalent), not a detached HTTP call. Detached request/action steps start a child run; they still hold a worker until that call is queued. A publish step must not talk to the broker inside the step transaction.

## Decision

1. **`publish` step.** `topic` is allowlisted (`RULE_ENGINE_PUBLISH_TOPICS`). `key`, `payload` and `headers` are expressions. The step writes a `FlowOutbox` row in the same transaction that marks the step succeeded, then continues. No broker call happens there.
2. **Transactional outbox relay.** The sweeper (`process_due`) also claims due outbox rows with `FOR UPDATE SKIP LOCKED` and a lease, then calls `RULE_ENGINE_MESSAGE_PUBLISHER` outside any lock. Delivery is at least once. The row id is sent as `message-id` so consumers can drop duplicates. Per-key order is not guaranteed across relays.
3. **Backoff then DEAD.** Retryable `DeliveryError`s back off (`min(2**attempts, OUTBOX_MAX_RETRY_DELAY_SECONDS)`). Non-retryable errors, and rows that hit `OUTBOX_MAX_ATTEMPTS`, become DEAD. Operators requeue dead rows (`POST /outbox/<id>/requeue/`). Sent rows can be purged in bounded batches.
4. **Trace headers on every message.** The relay does not add them; the step does: `traceparent`, `x-flow`, `x-run-id`, `x-step`.
5. **Designer stays a structured tree, not a free graph.** The Angular console uses `@angular/cdk/drag-drop` so authors drag blocks into a list, Then/Otherwise, or a parallel lane. The compiler still emits the engine step graph. A free-form node canvas (Foblex Flow / ngx-vflow / ng-diagram) is a later option if authors need arbitrary edges.

## Alternatives

Call Kafka from the step: the step can succeed and the produce can fail, or the produce can succeed and the step roll back. The outbox exists so those two writes commit together.

Use detached HTTP as fire-and-forget: that is a child run, not a message. It still needs a worker slot for the HTTP call and does not give consumers a topic, a key or a `message-id`.

Use native HTML5 drag-and-drop in the designer: no extra dependency; worse preview, no auto-scroll, no touch, and a re-render on every `dragover`. CDK is pointer-based and updates the model once per drop. CDK is not inherently cheaper than native; the gain is interaction quality and one write per drop.

Use Foblex Flow now: the right library for a free-form canvas. The product model is structured programming (blocks compile to a graph). CDK lists match that model. Nested CDK lists need an enter predicate (the smallest list under the pointer) because CDK still treats a parent list as a hit when the pointer is over a child.

## Consequences

A host that does not set `MESSAGE_PUBLISHER` queues messages and never sends them. That is visible as PENDING rows, not as a silent no-op at publish time.

At-least-once means a consumer must be idempotent on `message-id`. A crash after produce and before `SENT` redelivers.

Authors pick topics from the catalog. An unpublished topic is a validation error, not a runtime surprise.

## Implementation status

Built and tested (Postgres): decisions 1–4, catalog `topics`, run-trace `outbox`, `GET /outbox/?status=`, `POST /outbox/<id>/requeue/`, designer Publish block, CDK lists with an innermost-list enter predicate.

Not built, with the reason:

- Kafka (or other) publisher hook in a host project: the library only defines the callable.
- Per-key ordering across relays: needs a sticky partition or a single-relay-per-key lease.
- Scheduled purge of SENT rows: `purge_sent` exists; nothing cron-calls it.
- Scope-wide outbox index `(scope, status, created_at)`: the list is a short filter; add the index when dead letters grow.
- Free-form canvas: not required for the structured designer.
