# Remaining reliability and scalability work

Status: review after ADR 0022 and ADR 0023. Mode: Fast path. Nothing below is a commitment to build next.

Fire-and-forget is a `publish` step plus the transactional outbox (ADR 0023). Detached request/action steps are a child run, not a broker message.

## Already built

| Area | What | Where |
| --- | --- | --- |
| Trace | W3C `traceparent` in and out; derived span ids; root run span; `TRACE_EXPORTER` | ADR 0022 |
| Commits | Fusion of consecutive pure steps | runner |
| Claiming | `FOR UPDATE SKIP LOCKED`, due-work partial indexes, keyset paging | sweeper, models |
| Admission | Per-scope pending-run cap, HTTP 429 + `Retry-After` | service, views |
| Cancel | `cancel_requested`, `RUN_CANCELLED` + compensation, `FlowControlEvent` | service, runner |
| Fire-and-forget | `publish` step, `FlowOutbox`, relay, `message-id`, DEAD + requeue | ADR 0023 |
| Designer | CDK drag-and-drop tree (palette → list / Then / Otherwise / lane) | xiot-nx-front |

## Do next when the pain appears

Ordered by how much reliability or scale they buy versus how much design they still need.

### 1. Retry a failed run from the failed step

A failed run today is terminal. Recovery is a new run. Replay from `failed_step` (same input, same version, new attempt) is what operators expect after a downstream 5xx. Needs: a new run row or a reset of the failed step, compensation rules for steps that already had an external effect, and an operate API. Not started.

### 2. Connector concurrency lease

ADR 0022 decision 7. Without a cap, every pod can stampede one connector. A row-based lease in Postgres (token, expiry, `SKIP LOCKED`) survives a killed pod; it adds a write per outbound call. Redis would be another source of truth. Needs its own ADR before code.

### 3. Outbox operations at scale

`purge_sent` exists but is not scheduled. Dead letters are listed per scope without a `(scope, status, created_at)` index. Per-key ordering is not guaranteed. A host must provide `MESSAGE_PUBLISHER` (Kafka produce with the `message-id` header) or rows stay PENDING.

### 4. Structured logs

Spans go to `TRACE_EXPORTER`. Logs are still free text. Bind `trace_id`, `run_id`, `step`, `scope` on every log line so a pod log and a trace backend join. Low risk, no schema change.

### 5. Sealed audit and ADR 0020 leftovers

Sealed audit record, Express type, UUIDv7 keys, check constraints, immutability trigger, `defs`, list conditions, decision trace, outcome messages, published JSON schema. Correctness and compliance, not throughput.

### 6. Free-form designer canvas

CDK lists match the structured compiler. If authors later need arbitrary edges, pick **Foblex Flow** (`@foblex/flow`, Angular-native, palette, undo, a11y) or **ngx-vflow** (nodes/edges arrays) or **ng-diagram**. Do not use native HTML5 drag-and-drop: no auto-scroll, no touch, a re-render on every `dragover`. CDK is not faster than native; it is pointer-based and writes the model once per drop.

## Do not do

- In-process caches or module globals as source of truth (many pods).
- Calling Kafka inside the step transaction.
- Unbounded `while True` / `sleep` on a worker slot.
- Bare `.delay()` inside an open transaction (use `on_commit` / the sweeper).
- Treating `detach` on request/action as the fire-and-forget path. That is a child run.
