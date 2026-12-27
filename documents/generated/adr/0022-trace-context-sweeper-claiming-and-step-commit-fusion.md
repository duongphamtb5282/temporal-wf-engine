# Trace context, batch claiming and step commit fusion

**Tags:** traceability, scalability, performance, database

Status: Partly built (see Implementation status). Mode: Fast path. Refines ADR 0020 (hot step rows and the audit trail). Nothing is built. Evidence: `../architecture/rule-engine-scalability-traceability-and-db-performance.md`; benchmarks in `tests/bench_engine.py` and `tests/bench_volume.py`.

You asked for traceability across steps, scalability, and a database and performance review. Measured on Postgres 16: an 8-step run takes 10 commits and 61 statements; the run list does a full table scan (383 ms at 200,000 runs); four workers did not scale linearly; no trace context leaves the engine.

## Decision

1. **W3C trace context in and out.** Accept `traceparent` at start; send it on every outbound request with a span id derived from the run, step, branch and attempt; give actions the same ids. The span id is computed, not stored.
2. **Follow one transaction.** Hot step rows gain `started_at`, `claimed_by` and, for requests, an optional `downstream_ref`. Signals record their sender id. Operator actions go to an append-only `FlowControlEvent`. `trace_id` gets a partial index and two endpoints (`/runs/{id}/trace`, `/traces/{trace_id}`); the sealed audit record carries the trace id.
3. **OpenTelemetry through a hook** that is a no-op by default, exports one span per finished attempt, never exports values, and can never fail a step.
4. **Commit fusion.** Consecutive steps with no external effect (`compute`, `decision`, `branch_end`) run in memory and commit once, before the next effectful step or wait. Savepoints are used only for `action` steps.
5. **Batch claiming.** The sweeper claims due work with one statement using `FOR UPDATE SKIP LOCKED`, oldest due first.
6. **Due-work indexes.** Partial indexes on `resume_at`, `deadline_at` and `heartbeat_at` by status; the sweep becomes four index-served selects. The run list gets `(scope, created_at DESC)`, keyset paging and deferred wide columns.
7. **Protect shared resources.** A per-connector concurrency limit and a per-scope cap on pending runs.
8. **Order of work.** Indexes first, then fusion, then batch claiming, each followed by re-running the benchmarks, then trace context.

## Alternatives

Store a span id on every step row: simpler to read, 8 bytes more per attempt in the hot tier and impossible to add to the packed audit trail without a size increase.

Keep a commit per step and add more workers: no code change; the primary's commit rate becomes the limit sooner and the cost is paid on every step including pure ones.

Move pure steps into a single "script" step: fewer commits and an author-facing change; fusion gives the same saving without altering definitions.

Use a message broker for due work instead of the sweeper: lower wake-up latency; another system to run and a second source of truth for what is due.

## Consequences

A crash in the middle of a fused group replays the group from its start; this is safe because the steps have no external effect, but the trail shows one attempt, not several.

Step rows written by fused steps appear together at the commit; a reader sees steps in groups.

Four partial indexes and two keyset indexes add write cost on every status change; the benchmark must show the net result is lower, since fewer commits are paid for it.

`traceparent` sent to downstream services reveals the engine's trace id; it carries no business data.

## Implementation status

Built and tested (Postgres): decisions 1 to 6, and from decision 7 the cap on pending runs. The Workflows Runs page in the console shows the trace, span ids, step start offsets, signals, child runs and runs in the same trace.

Added after the first build:
- **Root span.** The exporter also gets one span per run (`kind` is `RUN`, `step` is empty) when the run ends, in any terminal status. Step spans now have the run span as their parent; the run span has the caller's span as its parent.
- **Admission control.** `RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE` (default 10,000, 0 turns it off). An asynchronous start is refused with `Overloaded` (HTTP 429, `Retry-After` from `RULE_ENGINE_RETRY_AFTER_SECONDS`) when the scope already has that many PENDING runs. Synchronous runs are not limited. The count stops at the limit and is served by the new partial index `flowrun_scope_pending`. Concurrent starts can overshoot slightly; this protects the database, it is not a quota.
- **Cancel and operator audit.** `service.cancel_run`, `POST /runs/<id>/cancel/`, permission `RULE_ENGINE_OPERATE_PERMISSION`. It sets `FlowRun.cancel_requested`, wakes a pending, waiting or forked run, and records an append-only `FlowControlEvent` (actor reference, reason, status before, trace id). The next worker to claim the run fails it with `RUN_CANCELLED`, which cancels its branches and runs compensations. A step already in flight finishes first. The trace endpoint and the console show the operator actions and have a Cancel button.

Publish / outbox / designer: see ADR 0023.

Not built, with the reason:
- Connector concurrency limit: it needs a lease with an expiry that survives a killed pod, and the library has no shared store besides Postgres; a row-based lease would add a write per outbound call. It needs its own design.
- `downstream_ref`: the span id sent in `traceparent` already finds the call.
- Structured log fields.
- Sealed audit record, Express type, UUIDv7 keys, check constraints and immutability trigger, `defs`, list conditions, decision trace, outcome messages and published JSON schema (ADRs 0020 and 0021).
- Retry of a failed run from its failed step.

A longer remaining-work list is in `../architecture/remaining-reliability-and-scalability.md`.

Measured effect: see section 7 of `../architecture/rule-engine-scalability-traceability-and-db-performance.md`.
