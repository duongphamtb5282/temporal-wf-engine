# Rule engine: traceability across steps, scalability, database performance

Status: review and design; nothing here is built. Two benchmark files were added and are kept: `tests/bench_engine.py` and `tests/bench_volume.py` (not collected by the normal test run; start them with `pytest tests/bench_engine.py -s`). Decisions: `../adr/0022-trace-context-sweeper-claiming-and-step-commit-fusion.md`.

How to read the numbers: all measurements ran on one laptop (8 cores, Postgres 16 in Docker on port 5433, `fsync` and `synchronous_commit` on, 128 MB `shared_buffers`, Python 3.12). They show shape and ratios. They do not predict production latency. Anything marked **Estimate** is arithmetic on stated assumptions.

## 1. Traceability across steps

### 1.1 What exists

| Capability | State | Evidence |
| --- | --- | --- |
| Trace id on the run | A free text field of up to 64 characters, taken from `X-Request-ID` or a hook, else random | `models.py:161`, `views.py:110`, `service.py:245` |
| Trace id reaches actions | Yes, in `ActionContext` | `runner.py:328` |
| Trace id reaches child runs | Detached children copy it | `runner.py:382` |
| Trace id sent to HTTP services | No. Only connector default headers, the step's own headers, content type and the idempotency header are sent | `http/request_step.py:153-172`; no `traceparent` anywhere in the repository |
| Span or attempt id | None | `FlowStepRun` has no such column |
| Step start time | Not stored. `created_at` is the write time, so waits and retries cannot be placed on a timeline | `models.py:268` |
| Who caused a step | Only `next_step_key`. Forks, signals and replays are not linked to the step that caused them | `FlowStepRun`, `FlowSignal` |
| Who sent a signal | Not recorded | `FlowSignal` has name, payload, dedupe key, times |
| Which worker ran a step | Not recorded | no column |
| OpenTelemetry spans | None. Logging is a few `logger` calls without run or step ids | `runner.py:990`, `1020`, `345` |
| Find all runs of one trace | No index on `trace_id`, no API | `models.py` indexes |
| Operator actions (cancel, replay, publish, secret change) | No audit table found | not in `models.py` |

Verdict: a run can be found by id and its steps listed, but nobody can follow one business transaction through the engine and the services it calls. That is the gap.

### 1.2 Design

```mermaid
sequenceDiagram
    participant C as Caller
    participant API as Engine API (pod A)
    participant W as Worker (pod B)
    participant S as Downstream service
    participant O as Trace backend (OTel)
    C->>API: start run, traceparent: 00-T-P0-01
    API->>API: validate or create trace T; run row stores T and root span R
    API-->>O: (later) root span R closes at the terminal step
    W->>W: claim run, step s1 attempt 1, span = hash(run, step, attempt)
    W->>S: request, traceparent: 00-T-span(s1,1)-01, Idempotency-Key
    S-->>W: response, x-request-id: abc
    W->>W: commit step row with started_at, duration, downstream_ref=abc
    W-->>O: export span (parent R, trace T, attributes without values)
    Note over W,S: retry produces span(s1,2); a fork gives each branch its own parent span
```

Decisions:

1. **Accept and validate W3C `traceparent`.** The run stores a 32-hex trace id, the caller's span id as parent, and sampling flags. A missing or invalid header gets a new trace id. An `X-Request-ID` that is not 32-hex is kept as `request_ref`, not as the trace id.
2. **Span ids are derived, not stored.** `span_id = first 8 bytes of SHA-256(run id, branch index, step index, kind, attempt)`. Any pod can recompute it, the sealed audit trail needs no extra bytes, and an old execution can still be matched to a downstream log.
3. **Propagate on every outbound call.** `request` steps send `traceparent` with the attempt's span id; actions receive `trace_id` and `span_id` in the context. A connector may name a response header (for example `x-request-id`) to save as `downstream_ref` on the hot step row; it is not copied into the sealed trail, because the trace id plus span id already finds the call.
4. **Time and cause on every attempt.** Hot step rows gain `started_at` and `claimed_by` (a short worker code). A step row also records `branch_key` (exists) and, for forks, the parent branch; for compensation, the step it compensates.
5. **Link runs, signals and operators.** `parent_run` and `replay_of` exist; add `evaluation_id` (ADR 0019), `call_rule` parent, and on `FlowSignal` the sender kind and sender id (ids only, no names or emails). Operator actions go to a small append-only `FlowControlEvent` (actor kind and id, action, target, reason, trace id, time). It is low volume, so one row each is fine, and it follows the audit retention tier.
6. **OpenTelemetry through a hook.** `TRACE_EXPORTER` defaults to a no-op; when set, each finished attempt exports one span (parent is the run's root span or the branch span) and the root span is exported when the run reaches a terminal state. Attributes: flow slug and version, step key, kind, attempt, status, error code, HTTP status. Never inputs, outputs or variables. Head sampling follows the trace flags; failed attempts are always exported.
7. **Query by trace.** An index on `trace_id` (partial, non-empty) and two endpoints: `GET /runs/{id}/trace` (the run, its branches, its child runs and signals as one ordered tree) and `GET /traces/{trace_id}` (all runs sharing the trace, across flows and `call_rule`). The sealed audit table also carries the trace id, so the answer is available after the hot rows are gone.
8. **Structured logs.** Every log line from the runner carries run id, trace id, step key, attempt and `claim_epoch`.

Storage cost: `started_at` 8 bytes, `claimed_by` 2 bytes, optional `downstream_ref` of up to 64 bytes on request attempts only (hot tier, dropped with the partition); the trace id is 16 bytes in the audit row. Estimate: below 5% of the hot row size and about 16 bytes per audit record.

Tests that must fail first: a valid `traceparent` is kept and an invalid one is replaced; the request header sent downstream carries the run's trace id and the attempt's span id; two attempts of one step produce different span ids and a recomputed span id equals the one sent; a signal records its sender; `GET /traces/{id}` returns runs from two flows that share a trace; exporter calls contain no input values (assert the attribute keys); the trace id of a run is found in the sealed audit record after the hot rows are dropped.

## 2. Scalability

### 2.1 Measurements

| Measurement | Result | Reading |
| --- | --- | --- |
| Statements for one 8-step run (compute steps only, no network) | 61 statements: 10 transactions (`BEGIN`/`COMMIT`), 10 `INSERT`, 10 `UPDATE`, 9 `SAVEPOINT`/`RELEASE` pairs, 3 `SELECT` | One transaction and one `fsync` per step |
| 50-step run | 313 statements; about 6.2 per step; 791 ms | Linear in steps |
| Single worker, sync, 200 runs of 8 steps | 7.2 to 9.9 runs per second; median 87 to 128 ms, 95th percentile 183 to 205 ms | About 60 to 80 steps per second per worker in this lab |
| Time split | 98 ms wall and 28 ms Python CPU per run | About 70% is waiting on Postgres, about 30% is Python |
| Async sweep, 300 runs, 1 worker | 8.0 to 9.1 runs per second | baseline |
| Async sweep, 300 runs, 4 threads | 9.7 and 18.3 runs per second in two runs (1.2x and 2.0x) | Does not scale linearly; the run to run spread shows the lab is too noisy to separate Postgres limits from Python's single interpreter lock. Processes were not tested |
| Share of work claimed by each of 4 workers | 75 each | The conditional update does keep workers from doing the same run twice |
| `parse_definition` | 0.02 ms for 8 steps, 0.29 ms for 99 steps | Negligible next to about 12 ms per step. **This corrects the earlier review** (section 4) |

### 2.2 Findings

| # | Finding | Evidence | Severity | Fix |
| --- | --- | --- | --- | --- |
| S1 | One transaction and one `fsync` per step, even for steps with no side effect (`compute`, `decision`, `branch_end`) | 10 transactions for 8 compute steps | High | Step commit fusion: run consecutive pure steps in memory and commit once, before the next step that calls something outside the database or waits. Estimate: a flow of 8 pure steps goes from 10 commits to 2; a typical mix of calls and pure steps about halves the commits |
| S2 | A savepoint pair around every step, including pure ones | 9 `SAVEPOINT`/`RELEASE` pairs in 8 steps | Medium | Use the savepoint only for `action` steps, which need rollback of their own writes |
| S3 | The sweeper lists the first 100 due ids, then claims them one at a time; every worker lists the same ids, the order is not defined, and there is no `SKIP LOCKED` | `scheduler.py:process_due`; no `order_by` | High | One statement claims a batch: `UPDATE ... WHERE pk IN (SELECT pk ... ORDER BY resume_at FOR UPDATE SKIP LOCKED LIMIT n) RETURNING`. Fewer round trips, no duplicate listing, oldest due first |
| S4 | No limit on how many workers one slow connector can occupy | none found in `conf.py` or the runner | High at scale | Per-connector concurrency limit (bulkhead) with a lease that expires; a throttled step is re-queued with a delay, not blocked |
| S5 | No admission control: a flood of async starts creates unbounded `PENDING` rows | `start_run` has no limit | Medium | Cap pending runs per scope and per flow; refuse with 429 and a retry hint |
| S6 | The sweeper polls; a waiting run is found only on the next sweep | `process_due` | Low | Keep polling; set the interval from the shortest `resume_at`; revisit when sweep latency matters |
| S7 | Python spends 3.5 ms of CPU per step | 28 ms CPU for 8 steps | Low | Falls with S1 and S2; do not optimise before those |

### 2.3 Capacity model (Estimate)

Steps per second per worker is about 1 / (commits per step x commit latency + CPU per step). In this lab commit latency is several milliseconds with `fsync` on; cloud Postgres with network storage is usually the same order or slower. After S1 and S2 the lab figure should rise roughly in proportion to the commits saved; I did not build or measure it. A pod count follows from required steps per second divided by the measured figure per pod after S1 to S3, and a capacity test on production-like hardware must set that figure. The database primary absorbs one write per commit, so it, not the pods, is the limit; ADR 0020's Express type and fusion are what reduce it.

Scale-out limits that remain after the fixes:

| Limit | Where |
| --- | --- |
| Commits per second on the primary | every durable step; fusion and Express reduce it |
| Hot-table churn | `FlowRun` is updated every transition; lower fill factor and short retention |
| Sweeper batch claim | one statement per batch, scales with the number of pods |
| Downstream capacity | per-connector limits, S4 |
| Audit insert rate | one row per execution, by month partition |

## 3. Database performance at volume

Measured with 200,000 `FlowRun` rows: 198,000 finished and 2,000 waiting; every row has a 200-character input; one flow, one version; 10% of rows in another scope. `ANALYZE` was run.

| Measurement | Result |
| --- | --- |
| Table size | 114 MB total, of which 82 MB heap: about 570 bytes per run with indexes, with tiny JSON |
| Largest indexes | idempotency key 9.0 MB, primary key 8.4 MB, `flowrun_flow_created` 6.2 MB, `flowrun_status_resume` 1.3 MB |
| Sweeper due query | 1.8 ms; bitmap scan of the status index; the deadline condition reads all 2,000 waiting rows and discards them |
| Run list (`/runs`, newest 50 of a scope) | **383 ms**: parallel sequential scan of the whole table (60,000 rows per worker), then a sort. Joins to flow and version load wide rows (width 1,878 bytes) |
| Run list filtered by flow slug | 288 ms, same sequential scan |

| # | Finding | Evidence | Severity | Fix |
| --- | --- | --- | --- | --- |
| N1 | The run list is a full table scan; its cost grows with table size | 383 ms at 200,000 rows; the plan has no index on scope and `created_at` | **High** | Index `(scope, created_at DESC)` and `(flow, created_at DESC)` exists; use keyset paging; list with `values()` or `defer` for `definition`, `layout`, `manifest`, `input` and `vars`. Expect a few milliseconds regardless of size (Estimate; build and re-measure) |
| N2 | The deadline condition of the due query reads every waiting run | 2,000 rows removed by filter at 2,000 waiting; cost grows with the number of waiting runs, which is the long-lived population | High at scale | Partial indexes: `(resume_at) WHERE status IN (WAITING, FORKED, COMPENSATING)`, `(deadline_at) WHERE status IN (WAITING, FORKED)`, `(heartbeat_at) WHERE status IN (RUNNING, COMPENSATING) AND resume_at IS NULL`; write the sweep as four selects, each served by one index |
| N3 | No `ORDER BY` in the due selection | `scheduler.py` | Medium | `ORDER BY resume_at NULLS FIRST` inside the claim statement (S3) |
| N4 | `trace_id` has no index | `models.py:161` | Medium | Partial index where not empty (section 1) |
| N5 | A row costs about 570 bytes with indexes before real JSON; every transition updates the row | measured above | Medium | Lower `fillfactor` to about 80 so in-page updates are possible; keep `vars` small; payload cap per step from ADR 0020 |

Deferred by measurement: finding 9 of the earlier review (splitting wide rows) stays deferred; N5's fill factor change must be measured with a write-heavy benchmark before it is made.

## 4. Corrections to earlier documents

| Earlier statement | Now |
| --- | --- |
| Review finding 1 rated High: the version row is parsed on every claim | Measured 0.02 ms per 8 steps and 0.29 ms per 99 steps against about 12 ms per step. Severity is **Low**. A parsed-definition cache is still harmless, but it is not part of the first phase. The benchmark stays |
| Review finding 5: run list index missing, Medium | Measured: **High** (N1) |
| ADR 0021 decision 7: cache parsed definitions | Keep the benchmark; drop the cache from phase 0 |

## 5. Build order

| Phase | Content |
| --- | --- |
| 0a | N1, N2, N4 (indexes, keyset list, deferred columns), `fillfactor`; re-run `tests/bench_volume.py` and record the new plans |
| 0b | S1 and S2 (commit fusion, savepoint only for actions); re-run `tests/bench_engine.py` |
| 0c | S3 (batch claim with `SKIP LOCKED`, ordered); re-run the async sweep with processes, not threads |
| 1 | Trace context: traceparent in, traceparent out, derived span ids, `started_at`, `claimed_by`, trace index and endpoints |
| 2 | Operator events, signal sender, OpenTelemetry exporter hook, structured logs |
| 3 | S4 connector limits, S5 admission control |
| 4 | Earlier plan: schema corrections, library and bindings, sealed audit, Express |

Phases 0a to 0c come first because they change no behavior and the measurements above give them a before and after.

## 6. Open questions

1. Which tracing backend do hosts use (OpenTelemetry collector, vendor agent)? The exporter hook is neutral, but the default sampling rate depends on it.
2. Is a run allowed to continue when the exporter fails? Assumed yes: exporting must never fail a step.
3. What commit latency and steps per second does production need? Without those two numbers the capacity model cannot be turned into a pod count.
4. For regulated tenants, may the trace id be stored in the audit record? It identifies a request, not a person; assumed yes.

## 7. Results after the build

Same laptop, same benchmarks (`tests/bench_engine.py`, `tests/bench_volume.py`), same 200,000-run table. Single runs; the lab is noisy, so read the ratios, not the digits.

| Measurement | Before | After |
| --- | --- | --- |
| Statements for an 8-step pure run | 61 (10 commits, 9 savepoint pairs) | 13 (2 commits, no savepoints) |
| Statements for a 50-step pure run | 313 | 13 |
| Run list, newest 50 of a scope, 200,000 rows | 383 ms, sequential scan | 0.24 ms, index scan on `(scope, created_at DESC)` |
| Run list filtered by flow | 288 ms | 0.15 ms |
| Sweeper due query, 2,000 waiting runs | 1.8 ms | 0.48 ms |
| Async sweep, 300 runs, 1 worker | 8.0 to 9.1 runs per second | 24.0 |
| Async sweep, 300 runs, 4 threads | 9.7 and 18.3 | 57.8 (75 runs per worker) |
| Table size at 200,000 runs | 114 MB | 123 MB (five more partial indexes, two fewer) |

Not shown by these numbers: the effect on a flow made mostly of calls and waits, where fusion saves less; Python's single interpreter lock for threads (the sweep used threads again, not processes); production commit latency.

Behaviour changes to know about: parallel branches now record their declaration order in `item_index`, and workers claim due work oldest first (branches by step, index and key). A `traceparent` or `tracestate` header in a step is rejected at publish. The `X-Request-ID` header is kept as `request_ref`; the trace id is a 32-hex value taken from `traceparent`, else created.
