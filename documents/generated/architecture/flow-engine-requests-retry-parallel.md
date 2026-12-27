# Flow engine — configurable requests, retries, fork and join

Status: Proposed. Mode: Fast path. Extends `flow-engine.md`. Decisions: `docs/adr/0014-flow-engine-requests-retries-and-parallel-branches.md`. Trade-offs: TO-10 to TO-16 in `documents/generated/trade-offs/flow-engine-trade-offs.md`.

## 0. Business value

- One generic engine calls any REST or GraphQL service. The call (method, path, payload, response mapping) is configuration, not code.
- A flaky or rate-limited upstream does not fail the whole flow. The retry policy is configurable per step, and the upstream can steer it.
- Independent calls run side by side and join, so a flow that needs a customer record and a stock level takes as long as the slower one.

## 1. What changes from the first design

| Topic | Before | Now |
| --- | --- | --- |
| Calling a service | Registered in-process actions; connectors deferred | Adds a `request` step for REST and GraphQL. Actions stay for in-process Saleor logic |
| URL, method, payload | Not configurable | Configured on the step, under a connector's base URL |
| Retry | Sync had none; async was a sketch | A retry policy on every `request` step, including delays the API itself supplies |
| Parallelism | None | `parallel` step with named branches and a join policy |
| Loops | Not allowed | Still not allowed. Polling is a retry (section 3.3) |

## 2. Request step

A request step is `kind: "rest"` or `kind: "graphql"`. The connector supplies the host and credentials. The step supplies everything else.

### 2.1 Connector

Admin-managed, per site, referenced by name.

| Field | Meaning |
| --- | --- |
| `site` FK, `name` | Unique `(site, name)` |
| `base_url` | `https` only in production. Validated on save |
| `allowed_methods` | For example `["GET", "POST"]` |
| `allowed_path_prefixes` | For example `["/customers", "/graphql"]` |
| `auth_profiles` | Named profiles chosen by a step with `auth`. Types, secrets, and rules are in `flow-engine-auth.md`. Secrets are named, never inlined |
| `default_headers` | Non-secret headers only |
| `max_timeout_seconds`, `max_response_bytes` | Hard caps over whatever a step asks for |
| `idempotency_header` | Header name for the per-step key, default `Idempotency-Key`; empty turns it off |
| `enabled` | Disabling stops new calls and fails running steps with `CONNECTOR_DISABLED` |

### 2.2 REST step

```json
"get_customer": {
  "type": "request",
  "connector": "crm",
  "kind": "rest",
  "method": "GET",
  "path": "/customers/{customer_id}",
  "path_params": {"customer_id": "$.input.customer_id"},
  "query": {"include": "tier"},
  "headers": {"Accept-Language": "en"},
  "body": null,
  "timeout_seconds": 5,
  "expect": {"status": [200]},
  "save": {"tier": "$.response.body.tier"},
  "retry": {"max_attempts": 4},
  "next": "customer_done",
  "on_error": "end_failed"
}
```

- `path` takes `{name}` placeholders filled from `path_params`. Each value is URL-encoded as one path segment, so a value cannot add segments or `..`.
- `query` and `body` are JSON. A string that is exactly a `$.` path is replaced by the value and keeps its type (number, boolean, object). Other strings are sent as written.
- `auth` names an auth profile on the connector. `headers` may not set `Authorization`, `Proxy-Authorization`, `Host`, `Cookie`, `Content-Length`, `Transfer-Encoding`, or a header the selected profile uses.
- `expect.status` lists success codes. The default is every 2xx.
- The response is exposed as `$.response.status`, `$.response.headers` (lower-case names) and `$.response.body`. The body must be JSON (`Content-Type` checked) and is capped by `max_response_bytes`. Anything else is a terminal `INVALID_RESPONSE`.
- `save` maps a variable to a path into the response.

### 2.3 GraphQL step

```json
"get_stock": {
  "type": "request",
  "connector": "wms",
  "kind": "graphql",
  "path": "/graphql/",
  "document": "query Stock($sku: String!) { stock(sku: $sku) { available } }",
  "operation_name": "Stock",
  "variables": {"sku": "$.input.sku"},
  "graphql_errors": "fail",
  "save": {"available": "$.response.body.data.stock.available"},
  "retry": {"max_attempts": 3, "retry_on": {"graphql_codes": ["RATE_LIMITED"]}},
  "next": "stock_done"
}
```

- Sent as `POST` with `{"query", "variables", "operationName"}`. `method` and `body` are not allowed on this kind.
- GraphQL answers HTTP 200 with an `errors` array. `graphql_errors` decides what that means: `fail` (default, any error fails the attempt), `partial` (fail only if `data` is null), `ignore`.
- `retry_on.graphql_codes` matches `errors[].extensions.code`.
- Flows call Saleor's own data through actions, not through an HTTP loop back to the same API.

### 2.4 Safety of outbound calls

- All calls use `saleor.core.http_client.HTTPClient` (private-IP filter, no redirects, default timeout) with an explicit per-attempt timeout of `min(step, connector cap, remaining run time)`.
- Method, path prefix, and host are checked against the connector on every call, not only at publish time.
- The flow definition contains no host, no credential, and no `Authorization` header.
- Status is checked before the body is read. Bodies are read with a size cap.
- Request and response bodies are not stored. Only status code, duration, attempt, and chosen delay are recorded.
- Connector settings are not versioned with the flow. A credential or URL change takes effect for the next attempt of already-published flows. This is intended, so a rotated secret does not need a republish.

## 3. Retry

### 3.1 Policy

Every `request` step may carry:

```json
"retry": {
  "max_attempts": 5,
  "backoff": "exponential",
  "initial_delay_seconds": 2,
  "factor": 2.0,
  "max_delay_seconds": 60,
  "jitter": 0.2,
  "retry_on": {
    "status": [429, 502, 503, 504],
    "network_errors": true,
    "timeouts": true,
    "graphql_codes": []
  },
  "retry_when": {"all": [{"ref": "$.response.body.status", "op": "eq", "value": "PENDING"}]},
  "respect_retry_after": true,
  "delay_from": ["header:retry-after", "$.response.body.retry_after_seconds"]
}
```

| Parameter | Meaning | Default |
| --- | --- | --- |
| `max_attempts` | Total tries including the first. `1` means no retry | `1` |
| `backoff` | `fixed` or `exponential` | `exponential` |
| `initial_delay_seconds`, `factor`, `max_delay_seconds` | Delay before try *n* is `min(max, initial × factor^(n-2))` for exponential | 1, 2.0, 60 |
| `jitter` | Random spread, ±fraction of the delay, so retries do not synchronize | `0.2` |
| `retry_on` | Which failures are retryable | `status: [429, 502, 503, 504]`, network errors and timeouts on |
| `retry_when` | A condition on a response that counted as success. If it matches, retry. This is how a flow polls an async job | none |
| `respect_retry_after` | Use the `Retry-After` header (seconds or HTTP date) | `true` |
| `delay_from` | Ordered places where the API may give a delay: `header:<name>` or a `$.response…` path. First usable value wins | `["header:retry-after"]` |

Platform caps override the flow: `FLOW_MAX_ATTEMPTS` (default 10), `FLOW_MAX_RETRY_DELAY_SECONDS` (default 3600).

### 3.2 Decision per attempt

```mermaid
flowchart TD
  A[Attempt finished] --> B{Success status and<br/>no retry_when match?}
  B -- yes --> S[Save outputs, go to next]
  B -- no --> C{Failure retryable<br/>per retry_on or retry_when?}
  C -- no --> T[Terminal error]
  C -- yes --> D{Attempts left?}
  D -- no --> T
  D -- yes --> E{API gave a delay?}
  E -- yes --> F{Delay above max_delay?}
  F -- yes --> T
  F -- no --> G[Wait = API delay]
  E -- no --> H[Wait = backoff with jitter]
  G --> W[Set WAITING, resume_at]
  H --> W
  T --> R{on_error set?}
  R -- yes --> X[Go to on_error step]
  R -- no --> Y[Run FAILED]
```

- An API delay that exceeds `max_delay_seconds` is not clamped, because retrying earlier than the server asked would be wrong. The step fails with `RETRY_DELAY_EXCEEDS_LIMIT`.
- Terminal means: 4xx other than listed (including 400, 401, 403, 404, 422), invalid response, a bad definition, or a disabled connector. These are never retried.

### 3.3 Polling

Polling is a retry whose trigger is the response body. The step calls a job-status endpoint and sets `retry_when` to "still pending", `delay_from` to the body's suggested delay, and `max_attempts` to the polling budget. The flow stays acyclic and the loop is bounded by `max_attempts`. If attempts run out while the condition still matches, the step fails with `RETRY_EXHAUSTED`.

### 3.4 Safe retries

- The engine sends `Idempotency-Key: <run pk>:<step key>` on every attempt, so a server that supports it deduplicates.
- A step with a non-idempotent method (`POST`, `PATCH`, `DELETE` without a declared guarantee) may only retry on `429` and on failures where the request was not sent (connection refused, DNS failure). Retrying on `5xx` or timeouts needs `"idempotent": true` on the step. Publishing rejects any other combination.
- Every attempt is its own `FlowStepRun` row, so the history shows each try, its status code, and the chosen delay.

### 3.5 How a wait works

No worker sleeps.

1. The attempt fails with a retryable result. In one short transaction the engine writes the attempt row, sets the run (or branch) to `WAITING`, and sets `resume_at` and `step_attempt`.
2. After commit it sends `resume_flow(run_pk)` with `countdown = min(delay, 900)` on the `flows` queue. 900 seconds is the SQS delay limit. [ASSUMPTION] the broker may be SQS.
3. The task claims the run with `UPDATE … SET status='RUNNING' WHERE pk=%s AND status='WAITING' AND resume_at <= now()`. A redelivered or early task finds nothing to claim and exits.
4. The database is the source of truth. A sweeper runs every minute, finds `WAITING` rows with `resume_at` in the past, and queues them. This covers delays over 900 seconds, lost messages, and pods killed after commit.

## 4. Parallel: fork and join

### 4.1 Definition

```json
"enrich": {
  "type": "parallel",
  "branches": {
    "customer": {"start": "get_customer"},
    "stock": {"start": "get_stock"}
  },
  "join": {"policy": "all", "timeout_seconds": 60},
  "next": "decide",
  "on_error": "end_failed"
},
"customer_done": {"type": "branch_end"},
"stock_done": {"type": "branch_end"}
```

- A branch is a chain of steps from its `start` to a `branch_end`. Branches may contain `request`, `action`, `decision`, and `compute` steps.
- Join policies: `all` (every branch succeeds), `any` (first success), `quorum` (needs `min_success` successes).
- The join is decided as soon as the result is certain: `all` fails on the first failed branch; `any` fails when every branch has failed; `quorum` fails when too many have failed to reach `min_success`.
- On a failed join the step follows `on_error`, or the run fails with `JOIN_FAILED`.
- `timeout_seconds` is the longest the join waits. On timeout the join is decided by what finished (`quorum` met means success), otherwise it fails with `JOIN_TIMEOUT`.

### 4.2 Data between branches

- Each branch reads `$.input` and a snapshot of `$.vars` taken at the fork. It cannot see what a sibling writes.
- A branch writes only to its own variables. There are no write races.
- At the join, each succeeded branch's variables are merged under `vars.<parallel step key>.<branch name>`. In the example, the stock level is `$.vars.enrich.stock.available`.
- A failed or cancelled branch contributes `{"_error": "<code>"}` when a `quorum` or `any` join still succeeds.

### 4.3 Runtime

```mermaid
sequenceDiagram
  participant W1 as Worker (run)
  participant D as Postgres
  participant Q as Celery flows queue
  participant B1 as Worker (branch customer)
  participant B2 as Worker (branch stock)
  W1->>D: one transaction: insert branch rows, run FORKED, join_state OPEN, join_deadline
  W1->>Q: on_commit, one task per branch
  par branch customer
    Q->>B1: execute_flow_branch
    B1->>B1: steps, retries as WAITING on the branch row
    B1->>D: finish_branch (lock run row, short)
  and branch stock
    Q->>B2: execute_flow_branch
    B2->>B2: steps, retries as WAITING on the branch row
    B2->>D: finish_branch (lock run row, short)
  end
  D->>D: join decided? conditional UPDATE join_state OPEN to CLOSED
  D->>Q: on_commit, continue_flow(run)
  Q->>W1: continue at the step after the parallel step
```

- **Fork.** One short transaction creates all branch rows with `bulk_create`, sets the run to `FORKED`, `join_state = OPEN`, and `join_deadline`. After commit, one task per branch is queued.
- **Branch.** A branch runs like the main path, but writes to its own `FlowBranchRun` row. Its retries use the same `WAITING` and `resume_at` mechanism.
- **Finish and join.** When a branch ends or fails, `finish_branch` runs one short transaction: lock the run row with `select_for_update` (through `saleor/flows/lock_objects.py`), set this branch's final status, read the branch statuses (at most 10 rows), and evaluate the policy.
- **Exactly-once continuation.** When the policy is decided, `UPDATE … SET join_state='CLOSED' WHERE pk=%s AND join_state='OPEN'` decides who continues. One caller sees one row updated and queues `continue_flow` with `on_commit`. Any other caller sees zero rows and stops.
- **Cancel.** When the join closes early (`any`, a failed `all`), the remaining branches are set to `CANCELLED`. Branches check this before each step and stop. A call already in flight finishes and its result is discarded.
- **Timeout.** The sweeper closes joins whose `join_deadline` has passed, using the same conditional update.
- **Limits.** `max_branches` per parallel step (default 5, cap 10). Nested `parallel` is not allowed. Branches cannot jump to steps outside their chain.

### 4.4 Bounds

The graph is acyclic, so a run ends. Publish computes the worst-case number of steps (the sum over branches and the longest path) and requires it to be at most `limits.max_steps`. Retries are attempts of one step, not extra steps, and are bounded by `max_attempts`. The worst-case run time is bounded by the sum of the longest path's `max_attempts × max_delay_seconds` and is shown to the author at publish time.

## 5. Data model changes

| Model | Change |
| --- | --- |
| `FlowRun` | `status` adds `WAITING`, `FORKED`. New: `resume_at` null, `step_attempt` default 1, `join_state` (`NONE`, `OPEN`, `CLOSED`), `join_deadline` null. Index `(status, resume_at)` for the sweeper |
| `FlowBranchRun` | `run` FK, `parallel_step_key`, `branch_key`, `status` (`PENDING`, `RUNNING`, `WAITING`, `SUCCEEDED`, `FAILED`, `CANCELLED`), `current_step`, `step_attempt`, `resume_at` null, `vars` JSONB, `error_code`, `heartbeat_at`. Unique `(run, parallel_step_key, branch_key)`. Index `(status, resume_at)` |
| `FlowStepRun` | New: `branch_key` (empty string for the main path), `http_status` null, `retry_delay_ms` null. Unique `(run, branch_key, step_key, attempt)` |
| `FlowConnector` | Fields in section 2.1. Unique `(site, name)` |
| `FlowVersion` | New: `requires_async` boolean, computed at publish |

These are new tables or small additions to new tables, so indexes are created with the table. If a later migration adds an index to an already-large `FlowStepRun`, the concurrent-index rule applies.

## 6. Publish-time validation added

- Each `request` step: connector exists on the site; method and path prefix allowed by the connector; REST has no `document`; GraphQL has no `method` or `body`; `path_params` cover every `{name}`; no forbidden headers; every `save` path starts with `$.response`.
- Retry: `max_attempts` within the platform cap; delays within the cap; non-idempotent method rule (section 3.4); `retry_when` is a valid condition; `delay_from` entries are well-formed.
- Parallel: at least two branches, at most `max_branches`; each branch ends at a `branch_end`; branches are disjoint and do not leave their chain; no nested `parallel`; `quorum` has `min_success` between 1 and the number of branches; the worst-case step count fits `max_steps`.
- `requires_async` is set when any step has `max_attempts > 1` or the flow contains `parallel`.

## 7. Client view

Nothing new for the caller beyond section 3.5 of `flow-engine.md`. A flow that `requires_async` rejects `mode: SYNC` with `INVALID_INPUT`, "Flow requires async mode." The client sends `mode: ASYNC`, gets a `PENDING` run, and polls `flowRun(id)` or listens for `FLOW_RUN_COMPLETED`. `flowRun` also returns the step list with attempts, status codes and delays so a client can show progress.

## 8. Security

| Boundary | Threat | Control |
| --- | --- | --- |
| Flow author sets a URL | SSRF, internal scanning | No host in flows. Host fixed by the connector. Private-IP filter. No redirects. Prefix and method allowlist per call |
| Flow author sets headers | Credential theft, request smuggling | Forbidden header list. Secrets only through `secret_ref` |
| Placeholder values | Path traversal, injection | Each value encoded as one path segment. JSON bodies are built as structures, never by string concatenation |
| Upstream response | Huge body, hostile content, retry abuse | Size cap, status checked first, JSON only, delay above the cap is terminal |
| Upstream asks for long delays | Parking runs forever | `max_delay_seconds` and `FLOW_MAX_RETRY_DELAY_SECONDS` |
| Retry of a write | Duplicate side effects | Idempotency key on every attempt; non-idempotent retry rules |
| Fan-out | Queue flood | `max_branches` cap, dedicated `flows` queue, per-run limits |

## 9. Scalability and operations

- A waiting run or branch holds no worker. It is a row with `resume_at`.
- A worker is occupied only during one attempt, which is capped by the per-attempt timeout.
- A task runs consecutive steps until it must wait, fork, finish, or reach a time budget (`FLOW_TASK_TIME_BUDGET_SECONDS`, default 60). It then queues a continuation.
- The run row is locked only inside `finish_branch` and the fork transaction, for a few statements each.
- Sweeper queries use the `(status, resume_at)` indexes and a batch limit. They queue tasks; they do not run steps.
- Retry storms: jitter and `max_attempts` spread load. A per-connector circuit breaker is deferred (X5).

## 10. Non-functional requirements added

| NFR | Target [ASSUMPTION] | Mechanism |
| --- | --- | --- |
| Resilience | A transient upstream failure of under one minute does not fail the run | Default retry policy, `WAITING` state |
| Correctness | One continuation per join, one claim per resume | Conditional `UPDATE` |
| Latency | Parallel flow takes about the slowest branch plus queue time | One task per branch |
| Recovery | A killed pod loses no scheduled retry | `resume_at` in the database plus sweeper |
| Bounded cost | A run cannot exceed its published worst case | Acyclic graph, `max_attempts`, caps |

## 11. Decisions register additions

| ID | Decision | Status |
| --- | --- | --- |
| D5 | `request` step for REST and GraphQL; host and credentials from connectors (ADR 0014 #1) | Proposed |
| D6 | Retry policy per step with API-supplied delays and polling (ADR 0014 #2) | Proposed |
| D7 | `parallel` with `all`, `any`, `quorum` joins (ADR 0014 #3) | Proposed |
| D8 | Waits and joins live in the database; Celery is the trigger (ADR 0014 #4) | Proposed |
| A5 | [ASSUMPTION] Upstream services are reachable over HTTPS from the workers | Open |
| A6 | Retry delays are minutes-scale. Hours-long waits use `delay` and `await_signal` (ADR 0015) | Resolved |
| X5 | Deferred: per-connector circuit breaker and concurrency limit. Revisit when an upstream outage causes visible retry pressure | Deferred |
| X6 | Resolved: `for_each` is planned in phase 3 (ADR 0015) | Planned |
| X7 | Deferred: nested `parallel`. Revisit with X6 | Deferred |
| X8 | Deferred: parallel branches inside sync mode through threads. Revisit if the async round trip is too slow for a real caller | Deferred |
| X9 | Open question: allow a full URL in a step when its host is on an allowlist, instead of a connector. Not recommended; revisit if connector setup is too heavy for operators | Open |

## 12. Tests

- Request: REST and GraphQL happy path against a stub server (`*.test` hosts, no real network); path value `../x` and `a/b` stay one encoded segment; forbidden headers rejected at publish; method and prefix violations rejected at call time; non-JSON, oversized, and `errors`-only GraphQL responses.
- Retry: parametrized on status codes; `Retry-After` in seconds and as a date; body-supplied delay; delay above the cap fails with `RETRY_DELAY_EXCEEDS_LIMIT`; `max_attempts` exhausted; non-idempotent rules; `retry_when` polling that succeeds on the third try and one that exhausts. Every case asserts the exact attempt rows, delays (with jitter pinned) and final status.
- Wait: a due `WAITING` run is claimed once when two tasks run; a missed message is recovered by the sweeper; delays over 900 seconds rely on the sweeper.
- Parallel: `all`, `any`, `quorum` outcomes; failure of one branch cancels siblings; two branches finishing at once produce one continuation (concurrent test with `assert_locks_rows_before_write` for the run-row lock); join timeout; vars merged under the right keys; a branch cannot read a sibling's variables.
- Publish: each rule in section 6 with its exact error message.
- Authorization: connector and flow management mutations for the four client types, asserting no connector row and no outbound call on denial.

## 13. Phasing

Phase 2 delivers connectors, `request` steps, retries, async runtime, and the sweeper. Phase 3 delivers `parallel`. Retries come before parallel because the branch runtime reuses the same wait and claim mechanism.
