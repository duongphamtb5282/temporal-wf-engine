# rule-engine-core: C4 model and database design

Status: matches the code in `rule_engine/` (migrations 0001, 0002). Diagrams are Mermaid so they render in the repo and in review tools.
Next: `rule-management.md` (ADR 0019: rule library, use-case bindings, lean step results; not built).
Related: ADRs 0013–0017 in `../adr/`, trade-offs TO-1..TO-32 in `../trade-offs/flow-engine-trade-offs.md`, behavior detail in `flow-engine*.md`.

## 0. Why it exists

Teams keep writing the same glue: "when X happens, call these services, in parallel where possible, retry flaky ones, wait for a human, undo on failure". `rule-engine-core` lets an operator define that as data, versioned and checked before it goes live, and lets host projects (Saleor, XIoT, others) embed it as a Django app without forking.

## 1. C4 level 1: system context

```mermaid
C4Context
  title rule-engine-core: system context
  Person(author, "Flow author", "Operator who builds and publishes workflows")
  Person(caller, "Caller", "User or app that starts runs and sends signals")
  System(host, "Host project", "Django project that embeds rule-engine-core (Saleor, XIoT, ...)")
  System_Ext(upstream, "Upstream APIs", "REST and GraphQL services, for example Saleor GraphQL")
  System_Ext(idp, "Identity provider", "Host auth: sessions, JWT, app tokens")
  System_Ext(secrets, "Secret provider", "Env vars or external vault (future)")
  System_Ext(queue, "Worker runtime", "Celery or cron that wakes due work")
  Rel(author, host, "Designs, validates, publishes flows", "HTTPS, Angular console")
  Rel(caller, host, "Starts runs, sends signals, reads results", "HTTPS JSON")
  Rel(host, upstream, "Calls on behalf of a run", "HTTPS, allowlisted connector")
  Rel(host, idp, "Authenticates principals", "hook")
  Rel(host, secrets, "Resolves credentials at send time", "hook")
  Rel(queue, host, "Wakes runs and branches", "dispatcher hook or sweeper")
```

## 2. C4 level 2: containers

```mermaid
C4Container
  title rule-engine-core: containers
  Person(author, "Flow author")
  Person(caller, "Caller")
  Container(console, "Workflow console", "Angular, xiot-nx-front", "Menu Workflows: flows, designer, runs, connectors, actions")
  System_Boundary(hostb, "Host Django project") {
    Container(api, "JSON API", "Django views", "Authoring, runs, signals. Auth and tenancy by hook")
    Container(lib, "rule_engine app", "Django app, Python 3.11+", "Schema, validation, engine, HTTP client, registry")
    Container(worker, "Worker", "Celery task or management command", "Sweeper: process_due; advance runs and branches")
    Container(actions, "Action modules", "Host Python", "Allowlisted functions and class methods")
  }
  ContainerDb(db, "PostgreSQL", "Shared database", "Flows, versions, runs, branches, steps, signals, connectors, secrets")
  ContainerDb(cache, "Cache", "Django cache (Redis)", "OAuth tokens")
  System_Ext(upstream, "Upstream APIs")
  Rel(author, console, "Uses")
  Rel(caller, api, "Starts runs", "HTTPS JSON")
  Rel(console, api, "Authoring and run history", "HTTPS JSON")
  Rel(api, lib, "Calls service functions")
  Rel(worker, lib, "advance_run / advance_branch")
  Rel(lib, actions, "Invokes by registered name")
  Rel(lib, db, "Reads and writes, row locks, fenced updates")
  Rel(lib, cache, "Caches OAuth tokens")
  Rel(lib, upstream, "REST and GraphQL calls", "HTTPS")
  Rel(worker, db, "Finds due rows")
```

Deployment note: many identical pods run the API and workers against one shared Postgres. No state is kept in process; claims are rows (`claim_epoch`), so any pod can pick up any work.

## 3. C4 level 3: components of the `rule_engine` app

```mermaid
C4Component
  title rule_engine app: components
  Container_Boundary(app, "rule_engine") {
    Component(views, "views.py, authoring.py, urls.py", "Django views", "JSON endpoints; authentication, scope and permission via hooks")
    Component(service, "engine/service.py", "Domain API", "create_flow, create_draft, publish_version, start_run, send_signal, save_connector")
    Component(schema, "schema/", "pydantic", "definition, inputs, validate, manifest (breaking-change diff)")
    Component(runner, "engine/runner.py", "Step executor", "Claim, execute one step per transaction, retry parking, compensation")
    Component(fanout, "engine/fanout.py", "Fork and join", "Plan branches, join policies, cancel, settle")
    Component(sched, "engine/scheduler.py", "Sweeper", "process_due, run_until_idle")
    Component(http, "http/", "Outbound HTTP", "request_step, retry decisions, auth profiles, sender with SSRF guard")
    Component(expr, "expressions.py, conditions.py, paths.py", "Pure logic", "Safe arithmetic, condition groups, $.refs")
    Component(registry, "registry.py", "Action registry", "@action, register_methods, catalog")
    Component(secrets, "secrets.py", "Secrets", "Fernet, write-only")
    Component(models, "models.py", "Django ORM", "Tables in section 5")
    Component(hooks, "conf.py, dispatch.py, events.py", "Integration hooks", "Dispatcher, authenticator, scope, principal loader, event sink, trace id")
  }
  Rel(views, service, "uses")
  Rel(views, schema, "validates")
  Rel(service, schema, "parse, validate, manifest")
  Rel(service, runner, "inline run")
  Rel(sched, runner, "advance")
  Rel(runner, fanout, "fork, join")
  Rel(runner, http, "request steps")
  Rel(runner, registry, "action steps")
  Rel(runner, expr, "decision, compute")
  Rel(http, secrets, "credentials")
  Rel(runner, models, "fenced writes")
  Rel(fanout, models, "branch rows")
  Rel(runner, hooks, "dispatch, events")
```

Dependency rule: `schema`, `expressions`, `conditions`, `paths` import nothing from the engine. `engine` imports `http`, `registry`, `schema`. Nothing imports a host project.

## 4. Runtime behavior

### 4.1 Run state machine

```mermaid
stateDiagram-v2
  [*] --> PENDING: start_run
  PENDING --> RUNNING: claim
  RUNNING --> WAITING: retry, delay, await_signal
  WAITING --> RUNNING: resume_at reached, signal, deadline
  RUNNING --> FORKED: parallel / for_each
  FORKED --> RUNNING: join closed or timed out
  RUNNING --> PENDING: time budget used (release)
  RUNNING --> SUCCEEDED: end step
  RUNNING --> FAILED: no route, nothing to undo
  RUNNING --> COMPENSATING: failure with completed compensable steps
  COMPENSATING --> COMPENSATED: all undone
  COMPENSATING --> COMPENSATION_FAILED: undo exhausted retries
  SUCCEEDED --> [*]
  FAILED --> [*]
  COMPENSATED --> [*]
  COMPENSATION_FAILED --> [*]
```

Branch states: `HELD` (waiting for a concurrency slot), `PENDING`, `RUNNING`, `WAITING`, then `SUCCEEDED`, `FAILED` or `CANCELLED`.

### 4.2 Sequence: call an API step with retry

```mermaid
sequenceDiagram
  participant W as Worker
  participant DB as PostgreSQL
  participant U as Upstream API
  W->>DB: claim run (UPDATE ... claim_epoch+1 WHERE due)
  W->>DB: load version, parse definition
  W->>U: HTTP with auth headers and Idempotency-Key
  U-->>W: 503 Retry-After: 30
  W->>DB: tx: insert step row RETRYING, update run WAITING resume_at=now+30s (fenced by epoch)
  Note over W: worker is free; nothing sleeps
  W->>DB: later: sweeper finds resume_at <= now, claims again
  W->>U: same Idempotency-Key
  U-->>W: 200
  W->>DB: tx: insert step SUCCEEDED, save vars, move to next step
```

### 4.3 Sequence: parallel fork and join

```mermaid
sequenceDiagram
  participant R as Run worker
  participant DB as PostgreSQL
  participant B1 as Branch worker A
  participant B2 as Branch worker B
  R->>DB: tx: run FORKED, join OPEN, insert branches
  par branch A
    B1->>DB: claim branch, run steps
    B1->>DB: lock run row, branch SUCCEEDED, settle join
  and branch B
    B2->>DB: claim branch, run steps
    B2->>DB: lock run row, branch SUCCEEDED, settle join
  end
  Note over DB: last settle sees join policy satisfied: join CLOSED, resume_at=now
  R->>DB: claim run, read branch rows, merge results into vars, continue
```

Lock order is always run row first, then branch rows, so simultaneous settles cannot deadlock (tested on Postgres with eight concurrent branches).

### 4.4 Sequence: failure and compensation

```mermaid
sequenceDiagram
  participant R as Run worker
  participant DB as PostgreSQL
  participant U as Upstream
  R->>DB: step fails, no on_error route
  R->>DB: cancel branches, run COMPENSATING
  loop each completed step with compensate, newest first
    R->>DB: wait if any branch still RUNNING (drain)
    R->>U: undo call or action
    R->>DB: insert COMPENSATION step row
  end
  R->>DB: run COMPENSATED (or COMPENSATION_FAILED and event)
```

## 5. Database design (PostgreSQL)

### 5.1 Entity relationship

```mermaid
erDiagram
  FLOW ||--o{ FLOW_VERSION : has
  FLOW }o--o| FLOW_VERSION : active_version
  FLOW ||--o{ FLOW_RUN : runs
  FLOW_VERSION ||--o{ FLOW_RUN : executed_as
  FLOW_RUN ||--o{ FLOW_BRANCH_RUN : forks
  FLOW_RUN ||--o{ FLOW_STEP_RUN : attempts
  FLOW_RUN ||--o{ FLOW_SIGNAL : receives
  FLOW_RUN }o--o| FLOW_RUN : parent_run_detached

  FLOW {
    bigint id PK
    varchar scope
    slug slug
    varchar name
    bool enabled
    varchar run_permission
    bigint active_version_id FK
  }
  FLOW_VERSION {
    bigint id PK
    bigint flow_id FK
    int number
    varchar status
    jsonb definition
    varchar definition_hash
    jsonb manifest
    jsonb layout
    int contract_major
    bool requires_async
    timestamptz published_at
  }
  FLOW_RUN {
    uuid id PK
    bigint flow_id FK
    bigint version_id FK
    varchar scope
    varchar status
    varchar current_step
    int step_attempt
    jsonb input
    jsonb vars
    jsonb output
    varchar error_code
    timestamptz resume_at
    timestamptz deadline_at
    int claim_epoch
    int requeues
    varchar join_state
    timestamptz join_deadline
    varchar idempotency_key
    varchar input_hash
    varchar correlation_key
    varchar trace_id
    uuid parent_run_id FK
    varchar detached_step
  }
  FLOW_BRANCH_RUN {
    uuid id PK
    uuid run_id FK
    varchar step_key
    varchar branch_key
    int item_index
    varchar status
    varchar current_step
    jsonb vars
    timestamptz resume_at
    int claim_epoch
    bool cancel_requested
  }
  FLOW_STEP_RUN {
    bigint id PK
    uuid run_id FK
    varchar branch_key
    varchar step_key
    varchar kind
    int attempt
    varchar status
    varchar error_code
    int http_status
    int duration_ms
    int retry_delay_ms
  }
  FLOW_SIGNAL {
    bigint id PK
    uuid run_id FK
    varchar name
    jsonb payload
    varchar dedupe_key
    timestamptz consumed_at
  }
  FLOW_CONNECTOR {
    bigint id PK
    varchar scope
    slug name
    varchar base_url
    jsonb allowed_methods
    jsonb allowed_path_prefixes
    jsonb auth_profiles
    int max_timeout_seconds
    int max_response_bytes
  }
  FLOW_SECRET {
    bigint id PK
    varchar scope
    varchar name
    text ciphertext
    timestamptz rotated_at
  }
```

`FLOW_CONNECTOR` and `FLOW_SECRET` are linked by name inside `auth_profiles` (a secret reference), not by foreign key, because a reference can also point to an environment secret.

### 5.2 Tables

| Table | Purpose | Key columns and rules |
|---|---|---|
| `rule_engine_flow` | One named flow per tenant | Unique `(scope, slug)`. `active_version` points at the published version. |
| `rule_engine_flowversion` | Immutable definition per version | Unique `(flow, number)`. `definition` JSON cannot change once not `DRAFT` (checked in `save`). `layout` keeps the designer's block model. `manifest` is the public contract used by the breaking-change diff. |
| `rule_engine_flowconnector` | Where and how a service is called | Unique `(scope, name)`. Allowed methods and path prefixes. `auth_profiles` holds secret references, never values. |
| `rule_engine_flowsecret` | Encrypted credentials | Unique `(scope, name)`. `ciphertext` is Fernet (MultiFernet for rotation). No read API. |
| `rule_engine_flowrun` | One execution | UUID key. Unique `(flow, idempotency_key)` where key is not null. Indexes `(status, resume_at)` and `(flow, created_at)`. `claim_epoch` fences stale workers. `parent_run`/`detached_step` link detached children. |
| `rule_engine_flowbranchrun` | One fork branch or loop item | Unique `(run, step_key, branch_key)`. Index `(status, resume_at)`. `HELD` rows wait for a concurrency slot. |
| `rule_engine_flowsteprun` | One row per attempt | Unique `(run, branch_key, step_key, kind, attempt)`; a duplicate insert means a stale worker. Stores metadata only, never request or response bodies. Attempt `0` marks a fork. |
| `rule_engine_flowsignal` | Buffered inbound events | Unique `(run, name, dedupe_key)`. `consumed_at` set when read by a wait step. |

### 5.3 Concurrency rules the schema supports

1. **Claim:** a conditional `UPDATE ... WHERE <due> ` on the row; exactly one worker gets `rowcount = 1`, and `claim_epoch` increases.
2. **Fence:** every write by a worker adds `claim_epoch = <mine>`. A worker that lost its claim updates zero rows and stops.
3. **Stale recovery:** a run or branch that is `RUNNING` with no `resume_at` and an old `heartbeat_at` is reclaimed; `requeues` counts this and caps at `MAX_REQUEUES`.
4. **Join:** the branch that finishes takes `SELECT ... FOR UPDATE` on the run row first, then updates its own row and counts siblings.
5. **Idempotent start:** the partial unique index on `(flow, idempotency_key)` makes a repeat start return the same run; `input_hash` detects reuse with different input.
6. **Lost wake-up:** the wait step re-checks for a buffered signal after parking, so a signal that arrived mid-claim still wakes the run.

### 5.4 Sizing and retention

[ASSUMPTION] A run with 10 steps writes about 10 `FlowStepRun` rows of roughly 200 bytes plus one `FlowRun` row of 1–5 KB. At 1 million runs per month that is about 5 GB per month before retention. Retention is not built yet: add a task that deletes finished runs older than N days (cascade removes steps, branches and signals). Hot indexes are the two `(status, resume_at)` indexes; both stay small because they only matter for non-terminal rows (a partial index on non-terminal statuses is the next optimization if needed).

### 5.5 Not stored on purpose

Request and response bodies, secret values, and resolved headers. Sensitive input fields are stored (steps need them) but masked in API responses; a stricter option is to encrypt `input` per field (not built).

## 6. Quality attributes

| Attribute | How it is met |
|---|---|
| Reliability | State in Postgres; wakeups are rows; a lost queue message or dead pod is recovered by the sweeper. |
| Correctness under concurrency | Claims, fencing, ordered locks, partial unique index; Postgres tests with threads. |
| Security | Connector allowlist, SSRF guard, no secrets in definitions, write-only secrets, permission per flow and per action, principal rechecked on resume. |
| Evolvability | Immutable versions, manifest diff with `contract_major`, hooks for every host-specific concern. |
| Operability | Per-attempt step rows, trace id, events, run timeline API. |
| Portability | Django app, only Postgres required; Celery optional. |

## 7. Known gaps

Run cancellation, retention task, sub-flows, inbound webhook and schedule triggers, per-connector circuit breaker, action hard-kill (timeouts roll back and fail, they do not interrupt), and an external secret provider. Each is tracked as a deferred item in the trade-off ledger.
