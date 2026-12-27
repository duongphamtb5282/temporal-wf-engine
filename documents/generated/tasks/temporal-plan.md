# Plan: Temporal runtime (`rule_engine_temporal`)

Started on 2026-12-27 at the user's request ("please build the temporal now"). It implements the approved design: `architecture/temporal-runtime-spine/ARCHITECTURE-SPINE.md` (AD-1 to AD-18, AD-31, AD-33, AD-35, AD-39), `architecture/temporal-runtime.md` and ADRs 0039 to 0043, 0050, 0052, 0054, 0057. T23, T24 (fixes), T26 and T35 to T38 of the core plan are paused.

Project: `temporal`, separate from `rule-engine-core` since 2026-12-27 (ADR 0058). TMP-01, 02, 03 and 05 were started in worktrees of the old repository and are brought over as patches. Their migrations are numbered from 0030; TMP-12 replaces all of them by one.

```
TMP-00 contracts ─┬─ TMP-01 port, rows, service ──────┬─ TMP-04 activities ─┬─ TMP-08 both runtimes ─ TMP-09 history, replay
                  ├─ TMP-02 one attempt, shared ──────┘                     │
                  ├─ TMP-03 codec, client, limits ────┬─ TMP-07 worker ─────┤
                  ├─ TMP-05 workflow ─────────────────┴─────────────────────┘
                  └─ TMP-01 ─ TMP-06 sweeper        TMP-05 + TMP-01 ─ TMP-10 run graph
```

**Change on 2026-12-27:** the user wants Temporal as the only runtime ([ADR 0058](../adr/0058-temporal-is-the-only-runtime.md)). TMP-01 to TMP-10 stay as they are. TMP-11 and TMP-12 are new and come last, because TMP-08 needs the Postgres runner to compare with.

**Change on 2026-12-27 (layout):** at the user's request the packages `rule_engine` and `rule_engine_temporal` were replaced by root packages: `flow_common` (conf, clock, errors, principal, hashing, tracing, events), `flow_core` (the Django app, label still `rule_engine`: models, migrations, commands, `domain/`, `execution/`, `authoring/`, `audit/`), `flow_integrations` (http, registry, secrets, outbox), `flow_api` (views, urls, admin), `flow_temporal` (was `rule_engine_temporal`) and `flow_legacy` (runner, fanout, scheduler, dispatch, Celery). See Layout in the README. Paths in this plan and in the design documents written before that day name the old modules: `engine/*` is now `flow_core/execution/*` (runner, fanout and scheduler are in `flow_legacy/`), `semantics/` and `schema/` are under `flow_core/domain/`, `runtime.py` is `flow_core/execution/runtime.py`, and the structural seed's `rule_engine_temporal/` is `flow_temporal/`. The import shims `conditions.py`, `expressions.py` and `paths.py` are gone. TMP-12 removes `flow_legacy/`.

## Status

- TMP-00 to TMP-03: done.
- TMP-04: done on 2026-12-27, not committed yet. Two independent reviews; the second passed, and the user approved it in the gate. Follow-ups (low): an undo by a request is not blocked after `resolve_step`; the lock test covers only `run_action`, `resolve_step` and `finalize_run`; the second span export of a repeated `finalize_run` is untested; the principal loader runs while the run is held; a repeated undo by an action reports no duration. The `SCOPE_CONTEXT` startup check belongs to TMP-07. The workflow (TMP-05) must send `WaitCall.credited_seconds` and `ResolveCall.kind`.
- Root packages `flow_*`: done on 2026-12-27, committed by the user as 449c96c; gate COMPLETE after two reviews, approved by the user. Receipt `receipts/RESTRUCTURE-flow-packages-nexus-engineer.json`.
- Names without the rule engine: done on 2026-12-27 at the user's request ("I do not want include my own rule engine before"). Label and tables `flow_core`, settings `FLOW_*`, commands `flow_*`, permissions `flow.*`, distribution `temporal-wf-engine`, and one initial migration in place of 29 (this is TMP-12 AC3, done early; 33 tests of the upgrade path from the old migrations went with them). The local database credentials in `docker-compose.yml` stay `rule_engine`. The runner (`flow_legacy`) still goes in TMP-12, after Temporal can run every flow (user's choice). Gate COMPLETE after four reviews, approved by the user; receipt `receipts/RENAME-flow-names-nexus-engineer.json`. Not committed yet.
- TMP-05 to TMP-15: open. TMP-13 to TMP-15 come from [ADR 0059](../adr/0059-align-with-adr-0084-workflow-runtime.md).
- Known flaky tests, not caused by this plan: `test_audit_anchor::test_transaction_older_than_the_allowed_clock_difference_is_no_false_alarm` (process clock against the Postgres clock in Docker; failed alone on an untouched export of HEAD, passed alone for a reviewer) and `test_runtime::test_claim_reads_only_indexes_without_runs_of_other_runtimes` (depends on the query plan, so on the order of the tests; passes alone).

## Settled readings

- R1. Rows of `FlowControlEvent` are append-only and anchored, so the acknowledgement of a cancel is on the run: `FlowRun.cancel_ack_at`.
- R2. `RUNTIME_LOST` is an error code of a `FAILED` run with `needs_attention`, not a new status.
- R3. A receipt that blocks a late attempt has the state `ABANDONED`. `VOID` already means "certainly had no effect, may be sent again".
- R4. Temporal counts all retries together, so an activity that cannot reach the database raises `DatabaseUnavailable` and the workflow calls it again without a limit; any other loss counts to 6.
- R5. `FlowRun.vars` stays empty for runs on Temporal. Nothing outside the runner reads it.
- R6. `FlowRun.heartbeat_at` of a run on Temporal is when the sweeper last saw its workflow open.
- R7. Sub-workflows (AD-25) do not exist in the engine yet and are not part of this plan.
- R8. The console page of the run graph is in another repository; this plan ends at its API.
- R9. No flow was ever published in this project with `semantics_version` 1, so runs on Temporal need version 2 only. The code for version 1 goes with the Postgres runner (TMP-12).
- R10. A late answer may only change a receipt from `SENT` to `DONE` (ADR 0054). It never overwrites `UNKNOWN` or `ABANDONED`.
- R11. The idempotency key of an undo includes the branch, for actions too.

#### TMP-01 Runtime port, rows and service
risk: high (migration). Depends on TMP-00.
- AC1 `Flow.runtime`, `FlowRun.runtime`, `runtime_ack_at`, `runtime_run_id`, `cancel_ack_at`, `FlowSignal.runtime_ack_at`, `StepReceipt.kind` with the unique constraint on (run, branch, step, kind, attempt), state `ABANDONED`, table `RuntimeOutage`. Defaults are in the database. Constraint and index changes are built concurrently in their own migration.
- AC2 `RULE_ENGINE_RUNTIMES` maps a name (`temporal:<cluster>`) to a class and its options. An unknown name is refused when `Flow.runtime` is set and raises `RuntimeMisconfigured` when used.
- AC3 `start_run`, `send_signal`, `cancel_run` and a run that gets its key go through the port. The row commits first; after the commit the runtime is called once; success sets the acknowledgement; any error of the runtime leaves the row for the sweeper and the caller gets the normal answer.
- AC4 An inline run always has the runtime `postgres`, whatever the flow says. A detached child takes the runtime of its parent.
- AC5 No claim or due query of the Postgres runner ever takes a run of another runtime.
- AC6 Setting `Flow.runtime` and making a version live are refused with one clear error for each reason of `Runtime.unsupported`. The change is in the change history. Hashes of flows on `postgres` stay as they are.
- AC7 `RULE_ENGINE_ADMISSION` replaces the built-in limit on starts if it is set; a refusal is 429 with `Retry-After`.
- AC8 For `postgres` nothing changes: no extra query, same results.

#### TMP-02 One attempt of one step, shared by all runtimes
risk: medium. Depends on TMP-00.
- AC1 The effect of a step (action, request with receipts and `confirm`, message, detached child, one round of undo) is in code that knows no cursor, claim epoch or step row. The runtime passes in how it proves that it owns the run.
- AC2 `runner.py` uses it. All existing tests pass unchanged, except where a test names a module or logger that moved. (Exception added on 2026-12-27 after the first review: one test names the logger, which is now `flow_core.execution.attempts`. The old name goes away with the runner in TMP-12.)
- AC3 `finalize` can end a run with a given list of steps and branches, instead of collecting rows, and adds signals and controls itself.
- AC4 For `semantics_version` 2 a signal saved after the deadline of the wait does not count (ADR 0054, decision 3). Version 1 accepts it as before.

#### TMP-03 Codec, client and limits
risk: critical (keys, encryption). Depends on TMP-00.
- AC1 Payloads and failures are compressed, then encrypted with AES-256-GCM. The first key of `RULE_ENGINE_TEMPORAL_CODEC_KEYS` encrypts, every key decrypts. A changed byte, an unknown key and a missing key each fail with a clear error. No key: no client.
- AC2 `client.py` is the only module that connects: TLS, namespace, converter, 1 second for each call. It works from synchronous Django code and after a fork.
- AC3 `start`, `signal` (signal-with-start) and `cancel` are idempotent. `USE_EXISTING` and `REJECT_DUPLICATE`. Every SDK error becomes `RuntimeUnavailable`, `RunClosed` or `RuntimeMisconfigured`, without SDK types or payloads in the message.
- AC4 `unsupported()` refuses a worst case above 1,000 activities in one fork, counting retries, and a limit of an action or request above 50 seconds.
- AC5 An import check proves AD-39: `temporalio` only in `rule_engine_temporal` and tests, a connection only in `client.py`. The core tests pass without `temporalio`.

#### TMP-04 Activities
risk: high. Depends on TMP-01, TMP-02, TMP-03.
- AC1 The nine activities, synchronous. Each binds the scope (`SCOPE_CONTEXT`), loads the run by id and scope and checks its owner. Context and connections are cleaned up in `finally`.
- AC2 Effect and receipt are one transaction that holds the run `FOR SHARE`. A repeated attempt returns the receipt. A late attempt after `finalize_run` or `resolve_step` changes nothing.
- AC3 An unsafe request is never sent twice.
- AC4 The principal is loaded before each forward effect; a revoked one fails with `PRINCIPAL_REVOKED`. Undo does not ask.
- AC5 `finalize_run` writes the end, the trail and the consumed signals once, deletes receipts, frees the key, and then sends the event and the spans.
- AC6 `check_wait` gives a cancel, then a signal saved in time, then an extension of at most 24 hours in total.
- AC7 Without the database the error is `DatabaseUnavailable`. No value of a run is in an error or a log.

#### TMP-05 Workflow
risk: high. Depends on TMP-00.
- AC1 `FlowRunWorkflow` interprets every step type with `rule_engine.semantics` in the sandbox. Time only from `workflow.now()`.
- AC2 Retries, delays and waits are durable timers. Cancel and deadline end them at once; a started activity is always awaited.
- AC3 Forks, holds and joins as AD-17, each branch with its own variables. The run does not end or undo before every branch activity has ended.
- AC4 Undo as AD-9 and AD-33, by `semantics_version`: order, uncertain steps, `confirm`, `no_return`.
- AC5 Signals are deduplicated by id and taken oldest first, also if they arrive before the wait.
- AC6 A lost worker leads to `resolve_step`; a missing database is waited for.
- AC7 `run_state` answers with finished and open steps at any time.
- AC8 `PAYLOAD_TOO_LARGE` above 256 KB for a payload, 1 MB of state, or 20 MB in a fork. Continue-as-new after 3,000 events or when the server asks, only with no fork and no activity open, without losing a signal.

#### TMP-06 Sweeper, reconciler, outages
risk: high. Depends on TMP-01.
- AC1 Starts, signals and cancels without acknowledgement are sent again, oldest first, at a limited rate, fairly between scopes, by any number of processes at once.
- AC2 `RunClosed` counts as acknowledged if the row is final, and otherwise goes to the reconciler.
- AC3 An open row whose workflow is closed or missing ends as `RUNTIME_LOST`. A run whose start is not acknowledged is never lost.
- AC4 Every 10 seconds each runtime is probed; an outage is one row with begin and end.
- AC5 `RuntimeMisconfigured` keeps the row and logs an error at once.

#### TMP-07 Worker command
risk: high. Depends on TMP-03, TMP-04, TMP-05.
- AC1 `rule_engine_temporal_worker --queues flow,effects,requests,requests.<connector>`; slots equal threads.
- AC2 SIGTERM stops polling, running activities finish within 75 seconds, exit code 0.
- AC3 It refuses to start without a codec key, and without `SCOPE_CONTEXT` if the host has a scope resolver of its own.
- AC4 `--verify` replays recent histories and fails on a difference, without taking work.

#### TMP-08 The same results on both runtimes
risk: medium (tests). Depends on TMP-04, TMP-05.
- AC1 The conformance suite runs every scenario on Temporal too, with real activities and the time-skipping server. Scenarios of `semantics_version` 1 are left out (R9). Every permitted difference of AD-14 that remains has its own test.
- AC2 Failure tests: a worker lost before and after commit, a lost request, database down, revoked principal, approval saved during an outage, a changed scope.
- AC3 A known input value is not found in any stored payload.

#### TMP-09 History and replay
risk: medium. Depends on TMP-08.
- AC1 `tests/replay/` replays stored histories of synthetic runs, at least one for each step type, for undo and for continue-as-new. A changed command order fails.
- AC2 A script writes the corpus again.

#### TMP-10 Run graph
risk: medium. Depends on TMP-01, TMP-05.
- AC1 `GET runs/<id>/graph/` as `temporal-runtime.md` section 4, for both runtimes, with ETag, item pages, and `live: false` if no worker answers in 2 seconds.
- AC2 `steps/` and `trace/` read the same source for runs on Temporal.

#### TMP-11 Immediate flows on Temporal
risk: high. Depends on TMP-08. The user approved point 4 of ADR 0058 on 2026-12-27.
- AC1 `mode="sync"` and short `auto` flows start on Temporal, wait up to `SYNC_TIMEOUT_SECONDS` and return the finished run; otherwise 202 with the run id.
- AC2 A start inside an open transaction of the caller is refused with a clear error, for a flow that must answer at once.
- AC3 The time from call to answer is measured and written down.

#### TMP-12 Remove the Postgres runner
risk: critical (removal, migration). Depends on TMP-06, TMP-08, TMP-11.
- AC1 Runner, claims, branch rows, their indexes, the Celery dispatcher and `rule_engine_process_due` are gone, and so is the behaviour of `semantics_version` 1; no dead code is left.
- AC2 The Temporal sweeper sends outbox messages and starts runs that wait for a key.
- AC3 All migrations are replaced by one first migration that gives the same schema, triggers included. (Done on 2026-12-27, column defaults included; the tables of the runner go when this task removes them.)
- AC4 Every engine test that ran on the Postgres runner runs on Temporal; none is dropped without a stated reason.

#### TMP-13 REST surface against ADR 0084
risk: medium. Depends on TMP-10. Source: ADR 0059 point 2.
- AC1 A contract test for each endpoint that ADR 0084 gives the gateway: start, status, signal, cancel, run list and audit. Each answers only within the caller's scope, and with the permission it needs.
- AC2 Run lists are paged with a cursor, at most `RUN_LIST_LIMIT` items a page, filtered by scope.
- AC3 No answer and no error names a Temporal type, queue or handle (AD-39).

#### TMP-14 Kafka triggers into start and signal
risk: high. Depends on TMP-06. Source: ADR 0059 point 3, ADR 0046.
- AC1 A consumer turns an outbox event of another service into `start_run` or `send_signal`, through the same service calls as the API, so the row is written first (AD-4).
- AC2 Events are keyed by the run's correlation, so a start and its signals arrive in order. A repeated event creates no second run and no second signal.
- AC3 A service may start only the flows that belong to it (ADR 0084, "Permissions are ours"). Who owns which flow is decided before this task starts.

#### TMP-15 Worker Versioning, Pinned
risk: high. Depends on TMP-05, TMP-07. Source: ADR 0059 point 4.
- AC1 `FlowRunWorkflow` is Pinned. The worker command takes a deployment name and a build id and registers its version.
- AC2 A run started on version N finishes on version N while version N+1 takes new runs. A test with the time-skipping server or a dev server shows it.
- AC3 A run moves to new code only when it continues as new. The replay corpus (TMP-09) and verify mode (TMP-07) still gate every release.
- AC4 The runbook says when an old version may be stopped: no open run on it, also none that is undoing its steps.

