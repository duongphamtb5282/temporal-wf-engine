# Adversarial review: failure and security, Temporal runtime

Date: 2026-12-26. Documents only; nothing was run. Result: 0 critical, 5 high, 5 medium. Fix the five high findings before P1.

"Verified" means read in the documents, the current engine code or the cited page. "Inferred" means reasoned from those and not tested.

## High

### 1. The lock that stops late workers does not block `finalize_run`

- **Where:** spine AD-5; ADR 0040 decision 5.
- **Failing sequence:**
  1. `run_action` attempt 1 takes the key-share lock, sees `RUNNING`, and runs slowly past its activity timeout.
  2. The workflow gives up on it (see finding 3) and calls `finalize_run`.
  3. `finalize_run` updates `FlowRun.status` and deletes receipts. It neither waits for the action nor sees its uncommitted receipt.
  4. The action commits. A finished run now has a new database effect and an orphan receipt, and the sealed trail does not mention either.
- **Verified:** in PostgreSQL 16 an `UPDATE` of non-key columns takes `FOR NO KEY UPDATE`, which does not conflict with `FOR KEY SHARE` ([explicit locking](https://www.postgresql.org/docs/16/explicit-locking.html)). Temporal does not stop a timed-out attempt that is still running ([activity timeouts](https://docs.temporal.io/encyclopedia/detecting-activity-failures)).
- **Smallest fix:** AD-5 and ADR 0040: "effect activities lock the run `FOR SHARE`; `finalize_run` and the reconciler lock it `FOR UPDATE` before writing a terminal status". Apply the same check to `run_compensation` and `spawn_child`, which AD-5 omits.

### 2. `begin_run` cannot recognise its own retry

- **Where:** spine AD-4; `temporal-runtime.md` section 2.
- **Failing sequence:**
  1. `begin_run` commits `PENDING` to `RUNNING`, then the worker dies before reporting.
  2. Temporal retries it. The conditional update matches no row.
  3. The activity must tell "my own retry" from "another workflow", but no column records the owner.
  4. Builder A treats no match as "not mine" and stops: the row stays `RUNNING` with no work. Builder B accepts any `RUNNING` row: a second workflow for the same run executes it from step 1.
- **Verified:** AD-4 requires "returns success when the same workflow run repeats it". The data model adds only `runtime`, `runtime_ack_at` and `semantics_version`.
- **Smallest fix:** add `FlowRun.runtime_run_id`, holding the workflow's first execution run id (stable across continue-as-new). `begin_run` sets it with the status change, succeeds if it matches, and otherwise stops without touching the row.

### 3. Nothing says when the workflow may stop waiting for a running step

- **Where:** spine AD-5, AD-6, AD-9; ADR 0040 decisions 4 and 6.
- **Failing sequence A, deadline:** steps A and B both declare compensation. B is in flight when the deadline timer fires. The workflow undoes A only, because B has not completed. B then commits while the run is not yet terminal. The run ends `COMPENSATED` with B's effect in place.
- **Failing sequence B, retry:** `run_action` commits, but its result is lost and a builder has set a finite Temporal retry limit. The step fails, and the flow retries it as attempt 2. The receipt key includes `attempt`, so the effect is applied twice.
- **Failing sequence C, cancel:** a run is in a 30-day `delay`. AD-9 handles cancel "at the next step boundary", so one builder waits 30 days.
- **Also ambiguous:** `attempt` could be read as Temporal's attempt number. Then every infrastructure retry misses the receipt and repeats the effect.
- **Verified:** the current runner checks the deadline only between steps, drains running branches before compensating, and wakes a waiting run at once on cancel (`engine/runner.py` `_loop` and `_compensation_loop`; `engine/service.py` `cancel_run`). The documents set neither a retry limit nor a rule for in-flight activities. That builders would choose differently is inferred.
- **Smallest fix:** add to AD-9: "Cancel and deadline interrupt timers and signal waits at once, but never abandon a started activity. Its result is awaited before compensation starts." Add to AD-5: "`attempt` is the flow's business attempt, passed in the activity input. Database activities have no maximum Temporal attempts and no schedule-to-close timeout."

### 4. A Temporal restore loses acknowledged starts, signals and cancels

- **Where:** `temporal-runtime.md` section 6.1; spine AD-4; ADR 0040 decision 8.
- **Failing sequence, signal:**
  1. An approval is delivered and acknowledged at 10:04. The approved branch runs action X.
  2. Temporal is restored to 10:00. The sweeper skips the approval because it is acknowledged.
  3. The approval timer expires and the workflow takes `on_timeout`, running action Y.
  4. X has a receipt under its own step, so nothing stops Y. Both branches' effects now exist.
- **Failing sequence, start:** a run started and acknowledged at 10:03 has no workflow after the restore. The reconciler marks it `RUNTIME_LOST`. At the stated 96 starts a second and a 5-minute RPO, that is up to about 28,800 runs, less those that had already finished.
- **Verified:** the sweeper re-sends only what is "not acknowledged"; section 6.1 covers receipts, terminal checks and requests, not lost inbound messages. The outcome is inferred.
- **Smallest fix:** add to section 6.1: "Before any worker, sweeper or reconciler restarts, clear `runtime_ack_at` on every non-terminal run, and on its signals and control events, acknowledged after the restore point minus a margin. Re-send them in row order, then start workers." State how `begin_run` lets a re-sent `RUNNING` run take ownership (finding 2). Add a case for an approval inside the lost window to the restore drill.

### 5. History is bounded by count, not by bytes

- **Where:** spine AD-8; ADR 0041 decision 7.
- **Failing sequence:** a `for_each` has 100 items and two requests per item, each saving 256 KB that compresses poorly. That is 200 activities, a tenth of the publish limit, and 50 MB of results. Continue-as-new is forbidden while the fork is open. The server terminates the workflow at 50 MB, so neither compensation nor `finalize_run` runs, and the row stays open (finding 6).
- **Verified:** the limits are 50 MB or 51,200 events, after which the execution is terminated, and 2 MB per payload ([defaults](https://docs.temporal.io/self-hosted-guide/defaults)). At 2,000 activities the average must stay under about 25 KB each.
- **Second case:** carried state is itself one payload. Nine saved 256 KB values exceed 2 MB, so continue-as-new fails. If the 256 KB rule applies to carried state, two such values already break it. AD-8 does not say which.
- **Smallest fix:** in AD-8, add a byte budget per fork (for example 20 MB, as worst-case activities times the declared result size) and a cap on total run state (for example 1 MB after the codec). Fail the step with `PAYLOAD_TOO_LARGE` before either is crossed. Say whether 256 KB is measured before or after compression.

## Medium

### 6. A closed workflow with an open row, or a late signal, has no defined handling

- **Where:** spine AD-4; ADR 0040 decision 8; `temporal-runtime.md` sections 5 and 6.
- **Failing sequence A:** a workflow is terminated (finding 5, or an operator). The reconciler acts only when Temporal "has no such workflow", but the closed one is kept for 3 days. The caller sees `RUNNING` throughout.
- **Failing sequence B:** a signal row commits just before the run finishes. The sweeper's signal-with-start meets a closed workflow and `REJECT_DUPLICATE`. The port allows only `RuntimeUnavailable`, so it retries until retention ends. After that the policy no longer sees the old workflow and a new one starts, which `begin_run` must stop.
- **Verified:** the reuse policy covers only closed executions still retained ([workflow id](https://docs.temporal.io/workflow-execution/workflowid-runid)). The exact signal-with-start error for this case was not found in the documentation; rejection is inferred.
- **Smallest fix:** the reconciler acts when the workflow is missing **or closed** while the row is open. For signals and cancels, "already closed" counts as acknowledged if the row is terminal, and otherwise goes to the reconciler. The sweeper does not call Temporal for terminal runs.

### 7. Revoking a user can block the undo of their own run

- **Where:** spine AD-10 against AD-9 and AD-14; ADR 0042 decision 5.
- **Failing sequence:** a run reserves stock, then its user is revoked. The next step is refused and compensation starts. AD-10 says to reload the principal "before any effect", and undo is an effect. A literal builder refuses it, and the stock stays reserved.
- **Verified:** the current runner enters compensation before it checks for a missing principal, so it does undo (`run_claimed` in `engine/runner.py`).
- **Smallest fix:** add to AD-10: "Compensation runs under the run's recorded authority and is not blocked by a revoked principal. Scope is still checked."

### 8. The outage target and host load figure do not follow from the design

- **Where:** `temporal-runtime.md` sections 3a, 5 and 8a.
- **Failing sequence:** Temporal is down at peak. Rows stay `PENDING`, and admission refuses a scope at 10,000 of them. One scope producing the full 96 starts a second gets 429 after about 104 seconds, against a 99.9% start target "including during a Temporal outage". In addition, `on_commit` calls Temporal in the web request with no stated time limit, so slow calls can use up web workers.
- **Arithmetic:** 41 events equals exactly six activities run one after another (1 + 3 + 6 x 6 + 1), so the six appear to include `begin_run` and `finalize_run`. Host commits are then insert, acknowledge, begin and finalize, plus up to four effects: 8 a run, not 5. Peak becomes about 770 a second instead of 480. If the six exclude begin and finalize, history is 53 events and commits are higher still.
- **Verified:** the 10,000 default and its `PENDING` count are in the code. The SDK's default call timeout was not confirmed.
- **Smallest fix:** state the outage length the target covers and size admission for it. Require a short deadline (for example 1 second, no retry) on calls made from `on_commit`. Correct the commits row, or state the step mix that gives 5.

### 9. Two versioning mechanisms, and the pure core can use neither as written

- **Where:** spine AD-3, AD-13; `temporal-runtime.md` section 2 (`semantics_version`).
- **Failing sequence:** a release changes a join rule in `rule_engine.semantics`. AD-13 requires `workflow.patched()`, but the core may not import `temporalio`. Builder A passes a flag from the workflow. Builder B branches on `FlowRun.semantics_version`, a column no rule explains. A run started under one scheme and replayed under the other takes a different path and stalls on a replay error.
- **Verified:** the import ban, the patch rule and the unexplained column are all in the documents. The stall is inferred.
- **Smallest fix:** AD-13: "`semantics_version` is frozen in the workflow input, carried through continue-as-new and passed to every semantics call; it selects behaviour in the core on both runtimes. `patched()` is only for command changes in `workflow.py`."

### 10. The codec key has no use limit and an unsafe rotation order

- **Where:** ADR 0042 decisions 1 and 2; spine AD-11; section 5 (`the first key encrypts`).
- **Failing sequence, rotation:** web pods get the new first key before the workers do. New runs are encrypted with a key the workers lack, so their workflow tasks and activities fail until every worker is updated.
- **Failing sequence, volume:** six activities, a start input and a result make about 14 encryptions a run. At 50M runs a month that is 700M, reaching 2^32 in about 6 months, sooner with query replies. No document requires rotation by then.
- **Verified:** the arithmetic, and that the documents set no limit or order. The 2^32 cap for random nonces under NIST SP 800-38D was confirmed only through secondary sources, such as [this AWS article](https://aws.amazon.com/blogs/security/how-aws-kms-and-aws-encryption-sdk-overcome-symmetric-encryption-bounds). The documents do not say how nonces are made; random is assumed.
- **Also:** the tampering test changes one byte. Without associated data, a valid ciphertext copied from another run still decrypts. This needs write access to Temporal's database.
- **Smallest fix:** rotate in two releases: add the key as decrypt-only everywhere, then make it active. Rotate at least every 3 months at the 50M tier. Bind the namespace and workflow id as associated data where the SDK exposes them.

## Checked and found sound

- **Start and signal races on an open workflow.** A fixed workflow id with `USE_EXISTING`, plus deduplication by row id, handles repeated and crossed calls. Signal-with-start is atomic.
- **Concurrent attempts of one action.** The unique receipt in the same transaction lets only one commit, provided `attempt` means the business attempt.
- **Detached steps.** `spawn_child` has no receipt, but the current code uses a unique `detach:` idempotency key, so a retry does not create a second child.
- **Repeated compensation.** ADR 0015 already requires undo steps to be safe to repeat.
- **Repeated `finalize_run`.** One transaction makes it repeatable once it returns success for a row already finalised by the same run.
- **Determinism.** Frozen definition and limits, `workflow.now()`, and jitter computed in the activity are correct.
- **Tenant isolation.** Loading by run id and scope, binding context, clearing it in `finally` and failing startup without the hook are sound on paper. Ids in workflow ids and search attributes are correctly treated as readable.
- **Other capacity figures.** Runs per second, history storage, `FlowRun` rows and audit volume are consistent with their inputs.
- **Versions.** Server 1.32.4 and 1.33.0 appear on the release page with the stated dates.

## Not verified

- The exact signal-with-start error on a closed workflow, and the Python client's default call timeout.
- Workflow task time limits for long pure steps, and how the SDK gives the codec its workflow id.
- Real throughput, cost, and behaviour of a restored cluster. These need the P3 tests.
- One extra item for `/infra`: fairness keys need `matching.enableFairness` on a self-hosted server ([fairness](https://docs.temporal.io/develop/task-queue-priority-fairness)). AD-15 relies on it and section 11 does not list it.
