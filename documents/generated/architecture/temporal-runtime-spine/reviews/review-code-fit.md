# Review: does the Temporal design fit the existing engine?

Date: 2026-12-26. Scope: spine, `temporal-runtime.md`, ADRs 0039 to 0043 and trade-offs, read against `rule_engine/`. By reading only: no tests were run and no Temporal prototype was built.

**Answer: no, not yet.** The overall shape fits the code. But an engineer following the documents literally would get different behaviour for cancel, compensation, action timeouts, detached steps and run-completed events. 10 findings: 0 critical, 7 high, 3 medium.

Code paths are relative to `rule_engine/`. "Overview" means `temporal-runtime.md`.

## Findings

### 1. High: the run lock in AD-5 does not stop a late worker

- **Where:** spine AD-5; ADR 0040 decision 5.
- **Evidence:** the design takes a *key-share* lock and then checks that the run is not terminal. In Postgres, `FOR KEY SHARE` conflicts only with `FOR UPDATE` (and key changes or deletes). It does not conflict with an ordinary `UPDATE` of `status`, which is what `finalize_run` is described as doing. Today's runner takes `FOR UPDATE` on the run (`engine/runner.py:215-224`) and fences every write by `claim_epoch` (`runner.py:204-212`). The design drops the epoch.
- **Why it matters:** a timed-out action still running on a worker can read `RUNNING`, let `finalize_run` commit, and then commit its own effect on a finished run. That effect is never compensated.
- **Fix:** in AD-5 and ADR 0040, use `FOR SHARE`, or require `finalize_run` to take `FOR UPDATE` on the run before it writes. Also state that compensation starts only after in-flight activities have ended or can no longer commit.

### 2. High: cancel "at the next step boundary" would not wake a waiting run

- **Where:** spine AD-9.
- **Evidence:** `cancel_run` wakes `PENDING`, `WAITING` and `FORKED` runs at once (`engine/service.py:319-324`). That covers signal waits, delays, retry delays and open joins. Held, pending and waiting branches are cancelled immediately; running ones stop at their next step (`engine/fanout.py:115-123`). `tests/test_operations.py:44` checks the waking of a waiting run.
- **Why it matters:** read literally, a run waiting for a signal is cancelled only when the signal or timeout arrives, which can be 30 days (`conf.py:15`).
- **Fix:** replace the sentence with: "Cancel interrupts any timer, signal wait, retry delay or open join at once. An activity in flight finishes first. Unstarted and waiting branches are cancelled immediately."

### 3. High: the compensation rules are missing, and AD-10 contradicts them

- **Where:** spine AD-5, AD-6, AD-9, AD-10 and the idempotency-key convention; ADR 0042 decision 5; overview 1.2.
- **Evidence:**
  - *Revoked principal.* Today a revoked run fails with `PRINCIPAL_REVOKED` and still compensates, with an empty principal and no permission check (`runner.py:1188-1196`, `1005-1014`). AD-10 reloads the principal "before any effect" and ADR 0042 stops the run, so undo steps would be refused.
  - *Idempotency key.* Undo calls add `:compensate` (`runner.py:988-994`). The spine gives the key as only `run:branch:step`. Without the suffix, an external service could treat the undo as a repeat of the original call.
  - *Request retries.* Undo requests are always retried as idempotent (`runner.py:943-949`). AD-6 gives an unmarked write one Temporal attempt.
  - *Order and stopping.* Compensation waits until no branch is running (`runner.py:891-898`), uses the branch's own variables (`914-923`), and stops at the first undo step that finally fails, leaving the rest undone (`963-982`). None of this is written down.
  - *Receipts.* The receipt key has `kind`, but AD-5 names only `run_action` and `queue_message`, not `run_compensation`.
- **Why it matters:** reservations or payments stay in place after a failure.
- **Fix:** add a compensation rule to AD-9 with these five points. Exempt compensation from the principal and permission check in AD-10 and ADR 0042. Add `run_compensation` to AD-5.

### 4. High: AD-6 cannot reproduce today's failure and retry results

- **Where:** spine AD-3, AD-6, Structural Seed; ADR 0039 decision 6; ADR 0040 decisions 6 and 7.
- **Evidence:**
  - *Action timeout.* An action that overruns is rolled back and fails once with `ACTION_TIMEOUT`, which `on_error` can route (`runner.py:453-459`). AD-6 hands timeouts to Temporal's retry policy, so a slow action would be run again instead. Forward action steps have no retry policy at all (`schema/definition.py:157-165`).
  - *Who decides on a retry.* AD-6 has the workflow apply the policy from "code, category, delay". The real decision needs the outcome kind, HTTP status, headers, body, GraphQL codes and `request_sent` (`http/retry.py:17-25`, `83-103`). AD-3 computes the delay in the activity, while ADR 0039 puts retry decisions in the pure core.
  - *Which writes are unsafe.* PUT and DELETE count as safe to repeat (`retry.py:14`, `98-100`). "A write not marked `idempotent`" would include them.
  - *Deadline.* A retry that would pass the run deadline is not scheduled. The step fails at once with its original code and can still route (`runner.py:577-584`). Not mentioned.
  - *Poison steps.* After more than 5 stale reclaims a run or branch fails with `RUN_ABANDONED` (`runner.py:1193`, `1231`; `conf.py:23`). The design sets no limit on infrastructure retries.
- **Why it matters:** the same flow takes a different route, and a step that crashes its worker can keep doing so until the run deadline.
- **Fix:** state in AD-6 that (a) the activity returns the full decision: retry yes or no, delay, code, category; (b) `run_action` measures its own time and returns `ACTION_TIMEOUT`, with the Temporal timeout set longer; (c) "unsafe write" means not `idempotent` and not in `SAFE_METHODS`; (d) the deadline check comes before the timer; (e) infrastructure attempts are capped and end in `RUN_ABANDONED`.

### 5. High: the step mapping is wrong for detached steps and incomplete elsewhere

- **Where:** overview 1.2; spine AD-2.
- **Evidence:**
  - *Detached.* The table says only "creates an independent run". The real child starts **at the detached step**, copies the parent's variables, uses the parent's pinned version, has the unique key `detach:<run:branch:step>`, and ends with outcome `detached_done` after that one step (`runner.py:488-520`, `872-875`). `detached_step` is what stops it detaching again (`524`, `547`).
  - *Runtime of the child.* Not stated. AD-2 would read `Flow.runtime`, which may have changed since the parent started.
  - *`approval`* is not a step type (`schema/definition.py:283-298`).
  - *`end` and `branch_end`* are missing. An `end` with `error_code` fails the run and compensates (`runner.py:813-818`).
  - *`parallel`* has no concurrency setting; only `for_each` does (`definition.py:253-266`).
- **Why it matters:** a child started normally from `definition.start` would repeat every earlier step and detach again, without end.
- **Fix:** rewrite the detached row with the facts above, and say whether the child inherits the parent's runtime. Remove `approval`, add `end` and `branch_end`, and limit the concurrency note to `for_each`.

### 6. High: run-completed events and trace export are not in the design

- **Where:** spine AD-7 and conventions; overview 1.1; ADR 0041 decision 2.
- **Evidence:** every terminal path emits `run.completed` or `run.compensation_failed` to the host's `EVENT_SINK` (`runner.py:374`, `388`, `908`, `980`; `events.py`). The runner also exports one span per finished attempt and one per run (`runner.py:155-201`; ADR 0022 decision 3). The documents mention neither hook; the trace convention covers only `traceparent` and span ids. Compute and decision steps run in workflow code, which may not call a hook.
- **Why it matters:** hosts that act on completion get nothing for Temporal runs, and traces lose their spans. No error shows this.
- **Fix:** say that `finalize_run` calls `EVENT_SINK` after its commit, and state that delivery can repeat or be lost on a crash, or define a backstop. Say which activity exports attempt spans, for example all of them from the trail at finalise. Add both hooks to the conformance suite.

### 7. High: any and quorum joins leave branches running, which AD-8 does not allow for

- **Where:** spine AD-8, AD-9; ADR 0041 decision 7. No AD defines join behaviour.
- **Evidence:** when a join is decided, running branches are only asked to stop and the main flow continues (`fanout.py:156-163`, `runner.py:804-810`). A straggler can still finish its step, and that success is compensated if the run later fails (`runner.py:475-482`). AD-8 allows continue-as-new "only when no fork is open", but the fork is already closed while a straggler's activity is in flight.
- **Why it matters:** continuing as new then loses the straggler's result, so its committed effect is never undone. The same applies if the run finalises first.
- **Also:** the 2,000-activity check runs at publish, but the runtime is set on `Flow`, and overview section 8 changes it without publishing. The check can be skipped.
- **Fix:** add a fork/join AD covering cancellation, stragglers, the default join timeout and branch variables. Change AD-8 to "no fork open **and no branch activity in flight**". Run the size check when `Flow.runtime` changes as well as at publish, counting retries.

### 8. Medium: the "only permitted difference" claim is false

- **Where:** spine AD-7, AD-8, AD-14; ADR 0040 consequences; overview 3a.
- **Evidence:** the design itself adds more differences:
  - *Status.* `WAITING`, `FORKED` and `COMPENSATING` disappear from `FlowRun.status`, which the API returns (`views.py:83`). `cancel_run` relies on `COMPENSATING` to refuse with 409 (`service.py:307-308`). On Temporal it would accept a cancel during rollback.
  - *Payload size.* The limit is 256 KB, while a connector accepts 1,000,000 bytes by default (`models.py:78`).
  - *Idempotency keys* expire after 7 days (ADR 0041 decision 5). The engine has no expiry today.
- **Fix:** list every permitted difference in AD-14. Let the workflow write `COMPENSATING` to the row, which is one extra update only for failed runs. State what the API shows for a waiting run.

### 9. Medium: the graph contract has values the definition and state cannot supply

- **Where:** overview section 4; ADR 0043 decisions 2 and 6.
- **Evidence:**
  - *`compensate` edges* have no target. Compensation is an inline action or request, not a step (`definition.py:136-151`, `164`).
  - *The other kinds* exist in the definition, but the current helper returns only `next` and `branch` (`definition.py:325-345`), so `graph.py` needs its own walk.
  - *`taken`* is ambiguous when two cases, or a case and an error route, share a target. Only the next step key is stored (`models.py:312`).
  - *Missing states.* `TIMED_OUT` (`models.py:295`) and branch states `HELD` and `CANCELLED` (`models.py:227-234`) have no mapping. The item counts cannot add up to `total` when items are held or cancelled.
  - *Body steps* of a `for_each` can run up to 100 times. Only the `for_each` node has counts; the status of its body nodes is undefined.
- **Fix:** drop the `compensate` edge and show compensation on the node. Add `held` and `cancelled` counts, a mapping table from stored to node status (including when `SKIPPED` applies), an aggregation rule for body nodes, and a rule for shared targets.

### 10. Medium: deleting run rows after 7 days removes undelivered messages and operator records

- **Where:** ADR 0041 decisions 2 and 4; overview sections 2 and 4.
- **Evidence:** outbox rows, signals and control events all cascade from `FlowRun` (`models.py:328`, `354`, `379`). Dead messages wait for an operator to requeue them (`authoring.py:429-445`). Saleor ADR-0028 point 3 keeps `COMPENSATION_FAILED` runs and runs with `DEAD` or `PENDING` messages for up to 90 days. ADR 0041 mentions only its 30-day figure. It also does not say that it departs from ADR 0020 decision 2, which keeps hot rows for the maximum deadline plus 5 days.
- **Also:** `steps/` and `trace/` are promised the same shape from the trail, but they return `http_status`, `retry_delay_ms`, `next`, `claimed_by`, signals and control events (`authoring.py:302-317`, `343-372`). The trail's listed content omits most of these. No activity sets `FlowSignal.consumed_at`, which `trace/` also returns.
- **Fix:** carry over the Saleor exceptions. Copy control events into the audit record. List the exact trail fields, or say which endpoint fields become empty. Say who sets `consumed_at`. Name the ADR 0020 change.

## Checked and found sound

- **The seam.** Swapping the dispatcher would not be enough: claims, waits and joins are Postgres rows. The port above the runner is the right place.
- **Pure core.** `conditions`, `expressions`, `paths`, `errors` and `schema.definition` import no Django. `http/retry.py` does read settings, clock and random, as the memlog says.
- **Forward actions.** The step row and the action's effect do commit in one transaction today, so receipts are the right replacement. The Postgres runner does send a request again after a stale claim, as TO-75 says.
- **Start path.** Permission, input validation, idempotency, admission limit (10,000), 429 with `Retry-After`, and inline runs staying on Postgres all match `service.start_run`.
- **Signals.** Buffering early signals and removing duplicates by row id fits `send_signal` and its unique constraint.
- **Outbox.** `queue_message` fits the existing table and relay. The relay must keep running on Temporal hosts, and its claim must not be filtered by runtime.
- **Fork limits.** Nested forks and signal waits inside branches are already rejected at publish, so "inside one fork" is a well-defined bound.
- **M-02.** Correct: `views.get_run` checks scope but not permission (`views.py:126-138`).
- **ADR 0020.** ADR 0041 correctly says the sealed trail is not built yet.

Not checked: Temporal and `@foblex/flow` version claims, sizing and cost figures, and the console code.
