# Adversarial review: workflow platform (AD-19 to AD-30)

Date: 2026-12-26. Documents and code read only. No service or test was run; one formula was parsed with Python `ast`.
Verdict: **not ready for /plan**. 2 critical, 7 high, 3 medium. Every fix is a rule or wording change, not a redesign.

"Verified" means read directly in the code or documents. "Inferred" means it follows from them but nothing is built to prove it. Code paths are relative to `rule_engine/`. "Platform" is `architecture/workflow-platform.md`.

## Findings

### 1. CRITICAL: a compose-only author reaches a raw request or action through `subflow.compensate`
- **Where:** AD-21, AD-25; ADR 0047 decision 6; Platform 2.1.
- **Verified:** AD-21 lets `compose` use `subflow` and filters by step type only. AD-25 gives that step its own `compensate`. A compensation today is a raw action or a raw request (`schema/definition.py:136-151`). It runs with no permission check (`engine/runner.py:985-1018`; the forward path does check, `runner.py:529`), and AD-10 keeps it that way.
- **Sequence:** the author adds a `subflow` to any harmless child, with `compensate: {type: request, connector: payments, method: POST, ...}`, then an `end` step with an `error_code`. Every step type is allowed, so submission passes. Each run fails on purpose, and compensation sends the raw request. An action there runs even if the caller lacks its permission.
- **Second route (inferred):** a template parameter limited to `choices: [approved, refused]` accepts a reference such as `$.input.text`. Its value is unknown at submission, and no rule checks it at run time.
- **Fix:** AD-21: "The check covers every nested part of a step, including `compensate`. With `compose`, a `compensate` must be a predefined step. A client-supplied `origin` is refused." AD-20: "A parameter given as a reference is checked against its type and choices when the step runs."

### 2. CRITICAL: an engineer can approve their own Git change with default settings
- **Where:** AD-23; ADR 0045 decision 9.
- **Verified (documents):** the approver must not be the submitter or an editor of the draft. A Git flow is submitted by the deployment identity with the commit id. No rule records the commit's author as submitter or editor.
- **Sequence:** Ann has `author` and `approve`. She commits a flow file, and CI runs `rule_engine_flows apply`. The submitter is `ci-bot`; `FlowDraftEditor` is `ci-bot` or empty. Ann approves. Every rule is met and one person has published. `TRUST_GIT_REVIEW=off` does not help.
- **Also verified:** `REQUIRE_APPROVAL` (ADR 0045 consequences) and `TRUST_GIT_REVIEW` both contradict AD-23 "nothing goes live without a second person" and Platform section 9 "no path to publish alone". The spine names neither.
- **Fix:** AD-23: "For Git flows, the authors of all commits since the last published version are recorded as editors, mapped to host users. If one cannot be mapped, submission is refused." Name both settings in AD-23 as the only exceptions.

### 3. HIGH: starting a child has no stated checks
- **Where:** AD-25; ADR 0047 decision 2.
- **Verified:** `start_run` checks `enabled` and `run_permission`, and starts only `active_version` (`engine/service.py:214-221`). A pinned child cannot use it as it is, and no rule says which checks remain. ADR 0047 requires only that the version "already exists". Drafts exist and are edited in place (`authoring.py:215-221`). Request steps check no permission (`runner.py:546-558`), so `run_permission` is the only gate on a flow made of requests.
- **Sequences:** (a) the parent pins child v5 while it is a draft; the parent is approved; v5 is edited; unapproved content runs. (b) A caller without the `refund` flow's `run_permission` starts a parent that calls it. (c) An operator disables a harmful child; parents keep starting it. (d) AD-25 makes the child inherit the runtime, while AD-2 says `Flow.runtime` chooses it. A child on `postgres` never had the AD-8 history check, then runs on Temporal.
- **Fix:** AD-25: "Only a version that is or was published can be pinned. Starting a child checks the child's `enabled` and `run_permission` against the inherited principal; failure is `SUBFLOW_FAILED`. AD-8 is checked for every pinned child when the parent is submitted or changes runtime." Add the inherited runtime as an exception to AD-2.

### 4. HIGH: `run_as` lets an author borrow any application's authority
- **Where:** AD-24, AD-23; ADR 0046 decision 4; Platform 3.2.
- **Verified:** no rule says who may choose `run_as`, that the identity belongs to the trigger's scope, or where its permissions come from. The loader hook takes only kind and id, not scope (`runner.py:1024-1032`), and defaults to `None` (`conf.py:46`); the run then uses permissions stored at start.
- **Sequence:** an author in scope A sets `run_as` to a powerful application, possibly of scope B, and maps event fields into a flow whose action that author may not call. The action check passes for the application. Later a compose-only author changes that flow, and the new steps also run with that authority.
- **Fix:** AD-24: "`run_as` must be an application of the event's resolved scope, from a host allowlist. The submitter needs permission to act as it. Its permissions are loaded for that scope at each start; without `PRINCIPAL_LOADER`, triggers are refused." Show `run_as` and its permissions to approvers of the trigger and of the flow.

### 5. HIGH: a child whose branch is cancelled keeps running and is never undone
- **Where:** AD-25 against AD-17; ADR 0047 decisions 4 to 6.
- **Verified:** AD-25 cancels children only when the parent is cancelled. A decided join or a join timeout immediately marks waiting branches `CANCELLED` (`engine/fanout.py:115-123, 159, 800`). Undo considers only steps recorded as succeeded (`runner.py:475-482`). AD-17 waits for "branch activity", and a waiting child is not an activity.
- **Sequence:** an `any` join has branch A (fast) and branch B (`subflow: reserve-stock`). A wins and B is cancelled. The child still completes and reserves stock. The parent then fails; B's step never succeeded, so its `compensate` does not run. The same happens when a child has succeeded but its signal is unread as the parent is cancelled or reaches its deadline.
- **Inferred:** a child's last transaction holds its own row and then needs the parent's; a parent cancel holds its own row and then needs the child's. With no lock order, this can deadlock.
- **Fix:** AD-25: "When a branch, join timeout, deadline or cancel ends the wait, the child is cancelled. The parent does not finalise or compensate until that child is terminal. A child that succeeded anyway counts as a completed step for undo. Lock order is parent, then child." Extend AD-17 to match.

### 6. HIGH: enforcement in the service does not stop the admin site
- **Where:** AD-23, "so no endpoint, admin page or command can skip it".
- **Verified:** the admin saves models directly and never calls the service. `active_version`, `enabled` and `run_permission` are editable on `Flow`, and `status` and `definition` on `FlowVersion` (`admin.py:6-14`). The model guard blocks only a changed definition on a non-draft (`models.py:56-65`). `start_run` does not check the version's status (`service.py:217-219`).
- **Sequence:** a staff user sets `active_version` to a draft in the admin. The next start runs it, with no approval and no `FlowChangeEvent`.
- **Fix:** AD-23: "Lifecycle fields are read-only in the admin. `start_run` refuses a version that is not published with an approval matching its hash. A database constraint or trigger protects both." Also state who may re-enable a disabled flow and who may change `run_permission`; no rule covers either.

### 7. HIGH: connectors change what an approved flow does, without approval
- **Where:** AD-23; TO-91 "No way to publish something else than what was approved".
- **Verified:** a request step stores only the connector's name (`definition.py:98`). `save_connector` updates `base_url`, methods, paths and auth in place (`service.py:145-180`), and so does the admin (`admin.py:17-19`). AD-23 covers `StepTemplate`, `FlowTrigger` and `EventSource`, not connectors. ADR 0048 records connector changes but asks nobody to approve them.
- **Sequence:** a flow is approved with connector `payments`. One person changes its `base_url`. Every live flow now sends credentials and order ids elsewhere, and the approved hash still matches.
- **Fix:** add `FlowConnector` to the AD-23 list, with secret rotation as an audited single-person action. Reword TO-91 to cover the definition only, since action code also changes with each deploy.

### 8. HIGH: append-only audit conflicts with purge, and scope deletion has no rule
- **Where:** AD-27; ADR 0048 decisions 4, 7 and 8; ADR 0041 decision 4.
- **Verified:** `FlowControlEvent.run` is `CASCADE` (`models.py:354`). ADR 0041 deletes finished run rows after 7 days; ADR 0048 keeps control events for 13 months. The documents fix the `FlowVersion` cascade but not this one.
- **Sequence:** an operator cancels a run. Seven days later the purge deletes it, and Django also deletes its control event. With AD-27's grants the database refuses, so the whole batch fails each time. If the purge role has the right, the audit record is gone after 7 days.
- **Also verified:** no document says what happens to audit, versions and anchors when a tenant is deleted. AD-27 says versions are "never deleted"; ADR 0048 says "as long as an audit record names them".
- **Fix:** AD-27: "Audit records hold run, flow and parent ids as plain values, not foreign keys." Add a rule for scope deletion: what goes, what stays, which role does it and how anchors stay checkable. Use the ADR 0048 wording for versions.

### 9. HIGH: the loop guard stops normal traffic and misses real loops
- **Where:** AD-26; Platform sections 9 and 10.
- **Verified:** `correlation` is optional, and a flow without it stores an empty key (`service.py:242-245`). The guard counts starts per correlation key. Section 9 expects 1,000 events a second with 5% matched, about 50 starts a second. `chain_depth` is not in the data model (Platform section 7).
- **Sequences:** (a) a flow has no `correlation`. All runs share the empty key, and the trigger pauses at the 11th event in a minute. If a builder skips empty keys instead, there is no guard. (b) A flow waits 10 seconds and then updates its row: 6 starts a minute, forever. CDC events carry no depth header, so depth never grows. (c) After a trigger pauses, no rule says whether its events are skipped or held. The consumer keeps committing, so they are lost.
- **Fix:** AD-26: "A `START` trigger needs a flow with `correlation`; an empty value rejects the event. Add a second limit per key per day. Depth is stored on the run, set by the engine and passed to children. A paused trigger records the position where it stopped, for replay." State openly that slow CDC loops are limited, not prevented.

### 10. MEDIUM: pausing and maximum age work against each other, and one tenant can stop all
- **Where:** AD-24; Platform section 10; ADR 0046 decisions 8 and 9.
- **Verified:** 429 is counted per scope (`service.py:277-290`), but AD-24 pauses the whole partition, and one topic may serve many scopes. Section 10 says an operator replays events skipped for age, yet AD-24 skips every event older than that age, with no exception.
- **Sequences:** (a) tenant A has 10,000 pending runs; tenant B's events on that partition wait. (b) The pause outlasts the maximum age; the waiting events are then skipped, although AD-24 says "never skips". (c) After a long outage the operator replays and the events are skipped again. If a builder exempts replay, events handled before the outage start twice, because their keys were purged with their runs.
- **Fix:** AD-24: "On 429 for one scope, that scope's events are recorded for replay after a bounded wait; only a database outage pauses the partition. Age is measured when the event is first read. An age-exempt replay takes only positions listed in `EventRejection`."

### 11. MEDIUM: two builders can store and approve triggers differently
- **Where:** AD-23, AD-24; Platform section 7; ADR 0046 decision 3.
- **Verified:** AD-23 ties a flow approval to "the expanded definition and its trigger settings", and also gives `FlowTrigger` its own process. The data model has no version or status for triggers or sources, and `FlowReview` points only to a flow version.
- **Sequence:** builder A puts triggers inside the flow hash, so a trigger edit needs a new flow version and a restore brings old triggers back. Builder B approves triggers separately, so a restore leaves the new trigger pointing at the old flow. If triggers are edited in place, the unapproved edit is live during review. The key "derived from the trigger" also changes if each version gets a new id, so a re-sent event starts a second run.
- **Also open:** `SIGNAL` wakes "the open run" with a key, but several can be open (TO-95), and no rule picks one, all or none.
- **Fix:** AD-23: "Triggers and sources have their own versions and approvals; a flow's hash excludes them." AD-24: "The key uses the trigger's permanent id. `SIGNAL` goes to every open run of the named flow with that key." Add `FlowTriggerVersion` and `EventSourceVersion`.

### 12. MEDIUM: the documented formulas cannot be parsed
- **Where:** Platform 2.2; ADR 0044 decision 7; AD-22 "grow only by named, pure functions".
- **Verified:** formulas are parsed with Python `ast` (`expressions.py:83`). `if(total > 1000, ...)` raises `SyntaxError`, because `if` is a keyword. `days_between(input.ordered_at, run.started_at)` uses attribute access, which is refused (`expressions.py:18-44, 91-92`). Paths have no `run` root (`paths.py:6`), and runs have `created_at`, not `started_at` (`models.py:182`). List arguments for `sum` and `count` also fail, because a name must be a single value (`expressions.py:149-151`).
- **Sequence:** a builder follows AD-22 and adds functions only. Both examples in the design still fail.
- **Fix:** rename `if` to `when` or `if_else`. AD-22: "Also allowed: the read-only names `input.x`, `vars.x` and `run.started_at`, and list names as arguments of `sum` and `count`. `run.started_at` is the run's `created_at`."

## Checked and sound

- **Repeated events:** committing the offset after the database, plus the unique key `(flow, idempotency_key)` (`models.py:187`), covers a crash between the two. AD-24 correctly overrides today's conflict error for changed input (`service.py:329-332`). Our own relay sends a stable `message-id` (`outbox.py:86`).
- **Child ends before the parent waits:** signals are stored and checked again after parking (`runner.py:743-748`), so this works in principle. Branches have no `awaiting_signal` column; ADR 0047 already says the runner must learn this.
- **Cycles between sub-workflows:** impossible once finding 3 limits pins to published versions.
- **Forged child result:** the public signal endpoint accepts only signals an `await_signal` step names (`service.py:365-371`), so a reserved internal name is safe.
- **Raw step types sent by a compose author:** checking the unexpanded draft on the server is the right place. Finding 1 is about nested parts.
- **Child purge order:** keeping the child row until the parent ends is enough for the result handoff.
- **Claims about today's code:** correct for one-person publishing, no Kafka consumer, no metrics, and the refusal of waits and forks inside branches (`schema/validate.py:331`). The designer source has none of `for_each`, `await_signal`, `on_error`, `compensate` or `quorum`.

## Not checked

Debezium's event identity on re-send, library versions, cost figures, and the C4 images. The documents already mark the first as an assumption.
