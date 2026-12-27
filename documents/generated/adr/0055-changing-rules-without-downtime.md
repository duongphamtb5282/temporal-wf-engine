# ADR 0055: Changing rules without downtime

**Tags:** publishing, workers, operations, versions

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-120 to TO-122. Extends ADR 0039 and ADR 0045.

## Context

A flow is data, so a new formula or condition goes live by publishing a version, without a deploy. Two gaps remain. A version can be published before every worker has the action or function it needs, and its steps then fail with `ACTION_NOT_REGISTERED`. And because a run keeps its version, publishing a fix does not help runs already open on a faulty one. Today they can only be cancelled one at a time.

## Decision

1. Every process that can execute steps, web processes included, records what it can run: action names with a hash of their input and output models, formula functions and `semantics_version`. It refreshes this every 20 seconds. A process not seen for 60 seconds is ignored `[ASSUMPTION]`; hosts that run the engine from a schedule set a longer time.
2. Approving or restoring a version checks that every live process has everything the version and its pinned sub-workflows need. Otherwise it is refused with `WORKERS_NOT_READY`, naming what is missing and where. No live process also means refused. Submission shows the same result as a warning.
3. A process that lacks something an active version or an open run needs reports itself as not ready, so a rolling deploy or rollback stops while the old processes keep working. A host setting overrides this in an emergency.
4. An operator can list the open runs of a version, and cancel or replace them as one batch. The operator sees the count and the steps that would be undone, gives a reason, and confirms that list. It needs `rule_engine.operate` and is audited.
5. Replacing a run cancels it, waits for its undo steps, and starts a new run on the active version in the transaction that ends the old one. The new run has the same input, requester, correlation key and chain depth, a fresh deadline, and the key `replace:<old run id>`. It takes over the old run's concurrency key ahead of waiting runs. A repeat of the original request returns the new run.
6. Replacement is refused if the active version is the faulty one, still pins a faulty sub-workflow, or does not accept the old input. Children are replaced only through their parent.
7. A run is left alone and listed for a person if it has passed `no_return` or is already undoing. If its undo fails, no new run starts. A run that finished first is reported as finished.
8. The batch is stored in the database and worked through at a limited rate, 10 runs a second `[ASSUMPTION]`, so it continues after a crash.

## Alternatives

- **Check only the process that publishes.** Today's behaviour. During a rolling deploy it says yes too early.
- **Let steps wait until a worker has the action.** Hides a missing deploy as slow runs.
- **Move an open run to the new version.** Its finished steps may not exist there, and Temporal's replay would no longer match.

## Consequences

- A flow cannot be published in the middle of a deploy. Wait for it to finish.
- Rolling a worker image back may first need the earlier flow version restored.
- Replacing a run repeats its effects: a customer can see a refund and a second charge. Approvals already given must be given again.
- Finished runs are not corrected.
