# Flow engine: detached calls, bounded joins, action timeouts

**Tags:** flows, rule engine, resilience, async

ADRs 0013 to 0016 define the engine. Review against the first implementation found four gaps: a step cannot start work without waiting for it, a join with no timeout can hold a run for its whole deadline, an action's declared timeout is not enforced, and a registered action cannot easily be a class method.

## Decision

1. **A step can be detached.** An `action` or `request` step with `detach: true` starts the work as an independent child run and the parent moves on at once. The child has its own retries, deadline and failure record, and runs as the same principal. A child failure never fails the parent and never triggers compensation. A detached step returns nothing, so it cannot save values, route errors, or declare compensation. Starting the child is idempotent, so a parent that restarts does not start it twice.
2. **Every join has a deadline.** A join with no explicit timeout gets a default from settings. Joins can still be longer, up to the maximum wait. A hung branch can no longer hold a run until the run deadline.
3. **An action over its timeout fails.** Python cannot stop a running function, so the engine measures the call and, if it ran longer than declared, rolls back the action's database writes and fails the step with `ACTION_TIMEOUT`. Side effects outside the database are not undone. Long work belongs in a request step or a detached step.
4. **Class methods are registered, not named.** A flow still names only registered actions. A helper registers the public methods of a class under a prefix. A dotted path in a definition stays unsupported, so editing a flow cannot call arbitrary code.

## Alternatives

Fire-and-forget as a join policy keeps one mechanism and still makes the parent wait for the branch to finish.

A dotted `module.Class.method` in the flow is the most direct for authors and lets anyone who edits a flow run any callable in the process.

Killing a long action with a thread or process timeout is real enforcement and risks half-finished writes and leaked connections.

Requiring an explicit join timeout makes every flow state its limit and breaks every existing definition.

## Consequences

Detached work is visible only as separate runs linked to the parent. Cancelling a parent does not cancel its children; run cancellation is not built yet.

A detached call that fails is reported in its own run and event, not in the parent's output.

An action that exceeds its timeout has already used its time and resources; the timeout limits what the flow keeps, not what the worker spends.

Flows that detach run asynchronously, because the child is started by a worker.
