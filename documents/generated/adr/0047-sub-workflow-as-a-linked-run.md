# ADR 0047: Sub-workflow as a linked run

**Tags:** sub-workflow, composition, parallel

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-97, TO-98. Refines ADR 0015 decision 2. Replaces the `call_rule` name in ADR 0019 decision 8 with `subflow`.

## Context

Parallel branches and bounded loops work today. Calling one flow from another was decided in ADR 0015 and never built. Branches cannot contain waits or further parallel steps.

## Decision

1. A `subflow` step names a flow, maps its input, saves from its output, and can route on its outcome or on `SUBFLOW_FAILED`.
2. The child version is pinned when the parent is submitted. Only versions that are or were published can be pinned, so cycles are impossible and no draft can run.
3. The child is a normal `FlowRun` with its own graph, trail and compensation, linked to its parent. It starts only if its flow is enabled and the inherited principal has its run permission. The run graph opens it from the parent's node.
4. When the child ends, the transaction that ends it writes an internal signal for the parent. On Temporal this is not a child workflow.
5. `subflow` is allowed inside `parallel` and `for_each`. That gives nested parallel work without nested forks. A branch waiting for a child holds no worker.
6. A failed child undoes its own steps. If the parent fails later, a successful child is undone only by the step's own `compensate`. When a join, timeout or cancel ends the wait, the child is cancelled and the parent waits for it to end before it finishes or undoes anything.
7. Limits checked at submission: depth 3 and 1,000 runs in the worst case.
8. A flow with a `subflow` step is asynchronous.
9. A step that should not be waited for keeps using `detach`.

## Alternatives

- **Temporal child workflows.** Less code there, but the Postgres runtime needs another mechanism and the two would behave differently.
- **Copy the child's steps into the parent.** No extra run, but step limits, audit and the graph become hard to follow.
- **Let the parent undo the child's steps.** This was the earlier plan. It needs the child's saved values long after it ended, and a flow's author would not expect it.

## Consequences

- Each child counts as a run in sizing. A flow with three children is four runs.
- A fix to a child reaches its parents only when they are submitted again. The console lists affected parents.
- The Postgres runner must learn to park a branch while it waits for a child.
