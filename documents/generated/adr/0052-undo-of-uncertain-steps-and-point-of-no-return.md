# ADR 0052: Undo of uncertain steps and the point of no return

**Tags:** saga, compensation, resilience

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-112 to TO-114. Extends AD-9.

## Context

A failed run undoes its completed steps in reverse order. The code selects only steps recorded as `SUCCEEDED`. A request that timed out may still have taken effect, and it is never undone. The same happens when a request succeeds but its answer cannot be used. An action whose `save` fails is committed and recorded as failed. The engine also undoes everything, even when a later step made that wrong: refunding an order that has already shipped. Undo steps try 5 times, so a service outage of a few minutes can leave a run half undone.

## Decision

1. A request that can change something has failed for certain only if every attempt was not sent, or was refused with a 4xx other than 408. Any other failure leaves it uncertain, including a lost worker, `RUN_ABANDONED`, and a success whose answer could not be used. Before undo starts, every `SENT` receipt (ADR 0054) becomes `UNKNOWN`. An action whose `save` fails is rolled back.
2. `confirm` is an optional GET on a request step. If it finds the result, the step succeeds with the saved values. Otherwise the step fails as it does now, and is marked unknown. `confirm` is asked again before an unknown step is undone, with the undo's retry limits.
3. Undo covers steps that succeeded and steps marked unknown. An undo must accept that there is nothing to undo. Submission requires `confirm` when `compensate` uses a value the same step saves. If the service definitely says the result does not exist and the undo needs a saved value, that undo is skipped.
4. `no_return: true` marks a step on the main path, not inside a branch or loop. After it succeeds, nothing is undone and cancel is refused with 409. A later failure or deadline ends the run `FAILED`, marked for attention. Submission requires later requests to be safe to repeat, and `confirm` on a request marked `no_return`. If such a request is still uncertain, nothing is undone and the run ends the same way. A `subflow` step whose child contains `no_return` must be marked `no_return` as well. A child that fails after its own `no_return` reports this, and the parent then counts as past it.
5. Every step with an effect declares `compensate`, `no_return`, or `undo: "none"` with a reason. The rule applies to newly submitted versions, and approvers see the reasons.
6. Undo steps retry for up to 24 hours while the service is unavailable, at most 5 minutes apart. Then, or after a definite refusal, the run ends `COMPENSATION_FAILED` and the remaining steps are left for an operator.
7. This is flow behaviour, so it is the same on both runtimes and is selected by `semantics_version`. Published versions keep the old behaviour.

## Alternatives

- **Undo only confirmed steps.** Today's behaviour. It loses money silently.
- **Continue undoing after one undo fails.** Leaves less behind, but may undo a step whose dependants still stand.
- **Always go forward.** Not possible when a step is refused for good.

## Consequences

- Some undo calls are made for things that never happened. Services must answer them without an error, or the step needs `confirm`.
- A late request can still arrive after its undo. Services that support idempotency keys should be marked `idempotent`, which avoids the case.
- Work is visible to others before it is undone.
