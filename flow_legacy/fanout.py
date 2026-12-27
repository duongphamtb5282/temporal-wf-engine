"""Fork and join. Branches are rows; a join is evaluated whenever one of them settles.

Lock order is always run row first, then branch rows, so two branches settling together
cannot deadlock.
"""

from typing import Any

from django.db import transaction
from django.db.models import Count, Q

from flow_common import clock, conf
from flow_core.domain.schema.definition import ForEachStep, parse_definition
from flow_core.domain.semantics import forks
from flow_core.domain.semantics.forks import BranchOutcome
from flow_core.domain.semantics.joins import JoinCounts, evaluate_join
from flow_core.models import (
    TERMINAL_BRANCH_STATUSES,
    BranchStatus,
    FlowBranchRun,
    FlowRun,
    JoinState,
)

from .dispatch import schedule


def plan_fork(
    run_vars: dict[str, Any], run_input: dict[str, Any], step_key: str, step: Any
) -> list[FlowBranchRun]:
    """Return unsaved branch rows for a parallel or for_each step. Workers claim branches in
    the order of ``item_index``."""
    return [
        FlowBranchRun(
            step_key=step_key,
            branch_key=branch.name,
            item_index=branch.index,
            current_step=branch.start,
            vars=branch.vars,
            status=BranchStatus.HELD if branch.held else BranchStatus.PENDING,
        )
        for branch in forks.plan(step, run_input, run_vars, max_items=conf.get("MAX_ITEMS"))
    ]


def _counts(run_pk, step_key: str) -> JoinCounts:
    rows = FlowBranchRun.objects.filter(run_id=run_pk, step_key=step_key).aggregate(
        total=Count("pk"),
        succeeded=Count("pk", filter=Q(status=BranchStatus.SUCCEEDED)),
        failed=Count("pk", filter=Q(status=BranchStatus.FAILED)),
        cancelled=Count("pk", filter=Q(status=BranchStatus.CANCELLED)),
    )
    return JoinCounts(**rows)


def cancel_branches(run_pk, step_key: str | None = None) -> None:
    """Stop branches that have not started and ask running ones to stop at their next step."""
    queryset = FlowBranchRun.objects.filter(run_id=run_pk)
    if step_key is not None:
        queryset = queryset.filter(step_key=step_key)
    queryset.filter(
        status__in=[BranchStatus.HELD, BranchStatus.PENDING, BranchStatus.WAITING]
    ).update(status=BranchStatus.CANCELLED, cancel_requested=True, finished_at=clock.now())
    queryset.filter(status=BranchStatus.RUNNING).update(cancel_requested=True)


def _promote_held(run_pk, step_key: str, concurrency: int) -> list[str]:
    active = FlowBranchRun.objects.filter(
        run_id=run_pk,
        step_key=step_key,
        status__in=[BranchStatus.PENDING, BranchStatus.RUNNING, BranchStatus.WAITING],
    ).count()
    room = concurrency - active
    if room <= 0:
        return []
    held = list(
        FlowBranchRun.objects.filter(run_id=run_pk, step_key=step_key, status=BranchStatus.HELD)
        .order_by("item_index")
        .values_list("pk", flat=True)[:room]
    )
    FlowBranchRun.objects.filter(pk__in=held).update(status=BranchStatus.PENDING)
    return [str(pk) for pk in held]


def lock_run(run_pk) -> FlowRun:
    return FlowRun.objects.select_for_update().get(pk=run_pk)


def settle_after_branch_change(run: FlowRun, step_key: str) -> None:
    """Called inside a transaction with ``run`` locked, after a branch reached a final state."""
    if run.join_state != JoinState.OPEN or run.current_step != step_key:
        return
    step = parse_definition(run.version.definition).steps[step_key]
    if isinstance(step, ForEachStep):
        for pk in _promote_held(run.pk, step_key, step.concurrency):
            schedule("branch", pk)
    decision = evaluate_join(step.join, _counts(run.pk, step_key))
    if decision == "open":
        return
    cancel_branches(run.pk, step_key)
    FlowRun.objects.filter(pk=run.pk, join_state=JoinState.OPEN).update(
        join_state=JoinState.CLOSED, resume_at=clock.now()
    )
    schedule("run", run.pk)


def finish_branch(branch: FlowBranchRun, epoch: int, status: str, error_code: str = "") -> None:
    """Move a branch to a final state fenced by ``epoch``, then settle the join. Atomic."""
    with transaction.atomic():
        run = lock_run(branch.run_id)
        updated = FlowBranchRun.objects.filter(pk=branch.pk, claim_epoch=epoch).update(
            status=status,
            error_code=error_code,
            vars=branch.vars,
            finished_at=clock.now(),
            resume_at=None,
        )
        if updated != 1:
            raise StaleBranchClaim(str(branch.pk))
        settle_after_branch_change(run, branch.step_key)


class StaleBranchClaim(Exception):
    pass


def branch_outcomes(run_pk, step_key: str) -> list[BranchOutcome]:
    """How the branches of a fork stand, in the order in which they started."""
    rows = FlowBranchRun.objects.filter(run_id=run_pk, step_key=step_key)
    return [
        BranchOutcome(row.branch_key, row.item_index, row.status, row.error_code, row.vars)
        for row in rows.order_by("item_index", "pk")
    ]


def has_running_branches(run_pk) -> bool:
    return FlowBranchRun.objects.filter(run_id=run_pk, status=BranchStatus.RUNNING).exists()


def all_branches_final(run_pk) -> bool:
    return (
        not FlowBranchRun.objects.filter(run_id=run_pk)
        .exclude(status__in=TERMINAL_BRANCH_STATUSES)
        .exists()
    )
