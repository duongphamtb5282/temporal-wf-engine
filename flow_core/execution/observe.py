"""How far a run has come, from whatever knows it (ADR 0043): its step rows on Postgres, the query
of an open run on a runtime of its own, the sealed trail of a finished one."""

from dataclasses import dataclass

from flow_common import conf

from ..audit import seal as audit
from ..domain.semantics.trail import Trail
from ..models import (
    TERMINAL_BRANCH_STATUSES,
    TERMINAL_RUN_STATUSES,
    BranchStatus,
    FlowAudit,
    FlowRun,
    RunStatus,
)
from . import runtime as runtimes


@dataclass(frozen=True)
class Observation:
    trail: Trail
    open: tuple[runtimes.OpenStep, ...] = ()
    # False if the steps could not be read now. The run row is still correct.
    live: bool = True


def observe(run: FlowRun) -> Observation:
    if run.status in TERMINAL_RUN_STATUSES:
        record = FlowAudit.objects.filter(run_id=run.pk).first()
        return Observation(audit.read_trail(record) if record else Trail())
    if run.runtime == conf.POSTGRES_RUNTIME:
        way = audit.recorded(run)
        return Observation(way, _from_rows(run, way))
    if run.status == RunStatus.QUEUED or run.runtime_ack_at is None:  # not started there yet
        return Observation(Trail())
    try:
        state = runtimes.get_remote(run.runtime).describe(run)
    except (runtimes.RuntimeUnavailable, runtimes.RuntimeMisconfigured, runtimes.RunClosed):
        return Observation(Trail(), live=False)
    return Observation(state.trail, state.open)


def _from_rows(run: FlowRun, way: Trail) -> tuple[runtimes.OpenStep, ...]:
    """A Postgres run keeps where it stands in its row and in the rows of its branches. When that
    step began is not kept, so ``since_ms`` is -1."""
    latest = {(each.branch, each.step): each.status for each in way.steps if each.kind == "FORWARD"}

    def standing(branch: str, step: str, waiting: bool, attempt: int) -> runtimes.OpenStep:
        status = "WAITING" if waiting else "RUNNING"
        if latest.get((branch, step)) == "RETRYING":
            status = "RETRYING"
        return runtimes.OpenStep(step, status, branch=branch, attempt=attempt, since_ms=-1)

    if run.status == RunStatus.FORKED:
        rows = run.branches.exclude(status__in=(*TERMINAL_BRANCH_STATUSES, BranchStatus.HELD))
        return tuple(
            standing(
                f"{row.step_key}:{row.branch_key}",
                row.current_step,
                row.status == BranchStatus.WAITING,
                row.step_attempt,
            )
            for row in rows
        )
    retrying = latest.get(("", run.current_step)) == "RETRYING"
    if run.status in (RunStatus.RUNNING, RunStatus.WAITING) or retrying:
        waiting = run.status == RunStatus.WAITING
        return (standing("", run.current_step, waiting, run.step_attempt),)
    return ()
