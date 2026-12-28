"""Finds runs that are open here and gone in their runtime, and ends them (AD-4, ADR 0040).

To end a run by mistake is worse than to notice a lost one late. So a run is lost only if the
runtime itself says so, in good health for a while, and while it still knows most other runs."""

import logging
from dataclasses import dataclass, field
from functools import partial
from typing import Any

from django.db import transaction
from django.db.models import Q, QuerySet
from django.db.models.functions import Coalesce

from flow_common import clock
from flow_common import conf as engine_conf
from flow_core.audit import seal as audit
from flow_core.execution import finalize
from flow_core.execution import runtime as runtimes
from flow_core.models import STARTED_RUN_STATUSES, FlowRun, RuntimeOutage

from . import conf
from .claims import BATCH, Claim, claim, update_unlocked, within_budget

logger = logging.getLogger(__name__)

# Fewer missing runs than this are never too many, whatever their share.
FEWEST_TO_DOUBT = 3


@dataclass
class _Answers:
    seen: list[FlowRun] = field(default_factory=list)
    missing: list[FlowRun] = field(default_factory=list)
    # The runtime stopped answering before the last run.
    stopped_by: Exception | None = None


def reconcile(runtime: str) -> bool:
    """One batch. Return whether there was any. Raises the error of the runtime if it stops
    answering, and then ends no run."""
    if _was_out_lately(runtime):
        return False
    claims = within_budget(
        runtime,
        "check",
        conf.get("CHECKS_PER_SECOND"),
        lambda limit: [claim(FlowRun, partial(_stale, runtime), limit)],
    )
    if not any(each.pks for each in claims):
        return False
    [held] = claims
    asked_at = clock.now()
    answers = _look_up(runtime, FlowRun.objects.filter(pk__in=held.pks))
    _note_seen(held, answers.seen, asked_at)
    if answers.stopped_by is not None:
        raise answers.stopped_by
    if answers.missing and _may_be_lost(runtime, held, answers):
        for run in answers.missing:
            _end_one(run)
    return True


def _was_out_lately(runtime: str) -> bool:
    since = clock.now() - conf.seconds("CHECK_AFTER_SECONDS")
    lately = Q(ended_at__isnull=True) | Q(ended_at__gt=since)
    return RuntimeOutage.objects.filter(lately, runtime=runtime).exists()


def _open_runs(runtime: str) -> QuerySet[FlowRun]:
    """Those that the runtime has accepted, first the one that was not seen for longest. A run
    without that acknowledgement is not lost: it has not started. Uses ``flowrun_remote_seen``."""
    return (
        FlowRun.objects.exclude(runtime=engine_conf.POSTGRES_RUNTIME)
        .filter(runtime=runtime, status__in=STARTED_RUN_STATUSES, runtime_ack_at__isnull=False)
        .annotate(seen_at=Coalesce("heartbeat_at", "runtime_ack_at"))
        .order_by("seen_at")
    )


def _stale(runtime: str, limit: int) -> list[Any]:
    now = clock.now()
    nobody_works_on_it = Q(runtime_queued_at__isnull=True) | Q(runtime_queued_at__lte=now)
    stale = _open_runs(runtime).filter(
        nobody_works_on_it, seen_at__lte=now - conf.seconds("CHECK_AFTER_SECONDS")
    )
    return list(stale.values_list("pk", flat=True)[:limit])


def _look_up(runtime: str, runs: QuerySet[FlowRun]) -> _Answers:
    """``finalize_run`` ends the row before the runtime closes the run. So the rows of missing runs
    are read again after the runtime has answered, and those that ended are left out."""
    remote = runtimes.get_remote(runtime)
    answers = _Answers()
    gone = []
    for run in runs.defer("input", "vars", "output"):
        try:
            (answers.seen if remote.is_open(run) else gone).append(run)
        except (runtimes.RuntimeUnavailable, runtimes.RuntimeMisconfigured) as exc:
            refused = isinstance(exc, runtimes.RuntimeMisconfigured)
            level = logging.ERROR if refused else logging.WARNING
            logger.log(level, "Runtime %s did not look up run %s: %s", runtime, run.pk, exc)
            answers.stopped_by = exc
            break
        except Exception as exc:  # noqa: BLE001 - no runtime should raise it, and the next may work
            logger.error("Runtime %s cannot look up run %s: %s", runtime, run.pk, _kind(exc))
    if gone:
        still_open = _open_runs(runtime).filter(pk__in=[run.pk for run in gone])
        known = set(still_open.values_list("pk", flat=True))
        answers.missing = [run for run in gone if run.pk in known]
    return answers


def _note_seen(held: Claim, seen: list[FlowRun], at: Any) -> None:
    rows = held.still_held([run.pk for run in seen])
    update_unlocked(rows, heartbeat_at=at, runtime_queued_at=None)


def _may_be_lost(runtime: str, held: Claim, answers: _Answers) -> bool:
    """False if so many runs are missing that the runtime was more likely restored without them.

    Few runs are due at a time. So that they can be judged, others are looked up as well."""
    seen, missing = len(answers.seen), len(answers.missing)
    room = BATCH - seen - missing
    if room > 0:
        others = _look_up(runtime, _open_runs(runtime).exclude(pk__in=held.pks)[:room])
        if others.stopped_by is not None:
            raise others.stopped_by
        seen, missing = seen + len(others.seen), missing + len(others.missing)
    looked_up = seen + missing
    if missing < FEWEST_TO_DOUBT or missing <= conf.get("MAX_LOST_SHARE") * looked_up:
        return True
    logger.error(
        "Runtime %s does not know %d of %d open runs. It may have lost its memory, so none of them"
        " was ended.",
        runtime,
        missing,
        looked_up,
    )
    return False


def _end_one(run: FlowRun) -> None:
    """An error here must not keep the other runs open. This one is looked up again later."""
    try:
        if _end_as_lost(run):
            logger.error("Runtime %s has lost run %s.", run.runtime, run.pk)
    except Exception as exc:  # noqa: BLE001
        logger.error("Run %s is lost and cannot be ended: %s", run.pk, _kind(exc))


def _end_as_lost(run: FlowRun) -> bool:
    """End it unless anything happened to it since it was read. A run that is locked has a step
    under way, so somebody still works on it."""
    with transaction.atomic():
        current = (
            FlowRun.objects.select_for_update(of=("self",), skip_locked=True)
            .select_related("flow", "version")
            .filter(
                pk=run.pk,
                status=run.status,
                runtime_ack_at=run.runtime_ack_at,
                heartbeat_at=run.heartbeat_at,
            )
            .first()
        )
        if current is None:
            return False
        finalize.end_lost_run(current, trail=audit.trail_of_receipts(current))
    return True


def _kind(exc: Exception) -> str:
    """The text of an unexpected error can quote values."""
    return type(exc).__name__
