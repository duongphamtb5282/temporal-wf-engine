"""How many sweepers share the work for one runtime.

A claim is a short transaction. It takes from the budget of the runtime, which all sweepers share,
and holds the rows back for ``CLAIM_SECONDS`` by moving their place in the queue. So no lock is held
while a runtime is called, and the rows of a sweeper that dies come back by themselves. A row that
another transaction has locked is skipped, because the sweeper must never wait for one."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from django.db import transaction
from django.db.models import QuerySet

from flow_common import clock
from flow_core.models import FlowRun, FlowSignal, RuntimeBudget

# Longer than it takes to make ``BATCH`` calls of one second each.
CLAIM_SECONDS = 60
BATCH = 50
# At most the work of one second at once.
_BURST = timedelta(seconds=1)
# A budget that is used up for longer comes from a process with a wrong clock.
_IMPLAUSIBLE = timedelta(minutes=1)

Model = type[FlowRun] | type[FlowSignal]


@dataclass(frozen=True)
class Claim:
    model: Model
    pks: tuple[Any, ...]
    until: datetime

    def still_held(self, pks: list[Any]) -> QuerySet:
        """Without those that have a new place meanwhile, for example after a cancel."""
        return self.model.objects.filter(pk__in=pks, runtime_queued_at=self.until)

    def give_back(self, pks: list[Any]) -> None:
        """For rows that were not tried. They go to the front again."""
        update_unlocked(self.still_held(pks), runtime_queued_at=None)


def claim(model: Model, find: Callable[[int], list[Any]], limit: int) -> Claim:
    """Hold back at most ``limit`` of the rows that ``find`` gives. Call in ``budget``."""
    until = clock.now() + timedelta(seconds=CLAIM_SECONDS)
    found = find(limit) if limit > 0 else []
    held = set(update_unlocked(model.objects.filter(pk__in=found), runtime_queued_at=until))
    return Claim(model, tuple(pk for pk in found if pk in held), until)


def within_budget(
    runtime: str, work: str, rate: float, take: Callable[[int], list[Claim]]
) -> list[Claim]:
    """What ``take`` claims if it is told how many rows the budget allows now."""
    row, _ = RuntimeBudget.objects.get_or_create(
        runtime=runtime, work=work, defaults={"used_until": clock.now()}
    )
    with transaction.atomic():
        budget = RuntimeBudget.objects.select_for_update().get(pk=row.pk)
        now = clock.now()
        plausible = budget.used_until <= now + _IMPLAUSIBLE
        begin = max(budget.used_until, now) if plausible else now
        # Rounded, or a time that cannot be stored exactly would cost a whole row.
        allowed = int(round((now + _BURST - begin).total_seconds() * rate, 3))
        if allowed < 1:
            return []
        claims = take(min(allowed, BATCH))
        used = sum(len(each.pks) for each in claims)
        if used:
            budget.used_until = begin + timedelta(seconds=used / rate)
            budget.save(update_fields=("used_until",))
    return claims


def update_unlocked(rows: QuerySet, **values: Any) -> list[Any]:
    """Update the rows that nobody has locked, and return their keys. A step that is under way
    locks its run, for up to a minute."""
    with transaction.atomic():
        free = list(
            rows.select_for_update(skip_locked=True, no_key=True).values_list("pk", flat=True)
        )
        rows.model.objects.filter(pk__in=free).update(**values)
    return free
