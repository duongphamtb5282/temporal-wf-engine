"""Tells a runtime again what it has not acknowledged (AD-4, AD-35).

Within a scope the oldest row comes first. Between scopes each has one row taken before any has a
second, so a scope with one row does not wait for a scope with 10,000."""

from functools import partial
from typing import Any

from django.db import connection

from flow_common import clock
from flow_core.execution.delivery import Delivery, Message, acknowledge, deliver
from flow_core.execution.runtime import RuntimeUnavailable
from flow_core.models import STARTED_RUN_STATUSES, TERMINAL_RUN_STATUSES, FlowRun, FlowSignal

from . import conf
from .claims import Claim, Model, claim, within_budget

_TOLD = (Delivery.ACKNOWLEDGED, Delivery.CLOSED)
_ALL_WOULD_FAIL = (Delivery.UNAVAILABLE, Delivery.MISCONFIGURED)

_STATUSES = ", ".join(f"'{status.value}'" for status in STARTED_RUN_STATUSES)

# Jumps from scope to scope in the index, then takes the first rows of each. The conditions are
# those of the indexes ``flowrun_remote_untold`` and ``flowsignal_remote_untold``.
# If not all scopes fit in, chance decides, so that none has to wait for ever.
_FAIR = """
WITH RECURSIVE scopes AS (
    (SELECT scope FROM {table} WHERE runtime = %(runtime)s AND {untold} ORDER BY scope LIMIT 1)
    UNION ALL
    SELECT following.scope FROM scopes CROSS JOIN LATERAL (
        SELECT scope FROM {table}
        WHERE runtime = %(runtime)s AND {untold} AND scope > scopes.scope ORDER BY scope LIMIT 1
    ) AS following
)
SELECT turn.id FROM scopes CROSS JOIN LATERAL (
    SELECT first.id, row_number() OVER (ORDER BY first.place) AS number FROM (
        SELECT {table}.id, {place} AS place FROM {table} {join}
        WHERE {table}.runtime = %(runtime)s AND {untold} AND {table}.scope = scopes.scope
          AND {place} <= %(before)s
        ORDER BY {place} LIMIT %(limit)s / (SELECT count(*) FROM scopes) + 1
    ) AS first
) AS turn
ORDER BY turn.number, random() LIMIT %(limit)s
"""
_RUNS = _FAIR.format(
    table="flow_core_flowrun",
    untold=f"flow_core_flowrun.runtime <> 'postgres' AND status IN ({_STATUSES})"
    " AND (runtime_ack_at IS NULL OR (cancel_ack_at IS NULL AND cancel_requested))",
    place="COALESCE(runtime_queued_at, created_at)",
    join="",
)
# The runtime must not hear of a run that still waits for its key.
_SIGNALS = _FAIR.format(
    table="flow_core_flowsignal",
    untold="flow_core_flowsignal.runtime <> 'postgres'"
    " AND flow_core_flowsignal.runtime_ack_at IS NULL",
    place="COALESCE(flow_core_flowsignal.runtime_queued_at, received_at)",
    join="JOIN flow_core_flowrun AS run"
    " ON run.id = flow_core_flowsignal.run_id AND run.status <> 'QUEUED'",
)
_RELATED = {FlowRun: ("version", "flow"), FlowSignal: ("run__version", "run__flow")}


def resend(runtime: str) -> bool:
    """One batch. Return whether there was any. Raises ``RuntimeUnavailable`` if the runtime does
    not take anything now, which ``deliver`` has logged."""
    claims = within_budget(
        runtime, "resend", conf.get("RESENDS_PER_SECOND"), partial(_take, runtime)
    )
    for position, each in enumerate(claims):
        if not _tell_all(each):
            for untouched in claims[position + 1 :]:
                untouched.give_back(list(untouched.pks))
            raise RuntimeUnavailable(runtime)
    return any(each.pks for each in claims)


def _take(runtime: str, limit: int) -> list[Claim]:
    """Half of it is kept for signals, so that neither kind waits for the end of the other. Runs get
    what signals leave."""
    runs = claim(FlowRun, partial(_find, _RUNS, runtime), (limit + 1) // 2)
    signals = claim(FlowSignal, partial(_find, _SIGNALS, runtime), limit - len(runs.pks))
    left = limit - len(runs.pks) - len(signals.pks)
    if not runs.pks or not left:
        return [runs, signals]
    return [runs, signals, claim(FlowRun, partial(_find, _RUNS, runtime), left)]


def _find(query: str, runtime: str, limit: int) -> list[Any]:
    before = clock.now() - conf.seconds("RESEND_AFTER_SECONDS")
    with connection.cursor() as cursor:
        cursor.execute(query, {"runtime": runtime, "before": before, "limit": limit})
        return [pk for (pk,) in cursor.fetchall()]


def _tell_all(held: Claim) -> bool:
    """False if the runtime does not take anything now. Then the rest goes back to the front, but
    not the row that failed: it may be the reason, and must not come first again and again."""
    rows = _read(held.model, held.pks)
    for position, pk in enumerate(held.pks):
        if pk not in rows:  # deleted meanwhile
            continue
        came_of_it = _tell(rows[pk])
        if came_of_it is Delivery.HELD:
            held.give_back([pk])
        elif came_of_it in _ALL_WOULD_FAIL:
            held.give_back(list(held.pks[position + 1 :]))
            return False
    return True


def _read(model: Model, pks: tuple[Any, ...]) -> dict[Any, FlowRun | FlowSignal]:
    return model.objects.select_related(*_RELATED[model]).in_bulk(pks)


def _tell(row: FlowRun | FlowSignal) -> Delivery:
    came_of_it = Delivery.ACKNOWLEDGED
    for message in _untold(row):
        came_of_it = _tell_one(message, row)
        if came_of_it not in _TOLD:
            break
    return came_of_it


def _untold(row: FlowRun | FlowSignal) -> list[Message]:
    if isinstance(row, FlowSignal):
        return [Message.SIGNAL]
    untold = [Message.START] if row.runtime_ack_at is None else []
    if row.cancel_requested and row.cancel_ack_at is None:
        untold.append(Message.CANCEL)
    return untold


def _tell_one(message: Message, row: FlowRun | FlowSignal) -> Delivery:
    """A run that has ended need not be told anything. If only the runtime has ended it, it has
    heard of the run, and the reconciler finds out what became of it."""
    run = row.run if isinstance(row, FlowSignal) else row
    has_ended = run.status in TERMINAL_RUN_STATUSES
    came_of_it = Delivery.CLOSED if has_ended else deliver(message, row)
    if came_of_it is Delivery.CLOSED:
        acknowledge(message, row)
    return came_of_it
