"""One run at a time for one record, if the flow asks for it with ``concurrency`` (AD-34, ADR 0053).

The record is the flow and the ``correlation_key`` of the run. The run that may work on it has
``key_state`` ``HOLDING``. Runs that come later may have to wait: they are ``WAITING``, with the
status ``QUEUED``. A run that ended and needs attention goes on holding the key until an operator
releases it, so a holder may have finished. Nothing here runs for a flow without the setting,
except one query of the sweeper.

Lock order, for every caller:

1. the row of the run that ends or is released,
2. the key (``lock_key``),
3. the rows of runs that wait for the key.

So never lock the row of a holding run after its key, and never lock or change a waiting run
without its key. A start has no row to lock and begins with the key. A cancel of a holding run
takes only its row. A cancel does not know at first whether the run still waits: if it turns out
that the run has got the key, the cancel lets go of the key before it takes the row.

Everything that changes who holds a key or waits for it does so under the lock of the key, so it
sees every start and every end before it. The unique index ``flowrun_key_holder`` is there for
code that forgets the lock."""

import hashlib
import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from django.db import connection, transaction
from django.db.models import Count, Max, QuerySet
from pydantic import ValidationError

from flow_common import clock, conf
from flow_common.errors import KeyBusy, KeyQueueFull

from ..domain.schema.definition import parse_definition
from ..models import FlowRun, KeyState, RunStatus
from .delivery import Message, hand_over

logger = logging.getLogger(__name__)

# Keys without a holder are a repair, not normal work. The rest has its turn at the next sweep.
FORGOTTEN_KEYS_PER_SWEEP = 100


@dataclass(frozen=True)
class Place:
    """Where a new run stands."""

    status: RunStatus
    key_state: KeyState
    position: int | None = None


NO_KEY = Place(RunStatus.PENDING, KeyState.NONE)
HOLDER = Place(RunStatus.PENDING, KeyState.HOLDING)


def _lock_number(scope: str, flow_pk: Any, key: str) -> int:
    """Postgres locks a number, so the key gets a hash. Two keys with the same hash would only
    wait for each other."""
    name = f"rule_engine.key:{scope}:{flow_pk}:{key}"
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)


def lock_key(scope: str, flow_pk: Any, key: str) -> None:
    """Hold the key until the transaction ends."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", [_lock_number(scope, flow_pk, key)])


def _try_lock_key(scope: str, flow_pk: Any, key: str) -> bool:
    """Like ``lock_key``, but return False if someone else has it."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_xact_lock(%s)", [_lock_number(scope, flow_pk, key)])
        return cursor.fetchone()[0]


def _runs(flow_pk: Any, key: str, state: KeyState) -> QuerySet[FlowRun]:
    return FlowRun.objects.filter(flow_id=flow_pk, correlation_key=key, key_state=state)


def enter(setting: str, flow_pk: Any, key: str) -> Place:
    """The place of a new run at the key, by the ``concurrency`` of its flow. Call with the key
    locked."""
    held = _runs(flow_pk, key, KeyState.HOLDING).exists()
    if not held and not _start_next(flow_pk, key):
        return HOLDER
    if setting == "refuse":
        raise KeyBusy("Another run is working on this record.")
    waiting = _runs(flow_pk, key, KeyState.WAITING).aggregate(
        count=Count("pk"), last=Max("key_position")
    )
    if waiting["count"] >= conf.get("MAX_WAITING_RUNS_PER_KEY"):
        raise KeyQueueFull("Too many runs are waiting for this record.")
    return Place(RunStatus.QUEUED, KeyState.WAITING, (waiting["last"] or 0) + 1)


def waiting_runs(flow_pk: Any, key: str) -> list[FlowRun]:
    """Oldest first. Call with the key locked."""
    return list(_runs(flow_pk, key, KeyState.WAITING).order_by("key_position"))


def leave(run: FlowRun) -> None:
    """Let a run that ends go from its key, unless it needs attention: its record may be half
    done, so it keeps the key until ``give_up_key``. Call as ``give_up_key``."""
    if not (run.needs_attention and run.key_state == KeyState.HOLDING):
        give_up_key(run)


def give_up_key(run: FlowRun) -> None:
    """Give the key of a run to the next one, or take a waiting run out of the queue. Call with
    the row of the run locked, and for a waiting run with the key locked before that."""
    if run.key_state == KeyState.NONE:
        return
    held = run.key_state == KeyState.HOLDING
    if held:
        lock_key(run.scope, run.flow_id, run.correlation_key)
    FlowRun.objects.filter(pk=run.pk).update(key_state=KeyState.NONE, key_position=None)
    run.key_state, run.key_position = KeyState.NONE, None
    if held:
        _start_next(run.flow_id, run.correlation_key)


def _start_next(flow_pk: Any, key: str) -> bool:
    """Give a free key to the run that has waited longest. Return False if none waits. Call with
    the key locked. The time limit of the run begins now."""
    waiting = _runs(flow_pk, key, KeyState.WAITING).select_related("version")
    run = waiting.order_by("key_position").first()
    if run is None:
        return False
    limits = parse_definition(run.version.definition).limits
    fields = {
        "status": RunStatus.PENDING,
        "key_state": KeyState.HOLDING,
        "key_position": None,
        "deadline_at": clock.now() + timedelta(seconds=limits.deadline_seconds),
    }
    FlowRun.objects.filter(pk=run.pk).update(**fields)
    for name, value in fields.items():
        setattr(run, name, value)
    hand_over(Message.START, run)
    return True


# Jumps from key to key in the index ``flowrun_key_waiting``, so that the runs that wait for the same
# key cost nothing. This runs in every sweep, also while very many wait: 198,000 runs for 2,000
# keys took 90 ms on a laptop.
_FORGOTTEN_KEYS = """
WITH RECURSIVE waiting AS (
    (SELECT flow_id, correlation_key, scope FROM rule_engine_flowrun
     WHERE key_state = 'WAITING' ORDER BY flow_id, correlation_key LIMIT 1)
    UNION ALL
    SELECT following.* FROM waiting CROSS JOIN LATERAL (
        SELECT flow_id, correlation_key, scope FROM rule_engine_flowrun
        WHERE key_state = 'WAITING'
          AND (flow_id, correlation_key) > (waiting.flow_id, waiting.correlation_key)
        ORDER BY flow_id, correlation_key LIMIT 1
    ) AS following
)
SELECT scope, flow_id, correlation_key FROM waiting
WHERE NOT EXISTS (
    SELECT FROM rule_engine_flowrun AS holder
    WHERE holder.flow_id = waiting.flow_id AND holder.correlation_key = waiting.correlation_key
      AND holder.key_state = 'HOLDING'
)
LIMIT %s
"""


def _forgotten_keys() -> list[tuple[str, Any, str]]:
    with connection.cursor() as cursor:
        cursor.execute(_FORGOTTEN_KEYS, [FORGOTTEN_KEYS_PER_SWEEP])
        return cursor.fetchall()


def start_forgotten_runs() -> None:
    """Start runs that wait for a key that nobody holds. The engine leaves none behind; this is
    for a holder that was deleted or changed by hand, or ended by a worker of an older release.

    A key that is locked is skipped: whoever has it takes care of it, or the next sweep does. So is
    one whose next run cannot be read, or it would stop all other work of the sweeper."""
    for scope, flow_pk, key in _forgotten_keys():
        try:
            with transaction.atomic():
                if not _try_lock_key(scope, flow_pk, key):
                    continue
                if not _runs(flow_pk, key, KeyState.HOLDING).exists():
                    _start_next(flow_pk, key)
        except ValidationError:
            logger.exception("The next run of flow %s cannot start: bad definition", flow_pk)
