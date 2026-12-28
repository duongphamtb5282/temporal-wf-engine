"""Keeps the runs of all runtimes going when a call was lost or a runtime was down.

Each runtime has a thread of its own, so one that hangs does not delay the others. A thread repeats
a round: probe the runtime if it is time, and if it answers, do one batch of each job. Any number of
sweepers may run. See ``claims`` for how they share the work."""

import logging
import threading
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta

from django.db import close_old_connections, connection

from flow_common import clock
from flow_common import conf as engine_conf
from flow_core.execution import runtime as runtimes
from flow_core.models import RuntimeOutage

from .reconciler import reconcile
from .resend import resend

logger = logging.getLogger(__name__)

PROBE_EVERY = timedelta(seconds=10)
# Between two rounds without work.
PAUSE_SECONDS = 1.0
# How long a round may take to end when the sweeper stops.
STOP_SECONDS = 25.0
# How long all of it may take if each round is done once.
ONCE_SECONDS = 120.0

# Returns whether there was work, so that the next round begins at once.
Round = Callable[[], bool]
# The same for one runtime. It raises an error of the runtime if that stops answering.
Job = Callable[[str], bool]
JOBS: tuple[Job, ...] = (resend, reconcile)


class RuntimeRound:
    """One round for one runtime. Remembers when it was probed and whether it answers."""

    def __init__(self, runtime: str, jobs: tuple[Job, ...] = JOBS) -> None:
        self.runtime = runtime
        self._jobs = jobs
        self._answers = False
        self._next_probe: datetime | None = None
        self._last_good: datetime | None = None

    def __call__(self) -> bool:
        if self._next_probe is None or clock.now() >= self._next_probe:
            self._probe()
        worked = False
        for job in self._jobs if self._answers else ():
            try:
                worked = job(self.runtime) or worked
            except (runtimes.RuntimeUnavailable, runtimes.RuntimeMisconfigured):
                # The job has logged it. The probe finds out if it was the runtime or this work.
                self._next_probe = None
                return False
            except Exception as exc:  # noqa: BLE001 - the other jobs must go on
                logger.error("%s for %s failed: %s", job.__name__, self.runtime, _kind(exc))
        return worked

    def _probe(self) -> None:
        """A runtime that refuses us counts as an outage too, for example when a certificate has
        run out: its workers are refused as well, so its runs stand still. An error in our own
        settings does not: nobody asked the runtime, and its runs may be going on."""
        asked_at = clock.now()
        self._next_probe = asked_at + PROBE_EVERY
        self._answers = False
        try:
            remote = runtimes.get_remote(self.runtime)
        except runtimes.RuntimeMisconfigured as exc:
            logger.error("Runtime %s cannot be used: %s", self.runtime, exc)
            return
        try:
            remote.ping()
        except (runtimes.RuntimeUnavailable, runtimes.RuntimeMisconfigured) as exc:
            refused = isinstance(exc, runtimes.RuntimeMisconfigured)
            level = logging.ERROR if refused else logging.WARNING
            logger.log(level, "Runtime %s is out: %s", self.runtime, exc)
            _outage_goes_on(self.runtime, asked_at, self._last_good)
        except Exception as exc:  # noqa: BLE001 - says nothing about the runtime
            logger.error("Runtime %s cannot be probed: %s", self.runtime, _kind(exc))
        else:
            _outage_is_over(self.runtime, asked_at)
            self._answers = True
            self._last_good = asked_at


def _outage_goes_on(runtime: str, asked_at: datetime, last_good: datetime | None) -> None:
    """Open one unless one is open.

    It began at some time after the last good probe. For the sake of the runs it counts from
    there, which adds at most about one interval. If this sweeper has no recent one, because it
    was away, nothing is known about the time before, and the outage begins now. It never begins
    before the end of the last one, or that time would count twice."""
    is_recent = last_good is not None and asked_at - last_good <= 2 * PROBE_EVERY
    started_at = last_good if is_recent else asked_at
    ends = RuntimeOutage.objects.filter(runtime=runtime, ended_at__gt=started_at)
    last_end = ends.order_by("-ended_at").values_list("ended_at", flat=True).first()
    outage = RuntimeOutage(runtime=runtime, started_at=last_end or started_at)
    RuntimeOutage.objects.bulk_create([outage], ignore_conflicts=True)


def _outage_is_over(runtime: str, asked_at: datetime) -> None:
    """An outage that began after the question is a newer fact than the answer."""
    ended = RuntimeOutage.objects.filter(
        runtime=runtime, ended_at__isnull=True, started_at__lte=asked_at
    ).update(ended_at=clock.now())
    if ended:
        logger.warning("Runtime %s answers again.", runtime)


# --------------------------------------------------------------------------------- the loop


def rounds() -> list[Round]:
    """Everything that a sweeper does. Each has its own thread."""
    return [RuntimeRound(name) for name in engine_conf.runtimes()]


def run(work: Iterable[Round], stop: threading.Event, *, once: bool = False) -> bool:
    """Repeat each round until ``stop`` is set, or do each once. Return False if one of them does
    not end in time. Its thread does not keep the process alive."""
    threads = [
        threading.Thread(target=_repeat, args=(each, stop, once), daemon=True) for each in work
    ]
    for thread in threads:
        thread.start()
    if once:
        _join(threads, ONCE_SECONDS)
    else:
        stop.wait()
        _join(threads, STOP_SECONDS)
    return not any(thread.is_alive() for thread in threads)


def _join(threads: list[threading.Thread], seconds: float) -> None:
    deadline = time.monotonic() + seconds
    for thread in threads:
        thread.join(max(deadline - time.monotonic(), 0))


def _repeat(work: Round, stop: threading.Event, once: bool) -> None:
    try:
        while not stop.is_set():
            close_old_connections()
            worked = False
            try:
                worked = work()
            except Exception as exc:  # noqa: BLE001 - for example the database is away
                logger.error("A round of the sweeper failed: %s", _kind(exc))
            if once:
                return
            if not worked:
                stop.wait(PAUSE_SECONDS)
    finally:
        connection.close()


def _kind(exc: Exception) -> str:
    """The text of an unexpected error can quote values."""
    return type(exc).__name__
