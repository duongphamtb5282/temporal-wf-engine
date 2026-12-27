"""Real threads on real Postgres. Together with the test itself, use at most 20 connections."""

import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any

from django.db import connection, connections


@contextmanager
def crew(size: int) -> Iterator[Callable[..., list[Any]]]:
    """Threads that keep their connection. Give the result ``size`` functions to call at the same
    moment, as often as needed. It returns what they return, or raises what one of them raises."""
    together = threading.Barrier(size)

    def call(job: Callable[[], Any]) -> Any:
        together.wait(timeout=30)
        return job()

    with ThreadPoolExecutor(max_workers=size) as pool:

        def at_once(*jobs: Callable[[], Any]) -> list[Any]:
            assert len(jobs) == size
            return [future.result() for future in [pool.submit(call, job) for job in jobs]]

        try:
            yield at_once
        finally:
            at_once(*[connections.close_all] * size)


def in_own_connection(function):
    try:
        return function()
    finally:
        connections.close_all()


def wait_until_blocked():
    """Until another connection waits for the end of this transaction."""
    pause = threading.Event()
    with connection.cursor() as cursor:
        for _ in range(500):
            cursor.execute(
                "SELECT count(*) FROM pg_locks"
                " WHERE NOT granted AND transactionid = pg_current_xact_id()::xid"
            )
            if cursor.fetchone()[0]:
                return
            pause.wait(0.01)
    raise AssertionError("no other connection waited for this transaction")
