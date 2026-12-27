"""Moves the test database between migrations. Use in ``transaction=True`` tests."""

import time
from collections.abc import Iterator
from contextlib import contextmanager

from django.db import connection
from django.db.migrations.executor import MigrationExecutor

APP = "rule_engine"


def migrate_to(name: str) -> None:
    executor = MigrationExecutor(connection)
    executor.migrate([(APP, name)])


def migrate_to_latest() -> None:
    executor = MigrationExecutor(connection)
    executor.migrate([node for node in executor.loader.graph.leaf_nodes() if node[0] == APP])


@contextmanager
def tables_as_of(name: str) -> Iterator[None]:
    """The rows stay, the schema goes back to ``name``, and to the latest one afterwards."""
    try:
        migrate_to(name)
        yield
    finally:
        migrate_to_latest()


def table_files(*tables: str) -> dict[str, int]:
    """The file that holds each table. Postgres gives a rewritten table a new one."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT relname, relfilenode FROM pg_class WHERE relname = ANY(%s)", [list(tables)]
        )
        return dict(cursor.fetchall())


def wait_for_a_blocked_change(cursor) -> None:
    """Return once a migration in another thread waits for the lock on a table."""
    for _ in range(200):
        cursor.execute(
            "SELECT count(*) FROM pg_locks JOIN pg_database d ON d.oid = database"
            " WHERE datname = current_database() AND NOT granted AND mode = 'AccessExclusiveLock'"
        )
        if cursor.fetchone()[0]:
            return
        time.sleep(0.02)
    raise AssertionError("the migration did not wait for the flow")
