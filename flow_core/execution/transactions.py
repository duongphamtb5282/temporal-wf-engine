from collections.abc import Iterator
from contextlib import contextmanager

from django.db import connection, transaction


@contextmanager
def in_transaction() -> Iterator[None]:
    """Join the open transaction, or open one. Avoids a savepoint pair when one is open."""
    if connection.in_atomic_block:
        yield
    else:
        with transaction.atomic():
            yield
