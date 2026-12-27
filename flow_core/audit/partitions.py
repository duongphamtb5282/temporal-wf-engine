"""The monthly partitions of the audit table: creating them in time, and dropping old ones.

Dropping cannot be undone. So a partition is dropped only if Postgres itself says that it is
exactly one month of this table (its bounds, not its name), if its name is the one that belongs
to that month, and if the whole month is past the retention. Everything is checked again under
the lock under which it is dropped.

A month is a number here: the months since year 0, in UTC.

Both changes take an ACCESS EXCLUSIVE lock on the audit table, for one month at a time. While it
is held no run can end, and reading a trail waits. Creating with ``ATTACH PARTITION`` alone would
need a weaker lock, but then a run that ends at that moment in that month fails, because its row
no longer fits into the default partition. The lock also makes two copies of the command take
turns: the second one sees what the first one did."""

import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from django.db import connection, transaction
from django.db.backends.utils import CursorWrapper

from flow_common import conf

from ..models import FlowAudit

TABLE = FlowAudit._meta.db_table
MONTHS_AHEAD = 3
# How long to wait for a lock. All runs that want to end queue behind the one who waits.
LOCK_TIMEOUT = "2s"

_BOUNDS = re.compile(
    r"FOR VALUES FROM \('(\d{4})-(\d\d)-01 00:00:00\+00'\)"
    r" TO \('(\d{4})-(\d\d)-01 00:00:00\+00'\)"
)


class InvalidRetention(Exception):
    """The retention setting is not a number of months."""


@dataclass(frozen=True)
class Partition:
    name: str
    # With its schema, and quoted.
    table: str
    month: int


@dataclass(frozen=True)
class Catalog:
    """What Postgres knows about the partitions of the audit table."""

    schema: str
    months: dict[int, Partition]
    default: str | None
    # Names of partitions that are not a month. Nothing here touches them.
    unexpected: tuple[str, ...]

    def expired(self, this_month: int, retention: int) -> list[Partition]:
        """The oldest first. A month expires when its last moment is past the retention."""
        return [
            partition
            for month, partition in sorted(self.months.items())
            if is_expired(month, this_month, retention)
        ]


def month_of(at: datetime) -> int:
    at = at.astimezone(UTC)
    return at.year * 12 + at.month - 1


def is_expired(month: int, this_month: int, retention: int) -> bool:
    return this_month - month > retention


def partition_name(month: int) -> str:
    return f"{TABLE}_{month // 12:04}_{month % 12 + 1:02}"


def retention_months() -> int:
    months = conf.get("AUDIT_RETENTION_MONTHS")
    # ``True`` is an int too.
    if type(months) is not int or months < 1:
        raise InvalidRetention(
            "RULE_ENGINE_AUDIT_RETENTION_MONTHS must be a whole number of months, 1 or more, "
            f"not {months!r}."
        )
    return months


def read_catalog() -> Catalog:
    with _transaction() as cursor:
        return _catalog(cursor)


def missing_months(this_month: int) -> list[int]:
    """This month and the next ones, and every month that has rows in the default partition.

    Rows would stay in the default partition for ever, because that one is never dropped."""
    with _transaction() as cursor:
        catalog = _catalog(cursor)
        wanted = set(range(this_month, this_month + MONTHS_AHEAD + 1))
        if catalog.default is not None:
            cursor.execute(
                "SELECT DISTINCT (extract(year FROM at) * 12 + extract(month FROM at) - 1)::int"
                f" FROM (SELECT finished_at AT TIME ZONE 'UTC' AS at FROM {catalog.default}) AS a"
            )
            wanted.update(month for (month,) in cursor.fetchall())
    return sorted(wanted - catalog.months.keys())


def create(month: int) -> int | None:
    """Create the partition of ``month`` and move the rows of that month into it, all or nothing.

    Returns how many rows it took over from the default partition, or ``None`` if the partition
    was there already."""
    with _transaction(lock=True) as cursor:
        catalog = _catalog(cursor)
        if month in catalog.months:
            return None
        begin, end = _begin(month), _begin(month + 1)
        parent = f"{catalog.schema}.{TABLE}"
        partition = f"{catalog.schema}.{partition_name(month)}"
        cursor.execute(f"CREATE TABLE {partition} (LIKE {parent} INCLUDING ALL)")
        _let_only_the_owner_change(cursor, partition)
        moved = 0
        if catalog.default is not None:
            columns = _columns(cursor, parent)
            cursor.execute(
                f"WITH moved AS (DELETE FROM {catalog.default}"
                f" WHERE finished_at >= '{begin}' AND finished_at < '{end}' RETURNING {columns})"
                f" INSERT INTO {partition} ({columns}) SELECT {columns} FROM moved"
            )
            moved = cursor.rowcount
        cursor.execute(
            f"ALTER TABLE {parent} ATTACH PARTITION {partition}"
            f" FOR VALUES FROM ('{begin}') TO ('{end}')"
        )
    return moved


def drop_expired(month: int, this_month: int, retention: int) -> bool:
    """Delete the partition of ``month`` with its rows, if it still is one and is expired.

    It refuses when anything else in the database depends on the partition."""
    with _transaction(lock=True) as cursor:
        for partition in _catalog(cursor).expired(this_month, retention):
            if partition.month == month:
                cursor.execute(f"DROP TABLE {partition.table}")
                return True
    return False


@contextmanager
def _transaction(*, lock: bool = False) -> Iterator[CursorWrapper]:
    """It is never part of another one, so a lock is gone as soon as the work is done.

    The lock comes before any query, so what is read afterwards is up to date at every isolation
    level."""
    with transaction.atomic(durable=True), connection.cursor() as cursor:
        # Postgres writes the bounds in the time zone and the date style of the session.
        cursor.execute("SET LOCAL TimeZone = 'UTC'")
        cursor.execute("SET LOCAL DateStyle = 'ISO, YMD'")
        if lock:
            cursor.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            cursor.execute(f"LOCK TABLE ONLY {TABLE} IN ACCESS EXCLUSIVE MODE")
        yield cursor


def _let_only_the_owner_change(cursor: CursorWrapper, table: str) -> None:
    """A database may give rights on every new table by itself (``ALTER DEFAULT PRIVILEGES``).
    With those, the trails could be changed here although the parent table forbids it."""
    cursor.execute(
        "SELECT string_agg(DISTINCT CASE WHEN a.grantee = 0 THEN 'PUBLIC'"
        " ELSE quote_ident(pg_get_userbyid(a.grantee)) END, ', ')"
        " FROM pg_class c, aclexplode(c.relacl) a"
        " WHERE c.oid = %s::regclass AND a.grantee <> c.relowner",
        [table],
    )
    ((others,),) = cursor.fetchall()
    if others:
        cursor.execute(f"REVOKE UPDATE, DELETE, TRUNCATE, TRIGGER ON {table} FROM {others}")


def _catalog(cursor: CursorWrapper) -> Catalog:
    cursor.execute(
        "SELECT quote_ident(n.nspname) FROM pg_class c JOIN pg_namespace n"
        " ON n.oid = c.relnamespace WHERE c.oid = %s::regclass",
        [TABLE],
    )
    ((schema,),) = cursor.fetchall()
    cursor.execute(
        "SELECT c.relname, format('%%I.%%I', n.nspname, c.relname),"
        " c.relkind = 'r' AND c.relnamespace = p.relnamespace, pg_get_expr(c.relpartbound, c.oid)"
        " FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhparent"
        " JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE i.inhparent = %s::regclass ORDER BY c.relname",
        [TABLE],
    )
    months: dict[int, Partition] = {}
    default = None
    unexpected = []
    for name, table, is_plain, bounds in cursor.fetchall():
        month = _month_of_bounds(bounds or "")
        if bounds == "DEFAULT":
            default = table
        elif is_plain and month is not None and name == partition_name(month):
            months[month] = Partition(name, table, month)
        else:
            unexpected.append(name)
    return Catalog(schema, months, default, tuple(unexpected))


def _month_of_bounds(bounds: str) -> int | None:
    """The month that the bounds cover exactly, or ``None``."""
    match = _BOUNDS.fullmatch(bounds)
    if match is None:
        return None
    begin_year, begin_month, end_year, end_month = map(int, match.groups())
    month = begin_year * 12 + begin_month - 1
    return month if end_year * 12 + end_month - 1 == month + 1 else None


def _begin(month: int) -> str:
    return f"{month // 12:04}-{month % 12 + 1:02}-01 00:00:00+00"


def _columns(cursor: CursorWrapper, table: str) -> str:
    """By name, because a partition may have them in another order. From the database, because a
    newer release may have added some that this one does not know."""
    cursor.execute(
        "SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) FROM pg_attribute"
        " WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped",
        [table],
    )
    ((columns,),) = cursor.fetchall()
    return columns
