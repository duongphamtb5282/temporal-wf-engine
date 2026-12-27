"""Shows that the audit records are still what they were (AD-27, ADR 0020 and 0048).

Once an hour an anchor is made: how many rows were saved since the anchor before it, a hash of
them, and the root of that anchor. So a root vouches for all rows and anchors up to there. The
host copies each anchor to a place where nobody can change it. Without the copies, whoever can
change the rows can also make new anchors for them.

Which rows belong to an anchor does not depend on a clock. Postgres notes the transaction in each
row that is inserted (a trigger does it, so an INSERT cannot choose). An anchor keeps the list of
the transactions that were finished when it was made, as a Postgres snapshot, and covers the rows
of those that were not finished at the anchor before. A transaction that was still open then is
simply covered by the next anchor. Each row belongs to exactly one anchor, or to none yet.

A row with an old time would look like that too. But the trigger also notes when the transaction
began, and nobody records something that happened before that."""

import hashlib
import json
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

from django.db import connection, models, transaction
from django.db.models import BigIntegerField, Func, Q, QuerySet

from flow_common import clock, conf

from ..execution.transactions import in_transaction
from ..models import AuditAnchor, FlowAudit, FlowChangeEvent, FlowControlEvent
from . import partitions

BATCH = 2000
# How long one copy of the command waits for another one.
LOCK_TIMEOUT = "30s"
# Rows with a wrong time that are named for each anchor and record. The others are counted.
MAX_NAMED = 5
# Any numbers will do, if nothing else in the database uses them as advisory locks. A hook that
# hangs must not keep the next anchor from being made, so there are two.
_MAKE_LOCK, _HAND_OVER_LOCK = 7_205_120_028, 7_205_120_029


class TransactionsWentBack(Exception):
    """The database counts its transactions from an earlier number than before."""


class NotHandedOver(Exception):
    """The hook of the host failed, so ``anchor`` and those after it wait for the next time."""

    def __init__(self, anchor: AuditAnchor):
        super().__init__(anchor.number)
        self.anchor = anchor


@dataclass(frozen=True)
class Record:
    """One of the audit tables: the column with the time of a row, and what is hashed."""

    model: type[models.Model]
    time: str
    columns: tuple[str, ...]

    @property
    def name(self) -> str:
        return self.model.__name__


# What the anchors of each format hash. Never change a format, or the anchors that were made with
# it no longer fit. For a new column or record, add a format.
FORMATS: dict[int, tuple[Record, ...]] = {
    1: (
        Record(
            FlowAudit,
            "finished_at",
            (
                "run_id",
                "finished_at",
                "started_at",
                "flow_id",
                "version_id",
                "parent_run_id",
                "replay_of_id",
                "trace_id",
                "version_number",
                "semantics_version",
                "needs_attention",
                "scope",
                "flow_slug",
                "version_hash",
                "status",
                "outcome",
                "error_code",
                "failed_step",
                "trigger_kind",
                "requested_by_kind",
                "requested_by_id",
                "trail",
                "transaction_id",
                "transaction_started_at",
            ),
        ),
        Record(
            FlowChangeEvent,
            "created_at",
            (
                "id",
                "scope",
                "flow_id",
                "flow_slug",
                "version_id",
                "version_number",
                "action",
                "hash_before",
                "hash_after",
                "actor_kind",
                "actor_id",
                "reason",
                "created_at",
                "transaction_id",
                "transaction_started_at",
            ),
        ),
        Record(
            FlowControlEvent,
            "created_at",
            (
                "id",
                "run_id",
                "action",
                "actor_kind",
                "actor_id",
                "reason",
                "status_before",
                "trace_id",
                "created_at",
                "transaction_id",
                "transaction_started_at",
            ),
        ),
    )
}
NEWEST_FORMAT = max(FORMATS)


@dataclass(frozen=True)
class Snapshot:
    """Which transactions were finished at one moment: those before ``end`` that are not in
    ``unfinished``. All before ``begin`` were."""

    begin: int
    end: int
    unfinished: tuple[int, ...]

    @classmethod
    def parse(cls, text: str) -> "Snapshot":
        """From how Postgres writes it: ``begin:end:unfinished,unfinished``."""
        begin, end, unfinished = text.split(":")
        return cls(int(begin), int(end), tuple(int(one) for one in unfinished.split(",") if one))


@dataclass
class Content:
    """The rows that one anchor covers. They are counted and hashed by record and month, so that
    the rest can still be checked when a month was dropped."""

    counts: dict[tuple[str, str], int] = field(default_factory=dict)
    hashes: dict[tuple[str, str], Any] = field(default_factory=dict)
    # For each record what is wrong with the first rows that the engine cannot have saved so, and
    # how many there are.
    suspicious: dict[str, list[str]] = field(default_factory=dict)
    suspicious_counts: dict[str, int] = field(default_factory=dict)

    def add(self, record: str, at: datetime, row: tuple[Any, ...]) -> None:
        key = (record, f"{at.astimezone(UTC):%Y-%m}")
        if key not in self.counts:
            self.counts[key] = 0
            self.hashes[key] = hashlib.sha256()
        self.counts[key] += 1
        self.hashes[key].update(_encode(row) + b"\n")

    def add_suspicious(self, record: str, description: str) -> None:
        named = self.suspicious.setdefault(record, [])
        if len(named) < MAX_NAMED:
            named.append(description)
        self.suspicious_counts[record] = self.suspicious_counts.get(record, 0) + 1

    def parts(self) -> list[dict[str, Any]]:
        return [
            {
                "record": key[0],
                "month": key[1],
                "count": count,
                "hash": self.hashes[key].hexdigest(),
            }
            for key, count in sorted(self.counts.items())
        ]


@dataclass
class Report:
    """What ``verify`` has looked at, and everything that is wrong."""

    anchors: int = 0
    rows: int = 0
    problems: list[str] = field(default_factory=list)


def make() -> AuditAnchor | None:
    """Make the anchor of this hour, or return ``None`` if there is one already.

    It covers all that is not covered yet, so after a missed hour it covers more than an hour."""
    with _one_at_a_time(_MAKE_LOCK):
        last = AuditAnchor.objects.order_by("-number").first()
        hour = this_hour()
        if last is not None and hour <= last.hour:
            return None
        # Before the rows are read, so that every transaction it calls finished can be seen.
        snapshot = _current_snapshot()
        after = Snapshot.parse(last.snapshot) if last else None
        if after is not None and Snapshot.parse(snapshot).end < after.end:
            raise TransactionsWentBack(
                "The transaction numbers of this database are lower than at the newest anchor. "
                'Was it restored into another server? See "Showing that the audit is unchanged" '
                "in the README."
            )
        anchor = AuditAnchor(
            number=last.number + 1 if last else 1,
            hour=hour,
            format=NEWEST_FORMAT,
            snapshot=snapshot,
            parts=_read(FORMATS[NEWEST_FORMAT], after, Snapshot.parse(snapshot)).parts(),
            previous_root=last.root if last else "",
        )
        anchor.root = _root(anchor)
        anchor.save(force_insert=True)
    return anchor


def hand_over_next(store: Callable[[dict[str, Any]], Any]) -> AuditAnchor | None:
    """Give the oldest anchor that the host does not have yet to its hook, or return ``None``.

    The lock is held meanwhile, so the hook gets the anchors in their order. It gets one twice if
    the process dies before it is noted here."""
    with _one_at_a_time(_HAND_OVER_LOCK):
        anchor = AuditAnchor.objects.filter(handed_over_at=None).order_by("number").first()
        if anchor is None:
            return None
        try:
            store(as_copy(anchor))
        except Exception as error:  # the code of the host may raise anything
            raise NotHandedOver(anchor) from error
        anchor.handed_over_at = clock.now()
        anchor.save(update_fields=["handed_over_at"])
    return anchor


def as_copy(anchor: AuditAnchor) -> dict[str, Any]:
    """What the host stores. It can be written as JSON and compared after reading it again."""
    return {**_signed(anchor), "root": anchor.root}


def verify(
    *,
    since: date | None = None,
    until: date | None = None,
    copies: Iterable[dict[str, Any]] = (),
) -> Report:
    """Compare the rows with their anchors, the anchors with each other and with the copies.

    ``since`` and ``until`` are days in UTC, both included, and limit it to the anchors made then.
    Rows that no anchor covers yet are checked for old times, unless ``until`` is given.

    A copy vouches for the anchors before it only through the chain of roots. So the chain is
    always checked as far as the newest copy, also past ``until``."""
    report = Report()
    copies = list(copies)
    anchors = AuditAnchor.objects.order_by("number")
    if since is not None:
        anchors = anchors.filter(hour__gte=_midnight(since))
    if until is not None:
        anchors = anchors.filter(hour__lt=_midnight(until + timedelta(days=1)))
    previous = None
    for anchor in anchors.iterator(chunk_size=BATCH):
        if report.anchors == 0:
            previous = AuditAnchor.objects.filter(number=anchor.number - 1).first()
        report.anchors += 1
        _verify_anchor(anchor, previous, report)
        previous = anchor
    if report.anchors == 0:
        report.problems.append("There is no anchor to compare the audit with.")
    elif until is None:
        rest = _read(FORMATS[NEWEST_FORMAT], Snapshot.parse(previous.snapshot), None)
        _report_suspicious(rest, report)
        _report_never_covered(report)
    if previous is not None and copies:
        newest = max(copy["number"] for copy in copies)
        later = AuditAnchor.objects.filter(number__gt=previous.number, number__lte=newest)
        for anchor in later.order_by("number").iterator(chunk_size=BATCH):
            _verify_place(anchor, previous, report)
            previous = anchor
    _compare_copies(copies, report)
    return report


def this_hour() -> datetime:
    """From the database, because the clocks of the processes may differ."""
    return _ask("SELECT date_trunc('hour', clock_timestamp(), 'UTC')")


def _verify_place(anchor: AuditAnchor, previous: AuditAnchor | None, report: Report) -> bool:
    """Check the anchor itself and that it follows from the one before it. Return ``False`` if
    that one is missing, so that it is not known where the rows of this one begin."""
    if _root(anchor) != anchor.root:
        report.problems.append(f"{_name(anchor)} was changed.")
    if anchor.number != (previous.number + 1 if previous else 1):
        report.problems.append(f"The anchor before {_name(anchor)} is missing.")
        return False
    if anchor.previous_root != (previous.root if previous else ""):
        report.problems.append(f"{_name(anchor)} does not follow from the anchor before it.")
    return True


def _verify_anchor(anchor: AuditAnchor, previous: AuditAnchor | None, report: Report) -> None:
    if not _verify_place(anchor, previous, report):
        return
    if anchor.format not in FORMATS:
        report.problems.append(
            f"{_name(anchor)} has format {anchor.format}, which this release does not know."
        )
        return
    after = Snapshot.parse(previous.snapshot) if previous else None
    found = _read(FORMATS[anchor.format], after, Snapshot.parse(anchor.snapshot))
    _compare_parts(anchor, found, report)
    _report_suspicious(found, report)


def _compare_parts(anchor: AuditAnchor, found: Content, report: Report) -> None:
    then = {(part["record"], part["month"]): part for part in anchor.parts}
    now = {(part["record"], part["month"]): part for part in found.parts()}
    for record, month in sorted(then.keys() | now.keys()):
        before, after = then.get((record, month)), now.get((record, month))
        if before == after or (after is None and _was_dropped(record, month)):
            continue
        counts = [part["count"] if part else 0 for part in (before, after)]
        what = (
            f"{counts[0]} row(s) then, {counts[1]} now"
            if counts[0] != counts[1]
            else f"the {counts[0]} row(s) are not the same as then"
        )
        report.problems.append(f"{record} of {month}, {_name(anchor)}: {what}.")


def _was_dropped(record: str, month: str) -> bool:
    """Whether the partition of the month is gone and was allowed to go."""
    if record != FlowAudit.__name__:
        return False
    number = partitions.month_of(datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC))
    return number not in partitions.read_catalog().months and partitions.is_expired(
        number, partitions.month_of(clock.now()), partitions.retention_months()
    )


def _report_suspicious(content: Content, report: Report) -> None:
    report.rows += sum(content.counts.values())
    for record, named in content.suspicious.items():
        report.problems += [f"{record} {row}" for row in named]
        others = content.suspicious_counts[record] - len(named)
        if others:
            report.problems.append(f"{record}: {others} more row(s) like the last one.")


def _report_never_covered(report: Report) -> None:
    """Rows of transactions that the database has not begun yet. No anchor would ever cover them,
    and only somebody who switched the trigger off can have saved them."""
    not_begun = Func(
        template="pg_snapshot_xmax(pg_current_snapshot())::text::bigint",
        output_field=BigIntegerField(),
    )
    for record in FORMATS[NEWEST_FORMAT]:
        count = record.model.objects.filter(transaction_id__gte=not_begun).count()
        if count:
            report.problems.append(
                f"{record.name}: {count} row(s) of a transaction that has not begun yet."
            )


def _compare_copies(copies: list[dict[str, Any]], report: Report) -> None:
    """The place where the copies are may keep more than one for a number. If they differ, the
    anchor was made anew, whichever of them it is like now."""
    by_number: dict[int, list[dict[str, Any]]] = {}
    for copy in copies:
        same_number = by_number.setdefault(copy["number"], [])
        if copy not in same_number:
            same_number.append(copy)
    anchors = AuditAnchor.objects.in_bulk(by_number)
    for number, different in sorted(by_number.items()):
        if len(different) > 1:
            report.problems.append(f"Anchor {number} has {len(different)} different copies.")
        if number not in anchors:
            report.problems.append(f"Anchor {number} of {different[0]['hour']} is gone.")
        elif as_copy(anchors[number]) not in different:
            report.problems.append(f"{_name(anchors[number])} is not the same as its copy.")


def _read(records: tuple[Record, ...], after: Snapshot | None, until: Snapshot | None) -> Content:
    """The rows of the transactions that finished between two snapshots.

    Nobody adds to them any more, so each table can be read on its own."""
    content = Content()
    skew = timedelta(seconds=conf.get("AUDIT_CLOCK_SKEW_SECONDS"))
    for record in records:
        time, saved_by, began = (
            record.columns.index(name)
            for name in (record.time, "transaction_id", "transaction_started_at")
        )
        rows = _between(record.model.objects.all(), after, until)
        rows = rows.order_by("transaction_id", "pk").values_list(*record.columns)
        with in_transaction():  # for a cursor in the database
            for row in rows.iterator(chunk_size=BATCH):
                content.add(record.name, row[time], row)
                if row[began] is None:
                    # Rows from before the trigger existed have no begin and the number 0.
                    if row[saved_by] != 0:
                        content.add_suspicious(
                            record.name, f"{row[0]} does not say when its transaction began."
                        )
                elif row[time] < row[began] - skew:
                    content.add_suspicious(
                        record.name,
                        f"{row[0]} has the time {_iso(row[time])}, but was only saved in a "
                        f"transaction that began at {_iso(row[began])}.",
                    )
    return content


def _between(rows: QuerySet, after: Snapshot | None, until: Snapshot | None) -> QuerySet:
    if after is not None:
        rows = rows.filter(
            Q(transaction_id__gte=after.end) | Q(transaction_id__in=after.unfinished),
            transaction_id__gte=after.begin,  # says nothing new, but the index can use it
        )
    if until is not None:
        rows = rows.filter(transaction_id__lt=until.end).exclude(
            transaction_id__in=until.unfinished
        )
    return rows


def _signed(anchor: AuditAnchor) -> dict[str, Any]:
    return {
        "number": anchor.number,
        "hour": _iso(anchor.hour),
        "format": anchor.format,
        "snapshot": anchor.snapshot,
        "parts": anchor.parts,
        "previous_root": anchor.previous_root,
    }


def _root(anchor: AuditAnchor) -> str:
    return hashlib.sha256(_encode(_signed(anchor))).hexdigest()


def _encode(value: Any) -> bytes:
    """The same bytes for the same value, in every process and Python version."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=_plain).encode("ascii")


def _plain(value: Any) -> str:
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, UUID):
        return value.hex
    if isinstance(value, bytes | memoryview):
        return bytes(value).hex()
    raise TypeError(f"Cannot hash a value of type {type(value).__name__}.")


def _iso(at: datetime) -> str:
    return at.astimezone(UTC).isoformat(timespec="microseconds")


def _name(anchor: AuditAnchor) -> str:
    return f"anchor {anchor.number} of {anchor.hour.astimezone(UTC):%Y-%m-%d %H:%M} UTC"


def _midnight(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


@contextmanager
def _one_at_a_time(lock: int) -> Iterator[None]:
    """It is never part of another transaction, so the others see the work as soon as it is done."""
    with transaction.atomic(durable=True):
        with connection.cursor() as cursor:
            # Or what is read afterwards would be as old as the moment when the waiting began.
            cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cursor.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", [lock])
        yield


def _current_snapshot() -> str:
    return _ask("SELECT pg_current_snapshot()::text")


def _ask(question: str) -> Any:
    with connection.cursor() as cursor:
        cursor.execute(question)
        return cursor.fetchone()[0]
