from collections.abc import Callable
from typing import Any

from django.core.management.base import BaseCommand, CommandError
from django.db import InternalError, OperationalError, ProgrammingError

from flow_common import clock

from ...audit import partitions


class Command(BaseCommand):
    help = (
        "Create the audit partitions of this month and the next three, and list those past "
        "RULE_ENGINE_AUDIT_RETENTION_MONTHS. Run it every day. It deletes nothing without "
        "--drop-expired."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--drop-expired",
            action="store_true",
            help="Delete the listed partitions with all their trails. This cannot be undone.",
        )

    def handle(self, *args, **options):
        self.problems: list[str] = []
        try:
            retention = partitions.retention_months()
            this_month = partitions.month_of(clock.now())
            self._create(this_month)
            self._drop(this_month, retention, really=options["drop_expired"])
        except partitions.InvalidRetention as error:
            raise CommandError(str(error)) from error
        except OperationalError as error:
            raise CommandError(f"Gave up, run it again later: {_first_line(error)}") from error
        if self.problems:
            raise CommandError("\n".join(self.problems))

    def _create(self, this_month: int) -> None:
        for month in partitions.missing_months(this_month):
            name = partitions.partition_name(month)
            moved = self._attempt(name, partitions.create, month)
            if moved is not None:
                rows = f" It took over {moved} row(s) from the default partition." if moved else ""
                self.stdout.write(f"Created {name}.{rows}")

    def _drop(self, this_month: int, retention: int, *, really: bool) -> None:
        catalog = partitions.read_catalog()
        for name in catalog.unexpected:
            self.stderr.write(
                f"{name} is not a monthly partition of the audit table. It was left alone."
            )
        expired = catalog.expired(this_month, retention)
        hint = "" if really else " Use --drop-expired to delete it for good."
        for partition in expired:
            self.stdout.write(
                f"{partition.name} is past the retention of {retention} months.{hint}"
            )
        if not expired:
            self.stdout.write(f"No partition is past the retention of {retention} months.")
        if not really:
            return
        for partition in expired:
            if self._attempt(
                partition.name, partitions.drop_expired, partition.month, this_month, retention
            ):
                self.stdout.write(f"Dropped {partition.name}.")

    def _attempt(self, name: str, change: Callable[..., Any], *args: Any) -> Any:
        """What Postgres refuses is reported at the end, and the other months go on."""
        try:
            return change(*args)
        except (InternalError, ProgrammingError) as error:
            self.problems.append(f"{name}: {_first_line(error)}")
            return None


def _first_line(error: Exception) -> str:
    return str(error).splitlines()[0]
