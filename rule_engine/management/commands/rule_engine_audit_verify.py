import json
from argparse import FileType
from datetime import date
from typing import Any

from django.core.management.base import BaseCommand, CommandError

from rule_engine import anchors, partitions


class Command(BaseCommand):
    help = (
        "Check that the audit records and their anchors were not changed. It only reads, and "
        "exits with 1 if anything is wrong."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--since", type=date.fromisoformat, help="First day (UTC) of the anchors to check."
        )
        parser.add_argument(
            "--until", type=date.fromisoformat, help="Last day (UTC) of the anchors to check."
        )
        parser.add_argument(
            "--copies",
            type=FileType(encoding="utf-8"),
            help="File with what RULE_ENGINE_AUDIT_ANCHOR_STORE got, one JSON object on each "
            "line. Use - for the standard input.",
        )

    def handle(self, *args, **options):
        copies = self._copies(options["copies"])
        try:
            report = anchors.verify(since=options["since"], until=options["until"], copies=copies)
        except partitions.InvalidRetention as error:
            raise CommandError(str(error)) from error
        for problem in report.problems:
            self.stderr.write(problem)
        self.stdout.write(f"Checked {report.rows} row(s) and {report.anchors} anchor(s).")
        if copies:
            newest = max(copy["number"] for copy in copies)
            self.stdout.write(f"Compared {len(copies)} copies, the newest of anchor {newest}.")
        else:
            self.stdout.write(
                "No copies were compared, so this does not show that nobody replaced the anchors."
            )
        if report.problems:
            raise CommandError(f"The audit is not unchanged: {len(report.problems)} problem(s).")

    def _copies(self, file: Any) -> list[dict[str, Any]]:
        if file is None:
            return []
        with file:
            try:
                copies = [json.loads(line) for line in file if line.strip()]
                if copies and all({"number", "hour"} <= copy.keys() for copy in copies):
                    return copies
            except (ValueError, AttributeError):
                pass
        raise CommandError("--copies must have one anchor as a JSON object on each line.")
