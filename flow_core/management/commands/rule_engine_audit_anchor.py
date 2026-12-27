from django.core.management.base import BaseCommand, CommandError
from django.db import OperationalError

from flow_common import conf

from ...audit import anchors


class Command(BaseCommand):
    help = (
        "Make the audit anchor of this hour and give it to RULE_ENGINE_AUDIT_ANCHOR_STORE, after "
        "those that it did not get yet. Run it every hour."
    )

    def handle(self, *args, **options):
        try:
            anchor = anchors.make()
            if anchor is None:
                self.stdout.write("This hour has an anchor already.")
            else:
                rows = sum(part["count"] for part in anchor.parts)
                self.stdout.write(f"Made anchor {anchor.number} for {rows} row(s).")
            self._hand_over()
        except anchors.TransactionsWentBack as error:
            raise CommandError(str(error)) from error
        except OperationalError as error:
            raise CommandError(
                f"Gave up, run it again later: {str(error).splitlines()[0]}"
            ) from error

    def _hand_over(self) -> None:
        store = conf.get_hook("AUDIT_ANCHOR_STORE")
        if store is None:
            self.stderr.write(
                "RULE_ENGINE_AUDIT_ANCHOR_STORE is not set, so the anchors have no copy."
            )
            return
        try:
            while anchor := anchors.hand_over_next(store):
                self.stdout.write(f"Handed over anchor {anchor.number}.")
        except anchors.NotHandedOver as error:
            # Its text is not shown, because nobody knows what the hook puts there.
            raise CommandError(
                f"RULE_ENGINE_AUDIT_ANCHOR_STORE failed for anchor {error.anchor.number} with "
                f"{type(error.__cause__).__name__}. The next run tries again."
            ) from error
