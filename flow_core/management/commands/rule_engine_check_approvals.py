from django.core.management.base import BaseCommand, CommandError

from ...authoring.lifecycle import live_without_approval


class Command(BaseCommand):
    help = "Fail if a live flow version has no approval record for its hash, and name each."

    def handle(self, *args, **options):
        missing = [
            f"{flow.scope}/{flow.slug} version {flow.active_version.number}"
            for flow in live_without_approval()
        ]
        if missing:
            raise CommandError("No approval record: " + ", ".join(missing))
        self.stdout.write("Every live flow version has an approval record.")
