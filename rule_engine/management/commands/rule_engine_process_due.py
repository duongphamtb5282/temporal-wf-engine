from django.core.management.base import BaseCommand

from rule_engine.engine.scheduler import process_due


class Command(BaseCommand):
    help = "Advance due flow runs and branches once. Run it every few seconds from cron or a loop."

    def add_arguments(self, parser):
        parser.add_argument("--limit", type=int, default=100)

    def handle(self, *args, **options):
        claimed = process_due(limit=options["limit"])
        self.stdout.write(f"Advanced {claimed} run(s) or branch(es).")
