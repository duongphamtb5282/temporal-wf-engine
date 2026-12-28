import signal
import threading

from django.core.management.base import BaseCommand, CommandError

from flow_temporal import sweeper


class Command(BaseCommand):
    help = (
        "Tell the runtimes what they missed, record their outages and end lost runs. Runs until it"
        " gets SIGTERM. Any number of them may run at the same time."
    )

    def add_arguments(self, parser):
        parser.add_argument("--once", action="store_true", help="Do one round, for cron.")

    def handle(self, *args, **options):
        work = sweeper.rounds()
        if not work:
            raise CommandError("FLOW_RUNTIMES has no runtime to look after.")
        stop = threading.Event()
        before = {
            number: signal.signal(number, lambda *_: stop.set())
            for number in (signal.SIGTERM, signal.SIGINT)
        }
        try:
            ended = sweeper.run(work, stop, once=options["once"])
        finally:
            for number, handler in before.items():
                signal.signal(number, handler)
        if not ended:
            raise CommandError("A round did not end in time. Its rows are taken up again later.")
