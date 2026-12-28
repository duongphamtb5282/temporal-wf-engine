import asyncio
import signal

from django.core.management.base import BaseCommand, CommandError

from flow_core.execution.runtime import RuntimeMisconfigured, RuntimeUnavailable
from flow_core.models import FlowRun
from flow_temporal import worker


class Command(BaseCommand):
    help = (
        "Work on the flows of a Temporal runtime until SIGTERM. With --verify, replay recent"
        " histories with this code instead, and fail if one is decided differently."
    )

    def add_arguments(self, parser):
        parser.add_argument("--runtime", default="", help="Needed if FLOW_RUNTIMES has several.")
        parser.add_argument("--queues", default="flow,effects,requests")
        parser.add_argument("--threads", type=int, default=20, help="For each activity queue.")
        parser.add_argument("--verify", action="store_true")
        parser.add_argument("--limit", type=int, default=200, help="Runs to replay.")

    def handle(self, *args, **options):
        if options["threads"] < 1:
            raise CommandError("--threads must be at least 1.")
        try:
            remote = worker.ready_runtime(options["runtime"])
            if options["verify"]:
                self._verify(remote, options["limit"])
            else:
                queues = worker.parse_queues(options["queues"])
                asyncio.run(self._serve(remote, queues, options["threads"]))
        except (RuntimeMisconfigured, RuntimeUnavailable) as error:
            raise CommandError(str(error)) from None

    async def _serve(self, remote, queues, threads):
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for number in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(number, stop.set)
        await worker.serve(remote, queues, threads=threads, stop=stop)

    def _verify(self, remote, limit):
        runs = FlowRun.objects.filter(runtime=remote.name, runtime_ack_at__isnull=False)
        run_ids = [str(pk) for pk in runs.order_by("-created_at").values_list("pk", flat=True)[:limit]]
        replayed, failed = asyncio.run(worker.verify(remote, run_ids))
        if failed:
            raise CommandError(
                f"{len(failed)} of {replayed} histories do not replay: {', '.join(failed[:10])}"
            )
        self.stdout.write(f"{replayed} histories replay.")
