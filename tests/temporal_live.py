"""The whole Temporal runtime, for tests: Temporal's time-skipping test server, the real client,
workflow, activities and worker, and the real database. The engine clock follows the clock of the
server, so a skipped wait has passed for both."""

import asyncio
import base64
import os
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

from temporalio.testing import WorkflowEnvironment

from flow_common import clock
from flow_core.execution import runtime as runtimes
from flow_core.models import TERMINAL_RUN_STATUSES, FlowRun
from flow_integrations import outbox
from flow_temporal import messages, worker
from flow_temporal.codec import data_converter

NAME = "temporal:test"
KEY = os.urandom(32)
QUEUES = ("flow", "effects", "requests")
# Of real time. Only a mistake needs so long, or a very busy machine.
PATIENCE_SECONDS = 60


class Live:
    def __init__(self, path: str):
        self._loop = asyncio.new_event_loop()
        threading.Thread(target=self._loop.run_forever, daemon=True).start()
        self.env = self.wait(
            WorkflowEnvironment.start_time_skipping(
                data_converter=data_converter([KEY]), test_server_existing_path=path
            )
        )
        self.address = self.env.client.service_client.config.target_host
        self._offset = timedelta()

    def wait(self, work):
        return asyncio.run_coroutine_threadsafe(work, self._loop).result(PATIENCE_SECONDS * 2)

    def configure(self, settings, monkeypatch) -> None:
        settings.FLOW_TEMPORAL_CODEC_KEYS = [base64.b64encode(KEY).decode()]
        settings.FLOW_RUNTIMES = {
            NAME: {
                "CLASS": "flow_temporal.client.TemporalRuntime",
                "ADDRESS": self.address,
                "NAMESPACE": "default",
                "TLS": False,
            }
        }
        monkeypatch.setattr(runtimes, "_remote", {})
        self.follow_server_clock()
        monkeypatch.setattr(clock, "now", lambda: datetime.now(UTC) + self._offset)
        monkeypatch.setattr("django.utils.timezone.now", lambda: clock.now())

    def follow_server_clock(self) -> None:
        self._offset = self.wait(self.env.get_current_time()) - datetime.now(UTC)

    @contextmanager
    def workers(self):
        """With the runtime of the current settings."""
        stop = asyncio.Event()
        serving = asyncio.run_coroutine_threadsafe(
            worker.serve(runtimes.get_remote(NAME), QUEUES, threads=4, stop=stop), self._loop
        )
        try:
            yield
        finally:
            self._loop.call_soon_threadsafe(stop.set)
            serving.result(PATIENCE_SECONDS)

    def settle(self, run: FlowRun) -> None:
        """Until the run has ended or does nothing but wait. Messages that are due are sent."""
        end = time.monotonic() + PATIENCE_SECONDS
        before = None
        while time.monotonic() < end:
            run.refresh_from_db()
            if run.status in TERMINAL_RUN_STATUSES:
                self.wait(self._handle(run).result())
                break
            try:
                state = runtimes.get_remote(NAME).describe(run)
            except (runtimes.RuntimeUnavailable, runtimes.RunClosed):
                state = None
            waiting = state is not None and state.open
            if waiting and all(step.status != "RUNNING" for step in state.open):
                if state == before:
                    break
                before = state
            time.sleep(0.05)
        else:
            raise AssertionError(f"never settled: {before}")
        outbox.deliver_due()

    def advance(self, seconds: float) -> None:
        self.wait(self.env.sleep(timedelta(seconds=seconds)))
        self.follow_server_clock()

    def history_bytes(self, run: FlowRun) -> bytes:
        history = self.wait(self._handle(run).fetch_history())
        return b"".join(event.SerializeToString() for event in history.events)

    def _handle(self, run: FlowRun):
        return self.env.client.get_workflow_handle(messages.workflow_id(str(run.pk)))

    def close(self) -> None:
        self.wait(self.env.shutdown())
        self._loop.call_soon_threadsafe(self._loop.stop)
