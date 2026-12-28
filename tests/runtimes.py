"""A runtime that only remembers what it was told. The fixture ``remote`` puts it in place."""

from flow_core.domain.semantics.trail import Trail
from flow_core.execution.runtime import RunState

REMOTE = "temporal:eu-1"


class FakeRuntime:
    """``calls`` has the method and the key of the row of each call, also of those that fail.

    Set ``error`` to one of the errors in ``flow_core.execution.runtime``, and every call raises it until it
    is ``None`` again. ``reasons`` is what ``unsupported`` answers. ``closed`` has the keys of the
    runs that ``is_open`` does not find."""

    def __init__(self, name, options):
        self.name = name
        self.options = options
        self.calls = []
        self.error = None
        self.reasons = []
        self.closed = set()
        # What ``describe`` answers.
        self.state = RunState(Trail())

    def start(self, run):
        self._call("start", run)

    def signal(self, signal):
        self._call("signal", signal)

    def cancel(self, run):
        self._call("cancel", run)

    def describe(self, run):
        self._call("describe", run)
        return self.state

    def unsupported(self, definition):
        return list(self.reasons)

    def ping(self):
        if self.error is not None:
            raise self.error

    def is_open(self, run):
        self._call("is_open", run)
        return run.pk not in self.closed

    def _call(self, method, row):
        self.calls.append((method, row.pk))
        if self.error is not None:
            raise self.error
