"""A runtime that only remembers what it was told. The fixture ``remote`` puts it in place."""

from rule_engine.runtime import RunState
from rule_engine.semantics.trail import Trail

REMOTE = "temporal:eu-1"


class FakeRuntime:
    """``calls`` has the method and the key of the row of each call, also of those that fail.

    Set ``error`` to one of the errors in ``rule_engine.runtime``, and every call raises it until it
    is ``None`` again. ``reasons`` is what ``unsupported`` answers. ``closed`` has the keys of the
    runs that ``is_open`` does not find."""

    def __init__(self, name, options):
        self.name = name
        self.options = options
        self.calls = []
        self.error = None
        self.reasons = []
        self.closed = set()

    def start(self, run):
        self._call("start", run)

    def signal(self, signal):
        self._call("signal", signal)

    def cancel(self, run):
        self._call("cancel", run)

    def describe(self, run):
        self._call("describe", run)
        return RunState(Trail())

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
