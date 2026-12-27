"""Helpers for flow definitions in tests."""

import copy
from typing import Any

REASON = "nothing to undo in this test"
NOT_UNDONE = {"undo": "none", "undo_reason": REASON}
_SILENT_METHODS = ("GET",)


def with_declared_undo(definition: dict[str, Any]) -> dict[str, Any]:
    """A copy in which every step that must say how it is undone, and does not, says that it
    is not undone. Most tests are about something else."""
    result = copy.deepcopy(definition)
    for step in result.get("steps", {}).values():
        has_effect = step["type"] in ("action", "publish") or (
            step["type"] == "request" and step.get("method") not in _SILENT_METHODS
        )
        if has_effect and not any(step.get(way) for way in ("compensate", "no_return", "undo")):
            step |= NOT_UNDONE
    return result


def keyed_flow(concurrency: str | None, **extra: Any) -> dict[str, Any]:
    """Waits for the signal ``go``, so that a run keeps the key of its order until then."""
    setting = {} if concurrency is None else {"concurrency": concurrency}
    return {
        "input": {"fields": [{"name": "order_id", "type": "string"}]},
        "correlation": "$.input.order_id",
        "start": "wait",
        "steps": {
            "wait": {"type": "await_signal", "signal": "go", "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
        **setting,
        **extra,
    }
