"""How much one run may keep in Temporal (AD-8).

Runs in progress were decided with these numbers. To change one, or how a size is measured, use
``workflow.patched``."""

from typing import Any

from pydantic_core import to_json

from flow_common.errors import ErrorCategory, Failure
from flow_core.domain.semantics.steps import StepFailed

MAX_PAYLOAD_BYTES = 256 * 1024
MAX_STATE_BYTES = 1024 * 1024
MAX_FORK_BYTES = 20 * 1024 * 1024
# After so many events the workflow continues as new.
MAX_EVENTS = 3000

PAYLOAD_TOO_LARGE = Failure("PAYLOAD_TOO_LARGE", ErrorCategory.VALIDATION)


def size_of(value: Any) -> int:
    """Bytes as JSON, before compression and encryption."""
    return len(to_json(value))


def check_payload(size: int) -> None:
    if size > MAX_PAYLOAD_BYTES:
        raise StepFailed(PAYLOAD_TOO_LARGE)


class StateSize:
    """The variables of the main path, and what each branch has changed in its own copy."""

    def __init__(self) -> None:
        self._parts: dict[str, int] = {}

    def replace(self, part: str, value: Any) -> None:
        """Refuses a value that makes the state too large, and keeps the old one."""
        size = size_of(value)
        others = sum(self._parts.values()) - self._parts.get(part, 0)
        if others + size > MAX_STATE_BYTES:
            raise StepFailed(PAYLOAD_TOO_LARGE)
        self._parts[part] = size

    def note(self, part: str, value: Any) -> None:
        """For a value that is there anyway."""
        self._parts[part] = size_of(value)
