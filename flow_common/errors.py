"""Error vocabulary: categories, step failures, and errors raised to callers."""

from dataclasses import dataclass
from enum import Enum

# UP042 is refused below: ``StrEnum`` changes ``str()`` and ``format()`` from
# "ErrorCategory.CONFLICT" to "CONFLICT", which hosts may have in logs.


class ErrorCategory(str, Enum):  # noqa: UP042
    VALIDATION = "VALIDATION"
    NOT_FOUND = "NOT_FOUND"
    FORBIDDEN = "FORBIDDEN"
    CONFLICT = "CONFLICT"
    UNAVAILABLE = "UNAVAILABLE"
    INTERNAL = "INTERNAL"


class FlowErrorCode(str, Enum):  # noqa: UP042
    """Codes returned to callers of the service API."""

    INVALID_INPUT = "INVALID_INPUT"
    NOT_FOUND = "NOT_FOUND"
    INACTIVE = "INACTIVE"
    FORBIDDEN = "FORBIDDEN"
    INVALID_MODE = "INVALID_MODE"
    CONTRACT_MISMATCH = "CONTRACT_MISMATCH"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    UNAUTHENTICATED = "UNAUTHENTICATED"
    INVALID_SIGNAL = "INVALID_SIGNAL"
    OVERLOADED = "OVERLOADED"
    NOT_CANCELLABLE = "NOT_CANCELLABLE"
    KEY_BUSY = "KEY_BUSY"
    KEY_QUEUE_FULL = "KEY_QUEUE_FULL"
    KEY_NOT_RELEASABLE = "KEY_NOT_RELEASABLE"
    INVALID_DEFINITION = "INVALID_DEFINITION"
    ALREADY_SUBMITTED = "ALREADY_SUBMITTED"
    VERSION_CHANGED = "VERSION_CHANGED"
    NOT_SUBMITTED = "NOT_SUBMITTED"
    SELF_APPROVAL = "SELF_APPROVAL"
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"
    NOT_RESTORABLE = "NOT_RESTORABLE"
    STEP_NOT_ALLOWED = "STEP_NOT_ALLOWED"


ACTION_CRASHED = "ACTION_CRASHED"
# The runtime does not know an open run any more, or has ended it without telling.
RUNTIME_LOST = "RUNTIME_LOST"
MAX_CODE_LENGTH = 100


@dataclass(frozen=True)
class Failure:
    """A step failure. ``code`` is stable and routable, ``category`` drives defaults."""

    code: str
    category: ErrorCategory = ErrorCategory.INTERNAL

    def __post_init__(self) -> None:
        """Actions and services choose codes too. Whatever they give must fit where codes are
        stored, or the run could not end."""
        code = self.code if isinstance(self.code, str) else str(self.code)
        object.__setattr__(self, "code", code[:MAX_CODE_LENGTH])


class ActionError(Exception):
    """Raised by an action to fail its step with a declared code."""

    def __init__(self, code: str, category: ErrorCategory = ErrorCategory.INTERNAL):
        super().__init__(code)
        self.code = code
        self.category = category


class DeliveryError(Exception):
    """Raised by the message publisher hook when a message could not be delivered.

    ``retryable`` is False for failures that will never succeed (unknown topic, message too large)."""

    def __init__(self, message: str, *, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


class FlowEngineError(Exception):
    """Base for errors raised by the service API."""

    code: FlowErrorCode = FlowErrorCode.NOT_FOUND

    def __init__(self, message: str, *, field: str | None = None):
        super().__init__(message)
        self.message = message
        self.field = field


class FlowNotFound(FlowEngineError):
    code = FlowErrorCode.NOT_FOUND


class FlowInactive(FlowEngineError):
    code = FlowErrorCode.INACTIVE


class PermissionDenied(FlowEngineError):
    code = FlowErrorCode.FORBIDDEN


class InvalidMode(FlowEngineError):
    code = FlowErrorCode.INVALID_MODE


class ContractMismatch(FlowEngineError):
    code = FlowErrorCode.CONTRACT_MISMATCH


class IdempotencyConflict(FlowEngineError):
    code = FlowErrorCode.IDEMPOTENCY_CONFLICT


class InvalidSignal(FlowEngineError):
    code = FlowErrorCode.INVALID_SIGNAL


class Overloaded(FlowEngineError):
    """Too much pending work in the scope. The caller should retry after ``retry_after`` seconds."""

    code = FlowErrorCode.OVERLOADED

    def __init__(self, message: str, *, retry_after: int):
        super().__init__(message)
        self.retry_after = retry_after


class NotCancellable(FlowEngineError):
    code = FlowErrorCode.NOT_CANCELLABLE


class KeyBusy(FlowEngineError):
    """The flow allows one run at a time for a record, and there is one."""

    code = FlowErrorCode.KEY_BUSY


class KeyQueueFull(FlowEngineError):
    """As many runs as allowed already wait for the run that works on this record."""

    code = FlowErrorCode.KEY_QUEUE_FULL


class KeyNotReleasable(FlowEngineError):
    """The run may still work on its record."""

    code = FlowErrorCode.KEY_NOT_RELEASABLE


class InvalidInput(FlowEngineError):
    """Input failed validation. ``errors`` is a list of ``{field, message}`` dicts."""

    code = FlowErrorCode.INVALID_INPUT

    def __init__(self, errors: list[dict[str, str]]):
        super().__init__("Invalid input.")
        self.errors = errors


class InvalidDefinition(FlowEngineError):
    """A draft cannot be submitted. ``errors`` says why, one text for each problem."""

    code = FlowErrorCode.INVALID_DEFINITION

    def __init__(self, errors: list[str]):
        super().__init__("The definition is not valid.")
        self.errors = errors


class AlreadySubmitted(FlowEngineError):
    code = FlowErrorCode.ALREADY_SUBMITTED


class VersionChanged(FlowEngineError):
    """The version is no longer what the caller has read and wants to publish."""

    code = FlowErrorCode.VERSION_CHANGED


class NotSubmitted(FlowEngineError):
    """Nothing waits for approval: it was decided on or edited meanwhile, or never submitted."""

    code = FlowErrorCode.NOT_SUBMITTED


class SelfApproval(FlowEngineError):
    """The approver took part in the version, or nobody can tell that they did not."""

    code = FlowErrorCode.SELF_APPROVAL


class ApprovalRequired(FlowEngineError):
    """The version can only go live by the approval of a second person."""

    code = FlowErrorCode.APPROVAL_REQUIRED


class NotRestorable(FlowEngineError):
    """The version is a draft or a submission, so there is nothing to go back to."""

    code = FlowErrorCode.NOT_RESTORABLE


class StepNotAllowed(FlowEngineError):
    """The definition has steps that only an author may use."""

    code = FlowErrorCode.STEP_NOT_ALLOWED


class PublishError(Exception):
    """A flow definition failed publish-time validation."""

    def __init__(self, errors: list[str]):
        super().__init__("; ".join(errors))
        self.errors = errors


class BreakingChangeError(Exception):
    """Publishing would break clients and was not acknowledged."""

    def __init__(self, changes: list):
        super().__init__(
            "Breaking contract changes: " + "; ".join(str(change) for change in changes)
        )
        self.changes = changes


class ImmutableVersionError(Exception):
    """Only a draft can be edited."""
