"""What is known about each request that can change something (AD-35).

``SENT`` is committed before the request leaves. If the worker dies after that, the next one
finds the receipt and knows that the service may have done the work.

A worker that stops for longer than the stale limit between that commit and the call still sends
when it wakes up. Only the idempotency key protects against that.

The caller holds the claim on the run or branch in the same transaction as every write here,
so a worker that lost its claim cannot write. Flows with requests never run inside the caller's
transaction (``needs_async``), so these commits are real.

Requests that undo a step have no receipt: they are sent until they succeed, so they must be safe
to repeat."""

from dataclasses import asdict, dataclass
from typing import Any

from django.db.models import QuerySet

from ..models import WITHOUT_EFFECT_RECEIPT_STATES, ReceiptState, StepKind, StepReceipt


def possible_effects(run_id: Any) -> QuerySet[StepReceipt]:
    """Of the steps themselves, not of undoing them: each attempt that took effect or may have."""
    forward = StepReceipt.objects.filter(run_id=run_id, kind=StepKind.FORWARD)
    return forward.exclude(state__in=WITHOUT_EFFECT_RECEIPT_STATES)


@dataclass(frozen=True)
class ReceiptKey:
    """One attempt of one step, or of undoing it."""

    run_id: Any
    branch_key: str
    step_key: str
    attempt: int
    kind: str = StepKind.FORWARD

    def find(self) -> StepReceipt | None:
        return self._rows().first()

    def sending(self, known: StepReceipt | None, *, build_id: str) -> None:
        """Call before the request leaves, with what ``find`` gave. An earlier send without an
        answer stays uncertain whatever the answer to this one is, unless it succeeds."""
        if known is None:
            StepReceipt.objects.create(**asdict(self), state=ReceiptState.SENT, build_id=build_id)
        else:
            void = known.state == ReceiptState.VOID
            state = ReceiptState.SENT if void else ReceiptState.UNKNOWN
            self._rows().update(state=state, build_id=build_id)

    def succeeded(self, saved: dict[str, Any]) -> None:
        self._rows().update(state=ReceiptState.DONE, saved=saved)

    def failed(self, known: StepReceipt | None, *, had_no_effect: bool) -> bool:
        """Return whether this attempt may have taken effect.

        ``had_no_effect`` speaks for this send only. It does not settle an earlier one that got
        no answer, which ``known`` shows."""
        settled = known is None or known.state == ReceiptState.VOID
        state = ReceiptState.VOID if had_no_effect and settled else ReceiptState.UNKNOWN
        self._rows().filter(state=ReceiptState.SENT).update(state=state)
        return state == ReceiptState.UNKNOWN

    def is_uncertain(self) -> bool:
        """Whether any attempt of the step may have taken effect."""
        return self._uncertain().exists()

    def confirmed(self, saved: dict[str, Any]) -> None:
        """The service says that the step took effect, and what it answered."""
        self._uncertain().update(state=ReceiptState.DONE, saved=saved)

    def _uncertain(self):
        step = {name: value for name, value in asdict(self).items() if name != "attempt"}
        return StepReceipt.objects.filter(**step, state=ReceiptState.UNKNOWN)

    def _rows(self):
        return StepReceipt.objects.filter(**asdict(self))
