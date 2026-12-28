"""The sealed trail of a run as bytes: which way it went and why, never a value.

The first byte is the format number. Then come the texts, each once, and the records. A record
starts with a bit mask of the fields that differ from their default, in the order of the
dataclass, and holds only those.

To add a field, append it to its dataclass with a default and raise ``FORMAT``. Older trails
stay readable, because the bit of the new field is never set in them. Never remove a field,
move one, change a default, or change ``KNOWN_TEXTS``: stored trails depend on them."""

import re
from collections.abc import Iterator
from dataclasses import MISSING, Field, dataclass, fields
from typing import Any

FORMAT = 2

# Texts that nearly every trail has. They are not stored; any other text is.
KNOWN_TEXTS = ("", "SUCCEEDED", "FAILED", "RETRYING", "FORKED", "TIMED_OUT", "SKIPPED")
KNOWN_TEXTS += ("COMPENSATION", "CONFIRM", "CANCELLED", "UNAVAILABLE", "INTERNAL")


# The status of a request whose worker did not record how it went.
UNKNOWN = "UNKNOWN"


class TrailError(ValueError):
    """The bytes are not a trail that this release can read."""

# Actions and services choose their error codes, so one may really be a sentence with values.
_CODE = re.compile(r"[\w.:/-]*", re.ASCII)
NOT_A_CODE = "NOT_A_CODE"


def safe_code(value: str) -> str:
    """What a trail may keep of an error code."""
    return value if _CODE.fullmatch(value) else NOT_A_CODE


@dataclass(frozen=True)
class Step:
    """One attempt. Times are milliseconds since the run was created."""

    step: str
    status: str
    # ``fork:branch``, or empty on the main path.
    branch: str = ""
    kind: str = "FORWARD"
    attempt: int = 1
    at_ms: int = 0
    duration_ms: int = 0
    error_category: str = ""
    error_code: str = ""
    http_status: int | None = None
    retry_delay_ms: int | None = None
    next_step: str = ""
    # Of a decision: the case that held, from 0, or None for the default, and what each check
    # gave. See ``semantics.conditions.evaluate_condition``.
    case: int | None = None
    checks: str = ""
    # The build of the worker that ran a step with an effect. Empty for any other step.
    build: str = ""


@dataclass(frozen=True)
class Branch:
    """How a branch stood when the run ended. It may still have been working."""

    fork: str
    name: str
    status: str
    error_code: str = ""
    ended_ms: int | None = None


@dataclass(frozen=True)
class Signal:
    """That a signal arrived. Its content is not kept."""

    name: str
    received_ms: int = 0
    consumed_ms: int | None = None


@dataclass(frozen=True)
class Control:
    """What an operator did."""

    action: str
    at_ms: int = 0
    actor_kind: str = ""
    actor_id: str = ""
    reason: str = ""
    status_before: str = ""


@dataclass(frozen=True)
class Trail:
    steps: tuple[Step, ...] = ()
    branches: tuple[Branch, ...] = ()
    signals: tuple[Signal, ...] = ()
    controls: tuple[Control, ...] = ()


_SECTIONS = (("steps", Step), ("branches", Branch), ("signals", Signal), ("controls", Control))
_FIELDS: dict[type, tuple[Field, ...]] = {record: fields(record) for _, record in _SECTIONS}


def encode(trail: Trail) -> bytes:
    numbers = {text: number for number, text in enumerate(KNOWN_TEXTS)}
    body = bytearray()
    for section, record in _SECTIONS:
        rows = getattr(trail, section)
        _put(body, len(rows))
        for row in rows:
            _put_record(body, row, _FIELDS[record], numbers)
    head = bytearray([FORMAT])
    own_texts = list(numbers)[len(KNOWN_TEXTS) :]
    _put(head, len(own_texts))
    for text in own_texts:
        data = text.encode()
        _put(head, len(data))
        head += data
    return bytes(head + body)


def decode(data: bytes) -> Trail:
    if data and not 1 <= data[0] <= FORMAT:
        raise TrailError(f"Unknown trail format: {data[0]}")
    source = iter(data[1:])
    try:
        texts = [*KNOWN_TEXTS, *(_take_text(source) for _ in range(_take(source)))]
        trail = Trail(
            **{
                section: tuple(_take_record(source, record, texts) for _ in range(_take(source)))
                for section, record in _SECTIONS
            }
        )
    except (_CutOff, IndexError, UnicodeDecodeError, TypeError) as error:
        raise TrailError("The trail is damaged.") from error
    if not data or next(source, None) is not None:
        raise TrailError("The trail is damaged.")
    return trail


class _CutOff(Exception):
    pass


def _put(out: bytearray, number: int) -> None:
    """Seven bits in each byte, the lowest first. The eighth says that more follow."""
    while number > 0x7F:
        out.append(number & 0x7F | 0x80)
        number >>= 7
    out.append(number)


def _take(source: Iterator[int]) -> int:
    number = shift = 0
    while True:
        byte = next(source, None)
        if byte is None:
            raise _CutOff
        number |= (byte & 0x7F) << shift
        if byte < 0x80:
            return number
        shift += 7


def _take_text(source: Iterator[int]) -> str:
    data = bytes(byte for _, byte in zip(range(_take(source)), source, strict=False))
    return data.decode()


def _put_record(
    out: bytearray, row: Any, columns: tuple[Field, ...], numbers: dict[str, int]
) -> None:
    mask = 0
    values = bytearray()
    for bit, column in enumerate(columns):
        value = getattr(row, column.name)
        if column.default is not MISSING and value == column.default:
            continue
        mask |= 1 << bit
        if column.type is str:
            _put(values, numbers.setdefault(value, len(numbers)))
        else:
            # Clocks of two machines differ, so a time can be before the start of the run.
            _put(values, value * 2 if value >= 0 else -value * 2 - 1)
    _put(out, mask)
    out += values


def _take_record(source: Iterator[int], record: type, texts: list[str]) -> Any:
    mask = _take(source)
    columns = _FIELDS[record]
    if mask >> len(columns):
        raise _CutOff
    values = {}
    for bit, column in enumerate(columns):
        if mask >> bit & 1:
            number = _take(source)
            if column.type is str:
                values[column.name] = texts[number]
            else:
                values[column.name] = -(number + 1) // 2 if number & 1 else number // 2
    return record(**values)
