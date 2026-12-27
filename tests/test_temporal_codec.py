"""What Temporal stores cannot be read or changed (AD-11, ADR 0042)."""

import asyncio
import base64
import os
import zlib

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from temporalio.api.common.v1 import Payload
from temporalio.api.failure.v1 import Failure
from temporalio.converter import ActivitySerializationContext, WorkflowSerializationContext
from temporalio.exceptions import ApplicationError

from rule_engine.runtime import RuntimeMisconfigured
from rule_engine_temporal import codec, conf
from rule_engine_temporal.codec import CodecError, EncryptionCodec, data_converter, key_id
from rule_engine_temporal.messages import StepFailure

KEY = bytes(range(32))
NEW_KEY = bytes(range(32, 64))
SECRET = "4711-secret-value"
CHANGED = "A payload was changed, or belongs to another workflow."


def workflow_context(workflow_id="run:1", namespace="prod"):
    return WorkflowSerializationContext(namespace=namespace, workflow_id=workflow_id)


def activity_context(**changes):
    values = {
        "namespace": "prod",
        "workflow_id": "run:1",
        "activity_id": "1",
        "activity_type": "run_action",
        "activity_task_queue": "effects",
        "workflow_type": "FlowRun",
        "is_local": False,
    }
    return ActivitySerializationContext(**{**values, **changes})


def encrypted(value, *, keys=(KEY,), context=None):
    converter = data_converter(keys).with_context(context or workflow_context())
    [payload] = asyncio.run(converter.encode([value]))
    return payload


def decrypted(payload, *, keys=(KEY,), context=None, hint=None):
    converter = data_converter(keys).with_context(context or workflow_context())
    [value] = asyncio.run(converter.decode([payload], [hint] if hint else None))
    return value


@pytest.mark.parametrize("value", [SECRET, None, b"\x00\xff", {"a": [1, "b", None]}, ""])
def test_a_value_comes_back(value):
    assert decrypted(encrypted(value)) == value


def test_a_model_comes_back():
    failure = StepFailure(code="DECLINED", category="REJECTED")

    assert decrypted(encrypted(failure), hint=StepFailure) == failure


def test_only_the_format_and_the_key_id_are_readable():
    payload = encrypted(SECRET)

    assert dict(payload.metadata) == {
        "encoding": b"binary/rule-engine-1",
        "key": key_id(KEY).encode(),
    }
    assert SECRET.encode() not in payload.SerializeToString()
    assert KEY not in payload.SerializeToString()


def test_the_same_value_never_looks_the_same():
    payloads = [encrypted(SECRET) for _ in range(20)]

    assert len({payload.data[:12] for payload in payloads}) == 20
    assert len({payload.data[12:] for payload in payloads}) == 20


def test_a_large_value_is_compressed():
    assert len(encrypted("a" * 100_000).data) < 1_000


def test_the_first_key_encrypts_and_every_key_decrypts():
    old, new = encrypted(SECRET), encrypted(SECRET, keys=(NEW_KEY, KEY))

    assert new.metadata["key"] == key_id(NEW_KEY).encode()
    assert decrypted(old, keys=(NEW_KEY, KEY)) == SECRET
    # The release before: it knows the new key and still encrypts with the old one.
    assert decrypted(new, keys=(KEY, NEW_KEY)) == SECRET


def test_an_unknown_key_is_named():
    with pytest.raises(CodecError) as error:
        decrypted(encrypted(SECRET), keys=(NEW_KEY,))

    assert str(error.value) == (f"A payload needs a key that is not configured: {key_id(KEY)!r}")


def test_every_changed_byte_is_noticed():
    payload = encrypted("x")

    for position in range(len(payload.data)):
        data = bytearray(payload.data)
        data[position] ^= 1
        with pytest.raises(CodecError) as error:
            decrypted(Payload(metadata=payload.metadata, data=bytes(data)))
        assert str(error.value) == CHANGED


@pytest.mark.parametrize("length", [0, 1, 11, 12, 27])
def test_a_payload_that_was_cut_off_is_refused(length):
    payload = encrypted(SECRET)

    with pytest.raises(CodecError) as error:
        decrypted(Payload(metadata=payload.metadata, data=payload.data[:length]))

    assert str(error.value) == CHANGED


def test_the_key_id_is_authenticated(monkeypatch):
    """Even if two ids led to the same key, a payload could not change its id."""
    both = EncryptionCodec([KEY, NEW_KEY])
    both._ciphers[key_id(NEW_KEY)] = AESGCM(KEY)
    [payload] = asyncio.run(both.encode([Payload(data=b"x")]))
    payload.metadata["key"] = key_id(NEW_KEY).encode()

    with pytest.raises(CodecError) as error:
        asyncio.run(both.decode([payload]))

    assert str(error.value) == CHANGED


@pytest.mark.parametrize(
    ("_case", "context"),
    [
        ("another run", workflow_context(workflow_id="run:2")),
        ("another namespace", workflow_context(namespace="staging")),
        ("moved between the two", workflow_context(namespace="prodrun", workflow_id=":1")),
        ("an activity of another run", activity_context(workflow_id="run:2")),
    ],
)
def test_a_payload_of_another_place_is_refused(_case, context):
    payload = encrypted(SECRET)

    with pytest.raises(CodecError) as error:
        decrypted(payload, context=context)

    assert str(error.value) == CHANGED


def test_a_payload_without_a_place_is_refused_in_a_workflow():
    [payload] = asyncio.run(data_converter([KEY]).encode([SECRET]))

    with pytest.raises(CodecError) as error:
        decrypted(payload)

    assert str(error.value) == CHANGED


def test_workflow_and_activity_read_each_other():
    """Whatever else the two ends say about the activity: the SDK does not promise that it is
    the same."""
    payload = encrypted(SECRET, context=activity_context())

    assert decrypted(payload, context=workflow_context()) == SECRET
    assert decrypted(payload, context=activity_context(activity_type=None)) == SECRET


@pytest.mark.parametrize("encoding", [b"json/plain", b"binary/encrypted", None])
def test_a_payload_that_is_not_encrypted_is_refused(encoding):
    metadata = {} if encoding is None else {"encoding": encoding}

    with pytest.raises(CodecError) as error:
        decrypted(Payload(metadata=metadata, data=b'"forged"'))

    assert str(error.value) == "A payload is not encrypted in a known format."


def sealed_by_hand(compressed):
    """What only someone with the key can make."""
    made = EncryptionCodec([KEY]).with_context(workflow_context())
    nonce = os.urandom(12)
    data = made._ciphers[key_id(KEY)].encrypt(nonce, compressed, made._bound_to(key_id(KEY)))
    metadata = {"encoding": b"binary/rule-engine-1", "key": key_id(KEY).encode()}
    return Payload(metadata=metadata, data=nonce + data)


@pytest.mark.parametrize(
    ("_case", "compressed", "message"),
    [
        (
            "grows without end",
            zlib.compress(bytes(codec.MAX_PAYLOAD_BYTES + 1)),
            "A payload is larger than 8388608 bytes.",
        ),
        ("not compressed", b"plain", "A payload is damaged."),
        ("cut off", zlib.compress(b"x" * 100)[:-5], "A payload is damaged."),
        ("not a payload", zlib.compress(b"\xff\xff"), "A payload is damaged."),
    ],
    ids=lambda value: "" if isinstance(value, bytes) else None,
)
def test_bad_content_is_refused(_case, compressed, message):
    with pytest.raises(CodecError) as error:
        decrypted(sealed_by_hand(compressed))

    assert str(error.value) == message


def test_what_could_not_be_read_again_is_not_written():
    with pytest.raises(CodecError) as error:
        encrypted("a" * codec.MAX_PAYLOAD_BYTES)

    assert str(error.value) == "A payload is larger than 8388608 bytes."


def test_message_stack_trace_and_details_of_a_failure_are_encrypted():
    converter = data_converter([KEY]).with_context(activity_context())
    failure = Failure()
    try:
        try:
            raise ValueError(f"cause {SECRET}")
        except ValueError as cause:
            raise ApplicationError(f"text {SECRET}", SECRET, type="Lost") from cause
    except ApplicationError as error:
        asyncio.run(converter.encode_failure(error, failure))
    stored = failure.SerializeToString()
    read = asyncio.run(converter.decode_failure(failure))

    assert SECRET.encode() not in stored
    assert b"test_temporal_codec" not in stored
    assert (read.message, read.type, list(read.details)) == (f"text {SECRET}", "Lost", [SECRET])
    assert read.__cause__.message == f"cause {SECRET}"


# ------------------------------------------------------------------------------ the keys


def text(key):
    return base64.b64encode(key).decode()


def test_keys_from_the_settings(settings):
    settings.RULE_ENGINE_TEMPORAL_CODEC_KEYS = [text(NEW_KEY), text(KEY)]

    assert conf.codec_keys() == (NEW_KEY, KEY)


NAME = "RULE_ENGINE_TEMPORAL_CODEC_KEYS"
HOW = "Make a key with: openssl rand -base64 32"


@pytest.mark.parametrize(
    ("_case", "value", "message"),
    [
        ("none", [], f"{NAME} is not set. {HOW}"),
        ("not a list", text(KEY), f"{NAME} must be a list of keys."),
        ("null", None, f"{NAME} must be a list of keys."),
        (
            "too short",
            [text(KEY), text(KEY[:16])],
            f"{NAME}[1] is not the base64 text of 32 bytes. {HOW}",
        ),
        ("not base64", ["hunter2!"], f"{NAME}[0] is not the base64 text of 32 bytes. {HOW}"),
        ("null key", [None], f"{NAME}[0] is not the base64 text of 32 bytes. {HOW}"),
    ],
)
def test_bad_keys_are_refused_without_showing_them(settings, _case, value, message):
    settings.RULE_ENGINE_TEMPORAL_CODEC_KEYS = value

    with pytest.raises(RuntimeMisconfigured) as error:
        conf.codec_keys()

    assert str(error.value) == message


def test_without_the_setting_there_are_no_keys(settings):
    assert not hasattr(settings, NAME)
    with pytest.raises(RuntimeMisconfigured):
        conf.codec_keys()


@pytest.mark.parametrize("keys", [[], [KEY[:31]]])
def test_there_is_no_codec_without_a_good_key(keys):
    with pytest.raises(CodecError):
        data_converter(keys)
