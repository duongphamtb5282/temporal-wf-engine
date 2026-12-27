"""Compresses and encrypts everything that Temporal stores for us (AD-11, ADR 0042).

Each payload is encrypted with AES-256-GCM under a new random nonce, together with its own
metadata, so that not even the kind of a value shows. The namespace, the workflow id, the format
and the key id are authenticated with it. So whoever can write to the database of Temporal can
not change a payload, nor move it to another run or namespace, without it being noticed. A
payload that is not encrypted is refused: accepting it would let anyone write one.

What this does NOT protect:

- Payloads of one run can be swapped, repeated or replaced by an older one of the same run. The
  SDK does not say reliably which step a payload belongs to, so it cannot be bound. Receipts in
  the database of the host still stop an effect from happening twice.
- Visible to all who can read that database: workflow ids, names of queues, activities and
  signals, types of errors, times, the number of steps, and the size of each payload. Because of
  the compression, a size says a little about the content.
- Deleting or stopping runs. The reconciler finds those.

A history can be replayed only under the namespace and workflow id it was written with: pass
``namespace`` to ``Replayer``."""

import copy
import hashlib
import json
import os
import zlib
from collections.abc import Sequence

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from google.protobuf.message import DecodeError
from temporalio.api.common.v1 import Payload
from temporalio.contrib.pydantic import PydanticPayloadConverter
from temporalio.converter import (
    DataConverter,
    DefaultFailureConverterWithEncodedAttributes,
    PayloadCodec,
    SerializationContext,
    WithSerializationContext,
)

KEY_BYTES = 32
# Of one payload before compression. The workflow stops at 1 MB of state long before, so this
# only keeps a few hostile bytes from filling the memory.
MAX_PAYLOAD_BYTES = 8 * 1024 * 1024

_ENCODING = b"binary/rule-engine-1"
_NONCE_BYTES = 12


class CodecError(Exception):
    """A payload cannot be encrypted or read. The message never holds a part of it."""


def data_converter(keys: Sequence[bytes]) -> DataConverter:
    """The one converter for clients, workers and tests. The first key encrypts."""
    return DataConverter(
        payload_converter_class=PydanticPayloadConverter,
        payload_codec=EncryptionCodec(keys),
        failure_converter_class=DefaultFailureConverterWithEncodedAttributes,
    )


class EncryptionCodec(PayloadCodec, WithSerializationContext):
    def __init__(self, keys: Sequence[bytes]) -> None:
        if not keys:
            raise CodecError("There is no key to encrypt with.")
        if any(len(key) != KEY_BYTES for key in keys):
            raise CodecError(f"A key must have {KEY_BYTES} bytes.")
        self._ciphers = {key_id(key): AESGCM(key) for key in keys}
        self._active = key_id(keys[0])
        self._place = ("", "")

    def with_context(self, context: SerializationContext) -> "EncryptionCodec":
        """Contexts of workflows and activities both name the workflow. The rest of an activity
        context can differ between the two ends, so it is not used."""
        bound = copy.copy(self)
        bound._place = (
            getattr(context, "namespace", None) or "",
            getattr(context, "workflow_id", None) or "",
        )
        return bound

    async def encode(self, payloads: Sequence[Payload]) -> list[Payload]:
        return [self._encrypt(payload) for payload in payloads]

    async def decode(self, payloads: Sequence[Payload]) -> list[Payload]:
        return [self._decrypt(payload) for payload in payloads]

    def _encrypt(self, payload: Payload) -> Payload:
        plain = payload.SerializeToString()
        if len(plain) > MAX_PAYLOAD_BYTES:
            raise CodecError(f"A payload is larger than {MAX_PAYLOAD_BYTES} bytes.")
        nonce = os.urandom(_NONCE_BYTES)
        sealed = self._ciphers[self._active].encrypt(
            nonce, zlib.compress(plain), self._bound_to(self._active)
        )
        return Payload(
            metadata={"encoding": _ENCODING, "key": self._active.encode()}, data=nonce + sealed
        )

    def _decrypt(self, payload: Payload) -> Payload:
        if payload.metadata.get("encoding") != _ENCODING:
            raise CodecError("A payload is not encrypted in a known format.")
        name = payload.metadata.get("key", b"").decode("ascii", "replace")
        cipher = self._ciphers.get(name)
        if cipher is None:
            raise CodecError(f"A payload needs a key that is not configured: {name[:16]!r}")
        nonce, sealed = payload.data[:_NONCE_BYTES], payload.data[_NONCE_BYTES:]
        try:
            compressed = cipher.decrypt(nonce, sealed, self._bound_to(name))
        except (InvalidTag, ValueError):  # ValueError: cut off within the nonce
            raise CodecError("A payload was changed, or belongs to another workflow.") from None
        try:
            return Payload.FromString(_decompress(compressed))
        except (zlib.error, DecodeError):
            raise CodecError("A payload is damaged.") from None

    def _bound_to(self, name: str) -> bytes:
        """As JSON, so that no two different lists give the same bytes."""
        return json.dumps([_ENCODING.decode(), name, *self._place]).encode()


def key_id(key: bytes) -> str:
    """Names a key without giving it away. It is computed, so it cannot be mixed up."""
    return hashlib.sha256(b"rule-engine-temporal key id:" + key).hexdigest()[:16]


def _decompress(data: bytes) -> bytes:
    stream = zlib.decompressobj()
    plain = stream.decompress(data, MAX_PAYLOAD_BYTES + 1)
    if len(plain) > MAX_PAYLOAD_BYTES:
        raise CodecError(f"A payload is larger than {MAX_PAYLOAD_BYTES} bytes.")
    if not stream.eof:
        raise CodecError("A payload is damaged.")
    return plain
