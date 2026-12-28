"""Settings of the Temporal runtime, ``FLOW_TEMPORAL_<NAME>``, and the options of one
cluster in ``FLOW_RUNTIMES``. Read when a runtime is created, never in workflow code."""

import base64
import binascii
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from django.conf import settings

from flow_core.execution.runtime import RuntimeMisconfigured

from .codec import KEY_BYTES

DEFAULTS: dict[str, Any] = {
    # Base64 of 32 random bytes each. The first encrypts, all of them decrypt. Not the keys of
    # ``FLOW_SECRET_KEYS``.
    "CODEC_KEYS": [],
    # Paths: {"CERT": ..., "KEY": ..., "CA": ..., "SERVER_NAME": ...}, the last two optional.
    # ``False`` connects without TLS and is for development and tests only.
    "TLS": None,
    # Put before the name of every task queue. Two environments that share a namespace need
    # different ones, or they take each other's work.
    "TASK_QUEUE_PREFIX": "",
    # Connectors that need a rate limit or isolation. Their requests go to the queue
    # ``requests.<connector>``, which needs workers of its own.
    "CONNECTOR_QUEUES": [],
    # For the sweeper. The two rates hold for each runtime and for all sweepers together.
    # Runs and signals that a runtime is told about again. 0 stops it.
    "RESENDS_PER_SECOND": 200,
    # A younger row is still being told by the process that wrote it.
    "RESEND_AFTER_SECONDS": 5,
    # Open runs that are looked up in their runtime. 0 stops it.
    "CHECKS_PER_SECOND": 50,
    # A run is looked up again after this time. No run is taken for lost before its runtime has
    # answered for as long after an outage.
    "CHECK_AFTER_SECONDS": 300,
    # If more than this share of the runs that were looked up is missing, none of them ends: then
    # it is more likely that the runtime lost its memory. 1 ends them all the same.
    "MAX_LOST_SHARE": 0.2,
}
_NEW_KEY = "openssl rand -base64 32"


@dataclass(frozen=True)
class TlsFiles:
    cert: str
    key: str
    # Empty: the authorities that the system trusts.
    ca: str = ""
    # The name in the certificate of the server, if it is not the one in the address.
    server_name: str = ""


@dataclass(frozen=True)
class Cluster:
    """Everything a connection depends on. Equal clusters share one."""

    address: str
    namespace: str
    # None: no TLS.
    tls: TlsFiles | None
    codec_keys: tuple[bytes, ...] = field(repr=False)


def get(name: str) -> Any:
    return getattr(settings, f"FLOW_TEMPORAL_{name}", DEFAULTS[name])


def seconds(name: str) -> timedelta:
    return timedelta(seconds=get(name))


def codec_keys() -> tuple[bytes, ...]:
    """The error names the position of a bad key and never shows it."""
    values = get("CODEC_KEYS")
    where = "FLOW_TEMPORAL_CODEC_KEYS"
    if not isinstance(values, (list, tuple)):
        raise RuntimeMisconfigured(f"{where} must be a list of keys.")
    if not values:
        raise RuntimeMisconfigured(f"{where} is not set. Make a key with: {_NEW_KEY}")
    keys = tuple(_decoded(value) for value in values)
    for position, key in enumerate(keys):
        if len(key) != KEY_BYTES:
            raise RuntimeMisconfigured(
                f"{where}[{position}] is not the base64 text of {KEY_BYTES} bytes."
                f" Make a key with: {_NEW_KEY}"
            )
    return keys


def _decoded(value: Any) -> bytes:
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, TypeError, ValueError):
        return b""


def read_options(name: str, options: Mapping[str, Any]) -> tuple[Cluster, str]:
    """The cluster, and the prefix of its task queues."""
    known = {"ADDRESS", "NAMESPACE", "TLS", "TASK_QUEUE_PREFIX"}
    unknown = sorted(str(option) for option in set(options) - known)
    if unknown:
        raise RuntimeMisconfigured(f"{name}: unknown options: {', '.join(unknown)}")
    for option in ("ADDRESS", "NAMESPACE"):
        if not options.get(option):
            raise RuntimeMisconfigured(f"{name}: {option} is missing.")
    prefix = options.get("TASK_QUEUE_PREFIX", get("TASK_QUEUE_PREFIX"))
    texts = {**options, "TASK_QUEUE_PREFIX": prefix}
    for option in ("ADDRESS", "NAMESPACE", "TASK_QUEUE_PREFIX"):
        if not isinstance(texts[option], str):
            raise RuntimeMisconfigured(f"{name}: {option} must be text.")
    if "://" in options["ADDRESS"]:
        raise RuntimeMisconfigured(f"{name}: ADDRESS must look like host:port.")
    cluster = Cluster(
        address=options["ADDRESS"],
        namespace=options["NAMESPACE"],
        tls=_tls_files(name, options.get("TLS", get("TLS"))),
        codec_keys=codec_keys(),
    )
    return cluster, prefix


def _tls_files(name: str, paths: Any) -> TlsFiles | None:
    if paths is False:
        return None
    if not isinstance(paths, Mapping):
        raise RuntimeMisconfigured(
            f"{name}: TLS must have the paths CERT and KEY. False turns it off, for development."
        )
    unknown = sorted(str(path) for path in set(paths) - {"CERT", "KEY", "CA", "SERVER_NAME"})
    if unknown:
        raise RuntimeMisconfigured(f"{name}: unknown options in TLS: {', '.join(unknown)}")
    if not paths.get("CERT") or not paths.get("KEY"):
        raise RuntimeMisconfigured(f"{name}: TLS needs both CERT and KEY.")
    return TlsFiles(
        cert=str(paths["CERT"]),
        key=str(paths["KEY"]),
        ca=str(paths.get("CA") or ""),
        server_name=paths.get("SERVER_NAME") or "",
    )
