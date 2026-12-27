"""Auth profiles. A connector owns named profiles; a step only names the profile it wants.

Secrets are references resolved at send time. Credentials never appear in a flow definition,
in logs, or in stored step rows.
"""

import base64
import hashlib
import hmac
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Union
from urllib.parse import urlencode

from django.core.cache import cache
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from flow_common import clock
from flow_common.errors import ErrorCategory

from ..secrets import SecretError, resolve_secret
from .sender import HttpError, HttpNetworkError, HttpTimeout, SendRequest

FORBIDDEN_STEP_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "host",
        "content-length",
        "x-forwarded-for",
        "x-api-key",
        "traceparent",
        "tracestate",
    }
)

SecretRef = Union[str, dict[str, str]]  # noqa: UP007


class AuthFailure(Exception):
    def __init__(self, code: str, category: ErrorCategory, message: str = ""):
        super().__init__(message or code)
        self.code = code
        self.category = category


class _Profile(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NoneProfile(_Profile):
    type: Literal["none"]


class BearerProfile(_Profile):
    type: Literal["bearer"]
    token_ref: SecretRef


class BasicProfile(_Profile):
    type: Literal["basic"]
    username: str
    password_ref: SecretRef


class ApiKeyHeaderProfile(_Profile):
    type: Literal["api_key_header"]
    header: str
    value_ref: SecretRef


class OAuth2Profile(_Profile):
    type: Literal["oauth2_client_credentials"]
    token_url: str
    client_id: str
    client_secret_ref: SecretRef
    scope: str = ""
    audience: str = ""
    client_auth: Literal["body", "basic"] = "body"


class HmacProfile(_Profile):
    type: Literal["hmac"]
    secret_ref: SecretRef
    header: str = "X-Signature"
    algorithm: Literal["sha256", "sha512"] = "sha256"
    timestamp_header: str | None = "X-Timestamp"


_BUILTIN = Annotated[
    Union[  # noqa: UP007
        NoneProfile, BearerProfile, BasicProfile, ApiKeyHeaderProfile, OAuth2Profile, HmacProfile
    ],
    Field(discriminator="type"),
]
_ADAPTER = TypeAdapter(_BUILTIN)


@dataclass
class AuthContext:
    scope: str
    connector: str
    profile_name: str
    method: str
    url: str
    body: bytes
    headers: dict[str, str]
    send: Callable[[SendRequest], Any]
    timeout: float


_CUSTOM: dict[str, tuple[type[BaseModel], Callable[[Any, AuthContext], None]]] = {}


def register_auth_type(
    name: str, model: type[BaseModel], applier: Callable[[Any, AuthContext], None]
) -> None:
    """Add a project-specific auth type. ``model`` needs a ``type: Literal[name]`` field."""
    _CUSTOM[name] = (model, applier)


def parse_profile(data: dict[str, Any]) -> Any:
    """Return the parsed profile. Raises ``ValueError`` with a readable message."""
    kind = data.get("type")
    try:
        if kind in _CUSTOM:
            return _CUSTOM[kind][0].model_validate(data)
        return _ADAPTER.validate_python(data)
    except ValidationError as exc:
        raise ValueError("; ".join(error["msg"] for error in exc.errors())) from exc


def profile_header_names(profile: Any) -> set[str]:
    if isinstance(profile, (BearerProfile, BasicProfile, OAuth2Profile)):
        return {"authorization"}
    if isinstance(profile, ApiKeyHeaderProfile):
        return {profile.header.lower()}
    if isinstance(profile, HmacProfile):
        names = {profile.header.lower()}
        if profile.timestamp_header:
            names.add(profile.timestamp_header.lower())
        return names
    return set()


def _secret(ctx: AuthContext, ref: SecretRef) -> str:
    try:
        return resolve_secret(ctx.scope, ref)
    except SecretError as exc:
        raise AuthFailure("AUTH_SECRET_UNAVAILABLE", ErrorCategory.INTERNAL, str(exc)) from exc


def _token_cache_key(ctx: AuthContext) -> str:
    return f"rule_engine:oauth:{ctx.scope}:{ctx.connector}:{ctx.profile_name}"


def invalidate_token(scope: str, connector: str, profile_name: str) -> None:
    cache.delete(f"rule_engine:oauth:{scope}:{connector}:{profile_name}")


def _fetch_token(profile: OAuth2Profile, ctx: AuthContext) -> str:
    cached = cache.get(_token_cache_key(ctx))
    if cached:
        return cached
    form = {"grant_type": "client_credentials"}
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    secret = _secret(ctx, profile.client_secret_ref)
    if profile.client_auth == "basic":
        raw = f"{profile.client_id}:{secret}".encode()
        headers["Authorization"] = "Basic " + base64.b64encode(raw).decode()
    else:
        form["client_id"] = profile.client_id
        form["client_secret"] = secret
    if profile.scope:
        form["scope"] = profile.scope
    if profile.audience:
        form["audience"] = profile.audience
    try:
        response = ctx.send(
            SendRequest(
                method="POST",
                url=profile.token_url,
                headers=headers,
                body=urlencode(form).encode(),
                timeout=ctx.timeout,
            )
        )
    except (HttpNetworkError, HttpTimeout) as exc:
        raise AuthFailure("AUTH_TOKEN_UNAVAILABLE", ErrorCategory.UNAVAILABLE, str(exc)) from exc
    except HttpError as exc:
        raise AuthFailure("AUTH_TOKEN_REJECTED", ErrorCategory.INTERNAL, str(exc)) from exc
    if response.status >= 500 or response.status == 429:
        raise AuthFailure("AUTH_TOKEN_UNAVAILABLE", ErrorCategory.UNAVAILABLE)
    if response.status != 200:
        raise AuthFailure("AUTH_TOKEN_REJECTED", ErrorCategory.INTERNAL)
    try:
        payload = json.loads(response.body)
        token = payload["access_token"]
        expires_in = int(payload.get("expires_in", 300))
    except (ValueError, KeyError, TypeError) as exc:
        raise AuthFailure("AUTH_TOKEN_REJECTED", ErrorCategory.INTERNAL) from exc
    cache.set(_token_cache_key(ctx), token, max(expires_in - 30, 1))
    return token


def apply_auth(profile: Any, ctx: AuthContext) -> None:
    """Add credentials to ``ctx.headers``."""
    if isinstance(profile, NoneProfile):
        return
    if isinstance(profile, BearerProfile):
        ctx.headers["Authorization"] = f"Bearer {_secret(ctx, profile.token_ref)}"
    elif isinstance(profile, BasicProfile):
        raw = f"{profile.username}:{_secret(ctx, profile.password_ref)}".encode()
        ctx.headers["Authorization"] = "Basic " + base64.b64encode(raw).decode()
    elif isinstance(profile, ApiKeyHeaderProfile):
        ctx.headers[profile.header] = _secret(ctx, profile.value_ref)
    elif isinstance(profile, OAuth2Profile):
        ctx.headers["Authorization"] = f"Bearer {_fetch_token(profile, ctx)}"
    elif isinstance(profile, HmacProfile):
        key = _secret(ctx, profile.secret_ref).encode()
        message = ctx.body
        if profile.timestamp_header:
            stamp = str(int(clock.now().timestamp()))
            ctx.headers[profile.timestamp_header] = stamp
            message = stamp.encode() + b"." + ctx.body
        digest = hmac.new(key, message, getattr(hashlib, profile.algorithm)).hexdigest()
        ctx.headers[profile.header] = f"{profile.algorithm}={digest}"
    else:
        for model, applier in _CUSTOM.values():
            if isinstance(profile, model):
                applier(profile, ctx)
                return
        raise AuthFailure("AUTH_UNSUPPORTED", ErrorCategory.INTERNAL)
