"""Write-only secret storage. Values are Fernet-encrypted; keys rotate via ``MultiFernet``."""

from typing import Any

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from flow_common import clock, conf
from flow_core.models import FlowConnector, FlowSecret


class SecretError(Exception):
    pass


class SecretInUse(SecretError):
    pass


def _fernet() -> MultiFernet:
    keys = conf.get("SECRET_KEYS")
    if not keys:
        raise SecretError("RULE_ENGINE_SECRET_KEYS is not configured")
    return MultiFernet([Fernet(key if isinstance(key, bytes) else key.encode()) for key in keys])


def set_secret(scope: str, name: str, value: str) -> None:
    ciphertext = _fernet().encrypt(value.encode()).decode()
    FlowSecret.objects.update_or_create(
        scope=scope,
        name=name,
        defaults={"ciphertext": ciphertext, "rotated_at": clock.now()},
    )


def resolve_secret(scope: str, ref: Any) -> str:
    """``ref`` is a name in the database, or ``{"provider": "env"|"db", "name": ...}``."""
    provider, name = ("db", ref) if isinstance(ref, str) else (ref.get("provider"), ref.get("name"))
    if provider == "env":
        env = conf.get("ENV_SECRETS")
        if name not in env:
            raise SecretError(f"Environment secret is not configured: {name}")
        return env[name]
    if provider != "db" or not name:
        raise SecretError("Invalid secret reference")
    try:
        row = FlowSecret.objects.get(scope=scope, name=name)
    except FlowSecret.DoesNotExist:
        raise SecretError(f"Secret not found: {name}") from None
    try:
        return _fernet().decrypt(row.ciphertext.encode()).decode()
    except InvalidToken:
        raise SecretError(f"Secret cannot be decrypted with the configured keys: {name}") from None


def secret_exists(scope: str, ref: Any) -> bool:
    provider, name = ("db", ref) if isinstance(ref, str) else (ref.get("provider"), ref.get("name"))
    if provider == "env":
        return name in conf.get("ENV_SECRETS")
    return provider == "db" and FlowSecret.objects.filter(scope=scope, name=name).exists()


def _profile_refs(profile: dict[str, Any]) -> list[Any]:
    return [value for key, value in profile.items() if key.endswith("_ref") or key == "secret"]


def delete_secret(scope: str, name: str) -> None:
    for connector in FlowConnector.objects.filter(scope=scope).iterator():
        for profile in connector.auth_profiles.values():
            for ref in _profile_refs(profile):
                ref_name = ref if isinstance(ref, str) else ref.get("name")
                if ref_name == name:
                    raise SecretInUse(f"Secret is used by connector {connector.name}")
    FlowSecret.objects.filter(scope=scope, name=name).delete()
