"""Engine-agnostic secret provider protocol and environment-variable implementation."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Protocol, runtime_checkable

from dataplatform.core.exceptions import SecretNotFoundError


@runtime_checkable
class SecretProvider(Protocol):
    """Protocol for resolving named secrets without cloud SDK import-time coupling."""

    def get_secret(self, secret_name: str) -> str:
        """Return the value for secret_name or raise SecretNotFoundError."""
        ...


def normalize_secret_env_key(secret_name: str, env_prefix: str = "") -> str:
    """Convert a secret name such as 'google-maps' to an uppercase env var key."""
    normalized = "".join(
        character.upper() if character.isalnum() else "_"
        for character in secret_name.strip()
    )
    return f"{env_prefix}{normalized}"


class EnvironmentSecretProvider:
    """Resolve secrets from process environment variables."""

    def __init__(
        self,
        env_prefix: str = "",
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self._env_prefix = env_prefix
        self._environ = environ

    def get_secret(self, secret_name: str) -> str:
        """Look up secret_name in environment variables by exact or normalized key."""
        source_env = self._environ if self._environ is not None else os.environ
        candidate_keys = (
            f"{self._env_prefix}{secret_name}",
            normalize_secret_env_key(secret_name, self._env_prefix),
        )
        for key in candidate_keys:
            value = source_env.get(key)
            if value is not None and value != "":
                return value

        raise SecretNotFoundError(
            f"Secret '{secret_name}' not found in environment variables "
            f"(checked: {', '.join(dict.fromkeys(candidate_keys))})."
        )
