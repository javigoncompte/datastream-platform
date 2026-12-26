"""Tests for platform.toml loading and environment-aware table resolution."""

from pathlib import Path

import pytest

from dataplatform.core.exceptions import (
    InvalidTableIdentifierError,
    PlatformConfigError,
)
from dataplatform.core.platform_config import (
    PLATFORM_CONFIG_ENV_VAR,
    PLATFORM_ENVIRONMENT_ENV_VAR,
    CatalogLayersConfig,
    EnvironmentConfig,
    PlatformConfig,
    load_platform_config,
    parse_table_identifier,
    resolve_table_identifier,
)


def test_load_platform_config_from_repo_root() -> None:
    repo_root_config = Path(__file__).resolve().parents[3] / "platform.toml"
    platform_config = load_platform_config(repo_root_config)

    assert platform_config.name
    assert platform_config.adapter in {"local", "motherduck", "daft", "databricks"}
    assert "local" in platform_config.environments
    assert "dev" in platform_config.environments
    assert "prod" in platform_config.environments


def test_load_platform_config_respects_env_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_file = tmp_path / "custom_platform.toml"
    config_file.write_text(
        """
[platform]
name = "acme"
default_environment = "dev"
adapter = "motherduck"

[environments.dev]
catalog_prefix = "dev_"
shared_bronze_catalog = true
isolated_bronze_schemas = ["custom_api"]
unprefixed_catalogs = ["sandbox"]
""".strip(),
        encoding="utf-8",
    )
    monkeypatch.setenv(PLATFORM_CONFIG_ENV_VAR, str(config_file))

    loaded = load_platform_config()
    assert loaded.name == "acme"
    assert loaded.adapter == "motherduck"
    assert loaded.environments["dev"].isolated_bronze_schemas == ("custom_api",)


def test_load_platform_config_rejects_malformed_or_missing_files(
    tmp_path: Path,
) -> None:
    with pytest.raises(PlatformConfigError):
        load_platform_config(tmp_path / "does_not_exist.toml")

    bad_toml = tmp_path / "bad.toml"
    bad_toml.write_text("[platform\nname = 'broken'", encoding="utf-8")
    with pytest.raises(PlatformConfigError):
        load_platform_config(bad_toml)

    missing_section = tmp_path / "missing_section.toml"
    missing_section.write_text("[catalog]\nbronze = 'bronze'\n", encoding="utf-8")
    with pytest.raises(PlatformConfigError):
        load_platform_config(missing_section)


@pytest.mark.parametrize(
    "invalid_name",
    [
        "only_table",
        "schema.table",
        "a.b.c.d",
        "silver..invoice",
        "silver.billing. ",
    ],
)
def test_parse_table_identifier_rejects_invalid_names(invalid_name: str) -> None:
    with pytest.raises(InvalidTableIdentifierError):
        parse_table_identifier(invalid_name)


def test_resolve_table_identifier_handles_dev_shared_and_isolated_bronze(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    platform_config = PlatformConfig(
        name="acme",
        default_environment="dev",
        adapter="local",
        catalog=CatalogLayersConfig(),
        environments={
            "dev": EnvironmentConfig(
                catalog_prefix="dev_",
                shared_bronze_catalog=True,
                isolated_bronze_schemas=("custom_api",),
                unprefixed_catalogs=("sandbox",),
            ),
            "prod": EnvironmentConfig(catalog_prefix=""),
        },
    )

    assert (
        resolve_table_identifier(
            "silver.billing.invoice", platform_config
        ).fully_qualified_name
        == "dev_silver.billing.invoice"
    )
    assert (
        resolve_table_identifier(
            "bronze.fivetran_stripe.charge", platform_config
        ).fully_qualified_name
        == "bronze.fivetran_stripe.charge"
    )
    assert (
        resolve_table_identifier(
            "bronze.custom_api.event", platform_config
        ).fully_qualified_name
        == "dev_bronze.custom_api.event"
    )
    assert (
        resolve_table_identifier(
            "sandbox.scratch.sample", platform_config
        ).fully_qualified_name
        == "sandbox.scratch.sample"
    )

    monkeypatch.setenv(PLATFORM_ENVIRONMENT_ENV_VAR, "prod")
    assert (
        resolve_table_identifier(
            "silver.billing.invoice", platform_config
        ).fully_qualified_name
        == "silver.billing.invoice"
    )


def test_unknown_environment_raises_platform_config_error() -> None:
    platform_config = PlatformConfig(name="acme")
    with pytest.raises(PlatformConfigError, match="staging"):
        resolve_table_identifier(
            "silver.billing.invoice",
            platform_config,
            environment="staging",
        )
