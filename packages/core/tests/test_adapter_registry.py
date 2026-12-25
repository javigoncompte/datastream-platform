"""Tests for TableStore adapter registration and entry-point discovery."""

from pathlib import Path
from typing import Any

import pytest

from dataplatform.core.adapter_registry import (
    create_table_store,
    list_available_adapters,
    register_table_store_adapter,
    unregister_table_store_adapter,
)
from dataplatform.core.exceptions import AdapterNotFoundError
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import TableStore


def test_in_process_adapter_registration_and_lookup(tmp_path: Path) -> None:
    calls: list[tuple[str, str | None]] = []

    class DummyStore:
        def __init__(
            self, platform_config: PlatformConfig, environment: str | None
        ) -> None:
            calls.append((platform_config.name, environment))

    def build_dummy_store(
        platform_config: PlatformConfig,
        environment: str | None,
    ) -> Any:
        return DummyStore(platform_config, environment)

    register_table_store_adapter("dummy_test_store", build_dummy_store)
    try:
        assert "dummy_test_store" in list_available_adapters()
        platform_config = PlatformConfig(
            name="acme",
            adapter="dummy_test_store",
            environments={
                "local": EnvironmentConfig(adapter_options={"root_dir": str(tmp_path)})
            },
        )
        store = create_table_store(platform_config, environment="local")
        assert isinstance(store, DummyStore)
        assert calls == [("acme", "local")]
    finally:
        unregister_table_store_adapter("dummy_test_store")


def test_unknown_adapter_raises_adapter_not_found_error() -> None:
    platform_config = PlatformConfig(name="acme", adapter="nonexistent_engine")
    with pytest.raises(AdapterNotFoundError, match="nonexistent_engine"):
        create_table_store(platform_config)


def test_local_adapter_discovered_via_entry_points(tmp_path: Path) -> None:
    if "local" not in list_available_adapters():
        pytest.skip("adapter-local package is not installed in this environment")

    platform_config = PlatformConfig(
        name="acme",
        adapter="local",
        environments={
            "local": EnvironmentConfig(adapter_options={"root_dir": str(tmp_path)})
        },
    )
    store = create_table_store(platform_config, environment="local")
    assert isinstance(store, TableStore)
