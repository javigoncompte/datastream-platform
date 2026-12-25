"""Plugin discovery and instantiation registry for TableStore adapters."""

from __future__ import annotations

from collections.abc import Callable
from importlib.metadata import entry_points

from dataplatform.core.exceptions import AdapterNotFoundError
from dataplatform.core.platform_config import PlatformConfig
from dataplatform.core.table_store import TableStore

TABLE_STORE_ENTRY_POINT_GROUP = "dataplatform.table_stores"

TableStoreFactory = Callable[[PlatformConfig, str | None], TableStore]

_REGISTERED_TABLE_STORE_FACTORIES: dict[str, TableStoreFactory] = {}


def register_table_store_adapter(
    adapter_name: str,
    factory: TableStoreFactory,
) -> None:
    """Register an in-process TableStore factory by adapter name."""
    normalized_name = adapter_name.strip().lower()
    if not normalized_name:
        raise ValueError("Adapter name must not be blank.")
    _REGISTERED_TABLE_STORE_FACTORIES[normalized_name] = factory


def unregister_table_store_adapter(adapter_name: str) -> None:
    """Remove an in-process TableStore factory if registered."""
    _REGISTERED_TABLE_STORE_FACTORIES.pop(adapter_name.strip().lower(), None)


def discover_entry_point_adapters() -> dict[str, TableStoreFactory]:
    """Load TableStore adapter factories exposed via Python package entry points."""
    discovered: dict[str, TableStoreFactory] = {}
    for entry_point in entry_points(group=TABLE_STORE_ENTRY_POINT_GROUP):
        discovered[entry_point.name.strip().lower()] = entry_point.load()
    return discovered


def list_available_adapters() -> list[str]:
    """Return adapter names available via entry points or direct registration."""
    entry_point_names = {
        entry_point.name.strip().lower()
        for entry_point in entry_points(group=TABLE_STORE_ENTRY_POINT_GROUP)
    }
    return sorted(entry_point_names | set(_REGISTERED_TABLE_STORE_FACTORIES))


def create_table_store(
    platform_config: PlatformConfig,
    adapter_name: str | None = None,
    environment: str | None = None,
) -> TableStore:
    """Instantiate the configured TableStore adapter for platform_config."""
    selected_name = (adapter_name or platform_config.adapter).strip().lower()

    if selected_name in _REGISTERED_TABLE_STORE_FACTORIES:
        return _REGISTERED_TABLE_STORE_FACTORIES[selected_name](
            platform_config, environment
        )

    entry_point_factories = discover_entry_point_adapters()
    if selected_name in entry_point_factories:
        return entry_point_factories[selected_name](platform_config, environment)

    available = ", ".join(list_available_adapters()) or "none"
    raise AdapterNotFoundError(
        f"TableStore adapter '{selected_name}' is not installed or registered. "
        f"Available adapters: {available}"
    )
