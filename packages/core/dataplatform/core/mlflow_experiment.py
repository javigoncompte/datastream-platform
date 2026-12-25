"""Deprecated MLflow Databricks decorator (lazy-loaded until Phase 3)."""

from __future__ import annotations

import importlib
import warnings
from collections.abc import Callable
from functools import wraps
from typing import Any

from dataplatform.core.logger import get_logger

logger = get_logger(__name__)


def setup_mlflow_experiment(
    experiment_name: str,
    run_name: str | None = None,
    autolog_modules: list[str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator factory configuring an MLflow experiment on Databricks UC."""
    warnings.warn(
        "dataplatform.core.mlflow_experiment.setup_mlflow_experiment is deprecated "
        "and will move to packages/adapter_databricks in Phase 3.",
        DeprecationWarning,
        stacklevel=2,
    )
    mlflow = importlib.import_module("mlflow")

    mlflow.login()
    full_experiment_name = f"/Shared/Experiments/{experiment_name}"
    registry_uri = "databricks-uc"
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri(registry_uri)
    client = mlflow.MlflowClient(registry_uri=registry_uri)
    experiment = client.get_experiment_by_name(full_experiment_name)
    if experiment is None:
        experiment_id = client.create_experiment(full_experiment_name)
        experiment = client.get_experiment(experiment_id)

    if autolog_modules:
        mlflow.autolog(disable=True, silent=True)

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            with mlflow.start_run(
                experiment_id=experiment.experiment_id,
                run_name=run_name,
            ):
                return func(*args, **kwargs)

        wrapper.__dict__.update({
            "mlflow_client": client,
            "experiment": experiment,
            "experiment_name": experiment.name,
            "experiment_id": experiment.experiment_id,
            "run_name": run_name,
            "autolog_modules": autolog_modules or [],
        })
        return wrapper

    return decorator
