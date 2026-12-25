"""Deprecated MLflow PyFunc model wrapper (lazy-loaded until Phase 3)."""

from __future__ import annotations

import importlib
import warnings
from collections.abc import Callable, Generator
from typing import Any

from dataplatform.core.logger import get_logger

logger = get_logger(__name__)


def create_model(
    model: Any,
    preprocess_input_fn: Callable[[Any], Any] | None = None,
    postprocess_output_fn: Callable[[Any], Any] | None = None,
) -> Any:
    """Create an MLflow PythonModel wrapper lazily without import-time mlflow."""
    warnings.warn(
        "dataplatform.core.pyfunc_model.create_model is deprecated and will move "
        "to packages/adapter_databricks in Phase 3.",
        DeprecationWarning,
        stacklevel=2,
    )
    mlflow_model_mod = importlib.import_module("mlflow.pyfunc.model")
    python_model_base: type[Any] = mlflow_model_mod.PythonModel

    class WrappedPythonModel(python_model_base):
        def __init__(self) -> None:
            self.model = model
            self.preprocess_input_fn = preprocess_input_fn
            self.postprocess_output_fn = postprocess_output_fn

        def preprocess_input(self, model_input: Any) -> Any:
            if self.preprocess_input_fn:
                return self.preprocess_input_fn(model_input)
            return model_input

        def postprocess_output(self, model_output: Any) -> Any:
            if self.postprocess_output_fn:
                return self.postprocess_output_fn(model_output)
            return model_output

        def predict(
            self,
            context: Any,
            model_input: Any,
            params: dict[str, Any] | None = None,
        ) -> Any:
            _ = context
            resolved_params = params or {"predict_method": "predict"}
            predict_method = resolved_params.get("predict_method")
            prepared_input = self.preprocess_input(model_input)
            if predict_method == "predict":
                outputs = self.model.predict(prepared_input)
            elif predict_method == "predict_proba":
                outputs = self.model.predict_proba(prepared_input)
            else:
                raise ValueError(f"Invalid predict method: {predict_method}")
            return self.postprocess_output(outputs)

        def predict_stream(
            self,
            context: Any,
            model_input: Any,
            params: dict[str, Any] | None = None,
        ) -> Generator[Any, None, None]:
            _ = context, params
            prepared_input = self.preprocess_input(model_input)
            for output in self.model.predict_stream(prepared_input):
                yield self.postprocess_output(output)

    return WrappedPythonModel()
