# adapter-databricks

Consolidated Databricks Unity Catalog & Delta Lake plugin replacing `packages/client` and `packages/unity_catalog`. Implements `TableStore` (`DatabricksTableStore`), `QualityEngine` (`DatabricksQualityEngine` over DQX), `SecretProvider` (`DatabricksSecretProvider`), Unity Catalog table metadata management, Databricks SQL warehouse sessions, and Feature Store training set helpers.
