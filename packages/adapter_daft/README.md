# adapter-daft

`TableStore` plugin for **Daft** + **PyIceberg v2** (`Catalog.from_iceberg` for Lakekeeper / Apache Polaris / Cloudflare Basin / SQL catalogs, and `Catalog.from_s3tables` for AWS S3 Tables), returning lazy `narwhals.LazyFrame` values via `narwhals-daft`.
