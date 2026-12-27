
"""
FinCore 360 - Source Registry

Loads metadata for all configured PostgreSQL source tables
and builds their standard Silver schemas.
"""

from databricks.schemas.source_schema_loader import (
    get_all_source_metadata,
)

from databricks.schemas.silver_schema_builder import (
    build_silver_schema,
    get_primary_key,
)


def build_source_registry(source_tables: list) -> dict:
    metadata_list = get_all_source_metadata(source_tables)

    registry = {}

    for metadata in metadata_list:
        schema_name = metadata["schema"]
        table_name = metadata["table"]
        registry_key = f"{schema_name}.{table_name}"

        registry[registry_key] = {
            "schema": schema_name,
            "table": table_name,
            "primary_key": get_primary_key(metadata),
            "columns": metadata["columns"],
            "spark_schema": metadata["spark_schema"],
            "silver_schema": build_silver_schema(metadata),
        }

    return registry
