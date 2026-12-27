
"""
FinCore 360 - Current-State Pipeline

Processes one PostgreSQL CDC table into a Delta current-state
table.

This is an initial batch integration module. Restart-safe
file processing and reconciliation are added separately.
"""

import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from databricks.schemas.source_registry import (
    build_source_registry,
)

from databricks.silver.bronze_reader import (
    read_bronze_table,
)

from databricks.silver.debezium_parser import (
    parse_debezium_events,
)

from databricks.silver.cdc_record_normalizer import (
    normalise_cdc_records,
)

from databricks.silver.cast_error_detector import (
    detect_cast_errors,
)

from databricks.silver.data_type_utils import (
    normalise_business_dataframe,
)

from databricks.silver.cdc_merge import (
    merge_cdc_into_silver,
)

from databricks.silver.current_state_manager import (
    get_current_state_path,
)

from databricks.quality.quarantine_writer import (
    write_quarantine_records,
)


logger = logging.getLogger("fincore.current_state_pipeline")


def process_current_state_table(
    spark: SparkSession,
    source: dict,
    source_metadata: dict,
    paths: dict,
) -> dict:
    """
    Process one source table.

    source:
        {"schema": "banking", "table": "customers"}

    source_metadata:
        Metadata discovered from PostgreSQL.

    paths:
        Absolute paths from silver-config.json.
    """

    schema_name = source["schema"]
    table_name = source["table"]
    primary_key = source_metadata["primary_key"]

    logger.info(
        "Starting current-state processing for %s.%s",
        schema_name,
        table_name,
    )

    bronze_root = Path(paths["bronze_root"])
    bronze_table_path = (
        bronze_root / schema_name / table_name
    )

    if not bronze_table_path.exists():
        logger.warning(
            "No Bronze directory found for %s.%s",
            schema_name,
            table_name,
        )

        return {
            "table": f"{schema_name}.{table_name}",
            "status": "NO_BRONZE_DIRECTORY",
            "records_received": 0,
        }

    # 1. Read Bronze JSONL events.
    bronze_df = read_bronze_table(
        spark,
        bronze_root,
        schema_name,
        table_name,
    )

    # 2. Parse the Debezium event envelope.
    parsed_df = parse_debezium_events(
        bronze_df
    )

    if parsed_df.rdd.isEmpty():
        return {
            "table": f"{schema_name}.{table_name}",
            "status": "EMPTY",
            "records_received": 0,
        }

    # 3. Convert before/after images to business columns.
    business_columns = [
        column["name"]
        for column in source_metadata["columns"]
    ]

    business_df = normalise_cdc_records(
        parsed_df,
        business_columns,
    )

    # 4. Detect values that cannot be converted to the
    #    PostgreSQL-derived Spark types.
    valid_df, cast_error_df = detect_cast_errors(
        business_df,
        source_metadata,
    )

    cast_error_count = cast_error_df.count()

    if cast_error_count > 0:
        write_quarantine_records(
            cast_error_df,
            paths["quarantine_root"],
            schema_name,
            table_name,
        )

    # 5. Normalise business data and enforce source types.
    normalised_df = normalise_business_dataframe(
        valid_df,
        source_metadata,
    )

    # 6. Check primary-key values.
    key_condition = None

    for key_column in primary_key:
        condition = F.col(key_column).isNotNull()

        if key_condition is None:
            key_condition = condition
        else:
            key_condition = key_condition & condition

    valid_key_df = normalised_df.filter(key_condition)
    invalid_key_df = normalised_df.filter(~key_condition)

    invalid_key_count = invalid_key_df.count()

    if invalid_key_count > 0:
        write_quarantine_records(
            invalid_key_df,
            paths["quarantine_root"],
            schema_name,
            table_name,
        )

    # 7. Write accepted CDC events to event history.
    event_history_path = (
        Path(paths["silver_root"])
        / schema_name
        / table_name
    )

    (
        valid_key_df.write
        .format("delta")
        .mode("append")
        .save(str(event_history_path))
    )

    # 8. Build the current-state table location.
    current_state_path = get_current_state_path(
        paths["current_state_root"],
        schema_name,
        table_name,
    )

    # 9. Merge the events into current state.
    merge_result = merge_cdc_into_silver(
        spark=spark,
        df=valid_key_df,
        silver_path=current_state_path,
        primary_key=primary_key,
    )

    return {
        "table": f"{schema_name}.{table_name}",
        "status": merge_result["status"],
        "records_received": parsed_df.count(),
        "records_quarantined": (
            cast_error_count + invalid_key_count
        ),
        "event_history_path": str(event_history_path),
        "current_state_path": current_state_path,
        "merge_result": merge_result,
    }


def run_current_state_pipeline(
    spark: SparkSession,
    config: dict,
) -> list:
    """Process every configured PostgreSQL source table."""

    registry = build_source_registry(
        config["source_tables"]
    )

    results = []

    for source in config["source_tables"]:
        registry_key = (
            f"{source['schema']}.{source['table']}"
        )

        source_metadata = registry[registry_key]

        result = process_current_state_table(
            spark=spark,
            source=source,
            source_metadata=source_metadata,
            paths=config["paths"],
        )

        results.append(result)

    return results
