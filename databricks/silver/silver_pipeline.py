
"""
FinCore 360 - Silver Pipeline Orchestrator

Coordinates Bronze-to-Silver processing for all
configured PostgreSQL CDC source tables.

Output:
    Silver event-history Delta tables
    Quarantine JSON records
    Processing audit JSONL records

This initial pipeline is a full rebuild of Silver
event-history tables. It does not yet materialise
current-state tables.
"""

import logging
import sys
import traceback

from pathlib import Path

from agate import config
from tomlkit import source

from databricks.pyspark.spark_session import (
    create_spark_session,
    stop_spark_session
)

from databricks.silver.silver_config import (
    load_silver_config
)

from databricks.silver.bronze_reader import (
    read_bronze_table
)

from databricks.silver.debezium_parser import (
    parse_debezium_events
)

from databricks.silver.business_record_extractor import (
    extract_business_record
)

from databricks.silver.cdc_deduplicator import (
    remove_duplicate_events
)

from databricks.quality.data_quality import (
    validate_required_columns,
    add_quality_status,
    add_quality_timestamp
)

from databricks.quality.quarantine_writer import (
    write_quarantine_records
)

from databricks.silver.delta_writer import (
    write_silver_delta
)

from databricks.silver.silver_audit import (
    write_processing_audit
)

from databricks.schemas.source_schema_loader import (
    get_all_source_metadata,
)


def setup_logging(log_root: Path) -> None:
    """
    Configure console and file logging.
    """

    log_root.mkdir(
        parents=True,
        exist_ok=True
    )

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
        handlers=[
            logging.FileHandler(
                log_root / "phase4_silver_pipeline.log",
                encoding="utf-8"
            ),
            logging.StreamHandler(sys.stdout)
        ],
        force=True
    )


def process_source_table(
    spark,
    config,
    source
) -> None:
    """
    Process one configured PostgreSQL source table.
    """

    logger = logging.getLogger("fincore.silver.pipeline")

    schema_name = source["schema"]
    table_name = source["table"]

    # Find metadata for the current source table.
    table_metadata = metadata_by_table[
        (source["schema"], source["table"])
    ]

    # Automatically obtain its actual PostgreSQL primary key.
    primary_key = table_metadata["primary_key"]

    records_read = 0
    records_accepted = 0
    records_rejected = 0
    records_deleted = 0

    logger.info(
        "Starting processing for %s.%s",
        schema_name,
        table_name
    )

    try:
        # 1. Read Bronze.
        bronze_df = read_bronze_table(
            spark,
            config["paths"]["bronze_root"],
            schema_name,
            table_name
        )

        # Materialise a single count for the processing audit.
        records_read = bronze_df.count()

        # 2. Parse Debezium events.
        parsed_df = parse_debezium_events(
            bronze_df
        )

        # 3. Extract business columns.
        business_df = extract_business_record(
            parsed_df
        )

        # 4. Remove repeated Kafka event deliveries.
        deduplicated_df = remove_duplicate_events(
            business_df
        )

        # 5. Separate valid and rejected primary keys.
        accepted_df, rejected_df = validate_required_columns(
            deduplicated_df,
            [primary_key]
        )

        # 6. Add quality metadata.
        accepted_df = (
            accepted_df
            .transform(add_quality_status)
            .transform(add_quality_timestamp)
        )

        # 7. Write rejected records to quarantine.
        records_rejected = rejected_df.count()

        if records_rejected > 0:
            write_quarantine_records(
                rejected_df,
                config["paths"]["quarantine_root"],
                schema_name,
                table_name
            )

        # 8. Count accepted records.
        records_accepted = accepted_df.count()

        if "operation" in accepted_df.columns:
            records_deleted = (
                accepted_df
                .filter("operation = 'd'")
                .count()
            )

        # 9. Write Silver event history.
        write_silver_delta(
            accepted_df,
            config["paths"]["silver_root"],
            schema_name,
            table_name,
            write_mode=config["processing"]["write_mode"]
        )

        # 10. Record successful processing.
        write_processing_audit(
            config["paths"]["log_root"],
            f"{schema_name}.{table_name}",
            "SUCCESS",
            records_read,
            records_accepted,
            records_rejected,
            records_deleted
        )

        logger.info(
            "Completed %s.%s: read=%s accepted=%s rejected=%s",
            schema_name,
            table_name,
            records_read,
            records_accepted,
            records_rejected
        )

    except Exception as exc:
        logger.exception(
            "Processing failed for %s.%s",
            schema_name,
            table_name
        )

        write_processing_audit(
            config["paths"]["log_root"],
            f"{schema_name}.{table_name}",
            "FAILED",
            records_read,
            records_accepted,
            records_rejected,
            records_deleted,
            error_message=str(exc)
        )

        raise


def main() -> None:
    """
    Execute the configured Silver pipeline.
    """

    config = load_silver_config()

    # Discover real PostgreSQL table metadata.
    source_metadata = get_all_source_metadata(
        config["source_tables"]
    )

    # Create a lookup using schema and table names.
    metadata_by_table = {
        (item["schema"], item["table"]): item
        for item in source_metadata
    }

    setup_logging(
        config["paths"]["log_root"]
    )

    logger = logging.getLogger("fincore.silver.pipeline")

    spark = None

    try:
        logger.info("=" * 70)
        logger.info("FINCORE 360 - PHASE 4")
        logger.info("BRONZE TO SILVER DATA ENGINEERING")
        logger.info("=" * 70)

        spark = create_spark_session(config)

        for source in config["source_tables"]:
            process_source_table(
                spark,
                config,
                source
            )

        logger.info(
            "All configured Silver source tables processed."
        )

    except Exception:
        logger.error(
            "Silver pipeline execution failed."
        )
        logger.error(traceback.format_exc())
        raise

    finally:
        if spark is not None:
            stop_spark_session(spark)


if __name__ == "__main__":
    main()
