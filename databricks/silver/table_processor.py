
"""
FinCore 360 - Integrated Silver Table Processor

Connects the Bronze reader, Debezium parser, normalizer,
quality checks, quarantine, event history, current-state
MERGE, audit, reconciliation and checkpoint manager.

Important:
The current checkpoint implementation is a local file ledger.
This version reads the complete Bronze table directory.
It is not yet a true incremental file-level reader.
"""

import logging

from pathlib import Path

from pyspark.sql import functions as F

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

from databricks.silver.cdc_deduplicator import (
    remove_duplicate_events,
)

from databricks.silver.event_history_writer import (
    write_event_history,
)

from databricks.silver.cdc_merge import (
    merge_cdc_into_silver,
)

from databricks.silver.current_state_manager import (
    get_current_state_path,
)

from databricks.silver.checkpoint_manager import (
    get_unprocessed_files,
    mark_file_processed,
)

from databricks.silver.reconciliation import (
    reconcile_counts,
    validate_reconciliation,
    write_reconciliation_report,
)

from databricks.silver.silver_audit import (
    write_processing_audit,
)

from databricks.quality.quarantine_writer import (
    write_quarantine_records,
)


logger = logging.getLogger(
    "fincore.silver.table_processor"
)


def process_table(
    spark,
    source,
    metadata,
    config,
):
    """
    Process one configured PostgreSQL table.

    Parameters
    ----------
    spark:
        Active Spark session.

    source:
        Schema and table configuration.

    metadata:
        PostgreSQL-discovered schema and primary key.

    config:
        Loaded Silver configuration.
    """

    schema_name = source["schema"]
    table_name = source["table"]

    table_id = f"{schema_name}.{table_name}"

    paths = config["paths"]

    primary_key = metadata["primary_key"]

    bronze_table_path = (
        Path(paths["bronze_root"])
        / schema_name
        / table_name
    )

    logger.info(
        "Starting Silver processing for %s",
        table_id,
    )

    # -------------------------------------------------
    # 1. Check Bronze directory
    # -------------------------------------------------

    if not bronze_table_path.exists():

        write_processing_audit(
            paths["log_root"],
            table_id,
            "NO_BRONZE_DIRECTORY",
            0,
            0,
            0,
        )

        return {
            "table": table_id,
            "status": "NO_BRONZE_DIRECTORY",
            "records_received": 0,
        }

    # -------------------------------------------------
    # 2. Discover files not yet checkpointed
    # -------------------------------------------------

    files_to_process = get_unprocessed_files(
        paths["checkpoint_root"],
        schema_name,
        table_name,
        str(bronze_table_path),
    )

    if not files_to_process:

        write_processing_audit(
            paths["log_root"],
            table_id,
            "NO_NEW_FILES",
            0,
            0,
            0,
        )

        return {
            "table": table_id,
            "status": "NO_NEW_FILES",
            "records_received": 0,
        }

    # -------------------------------------------------
    # 3. Read Bronze
    # -------------------------------------------------

    # The current Bronze reader loads the full table
    # directory. File-level incremental reading is a
    # separate enhancement.
    bronze_df = read_bronze_table(
        spark,
        Path(paths["bronze_root"]),
        schema_name,
        table_name,
    )

    # -------------------------------------------------
    # 4. Parse Debezium events
    # -------------------------------------------------

    parsed_df = parse_debezium_events(
        bronze_df
    )

    if parsed_df.rdd.isEmpty():

        for file_path in files_to_process:
            mark_file_processed(
                paths["checkpoint_root"],
                schema_name,
                table_name,
                file_path,
                0,
                0,
            )

        write_processing_audit(
            paths["log_root"],
            table_id,
            "EMPTY",
            0,
            0,
            0,
        )

        return {
            "table": table_id,
            "status": "EMPTY",
            "records_received": 0,
        }

    # -------------------------------------------------
    # 5. Extract business columns
    # -------------------------------------------------

    business_columns = [
        column["name"]
        for column in metadata["columns"]
    ]

    business_df = normalise_cdc_records(
        parsed_df,
        business_columns,
    )

    records_received = business_df.count()

    # -------------------------------------------------
    # 6. Detect data type conversion errors
    # -------------------------------------------------

    type_valid_df, type_invalid_df = detect_cast_errors(
        business_df,
        metadata,
    )

    type_invalid_count = type_invalid_df.count()

    if type_invalid_count > 0:

        write_quarantine_records(
            type_invalid_df,
            paths["quarantine_root"],
            schema_name,
            table_name,
        )

    # -------------------------------------------------
    # 7. Apply PostgreSQL source types
    # -------------------------------------------------

    normalised_df = normalise_business_dataframe(
        type_valid_df,
        metadata,
    )

    # -------------------------------------------------
    # 8. Validate primary keys
    # -------------------------------------------------

    key_condition = None

    for key_column in primary_key:

        condition = F.col(key_column).isNotNull()

        if key_condition is None:
            key_condition = condition
        else:
            key_condition = key_condition & condition

    key_valid_df = normalised_df.filter(
        key_condition
    )

    key_invalid_df = normalised_df.filter(
        ~key_condition
    )

    key_invalid_count = key_invalid_df.count()

    if key_invalid_count > 0:

        write_quarantine_records(
            key_invalid_df,
            paths["quarantine_root"],
            schema_name,
            table_name,
        )

    # -------------------------------------------------
    # 9. Remove duplicate CDC event IDs
    # -------------------------------------------------

    before_dedup_count = key_valid_df.count()

    deduplicated_df = remove_duplicate_events(
        key_valid_df
    )

    accepted_count = deduplicated_df.count()

    duplicate_count = (
        before_dedup_count - accepted_count
    )

    rejected_count = (
        type_invalid_count + key_invalid_count
    )

    # -------------------------------------------------
    # 10. Write Silver event history
    # -------------------------------------------------

    event_history_path = str(
        Path(paths["silver_root"])
        / schema_name
        / table_name
    )

    history_result = write_event_history(
        spark,
        deduplicated_df,
        event_history_path,
    )

    # -------------------------------------------------
    # 11. Merge into current-state Delta table
    # -------------------------------------------------

    current_state_path = get_current_state_path(
        paths["current_state_root"],
        schema_name,
        table_name,
    )

    merge_result = merge_cdc_into_silver(
        spark=spark,
        df=deduplicated_df,
        silver_path=current_state_path,
        primary_key=primary_key,
    )

    # -------------------------------------------------
    # 12. Reconcile record counts
    # -------------------------------------------------

    reconciliation = reconcile_counts(
        table_name=table_id,
        records_received=records_received,
        records_accepted=accepted_count,
        records_rejected=rejected_count,
        records_duplicate=duplicate_count,
    )

    validate_reconciliation(
        reconciliation
    )

    reconciliation_path = str(
        Path(paths["log_root"])
        / "reconciliation"
        / schema_name
        / f"{table_name}.jsonl"
    )

    write_reconciliation_report(
        [reconciliation],
        reconciliation_path,
    )

    # -------------------------------------------------
    # 13. Write processing audit
    # -------------------------------------------------

    write_processing_audit(
        paths["log_root"],
        table_id,
        "SUCCESS",
        records_received,
        accepted_count,
        rejected_count,
    )

    # -------------------------------------------------
    # 14. Mark files processed
    # -------------------------------------------------

    # Only mark the files after output writes and
    # reconciliation have completed successfully.
    for file_path in files_to_process:

        mark_file_processed(
            paths["checkpoint_root"],
            schema_name,
            table_name,
            file_path,
            records_received,
            accepted_count,
        )

    logger.info(
        "Completed Silver processing for %s",
        table_id,
    )

    return {
        "table": table_id,
        "status": "SUCCESS",
        "records_received": records_received,
        "records_accepted": accepted_count,
        "records_rejected": rejected_count,
        "records_duplicate": duplicate_count,
        "event_history": history_result,
        "current_state": merge_result,
        "reconciliation": reconciliation,
    }
