
"""
FinCore 360 - Phase 4 Silver Pipeline Runner

Runs the Bronze-to-Silver processing workflow
for all configured source tables.
"""

import json
import logging
import sys

from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from databricks.pyspark.spark_session import (
    create_spark_session,
    stop_spark_session,
)

from databricks.silver.silver_config import (
    load_silver_config,
)

from databricks.schemas.source_registry import (
    build_source_registry,
)

from databricks.silver.table_processor import (
    process_table,
)


def configure_logging(log_root):

    log_directory = Path(log_root)

    log_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(name)s | "
            "%(message)s"
        ),
        handlers=[
            logging.FileHandler(
                log_directory / "silver_pipeline.log",
                encoding="utf-8",
            ),
            logging.StreamHandler(),
        ],
        force=True,
    )


def write_run_summary(
    log_root,
    run_id,
    started_at,
    finished_at,
    results,
):

    summary = {
        "project": "FinCore 360",
        "phase": "Phase 4 - Bronze to Silver",
        "run_id": run_id,
        "started_at_utc": started_at,
        "finished_at_utc": finished_at,
        "tables_processed": len(results),
        "successful_tables": sum(
            1 for item in results
            if item["status"] in [
                "SUCCESS",
                "EMPTY",
                "NO_NEW_FILES",
                "NO_BRONZE_DIRECTORY",
            ]
        ),
        "failed_tables": sum(
            1 for item in results
            if item["status"] == "FAILED"
        ),
        "table_results": results,
    }

    output_path = (
        Path(log_root)
        / "phase4_run_summary.json"
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with output_path.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            summary,
            file,
            indent=4,
            default=str,
        )

    return output_path


def main():

    run_id = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    spark = None
    results = []

    config = load_silver_config()

    log_root = config["paths"]["log_root"]

    configure_logging(log_root)

    logger = logging.getLogger(
        "fincore.silver.master"
    )

    logger.info(
        "Starting FinCore 360 Phase 4 run: %s",
        run_id,
    )

    try:

        # 1. Build source metadata registry.
        registry = build_source_registry(
            config["source_tables"]
        )

        # 2. Start Spark.
        spark = create_spark_session(
            config
        )

        logger.info(
            "Spark version: %s",
            spark.version,
        )

        # 3. Process each configured source table.
        for source in config["source_tables"]:

            schema_name = source["schema"]
            table_name = source["table"]

            table_id = (
                f"{schema_name}.{table_name}"
            )

            logger.info(
                "Processing %s",
                table_id,
            )

            metadata = registry[table_id]

            try:

                result = process_table(
                    spark=spark,
                    source=source,
                    metadata=metadata,
                    config=config,
                )

                results.append(result)

                logger.info(
                    "Finished %s: %s",
                    table_id,
                    result["status"],
                )

            except Exception as exc:

                logger.exception(
                    "Failed processing %s",
                    table_id,
                )

                results.append({
                    "table": table_id,
                    "status": "FAILED",
                    "error": str(exc),
                })

        # 4. Save run summary.
        finished_at = datetime.now(
            timezone.utc
        ).isoformat()

        summary_path = write_run_summary(
            log_root,
            run_id,
            started_at,
            finished_at,
            results,
        )

        logger.info(
            "Run summary saved to %s",
            summary_path,
        )

        failed = any(
            item["status"] == "FAILED"
            for item in results
        )

        return 1 if failed else 0

    except Exception:

        logger.exception(
            "Silver pipeline failed."
        )

        return 1

    finally:

        stop_spark_session(spark)


if __name__ == "__main__":

    raise SystemExit(main())
