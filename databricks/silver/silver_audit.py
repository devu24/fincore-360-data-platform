
"""
FinCore 360 - Silver Processing Audit

Writes processing statistics as JSON Lines.

Each record represents one source-table processing run.
"""

import json
import logging

from datetime import datetime, timezone
from pathlib import Path
from typing import Any


logger = logging.getLogger("fincore.silver.audit")


def write_processing_audit(
    log_root: Path,
    table_name: str,
    status: str,
    records_read: int,
    records_accepted: int,
    records_rejected: int,
    records_deleted: int = 0,
    error_message: str | None = None
) -> None:
    """
    Write one audit entry for a Silver processing run.
    """

    log_root = Path(log_root)

    log_root.mkdir(
        parents=True,
        exist_ok=True
    )

    audit_file = log_root / "silver_processing_audit.jsonl"

    audit_record: dict[str, Any] = {
        "pipeline_name": "fincore-silver-engineering",
        "table_name": table_name,
        "status": status,
        "records_read": records_read,
        "records_accepted": records_accepted,
        "records_rejected": records_rejected,
        "records_deleted": records_deleted,
        "error_message": error_message,
        "audit_timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat()
    }

    with audit_file.open(
        "a",
        encoding="utf-8"
    ) as file:
        file.write(
            json.dumps(
                audit_record,
                ensure_ascii=False
            )
        )
        file.write("\n")

    logger.info(
        "Silver audit recorded for %s: status=%s",
        table_name,
        status
    )
