
"""
FinCore 360 - Bronze-to-Silver Reconciliation

Produces record-count reconciliation metrics for each
source table and processing batch.

This module reports processing counts. It does not yet
compare every business value between Bronze and Silver.
"""

from datetime import datetime, timezone


def reconcile_counts(
    table_name: str,
    records_received: int,
    records_accepted: int,
    records_rejected: int,
    records_duplicate: int = 0,
) -> dict:
    """
    Validate record accounting.

    Expected:
        received = accepted + rejected + duplicates

    The counts must represent mutually exclusive categories.
    """

    values = {
        "records_received": records_received,
        "records_accepted": records_accepted,
        "records_rejected": records_rejected,
        "records_duplicate": records_duplicate,
    }

    for name, value in values.items():
        if value < 0:
            raise ValueError(
                f"{name} cannot be negative."
            )

    accounted_records = (
        records_accepted
        + records_rejected
        + records_duplicate
    )

    difference = (
        records_received - accounted_records
    )

    return {
        "table_name": table_name,
        **values,
        "records_accounted": accounted_records,
        "reconciliation_difference": difference,
        "is_reconciled": difference == 0,
        "reconciliation_status": (
            "PASSED" if difference == 0 else "FAILED"
        ),
        "reconciled_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }


def validate_reconciliation(
    reconciliation_result: dict,
) -> None:
    """Raise an exception when record counts do not reconcile."""

    if not reconciliation_result["is_reconciled"]:
        raise ValueError(
            "Bronze-to-Silver reconciliation failed for "
            f"{reconciliation_result['table_name']}. "
            f"Difference: "
            f"{reconciliation_result['reconciliation_difference']}"
        )


def write_reconciliation_report(
    results: list,
    output_path: str,
) -> None:
    """Append reconciliation results as JSON Lines."""

    import json
    from pathlib import Path

    path = Path(output_path)

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with path.open(
        "a",
        encoding="utf-8",
    ) as file:
        for result in results:
            file.write(
                json.dumps(result, default=str) + "\n"
            )
