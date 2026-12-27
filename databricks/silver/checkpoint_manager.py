
"""
FinCore 360 - Local Processing Checkpoint Manager

Tracks successfully processed Bronze files.

A file is marked successful only after the caller has
completed its processing and output writes.

This is a local educational checkpoint implementation.
It is not a distributed transaction coordinator.
"""

import json
import os

from datetime import datetime, timezone
from pathlib import Path


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _checkpoint_file(
    checkpoint_root: str,
    schema_name: str,
    table_name: str,
) -> Path:
    return (
        Path(checkpoint_root)
        / schema_name
        / f"{table_name}.json"
    )


def load_checkpoint(
    checkpoint_root: str,
    schema_name: str,
    table_name: str,
) -> dict:
    """Load a table checkpoint, or return an empty checkpoint."""

    path = _checkpoint_file(
        checkpoint_root,
        schema_name,
        table_name,
    )

    if not path.exists():
        return {
            "schema": schema_name,
            "table": table_name,
            "processed_files": {},
            "updated_at": None,
        }

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def save_checkpoint(
    checkpoint_root: str,
    schema_name: str,
    table_name: str,
    checkpoint: dict,
) -> None:
    """
    Save checkpoint safely using a temporary file followed
    by an atomic replacement on the same filesystem.
    """

    path = _checkpoint_file(
        checkpoint_root,
        schema_name,
        table_name,
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    checkpoint["updated_at"] = _utc_now()

    temporary_path = path.with_suffix(".tmp")

    with temporary_path.open(
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(
            checkpoint,
            file,
            indent=2,
        )
        file.flush()
        os.fsync(file.fileno())

    os.replace(
        temporary_path,
        path,
    )


def get_unprocessed_files(
    checkpoint_root: str,
    schema_name: str,
    table_name: str,
    bronze_directory: str,
) -> list:
    """
    Find Bronze JSONL files not yet marked as processed.

    Files are sorted by path for deterministic discovery.
    """

    checkpoint = load_checkpoint(
        checkpoint_root,
        schema_name,
        table_name,
    )

    processed_files = checkpoint["processed_files"]

    bronze_path = Path(bronze_directory)

    if not bronze_path.exists():
        return []

    all_files = sorted(
        path
        for path in bronze_path.rglob("*.jsonl")
        if path.is_file()
    )

    return [
        str(path.resolve())
        for path in all_files
        if str(path.resolve()) not in processed_files
    ]


def mark_file_processed(
    checkpoint_root: str,
    schema_name: str,
    table_name: str,
    file_path: str,
    records_read: int,
    records_written: int,
) -> None:
    """
    Mark one file successful after all output operations finish.

    Store the file's size and modification timestamp to detect
    replacement of a previously processed file.
    """

    path = Path(file_path).resolve()

    if not path.exists():
        raise FileNotFoundError(
            f"Cannot checkpoint missing file: {path}"
        )

    stat = path.stat()

    checkpoint = load_checkpoint(
        checkpoint_root,
        schema_name,
        table_name,
    )

    checkpoint["processed_files"][str(path)] = {
        "file_size_bytes": stat.st_size,
        "modified_time_ns": stat.st_mtime_ns,
        "records_read": records_read,
        "records_written": records_written,
        "processed_at": _utc_now(),
    }

    save_checkpoint(
        checkpoint_root,
        schema_name,
        table_name,
        checkpoint,
    )
