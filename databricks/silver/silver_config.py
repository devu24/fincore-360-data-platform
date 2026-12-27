
"""
FinCore 360 - Silver Configuration Loader

Reads the development Silver configuration and
resolves all project paths.
"""

import json

from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_silver_config() -> dict[str, Any]:
    """
    Load Silver configuration from config/dev.

    Returns:
        Dictionary containing project settings,
        source definitions and resolved paths.
    """

    config_path = (
        PROJECT_ROOT
        / "config"
        / "dev"
        / "silver-config.json"
    )

    if not config_path.exists():
        raise FileNotFoundError(
            f"Silver configuration not found: {config_path}"
        )

    with config_path.open(
        "r",
        encoding="utf-8"
    ) as file:
        config = json.load(file)

    # Convert relative paths into absolute project paths.
    for key, relative_path in config["paths"].items():
        config["paths"][key] = (
            PROJECT_ROOT / relative_path
        )

    return config


def get_source_config(
    config: dict[str, Any],
    table_name: str
) -> dict[str, Any]:
    """
    Find the configuration for a source table.
    """

    for source in config["source_tables"]:
        if source["table"] == table_name:
            return source

    raise ValueError(
        f"Source table not configured: {table_name}"
    )
