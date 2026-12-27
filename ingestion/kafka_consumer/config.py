"""
Loads Phase 3 Kafka consumer configuration.
"""

import json
from pathlib import Path


# Project root:
# config.py is inside ingestion/kafka_consumer/
# parents[2] takes us back to fincore-360-data-platform/
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_config():
    """
    Read the Kafka consumer JSON configuration
    and return it as a Python dictionary.
    """

    config_file = (
        PROJECT_ROOT
        / "config"
        / "dev"
        / "kafka-consumer.json"
    )

    if not config_file.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_file}"
        )

    with open(config_file, "r", encoding="utf-8") as file:
        config = json.load(file)

    # Convert project-relative paths into absolute paths.
    config["bronze_base_path"] = (
        PROJECT_ROOT / config["bronze_base_path"]
    )

    config["log_file"] = (
        PROJECT_ROOT / config["log_file"]
    )

    return config