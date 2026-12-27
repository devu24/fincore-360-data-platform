
"""
FinCore 360 - Phase 3 application entry point.

This file starts the Kafka-to-Bronze ingestion pipeline.
"""

import logging

from ingestion.kafka_consumer.config import load_config
from ingestion.kafka_consumer.consumer import (
    FinCoreBronzeConsumer
)


def setup_logging(log_file):

    # Create logs directory if it doesn't exist.
    log_file.parent.mkdir(
        parents=True,
        exist_ok=True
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
                log_file,
                encoding="utf-8"
            ),
            logging.StreamHandler()
        ]
    )


def main():

    # Load configuration.
    config = load_config()

    # Configure application logging.
    setup_logging(config["log_file"])

    logger = logging.getLogger("fincore.phase3")

    logger.info("=" * 60)
    logger.info("FINCORE 360 - PHASE 3")
    logger.info("KAFKA TO BRONZE INGESTION")
    logger.info("=" * 60)

    # Create Kafka consumer.
    consumer = FinCoreBronzeConsumer(config)

    # Start continuous ingestion.
    consumer.run()


if __name__ == "__main__":
    main()
