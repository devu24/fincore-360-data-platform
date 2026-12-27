
"""
FinCore 360 - Kafka-to-Bronze Consumer

Uses partition-level persistence and offset commits.

Delivery guarantee:
At-least-once.

Offsets are committed only after the corresponding Bronze
partition file has been flushed successfully.
"""

import logging
import signal
import time

from confluent_kafka import (
    Consumer,
    KafkaError,
    TopicPartition
)

from ingestion.kafka_consumer.bronze_writer import BronzeWriter


class FinCoreBronzeConsumer:

    def __init__(self, config):

        self.config = config
        self.running = True

        self.logger = logging.getLogger(__name__)

        self.writer = BronzeWriter(
            config["bronze_base_path"]
        )

        kafka_config = {
            "bootstrap.servers": config["bootstrap_servers"],
            "group.id": config["group_id"],
            "auto.offset.reset": config["auto_offset_reset"],
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "client.id": "fincore-bronze-consumer"
        }

        self.consumer = Consumer(kafka_config)

        self.batch_size = int(config["batch_size"])
        self.flush_interval = float(
            config["flush_interval_seconds"]
        )
        self.poll_timeout = float(
            config["poll_timeout_seconds"]
        )

        self.message_count = 0
        self.total_message_count = 0
        self.last_flush_time = time.monotonic()

    def stop(self, signum=None, frame=None):

        self.logger.info(
            "Shutdown requested. Finishing pending Bronze writes."
        )

        self.running = False

    def process_message(self, message):

        if message.error():

            if message.error().code() == KafkaError._PARTITION_EOF:
                return

            raise RuntimeError(
                f"Kafka message error: {message.error()}"
            )

        self.writer.add_message(message)

        self.message_count += 1
        self.total_message_count += 1

        if self.total_message_count % 1000 == 0:

            self.logger.info(
                "Total messages received this run: %s",
                self.total_message_count
            )

    def flush_and_commit(self):

        if self.message_count == 0:
            return

        successful_offsets, failures = self.writer.flush_all()

        # Commit only partitions whose Bronze files were flushed.
        if successful_offsets:

            offsets_to_commit = []

            for (topic, partition), next_offset in (
                successful_offsets.items()
            ):

                offsets_to_commit.append(
                    TopicPartition(
                        topic,
                        partition,
                        next_offset
                    )
                )

            self.consumer.commit(
                offsets=offsets_to_commit,
                asynchronous=False
            )

            self.logger.info(
                "Successfully committed %s topic-partition offsets.",
                len(offsets_to_commit)
            )

        if failures:

            self.logger.error(
                "%s topic-partition(s) could not be written. "
                "Their offsets were not committed.",
                len(failures)
            )

        # Count only records still buffered after the flush.
        remaining = sum(
            len(records)
            for records in self.writer.buffers.values()
        )

        self.message_count = remaining
        self.last_flush_time = time.monotonic()

    def run(self):

        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)

        topics = self.config["topics"]

        self.logger.info(
            "Starting FinCore 360 Bronze consumer."
        )

        self.logger.info(
            "Kafka bootstrap servers: %s",
            self.config["bootstrap_servers"]
        )

        self.logger.info(
            "Consumer group: %s",
            self.config["group_id"]
        )

        self.logger.info(
            "Subscribing to %s topics.",
            len(topics)
        )

        self.consumer.subscribe(topics)

        try:

            while self.running:

                message = self.consumer.poll(
                    self.poll_timeout
                )

                if message is not None:
                    self.process_message(message)

                elapsed = (
                    time.monotonic()
                    - self.last_flush_time
                )

                should_flush = (
                    self.message_count >= self.batch_size
                    or (
                        self.message_count > 0
                        and elapsed >= self.flush_interval
                    )
                )

                if should_flush:
                    self.flush_and_commit()

        except Exception:

            self.logger.exception(
                "Fatal error in Bronze ingestion."
            )

            raise

        finally:

            self.logger.info(
                "Starting final Bronze flush."
            )

            try:
                self.flush_and_commit()

            finally:

                self.consumer.close()

                self.logger.info(
                    "Kafka consumer closed."
                )

                self.logger.info(
                    "Total messages received: %s",
                    self.total_message_count
                )
