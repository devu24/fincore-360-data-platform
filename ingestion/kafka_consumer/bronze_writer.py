
"""
FinCore 360 - Bronze Writer

Responsibilities:
1. Preserve raw Debezium payloads.
2. Capture Kafka metadata.
3. Buffer records separately by topic and partition.
4. Write JSONL files.
5. Flush data to disk before allowing offset commits.
"""

import json
import logging
import os

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


class BronzeWriter:

    def __init__(self, base_path):

        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)

        # One independent buffer per Kafka topic-partition.
        self.buffers = defaultdict(list)

        self.logger = logging.getLogger(__name__)

    @staticmethod
    def decode_value(value):

        if value is None:
            return None

        decoded = value.decode("utf-8")

        try:
            return json.loads(decoded)
        except json.JSONDecodeError:
            return decoded

    @staticmethod
    def decode_key(key):

        if key is None:
            return None

        decoded = key.decode("utf-8")

        try:
            return json.loads(decoded)
        except json.JSONDecodeError:
            return decoded

    @staticmethod
    def decode_headers(headers):

        if not headers:
            return []

        result = []

        for name, value in headers:

            if value is None:
                decoded_value = None
            else:
                decoded_value = value.decode(
                    "utf-8",
                    errors="replace"
                )

            result.append({
                "name": name,
                "value": decoded_value
            })

        return result

    def build_output_path(self, topic, partition):

        topic_parts = topic.split(".")

        if len(topic_parts) != 3:
            raise ValueError(
                f"Unexpected Kafka topic: {topic}"
            )

        source_name, schema_name, table_name = topic_parts

        if source_name != "fincore":
            raise ValueError(
                f"Unexpected source prefix: {source_name}"
            )

        partition_folder = f"partition={partition:05d}"

        output_directory = (
            self.base_path
            / schema_name
            / table_name
            / partition_folder
        )

        output_directory.mkdir(
            parents=True,
            exist_ok=True
        )

        return output_directory / "events.jsonl"

    def build_record(self, message):

        timestamp_type, timestamp_ms = message.timestamp()

        kafka_timestamp = None

        if timestamp_ms is not None and timestamp_ms >= 0:
            kafka_timestamp = timestamp_ms

        topic = message.topic()
        partition = message.partition()
        offset = message.offset()

        event_id = f"{topic}:{partition}:{offset}"

        return {
            "bronze_metadata": {
                "event_id": event_id,
                "source_system": "postgresql",
                "kafka_topic": topic,
                "kafka_partition": partition,
                "kafka_offset": offset,
                "kafka_timestamp_type": timestamp_type,
                "kafka_timestamp_ms": kafka_timestamp,
                "kafka_key": self.decode_key(message.key()),
                "kafka_headers": self.decode_headers(
                    message.headers()
                )
            },
            "ingestion_timestamp_utc": (
                datetime.now(timezone.utc).isoformat()
            ),
            "debezium_payload": self.decode_value(
                message.value()
            )
        }

    def add_message(self, message):

        topic = message.topic()
        partition = message.partition()

        output_path = self.build_output_path(
            topic,
            partition
        )

        record = self.build_record(message)

        buffer_key = (topic, partition)

        self.buffers[buffer_key].append({
            "record": record,
            "output_path": output_path,
            "offset": message.offset()
        })

    def flush_partition(self, buffer_key):
        """
        Persist one topic-partition buffer.

        Returns the next Kafka offset to commit.
        The returned offset is only safe after successful fsync.
        """

        records = self.buffers.get(buffer_key, [])

        if not records:
            return None

        output_path = records[0]["output_path"]

        with open(
            output_path,
            "a",
            encoding="utf-8"
        ) as file:

            for item in records:

                file.write(
                    json.dumps(
                        item["record"],
                        ensure_ascii=False,
                        default=str
                    )
                )

                file.write("\n")

            file.flush()
            os.fsync(file.fileno())

        # Kafka commits the NEXT offset to consume.
        last_offset = records[-1]["offset"]
        next_offset = last_offset + 1

        self.logger.info(
            "Bronze partition flushed: topic=%s partition=%s "
            "records=%s next_offset=%s",
            buffer_key[0],
            buffer_key[1],
            len(records),
            next_offset
        )

        # Clear only after successful file persistence.
        self.buffers[buffer_key].clear()

        return next_offset

    def flush_all(self):
        """
        Flush every partition independently.

        Successful partitions are returned even if another
        partition fails. Failed partition buffers are retained.
        """

        successful_offsets = {}
        failures = {}

        for buffer_key in list(self.buffers.keys()):

            try:

                next_offset = self.flush_partition(buffer_key)

                if next_offset is not None:
                    successful_offsets[buffer_key] = next_offset

            except Exception as exc:

                failures[buffer_key] = str(exc)

                self.logger.exception(
                    "Bronze write failed: topic=%s partition=%s",
                    buffer_key[0],
                    buffer_key[1]
                )

        return successful_offsets, failures
