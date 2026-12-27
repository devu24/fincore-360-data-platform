
# FinCore 360 - Phase 3 Runbook

## Objective

Consume PostgreSQL CDC events from Kafka and store the original
Debezium events in the local Bronze layer.

## Prerequisites

- Docker Desktop running
- PostgreSQL container running
- Kafka container running
- Debezium Kafka Connect running
- PostgreSQL CDC connector in RUNNING state
- Python virtual environment activated

## Start the application

From the project root:

```powershell
python -m ingestion.kafka_consumer.main
```

## Stop the application

Press Ctrl+C.

The consumer attempts to flush pending records before shutdown.

## Bronze storage

Raw events are written under:

```text
bronze/raw/postgres/
```

Each table has a separate folder.
Each Kafka partition has a separate JSONL file.

## Logs

Application logs:

```text
logs/phase3_kafka_consumer.log
```

## Delivery guarantee

The local implementation uses at-least-once delivery.

Bronze writes are flushed before Kafka offsets are committed.

If the process fails after a file write but before its offset
commit, events may be written again after restart.

The event_id field identifies a Kafka event using:

topic + partition + offset

Downstream processing must deduplicate using this identity.

## Important operational warning

Do not delete the Kafka consumer group's committed offsets
or Bronze files casually.

Deleting offsets or changing the consumer group can cause
historical events to be replayed.
