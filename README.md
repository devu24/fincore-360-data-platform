## Phase 3 – Kafka-to-Bronze Ingestion

### Objective

Capture PostgreSQL CDC events from Apache Kafka and persist them
in the local Bronze layer.

### Technologies

- Python 3.12
- Confluent Kafka Python Client
- Apache Kafka
- Debezium
- JSON Lines (JSONL)

### Source topics

- fincore.banking.customers
- fincore.banking.accounts
- fincore.banking.transactions
- fincore.cards.credit_cards
- fincore.cards.card_transactions
- fincore.lending.loans
- fincore.lending.loan_repayments
- fincore.audit.source_audit

### Run the consumer

From the project root:

```powershell
python -m ingestion.kafka_consumer.main