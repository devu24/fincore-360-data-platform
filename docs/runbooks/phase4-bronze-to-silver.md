

\# FinCore 360 - Phase 4: Bronze to Silver



\## Objective



Transform raw PostgreSQL CDC events stored in the

Bronze layer into structured Silver Delta tables.



\## Technologies



\- Python 3.11

\- Java 17

\- Apache Spark 3.5.3

\- PySpark 3.5.3

\- Delta Lake 3.2.0

\## Local Windows prerequisites

\- Use a Python 3.11 virtual environment for PySpark 3.5.3.
\- Use Java 17.
\- Set `HADOOP_HOME` to a directory containing `bin\winutils.exe`.

\## Input



Bronze JSONL files:



bronze/raw/postgres/{schema}/{table}/partition=\*/events.jsonl



Each record contains:



\- bronze\_metadata

\- ingestion\_timestamp\_utc

\- debezium\_payload



\## Processing



1\. Read Bronze JSONL records.

2\. Preserve the original Debezium payload.

3\. Extract before and after images.

4\. Extract CDC operation and source metadata.

5\. Extract business columns.

6\. Remove duplicate Kafka event deliveries.

7\. Validate mandatory primary keys.

8\. Write invalid records to quarantine.

9\. Add quality metadata.

10\. Write accepted event records to Delta Lake.



\## CDC operations



| Operation | Description |

|---|---|

| r | Initial snapshot read |

| c | Insert |

| u | Update |

| d | Delete |



\## Output



Silver event-history Delta tables:



silver/data/{schema}/{table}/



Quarantine records:



silver/quarantine/{schema}/{table}/



Processing logs:



logs/phase4\_silver\_pipeline.log



Processing audit:



logs/silver\_processing\_audit.jsonl



\## Important design decisions



\- Bronze is preserved unchanged.

\- Each source table is processed independently.

\- Source metadata is retained for lineage.

\- Financial amounts use decimal types.

\- UTC is used for processing timestamps.

\- Invalid records are retained in quarantine.

\- Silver event history and Silver current state are separate concepts.

\- Full rebuild and incremental CDC processing are different workflows.



\## Current implementation limitations



The initial pipeline is a full-rebuild event-history implementation.



The following require completion before production use:



\- Source-specific schema enforcement.

\- Verified primary-key definitions.

\- Robust source event ordering.

\- Snapshot and streaming overlap handling.

\- Current-state CDC upserts and deletes.

\- Durable deletion/tombstone protection.

\- Incremental processing and restart recovery.

\- Reconciliation and monitoring.



