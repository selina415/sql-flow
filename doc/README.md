# SQLFlow MotherDuck Integration Guide

Stream data from Kafka to MotherDuck with exactly-once delivery semantics.

## Prerequisites

- MotherDuck account and token
- Docker installed
- Kafka cluster or local setup

## Quick Setup

1. Set your MotherDuck token:

```bash
export motherduck_token="your_token_here"
```

2. Create your configuration file:

```yaml
# filepath: dev/config/examples/kafka.motherduck.yml
commands:
  - name: attach to motherduck
    sql: |
      ATTACH 'md:my_db'

  - name: create events table
    sql: |
      CREATE TABLE IF NOT EXISTS "my_db"."events" (
        ip VARCHAR,
        event VARCHAR,
        properties_city VARCHAR,
        properties_country VARCHAR,
        timestamp TIMESTAMP,
        type VARCHAR,
        userId VARCHAR
      )

  - name: create events metadata table
    sql: |
      CREATE TABLE IF NOT EXISTS "my_db"."events_metadata" (
        partition INTEGER,
        "offset" BIGINT,
        topic VARCHAR,
        kafka_timestamp TIMESTAMP,
        updated_at TIMESTAMP DEFAULT now(),
        PRIMARY KEY (topic, partition)
      )

pipeline:
  name: kafka-motherduck-sink
  description: "Sinks data from kafka to motherduck"
  batch_size: 1000

  source:
    type: kafka
    kafka:
      brokers: ["localhost:9092"]
      group_id: motherduck-sink-1
      auto_offset_reset: earliest
      topics:
        - "input-user-clicks-motherduck"

  handler:
    type: "handlers.InferredMemBatch"
    sql: |
      BEGIN TRANSACTION;
      
      CREATE OR REPLACE TEMPORARY TABLE filtered_batch AS
      SELECT b.*
      FROM batch b
      LEFT JOIN "my_db"."events_metadata" em 
          ON b.kafka_topic = em.topic 
          AND b.kafka_partition = em.partition
      WHERE em."offset" IS NULL  
          OR b.kafka_offset > em."offset";
                    
      INSERT INTO "my_db"."events"
      SELECT
        ip,
        event,
        properties ->> 'city' AS properties_city,
        properties ->> 'country' AS properties_country,
        CAST(timestamp AS TIMESTAMP) AS timestamp,
        type,
        userId
      FROM filtered_batch;

      INSERT INTO "my_db"."events_metadata" 
        (partition, "offset", topic, kafka_timestamp)
      SELECT
          kafka_partition AS partition,
          MAX(kafka_offset) AS "offset",
          kafka_topic AS topic,
          MAX(CAST(timestamp AS TIMESTAMP)) AS kafka_timestamp
      FROM filtered_batch
      WHERE kafka_offset IS NOT NULL
      GROUP BY kafka_partition, kafka_topic
      ON CONFLICT (topic, partition) 
      DO UPDATE SET 
          "offset" = EXCLUDED."offset",
          kafka_timestamp = EXCLUDED.kafka_timestamp,
          updated_at = now();
                    
      COMMIT;

  sink:
    type: noop
```

3. Running the pipeline
```
python3 cmd/sql-flow.py run --metrics=prometheus dev/config/examples/kafka.motherduck.yml
```

4. populate Kafka with test data, run
```
python3 cmd/publish-test-data.py --num-messages=1000000 --topic="input-user-clicks-motherduck"

```