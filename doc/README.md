# SQLFlow MotherDuck Integration Guide

Stream data from Kafka to MotherDuck with idempotent processing to prevent duplicate writes.

## How It Works

**Crash-Safe Processing**: This implementation ensures that if SQLFlow crashes and restarts, the writes after reboot won't produce duplicate data in the MotherDuck database.


**How This Implementation Works**: 
1. **Checkpoint Table**: We maintain an `events_metadata` table that tracks the highest Kafka offset processed for each topic partition
2. **Deduplication Logic**: Before inserting new events, we filter out any messages with offsets we've already processed
3. **Atomic Updates**: Both the data insert and checkpoint update happen in a single transaction

**Important Note**: This provides crash-safe writes to MotherDuck but does not implement Kafka's end-to-end exactly-once semantics, which would require additional coordination between the Kafka producer, consumer, and MotherDuck.


## Prerequisites

1. MotherDuck Account. 
   
    Sign up at https://motherduck.com.

2. Create an App Token
   
    In your MotherDuck dashboard, generate a MotherDuck App Token.

3. Set Environment Variable
   
   Export the token so DuckDB can connect to your MotherDuck workspace:

    ```bash
    export motherduck_token="your_token_here"
    ```

## Quick Start


1. Install Dependencies

    ```
    pip install -r requirements.txt
    ```

2. Setup Local Development Environment


    ```
    make setup-dev 
    ```

3. Start kafka locally using docker:
    ```
    docker-compose -f dev/kafka-single.yml up -d
    ```

3. Create your configuration file:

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
