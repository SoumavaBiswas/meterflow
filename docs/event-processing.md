# Event Processing Architecture

MeterFlow decouples synchronous HTTP event acceptance from durable PostgreSQL persistence and rollup aggregation using **Apache Kafka 3.8.1 (KRaft mode)** and an async micro-batch consumer worker.

---

## 1. Kafka Topics, Partitions & KRaft Architecture

- **Broker**: Single-node Apache Kafka 3.8.1 in **KRaft mode** (`KAFKA_PROCESS_ROLES=broker,controller`, no ZooKeeper dependency).
  - Internal Docker listener: `kafka:9092`
  - External host listener: `localhost:9094`
  - Controller quorum listener: `kafka:9093`
- **Topics**:
  - `meterflow.usage.events` — Primary ingestion stream (`KAFKA_AUTO_CREATE_TOPICS_ENABLE="true"`, `KAFKA_NUM_PARTITIONS=6`). Configured with **6 partitions** and **replication factor 1** on the single-node KRaft broker (allowing up to 6 concurrent consumer workers in `meterflow-persister-group`).
  - `meterflow.usage.dlq` — Dead-letter topic receiving events that fail downstream consumer validation/persistence.
- **Consumer Group**: `meterflow-persister-group` (`KAFKA_CONSUMER_GROUP`).

---

## 2. Producer Configuration & Batch Pipelining

Configured in `KafkaService.start()` ([backend/app/kafka_service.py](../backend/app/kafka_service.py)):
- `AIOKafkaProducer` with JSON UTF-8 serialization (`value_serializer`) and UTF-8 string keys (`key_serializer`).
- `linger_ms=5`, `max_batch_size=262144` (256 KB), `request_timeout_ms=5000`.
- **Tenant Partition Key**: Every message is published with `key=str(tenant_id)` so events for the same tenant preserve per-partition ordering and group cleanly in micro-batches.
- **Pipelined Batch Publishing (`publish_batch`)**: Rather than calling `send_and_wait()` sequentially per event (which caused 50 broker round-trips per batch), `ingest_events()` queues all events in the batch via `await producer.send(...)` and awaits all resulting futures together via `asyncio.gather()`, reducing Kafka publish latency to ~1 broker round-trip per HTTP batch.

---

## 3. Consumer Processing & Offset Management

Implemented in [backend/app/consumer_worker.py](../backend/app/consumer_worker.py):
- `AIOKafkaConsumer` subscribed to `meterflow.usage.events` with:
  - `group_id="meterflow-persister-group"`
  - `auto_offset_reset="earliest"`
  - `enable_auto_commit=True`
- **Micro-Batch Loop**: Calls `await consumer.getmany(timeout_ms=50, max_records=1000)` to gather up to 1,000 messages per cycle and calls `persist_events_batch(payloads)`.
- **Heartbeat Reporting**: Every 5 seconds, updates `consumer_heartbeats` (processed count, failed count, `healthy` status, `last_heartbeat_at`) for `/admin/overview` and `/admin/kafka`.
- **Lag Caching in API**: `KafkaService.get_broker_lag_info()` queries partition `end_offsets` vs. `list_consumer_group_offsets` and caches the result for **5 seconds** behind an `asyncio.Lock` so concurrent admin dashboard reads do not churn Kafka admin sockets.

---

## 4. Delivery Semantics & Idempotent Persistence

1. **At-Least-Once Kafka Delivery**:
   - `POST /api/v1/ingest/events` awaits Kafka broker acknowledgement before returning `202 Accepted` and recording `status='acked_by_kafka'` (with `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_acked_at`) in `ingestion_records`.
   - Because `enable_auto_commit=True` commits offsets asynchronously on interval, a consumer crash between PostgreSQL commit and offset commit causes Kafka to redeliver the last micro-batch on restart (**at-least-once**).
2. **Idempotent PostgreSQL Persistence**:
   - `persist_events_batch()` groups events by sorted `tenant_id`, opens an isolated `open_rls_session(role="ingest_worker", tenant_id=tenant_id)`, and inserts into `usage_events` with `ON CONFLICT ON CONSTRAINT uq_usage_events_tenant_event_id DO NOTHING RETURNING ...`.
   - Duplicate redeliveries produce 0 returned rows and are **not** re-added to `usage_hourly_rollups` or `usage_daily_rollups`.
   - Only `usage_events` rows newly persisted trigger rollup increments and update `ingestion_records.status = 'persisted'`.

---

## 5. Retry, DLQ Behavior & Failure Recovery

- **API Publish Failure**: If Kafka is unreachable or throws during `publish_batch()`, `ingest.py` marks the affected `ingestion_records` as `status='failed'` with `error_message` and writes the payload to `dlq_events`.
- **Consumer Failure**: If an event carries `_inject_failure=True` (Performance Lab fault injection) or throws an unexpected DB/schema exception during `persist_events_batch()`, the consumer marks `ingestion_records.status = 'dead_lettered'`, writes the payload and `error_reason` to `dlq_events`, and (for non-batch exceptions) can forward to `meterflow.usage.dlq`.
- **Admin DLQ Replay**: Platform admins inspect unresolved `dlq_events` on `/admin/kafka` and trigger `POST /api/v1/admin/kafka/dlq/{dlq_id}/retry`, which records an `admin_audit_logs` entry (`retry_dlq_event`), strips `_inject_failure`, marks the DLQ record `resolved=True` (`retry_count += 1`), and replays it via `persist_or_dlq_event()`.

---

## 6. Eventual Consistency

- **API Acceptance vs. Persistence**: `POST /api/v1/ingest/events` returns `202 Accepted` once Kafka acknowledges the message (`acked_by_kafka`). Persistence into `usage_events` and updates to `usage_hourly_rollups` / `usage_daily_rollups` occur asynchronously milliseconds later in `meterflow-consumer`.
- **Visibility in UI**: The **Ingestion Activity** page (`/tenant/ingestion`) explicitly surfaces this lifecycle by distinguishing:
  1. `accepted_by_api`
  2. `acked_by_kafka`
  3. `persisted`
  4. `failed` / `dead_lettered`
- **Test/Fallback Mode**: When `KAFKA_ENABLED=false` (used in the isolated `pytest` suite and bulk offline seeding), `ingest.py` calls `persist_events_batch()` inline so persistence is synchronous.
