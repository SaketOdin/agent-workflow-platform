# ADR 0003: Redis Streams for the job queue and the run event log

**Status:** Accepted

## Context
Runs execute on workers that scale independently of the API. Clients want live
progress over SSE, and the worker producing events is usually not the API replica
holding the client connection.

## Options
1. Kafka - durable log, replay, high throughput; heavy to operate for this volume.
2. SQS/RabbitMQ for jobs + Redis pub/sub for events - pub/sub drops events for
   disconnected clients (no replay).
3. **Redis Streams** for both: a consumer group for jobs, one capped stream per run
   for events.

## Decision
Option 3.

## Consequences
* (+) Jobs: consumer groups give at-least-once delivery, pending-entry tracking and
  `XAUTOCLAIM` for crashed consumers; one dependency for both needs.
* (+) Events: stream ids double as SSE event ids, so `Last-Event-ID` resumption is free;
  per-run streams are capped (`MAXLEN`) and expire after a day.
* (−) Retention bounded by memory; Redis must run with AOF for durability of the queue
  (and Postgres remains the source of truth - the sweeper re-enqueues lost work).
* Revisit when: many independent consumers need long replay (analytics, audit export)
  → Kafka/Redpanda; or when using a workflow engine (ADR 0002) that brings its own queue.
