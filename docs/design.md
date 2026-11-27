# Design notes

- Kafka offsets should be committed only after a successful database write and/or acknowledged DLQ publication. This avoids acknowledging data before its durable destination is reached.
- PostgreSQL composite primary key `(meter_id, reading_type, ts)` and `ON CONFLICT DO NOTHING` provide idempotency for repeated deliveries.
- A DLQ preserves failed payloads and reason codes so remediation/replay can be separated from normal processing.
- YAML flow definitions separate source configuration from stage composition; stage registry validation is intended to reject unknown stages at startup.
- Node's event loop must not be monopolized by large XML files or slow sinks. Chunking/worker-thread parsing and bounded queues are planned but not yet implemented.

These decisions describe the target architecture, not all currently completed code.
