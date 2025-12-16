2. High-Level Architecture

Imagine this flow:

Producer services → Event Bus → Webhook Fabric → Subscriber endpoints

Main components
1. Event Ingestion & Outbox

    Collects domain events from upstream (Kafka / SNS / internal bus).
    Normalizes into a unified EventEnvelope.
    Persists to an Outbox store for durable, exactly-once delivery.

2. Subscription & Policy Service

    Stores subscribers, endpoints, filters, and delivery policies.
    Policy is declarative (JSON/YAML DSL), e.g.:
            Max concurrency
            Max retries with conditions
            Ordering guarantees
            Rate limits
            Time windows (don’t send at night, etc.).

3. Schema Registry & Transformation Engine

    Maintains event schemas with versions.
    Applies mapping/transformation for each subscriber (e.g. to their custom JSON format).
    Ensures replay uses the correct schema version at the time of original delivery.

4. Routing & Scheduling Engine (The “Brain”)

    Reads from Outbox + Subscription Policies.
    Decides which event goes to which subscriber at what time.
    Enforces tenant fairness, rate limits, back-pressure.

5. Delivery Workers

    Execute actual HTTP(S) calls.
    Compute signatures (HMAC), attach headers, handle TLS.
    Update delivery state: success/fail, retry scheduling, DLQ.

6. Reliability & Replay Service

    Manages dead-letter queues, parking lot queues.
    Supports:
        Targeted replay (one event / one subscriber).
        Time-range replay.
        Full-tenant replay.

7. Observability & Tenant Portal

    Per-subscriber dashboards:

        Delivery status, latency, error codes.
        Retries count.
        Failure hotspots.

    APIs/console to:

        Pause/resume endpoints.
        Trigger replay.
        Update policies without redeploying code.