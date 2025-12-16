1. Overview
   1.1 Summary

This document describes the design of an Adaptive Policy-Driven Webhook Fabric built on Apache Kafka.

The system provides multi-tenant, policy-driven webhook delivery with:

Per-subscriber declarative delivery policies (retry, rate limits, ordering, time windows).

A central scheduler that enforces these policies across tenants.

Schema-aware, versioned payload transformation and replay.

Strong observability and self-service controls for subscribers.

Kafka is used as the event backbone, ensuring durability, scalability, and decoupling between producers and the webhook delivery plane.

1.2 Goals

Provide reliable webhook delivery (at-least-once) across many tenants.

Allow per-subscriber policy customization without code changes.

Enforce tenant isolation (fairness, rate-limits, back-pressure).

Support schema evolution and replay of historical events with correct schema versions.

Expose rich observability (per-tenant metrics, logs, replays).

Be cloud-native, horizontally scalable, and fault-tolerant.

1.3 Non-Goals

Not a general API gateway for synchronous requests.

Not a full ETL platform; focused on event → webhook delivery.

Not a generic workflow engine (though internally it uses state machines).

2. High-Level Architecture
   2.1 Component List

Producer Services

Kafka Event Bus

Event Ingestion & Outbox Service

Subscription & Policy Service

Policy Compiler

Webhook Scheduler

Delivery Workers

Schema Registry & Transform Service

Replay & Dead-Letter Service

Observability & Tenant Portal

Backing Stores

Relational DB (PostgreSQL/MySQL)

Object store / log DB (S3/Elastic/ClickHouse, etc.)

Cache (Redis, optional)

2.2 Architecture Diagram (Mermaid)

You can paste this directly into Confluence (if Mermaid is enabled) or into draw.io/diagrams.net.

flowchart LR
subgraph Producers
A1[Service A] --> K1[(Kafka Topic: domain.events)]
A2[Service B] --> K1
A3[Service C] --> K1
end

    subgraph Webhook Fabric
        EI[Event Ingestion & Outbox Service] 
        SP[Subscription & Policy Service]
        PC[Policy Compiler]
        WS[Webhook Scheduler]
        DW1[Delivery Worker Pool]
        SR[Schema Registry & Transform Service]
        RP[Replay & DLQ Service]
        OB[(Outbox DB)]
        SUB[(Subscriptions & Policies DB)]
        DLQ[(Kafka Topic: webhook.dlq)]
        MET[(Metrics/Logs Store)]
    end

    K1 --> EI
    EI --> OB
    EI -->|match subs| WS

    SP --> SUB
    SP --> PC
    PC --> WS

    WS -->|tasks| DW1
    DW1 --> SR
    DW1 -->|HTTP POST| EP1[(Subscriber Endpoints)]
    
    DW1 -->|results| MET
    DW1 -->|failures/exceeded retries| DLQ
    RP --> DLQ
    RP --> WS

    SUB --- WS
    OB --- RP
    MET --- Portal[Observability & Tenant Portal]
    SP --- Portal

3. Component Details
   3.1 Producer Services

Domain microservices (e.g. Order Service, Payment Service).

Emit business events to Kafka topic domain.events.

Event schema is versioned and stored in Schema Registry.

Responsibilities:

Produce events with:

event_id

event_type

tenant_id

occurred_at

payload

schema_id, schema_version

Use a partition key (e.g. tenant_id or order_id) to ensure ordering where needed.

3.2 Kafka Event Bus

Key topics (example):

domain.events

Source of truth for domain events.

webhook.delivery.tasks

Internal topic for scheduled delivery tasks (optional, if you want Kafka-backed tasks).

webhook.dlq

Dead-letter topic for failed deliveries after max retries.

Kafka concepts:

Partitions:

domain.events partitioned by tenant_id or logical domain key for ordering.

Consumer groups:

event-ingestion-group, scheduler-group, replay-group.

3.3 Event Ingestion & Outbox Service

Consumers: domain.events

Responsibilities:

Consume events and wrap them into an EventEnvelope.

Persist EventEnvelope into Outbox DB (for durability and exactly-once semantics).

For each event:

Fetch active subscriptions for the event’s tenant_id.

Evaluate filter expressions per subscription.

Create DeliveryTask records in Outbox DB (one per matched subscription) or emit them to webhook.delivery.tasks.

Key data model:

EventEnvelope

event_id         (UUID)
event_type       (string)
tenant_id        (string)
producer_service (string)
occurred_at      (timestamp)
payload          (JSON/Binary)
schema_id        (string)
schema_version   (int)
partition_key    (string) // e.g. order_id


DeliveryTask

delivery_id      (UUID)
event_id         (UUID)
subscription_id  (UUID)
tenant_id        (string)
status           (enum: PENDING, SCHEDULED, IN_PROGRESS, SUCCEEDED, FAILED, DEAD_LETTER, PARKED)
current_attempt  (int)
max_attempts     (int)
next_attempt_at  (timestamp)
last_status_code (int, nullable)
last_error_msg   (string, nullable)
created_at       (timestamp)
updated_at       (timestamp)

3.4 Subscription & Policy Service

Responsibilities:

Provide APIs/console to:

Create/update/delete subscriptions.

Maintain policy configurations.

Configure endpoint auth (HMAC, JWT, mTLS).

Configure filter expressions.

Subscription

subscription_id   (UUID)
tenant_id         (string)
endpoint_url      (string)
auth_mode         (enum: HMAC, JWT, MTLS, NONE)
auth_config       (JSON)
filter_expression (string/JSON DSL)
transform_config  (JSON / script reference)
policy_config     (JSON)
status            (enum: ACTIVE, PAUSED, DISABLED)
created_at        (timestamp)
updated_at        (timestamp)


PolicyConfig (JSON)

{
"delivery_guarantee": "at-least-once",
"ordering": {
"enabled": true,
"key": "partition_key"
},
"retry": {
"strategy": "exponential_backoff_with_jitter",
"max_retries": 10,
"base_delay_ms": 1000,
"max_delay_ms": 3600000,
"retry_on_status_codes": [500, 502, 503, 504],
"retry_on_timeouts": true
},
"rate_limit": {
"max_requests_per_minute": 600,
"burst": 50
},
"concurrency": {
"max_in_flight": 20
},
"time_windows": [
{
"days": ["MON", "TUE", "WED", "THU", "FRI"],
"start": "08:00",
"end": "22:00",
"timezone": "UTC"
}
]
}

3.5 Policy Compiler

Responsibilities:

Take policy_config (JSON) and compile it into an efficient, internal delivery state machine per subscription.

Pre-calculate:

Retry schedule rules.

Allowed concurrency.

Rate-limit parameters.

Time-window constraints.

Output:

A per-subscription “delivery profile” structure in cache (e.g. Redis or in-memory) used by the Webhook Scheduler at runtime.

3.6 Webhook Scheduler

Inputs:

DeliveryTask records with status in {PENDING, SCHEDULED} whose next_attempt_at <= now.

Policy profiles from Policy Compiler.

Responsibilities:

Compute which tasks to dispatch to a Delivery Worker pool.

Enforce:

Per-subscription rate limits.

Per-tenant concurrency limits.

Global capacity limits.

Implement tenant fairness:

Avoid one noisy tenant exhausting all resources.

Optionally, emit selected tasks to a Kafka topic webhook.delivery.tasks for workers.

Algorithm Sketch:

Fetch candidate tasks (e.g. via DB query by next_attempt_at and status).

Group by tenant_id & subscription_id.

For each subscription:

Check current in_flight count vs policy max_in_flight.

Check rate-limit token bucket.

Check time-window constraints.

Select eligible tasks into a batch.

Dispatch to Delivery Workers (via internal queue or Kafka).

3.7 Delivery Workers

Responsibilities:

Receive batches of DeliveryTask IDs.

For each task:

Load EventEnvelope, Subscription, PolicyConfig.

Call Schema Registry & Transform Service to build outbound payload.

Build HTTP(S) request:

Method: usually POST.

Headers:

X-Webhook-Delivery-ID

X-Webhook-Event-ID

X-Webhook-Signature (if HMAC).

Content-Type (usually application/json).

Apply authentication:

HMAC signing.

JWT generation.

mTLS configuration.

Execute HTTP request with proper timeout.

Based on response:

2xx → mark as SUCCEEDED.

4xx non-retryable → mark as FAILED/PARKED.

5xx or timeout → schedule retry (update current_attempt, next_attempt_at).

If current_attempt >= max_attempts → send to webhook.dlq and mark as DEAD_LETTER.

Retry delay (exponential + jitter):

delay_ms = min(base_delay_ms * 2^(current_attempt - 1), max_delay_ms)
jitter   = random(0, delay_ms * 0.2)
next_attempt_at = now + delay_ms + jitter


All delivery attempts are logged for observability.

3.8 Schema Registry & Transform Service

Responsibilities:

Store and serve event schemas (schema_id, schema_version).

Provide schema-awareness for:

Producers.

Transformation into subscriber-specific payloads.

Support:

Mapping rules (e.g. JSONPath, Jolt-like transforms, custom script).

Version-aware transforms.

On replay, ensure:

Ability to use the original schema version for forensic replay.

Or apply forward-compat transforms if requested.

3.9 Replay & Dead-Letter Service

Inputs:

Dead-letter messages from Kafka topic webhook.dlq.

Existing DeliveryTask + EventEnvelope records.

Responsibilities:

UI/API to:

View failed deliveries by tenant, subscription, time range, error type.

Replay:

Single delivery.

Batch by time range.

Entire tenant/subscription.

On replay:

Create new DeliveryTask records with status=PENDING.

Optionally:

Use original schema_version.

Apply updated transforms (for forward compatibility).

3.10 Observability & Tenant Portal

Responsibilities:

Provide tenants with:

Delivery dashboards:

Success/failure rate.

Latency distribution.

Error breakdown by HTTP status.

Controls:

Pause/resume a subscription or endpoint.

Trigger replays (within allowed limits).

Update policies and filters.

Provide internal SRE/ops with:

Global view across tenants.

Alerting hooks (e.g. Prometheus, Grafana, Elastic, etc.).

4. Kafka Topics & Data Contracts
   4.1 domain.events

Key: partition_key (e.g. tenant_id or domain key).

Value: EventEnvelope payload (or a lighter event that is later enriched).

4.2 webhook.delivery.tasks (optional internal topic)

If you want Delivery Tasks to be Kafka-backed instead of pure DB records:

Key: delivery_id.

Value:

{
"delivery_id": "uuid",
"event_id": "uuid",
"subscription_id": "uuid",
"tenant_id": "tenant-123",
"attempt": 1,
"policy_snapshot": { ... },
"next_attempt_at": "2025-12-10T21:15:00Z"
}

4.3 webhook.dlq

Key: delivery_id.

Value:

{
"delivery_id": "uuid",
"event_id": "uuid",
"subscription_id": "uuid",
"tenant_id": "tenant-123",
"final_status_code": 500,
"failure_reason": "Max retries exceeded",
"last_error_message": "HTTP 500 from endpoint",
"occurred_at": "2025-12-10T21:10:00Z"
}

5. Key Flows
   5.1 Event → Webhook Delivery (Happy Path)

Producer publishes event to domain.events.

Event Ingestion & Outbox consumes, wraps as EventEnvelope, persists to DB.

Subscriptions for tenant_id are loaded; filters evaluated.

For each matched subscription, DeliveryTask created with status=PENDING.

Scheduler picks eligible tasks according to policies.

Delivery Worker:

Transforms payload using Schema Registry & Transform Service.

Sends HTTP request to subscriber endpoint.

On 2xx response:

Task marked SUCCEEDED.

Metrics/logs updated.

5.2 Retry Flow

Delivery Worker gets non-terminal error (5xx, timeout).

Task state updated:

current_attempt++

status=SCHEDULED

next_attempt_at computed via backoff + jitter.

Scheduler picks it again when next_attempt_at <= now.

On success, mark SUCCEEDED; else repeat until max_attempts.

On exceeding max_attempts:

Task goes to DEAD_LETTER.

Message produced to Kafka webhook.dlq.

5.3 Replay Flow

Tenant or ops chooses events to replay:

From DLQ (Kafka webhook.dlq).

From Outbox/EventEnvelope store by time range.

Replay & DLQ Service:

Creates new DeliveryTask records with:

New delivery_id.

Reference to original event_id and optionally original_delivery_id.

Sets status=PENDING.

Scheduler and Delivery Workers treat them like normal tasks.

Schema Registry ensures correct schema transform based on config (original vs updated schema).

6. Non-Functional Requirements

Scalability

Each component horizontally scalable:

Event Ingestion, Scheduler, Workers are stateless (aside from DB/Kafka).

Kafka topics partitioned sufficiently.

Reliability

At-least-once delivery guarantee.

Persistent Outbox and DLQ.

Security

All traffic over TLS.

Webhook signing (HMAC/JWT/mTLS).

Tenants isolated via auth and RBAC in the portal.

Observability

Metrics (Prometheus/Grafana).

Logs (structured, correlation IDs).

Traces (optional, e.g. OpenTelemetry).

7. Why This Design is Strong / Differentiated (Summary)

Policy-driven delivery (per-subscriber JSON DSL → compiled state machine).

Central scheduler enforcing tenant fairness and per-subscription QoS.

Schema-aware, versioned replay (rare in typical webhook systems).

Kafka-backed backbone: scalable, decoupled, replayable domain events.

Multi-tenant isolation and strict resource controls.

Tenant self-service portal for configuration & replay.

If you want next, I can:

Turn this into a sequence diagram (Mermaid) for the main flow.

Add a “Method description” section that you can hand directly to a patent attorney as raw material for claims.

Give me both

Nice, let’s do both 😄
I’ll add (1) sequence diagrams (Mermaid, Confluence-ready) and (2) method descriptions you can hand to a patent attorney.

You can copy–paste these directly into your Confluence page under new sections like “Sequence Diagrams” and “Method Description (Patent Input)”.

8. Sequence Diagrams
   8.1 Event → Webhook Delivery (Happy Path)
   sequenceDiagram
   autonumber
   participant PS as Producer Service
   participant K as Kafka (domain.events)
   participant EI as Event Ingestion & Outbox
   participant DB as Outbox DB
   participant SP as Subscription & Policy Service
   participant WS as Webhook Scheduler
   participant DW as Delivery Worker
   participant SR as Schema Registry & Transform
   participant EP as Subscriber Endpoint
   participant MET as Metrics/Logs

   PS->>K: Publish event (domain.events)
   K-->>EI: Event record
   EI->>DB: Persist EventEnvelope
   EI->>SP: Fetch active subscriptions for tenant_id
   SP-->>EI: Subscriptions + policies
   EI->>DB: Create DeliveryTask(s) status=PENDING

   Note over WS,DB: Periodic scheduler cycle
   WS->>DB: Query PENDING/SCHEDULED tasks where next_attempt_at <= now
   DB-->>WS: Candidate DeliveryTask list
   WS->>WS: Apply policy (rate limit, concurrency,<br/>time windows, fairness)
   WS->>DW: Dispatch eligible tasks (batch)

   loop For each DeliveryTask
   DW->>DB: Load DeliveryTask + EventEnvelope + Subscription
   DW->>SR: Request schema & transform (schema_id, version, transform_config)
   SR-->>DW: Outbound payload (JSON)
   DW->>EP: HTTP POST webhook request
   EP-->>DW: HTTP 2xx response (success)
   DW->>DB: Update DeliveryTask status=SUCCEEDED
   DW->>MET: Emit metrics & logs (latency, status code, tenant_id, subscription_id)
   end

8.2 Retry Flow (Non-Terminal Failure)
sequenceDiagram
autonumber
participant WS as Webhook Scheduler
participant DW as Delivery Worker
participant DB as Outbox DB
participant SR as Schema Registry & Transform
participant EP as Subscriber Endpoint
participant MET as Metrics/Logs
participant DLQ as Kafka (webhook.dlq)

    WS->>DB: Fetch SCHEDULED/PENDING task (next_attempt_at <= now)
    DB-->>WS: DeliveryTask
    WS->>DW: Dispatch DeliveryTask

    DW->>DB: Load DeliveryTask + EventEnvelope + Subscription + Policy
    DW->>SR: Build outbound payload
    SR-->>DW: Transformed payload
    DW->>EP: HTTP POST webhook request
    EP-->>DW: HTTP 5xx / timeout

    DW->>DW: Compute retry delay (exponential backoff + jitter)
    alt current_attempt < max_attempts
        DW->>DB: Update DeliveryTask:<br/>current_attempt++, status=SCHEDULED,<br/>next_attempt_at = now + delay
        DW->>MET: Log failure + retry scheduled
    else current_attempt >= max_attempts
        DW->>DB: Update DeliveryTask status=DEAD_LETTER
        DW->>DLQ: Produce DLQ record (webhook.dlq)
        DW->>MET: Log permanent failure + DLQ
    end

8.3 Replay Flow (From DLQ or Outbox)
sequenceDiagram
autonumber
participant User as Tenant/Ops User
participant Portal as Tenant Portal / Admin UI
participant RP as Replay & DLQ Service
participant DLQ as Kafka (webhook.dlq)
participant DB as Outbox DB (EventEnvelope & DeliveryTask)
participant WS as Webhook Scheduler
participant DW as Delivery Worker
participant SR as Schema Registry & Transform
participant EP as Subscriber Endpoint
participant MET as Metrics/Logs

    User->>Portal: Select failed events / time range / subscription to replay
    Portal->>RP: Replay request (filters, scope)
    
    alt Replay from DLQ
        RP->>DLQ: Read DLQ messages by filter
        DLQ-->>RP: DLQ entries
        RP->>DB: Lookup EventEnvelope & Subscription for each entry
    else Replay from Outbox
        RP->>DB: Query EventEnvelope(s) by filters (tenant, time range, event_type)
        DB-->>RP: Matching EventEnvelope(s)
    end

    loop For each event/subscription to replay
        RP->>DB: Create new DeliveryTask (status=PENDING,<br/>original_delivery_id reference)
    end

    Note over WS,DB: Normal scheduler cycle resumes
    WS->>DB: Fetch PENDING tasks (includes replay tasks)
    DB-->>WS: DeliveryTask list
    WS->>DW: Dispatch tasks per policy

    loop For each replay DeliveryTask
        DW->>DB: Load DeliveryTask + EventEnvelope + Subscription
        DW->>SR: Get schema & transform config (original or updated)
        SR-->>DW: Outbound payload for replay
        DW->>EP: HTTP POST replay webhook
        EP-->>DW: HTTP response (2xx or failure)
        DW->>DB: Update DeliveryTask status (SUCCEEDED/FAILED/DEAD_LETTER)
        DW->>MET: Emit metrics & logs tagged as replay=true
    end

9. Method Descriptions (Patent Input Style)

Below are computer-implemented method descriptions in a style that a patent attorney can turn into formal claims.
You can paste this into Confluence under a section like “Method Description (For Patent Drafting)”.

9.1 Method for Policy-Driven Webhook Delivery Using Kafka

Title: Method for policy-driven multi-tenant webhook delivery over a Kafka-backed event bus

A computer-implemented method for delivering webhook notifications to subscriber endpoints, comprising:

Receiving domain events

Receiving, from one or more producer services, domain events published to a Kafka topic (e.g., domain.events), each domain event including:

a unique event identifier,

an event type,

a tenant identifier,

a timestamp at which the event occurred,

an event payload,

and a schema identifier and schema version.

Constructing event envelopes

Consuming the domain events from Kafka in an event ingestion service, and for each domain event constructing an event envelope that normalizes the event into a canonical format with the fields:

event_id,

event_type,

tenant_id,

occurred_at,

payload,

schema_id,

schema_version,

and a partitioning key.

Persisting to an outbox

Persisting the event envelope to a durable outbox data store, wherein the persistence is performed before acknowledging consumption of the corresponding domain event, thereby enabling at-least-once delivery and replay.

Selecting subscriptions via policy and filters

For each event envelope, retrieving from a subscription service one or more active subscriptions associated with the tenant identifier of the event envelope.

Each subscription comprising:

a subscriber endpoint URL,

an authentication configuration,

a filter expression,

and a policy configuration specifying delivery guarantees, retry behavior, rate limiting, concurrency limitations, and time window constraints.

Evaluating the filter expression of each active subscription against fields of the event envelope, and selecting those subscriptions for which the filter expression evaluates to true.

Creating delivery tasks

For each selected subscription, creating a corresponding delivery task record in the outbox data store, the delivery task referencing the event envelope and the subscription and having fields:

a delivery identifier,

a status initialized to PENDING,

a current attempt counter initialized to zero,

a maximum attempts value derived from the policy configuration,

and a next_attempt_at timestamp.

Compiling policies into delivery profiles

For each subscription, transforming the policy configuration into an internal delivery profile or delivery state machine, the delivery profile specifying:

permissible state transitions for the delivery task,

allowed concurrency,

rate-limit parameters,

retry delay calculation rules,

and time window constraints.

Scheduling delivery tasks

Periodically, by a scheduler service:

querying the outbox data store for delivery tasks whose status is PENDING or SCHEDULED and whose next_attempt_at timestamp is earlier than or equal to a current time;

grouping the candidate tasks by tenant and subscription;

for each group, consulting the corresponding delivery profile to determine:

whether the subscription has available concurrency capacity,

whether rate-limit tokens are available,

and whether the current time falls within an allowed time window;

selecting a subset of eligible delivery tasks that satisfy the delivery profiles while enforcing multi-tenant fairness and global capacity limits;

and dispatching the selected delivery tasks to one or more delivery workers.

Transforming payloads using schema registry

At a delivery worker, for each dispatched delivery task:

retrieving the associated event envelope and subscription;

requesting from a schema registry a schema and transform configuration based on the schema identifier, schema version, and transform configuration of the subscription;

transforming the event payload into an outbound payload suitable for the subscriber endpoint, wherein the transformation may be schema-aware and version-specific.

Transmitting webhook requests

Constructing an HTTP request to the subscriber endpoint URL containing:

the outbound payload,

and one or more webhook headers including a delivery identifier and event identifier;

applying authentication according to the subscription’s authentication configuration (including at least one of HMAC signing, JWT generation, and mutual TLS);

and transmitting the HTTP request over a secure transport.

Updating delivery state and recording observability data

Receiving an HTTP response from the subscriber endpoint, and:

in response to a success status code, updating the delivery task status to SUCCEEDED;

in response to a failure status code or a timeout condition, updating the delivery task status and fields according to the delivery profile, and computing a next attempt time if retries are permitted;

and emitting structured logs and metrics tagged with at least the tenant identifier, subscription identifier, event type, and delivery identifier.

9.2 Method for Retry Management and Dead-Letter Handling

Title: Method for managing webhook delivery retries and dead-letter handling based on declarative policies

A computer-implemented method for managing webhook delivery retries, comprising:

Receiving a delivery result

At a delivery worker, receiving an indication that a webhook transmission has failed, the failure comprising at least one of:

a non-success HTTP status code,

a network timeout,

or a transport-level error.

Consulting policy configuration

Retrieving the policy configuration associated with the subscription and determining:

whether the failure is considered retryable based on the HTTP status code and error type;

a maximum number of retry attempts;

base and maximum retry delays;

and whether jitter should be applied.

Computing retry delay with exponential backoff and jitter

If the current attempt count is less than the maximum number of retry attempts:

incrementing the attempt counter;

computing a retry delay based on an exponential backoff function:

delay_ms = min(base_delay_ms * 2^(current_attempt-1), max_delay_ms);

computing a jitter offset as a random value within a fraction of the delay:

jitter = random(0, delay_ms * jitter_factor);

and setting next_attempt_at = now + delay_ms + jitter.

Updating delivery task for retry

Updating the delivery task record in the outbox data store to:

set the current attempt counter,

set the status to SCHEDULED,

set the next_attempt_at timestamp,

and store the last failure status code and error message.

Dead-letter handling when retries are exhausted

If the current attempt count exceeds or equals the maximum number of retry attempts:

updating the delivery task status to DEAD_LETTER;

constructing a dead-letter record including at least:

the delivery identifier,

the event identifier,

the subscription identifier,

the tenant identifier,

the final status code,

and a failure reason;

and producing the dead-letter record to a Kafka topic dedicated to dead-letter messages (e.g. webhook.dlq).

Metrics and alerting

Emitting metrics and logs reflecting:

the number of retry attempts,

the type of failures,

and the number of dead-letter events;

and triggering alerts when configured thresholds are exceeded.

9.3 Method for Schema-Aware, Versioned Webhook Replay

Title: Method for schema-aware replay of webhook deliveries with versioned event schemas

A computer-implemented method for replaying webhook deliveries, comprising:

Receiving a replay request

Receiving, from a tenant portal or administrative interface, a replay request identifying one or more webhook deliveries to be replayed, the replay request specifying at least one of:

a particular dead-letter identifier,

a time range,

a tenant identifier,

a subscription identifier,

or an event type.

Selecting events for replay

Based on the replay request, selecting matching delivery records from one or more of:

a dead-letter Kafka topic,

and an outbox or event envelope data store.

Retrieving original event and subscription context

For each selected delivery or event:

retrieving the corresponding event envelope, including the original schema identifier and schema version;

retrieving the associated subscription configuration, including any transform configuration and policy configuration.

Determining schema usage for replay

Determining, for each replay, whether to:

use the original schema version recorded in the event envelope; or

apply a transform using a newer schema version while maintaining compatibility for the subscriber.

Creating new delivery tasks for replay

For each selected event/subscription pair:

creating a new delivery task record in the outbox data store with:

a new delivery identifier,

a status of PENDING,

a reference to the original delivery identifier (where applicable),

and a policy configuration derived from the current subscription policy or from the original policy;

thereby queuing the replayed deliveries to be processed by the normal scheduler and worker pipeline.

Transforming payloads using schema registry in replay

During replay, invoking a schema registry and transform service to:

retrieve the appropriate schema version and transformation logic;

and construct a replay payload which is consistent with either the original or updated schema semantics, as configured.

Delivering replayed webhooks

Scheduling, dispatching, and transmitting the replayed delivery tasks using the same scheduling and delivery mechanisms as for non-replayed tasks, including:

enforcement of rate limits and concurrency constraints;

application of authentication and signing;

and retry and dead-letter handling when failures occur.

Tagging replay for observability

Tagging replayed deliveries in logs and metrics with a replay indicator and a reference to the original delivery or event;

and exposing replay status and outcomes in the tenant portal.