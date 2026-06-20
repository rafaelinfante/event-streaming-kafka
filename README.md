# event-streaming-kafka

[![CI](https://github.com/rafaelinfante/event-streaming-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/rafaelinfante/event-streaming-kafka/actions/workflows/ci.yml)
[![CodeQL](https://github.com/rafaelinfante/event-streaming-kafka/actions/workflows/codeql.yml/badge.svg)](https://github.com/rafaelinfante/event-streaming-kafka/actions/workflows/codeql.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F?logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Avro](https://img.shields.io/badge/Schema%20Registry-Avro-D32F2F?logo=apache&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8-4479A1?logo=mysql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

An **event-sourced** order service on **Apache Kafka**: commands produce events, the event log is the
source of truth, and the read side is a **CQRS** projection built with a **Kafka Streams** topology and
a **schema registry**. It runs end to end with one command — Kafka (KRaft), Schema Registry, MySQL, the
service and a load simulator — and a small live console shows the stream working.

I built this as the **retained-event-log** counterpart to the MQTT edge and RabbitMQ work-queues in my
[fleet-telemetry-platform](https://github.com/rafaelinfante/fleet-telemetry-platform). It reuses the same
order/catalog domain as my [legacy-to-modern-refactor](https://github.com/rafaelinfante/legacy-to-modern-refactor),
whose transactional outbox already pointed at Kafka as the next step.

![dashboard](docs/dashboard.gif)

---

## Why Kafka here — and why not MQTT or RabbitMQ

I now have all three messaging styles in the portfolio, so the "which broker?" question is a demo, not a
paragraph:

| | MQTT *(fleet-telemetry)* | RabbitMQ *(fleet-telemetry)* | **Kafka *(this repo)*** |
|---|---|---|---|
| Role | device edge | backend work queues | **retained event log** |
| Data model | lightweight pub/sub | queues + routing | **partitioned append-only log** |
| Retention | none — live only | until acked | **configurable; events stay** |
| Replay | no | no | **yes — re-read from any offset** |
| Ordering | per-topic, best effort | per-queue | **total order per partition (by key)** |
| Consumption | subscribers | competing consumers | **consumer groups *and* independent replay** |
| Sweet spot | constrained, flaky devices | task distribution, retries, DLQ | **event sourcing, stream processing, analytics** |

MQTT can't be replaced by Kafka (it doesn't speak MQTT, and it's heavier for constrained devices); RabbitMQ
is the better fit for pure work-queue fan-out with per-message acks. Kafka earns its place when you need the
**log itself to be the system of record** — replayable, re-projectable, and stream-processable. That's exactly
what event sourcing + CQRS needs, so that's what this repo demonstrates.

---

## Architecture

```mermaid
flowchart LR
    client["REST client / simulator"] -->|commands| cmd["Order command API"]
    cmd -->|"append (Kafka txn)"| log[("orders.events<br/>event log — source of truth")]

    catalog["Catalog seed"] -->|compacted| products[("products")]

    log --> streams["Kafka Streams topology"]
    products --> streams
    log --> proj["Projection consumer"]
    log --> inv["Inventory consumer"]

    streams --> iq["Interactive queries<br/>summary · revenue/min · product sales"]
    proj --> mysql[("MySQL read model")]
    inv -->|reserved / rejected| invevents[("inventory.events")]
    inv -->|unknown product = poison| dlt[("orders.events.DLT")]

    mysql --> api["Query API + live dashboard"]
    iq --> api
```

**Write side (event sourcing).** Each command (`place / pay / ship / cancel`) is validated against the
current state of an event-sourced `Order` aggregate, and the resulting domain event is appended to
`orders.events` inside a **Kafka transaction**. The log is the source of truth: on startup the service
replays it to rebuild aggregate snapshots, and tails it afterwards. Apply is idempotent by aggregate
version, so a redelivered event is never folded twice.

**Read side (CQRS).** Two read models, each where it fits:

- a **Kafka Streams** topology materialises a current-order view, a **one-minute windowed revenue**
  aggregate, and a **product-sales** view built by **joining order lines against the compacted catalog
  KTable** — all served low-latency via **interactive queries**;
- a **projection consumer** folds the same log into a durable, paginated, SQL-queryable **MySQL** read
  model with an event-history endpoint.

**Reactions.** An inventory consumer reserves stock for each placed order and emits an `inventory.events`
record. An order for an unknown product is *poison* and is routed to a **dead-letter topic**; running out of
stock is a *business outcome* and produces a `REJECTED` event instead — telling the two apart is the point.

---

## Run it in 30 seconds

No keys, no accounts, no hardware:

```bash
docker compose up --build
```

That brings up Kafka (KRaft, no ZooKeeper), Schema Registry, MySQL, the service, and a simulator that
immediately starts placing orders (a small share of them poison). Then open:

- **Live console** — <http://localhost:8080/> (orders, windowed revenue, product sales, dead-letter feed)
- **Swagger UI** — <http://localhost:8080/swagger-ui.html>
- **Schema Registry** — <http://localhost:8081/subjects>
- **Prometheus metrics** — <http://localhost:8080/actuator/prometheus>

### Drive it by hand

```bash
curl -s localhost:8080/api/catalog                       # real product ids + prices

# place an order (write side -> orders.events)
curl -s -XPOST localhost:8080/api/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"cust-42","lines":[{"productId":"SKU-2002","quantity":2,"unitPriceMinor":11900}]}'
# -> {"orderId":"<id>","version":1,"status":"PLACED"}

curl -s -XPOST localhost:8080/api/orders/<id>/payment    # PLACED -> PAID
curl -s localhost:8080/api/orders/<id>                   # durable MySQL read model
curl -s localhost:8080/api/orders/<id>/events            # the order's event history
curl -s localhost:8080/api/streams/orders/<id>           # same view via Streams interactive query
curl -s localhost:8080/api/stats/revenue                 # windowed revenue (Streams)
curl -s localhost:8080/api/stats/products                # product sales (stream–table join)
```

---

## What's inside

- **Event sourcing** — append-only `orders.events`; aggregates rebuilt by replaying the log; optimistic
  concurrency by version.
- **CQRS** — command side vs. two independent read models (Streams + MySQL).
- **Kafka Streams** — windowed aggregation, a `KStream`–`KTable` join with the compacted catalog, and
  materialised stores exposed over REST via interactive queries.
- **Schema Registry + Avro** — a versioned contract on the wire; evolvable (see below).
- **Exactly-once-ish** — idempotent + transactional producer on the write path; `exactly_once_v2` in
  Streams; `read_committed` consumers.
- **Dead-letter topic** — poison events routed via `DeadLetterPublishingRecoverer` with retryable vs.
  non-retryable classification.
- **Modern Kafka** — **KRaft** mode, no ZooKeeper.
- **Operations** — Actuator health, Prometheus metrics, a correlation id on every request and log line,
  RFC 9457 problem responses.

### Schema evolution

Each topic carries a single, evolvable Avro **envelope** (`OrderEvent`) registered under the topic-name
strategy. New event types extend the `OrderEventType` enum and add **nullable, defaulted** fields, which is
**backward compatible** — old consumers keep reading, and the registry rejects an incompatible change at
publish time. I chose one evolvable envelope over per-type subjects (`RecordNameStrategy`) to keep the
Streams serdes simple; the trade-off is noted in the code.

### Exactly-once and the dead-letter path

Appending a command's events is a Kafka transaction, so `read_committed` consumers never see a partial or
rolled-back write, and the idempotent producer makes a retried send a no-op on the partition. The Streams
topology runs `exactly_once_v2`. On the consumer side, processing is made effectively-once with idempotent,
version-guarded projections rather than container transactions — and the read-process-write EOS variant is
called out in the roadmap.

---

## Testing

```bash
./mvnw verify
```

- **Aggregate unit tests** — the decide/apply state machine, no infrastructure.
- **Topology tests** — the full Streams DSL (summary fold, windowed revenue, catalog join) on
  `TopologyTestDriver` with a `mock://` schema registry: in-memory, deterministic, millisecond-fast.
- **End-to-end integration** — **Testcontainers** spins up real Kafka (KRaft), Confluent Schema Registry
  and MySQL, then asserts a placed order reaches both read models and reserves stock, and that an
  unknown-product order lands on the dead-letter topic.

> Local note: on a recent Docker Desktop the docker-java client needs `-Dapi.version=1.43` (e.g. via
> `JAVA_TOOL_OPTIONS`) for Testcontainers. CI is unaffected.

---

## Design decisions

- **One aligned, proven Kafka line.** The whole stack sits on **Confluent Platform 7.9 / Kafka 3.9 (KRaft)**,
  which is exactly the `kafka-clients`/`kafka-streams` version Spring Boot 3.5 manages — no client/broker
  skew. I stay current, but for a reference repo that must clone-and-run for months I pick the proven
  release over a broker that shipped days ago.
- **Event sourcing, honestly.** Kafka is the log; the write model keeps an in-memory snapshot it rebuilds
  from the log on startup. A single instance is the single writer per order; scaling out preserves that by
  **partition affinity** (the consumer group splits partitions, so each order has one owner) — documented in
  `OrderEventStore`, not hand-waved.
- **Two read models on purpose.** Durable, paginated, SQL-queryable order data lives in **MySQL**; ephemeral,
  low-latency aggregates are served straight from **Streams state stores**. Same log, two projections, two
  trade-offs.
- **Poison vs. business outcome.** An unknown product is a data fault → dead-letter; insufficient stock is a
  legitimate result → a `REJECTED` event. Not everything that fails is poison.

---

## Roadmap

- Read-process-write **exactly-once** on the inventory consumer (container-managed Kafka transactions).
- A CI step that checks Avro **schema compatibility** against the registry before merge.
- Wire the [legacy-to-modern-refactor](https://github.com/rafaelinfante/legacy-to-modern-refactor) outbox
  straight onto `orders.events` to make the two repos one pipeline.
- Multi-instance command routing by partition affinity; standby replicas for the Streams stores.
- OpenTelemetry tracing propagated through the log; ksqlDB / CDC sink for analytics.

---

## Tech stack

Java 21 · Spring Boot 3.5 · Spring for Apache Kafka + Kafka Streams · Apache Kafka 3.9 (KRaft) ·
Confluent Schema Registry + Avro · MySQL 8 + Flyway · MapStruct · springdoc-openapi · Micrometer/Prometheus ·
Testcontainers · Docker Compose · GitHub Actions · CodeQL · Dependabot.

## License

[MIT](LICENSE)
