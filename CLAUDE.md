# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Node.js + Kafka proof-of-concept demonstrating the **Saga choreography pattern** for distributed e-commerce order processing. Four microservices communicate exclusively through Kafka topics — there are no REST APIs or shared databases. Kafka Connect sinks all topic events into Postgres.

## Running the Project

**Prerequisites:** Docker must be running.

```bash
# 1. Start Kafka + Postgres + Kafka Connect + kafka-ui
npm run kafka:up

# 2. Wait ~2-3 minutes for Kafka Connect to download the JDBC plugin on first start,
#    then register the 7 sink connectors (script retries until Connect is ready)
npm run register:connectors

# 3. Create topics and run all four services
npm run start

# 4. Stop everything and remove volumes
npm run kafka:down
```

Individual services can be run separately after topics exist:
```bash
npm run start:order
npm run start:inventory
npm run start:payment
npm run start:notification
```

Dashboards:
- Kafka UI (topics, messages, connector status): http://localhost:8080
- Kafka Connect REST API: http://localhost:8083/connectors
- Postgres: `localhost:5432`, database `ecommerce`, user/password `postgres`

The `KAFKA_BROKER` environment variable overrides the default `localhost:9092`.

## Architecture

### Saga Flow (choreography, not orchestration)

```
OrderService  ──order.created──►  InventoryService
                                       │
                          ┌────────────┴─────────────┐
                          ▼                           ▼
                inventory.reserved         inventory.insufficient
                          │                           │
                          ▼                           ▼
                    PaymentService             OrderService (FAILED)
                          │                           │
                  ┌───────┴────────┐                  ▼
                  ▼                ▼           order.failed ──► NotificationService
          payment.processed   payment.failed
                  │                │
                  ▼                ▼
            OrderService     OrderService
            (COMPLETED)        (FAILED)
                  │                │
          order.completed    order.failed
                  │                │
                  └───────┬────────┘
                          ▼
                 NotificationService
```

### Services

| Service | Consumes | Produces |
|---|---|---|
| **order-service** | `inventory.insufficient`, `payment.processed`, `payment.failed` | `order.created`, `order.completed`, `order.failed` |
| **inventory-service** | `order.created` | `inventory.reserved`, `inventory.insufficient` |
| **payment-service** | `inventory.reserved` | `payment.processed`, `payment.failed` |
| **notification-service** | `order.completed`, `order.failed` | _(none — console output only)_ |

### Shared modules

- **[shared/kafka.js](shared/kafka.js)** — single KafkaJS client instance, reads `KAFKA_BROKER` env var
- **[shared/topics.js](shared/topics.js)** — canonical topic name constants used by all services
- **[shared/schema.js](shared/schema.js)** — builds Kafka Connect JSON schema envelopes (`{schema, payload}`) for each topic; required by JDBC Sink to infer column types. The `items[]` array is serialized to a JSON string because JDBC Sink cannot handle nested arrays.
- **[shared/message.js](shared/message.js)** — `parsePayload(message)` unwraps the schema envelope for consumers; also reconstructs `items[]` from its serialized form.

### Kafka Connect → Postgres

Seven JDBC Sink connectors (one per topic) write events to Postgres tables. Connector configs live in [setup/connectors/](setup/connectors/). Each connector uses:
- `insert.mode=upsert` with `pk.mode=record_value` and `pk.fields=order_id`
- `ReplaceField` SMT to rename camelCase schema fields to snake_case column names
- `JsonConverter` with `schemas.enable=true`; tables are pre-created by [setup/init-db.sql](setup/init-db.sql)

| Topic | Postgres table |
|---|---|
| `order.created` | `order_created` |
| `order.completed` | `order_completed` |
| `order.failed` | `order_failed` |
| `inventory.reserved` | `inventory_reserved` |
| `inventory.insufficient` | `inventory_insufficient` |
| `payment.processed` | `payment_processed` |
| `payment.failed` | `payment_failed` |

### State

All service state is in-memory (no database). Order-service holds a `Map` of orders seeded from [services/order-service/data.js](services/order-service/data.js). Inventory stock is a plain object in [services/inventory-service/data.js](services/inventory-service/data.js). State resets on every restart. Postgres is the durable record of all events.

### Built-in failure scenarios (seed data)

- **ORDER-003 / CUST-003** → inventory fails (`PROD-004` stock is 0)
- **ORDER-004 / CUST-004** → payment declined (`DECLINED_CUSTOMERS` set in payment-service)

### Startup sequencing

Order-service waits 3 seconds after connecting before publishing seed orders, giving other services time to subscribe. Orders are staggered 800 ms apart to keep logs readable.
