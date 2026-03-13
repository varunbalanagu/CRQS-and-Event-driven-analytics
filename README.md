# CQRS and Event-Driven E-Commerce Analytics

This project implements a high-performance backend analytics platform using:

- CQRS (separate write and read models)
- Event-Driven Architecture with RabbitMQ
- Transactional Outbox pattern for reliable event publishing
- Materialized read models for fast analytics queries

## Tech Stack

- Node.js (command, consumer, and query services)
- PostgreSQL (write and read databases)
- RabbitMQ (message broker)
- Docker + Docker Compose (one-command startup)

## Architecture

### Services

- `command-service` (`:8080`)
  - Handles write operations (`POST /api/products`, `POST /api/orders`, `PUT /api/products/:productId/price`)
  - Persists domain data in write DB
  - Writes events to `outbox` in the same DB transaction
  - Polls and publishes unpublished outbox events to RabbitMQ

- `consumer-service` (`:8082`)
  - Subscribes to `order-events` and `product-events`
  - Applies idempotent event processing (via `processed_events`)
  - Updates denormalized analytics projections in read DB

- `query-service` (`:8081`)
  - Serves read-only analytics from read models
  - Exposes sync lag via `/api/analytics/sync-status`

- `db`
  - Primary write model PostgreSQL instance

- `read-db`
  - Read model PostgreSQL instance for materialized views

- `broker`
  - RabbitMQ for asynchronous event transport

## Data Flow

1. Client sends command to `command-service`.
2. Service validates input and performs transactional writes in write DB.
3. The same transaction inserts event payload into `outbox`.
4. Outbox publisher sends events to RabbitMQ and marks rows as published.
5. `consumer-service` consumes events and updates read-model tables.
6. `query-service` returns fast, pre-aggregated analytics results.

## Database Schemas

### Write model tables (`db`)

- `products` (`id`, `name`, `category`, `price`, `stock`, timestamps)
- `orders` (`id`, `customer_id`, `total`, `status`, `created_at`)
- `order_items` (`id`, `order_id`, `product_id`, `quantity`, `price`)
- `outbox` (`id`, `topic`, `payload`, `created_at`, `published_at`)

### Read model tables (`read-db`)

- `product_sales_view` (`product_id`, `total_quantity_sold`, `total_revenue`, `order_count`)
- `category_metrics_view` (`category_name`, `total_revenue`, `total_orders`)
- `customer_ltv_view` (`customer_id`, `total_spent`, `order_count`, `last_order_date`)
- `hourly_sales_view` (`hour_timestamp`, `total_orders`, `total_revenue`)
- `processed_events` (idempotency store)
- `projection_state` (sync watermark)

## API Reference

### Command Service (`http://localhost:8080`)

- `GET /health`
- `POST /api/products`

```json
{
  "name": "Keyboard",
  "category": "electronics",
  "price": 49.99,
  "stock": 200
}
```

Response:

```json
{
  "productId": 1
}
```

- `POST /api/orders`

```json
{
  "customerId": 101,
  "items": [
    {
      "productId": 1,
      "quantity": 2,
      "price": 49.99
    }
  ]
}
```

Response:

```json
{
  "orderId": 1
}
```

- `PUT /api/products/{productId}/price`

### Query Service (`http://localhost:8081`)

- `GET /health`
- `GET /api/analytics/products/{productId}/sales`
- `GET /api/analytics/categories/{category}/revenue`
- `GET /api/analytics/customers/{customerId}/lifetime-value`
- `GET /api/analytics/sync-status`

Example sync status response:

```json
{
  "lastProcessedEventTimestamp": "2026-03-13T11:00:00.000Z",
  "lagSeconds": 2
}
```

## Local Setup

### Prerequisites

- Docker Desktop (or Docker Engine + Compose)

### Start all services

```bash
docker compose up --build
```

All containers include health checks. The system is expected to be healthy within 3 minutes.

### Stop services

```bash
docker compose down -v
```

## Quick Verification

Use PowerShell examples:

```powershell
# Create product
$prod = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/products" -ContentType "application/json" -Body '{"name":"Laptop","category":"electronics","price":1200,"stock":10}'

# Create order
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/orders" -ContentType "application/json" -Body ("{`"customerId`":1,`"items`": [{`"productId`":$($prod.productId),`"quantity`":1,`"price`":1200}]}")

# Wait for async projection update
Start-Sleep -Seconds 5

# Query product analytics
Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/products/$($prod.productId)/sales"

# Query sync lag
Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/sync-status"
```

## Reliability and Consistency Notes

- Outbox pattern protects against dual-write failures.
- Consumer idempotency ensures safe at-least-once processing.
- Read models are eventually consistent with write models.
- `/api/analytics/sync-status` exposes consistency lag.

## Required Artifacts Included

- `docker-compose.yml`
- `.env.example`
- `submission.json`
- `README.md`
- `command-service/Dockerfile`
- `consumer-service/Dockerfile`
- `query-service/Dockerfile`
- Source code and SQL schema initialization scripts
- `tests/` folder with a smoke validation script
