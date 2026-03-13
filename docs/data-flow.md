# Data Flow Diagram

```mermaid
flowchart LR
  C[Client] -->|POST /api/products, /api/orders| CMD[Command Service]
  CMD -->|Transactional write| WDB[(Write DB)]
  CMD -->|Insert event| OUTBOX[(Outbox Table)]
  CMD -->|Poll + publish| RQ[(RabbitMQ)]
  RQ -->|OrderCreated, ProductCreated| CONS[Consumer Service]
  CONS -->|Idempotent projection updates| RDB[(Read DB)]
  C -->|GET analytics| QRY[Query Service]
  QRY -->|Read materialized views| RDB
```
