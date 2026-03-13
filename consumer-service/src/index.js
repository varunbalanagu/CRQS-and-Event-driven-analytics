import express from "express";
import dotenv from "dotenv";
import amqp from "amqplib";
import pg from "pg";

dotenv.config();

const app = express();
const PORT = Number(process.env.CONSUMER_SERVICE_PORT || 8082);

const BROKER_URL = process.env.BROKER_URL || "amqp://guest:guest@broker:5672/";
const READ_DATABASE_URL = process.env.READ_DATABASE_URL || "postgresql://user:password@read-db:5432/read_db";

const { Pool } = pg;
const readPool = new Pool({ connectionString: READ_DATABASE_URL });

let brokerConnected = false;
let isConsuming = false;

function getEventTimestamp(payload) {
  if (!payload?.timestamp) {
    return null;
  }
  const date = new Date(payload.timestamp);
  return Number.isNaN(date.getTime()) ? null : date;
}

async function markProjectionProgress(client, payload) {
  const eventTimestamp = getEventTimestamp(payload);
  if (!eventTimestamp) {
    return;
  }

  await client.query(
    `UPDATE projection_state
     SET last_processed_event_timestamp = GREATEST(
       COALESCE(last_processed_event_timestamp, TO_TIMESTAMP(0)),
       $1::timestamp
     )
     WHERE id = 1`,
    [eventTimestamp.toISOString()]
  );
}

async function processOrderCreated(client, event) {
  const items = Array.isArray(event.items) ? event.items : [];

  const productAggregates = new Map();
  const categoryRevenue = new Map();

  for (const item of items) {
    const revenue = Number(item.lineRevenue ?? Number(item.price || 0) * Number(item.quantity || 0));

    const productKey = Number(item.productId);
    const existingProduct = productAggregates.get(productKey) || { quantity: 0, revenue: 0 };
    existingProduct.quantity += Number(item.quantity || 0);
    existingProduct.revenue += revenue;
    productAggregates.set(productKey, existingProduct);

    const categoryKey = item.category || "uncategorized";
    const existingCategoryRevenue = categoryRevenue.get(categoryKey) || 0;
    categoryRevenue.set(categoryKey, existingCategoryRevenue + revenue);
  }

  for (const [productId, aggregate] of productAggregates.entries()) {
    await client.query(
      `INSERT INTO product_sales_view (product_id, total_quantity_sold, total_revenue, order_count)
       VALUES ($1, $2, $3, 1)
       ON CONFLICT (product_id)
       DO UPDATE SET
         total_quantity_sold = product_sales_view.total_quantity_sold + EXCLUDED.total_quantity_sold,
         total_revenue = product_sales_view.total_revenue + EXCLUDED.total_revenue,
         order_count = product_sales_view.order_count + 1`,
      [productId, aggregate.quantity, aggregate.revenue]
    );
  }

  for (const [categoryName, revenue] of categoryRevenue.entries()) {
    await client.query(
      `INSERT INTO category_metrics_view (category_name, total_revenue, total_orders)
       VALUES ($1, $2, 1)
       ON CONFLICT (category_name)
       DO UPDATE SET
         total_revenue = category_metrics_view.total_revenue + EXCLUDED.total_revenue,
         total_orders = category_metrics_view.total_orders + 1`,
      [categoryName, revenue]
    );
  }

  await client.query(
    `INSERT INTO customer_ltv_view (customer_id, total_spent, order_count, last_order_date)
     VALUES ($1, $2, 1, $3)
     ON CONFLICT (customer_id)
     DO UPDATE SET
       total_spent = customer_ltv_view.total_spent + EXCLUDED.total_spent,
       order_count = customer_ltv_view.order_count + 1,
       last_order_date = GREATEST(customer_ltv_view.last_order_date, EXCLUDED.last_order_date)`,
    [event.customerId, Number(event.total || 0), event.timestamp]
  );

  await client.query(
    `INSERT INTO hourly_sales_view (hour_timestamp, total_orders, total_revenue)
     VALUES (DATE_TRUNC('hour', $1::timestamp), 1, $2)
     ON CONFLICT (hour_timestamp)
     DO UPDATE SET
       total_orders = hourly_sales_view.total_orders + 1,
       total_revenue = hourly_sales_view.total_revenue + EXCLUDED.total_revenue`,
    [event.timestamp, Number(event.total || 0)]
  );
}

async function processEvent(payload) {
  const eventId = payload?.eventId;
  if (!eventId) {
    throw new Error("Event payload missing eventId");
  }

  const client = await readPool.connect();
  try {
    await client.query("BEGIN");

    const idempotencyCheck = await client.query(
      `INSERT INTO processed_events (event_id)
       VALUES ($1)
       ON CONFLICT (event_id) DO NOTHING
       RETURNING event_id`,
      [eventId]
    );

    if (idempotencyCheck.rowCount === 0) {
      await markProjectionProgress(client, payload);
      await client.query("COMMIT");
      return;
    }

    switch (payload.eventType) {
      case "OrderCreated":
        await processOrderCreated(client, payload);
        break;
      case "ProductCreated":
        await client.query(
          `INSERT INTO product_sales_view (product_id, total_quantity_sold, total_revenue, order_count)
           VALUES ($1, 0, 0, 0)
           ON CONFLICT (product_id) DO NOTHING`,
          [payload.productId]
        );
        await client.query(
          `INSERT INTO category_metrics_view (category_name, total_revenue, total_orders)
           VALUES ($1, 0, 0)
           ON CONFLICT (category_name) DO NOTHING`,
          [payload.category || "uncategorized"]
        );
        break;
      case "PriceChanged":
        break;
      default:
        break;
    }

    await markProjectionProgress(client, payload);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

async function startConsumer() {
  const connection = await amqp.connect(BROKER_URL);
  connection.on("error", () => {
    brokerConnected = false;
    isConsuming = false;
  });
  connection.on("close", () => {
    brokerConnected = false;
    isConsuming = false;
    setTimeout(() => {
      startConsumer().catch(() => {
        // Retry loop handled by timeout recursion.
      });
    }, 2000);
  });

  const channel = await connection.createChannel();
  await channel.assertQueue("order-events", { durable: true });
  await channel.assertQueue("product-events", { durable: true });

  brokerConnected = true;
  isConsuming = true;

  const onMessage = async (message) => {
    if (!message) {
      return;
    }

    try {
      const payload = JSON.parse(message.content.toString("utf-8"));
      await processEvent(payload);
      channel.ack(message);
    } catch (error) {
      // Non-recoverable payload errors are acknowledged to avoid queue blocking.
      channel.ack(message);
    }
  };

  await channel.consume("order-events", onMessage);
  await channel.consume("product-events", onMessage);
}

app.get("/health", async (_req, res) => {
  try {
    await readPool.query("SELECT 1");
    res.status(200).json({ status: "ok", brokerConnected, isConsuming });
  } catch (error) {
    res.status(500).json({ status: "error" });
  }
});

app.listen(PORT, async () => {
  try {
    await startConsumer();
  } catch (error) {
    setTimeout(() => {
      startConsumer().catch(() => {
        // Retry loop is intentional for broker startup race conditions.
      });
    }, 2000);
  }

  // eslint-disable-next-line no-console
  console.log(`Consumer service listening on ${PORT}`);
});
