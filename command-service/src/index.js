import express from "express";
import dotenv from "dotenv";
import amqp from "amqplib";
import pg from "pg";
import { v4 as uuidv4 } from "uuid";

dotenv.config();

const app = express();
app.use(express.json());

const PORT = Number(process.env.COMMAND_SERVICE_PORT || 8080);
const DATABASE_URL = process.env.DATABASE_URL || "postgresql://user:password@db:5432/write_db";
const BROKER_URL = process.env.BROKER_URL || "amqp://guest:guest@broker:5672/";
const OUTBOX_POLL_MS = Number(process.env.OUTBOX_POLL_MS || 2000);
const OUTBOX_BATCH_SIZE = Number(process.env.OUTBOX_BATCH_SIZE || 50);

const { Pool } = pg;
const pool = new Pool({ connectionString: DATABASE_URL });

let brokerChannel = null;
let brokerConnected = false;

async function connectBroker() {
  try {
    const connection = await amqp.connect(BROKER_URL);
    connection.on("error", () => {
      brokerConnected = false;
    });
    connection.on("close", () => {
      brokerConnected = false;
      setTimeout(connectBroker, 2000);
    });

    brokerChannel = await connection.createChannel();
    await brokerChannel.assertQueue("order-events", { durable: true });
    await brokerChannel.assertQueue("product-events", { durable: true });
    brokerConnected = true;
  } catch (error) {
    brokerConnected = false;
    setTimeout(connectBroker, 2000);
  }
}

async function publishOutboxBatch() {
  if (!brokerConnected || !brokerChannel) {
    return;
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const selectResult = await client.query(
      `SELECT id, topic, payload
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY created_at ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [OUTBOX_BATCH_SIZE]
    );

    for (const row of selectResult.rows) {
      const payloadBuffer = Buffer.from(JSON.stringify(row.payload));
      brokerChannel.sendToQueue(row.topic, payloadBuffer, {
        persistent: true,
        messageId: String(row.id),
        contentType: "application/json"
      });

      await client.query("UPDATE outbox SET published_at = NOW() WHERE id = $1", [row.id]);
    }

    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
  } finally {
    client.release();
  }
}

setInterval(() => {
  publishOutboxBatch().catch(() => {
    // Retrying on next tick is enough for this project.
  });
}, OUTBOX_POLL_MS);

function normalizeNumber(value) {
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function normalizeInteger(value) {
  const num = Number(value);
  return Number.isInteger(num) ? num : null;
}

app.get("/health", async (_req, res) => {
  try {
    await pool.query("SELECT 1");
    res.status(200).json({ status: "ok", brokerConnected });
  } catch (error) {
    res.status(500).json({ status: "error" });
  }
});

app.post("/api/products", async (req, res) => {
  const { name, category, price, stock } = req.body || {};
  const normalizedPrice = normalizeNumber(price);
  const normalizedStock = normalizeInteger(stock);

  if (!name || !category || normalizedPrice === null || normalizedPrice < 0 || normalizedStock === null || normalizedStock < 0) {
    return res.status(400).json({ error: "Invalid product payload" });
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const productResult = await client.query(
      `INSERT INTO products (name, category, price, stock)
       VALUES ($1, $2, $3, $4)
       RETURNING id`,
      [name, category, normalizedPrice, normalizedStock]
    );

    const productId = productResult.rows[0].id;
    const eventId = uuidv4();
    const eventPayload = {
      eventId,
      eventType: "ProductCreated",
      productId,
      name,
      category,
      price: normalizedPrice,
      stock: normalizedStock,
      timestamp: new Date().toISOString()
    };

    await client.query(
      `INSERT INTO outbox (id, topic, payload)
       VALUES ($1, $2, $3::jsonb)`,
      [eventId, "product-events", JSON.stringify(eventPayload)]
    );

    await client.query("COMMIT");
    return res.status(201).json({ productId });
  } catch (error) {
    await client.query("ROLLBACK");
    return res.status(500).json({ error: "Failed to create product" });
  } finally {
    client.release();
  }
});

app.put("/api/products/:productId/price", async (req, res) => {
  const productId = Number(req.params.productId);
  const { price } = req.body || {};

  if (!Number.isInteger(productId) || productId <= 0 || normalizeNumber(price) === null || Number(price) < 0) {
    return res.status(400).json({ error: "Invalid price update payload" });
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const updateResult = await client.query(
      `UPDATE products
       SET price = $1, updated_at = NOW()
       WHERE id = $2
       RETURNING id, category`,
      [price, productId]
    );

    if (updateResult.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Product not found" });
    }

    const eventId = uuidv4();
    const eventPayload = {
      eventId,
      eventType: "PriceChanged",
      productId,
      newPrice: Number(price),
      category: updateResult.rows[0].category,
      timestamp: new Date().toISOString()
    };

    await client.query(
      `INSERT INTO outbox (id, topic, payload)
       VALUES ($1, $2, $3::jsonb)`,
      [eventId, "product-events", JSON.stringify(eventPayload)]
    );

    await client.query("COMMIT");
    return res.status(200).json({ productId, newPrice: Number(price) });
  } catch (error) {
    await client.query("ROLLBACK");
    return res.status(500).json({ error: "Failed to update price" });
  } finally {
    client.release();
  }
});

app.post("/api/orders", async (req, res) => {
  const { customerId, items } = req.body || {};
  const normalizedCustomerId = normalizeInteger(customerId);

  if (normalizedCustomerId === null || normalizedCustomerId <= 0 || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: "Invalid order payload" });
  }

  const normalizedItems = items.map((item) => ({
    productId: normalizeInteger(item?.productId),
    quantity: normalizeInteger(item?.quantity),
    price: normalizeNumber(item?.price)
  }));

  for (const item of normalizedItems) {
    const productIdValid = item.productId !== null && item.productId > 0;
    const quantityValid = item.quantity !== null && item.quantity > 0;
    const priceValid = item.price !== null && item.price >= 0;

    if (!productIdValid || !quantityValid || !priceValid) {
      return res.status(400).json({ error: "Invalid order items" });
    }
  }

  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const productIds = [...new Set(normalizedItems.map((item) => item.productId))];
    const productRows = await client.query(
      `SELECT id, name, category, price, stock
       FROM products
       WHERE id = ANY($1::bigint[])
       FOR UPDATE`,
      [productIds]
    );

    if (productRows.rowCount !== productIds.length) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "One or more products do not exist" });
    }

    const productMap = new Map(productRows.rows.map((row) => [Number(row.id), row]));

    let orderTotal = 0;
    for (const item of normalizedItems) {
      const product = productMap.get(item.productId);
      if (!product) {
        await client.query("ROLLBACK");
        return res.status(404).json({ error: `Product ${item.productId} not found` });
      }
      if (Number(product.stock) < item.quantity) {
        await client.query("ROLLBACK");
        return res.status(409).json({ error: `Insufficient stock for product ${item.productId}` });
      }
      orderTotal += Number(item.price) * item.quantity;
    }

    const orderResult = await client.query(
      `INSERT INTO orders (customer_id, total, status)
       VALUES ($1, $2, 'CREATED')
       RETURNING id, created_at`,
      [normalizedCustomerId, orderTotal]
    );

    const orderId = Number(orderResult.rows[0].id);
    const createdAtIso = new Date(orderResult.rows[0].created_at).toISOString();

    for (const item of normalizedItems) {
      await client.query(
        `INSERT INTO order_items (order_id, product_id, quantity, price)
         VALUES ($1, $2, $3, $4)`,
        [orderId, item.productId, item.quantity, item.price]
      );

      await client.query(
        `UPDATE products
         SET stock = stock - $1, updated_at = NOW()
         WHERE id = $2`,
        [item.quantity, item.productId]
      );
    }

    const eventId = uuidv4();
    const eventPayload = {
      eventId,
      eventType: "OrderCreated",
      orderId,
      customerId: normalizedCustomerId,
      items: normalizedItems.map((item) => {
        const product = productMap.get(item.productId);
        return {
          productId: item.productId,
          productName: product.name,
          category: product.category,
          quantity: item.quantity,
          price: Number(item.price),
          lineRevenue: Number(item.price) * item.quantity
        };
      }),
      total: Number(orderTotal.toFixed(2)),
      timestamp: createdAtIso
    };

    await client.query(
      `INSERT INTO outbox (id, topic, payload)
       VALUES ($1, $2, $3::jsonb)`,
      [eventId, "order-events", JSON.stringify(eventPayload)]
    );

    await client.query("COMMIT");
    return res.status(201).json({ orderId });
  } catch (error) {
    await client.query("ROLLBACK");
    return res.status(500).json({ error: "Failed to create order" });
  } finally {
    client.release();
  }
});

app.listen(PORT, async () => {
  await connectBroker();
  // eslint-disable-next-line no-console
  console.log(`Command service listening on ${PORT}`);
});
