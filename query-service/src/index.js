import express from "express";
import dotenv from "dotenv";
import pg from "pg";

dotenv.config();

const app = express();
const PORT = Number(process.env.QUERY_SERVICE_PORT || 8081);
const READ_DATABASE_URL = process.env.READ_DATABASE_URL || "postgresql://user:password@read-db:5432/read_db";

const { Pool } = pg;
const pool = new Pool({ connectionString: READ_DATABASE_URL });

app.get("/health", async (_req, res) => {
  try {
    await pool.query("SELECT 1");
    res.status(200).json({ status: "ok" });
  } catch (error) {
    res.status(500).json({ status: "error" });
  }
});

app.get("/api/analytics/products/:productId/sales", async (req, res) => {
  const productId = Number(req.params.productId);
  if (!Number.isInteger(productId) || productId <= 0) {
    return res.status(400).json({ error: "Invalid productId" });
  }

  try {
    const result = await pool.query(
      `SELECT product_id, total_quantity_sold, total_revenue, order_count
       FROM product_sales_view
       WHERE product_id = $1`,
      [productId]
    );

    if (result.rowCount === 0) {
      return res.status(200).json({
        productId,
        totalQuantitySold: 0,
        totalRevenue: 0,
        orderCount: 0
      });
    }

    const row = result.rows[0];
    return res.status(200).json({
      productId: Number(row.product_id),
      totalQuantitySold: Number(row.total_quantity_sold),
      totalRevenue: Number(row.total_revenue),
      orderCount: Number(row.order_count)
    });
  } catch (error) {
    return res.status(500).json({ error: "Failed to fetch product sales" });
  }
});

app.get("/api/analytics/categories/:category/revenue", async (req, res) => {
  const { category } = req.params;
  if (!category) {
    return res.status(400).json({ error: "Invalid category" });
  }

  try {
    const result = await pool.query(
      `SELECT category_name, total_revenue, total_orders
       FROM category_metrics_view
       WHERE category_name = $1`,
      [category]
    );

    if (result.rowCount === 0) {
      return res.status(200).json({
        category,
        totalRevenue: 0,
        totalOrders: 0
      });
    }

    const row = result.rows[0];
    return res.status(200).json({
      category: row.category_name,
      totalRevenue: Number(row.total_revenue),
      totalOrders: Number(row.total_orders)
    });
  } catch (error) {
    return res.status(500).json({ error: "Failed to fetch category revenue" });
  }
});

app.get("/api/analytics/customers/:customerId/lifetime-value", async (req, res) => {
  const customerId = Number(req.params.customerId);
  if (!Number.isInteger(customerId) || customerId <= 0) {
    return res.status(400).json({ error: "Invalid customerId" });
  }

  try {
    const result = await pool.query(
      `SELECT customer_id, total_spent, order_count, last_order_date
       FROM customer_ltv_view
       WHERE customer_id = $1`,
      [customerId]
    );

    if (result.rowCount === 0) {
      return res.status(200).json({
        customerId,
        totalSpent: 0,
        orderCount: 0,
        lastOrderDate: null
      });
    }

    const row = result.rows[0];
    return res.status(200).json({
      customerId: Number(row.customer_id),
      totalSpent: Number(row.total_spent),
      orderCount: Number(row.order_count),
      lastOrderDate: row.last_order_date ? new Date(row.last_order_date).toISOString() : null
    });
  } catch (error) {
    return res.status(500).json({ error: "Failed to fetch customer lifetime value" });
  }
});

app.get("/api/analytics/sync-status", async (_req, res) => {
  try {
    const result = await pool.query(
      `SELECT last_processed_event_timestamp
       FROM projection_state
       WHERE id = 1`
    );

    const timestamp = result.rows[0]?.last_processed_event_timestamp || null;

    if (!timestamp) {
      return res.status(200).json({
        lastProcessedEventTimestamp: null,
        lagSeconds: null
      });
    }

    const lagSeconds = Math.max(0, Math.floor((Date.now() - new Date(timestamp).getTime()) / 1000));

    return res.status(200).json({
      lastProcessedEventTimestamp: new Date(timestamp).toISOString(),
      lagSeconds
    });
  } catch (error) {
    return res.status(500).json({ error: "Failed to fetch sync status" });
  }
});

app.listen(PORT, () => {
  // eslint-disable-next-line no-console
  console.log(`Query service listening on ${PORT}`);
});
