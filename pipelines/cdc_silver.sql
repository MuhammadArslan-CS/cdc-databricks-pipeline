-- PART 1: Clean order events from Bronze (fix data types, check quality)
CREATE OR REFRESH STREAMING TABLE orders_events_clean (
  CONSTRAINT order_id_present EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT sequence_present EXPECT (sequence_num IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_op EXPECT (op IN ('I', 'U', 'D')) ON VIOLATION FAIL UPDATE
)
AS SELECT
  event_id,
  op,
  sequence_num,
  payload.order_id AS order_id,
  payload.customer_id AS customer_id,
  payload.order_status AS order_status,
  CAST(payload.order_purchase_timestamp AS TIMESTAMP) AS order_purchase_timestamp,
  CAST(payload.order_approved_at AS TIMESTAMP) AS order_approved_at,
  CAST(payload.order_delivered_carrier_date AS TIMESTAMP) AS order_delivered_carrier_date,
  CAST(payload.order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
  CAST(payload.order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
  payload.sales_channel AS sales_channel
FROM STREAM(cdc_project.bronze.orders_raw);

-- PART 2: Quarantine table (keeps the bad rows so we can look at them)
CREATE OR REFRESH STREAMING TABLE orders_quarantine
AS SELECT
  event_id,
  op,
  sequence_num,
  to_json(payload) AS payload_json,
  CASE WHEN payload.order_id IS NULL THEN 'order_id missing' ELSE 'sequence_num missing' END AS reason,
  _source_file,
  current_timestamp() AS quarantined_at
FROM STREAM(cdc_project.bronze.orders_raw)
WHERE payload.order_id IS NULL OR sequence_num IS NULL;

-- PART 3: The final Silver orders table (applies inserts, updates, deletes)
CREATE OR REFRESH STREAMING TABLE orders
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE FLOW orders_cdc AS AUTO CDC INTO orders
FROM STREAM(orders_events_clean)
KEYS (order_id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (event_id, op, sequence_num)
STORED AS SCD TYPE 1;




-- ===== ORDER ITEMS (SCD Type 1) =====
CREATE OR REFRESH STREAMING TABLE order_items_events_clean (
  CONSTRAINT order_id_present EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT item_id_present EXPECT (order_item_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT price_not_negative EXPECT (price >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_op EXPECT (op IN ('I', 'U', 'D')) ON VIOLATION FAIL UPDATE
)
AS SELECT
  event_id,
  op,
  sequence_num,
  payload.order_id AS order_id,
  payload.order_item_id AS order_item_id,
  payload.product_id AS product_id,
  payload.seller_id AS seller_id,
  CAST(payload.shipping_limit_date AS TIMESTAMP) AS shipping_limit_date,
  payload.price AS price,
  payload.freight_value AS freight_value
FROM STREAM(cdc_project.bronze.order_items_raw);

CREATE OR REFRESH STREAMING TABLE order_items_quarantine
AS SELECT
  event_id,
  op,
  sequence_num,
  to_json(payload) AS payload_json,
  CASE
    WHEN payload.order_id IS NULL THEN 'order_id missing'
    WHEN payload.order_item_id IS NULL THEN 'order_item_id missing'
    ELSE 'negative price'
  END AS reason,
  _source_file,
  current_timestamp() AS quarantined_at
FROM STREAM(cdc_project.bronze.order_items_raw)
WHERE payload.order_id IS NULL OR payload.order_item_id IS NULL OR payload.price < 0;

CREATE OR REFRESH STREAMING TABLE order_items
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE FLOW order_items_cdc AS AUTO CDC INTO order_items
FROM STREAM(order_items_events_clean)
KEYS (order_id, order_item_id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (event_id, op, sequence_num)
STORED AS SCD TYPE 1;

-- ===== PRODUCTS (SCD Type 1) =====
CREATE OR REFRESH STREAMING TABLE products_events_clean (
  CONSTRAINT product_id_present EXPECT (product_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_op EXPECT (op IN ('I', 'U', 'D')) ON VIOLATION FAIL UPDATE
)
AS SELECT
  event_id,
  op,
  sequence_num,
  payload.product_id AS product_id,
  payload.product_category_name AS product_category_name,
  payload.product_name_lenght AS product_name_length,
  payload.product_description_lenght AS product_description_length,
  payload.product_photos_qty AS product_photos_qty,
  payload.product_weight_g AS product_weight_g,
  payload.product_length_cm AS product_length_cm,
  payload.product_height_cm AS product_height_cm,
  payload.product_width_cm AS product_width_cm
FROM STREAM(cdc_project.bronze.products_raw);

CREATE OR REFRESH STREAMING TABLE products
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE FLOW products_cdc AS AUTO CDC INTO products
FROM STREAM(products_events_clean)
KEYS (product_id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (event_id, op, sequence_num)
STORED AS SCD TYPE 1;

-- ===== CUSTOMERS (SCD Type 2: keeps history) =====
CREATE OR REFRESH STREAMING TABLE customers_events_clean (
  CONSTRAINT customer_id_present EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_op EXPECT (op IN ('I', 'U', 'D')) ON VIOLATION FAIL UPDATE
)
AS SELECT
  event_id,
  op,
  sequence_num,
  payload.customer_id AS customer_id,
  payload.customer_unique_id AS customer_unique_id,
  payload.customer_zip_code_prefix AS customer_zip_code_prefix,
  payload.customer_city AS customer_city,
  payload.customer_state AS customer_state
FROM STREAM(cdc_project.bronze.customers_raw);

CREATE OR REFRESH STREAMING TABLE customers
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE FLOW customers_cdc AS AUTO CDC INTO customers
FROM STREAM(customers_events_clean)
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (event_id, op, sequence_num)
STORED AS SCD TYPE 2;

-- ===== GOLD: daily sales =====
CREATE OR REFRESH MATERIALIZED VIEW cdc_project.gold.daily_sales
AS SELECT
  CAST(o.order_purchase_timestamp AS DATE) AS order_date,
  COUNT(DISTINCT o.order_id) AS orders,
  COUNT(*) AS items_sold,
  ROUND(SUM(i.price), 2) AS revenue,
  ROUND(SUM(i.freight_value), 2) AS freight
FROM orders o
JOIN order_items i ON o.order_id = i.order_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY CAST(o.order_purchase_timestamp AS DATE);

-- ===== GOLD: order funnel (how many orders reached each stage) =====
CREATE OR REFRESH MATERIALIZED VIEW cdc_project.gold.order_funnel
AS
SELECT 1 AS stage_no, 'created' AS stage, COUNT(*) AS orders FROM orders
UNION ALL SELECT 2, 'approved', COUNT(order_approved_at) FROM orders
UNION ALL SELECT 3, 'shipped', COUNT(order_delivered_carrier_date) FROM orders
UNION ALL SELECT 4, 'delivered', COUNT(order_delivered_customer_date) FROM orders;

-- ===== GOLD: orders by current status =====
CREATE OR REFRESH MATERIALIZED VIEW cdc_project.gold.order_status_counts
AS SELECT order_status, COUNT(*) AS orders
FROM orders
GROUP BY order_status;

-- ===== GOLD: delivery SLA (speed and on-time rate by month) =====
CREATE OR REFRESH MATERIALIZED VIEW cdc_project.gold.delivery_sla
AS SELECT
  date_trunc('month', order_purchase_timestamp) AS order_month,
  COUNT(*) AS delivered_orders,
  ROUND(AVG(datediff(order_delivered_customer_date, order_purchase_timestamp)), 1) AS avg_delivery_days,
  ROUND(100.0 * AVG(CASE WHEN CAST(order_delivered_customer_date AS DATE) <= CAST(order_estimated_delivery_date AS DATE)
                         THEN 1 ELSE 0 END), 1) AS on_time_pct
FROM orders
WHERE order_status = 'delivered' AND order_delivered_customer_date IS NOT NULL
GROUP BY date_trunc('month', order_purchase_timestamp);
