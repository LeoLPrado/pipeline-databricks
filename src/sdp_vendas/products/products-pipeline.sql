-- Creating the bronze products table
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.products_bronze AS
SELECT *,
       current_timestamp() AS processing_time,
       _metadata.file_name AS source_file
FROM STREAM read_files("${source}/products", format => 'JSON');


-- Creating the bronze products products table
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.products_bronze_cleaned
(
    CONSTRAINT valid_operation EXPECT (operation IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_price EXPECT (price > 0) ON VIOLATION DROP ROW
)
AS
SELECT *,
       to_timestamp(`timestamp`) AS timestamp_datetime
FROM STREAM ${catalog}.${bronze_schema}.products_bronze;


-- AUTO CDC
CREATE OR REFRESH STREAMING TABLE ${catalog}.${silver_schema}.scd_t1_products_silver;

CREATE FLOW scd_t1_products_flow AS
AUTO CDC INTO ${catalog}.${silver_schema}.scd_t1_products_silver
FROM STREAM ${catalog}.${bronze_schema}.products_bronze_cleaned
    KEYS (product_id)
    APPLY AS DELETE WHEN operation = 'DELETE'
    SEQUENCE BY timestamp_datetime
    COLUMNS * EXCEPT (timestamp_datetime, timestamp, _rescued_data, operation)
    STORED AS SCD TYPE 1;


-- Gold agg
CREATE OR REPLACE MATERIALIZED VIEW ${catalog}.${gold_schema}.sales_by_product_gold AS
SELECT
  p.product_id,
  p.product_name,
  p.category,
  COUNT(DISTINCT o.order_id)                       AS total_orders,
  SUM(o.quantity)                                  AS units_sold,
  ROUND(SUM(o.total_amount), 2)                    AS revenue
FROM ${catalog}.${silver_schema}.orders_silver          AS o
JOIN ${catalog}.${silver_schema}.scd_t1_products_silver AS p
  ON p.product_id = o.product_id
JOIN (
  SELECT order_id, order_status
  FROM ${catalog}.${silver_schema}.status_silver
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY status_timestamp DESC) = 1
) AS s
  ON s.order_id = o.order_id
WHERE s.order_status <> 'canceled'
GROUP BY p.product_id, p.product_name, p.category;