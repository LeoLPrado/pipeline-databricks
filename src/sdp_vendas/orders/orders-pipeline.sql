-- Creating the bronze streaming table from the raw json files in the source volume
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.orders_bronze AS
SELECT *,
        current_timestamp() AS processing_time,
        _metadata.file_name AS source_file
FROM STREAM read_files("${source}/orders",            -- Incremental ingestion with checkpoints using Auto Loader
                        format => 'JSON');


-- Creating the silver streaming table from the table that we've just built
CREATE OR REFRESH STREAMING TABLE ${catalog}.${silver_schema}.orders_silver
 (
   CONSTRAINT valid_notifications EXPECT (notification IN ('Y', 'X')),                    -- Returns a warning
   CONSTRAINT valid_date EXPECT (order_timestamp > '2026-11-22') ON VIOLATION DROP ROW,   -- Drop row 
   CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,         -- Fail pipeline
   CONSTRAINT valid_quantity EXPECT (quantity > 0) ON VIOLATION DROP ROW,                 -- Drop row
   CONSTRAINT valid_price EXPECT (total_amount > 0)                                       -- Warning
 )
AS
SELECT order_id,
       customer_id,
       product_id,
       quantity,
       total_amount,
       timestamp(order_timestamp) AS order_timestamp,
       notification
FROM STREAM ${catalog}.${bronze_schema}.orders_bronze;   -- Incrementally reads from the bronze streaming table


-- Creating the gold Materialized View aggregating the silver table by order data
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.orders_by_date_gold AS
SELECT DATE(order_timestamp) AS order_date,
       COUNT(*) AS total_daily_orders,
       ROUND(SUM(total_amount), 2) AS total_daily_revenue
FROM ${catalog}.${silver_schema}.orders_silver
GROUP BY DATE(order_timestamp);