-- Status Bronze
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.status_bronze
COMMENT "Ingest raw JSON ordwer status files from cloud storage"
TBLPROPERTIES (
    "quality" = "bronze",
    "pipelines.reset.allowed" = false   -- prevent full table refreshes on the bronze table
)
AS
SELECT *,
        current_timestamp() AS processing_time,
        _metadata.file_name AS source_file
FROM STREAM read_files("${source}/status", format => 'JSON');


-- Status Silver
CREATE OR REFRESH STREAMING TABLE ${catalog}.${silver_schema}.status_silver
(
    CONSTRAINT valid_timestamp EXPECT (status_timestamp > '2026-11-22') ON VIOLATION DROP ROW,                                                  -- Drop row
    CONSTRAINT valid_order_status EXPECT (order_status IN ('placed', 'preparing', 'on the way', 'delivered', 'canceled')) ON VIOLATION DROP ROW -- Drop row
)
COMMENT "Order with which status and timestamp"
TBLPROPERTIES ("quality" = "silver")
AS
SELECT order_id,
       order_status,
       timestamp(status_timestamp) AS status_timestamp
FROM STREAM ${catalog}.${bronze_schema}.status_bronze;


-- Full order information - Gold
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.full_order_info_gold
COMMENT "Joining the orders and order status silver tables to view all orders with each individual status per order"
TBLPROPERTIES("quality" = "gold")
AS
SELECT orders.order_id,
       orders.order_timestamp,
       status.order_status,
       status.status_timestamp
FROM ${catalog}.${silver_schema}.status_silver AS status
INNER JOIN ${catalog}.${silver_schema}.orders_silver AS orders
ON status.order_id = orders.order_id;


-- Canceled orders - Gold
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.canceled_orders_gold
COMMENT "MV of all orders that were canceled and how many days it took to cancel"
TBLPROPERTIES("quality" = "gold")
AS
SELECT order_id,
       order_timestamp,
       order_status,
       status_timestamp,
       date_diff(DAY, order_timestamp, status_timestamp) AS days_to_cancel
FROM ${catalog}.${gold_schema}.full_order_info_gold
WHERE order_status = 'canceled';


-- Delivered orders - Gold
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.delivered_orders_gold
COMMENT "MV of all orders that were delivered and how many days it took to deliver"
TBLPROPERTIES("quality" = "gold")
AS
SELECT order_id,
       order_timestamp,
       order_status,
       status_timestamp,
       date_diff(DAY, order_timestamp, status_timestamp) AS days_to_delivery
FROM ${catalog}.${gold_schema}.full_order_info_gold
WHERE order_status = 'delivered';