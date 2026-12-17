-- Customers Bronze
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.customers_bronze
COMMENT "Raw data from customers CDC feed"
TBLPROPERTIES(
    "quality" = "bronze",
    "pipelines.reset.allowed" = false
)
AS
SELECT *,
       current_timestamp() AS processing_time,
       _metadata.file_name AS source_file
FROM STREAM read_files("${source}/customers", format => 'JSON');


-- Customers Bronze cleaned, preparing data before cdc
CREATE OR REFRESH STREAMING TABLE ${catalog}.${bronze_schema}.customers_bronze_cleaned
(
    CONSTRAINT valid_operation EXPECT (operation IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_name EXPECT (name IS NOT NULL OR operation = 'DELETE'),
    CONSTRAINT valid_address EXPECT (
            (address IS NOT NULL AND
            city IS NOT NULL AND
            state IS NOT NULL AND
            zip_code IS NOT NULL) OR operation = 'DELETE'
        ),
    CONSTRAINT valid_email EXPECT (rlike(email, '^([a-zA-Z0-9_\\-\\.]+)@([a-zA-Z0-9_\\-\\.]+)\\.([a-zA-Z]{2,5})$')
                                   OR operation = 'DELETE') ON VIOLATION DROP ROW
)
COMMENT "Clean raw bronze timestamp and add data quality constraints"
AS
SELECT *,
       to_timestamp(`timestamp`) AS timestamp_datetime
FROM STREAM ${catalog}.${bronze_schema}.customers_bronze;



-- Processing CDC data with AUTO CDC INTO
-- Creating the streaming target table if it's not already created
CREATE OR REFRESH STREAMING TABLE ${catalog}.${silver_schema}.scd_t1_customers_silver
COMMENT "SCD type 1 Historical customer data";

-- Perform SCD TYPE 1
-- Flow is a hub between a source and a target
-- MERGE INTO -> Batch style
-- AUTO CDC INTO -> Streaming style
CREATE FLOW scd_t1_customers_flow AS
AUTO CDC INTO ${catalog}.${silver_schema}.scd_t1_customers_silver
FROM STREAM ${catalog}.${bronze_schema}.customers_bronze_cleaned
    KEYS (customer_id)
    APPLY AS DELETE WHEN operation = 'DELETE'
    SEQUENCE BY timestamp_datetime
    COLUMNS * EXCEPT (timestamp, _rescued_data, operation)
    STORED AS SCD TYPE 1;


-- Gold agg
CREATE OR REPLACE MATERIALIZED VIEW ${catalog}.${gold_schema}.sales_by_city_gold AS
SELECT
  c.city                        AS city,            -- CONSIDERANDO QUE A CIDADE DO CLIENTE SEJA A CIDADE DE ENTREGA !!!!!
  COUNT(DISTINCT c.customer_id) AS total_customers,
  COUNT(o.order_id)             AS total_orders,
  ROUND(SUM(o.total_amount), 2) AS revenue
FROM ${catalog}.${silver_schema}.orders_silver AS o
JOIN ${catalog}.${silver_schema}.scd_t1_customers_silver AS c
  ON c.customer_id = o.customer_id
GROUP BY c.city;