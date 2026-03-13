-- Databricks notebook source
CREATE OR REFRESH STREAMING TABLE bronze_customers
COMMENT "Raw customers data ingested from the source system operational data"
TBLPROPERTIES('quality'='bronze')
AS
SELECT *,_metadata.file_path AS input_file_path, current_timestamp AS ingesttion_timestamp
FROM cloud_files(
    '/Volumes/circuitbox/landing/operational_data/customers/',
    'json',
    map('cloudFiles.inferColumnTypes','true')
)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_customers_clean(
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_customer_name EXPECT (customer_name IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_telephone_number EXPECT (LENGTH(telephone)>=10),
  CONSTRAINT valid_email EXPECT (email IS NOT NULL),
  CONSTRAINT valid_date_of_birth EXPECT(date_of_birth >= '1920-01-01')
)
COMMENT "Cleaned data"
TBLPROPERTIES('quality'='silver')
AS
SELECT customer_id,
customer_name,
CAST(date_of_birth AS DATE) as date_of_birth,
telephone,
email,
CAST(created_date AS DATE) as created_date
FROM STREAM(LIVE.bronze_customers)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_customers
COMMENT "cleaned SCD Type 1"
TBLPROPERTIES('quality'='silved');


-- COMMAND ----------

APPLY CHANGES INTO LIVE.silver_customers
FROM STREAM(LIVE.silver_customers_clean)
KEYS (customer_id)
SEQUENCE BY created_date
STORED AS SCD TYPE 1


