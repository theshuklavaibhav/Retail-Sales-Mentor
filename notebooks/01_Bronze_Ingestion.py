# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW STORAGE CREDENTIALS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure the new project path

# COMMAND ----------

CATALOG = "retail_sales_mentor"

STORAGE_ACCOUNT = "stretailproject"
CONTAINER = "retail-sales-mentor"

BASE_PATH = (
    f"abfss://{CONTAINER}@"
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net"
)

LANDING_PATH = f"{BASE_PATH}/landing"

print(LANDING_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test ADLS Connection

# COMMAND ----------

display(dbutils.fs.ls(LANDING_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC # Credential Troubleshooting

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTERNAL LOCATION retail_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW STORAGE CREDENTIALS;

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS ext_retail_sales_mentor
# MAGIC URL 'abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/'
# MAGIC WITH (
# MAGIC   STORAGE CREDENTIAL `retail_bronze_azuremanagedidentity_1796728968383`
# MAGIC )
# MAGIC COMMENT 'External location for Retail Sales Mentor Assignment';

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTERNAL LOCATION ext_retail_sales_mentor;

# COMMAND ----------

# MAGIC %md
# MAGIC # Create the assignment catalog and schemas

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS retail_sales_mentor;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales_mentor.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales_mentor.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales_mentor.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN retail_sales_mentor;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON EXTERNAL LOCATION ext_retail_sales_mentor;

# COMMAND ----------

display(dbutils.fs.ls(
    "abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/"
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the source files

# COMMAND ----------

base_path = "abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/source/"

display(dbutils.fs.ls(base_path))

sales_path = base_path + "sales/"

display(dbutils.fs.ls(sales_path))

display(dbutils.fs.ls(base_path + "customers/"))
display(dbutils.fs.ls(base_path + "products/"))

# COMMAND ----------

# MAGIC %md
# MAGIC #List all four CSV files

# COMMAND ----------

base_path = "abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/source/"

paths = [
    base_path + "customers/processing_date=2026-12-01/",
    base_path + "products/processing_date=2026-12-01/",
    base_path + "sales/processing_date=2026-12-01/",
    base_path + "sales/processing_date=2026-12-02/"
]

for path in paths:
    print("\nFolder:", path)
    display(dbutils.fs.ls(path))

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze ingestion layer

# COMMAND ----------

landing_path = "abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/landing/"

display(dbutils.fs.ls(landing_path))

# COMMAND ----------

def list_files(path):
    for item in dbutils.fs.ls(path):
        if item.isDir():
            list_files(item.path)
        else:
            print(item.path, "| Size:", item.size)

list_files(landing_path)

# COMMAND ----------

# MAGIC %md
# MAGIC #Configure the landing paths

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, col

BASE_PATH = "abfss://retail-sales-mentor@stretailproject.dfs.core.windows.net/landing/"

CATALOG = "retail_sales_mentor"

CUSTOMERS_TABLE = f"{CATALOG}.bronze.customers"
PRODUCTS_TABLE  = f"{CATALOG}.bronze.products"
SALES_TABLE     = f"{CATALOG}.bronze.sales"

# COMMAND ----------

# MAGIC %md
# MAGIC ###Create a reusable Bronze ingestion function

# COMMAND ----------

def ingest_to_bronze(file_path, table_name, batch_id):

    print(f"\nProcessing: {file_path}")
    print(f"Target table: {table_name}")
    print(f"Batch ID: {batch_id}")

    # Check whether this batch has already been ingested
    if spark.catalog.tableExists(table_name):
        existing_batch = (
            spark.table(table_name)
            .filter(col("batch_id") == batch_id)
            .limit(1)
            .count()
        )

        if existing_batch > 0:
            print(f"Batch {batch_id} already exists. Skipping.")
            return

    # Read raw CSV data
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .load(file_path)
    )

    # Add ingestion metadata
    bronze_df = (
        df
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("batch_id", lit(batch_id))
        .withColumn("source_file", lit(file_path))
    )

    # Write to Delta table
    bronze_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(table_name)

    print(f"Successfully ingested {bronze_df.count()} records.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ingest all four CSV files

# COMMAND ----------

# Customers
ingest_to_bronze(
    BASE_PATH + "customers/processing_date=2026-12-01/Customers.csv",
    CUSTOMERS_TABLE,
    "customers_2026-12-01"
)

# Products
ingest_to_bronze(
    BASE_PATH + "products/processing_date=2026-12-01/Products.csv",
    PRODUCTS_TABLE,
    "products_2026-12-01"
)

# Sales Batch 1
ingest_to_bronze(
    BASE_PATH + "sales/processing_date=2026-12-01/Sales.csv",
    SALES_TABLE,
    "sales_batch_1_2026-12-01"
)

# Sales Batch 2
ingest_to_bronze(
    BASE_PATH + "sales/processing_date=2026-12-02/Sales.csv",
    SALES_TABLE,
    "sales_batch_2_2026-12-02"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify Bronze tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN retail_sales_mentor.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS total_records
# MAGIC FROM retail_sales_mentor.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.sales;