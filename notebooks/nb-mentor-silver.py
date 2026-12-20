# Databricks notebook source
# MAGIC %md
# MAGIC # Imports and configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE = "retail_sales_mentor.bronze"
SILVER = "retail_sales_mentor.silver"
GOLD = "retail_sales_mentor.gold"

customers_bronze = spark.table(f"{BRONZE}.customers")
products_bronze = spark.table(f"{BRONZE}.products")
sales_bronze = spark.table(f"{BRONZE}.sales")

print("Bronze tables loaded successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Silver customers

# COMMAND ----------

customers_clean = (
    customers_bronze
    .withColumn("CustomerID", F.trim("CustomerID"))
    .withColumn("CustomerName", F.trim("CustomerName"))
    .withColumn("City", F.trim("City"))
    .withColumn("ModifiedDate", F.to_date("ModifiedDate"))
)

customer_window = Window.partitionBy("CustomerID").orderBy(
    F.col("ModifiedDate").desc_nulls_last()
)

silver_customers = (
    customers_clean
    .withColumn("_rn", F.row_number().over(customer_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

silver_customers.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER}.customers")

print("Silver customers created")

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Silver Products

# COMMAND ----------

silver_products = (
    products_bronze
    .withColumn("ProductID", F.trim("ProductID"))
    .withColumn("ProductName", F.trim("ProductName"))
    .withColumn("Category", F.trim("Category"))
    .withColumn("UnitPrice", F.col("UnitPrice").cast("decimal(18,2)"))
    .dropDuplicates(["ProductID"])
)

silver_products.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER}.products")

print("Silver products created")

# COMMAND ----------

# MAGIC %md
# MAGIC # Clean, validate and reject sales

# COMMAND ----------

sales_clean = (
    sales_bronze
    .withColumn("SaleID", F.trim("SaleID"))
    .withColumn("CustomerID", F.trim("CustomerID"))
    .withColumn("ProductID", F.trim("ProductID"))
    .withColumn("Quantity", F.col("Quantity").cast("int"))
    .withColumn("SaleDate", F.to_date("SaleDate"))
    .withColumn("ModifiedDate", F.to_date("ModifiedDate"))
)

enriched = (
    sales_clean.alias("s")
    .join(
        silver_customers.select("CustomerID").alias("c"),
        "CustomerID", "left"
    )
    .join(
        silver_products.select("ProductID", "UnitPrice").alias("p"),
        "ProductID", "left"
    )
)

reason = F.concat_ws(
    "; ",
    F.when(F.col("SaleID").isNull() | (F.col("SaleID") == ""),
           "Missing SaleID"),
    F.when(F.col("CustomerID").isNull() | (F.col("CustomerID") == ""),
           "Missing CustomerID"),
    F.when(F.col("CustomerID").isNotNull() &
           (F.col("CustomerID") != "") &
           F.col("c.CustomerID").isNull(), "Unknown CustomerID"),
    F.when(F.col("ProductID").isNull() | (F.col("ProductID") == ""),
           "Missing ProductID"),
    F.when(F.col("ProductID").isNotNull() &
           (F.col("ProductID") != "") &
           F.col("p.ProductID").isNull(), "Unknown ProductID"),
    F.when(F.col("Quantity").isNull(), "Missing or invalid Quantity"),
    F.when(F.col("Quantity") <= 0, "Quantity must be positive")
)

checked = enriched.withColumn("rejection_reason", reason)

silver_rejected = (
    checked.filter(F.col("rejection_reason") != "")
    .dropDuplicates([
        "SaleID", "CustomerID", "ProductID", "Quantity",
        "SaleDate", "ModifiedDate", "rejection_reason"
    ])
)

valid_sales = checked.filter(F.col("rejection_reason") == "")

# COMMAND ----------

# MAGIC %md
# MAGIC # Deduplicate and create Silver sales

# COMMAND ----------

business_columns = [
    "SaleID", "CustomerID", "ProductID",
    "Quantity", "SaleDate", "ModifiedDate"
]

valid_sales = valid_sales.dropDuplicates(business_columns)

valid_sales = valid_sales.withColumn(
    "_tie_breaker",
    F.sha2(F.to_json(F.struct(*business_columns)), 256)
)

sale_window = Window.partitionBy("SaleID").orderBy(
    F.col("ModifiedDate").desc_nulls_last(),
    F.col("_tie_breaker").desc()
)

silver_sales = (
    valid_sales
    .withColumn("_rn", F.row_number().over(sale_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_tie_breaker", "rejection_reason")
    .withColumn(
        "SaleAmount",
        (F.col("Quantity") * F.col("UnitPrice")).cast("decimal(18,2)")
    )
)

silver_sales.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER}.sales")

silver_rejected.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER}.rejected_sales")

print("All four Silver tables created successfully")