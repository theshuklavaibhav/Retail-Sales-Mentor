# Databricks notebook source
# MAGIC %md
# MAGIC # Load Silver

# COMMAND ----------

from pyspark.sql import functions as F

SILVER = "retail_sales_mentor.silver"
GOLD = "retail_sales_mentor.gold"

sales = spark.table(f"{SILVER}.sales")
customers = spark.table(f"{SILVER}.customers")
products = spark.table(f"{SILVER}.products")

# COMMAND ----------

# MAGIC %md
# MAGIC # Daily sales

# COMMAND ----------

daily_sales = (
    sales.groupBy("SaleDate")
    .agg(
        F.sum("SaleAmount").alias("TotalRevenue"),
        F.countDistinct("SaleID").alias("TransactionCount")
    )
)

daily_sales.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD}.daily_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC #Customer sales

# COMMAND ----------

customer_sales = (
    sales.groupBy("CustomerID")
    .agg(
        F.sum("SaleAmount").alias("TotalSpend"),
        F.countDistinct("SaleID").alias("TransactionCount")
    )
    .join(customers, "CustomerID", "left")
)

customer_sales.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD}.customer_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC # Category sales

# COMMAND ----------

category_sales = (
    sales.join(products, "ProductID")
    .groupBy("Category")
    .agg(
        F.sum("Quantity").alias("TotalQuantity"),
        F.sum("SaleAmount").alias("TotalRevenue")
    )
)

category_sales.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD}.category_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC # Top three products

# COMMAND ----------

top_products = (
    sales.join(products, "ProductID")
    .groupBy("ProductID", "ProductName")
    .agg(
        F.sum("Quantity").alias("TotalQuantity"),
        F.sum("SaleAmount").alias("TotalRevenue")
    )
    .orderBy(F.col("TotalRevenue").desc())
    .limit(3)
)

top_products.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD}.top_products")

print("All Gold tables created")

# COMMAND ----------

# MAGIC %md
# MAGIC