# Databricks notebook source
# MAGIC %md
# MAGIC # Validate everything

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 'Silver Customers' AS table_name, COUNT(*) AS records
# MAGIC FROM retail_sales_mentor.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver Products', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver Sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Rejected Sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.rejected_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold Daily Sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.daily_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold Customer Sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.customer_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold Category Sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.category_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold Top Products', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.top_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM retail_sales_mentor.gold.daily_sales ORDER BY SaleDate;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM retail_sales_mentor.gold.top_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze.customers' AS table_name, COUNT(*) AS records
# MAGIC FROM retail_sales_mentor.bronze.customers
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.products', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.products
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.sales
# MAGIC UNION ALL
# MAGIC SELECT 'silver.customers', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.customers
# MAGIC UNION ALL
# MAGIC SELECT 'silver.products', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.products
# MAGIC UNION ALL
# MAGIC SELECT 'silver.sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.sales
# MAGIC UNION ALL
# MAGIC SELECT 'silver.rejected_sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.rejected_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM retail_sales_mentor.gold.daily_sales ORDER BY SaleDate;
# MAGIC
# MAGIC SELECT * FROM retail_sales_mentor.gold.customer_sales;
# MAGIC
# MAGIC SELECT * FROM retail_sales_mentor.gold.category_sales;
# MAGIC
# MAGIC SELECT * FROM retail_sales_mentor.gold.top_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM retail_sales_mentor.gold.daily_sales
# MAGIC ORDER BY SaleDate;
# MAGIC
# MAGIC SELECT * FROM retail_sales_mentor.gold.customer_sales
# MAGIC ORDER BY CustomerID;
# MAGIC
# MAGIC SELECT * FROM retail_sales_mentor.gold.category_sales
# MAGIC ORDER BY Category;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(TotalRevenue) AS TotalRevenue,
# MAGIC     SUM(TransactionCount) AS TotalTransactions
# MAGIC FROM retail_sales_mentor.gold.daily_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze.customers' AS table_name, COUNT(*) AS row_count
# MAGIC FROM retail_sales_mentor.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.products', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.bronze.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'silver.customers', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'silver.products', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.products
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'silver.sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'silver.rejected_sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.silver.rejected_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'gold.daily_sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.daily_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'gold.customer_sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.customer_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'gold.category_sales', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.category_sales
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'gold.top_products', COUNT(*)
# MAGIC FROM retail_sales_mentor.gold.top_products
# MAGIC
# MAGIC ORDER BY table_name;