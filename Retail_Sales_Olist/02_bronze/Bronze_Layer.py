# Databricks notebook source
# DBTITLE 1,Load data from Ingestion notebook
# MAGIC %run "../01_Ingestion/Ingestion"

# COMMAND ----------

orders_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.orders")

payments_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.payments")

reviews_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.reviews")

products_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.products")

sellers_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.sellers")

items_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.items")

product_category_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.product_category")

geolocation_df.write.format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.bronze.geolocation")


# COMMAND ----------

# MAGIC %md
# MAGIC Verifying loaded data

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC from olist_catalog.bronze.customers;

# COMMAND ----------

# Get all tables in the bronze schema
tables = spark.sql("SHOW TABLES IN olist_catalog.bronze").collect()

# Loop through each table and run count(*)
for t in tables:
    table_name = f"olist_catalog.{t.database}.{t.tableName}"
    count = spark.sql(f"SELECT COUNT(*) AS row_count FROM {table_name}").collect()[0]["row_count"]
    print(f"{table_name}: {count}")
