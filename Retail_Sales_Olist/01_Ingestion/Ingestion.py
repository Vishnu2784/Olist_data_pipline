# Databricks notebook source
# MAGIC %md
# MAGIC 1.Reading orders 
# MAGIC 2.Reading Payments
# MAGIC 3.Reading Reviews
# MAGIC 4.Reading Products
# MAGIC 5.Reading Sellers
# MAGIC 6.Reading Items
# MAGIC 7.Reading Geolocation
# MAGIC

# COMMAND ----------

customer_df=(spark.read
             .format("csv")
             .option("header","true")
             .option("inferschema","true")
             .load("/Volumes/olist_catalog/raw/raw_files/olist_customers_dataset.csv"))
# Orders
orders_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_orders_dataset.csv")

# Payments
payments_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_order_payments_dataset.csv")

# Reviews
reviews_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_order_reviews_dataset.csv")

# Products
products_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_products_dataset.csv")

# Sellers
sellers_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_sellers_dataset.csv")

# Items
items_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_order_items_dataset.csv")

# Product Category
product_category_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/product_category_name_translation.csv")

# Geolocation
geolocation_df = spark.read.option("header", True).option("inferSchema", True) \
    .csv("/Volumes/olist_catalog/raw/raw_files/olist_geolocation_dataset.csv")

display(geolocation_df)
display(customer_df)
display(orders_df)
display(payments_df)
display(reviews_df)
display(products_df)
display(sellers_df)
display(items_df)
display(product_category_df)
