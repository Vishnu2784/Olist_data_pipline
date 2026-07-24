# Databricks notebook source
# MAGIC %run "../05_Data_quality/Data_Quality"

# COMMAND ----------

customer.display()

# COMMAND ----------

customer.printSchema()

# COMMAND ----------

customer_clean=customer.dropDuplicates()


customer_clean.select([
    count(when(col(c).isNull(), c))
    .alias(c) 
    for c in customer_clean.columns
    ]).display()

customer_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC Cleaning orders table

# COMMAND ----------

orders_clean=orders.dropDuplicates()

# COMMAND ----------

orders_clean=(
    orders_clean
    .withColumn("order_purchase_timestamp", to_timestamp(col("order_purchase_timestamp"),"yyyy-MM-dd HH:mm:ss"))
    .withColumn("order_approved_at", to_timestamp(col("order_approved_at"),"yyyy-MM-dd HH:mm:ss"))
    .withColumn("order_delivered_carrier_date", to_timestamp(col("order_delivered_carrier_date"),"yyyy-MM-dd HH:mm:ss"))
    .withColumn("order_delivered_customer_date", to_timestamp(col("order_delivered_customer_date"),"yyyy-MM-dd HH:mm:ss"))
    .withColumn("order_estimated_delivery_date", to_timestamp(col("order_estimated_delivery_date"),"yyyy-MM-dd HH:mm:ss"))
)
orders_clean.select([
    count(when(col(c).isNull(), c))
    .alias(c) 
    for c in orders_clean.columns
    ]).display()
    
orders_clean=orders_clean.withColumn("purchase_date",date_format(col("order_purchase_timestamp"),"yyyy-MM-dd"))

orders_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.orders")
 

# COMMAND ----------

# MAGIC %md
# MAGIC clean payments table

# COMMAND ----------

payments.printSchema()

# COMMAND ----------

payments_clean=payments.dropDuplicates()
payments_clean=payments_clean.withColumn("payment_value",col("payment_value").cast(DoubleType()))
payments_clean.select([
    count(when(col(c).isNull(), c))
    .alias(c) 
    for c in payments_clean.columns
    ]).display()
payments_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.payments")

# COMMAND ----------

# MAGIC %md
# MAGIC Products table cleaning

# COMMAND ----------

products_clean=products.dropDuplicates()
products_clean.printSchema()

# COMMAND ----------


products_clean=products.fillna({"product_category_name":"unknown"})
products_clean=products_clean.withColumn("product_weight_g", col("product_weight_g").cast("double"))
products_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.products")

# COMMAND ----------


review_clean=reviews.dropDuplicates()


# COMMAND ----------


from pyspark.sql.functions import col, when

# Reload to bypass the .between() filter from Cell 14 that causes casting errors
review_clean = reviews.dropDuplicates()

# Clean review_score: numeric → int, non-numeric (timestamps, junk) → NULL
review_clean = review_clean.withColumn(
    "review_score",
    when(col("review_score").rlike("^[0-9]+$"), col("review_score").cast("int"))
    .otherwise(None)
)

# Now filter for valid review scores (1-5)
review_clean = review_clean.filter(col("review_score").between(1, 5))

# Write clean table to Delta
review_clean.write \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.silver.reviews")



# COMMAND ----------

review_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.review")

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE olist_catalog.silver.reviews

# COMMAND ----------

# MAGIC %md
# MAGIC Cleaning gelocation

# COMMAND ----------

geolocation_clean=geolocation.dropDuplicates()
geolocation_clean=geolocation_clean.withColumn("geolocation_zip_code_prefix",col("geolocation_zip_code_prefix").cast("int"))
geolocation_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.geolocation")

# COMMAND ----------

# MAGIC %md
# MAGIC Items Cleaning

# COMMAND ----------

items_clean=items.dropDuplicates()
items_clean=items_clean.withColumn("order_item_id",col("order_item_id").cast("int"))
items_clean=items_clean.withColumn("price",col("price").cast("double"))
items_clean=items_clean.withColumn("freight_value",col("freight_value").cast("double"))
items_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.items")

# COMMAND ----------

product_category_clean=product_category.dropDuplicates()
product_category_clean=product_category_clean.withColumn("product_category_name_english",col("product_category_name_english").cast("string"))
product_category_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.product_category")

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in olist_catalog.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in olist_catalog.bronze;

# COMMAND ----------

seller_clean=sellers.dropDuplicates()
seller_clean=seller_clean.withColumn("seller_zip_code_prefix",col("seller_zip_code_prefix").cast("int"))
seller_clean.write \
    .format("delta") \
    .mode("overwrite")\
    .saveAsTable("olist_catalog.silver.seller")

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN olist_catalog.silver;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN olist_catalog.bronze;
# MAGIC

# COMMAND ----------

tables=["customers","geolocation","items","seller","review","orders","payments","products","product_category"]

for t in tables:
    cnt=spark.table(f"olist_catalog.silver.{t}").count()
    print(f"Table {t} has {cnt} records")