# Databricks notebook source
# MAGIC %run "../03_silver/03_Silver_Layer"

# COMMAND ----------

# MAGIC %md
# MAGIC In Gold layer im going to perform dimesion and fact tables

# COMMAND ----------

# MAGIC %md
# MAGIC Reading all tables from silver layer

# COMMAND ----------

customers=spark.table("olist_catalog.silver.customers")
orders = spark.table("olist_catalog.silver.orders")
items = spark.table("olist_catalog.silver.items")
products = spark.table("olist_catalog.silver.products")
product_category = spark.table("olist_catalog.silver.product_category")
sellers = spark.table("olist_catalog.silver.seller")
geolocation = spark.table("olist_catalog.silver.geolocation")
payments = spark.table("olist_catalog.silver.payments")
reviews = spark.table("olist_catalog.silver.review")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating Customer dim and saving as table in gold layer

# COMMAND ----------

customer_dim=customers.select('customer_id','customer_unique_id','customer_city','customer_state').dropDuplicates()

customer_dim.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.gold.dim_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating dim seller and saving as table in gold layer

# COMMAND ----------

dim_seller=sellers.select('seller_id','seller_city','seller_state').dropDuplicates()

dim_seller.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.gold.dim_seller")



# COMMAND ----------

# MAGIC %md
# MAGIC creating dim_product and saving as a table in gold layer

# COMMAND ----------

dim_product=products.select("product_id","product_category_name","product_weight_g","product_length_cm","product_height_cm","product_width_cm").dropDuplicates()

dim_product.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.gold.dim_product")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating dim data from orders table and saving it as table

# COMMAND ----------

dim_date=(
    orders
    .select(to_date(col("order_purchase_timestamp")).alias("date")
            ).distinct()
)

dim_date=(dim_date
          .withColumn("year",year("date"))
          .withColumn("month",month("date"))
          .withColumn("day",dayofmonth("date"))
          .withColumn("month_name",date_format(col("date"),"MMMM"))
          .withColumn("day_name",date_format(col("date"),"E"))
          .withColumn("week",weekofyear("date"))
          .withColumn("quarter",quarter("date")))

dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.gold.dim_date")

# COMMAND ----------

dim_date.display()

# COMMAND ----------

fact_orders=(
    orders
    .join(items,"order_id")
    .join(payments,"order_id")
    .join(reviews,"order_id","left")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Creating delivery days

# COMMAND ----------

fact_orders=fact_orders.withColumn("delivery_days",datediff(col("order_delivered_customer_date"),col("order_purchase_timestamp")))

# COMMAND ----------

# MAGIC %md
# MAGIC Creating purchase date

# COMMAND ----------

fact_orders=fact_orders.withColumn("purchase_date",to_date(col("order_purchase_timestamp")))

# COMMAND ----------

# MAGIC %md
# MAGIC Final_columns

# COMMAND ----------

fact_order=fact_orders.select("order_id","customer_id","seller_id","product_id","purchase_date","price","freight_value","review_score","delivery_days")
fact_orders.write.mode("overwrite").saveAsTable("olist_catalog.gold.fact_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists  olist_catalog.gold.customer_dim