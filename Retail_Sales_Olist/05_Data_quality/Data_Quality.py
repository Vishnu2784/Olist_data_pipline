# Databricks notebook source
# MAGIC %run "../02_bronze/Bronze_Layer"

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
customer=spark.table("olist_catalog.bronze.customers")
orders = spark.table("olist_catalog.bronze.orders")
payments = spark.table("olist_catalog.bronze.payments")
reviews = spark.table("olist_catalog.bronze.reviews")
products = spark.table("olist_catalog.bronze.products")
sellers = spark.table("olist_catalog.bronze.sellers")
items = spark.table("olist_catalog.bronze.items")
product_category = spark.table("olist_catalog.bronze.product_category")
geolocation = spark.table("olist_catalog.bronze.geolocation")


# COMMAND ----------

def record_count(df,table_name):
  rtotals_rows=df.count()
  print(f"Table {table_name} has {rtotals_rows} rows")
record_count(customer,'customers')
record_count(orders,'orders')
record_count(payments,'payments')
record_count(reviews,'reviews')
record_count(products,'products')
record_count(sellers,'sellers')
record_count(items,'items')
record_count(product_category,'product_category')
record_count(geolocation,'geolocation')

# COMMAND ----------

orders.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Null Value Analysis

# COMMAND ----------

def null_check(df, name):
    result = df.select([
        count(when(col(c).isNull(), c)).alias(c)
        for c in df.columns
    ])
    print(f"Null counts for {name}:")
    result.show()

# Dictionary of all tables
tables = {
    "cuistomers":customer,
    "orders": orders,
    "payments": payments,
    "reviews": reviews,
    "products": products,
    "sellers": sellers,
    "items": items,
    "product_category": product_category,
    "geolocation": geolocation
}

# Run null check for all
for name, df in tables.items():
    null_check(df, name)


# COMMAND ----------

# MAGIC %md
# MAGIC Dupliacet record analysis

# COMMAND ----------

total_rows=customer.count()
distinct_rows=customer.distinct().count()

print(f"Total rows in customers table: {total_rows}")
print(f"Distinct rows in customers table: {distinct_rows}")
print(f"Duplicate rows in customers table: {total_rows - distinct_rows}")


# COMMAND ----------

# MAGIC %md
# MAGIC Primary Key Check

# COMMAND ----------


customer.groupBy("customer_id") \
    .agg(count("*").alias("dup_key_counts_cust")) \
    .filter(col("dup_key_counts_cust") > 1) \
    .show()

print("dup")


# COMMAND ----------

orders.printSchema()

# COMMAND ----------

orders.groupBy("order_id") \
    .agg(count("*").alias("dup_key_counts_ord")) \
    .filter(col("dup_key_counts_ord")> 1) \
    .show()

# COMMAND ----------

# MAGIC %md
# MAGIC Review score validation

# COMMAND ----------

reviews.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, expr

reviews.filter(~expr("try_cast(review_score as int)").between(1, 5)).display()



# COMMAND ----------

reviews.filter(~expr("try_cast(review_score as int)").between(1, 5)).count()

# COMMAND ----------

# MAGIC %md
# MAGIC Payment Validation

# COMMAND ----------

payments.filter(col("payment_value")< 0).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Payment Value

# COMMAND ----------

payments.select("payment_value").describe().display()

# COMMAND ----------

payments.select("payment_value").display()
payments.filter(col("payment_value")< 0).count()
items.filter(col("price")< 0).display()
items.filter(col("price")< 0).count()

# COMMAND ----------

items.select("freight_value").describe().display()

# COMMAND ----------

# MAGIC %md
# MAGIC Order status Analysis

# COMMAND ----------

orders.groupBy("order_status").count().display()

# COMMAND ----------

# MAGIC %md
# MAGIC Customer state distribution

# COMMAND ----------

display(
    customer.groupBy("customer_state").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Top Product Categories

# COMMAND ----------

products.groupBy("product_category_name").count().display()
display(
    products.groupBy("product_category_name").count().orderBy(col("count").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC DataCompleteness Scores

# COMMAND ----------

def completeness_score(df):
    total_rows=df.count()
    for column_name in df.columns:
        non_null_rows=df.filter(col(column_name).isNotNull()).count()
        completeness_score=non_null_rows/total_rows * 100
        print(f"{column_name} completeness score: {completeness_score}")
completeness_score(customer)
completeness_score(geolocation)
completeness_score(items)
completeness_score(orders)
completeness_score(payments)
completeness_score(product_category_df)
completeness_score(products)
completeness_score(reviews)
completeness_score(sellers)
display(
    orders.groupBy("order_status").count()
)
display(
    orders.groupBy("order_purchase_timestamp").count()
)

# COMMAND ----------

summary=[("customers",customer.count()),
         ("geolocation",geolocation.count()),
         ("items",items.count()),
         ("orders",orders.count()),
         ("payments",payments.count()),
         ("product_category_df",product_category_df.count()),
         ("products",products.count()),
         ("reviews",reviews.count()),
         ("sellers",sellers.count())]

# COMMAND ----------

quality_df=spark.createDataFrame(summary,["table_name","record_count"])
display(quality_df)
display(
    quality_df.orderBy(col("record_count").desc())
)

# COMMAND ----------

quality_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("olist_catalog.gold.data_quality_summary")