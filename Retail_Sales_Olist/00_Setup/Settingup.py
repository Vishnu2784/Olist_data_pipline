# Databricks notebook source
# MAGIC %sql
# MAGIC Create catalog if not exists olist_catalog;

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema if not exists olist_catalog.bronze;
# MAGIC
# MAGIC create schema if not exists olist_catalog.silver;
# MAGIC
# MAGIC create schema if not exists olist_catalog.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema  if not exists olist_catalog.raw

# COMMAND ----------

# MAGIC %sql
# MAGIC create volume if not exists olist_catalog.raw.raw_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC create volume if not exists olist_catalog.gold.data_quality_summary