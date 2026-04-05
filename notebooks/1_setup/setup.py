# Databricks notebook source
# One-time setup: creates the Unity Catalog catalog and the three medallion schemas.
# Run this notebook once before executing any Bronze/Silver/Gold pipelines.

# MAGIC %sql
# MAGIC CREATE CATALOG If NOT EXISTS ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bronze: raw ingested data (append-only, no transformations)
# MAGIC -- Silver: cleaned and validated data
# MAGIC -- Gold:   business-ready aggregated/enriched tables
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce.bronze;
# MAGIC CREATE SCHEMA IF Not EXISTS ecommerce.silver;
# MAGIC CREATE SCHEMA IF Not EXISTS ecommerce.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW DATABASES FROM ecommerce;

# COMMAND ----------
