# Databricks notebook source
# MAGIC %md
# MAGIC ## Dimensions: Silver to Gold
# MAGIC Enriches and denormalizes dimension tables into business-ready Gold tables:
# MAGIC - `gld_dim_products`: products joined with brand and category names
# MAGIC - `gld_dim_customers`: customers enriched with a geographic region label
# MAGIC - `gld_dim_date`: date dimension with derived fields (month_name, is_weekend, date_id)

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import (
    StringType,
    IntegerType,
    DateType,
    TimestampType,
    FloatType,
)
from pyspark.sql import Row

# COMMAND ----------

catalog_name = "ecommerce"

# COMMAND ----------

df_products = spark.table(f"{catalog_name}.silver.slv_products")
df_brands = spark.table(f"{catalog_name}.silver.slv_brands")
df_category = spark.table(f"{catalog_name}.silver.slv_category")

# COMMAND ----------

df_products.show(5)

# COMMAND ----------

df_brands.show(5)

# COMMAND ----------

df_category.show(5)

# COMMAND ----------

spark.sql(f"USE CATALOG {catalog_name}")

# COMMAND ----------

# MAGIC %md

# COMMAND ----------

# MAGIC %md
# MAGIC ## Products

# COMMAND ----------

df_products.createOrReplaceTempView("v_products")
display(spark.sql("select * from v_products limit 5"))

# COMMAND ----------

df_brands.createOrReplaceTempView("v_brands")
display(spark.sql("select * from v_brands limit 5"))

# COMMAND ----------

df_category.createOrReplaceTempView("v_category")
display(spark.sql("select * from v_category limit 5"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build brands×category mapping and write Gold table.
# MAGIC -- The CTE (brands_categories) resolves brand_code → brand_name and category_code → category_name.
# MAGIC -- Products are left-joined so that products with no matching brand still appear in the output;
# MAGIC -- COALESCE fills in 'Not Available' for any unresolved lookups.
# MAGIC CREATE OR REPLACE TABLE gold.gld_dim_products AS
# MAGIC
# MAGIC WITH brands_categories AS (
# MAGIC   SELECT
# MAGIC     b.brand_name,
# MAGIC     b.brand_code,
# MAGIC     c.category_name,
# MAGIC     c.category_code
# MAGIC   FROM v_brands b
# MAGIC   INNER JOIN v_category c
# MAGIC   ON
# MAGIC     b.category_code = c.category_code
# MAGIC )
# MAGIC SELECT
# MAGIC   p.product_id,
# MAGIC   p.sku,
# MAGIC   p.category_code,
# MAGIC   COALESCE(bc.category_name, 'Not Available') AS category_name,
# MAGIC   p.brand_code,
# MAGIC   COALESCE(bc.brand_name, 'Not Available')   AS brand_name,
# MAGIC   p.color,
# MAGIC   p.size,
# MAGIC   p.material,
# MAGIC   p.weight_grams,
# MAGIC   p.length_cm,
# MAGIC   p.width_cm,
# MAGIC   p.height_cm,
# MAGIC   p.rating_count,
# MAGIC   p.file_name,
# MAGIC   p.ingest_timestamp
# MAGIC FROM v_products p
# MAGIC LEFT JOIN brands_categories bc
# MAGIC   ON p.brand_code = bc.brand_code;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customers

# COMMAND ----------

# Static region mapping: maps each (country, state) pair to a geographic region label.
# This enrichment is used downstream for regional sales analysis in the Gold fact table.
india_region = {
    "MH": "West",
    "GJ": "West",
    "RJ": "West",
    "KA": "South",
    "TN": "South",
    "TS": "South",
    "AP": "South",
    "KL": "South",
    "UP": "North",
    "WB": "North",
    "DL": "North",
}
australia_region = {"VIC": "SouthEast", "WA": "West", "NSW": "East", "QLD": "NorthEast"}
uk_region = {
    "ENG": "England",
    "WLS": "Wales",
    "NIR": "Northern Ireland",
    "SCT": "Scotland",
}
us_region = {
    "MA": "NorthEast",
    "FL": "South",
    "NJ": "NorthEast",
    "CA": "West",
    "NY": "NorthEast",
    "TX": "South",
}
uae_region = {"AUH": "Abu Dhabi", "DU": "Dubai", "SHJ": "Sharjah"}
singapore_region = {"SG": "Singapore"}
canada_region = {
    "BC": "West",
    "AB": "West",
    "ON": "East",
    "QC": "East",
    "NS": "East",
    "IL": "Other",
}

# Combine all country mappings into a single master dictionary
country_state_map = {
    "India": india_region,
    "Australia": australia_region,
    "United Kingdom": uk_region,
    "United States": us_region,
    "United Arab Emirates": uae_region,
    "Singapore": singapore_region,
    "Canada": canada_region,
}


# COMMAND ----------

# Flatten the nested dict into a list of Rows so Spark can create a DataFrame from it
rows = []
for country, states in country_state_map.items():
    for state_code, regin in states.items():
        rows.append(Row(country=country, state=state_code, region=regin))
rows[:5]

# COMMAND ----------

df_region_mapping = spark.createDataFrame(rows)
df_region_mapping.show(5)

# COMMAND ----------

customer_df_silver = spark.table(f"{catalog_name}.silver.slv_customers")
display(customer_df_silver.limit(5))

# COMMAND ----------

# Left join keeps all customers; fillna ensures customers in unmapped states get region='Other'
customer_df_gold = customer_df_silver.join(
    df_region_mapping, on=["country", "state"], how="left"
)
customer_df_gold = customer_df_gold.fillna({"region": "Other"})
display(customer_df_gold.limit(5))

# COMMAND ----------

customer_df_gold.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.gold.gld_dim_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Date

# COMMAND ----------

date_df_silver = spark.table(f"{catalog_name}.silver.slv_date")
display(date_df_silver.limit(5))


# COMMAND ----------

# date_id is an integer surrogate key in YYYYMMDD format (e.g. 20250801).
# Storing it as INT is more efficient for joins with the fact table than comparing DateType columns.
date_df_gold = date_df_silver.withColumn(
    "date_id", F.date_format("date", "yyyyMMdd").cast("int")
)
date_df_gold = date_df_gold.withColumn("month_name", F.date_format("date", "MMMM"))
date_df_gold = date_df_gold.withColumn(
    "is_weekend", F.when(F.col("day_name").isin(["Saturday", "Sunday"]), 1).otherwise(0)
)

# COMMAND ----------

display(date_df_gold.limit(5))
date_df_gold.printSchema()

# COMMAND ----------

# Reorder columns to a logical presentation: keys first, then time hierarchy, then flags
desired_columns_order = [
    "date_id",
    "date",
    "year",
    "month_name",
    "day_name",
    "is_weekend",
    "quarter",
    "week",
    "ingested_at",
    "_source_file",
]
date_df_gold = date_df_gold.select(desired_columns_order)
date_df_gold.write.format("delta").mode("overwrite").option(
    "mergeSchema", "true"
).saveAsTable(f"{catalog_name}.gold.gld_dim_date")


# COMMAND ----------
