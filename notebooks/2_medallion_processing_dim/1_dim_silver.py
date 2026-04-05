# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze to Silver: Data Cleaning and Transformation for Dimension Tables
# MAGIC Applies data quality rules: trimming whitespace, fixing type anomalies,
# MAGIC correcting known typos, handling nulls, and deduplicating records.

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType

catalog_name = 'ecommerce'

# COMMAND ----------

df_brand = spark.table(f"{catalog_name}.bronze.brz_brands")

# COMMAND ----------

display(df_brand)

# COMMAND ----------

df_brand_silver = df_brand.withColumn('brand_name', F.trim(F.col('brand_name')))
df_brand_silver.show(10)

# COMMAND ----------

# Remove any non-alphanumeric characters from brand_code (e.g. stray punctuation in source data)
df_brand_silver = df_brand_silver.withColumn("brand_code", F.regexp_replace(F.col("brand_code"), r'[^A-Za-z0-9]', ""))
df_brand_silver.show(10)

# COMMAND ----------

df_brand_silver.select("category_code").distinct().show()

# COMMAND ----------

# Some source records use full category names instead of the expected short codes.
# Map them back to the canonical codes used across all dimension tables.
anomalies = {
    "GROCERY": "GRCY",
    "BOOKS": "BKS",
    "TOYS": "TOY"
}

# COMMAND ----------

df_brand_silver = df_brand_silver.replace(anomalies, subset="category_code")

# COMMAND ----------

df_brand_silver.select("category_code").distinct().show()


# COMMAND ----------

df_brand_silver.write.format("delta").mode("overwrite")\
.option("mergeSchema", "true")\
.saveAsTable(f"{catalog_name}.silver.slv_brands")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Products

# COMMAND ----------

product_df_bronze = spark.table(f"{catalog_name}.bronze.brz_product")

# COMMAND ----------

product_df_bronze.show(5)

# COMMAND ----------

row_count = product_df_bronze.count()
column_count = len(product_df_bronze.columns)
print(f"Row count: {row_count}")
print(f"Column count: {column_count}")

# COMMAND ----------

product_df_bronze.select("weight_grams").show(5, truncate=False)

# COMMAND ----------

# Strip trailing "g" unit suffix (e.g. "305g" → 305) and cast to integer
product_df_silver = product_df_bronze.withColumn("weight_grams", F.regexp_replace(F.col("weight_grams"), "g", "").cast("int"))

# COMMAND ----------

product_df_silver.select("weight_grams").show(5, truncate=False)

# COMMAND ----------

product_df_silver.select("length_cm").show()

# COMMAND ----------

# Replace comma decimal separator with a period (e.g. "22,2" → 22.2) and cast to float
product_df_silver = product_df_silver.withColumn(
    "length_cm",
     F.regexp_replace(F.col("length_cm"), ",", ".").cast(FloatType())
)


# COMMAND ----------

product_df_silver.select("length_cm").show(3)

# COMMAND ----------

product_df_silver.select("category_code", "brand_code").show(2)

# COMMAND ----------

# Normalize to uppercase so joins with other dimension tables are case-insensitive
product_df_silver = product_df_silver.withColumn("category_code", F.upper(F.col("category_code")))\
.withColumn("brand_code", F.upper(F.col("brand_code")))
product_df_silver.select("category_code", "brand_code").show(2)

# COMMAND ----------

product_df_silver.select("material").distinct().show()

# COMMAND ----------

# Correct known misspellings in the material field from the source system
product_df_silver = product_df_silver.withColumn(
    "material",
    F.when(F.col("material") == "Coton", "Cotton")
     .when(F.col("material") == "Alumium", "Aluminum")
     .when(F.col("material") == "Ruber", "Rubber")
     .otherwise(F.col("material"))
)
product_df_silver.select("material").distinct().show()

# COMMAND ----------

product_df_silver.filter(F.col('rating_count')<0).select("rating_count").show(3)


# COMMAND ----------

# Negative rating counts are data entry errors — take absolute value.
# Null rating counts are replaced with 0 (no ratings yet).
product_df_silver = product_df_silver.withColumn(
    "rating_count",
    F.when(F.col("rating_count").isNotNull(), F.abs(F.col("rating_count")))
     .otherwise(F.lit(0))
)

# COMMAND ----------


product_df_silver.select(
    "weight_grams",
    "length_cm",
    "category_code",
    "brand_code",
    "material",
    "rating_count"
).show(10, truncate=False)

# COMMAND ----------

product_df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.silver.slv_products")

# COMMAND ----------

# MAGIC %md
# MAGIC Customers

# COMMAND ----------

customers_bronze_df = spark.table(f"{catalog_name}.bronze.brz_customers")

# COMMAND ----------

row_count = customers_bronze_df.count()
print(f"Number of records in customers_bronze_df: {row_count}")

# COMMAND ----------

column_count = len(customers_bronze_df.columns)
print(f"Number of columns in customers_bronze_df: {column_count}")

# COMMAND ----------

customers_bronze_df.show(5)

# COMMAND ----------

null_count = customers_bronze_df.filter(F.col("customer_id").isNull()).count()
print(f"Number of null records in customers_bronze_df: {null_count}")

# COMMAND ----------

customers_bronze_df.filter(F.col("customer_id").isNull()).show(5)

# COMMAND ----------

# Drop rows with no customer_id — they cannot be linked to any fact records
customers_silver_df = customers_bronze_df.dropna(subset=["customer_id"])
row_count = customers_silver_df.count()
print(f"Row count after droping null values: {row_count}")

# COMMAND ----------

null_count = customers_silver_df.filter(F.col("phone").isNull()).count()
print(f"Number of nulls in phone: {null_count}")

# COMMAND ----------

customers_silver_df.filter(F.col("phone").isNull()).show(3)

# COMMAND ----------

# Phone is optional — fill nulls with a placeholder rather than dropping the row
customers_silver_df = customers_silver_df.fillna("Not Available", subset=["phone"])
customers_silver_df.filter(F.col("phone").isNull()).show()

# COMMAND ----------

customers_silver_df.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.silver.slv_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Date

# COMMAND ----------

date_bronze_df = spark.table(f"{catalog_name}.bronze.brz_date")
row_count = date_bronze_df.count()
col_count = len(date_bronze_df.columns)
print(f"Row count: {row_count}")
print(f"Column count: {column_count}")
date_bronze_df.show(3)

# COMMAND ----------

date_bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import to_date

# COMMAND ----------

# Parse date strings stored as "dd-MM-yyyy" into a proper DateType column
date_df_silver = date_bronze_df.withColumn("date", to_date(F.col("date"), "dd-MM-yyyy"))

# COMMAND ----------

print(date_df_silver.printSchema())


# COMMAND ----------

duplicates = date_df_silver.groupBy("date").count().filter("count >1")

# COMMAND ----------

print("Total duplicated Rows: ", duplicates.count())

# COMMAND ----------

display(duplicates)

# COMMAND ----------

date_df_silver = date_df_silver.dropDuplicates(["date"])
row_count = date_df_silver.count()
print("Rows After removing Duplicates: ", row_count)

# COMMAND ----------

# Standardize day names to title case (e.g. "MONDAY" → "Monday")
date_df_silver = date_df_silver.withColumn("day_name", F.initcap(F.col("day_name")))
date_df_silver.show(5)


# COMMAND ----------

# Source data contains negative week numbers — take absolute value to correct them
date_df_silver = date_df_silver.withColumn("week_of_year", F.abs(F.col("week_of_year")))
date_df_silver.show(3)

# COMMAND ----------

# Format quarter as a human-readable label, e.g. "Q3-2025"
date_df_silver = date_df_silver.withColumn("quarter", F.concat_ws("", F.concat(F.lit("Q"), F.col("quarter"), F.lit("-"), F.col("year"))))

# COMMAND ----------

date_df_silver.show(5)

# COMMAND ----------

# Format week as a human-readable label, e.g. "Week32-2025"
date_df_silver = date_df_silver.withColumn("week_of_year", F.concat_ws("-", F.concat(F.lit("Week"), F.col("week_of_year"), F.lit("-"), F.col("year"))))


# COMMAND ----------

date_df_silver.show(5)

# COMMAND ----------

date_df_silver = date_df_silver.withColumnRenamed("week_of_year", "week")

# COMMAND ----------

date_df_silver.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.silver.slv_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Category

# COMMAND ----------

category_df_bronze = spark.table(f"{catalog_name}.bronze.brz_category")


# COMMAND ----------

category_df_bronze.show(5)

# COMMAND ----------

df_duplicated = category_df_bronze.groupBy("category_code").count().filter(F.col("count")>1)

# COMMAND ----------

display(df_duplicated)

# COMMAND ----------

category_df_silver = category_df_bronze.dropDuplicates(["category_code"])
display(category_df_silver)

# COMMAND ----------

# Normalize to uppercase to match brand and product category_code references
category_df_silver = category_df_silver.withColumn("category_code", F.upper(F.col("category_code")))
display(category_df_silver)

# COMMAND ----------

category_df_silver.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.silver.slv_category")

# COMMAND ----------
