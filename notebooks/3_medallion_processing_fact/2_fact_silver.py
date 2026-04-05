# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze to Silver
# MAGIC Cleans and type-casts the raw order_items data:
# MAGIC - Deduplicates on (order_id, item_seq)
# MAGIC - Normalises quantity, unit_price, discount_pct, coupon_code, channel
# MAGIC - Parses two date/timestamp formats present in the source
# MAGIC - Strips currency/percent symbols and casts to numeric types

# COMMAND ----------

from pyspark.sql.types import StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = 'ecommerce'

# COMMAND ----------

df = spark.read.table(f'{catalog_name}.bronze.brz_order_items')
display(df.limit(5))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# (order_id, item_seq) is the natural composite key for a line item within an order
df = df.dropDuplicates(["order_id", "item_seq"])

# COMMAND ----------

df.select("quantity").distinct().show()

# COMMAND ----------

# Some quantities were entered as words (e.g. "Two" instead of 2) — normalise to integer
df = df.withColumn("quantity",
                   F.when(F.col("quantity")=="Two", 2)
                   .otherwise(F.col("quantity").cast("int"))
                   )

# COMMAND ----------

# Strip leading "$" before casting to double
df = df.withColumn(
    "unit_price",
    F.regexp_replace("unit_price", "[$]", "")
    .cast("double")
)


# COMMAND ----------

# Strip trailing "%" before casting to double (values represent percentages, e.g. 10.0 = 10%)
df = df.withColumn(
    "discount_pct",
    F.regexp_replace("discount_pct", "%", "").cast("double")
)

# COMMAND ----------

# Normalise coupon_code: treat the string "No Coupon" as a true NULL
df = df.withColumn(
    "coupon_code",
    F.when(F.col("coupon_code")=="No Coupon", None)
    .otherwise(F.col("coupon_code"))
)
# Normalise tax_amount: strip any non-numeric characters left by the source system and cast to double
df = df.withColumn(
    "tax_amount",
    F.lower(F.trim(F.col("coupon_code")))
)
# Standardise channel labels to consistent values
df = df.withColumn(
    "channel",
    F.when(F.col("channel")=="web", "website")
    .when(F.col("channel")=="app", "Mobile")
    .otherwise(F.col("channel"))
)

# COMMAND ----------

# Parse transaction date; source uses ISO format "yyyy-MM-dd"
df = df.withColumn(
    "dt",
    F.to_date("dt", "yyyy-MM-dd")
)

# COMMAND ----------

# Source data contains two timestamp formats — try the primary format first,
# fall back to the secondary format if the first parse returns null.
#   Primary:   "2025-08-01 22:53:52"  (yyyy-MM-dd HH:mm:ss)
#   Secondary: "01-08-2025 22:53"     (dd-MM-yyyy HH:mm)
df = df.withColumn(
    "order_ts",
    F.coalesce(
        F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp("order_ts", "dd-MM-yyyy HH:mm")
    )
)

# COMMAND ----------

df = df.withColumn(
    "item_seq",
    F.col("item_seq").cast("int")
)

# COMMAND ----------

# Final numeric cleanup for tax_amount: remove any remaining non-numeric characters and cast to double
df = df.withColumn(
    "tax_amount",
    F.regexp_replace(F.col("tax_amount"), r"[^0-9.\-]", "")
    .cast("double")
)


# COMMAND ----------

df = df.withColumn(
    "processed_time", F.current_timestamp()
)

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.write.format("delta")\
    .mode("overwrite")\
    .option("mergeSchema", "true")\
    .saveAsTable(f"{catalog_name}.silver.slv_order_items")

# COMMAND ----------
