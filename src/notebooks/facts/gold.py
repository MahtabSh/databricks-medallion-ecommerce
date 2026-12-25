# Databricks notebook source
# MAGIC %md
# MAGIC ## Facts: Silver to Gold
# MAGIC Calculates order metrics and currency conversion for the Gold fact table.

# COMMAND ----------

import sys
from pathlib import Path

for parent in (Path.cwd(), *Path.cwd().parents):
    if (parent / "src" / "transformations").is_dir():
        sys.path.insert(0, str(parent))
        break

from src.transformations.gold import build_fact_order_items

catalog_name = "ecommerce"

# COMMAND ----------

silver_order_items = spark.table(f"{catalog_name}.silver.slv_order_items")
gold_order_items = build_fact_order_items(silver_order_items, spark)

# COMMAND ----------

(
    gold_order_items.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable(f"{catalog_name}.gold.gld_fact_order_items")
)
