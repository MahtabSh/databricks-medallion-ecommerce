"""Bronze-to-Silver DataFrame transformations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATEGORY_CODE_CORRECTIONS = {
    "GROCERY": "GRCY",
    "BOOKS": "BKS",
    "TOYS": "TOY",
}


def clean_brands(df: DataFrame) -> DataFrame:
    """Normalize brand labels and category codes."""
    return (
        df.withColumn("brand_name", F.trim(F.col("brand_name")))
        .withColumn(
            "brand_code",
            F.regexp_replace(F.col("brand_code"), r"[^A-Za-z0-9]", ""),
        )
        .replace(CATEGORY_CODE_CORRECTIONS, subset=["category_code"])
    )


def clean_products(df: DataFrame) -> DataFrame:
    """Normalize product measurements, codes, materials, and ratings."""
    return (
        df.withColumn(
            "weight_grams",
            F.regexp_replace(F.col("weight_grams"), "g", "").cast("int"),
        )
        .withColumn(
            "length_cm",
            F.regexp_replace(F.col("length_cm"), ",", ".").cast("float"),
        )
        .withColumn("category_code", F.upper(F.col("category_code")))
        .withColumn("brand_code", F.upper(F.col("brand_code")))
        .withColumn(
            "material",
            F.when(F.col("material") == "Coton", "Cotton")
            .when(F.col("material") == "Alumium", "Aluminum")
            .when(F.col("material") == "Ruber", "Rubber")
            .otherwise(F.col("material")),
        )
        .withColumn("rating_count", F.coalesce(F.abs(F.col("rating_count")), F.lit(0)))
    )


def clean_customers(df: DataFrame) -> DataFrame:
    """Discard unidentifiable customers and fill optional phone values."""
    return df.dropna(subset=["customer_id"]).fillna("Not Available", subset=["phone"])


def clean_dates(df: DataFrame) -> DataFrame:
    """Parse and deduplicate dates, then create readable period labels."""
    return (
        df.withColumn("date", F.to_date(F.col("date"), "dd-MM-yyyy"))
        .dropDuplicates(["date"])
        .withColumn("day_name", F.initcap(F.col("day_name")))
        .withColumn("week_of_year", F.abs(F.col("week_of_year")))
        .withColumn(
            "quarter",
            F.concat(F.lit("Q"), F.col("quarter"), F.lit("-"), F.col("year")),
        )
        .withColumn(
            "week",
            F.concat(F.lit("Week"), F.col("week_of_year"), F.lit("-"), F.col("year")),
        )
        .drop("week_of_year")
    )


def clean_categories(df: DataFrame) -> DataFrame:
    """Deduplicate and normalize category codes."""
    return df.withColumn("category_code", F.upper(F.trim(F.col("category_code")))).dropDuplicates(
        ["category_code"]
    )


def clean_order_items(df: DataFrame) -> DataFrame:
    """Normalize types and source-system anomalies in order line items."""
    return (
        df.withColumn("item_seq", F.col("item_seq").cast("int"))
        .dropDuplicates(["order_id", "item_seq"])
        .withColumn(
            "quantity",
            F.when(F.lower(F.trim(F.col("quantity"))) == "two", F.lit(2)).otherwise(
                F.col("quantity").cast("int")
            ),
        )
        .withColumn(
            "unit_price",
            F.regexp_replace(F.col("unit_price"), r"[$]", "").cast("double"),
        )
        .withColumn(
            "discount_pct",
            F.regexp_replace(F.col("discount_pct"), "%", "").cast("double"),
        )
        .withColumn(
            "coupon_code",
            F.when(F.col("coupon_code") == "No Coupon", F.lit(None)).otherwise(
                F.col("coupon_code")
            ),
        )
        .withColumn(
            "tax_amount",
            F.regexp_replace(F.col("tax_amount"), r"[^0-9.\-]", "").cast("double"),
        )
        .withColumn(
            "channel",
            F.when(F.col("channel") == "web", "website")
            .when(F.col("channel") == "app", "Mobile")
            .otherwise(F.col("channel")),
        )
        .withColumn("dt", F.to_date(F.col("dt"), "yyyy-MM-dd"))
        .withColumn(
            "order_ts",
            F.coalesce(
                F.try_to_timestamp(F.col("order_ts"), F.lit("yyyy-MM-dd HH:mm:ss")),
                F.try_to_timestamp(F.col("order_ts"), F.lit("dd-MM-yyyy HH:mm")),
            ),
        )
        .withColumn("processed_time", F.current_timestamp())
    )
