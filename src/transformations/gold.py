"""Silver-to-Gold DataFrame transformations."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FX_RATES_TO_INR = {
    "INR": 1.00,
    "AED": 24.18,
    "AUD": 57.55,
    "CAD": 62.93,
    "GBP": 117.98,
    "SGD": 68.18,
    "USD": 88.29,
}


def build_fact_order_items(
    df: DataFrame,
    spark: SparkSession,
    fx_rates: dict[str, float] | None = None,
) -> DataFrame:
    """Calculate Gold order metrics and convert net amounts to INR."""
    rates = FX_RATES_TO_INR if fx_rates is None else fx_rates
    rates_df = spark.createDataFrame(
        [(currency, float(rate)) for currency, rate in rates.items()],
        "currency string, inr_rate double",
    )

    enriched = (
        df.withColumn("gross_amount", F.col("quantity") * F.col("unit_price"))
        .withColumn(
            "discount_amount",
            F.ceil(F.col("gross_amount") * (F.col("discount_pct") / 100.0)),
        )
        .withColumn(
            "sale_amount",
            F.col("gross_amount") - F.col("discount_amount") + F.col("tax_amount"),
        )
        .withColumn("date_id", F.date_format(F.col("dt"), "yyyyMMdd").cast("int"))
        .withColumn(
            "coupon_flag",
            F.when(F.col("coupon_code").isNotNull(), F.lit(1)).otherwise(F.lit(0)),
        )
        .join(
            F.broadcast(rates_df),
            rates_df.currency == F.upper(F.trim(F.col("unit_price_currency"))),
            "left",
        )
        .withColumn("sale_amount_inr", F.ceil(F.col("sale_amount") * F.col("inr_rate")))
    )

    return enriched.select(
        "date_id",
        F.col("dt").alias("transaction_date"),
        F.col("order_ts").alias("transaction_ts"),
        F.col("order_id").alias("transaction_id"),
        "customer_id",
        F.col("item_seq").alias("seq_no"),
        "product_id",
        "channel",
        "coupon_code",
        "coupon_flag",
        "unit_price_currency",
        "quantity",
        "unit_price",
        "gross_amount",
        F.col("discount_pct").alias("discount_percent"),
        "discount_amount",
        "tax_amount",
        F.col("sale_amount").alias("net_amount"),
        F.col("sale_amount_inr").alias("net_amount_inr"),
    )
