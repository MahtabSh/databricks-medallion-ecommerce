import pytest

from src.transformations.gold import build_fact_order_items
from src.transformations.silver import clean_order_items


@pytest.mark.integration
def test_order_item_flows_from_bronze_shape_to_gold_metrics(spark):
    bronze = spark.createDataFrame(
        [
            (
                "2025-08-01",
                "2025-08-01 22:53:52",
                "C1",
                "O1",
                "1",
                "P1",
                "2",
                "USD",
                "$10.00",
                "10%",
                "$1.00",
                "app",
                "SAVE10",
            )
        ],
        [
            "dt",
            "order_ts",
            "customer_id",
            "order_id",
            "item_seq",
            "product_id",
            "quantity",
            "unit_price_currency",
            "unit_price",
            "discount_pct",
            "tax_amount",
            "channel",
            "coupon_code",
        ],
    )

    silver = clean_order_items(bronze)
    row = build_fact_order_items(silver, spark, {"USD": 2.0}).first()

    assert row.date_id == 20250801
    assert row.transaction_id == "O1"
    assert row.channel == "Mobile"
    assert row.coupon_flag == 1
    assert row.gross_amount == 20.0
    assert row.discount_amount == 2
    assert row.net_amount == 19.0
    assert row.net_amount_inr == 38
