"""Unit tests for Gold fact calculations and FX contracts."""

from datetime import date, datetime

import pytest

from src.transformations.gold import build_fact_order_items


def make_order(spark, currency="USD", coupon="SAVE10"):
    return spark.createDataFrame(
        [
            (
                date(2025, 8, 1),
                datetime(2025, 8, 1, 22, 53),
                "O1",
                "C1",
                1,
                "P1",
                "website",
                coupon,
                currency,
                2,
                10.0,
                10.0,
                1.0,
            )
        ],
        "dt date, order_ts timestamp, order_id string, customer_id string, "
        "item_seq int, product_id string, channel string, coupon_code string, "
        "unit_price_currency string, quantity int, unit_price double, "
        "discount_pct double, tax_amount double",
    )


@pytest.mark.parametrize(
    ("currency", "expected_inr"),
    [("USD", 38), (" usd ", 38), ("INR", 19), ("XXX", None)],
)
def test_gold_amounts_and_currency(spark, currency, expected_inr):
    source = make_order(spark, currency)
    result = build_fact_order_items(source, spark, {"USD": 2.0, "INR": 1.0})
    row = result.first()
    assert row.gross_amount == pytest.approx(20.0)
    assert row.discount_amount == 2
    assert row.net_amount == pytest.approx(19.0)
    assert row.net_amount_inr == expected_inr
    assert row.date_id == 20250801
    assert row.transaction_id == "O1"
    assert row.seq_no == 1


@pytest.mark.parametrize(("coupon", "flag"), [("SAVE10", 1), (None, 0)])
def test_coupon_flag(spark, coupon, flag):
    row = build_fact_order_items(make_order(spark, coupon=coupon), spark).first()
    assert row.coupon_flag == flag


def test_empty_fx_mapping_does_not_fall_back_to_default_rates(spark):
    row = build_fact_order_items(make_order(spark), spark, {}).first()
    assert row.net_amount_inr is None
