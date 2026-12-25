from datetime import date

import pytest

from src.transformations.silver import clean_dates, clean_order_items, clean_products


def test_clean_products_normalizes_source_anomalies(spark):
    source = spark.createDataFrame(
        [("305g", "22,2", "toy", "br-1", "Coton", -7)],
        [
            "weight_grams",
            "length_cm",
            "category_code",
            "brand_code",
            "material",
            "rating_count",
        ],
    )

    row = clean_products(source).first()

    assert row.weight_grams == 305
    assert row.length_cm == pytest.approx(22.2)
    assert row.category_code == "TOY"
    assert row.brand_code == "BR-1"
    assert row.material == "Cotton"
    assert row.rating_count == 7


def test_clean_dates_parses_labels_and_removes_duplicates(spark):
    source = spark.createDataFrame(
        [
            ("01-08-2025", 2025, "FRIDAY", 3, -31),
            ("01-08-2025", 2025, "FRIDAY", 3, -31),
        ],
        ["date", "year", "day_name", "quarter", "week_of_year"],
    )

    rows = clean_dates(source).collect()

    assert len(rows) == 1
    assert rows[0].date == date(2025, 8, 1)
    assert rows[0].day_name == "Friday"
    assert rows[0].quarter == "Q3-2025"
    assert rows[0].week == "Week31-2025"


def test_clean_order_items_preserves_and_parses_tax_amount(spark):
    source = spark.createDataFrame(
        [
            (
                "2025-08-01",
                "01-08-2025 22:53",
                "C1",
                "O1",
                "1",
                "P1",
                "Two",
                "USD",
                "$11.50",
                "10%",
                "$1.25",
                "web",
                "No Coupon",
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

    row = clean_order_items(source).first()

    assert row.quantity == 2
    assert row.unit_price == 11.5
    assert row.discount_pct == 10.0
    assert row.tax_amount == 1.25
    assert row.channel == "website"
    assert row.coupon_code is None
