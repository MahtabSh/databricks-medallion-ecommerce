"""Regression and edge-case tests for the Silver data contracts."""

import pytest
from pyspark.testing.utils import assertDataFrameEqual

from src.transformations.silver import (
    clean_brands,
    clean_categories,
    clean_customers,
    clean_order_items,
    clean_products,
)


@pytest.mark.parametrize(
    ("code", "corrected"),
    [("GROCERY", "GRCY"), ("BOOKS", "BKS"), ("TOYS", "TOY")],
)
def test_clean_brands_normalizes_codes(spark, code, corrected):
    source = spark.createDataFrame(
        [(" BR-1 ", " Brand One ", code)],
        "brand_code string, brand_name string, category_code string",
    )
    expected = spark.createDataFrame([("BR1", "Brand One", corrected)], source.schema)
    assertDataFrameEqual(clean_brands(source), expected)


def test_categories_deduplicate_after_normalization(spark):
    source = spark.createDataFrame(
        [("toy", "Toys"), ("TOY", "Toys"), (" toy ", "Toys")],
        "category_code string, category_name string",
    )
    expected = spark.createDataFrame([("TOY", "Toys")], source.schema)
    assertDataFrameEqual(clean_categories(source), expected)


def test_customers_drop_missing_id_and_fill_phone(spark):
    source = spark.createDataFrame(
        [("C1", None), (None, "555")],
        "customer_id string, phone string",
    )
    expected = spark.createDataFrame([("C1", "Not Available")], source.schema)
    assertDataFrameEqual(clean_customers(source), expected)


def test_products_fill_missing_rating(spark):
    source = spark.createDataFrame(
        [("305g", "22,2", "toy", "br-1", "Coton", None)],
        "weight_grams string, length_cm string, category_code string, "
        "brand_code string, material string, rating_count int",
    )
    row = clean_products(source).first()
    assert row.rating_count == 0


ORDER_SCHEMA = (
    "dt string, order_ts string, customer_id string, order_id string, "
    "item_seq string, product_id string, quantity string, "
    "unit_price_currency string, unit_price string, discount_pct string, "
    "tax_amount string, channel string, coupon_code string"
)


def test_order_item_keys_deduplicate_after_cast(spark):
    common = ("2025-08-01", "2025-08-01 22:53:52", "C1", "O1")
    suffix = ("P1", "2", "USD", "$10.00", "10%", "$1.00", "app", "SAVE10")
    source = spark.createDataFrame(
        [common + ("1",) + suffix, common + ("01",) + suffix], ORDER_SCHEMA
    )
    actual = clean_order_items(source)
    assert actual.count() == 1
    assert actual.first().item_seq == 1


def test_invalid_order_timestamp_produces_null(spark):
    source = spark.createDataFrame(
        [
            (
                "2025-08-01",
                "not-a-timestamp",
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
                None,
            )
        ],
        ORDER_SCHEMA,
    )
    row = clean_order_items(source).first()
    assert row.order_ts is None


def test_empty_order_input_preserves_output_schema(spark):
    source = spark.createDataFrame([], ORDER_SCHEMA)
    actual = clean_order_items(source)
    assert actual.count() == 0
    assert actual.schema["item_seq"].dataType.simpleString() == "int"
    assert actual.schema["dt"].dataType.simpleString() == "date"
    assert actual.schema["order_ts"].dataType.simpleString() == "timestamp"
    assert actual.schema["unit_price"].dataType.simpleString() == "double"
