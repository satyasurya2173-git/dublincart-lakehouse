from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.dublincart import governance
from src.dublincart.silver import build_order_lines, standardise_area
from src.dublincart.spark import LAKE


def test_area_codes_are_standardised(spark):
    df = spark.createDataFrame([("d02",), ("Dublin 2",), ("D2",), ("D6W",), ("D24",), ("Cork",)], ["a"])
    got = [r[0] for r in df.select(standardise_area(F.col("a"))).collect()]
    assert got == ["D02", "D02", "D02", "D6W", "D24", None]


def test_bad_order_lines_are_rejected_not_lost(spark):
    orders = spark.createDataFrame(
        [("O1", date(2026, 1, 5), "DELIVERED",
          [{"sku": "A", "qty": 2, "unit_price": 1.5}, {"sku": "A", "qty": 0, "unit_price": 1.5},
           {"sku": "ZZZ", "qty": 1, "unit_price": 9.0}])],
        "order_id string, order_date date, status string, "
        "items array<struct<sku:string,qty:long,unit_price:double>>")
    products = spark.createDataFrame([("A",)], ["sku"])
    valid, rejected = build_order_lines(orders, products)
    assert valid.count() == 1 and rejected.count() == 2          # 3 in = 1 valid + 2 rejected
    assert valid.first()["line_amount"] == Decimal("3.00")


def test_every_role_has_an_explicit_decision_for_every_table():
    cov, pairs = governance.coverage()
    assert cov == 1.0 and pairs == len(governance.ROLES) * sum(map(len, governance.LAYERS.values()))


def test_marketing_cannot_see_raw_or_personal_data():
    assert governance.POLICY["bronze.customers"]["marketing"] == "DENY"
    assert governance.POLICY["silver.customers"]["marketing"] == "DENY"
    assert governance.POLICY["silver.customers"]["data_analyst"] == "MASKED"


lake_built = pytest.mark.skipif(not (LAKE / "gold").exists(), reason="run the pipeline first")


@lake_built
def test_gold_revenue_reconciles_to_silver(spark):
    from src.dublincart.spark import read_table
    lines = read_table(spark, "silver", "order_lines").filter("status = 'DELIVERED'")
    orders = read_table(spark, "silver", "orders").filter("status = 'DELIVERED'")
    silver_rev = lines.join(orders.select("order_id"), "order_id").agg(F.sum("line_amount")).first()[0]
    gold_rev = read_table(spark, "gold", "daily_sales_by_area").agg(F.sum("revenue")).first()[0]
    assert silver_rev == gold_rev


@lake_built
def test_masked_read_hides_personal_data_and_is_audited(spark):
    df = governance.governed_read(spark, "data_analyst", "silver.customers")
    assert df.filter(F.col("email") != "***MASKED***").count() == 0
    last = governance.AUDIT_LOG.read_text().splitlines()[-1]
    assert '"role": "data_analyst"' in last and '"decision": "MASKED"' in last
    with pytest.raises(governance.AccessDenied):
        governance.governed_read(spark, "finance", "bronze.orders")
