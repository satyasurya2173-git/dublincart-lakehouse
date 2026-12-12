"""Measure analytics query latency: querying raw landing files vs querying the Gold layer.

Each business question is answered both ways, the answers are checked to be identical, and
each version is timed 5 times (after a warm-up run). We report the median.
"""
import json
import statistics
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from .silver import standardise_area
from .spark import LANDING, ROOT, get_spark, read_table

MONTH = "2026-06"


def raw_lines(spark):
    """What an analyst must do on raw files: parse JSON, de-duplicate, explode, clean."""
    orders = spark.read.json(str(LANDING / "orders" / "*.jsonl"))
    products = spark.read.option("header", True).csv(str(LANDING / "products.csv"))
    w = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc())
    orders = (orders.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
                    .withColumn("order_date", F.to_date(F.to_timestamp("order_ts")))
                    .withColumn("delivery_area", standardise_area(F.col("delivery_area"))))
    lines = (orders.select("order_id", "customer_id", "order_date", "delivery_area", "status",
                           F.explode("items").alias("i"))
                   .select("*", F.col("i.sku").alias("sku"), F.col("i.qty").cast("int").alias("qty"),
                           F.col("i.unit_price").cast("decimal(10,2)").alias("unit_price"))
                   .filter("qty > 0").join(products.select("sku", "product_name"), "sku")
                   .withColumn("line_amount", (F.col("qty") * F.col("unit_price")).cast("decimal(12,2)")))
    return lines.filter("status = 'DELIVERED'")


# --- Q1: revenue by delivery area over the last 90 days -------------------------------------
def q1_raw(spark):
    l = raw_lines(spark)
    end = l.agg(F.max("order_date")).first()[0]
    return (l.filter(F.col("order_date") > F.date_sub(F.lit(end), 90))
             .groupBy("delivery_area").agg(F.sum("line_amount").alias("revenue"))
             .orderBy("delivery_area").collect())


def q1_gold(spark):
    g = read_table(spark, "gold", "daily_sales_by_area")
    end = g.agg(F.max("order_date")).first()[0]
    return (g.filter(F.col("order_date") > F.date_sub(F.lit(end), 90))
             .groupBy("delivery_area").agg(F.sum("revenue").alias("revenue"))
             .orderBy("delivery_area").collect())


# --- Q2: top 10 products by revenue in one month ----------------------------------------------
def q2_raw(spark):
    return (raw_lines(spark).filter(F.date_format("order_date", "yyyy-MM") == MONTH)
            .groupBy("sku").agg(F.sum("line_amount").alias("revenue"))
            .orderBy(F.desc("revenue"), "sku").limit(10).collect())


def q2_gold(spark):
    return (read_table(spark, "gold", "product_monthly").filter(F.col("month") == MONTH)
            .select("sku", "revenue").orderBy(F.desc("revenue"), "sku").limit(10).collect())


# --- Q3: how many customers have 8+ delivered orders, and their revenue share ------------------
def q3_raw(spark):
    per_cust = (raw_lines(spark).groupBy("customer_id")
                .agg(F.countDistinct("order_id").alias("orders"), F.sum("line_amount").alias("rev")))
    r = per_cust.agg(F.sum(F.when(F.col("orders") >= 8, 1).otherwise(0)).alias("n"),
                     (F.sum(F.when(F.col("orders") >= 8, F.col("rev")).otherwise(0))
                      / F.sum("rev")).alias("share")).first()
    return [(r["n"], round(float(r["share"]), 6))]


def q3_gold(spark):
    g = read_table(spark, "gold", "customer_summary")
    r = g.agg(F.sum(F.when(F.col("orders") >= 8, 1).otherwise(0)).alias("n"),
              (F.sum(F.when(F.col("orders") >= 8, F.col("lifetime_revenue")).otherwise(0))
               / F.sum("lifetime_revenue")).alias("share")).first()
    return [(r["n"], round(float(r["share"]), 6))]


def _time(fn, spark, runs=5):
    fn(spark)                                     # warm-up (JVM, file listing caches)
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn(spark)
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def main():
    spark = get_spark("benchmark")
    results = []
    for name, raw_fn, gold_fn in [("Q1 revenue by area, last 90 days", q1_raw, q1_gold),
                                  ("Q2 top 10 products in a month", q2_raw, q2_gold),
                                  ("Q3 repeat customers and revenue share", q3_raw, q3_gold)]:
        assert [tuple(r) for r in raw_fn(spark)] == [tuple(r) for r in gold_fn(spark)], \
            f"{name}: raw and gold answers differ"
        raw_s, gold_s = _time(raw_fn, spark), _time(gold_fn, spark)
        results.append({"query": name, "raw_seconds": round(raw_s, 3),
                        "gold_seconds": round(gold_s, 3),
                        "latency_reduction_pct": round(100 * (1 - gold_s / raw_s), 1)})
        print(results[-1])
    total_raw = sum(r["raw_seconds"] for r in results)
    total_gold = sum(r["gold_seconds"] for r in results)
    summary = {"queries": results, "total_raw_seconds": round(total_raw, 3),
               "total_gold_seconds": round(total_gold, 3),
               "overall_latency_reduction_pct": round(100 * (1 - total_gold / total_raw), 1)}
    (ROOT / "docs" / "benchmark_results.json").write_text(json.dumps(summary, indent=2))
    print(f"Overall: {total_raw:.2f}s -> {total_gold:.2f}s "
          f"({summary['overall_latency_reduction_pct']}% lower latency)")


if __name__ == "__main__":
    main()
