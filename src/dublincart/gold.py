"""Gold layer: small, business-ready tables that dashboards and analysts query directly."""
from pyspark.sql import functions as F

from .spark import read_table, write_table


def daily_sales_by_area(orders, lines):
    delivered = orders.filter("status = 'DELIVERED'").select("order_id", "delivery_area")
    rev = lines.groupBy("order_id").agg(F.sum("line_amount").alias("basket_value"),
                                        F.sum("qty").alias("units"))
    return (rev.join(delivered, "order_id")
               .join(lines.select("order_id", "order_date").distinct(), "order_id")
               .groupBy("order_date", "delivery_area")
               .agg(F.countDistinct("order_id").alias("orders"),
                    F.sum("units").alias("units"),
                    F.sum("basket_value").alias("revenue"),
                    F.avg("basket_value").cast("decimal(10,2)").alias("avg_basket")))


def product_monthly(lines, products):
    return (lines.filter("status = 'DELIVERED'")
                 .withColumn("month", F.date_format("order_date", "yyyy-MM"))
                 .groupBy("month", "sku")
                 .agg(F.sum("qty").alias("units"), F.sum("line_amount").alias("revenue"),
                      F.countDistinct("order_id").alias("orders"))
                 .join(products.select("sku", "product_name", "category"), "sku"))


def customer_summary(orders, lines):
    delivered = orders.filter("status = 'DELIVERED'")
    spend = lines.filter("status = 'DELIVERED'").groupBy("order_id").agg(
        F.sum("line_amount").alias("basket_value"))
    s = (delivered.join(spend, "order_id")
                  .groupBy("customer_id")
                  .agg(F.count("order_id").alias("orders"),
                       F.sum("basket_value").alias("lifetime_revenue"),
                       F.min("order_date").alias("first_order_date"),
                       F.max("order_date").alias("last_order_date")))
    return s.withColumn("segment",
                        F.when(F.col("orders") >= 15, "Loyal")
                         .when(F.col("orders") >= 8, "Regular")
                         .otherwise("Occasional"))


def build(spark):
    orders = read_table(spark, "silver", "orders")
    lines = read_table(spark, "silver", "order_lines")
    products = read_table(spark, "silver", "products")
    tables = {"daily_sales_by_area": daily_sales_by_area(orders, lines),
              "product_monthly": product_monthly(lines, products),
              "customer_summary": customer_summary(orders, lines)}
    for name, df in tables.items():
        write_table(df, "gold", name)
    return {name: read_table(spark, "gold", name).count() for name in tables}
