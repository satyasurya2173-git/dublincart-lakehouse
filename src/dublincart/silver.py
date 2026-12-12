"""Silver layer: cleaned, typed, de-duplicated, conformed data at its natural grain."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .spark import read_table, write_table


def standardise_area(col):
    """'d02', 'Dublin 2', 'D2' -> 'D02'.  'D6W' stays 'D6W'."""
    c = F.upper(F.trim(col))
    c = F.regexp_replace(c, r"^DUBLIN\s*", "D")
    num = F.regexp_extract(c, r"^D(\d+)(W?)$", 1)
    suffix = F.regexp_extract(c, r"^D(\d+)(W?)$", 2)
    padded = F.when(suffix == "W", num).otherwise(F.lpad(num, 2, "0"))   # D6W has no zero
    return F.when(num != "", F.concat(F.lit("D"), padded, suffix)).otherwise(F.lit(None))


def build_customers(spark):
    df = read_table(spark, "bronze", "customers")
    return (df.select(
                "customer_id", "first_name", "email", "phone",
                F.to_date("signup_date").alias("signup_date"),
                standardise_area(F.col("home_area")).alias("home_area"))
              .dropDuplicates(["customer_id"]))


def build_products(spark):
    df = read_table(spark, "bronze", "products")
    return df.select("sku", "product_name", "category",
                     F.col("list_price").cast("decimal(10,2)").alias("list_price"))


def build_orders(spark):
    """Keep only the latest version of each order (re-sent orders carry a newer timestamp)."""
    df = read_table(spark, "bronze", "orders")
    latest = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc())
    return (df.withColumn("order_ts", F.to_timestamp("order_ts"))
              .withColumn("_rn", F.row_number().over(latest))
              .filter("_rn = 1").drop("_rn")
              .select("order_id", "customer_id", "order_ts",
                      F.to_date("order_ts").alias("order_date"),
                      standardise_area(F.col("delivery_area")).alias("delivery_area"),
                      "status", F.col("payment.method").alias("payment_method"),
                      F.col("payment.amount").cast("decimal(12,2)").alias("payment_amount"),
                      "items"))


def build_order_lines(orders, products):
    """One row per item: explode the nested items array, drop bad lines."""
    lines = (orders.select("order_id", "order_date", "status", F.posexplode("items").alias("line_no", "item"))
                   .select("order_id", "order_date", "status", (F.col("line_no") + 1).alias("line_no"),
                           F.col("item.sku").alias("sku"), F.col("item.qty").cast("int").alias("qty"),
                           F.col("item.unit_price").cast("decimal(10,2)").alias("unit_price")))
    valid = lines.filter("qty > 0").join(products.select("sku"), "sku", "left_semi")
    rejected = lines.join(valid.select("order_id", "line_no"), ["order_id", "line_no"], "left_anti")
    valid = valid.withColumn("line_amount", (F.col("qty") * F.col("unit_price")).cast("decimal(12,2)"))
    return valid, rejected


def build(spark):
    customers, products = build_customers(spark), build_products(spark)
    orders = build_orders(spark)
    lines, rejected = build_order_lines(orders, products)
    write_table(customers, "silver", "customers")
    write_table(products, "silver", "products")
    write_table(orders.drop("items"), "silver", "orders")
    write_table(lines, "silver", "order_lines")
    write_table(rejected, "silver", "rejected_order_lines")
    return {"customers": customers.count(), "products": products.count(),
            "orders": orders.count(), "order_lines": lines.count(), "rejected_lines": rejected.count()}
