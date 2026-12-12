"""Bronze layer: land the raw data as-is, plus metadata saying where and when it came from.

Nothing is cleaned here. Bronze is the replayable record of what the sources sent.
"""
from pyspark.sql import functions as F

from .spark import LANDING, write_table


def _with_metadata(df):
    return (df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.input_file_name()))


def ingest(spark):
    customers = spark.read.option("header", True).csv(str(LANDING / "customers.csv"))
    products = spark.read.option("header", True).csv(str(LANDING / "products.csv"))
    orders = spark.read.json(str(LANDING / "orders" / "*.jsonl"))   # schema inferred from JSON

    counts = {}
    for name, df in [("customers", customers), ("products", products), ("orders", orders)]:
        df = _with_metadata(df)
        write_table(df, "bronze", name)
        counts[name] = df.count()
    return counts
