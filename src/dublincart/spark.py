"""One place that builds the SparkSession and knows where every table lives."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LANDING = ROOT / "data" / "landing"
LAKE = ROOT / "data" / "lake"
# "delta" by default. Set DUBLINCART_FORMAT=parquet to run without the Delta Lake jars.
TABLE_FORMAT = os.environ.get("DUBLINCART_FORMAT", "delta")


def get_spark(app="dublincart", fmt=None):
    fmt = fmt or TABLE_FORMAT
    builder = (SparkSession.builder.appName(app).master("local[*]")
               .config("spark.sql.shuffle.partitions", "8")      # small data -> few partitions
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.session.timeZone", "Europe/Dublin"))
    if fmt == "delta":
        from delta import configure_spark_with_delta_pip
        builder = (builder
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog",
                           "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        builder = configure_spark_with_delta_pip(builder)        # downloads Delta jars once
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def table_path(layer, name):
    return str(LAKE / layer / name)


def write_table(df, layer, name, fmt=None, partition_by=None):
    writer = df.write.format(fmt or TABLE_FORMAT).mode("overwrite")
    if (fmt or TABLE_FORMAT) == "delta":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(table_path(layer, name))


def read_table(spark, layer, name, fmt=None):
    return spark.read.format(fmt or TABLE_FORMAT).load(table_path(layer, name))
