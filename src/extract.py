"""Step 1 - Extract: Read raw data from CSV, SQLite (JDBC), JSON, and Weather API JSON."""
import os
from typing import Dict
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from config import RAW

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True),
])

ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_item_id", IntegerType(), False),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("shipping_limit_date", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True),
])

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_unique_id", StringType(), True),
    StructField("customer_zip_code_prefix", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True),
])

PAYMENTS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("payment_sequential", IntegerType(), True),
    StructField("payment_type", StringType(), True),
    StructField("payment_installments", IntegerType(), True),
    StructField("payment_value", DoubleType(), True),
])

CATEGORY_TRANSLATION_SCHEMA = StructType([
    StructField("product_category_name", StringType(), True),
    StructField("product_category_name_english", StringType(), True),
])

GEOLOCATION_SCHEMA = StructType([
    StructField("geolocation_zip_code_prefix", StringType(), True),
    StructField("geolocation_lat", DoubleType(), True),
    StructField("geolocation_lng", DoubleType(), True),
    StructField("geolocation_city", StringType(), True),
    StructField("geolocation_state", StringType(), True),
])


def _read_csv(spark: SparkSession, filename: str, schema: StructType) -> DataFrame:
    path = os.path.join(RAW, filename)
    return (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(path)
    )


def _read_jdbc(spark: SparkSession, table: str) -> DataFrame:
    db_path = os.path.join(RAW, "shop.db")
    return (
        spark.read.format("jdbc")
        .option("url", f"jdbc:sqlite:{db_path}")
        .option("dbtable", table)
        .option("driver", "org.sqlite.JDBC")
        .load()
    )


def run(spark: SparkSession, verbose: bool = True) -> Dict[str, DataFrame]:
    """Extract all raw sources into Spark DataFrames without modifying data."""
    orders_raw = _read_csv(spark, "orders.csv", ORDERS_SCHEMA)
    order_items_raw = _read_csv(spark, "order_items.csv", ORDER_ITEMS_SCHEMA)
    customers_raw = _read_csv(spark, "customers.csv", CUSTOMERS_SCHEMA)
    payments_raw = _read_csv(spark, "payments.csv", PAYMENTS_SCHEMA)
    translation_raw = _read_csv(spark, "category_translation.csv", CATEGORY_TRANSLATION_SCHEMA)
    geolocation_raw = _read_csv(spark, "geolocation.csv", GEOLOCATION_SCHEMA)

    products_raw = _read_jdbc(spark, "products")
    sellers_raw = _read_jdbc(spark, "sellers")

    reviews_raw = (
        spark.read
        .option("multiLine", True)
        .json(os.path.join(RAW, "reviews.json"))
    )
    weather_raw = (
        spark.read
        .option("multiLine", True)
        .json(os.path.join(RAW, "weather.json"))
    )

    raw_dfs = {
        "orders": orders_raw,
        "order_items": order_items_raw,
        "customers": customers_raw,
        "payments": payments_raw,
        "category_translation": translation_raw,
        "geolocation": geolocation_raw,
        "products": products_raw,
        "sellers": sellers_raw,
        "reviews": reviews_raw,
        "weather": weather_raw,
    }

    if verbose:
        print("\n=== STEP 1: EXTRACT SUMMARY ===")
        source_meta = {
            "orders": ("CSV", f"{RAW}/orders.csv"),
            "order_items": ("CSV", f"{RAW}/order_items.csv"),
            "customers": ("CSV", f"{RAW}/customers.csv"),
            "payments": ("CSV", f"{RAW}/payments.csv"),
            "category_translation": ("CSV", f"{RAW}/category_translation.csv"),
            "geolocation": ("CSV", f"{RAW}/geolocation.csv"),
            "products": ("SQLite JDBC", f"{RAW}/shop.db:products"),
            "sellers": ("SQLite JDBC", f"{RAW}/shop.db:sellers"),
            "reviews": ("JSON", f"{RAW}/reviews.json"),
            "weather": ("API JSON", f"{RAW}/weather.json"),
        }
        import pandas as pd
        summary_rows = []
        for name, df in raw_dfs.items():
            fmt, path = source_meta[name]
            cnt = df.count()
            cols = len(df.columns)
            summary_rows.append((name, fmt, path, cnt, cols))
        print(pd.DataFrame(summary_rows, columns=["source", "format", "path", "rows", "columns"]).to_string(index=False))

    return raw_dfs
