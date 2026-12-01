"""Step 4b - Validate: Verify persisted Parquet and JDBC outputs against in-memory DataFrames and raw CSV."""
import os
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import CURATED, OUTPUT, RAW


def run(spark: SparkSession, fact: DataFrame, verbose: bool = True) -> DataFrame:
    """Run data quality checks on persisted curated Parquet and output warehouse."""
    chk = spark.read.parquet(os.path.join(CURATED, "fact_sales"))
    checks = []

    def add_check(name: str, expected, actual) -> None:
        checks.append((name, str(expected), str(actual), expected == actual))

    # 1. Row count
    add_check("Row count (memory vs Parquet)", fact.count(), chk.count())

    # 2. Column count
    add_check("Column count (memory vs Parquet)", len(fact.columns), len(chk.columns))

    # 3. Null primary keys
    add_check("Null order_id", 0, chk.filter(F.col("order_id").isNull()).count())
    add_check("Null order_item_id", 0, chk.filter(F.col("order_item_id").isNull()).count())

    # 4. Duplicate composite keys
    dup_keys = chk.groupBy("order_id", "order_item_id").count().filter("count > 1").count()
    add_check("Duplicate (order_id, order_item_id)", 0, dup_keys)

    # 5. Negative revenue
    add_check("Negative revenue rows", 0, chk.filter("revenue < 0").count())

    # 6. Revenue checksum (memory vs Parquet)
    s_mem = round(float(fact.agg(F.sum("revenue")).first()[0]), 2)
    s_parq = round(float(chk.agg(F.sum("revenue")).first()[0]), 2)
    add_check("Total revenue checksum (mem vs Parquet)", s_mem, s_parq)

    # 7. JDBC readback check
    q2_jdbc = (
        spark.read.format("jdbc")
        .option("url", f"jdbc:sqlite:{os.path.join(OUTPUT, 'warehouse.db')}")
        .option("dbtable", "q2_monthly_revenue")
        .option("driver", "org.sqlite.JDBC")
        .load()
    )
    add_check("JDBC q2_monthly_revenue non-empty", True, q2_jdbc.count() > 0)

    # 8. Cross-check total revenue against raw pandas calculation
    orders_pd = pd.read_csv(os.path.join(RAW, "orders.csv"), usecols=["order_id", "order_status", "order_purchase_timestamp", "order_delivered_customer_date"])
    orders_pd = orders_pd[orders_pd["order_status"] == "delivered"].drop_duplicates("order_id")
    orders_pd["p_ts"] = pd.to_datetime(orders_pd["order_purchase_timestamp"])
    orders_pd["d_ts"] = pd.to_datetime(orders_pd["order_delivered_customer_date"])
    orders_pd = orders_pd[orders_pd["d_ts"].isna() | (orders_pd["d_ts"] >= orders_pd["p_ts"])]

    items_pd = pd.read_csv(os.path.join(RAW, "order_items.csv"), usecols=["order_id", "order_item_id", "product_id", "price", "freight_value"])
    items_pd = items_pd.dropna(subset=["order_id", "order_item_id", "product_id", "price", "freight_value"])
    items_pd = items_pd.drop_duplicates(["order_id", "order_item_id"])
    # Apply the same business rules independently (no thresholds taken from Spark output)
    items_pd = items_pd[(items_pd["price"] > 0) & (items_pd["freight_value"] >= 0)]
    merged_pd = items_pd.merge(orders_pd[["order_id"]], on="order_id", how="inner")
    s_pd = round(float((merged_pd["price"] + merged_pd["freight_value"]).sum()), 2)
    add_check("Cross-check revenue (Spark vs Pandas)", s_pd, s_parq)

    report_df = pd.DataFrame(checks, columns=["kiem_tra", "mong_doi", "thuc_te", "dat"])
    if verbose:
        print("\n=== STEP 4B: DATA QUALITY VALIDATION ===")
        print(report_df.to_string(index=False))

    assert all(r[3] for r in checks), "Validation failed! Check report_df above."
    return report_df
