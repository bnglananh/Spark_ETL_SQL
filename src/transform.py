"""Step 2 - Transform: Profile, clean, deduplicate, flatten JSON, join, and derive columns."""
from typing import Dict, List, Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAIN_THRESHOLD_MM = 1.0


def null_report(df: DataFrame) -> DataFrame:
    """Compute percentage of null values per column."""
    total = df.count()
    if total == 0:
        return df.limit(0)
    return df.select([
        F.round(F.sum(F.col(c).isNull().cast("int")) / F.lit(total) * 100.0, 2).alias(c)
        for c in df.columns
    ])


def run(
    spark: SparkSession,
    raw: Dict[str, DataFrame],
    verbose: bool = True,
) -> Tuple[DataFrame, Dict[str, DataFrame], DataFrame]:
    """Clean, standardize, join sources into curated fact_sales and dimension tables."""
    log: List[Tuple[str, str, int, int, str]] = []

    def record(table: str, step: str, before: int, after: int, reason: str) -> int:
        log.append((table, step, before, after, reason))
        return after

    if verbose:
        print("\n=== STEP 2: PROFILING (NULL % IN ORDERS) ===")
        null_report(raw["orders"]).show(truncate=False)
        raw["orders"].groupBy("order_status").count().orderBy(F.desc("count")).show()

    # 1. Orders: parse timestamps, drop missing keys, deduplicate, filter invalid dates & delivered
    orders = (
        raw["orders"]
        .withColumn("purchase_ts", F.to_timestamp("order_purchase_timestamp", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("approved_ts", F.to_timestamp("order_approved_at", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("delivered_ts", F.to_timestamp("order_delivered_customer_date", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("estimated_ts", F.to_timestamp("order_estimated_delivery_date", "yyyy-MM-dd HH:mm:ss"))
        .drop(
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        )
    )

    n0 = orders.count()
    orders = orders.dropna(subset=["order_id", "customer_id", "purchase_ts"])
    n0 = record("orders", "dropna_keys", n0, orders.count(), "Bo don thieu khoa chinh hoac ngay mua")

    orders = orders.dropDuplicates(["order_id"])
    n0 = record("orders", "dropDuplicates", n0, orders.count(), "Loai trung order_id")

    orders = orders.filter(F.col("delivered_ts").isNull() | (F.col("delivered_ts") >= F.col("purchase_ts")))
    n0 = record("orders", "filter_valid_dates", n0, orders.count(), "Loai ngay giao < ngay dat")

    orders = orders.filter(F.col("order_status") == "delivered").cache()
    record("orders", "filter_delivered", n0, orders.count(), "Chi giu don da giao (delivered) de tinh doanh thu va thoi gian giao")

    # 2. Order Items: dropna, dedup composite key, quantile outlier filter
    order_items = raw["order_items"]
    n_oi = order_items.count()
    order_items = order_items.dropna(subset=["order_id", "order_item_id", "product_id", "price", "freight_value"])
    n_oi = record("order_items", "dropna_keys", n_oi, order_items.count(), "Bo dong hang thieu khoa hoac gia")

    order_items = order_items.dropDuplicates(["order_id", "order_item_id"])
    n_oi = record("order_items", "dropDuplicates", n_oi, order_items.count(), "Loai trung (order_id, order_item_id)")

    # Only drop truly invalid rows; expensive items are real sales, so flag them instead of dropping
    order_items = order_items.filter((F.col("price") > 0) & (F.col("freight_value") >= 0))
    n_oi = record(
        "order_items",
        "filter_invalid_values",
        n_oi,
        order_items.count(),
        "Loai gia <= 0 va phi van chuyen am",
    )

    q99_price = order_items.approxQuantile("price", [0.99], 0.001)[0]
    order_items = order_items.withColumn(
        "is_price_outlier", F.when(F.col("price") > q99_price, 1).otherwise(0)
    ).cache()
    n_outlier = order_items.filter(F.col("is_price_outlier") == 1).count()
    record(
        "order_items",
        "flag_price_outliers",
        n_oi,
        n_oi,
        f"Gan co is_price_outlier cho {n_outlier} dong gia > q99 ({q99_price:.2f}), khong xoa",
    )

    # 3. Products: join category_translation, normalize category text
    translation = raw["category_translation"]
    first_col = translation.columns[0]
    if first_col != "product_category_name":
        translation = translation.withColumnRenamed(first_col, "product_category_name")

    products = (
        raw["products"]
        .dropDuplicates(["product_id"])
        .join(F.broadcast(translation), "product_category_name", "left")
        .withColumn(
            "category",
            F.coalesce(
                F.col("product_category_name_english"),
                F.col("product_category_name"),
                F.lit("unknown"),
            ),
        )
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("category", F.regexp_replace(F.col("category"), r"\s+", "_"))
        .select(
            "product_id",
            "category",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
    )

    # 4. Customers & Sellers: deduplicate and standardize state/city text
    customers = (
        raw["customers"]
        .dropDuplicates(["customer_id"])
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
        .withColumn("customer_city", F.lower(F.trim(F.col("customer_city"))))
    )

    sellers = (
        raw["sellers"]
        .dropDuplicates(["seller_id"])
        .withColumn("seller_state", F.upper(F.trim(F.col("seller_state"))))
        .withColumn("seller_city", F.lower(F.trim(F.col("seller_city"))))
    )

    # 5. Geolocation (~1M rows): aggregate by zip_code_prefix to prevent join explosion
    n_geo = raw["geolocation"].count()
    geo_agg = (
        raw["geolocation"]
        .dropna(subset=["geolocation_zip_code_prefix"])
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            F.round(F.avg("geolocation_lat"), 4).alias("geo_lat"),
            F.round(F.avg("geolocation_lng"), 4).alias("geo_lng"),
        )
    )
    record("geolocation", "groupby_zip_prefix", n_geo, geo_agg.count(), "Gop ~1M dong toa do theo ma buu chinh de tranh nhan ban khi join")

    # 6. Reviews JSON: aggregate by order_id to prevent join explosion
    n_rev = raw["reviews"].count()
    reviews_agg = (
        raw["reviews"]
        .dropna(subset=["order_id"])
        .groupBy("order_id")
        .agg(
            F.round(F.avg(F.col("review_score").cast("double")), 2).alias("review_score"),
            F.count("review_id").alias("review_count"),
        )
    )
    record("reviews", "groupby_order_id", n_rev, reviews_agg.count(), "Gop danh gia theo order_id de tranh nhan ban dong")

    # 7. Payments: keep clean table for payment analysis (not joined to item-level fact to avoid double counting)
    payments = (
        raw["payments"]
        .dropna(subset=["order_id", "payment_type", "payment_value"])
        .filter(F.col("payment_value") >= 0)
        .withColumn("payment_type", F.lower(F.trim(F.col("payment_type"))))
    )

    # 8. Weather API JSON: flatten nested arrays
    weather = (
        raw["weather"]
        .select(
            F.explode(
                F.arrays_zip("daily.time", "daily.temperature_2m_max", "daily.precipitation_sum")
            ).alias("w")
        )
        .select(
            F.to_date(F.col("w.time")).alias("weather_date"),
            F.col("w.temperature_2m_max").cast("double").alias("temp_max"),
            F.col("w.precipitation_sum").cast("double").alias("rain_mm"),
        )
        .dropna(subset=["weather_date"])
        .dropDuplicates(["weather_date"])
    )

    # 9. Join all sources into fact_sales
    fact = (
        orders.select("order_id", "customer_id", "order_status", "purchase_ts", "delivered_ts", "estimated_ts")
        .join(order_items, "order_id", "inner")
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .join(
            customers.select("customer_id", "customer_unique_id", "customer_state", "customer_city", "customer_zip_code_prefix"),
            "customer_id",
            "left",
        )
        .join(F.broadcast(sellers.select("seller_id", "seller_state")), "seller_id", "left")
        .join(reviews_agg.select("order_id", "review_score"), "order_id", "left")
        # Weather is measured in Sao Paulo city, so it is only attached to orders from state SP
        .join(
            F.broadcast(weather),
            (F.to_date("purchase_ts") == weather.weather_date) & (F.col("customer_state") == "SP"),
            "left",
        )
        .join(
            geo_agg,
            customers.customer_zip_code_prefix == geo_agg.geolocation_zip_code_prefix,
            "left",
        )
        .drop("geolocation_zip_code_prefix", "weather_date")
    )

    # 10. Derived columns
    fact = (
        fact
        .withColumn("revenue", F.round(F.col("price") + F.col("freight_value"), 2))
        .withColumn("order_month", F.date_format("purchase_ts", "yyyy-MM"))
        .withColumn("order_year", F.year("purchase_ts"))
        .withColumn("delivery_days", F.datediff("delivered_ts", "purchase_ts"))
        # Late = delivered after the date Olist promised the customer
        .withColumn(
            "is_late",
            F.when(F.col("delivered_ts").isNull() | F.col("estimated_ts").isNull(), None)
            .when(F.col("delivered_ts") > F.col("estimated_ts"), 1)
            .otherwise(0),
        )
        # Rainy day = at least 1 mm (drizzle below that is treated as dry); null outside SP
        .withColumn(
            "is_rainy",
            F.when(F.col("rain_mm").isNull(), None)
            .when(F.col("rain_mm") >= RAIN_THRESHOLD_MM, 1)
            .otherwise(0),
        )
    )

    n_fact = fact.count()
    record("fact_sales", "join_all_sources", order_items.count(), n_fact, "Ket hop orders (inner) va cac bang dim (left)")

    import pandas as pd
    log_df = pd.DataFrame(log, columns=["bang", "thao_tac", "truoc", "sau", "ly_do"])
    if verbose:
        print("\n=== STEP 2: TRANSFORMATION LOG ===")
        print(log_df.to_string(index=False))
        print(f"\nfact_sales schema ({len(fact.columns)} cols):")
        fact.printSchema()

    dims = {
        "dim_customer": customers,
        "dim_product": products,
        "dim_seller": sellers,
        "dim_payments": payments,
        "dim_weather": weather,
    }
    return fact, dims, log_df
