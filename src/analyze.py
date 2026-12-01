"""Step 3 - Analyze: Spark SQL queries, Catalyst explain, DataFrame comparison, cache benchmark, and charts."""
import os
import time
from typing import Dict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _to_pandas(df: DataFrame) -> pd.DataFrame:
    """Convert a small aggregated Spark DataFrame to pandas without distutils dependency."""
    return pd.DataFrame([r.asDict() for r in df.collect()])


def _benchmark_query(spark: SparkSession, sql_str: str, runs: int = 3) -> float:
    times = []
    for _ in range(runs):
        t0 = time.time()
        spark.sql(sql_str).collect()
        times.append(time.time() - t0)
    return round(sum(times) / len(times), 3)


def _save_charts(results: Dict[str, DataFrame], charts_dir: str = "report/charts") -> None:
    os.makedirs(charts_dir, exist_ok=True)
    plt.rcParams["figure.dpi"] = 120

    # 1. Monthly revenue & orders
    df_m = _to_pandas(results["q2_monthly_revenue"])
    fig, ax1 = plt.subplots(figsize=(11, 4.5))
    ax1.plot(df_m["order_month"], df_m["doanh_thu"], marker="o", color="#1f77b4", label="Doanh thu (BRL)")
    ax1.set_xlabel("Tháng")
    ax1.set_ylabel("Doanh thu (BRL)", color="#1f77b4")
    ax1.tick_params(axis="x", rotation=45)
    ax2 = ax1.twinx()
    ax2.bar(df_m["order_month"], df_m["so_don"], alpha=0.25, color="#ff7f0e", label="Số đơn")
    ax2.set_ylabel("Số đơn", color="#ff7f0e")
    plt.title("Doanh thu và số đơn hàng theo tháng (Olist)")
    plt.tight_layout()
    plt.savefig(os.path.join(charts_dir, "monthly_revenue.png"))
    plt.close()

    # 2. Top 10 categories
    df_c = _to_pandas(results["q3_top_categories"]).sort_values("doanh_thu", ascending=True)
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.barh(df_c["category"], df_c["doanh_thu"], color="#2ca02c")
    ax.set_xlabel("Doanh thu (BRL)")
    ax.set_title("Top 10 danh mục sản phẩm theo doanh thu")
    plt.tight_layout()
    plt.savefig(os.path.join(charts_dir, "top_categories.png"))
    plt.close()

    # 3. MoM growth %
    df_g = _to_pandas(results["q5_mom_growth"]).dropna(subset=["tang_truong_pct"])
    fig, ax = plt.subplots(figsize=(11, 4.2))
    colors = ["#2ca02c" if v >= 0 else "#d62728" for v in df_g["tang_truong_pct"]]
    ax.bar(df_g["order_month"], df_g["tang_truong_pct"], color=colors)
    ax.axhline(0, color="black", linewidth=0.8)
    ax.tick_params(axis="x", rotation=45)
    ax.set_ylabel("Tăng trưởng MoM (%)")
    ax.set_title("Tăng trưởng doanh thu theo tháng so với tháng trước (%)")
    plt.tight_layout()
    plt.savefig(os.path.join(charts_dir, "mom_growth.png"))
    plt.close()

    # 4. Delivery days vs Review score
    df_r = _to_pandas(results["q9_delivery_review"]).sort_values("review_score")
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.bar(df_r["review_score"].astype(str), df_r["ngay_giao_tb"], color="#9467bd")
    ax.set_xlabel("Điểm đánh giá (Review Score)")
    ax.set_ylabel("Thời gian giao hàng TB (ngày)")
    ax.set_title("Thời gian giao hàng trung bình theo điểm đánh giá")
    plt.tight_layout()
    plt.savefig(os.path.join(charts_dir, "delivery_review.png"))
    plt.close()

    # 5. Payment methods
    df_p = _to_pandas(results["q10_payment_methods"])
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.bar(df_p["payment_type"], df_p["so_luot_thanh_toan"], color="#17becf")
    ax.set_xlabel("Hình thức thanh toán")
    ax.set_ylabel("Số lượt thanh toán")
    ax.set_title("Phân bố hình thức thanh toán")
    plt.tight_layout()
    plt.savefig(os.path.join(charts_dir, "payment_methods.png"))
    plt.close()


def run(
    spark: SparkSession,
    fact: DataFrame,
    dims: Dict[str, DataFrame],
    verbose: bool = True,
) -> Dict[str, DataFrame]:
    """Register temp views, execute Spark SQL queries, benchmark cache, and generate charts."""
    fact.createOrReplaceTempView("fact_sales")
    for name, df in dims.items():
        df.createOrReplaceTempView(name)

    bench_sql = "SELECT order_month, SUM(revenue) FROM fact_sales GROUP BY order_month"
    spark.sql(bench_sql).collect()  # warm-up run (JVM/JIT, file listing) so it is not counted
    t_nocache = _benchmark_query(spark, bench_sql, runs=3)

    fact.cache()
    fact.count()  # materialize cache
    t_cache = _benchmark_query(spark, bench_sql, runs=3)

    if verbose:
        print(f"\n=== STEP 3: CACHE BENCHMARK (avg 3 runs) ===")
        print(f"Without cache: {t_nocache}s | With cache: {t_cache}s")

    # Query 1: Overview
    q1 = spark.sql("""
        SELECT COUNT(DISTINCT order_id) AS tong_so_don,
               COUNT(DISTINCT customer_unique_id) AS tong_so_khach,
               COUNT(*) AS tong_dong_hang,
               ROUND(SUM(revenue), 2) AS tong_doanh_thu,
               ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2) AS gia_tri_tb_don
        FROM fact_sales
    """)

    # Query 2: Monthly revenue
    q2 = spark.sql("""
        SELECT order_month,
               COUNT(DISTINCT order_id) AS so_don,
               ROUND(SUM(revenue), 2) AS doanh_thu,
               ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2) AS gia_tri_tb_don
        FROM fact_sales
        GROUP BY order_month
        ORDER BY order_month
    """)

    # Query 3: Top 10 categories by revenue
    q3 = spark.sql("""
        SELECT p.category,
               COUNT(DISTINCT f.order_id) AS so_don,
               COUNT(*) AS so_san_pham,
               ROUND(SUM(f.revenue), 2) AS doanh_thu
        FROM fact_sales f
        JOIN dim_product p ON f.product_id = p.product_id
        GROUP BY p.category
        ORDER BY doanh_thu DESC
        LIMIT 10
    """)

    # Query 4: Categories with highest late delivery rate (min 100 items)
    q4 = spark.sql("""
        SELECT p.category,
               COUNT(*) AS so_dong_hang,
               ROUND(AVG(f.delivery_days), 2) AS ngay_giao_tb,
               ROUND(AVG(f.is_late) * 100, 2) AS ty_le_tre_pct
        FROM fact_sales f
        JOIN dim_product p ON f.product_id = p.product_id
        WHERE f.delivery_days IS NOT NULL
        GROUP BY p.category
        HAVING COUNT(*) >= 100
        ORDER BY ty_le_tre_pct DESC
        LIMIT 10
    """)

    # Query 5: Month-over-month revenue growth % (CTE + LAG)
    q5 = spark.sql("""
        WITH monthly AS (
            SELECT order_month, SUM(revenue) AS doanh_thu
            FROM fact_sales
            GROUP BY order_month
        )
        SELECT order_month,
               ROUND(doanh_thu, 2) AS doanh_thu,
               ROUND(LAG(doanh_thu) OVER (ORDER BY order_month), 2) AS doanh_thu_thang_truoc,
               ROUND(
                   (doanh_thu - LAG(doanh_thu) OVER (ORDER BY order_month))
                   / LAG(doanh_thu) OVER (ORDER BY order_month) * 100,
                   2
               ) AS tang_truong_pct
        FROM monthly
        ORDER BY order_month
    """)

    # Query 6: Top 3 categories per state (RANK OVER PARTITION BY)
    q6 = spark.sql("""
        SELECT customer_state, category, doanh_thu, hang
        FROM (
            SELECT c.customer_state,
                   p.category,
                   ROUND(SUM(f.revenue), 2) AS doanh_thu,
                   RANK() OVER (PARTITION BY c.customer_state ORDER BY SUM(f.revenue) DESC) AS hang
            FROM fact_sales f
            JOIN dim_customer c ON f.customer_id = c.customer_id
            JOIN dim_product  p ON f.product_id  = p.product_id
            GROUP BY c.customer_state, p.category
        ) t
        WHERE hang <= 3
        ORDER BY customer_state, hang
    """)

    # Query 7: Cumulative revenue & 3-month moving average
    q7 = spark.sql("""
        WITH monthly AS (
            SELECT order_month, SUM(revenue) AS doanh_thu
            FROM fact_sales
            GROUP BY order_month
        )
        SELECT order_month,
               ROUND(doanh_thu, 2) AS doanh_thu,
               ROUND(SUM(doanh_thu) OVER (ORDER BY order_month), 2) AS doanh_thu_luy_ke,
               ROUND(AVG(doanh_thu) OVER (
                   ORDER BY order_month
                   ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
               ), 2) AS trung_binh_truot_3_thang
        FROM monthly
        ORDER BY order_month
    """)

    # Query 8: Weather impact (rainy vs dry days in Sao Paulo state SP).
    # Raw daily averages are confounded by growth trend and seasonality, so each day is also
    # compared to the average day of its own month (chi_so_vs_tb_thang = 1.0 means "normal").
    q8 = spark.sql("""
        WITH daily_sp AS (
            SELECT DATE(purchase_ts) AS ngay,
                   order_month,
                   CASE WHEN MAX(is_rainy) = 1 THEN 'Co mua' ELSE 'Khong mua' END AS thoi_tiet,
                   COUNT(DISTINCT order_id) AS so_don_ngay,
                   SUM(revenue) AS doanh_thu_ngay
            FROM fact_sales
            WHERE customer_state = 'SP' AND is_rainy IS NOT NULL
            GROUP BY DATE(purchase_ts), order_month
        ),
        daily_vs_month AS (
            SELECT *,
                   so_don_ngay / AVG(so_don_ngay) OVER (PARTITION BY order_month) AS chi_so_don,
                   doanh_thu_ngay / AVG(doanh_thu_ngay) OVER (PARTITION BY order_month) AS chi_so_doanh_thu
            FROM daily_sp
        )
        SELECT thoi_tiet,
               COUNT(*) AS so_ngay,
               ROUND(AVG(so_don_ngay), 2) AS so_don_tb_ngay,
               ROUND(AVG(doanh_thu_ngay), 2) AS doanh_thu_tb_ngay,
               ROUND(AVG(chi_so_don), 3) AS chi_so_don_vs_tb_thang,
               ROUND(AVG(chi_so_doanh_thu), 3) AS chi_so_doanh_thu_vs_tb_thang
        FROM daily_vs_month
        GROUP BY thoi_tiet
    """)

    # Query 9: Delivery days vs review score
    q9 = spark.sql("""
        SELECT CAST(ROUND(review_score, 0) AS INT) AS review_score,
               COUNT(DISTINCT order_id) AS so_don,
               ROUND(AVG(delivery_days), 2) AS ngay_giao_tb,
               ROUND(AVG(is_late) * 100, 2) AS ty_le_tre_pct
        FROM fact_sales
        WHERE review_score IS NOT NULL AND delivery_days IS NOT NULL
        GROUP BY CAST(ROUND(review_score, 0) AS INT)
        ORDER BY review_score
    """)

    # Query 10: Payment methods for delivered orders
    q10 = spark.sql("""
        WITH delivered_orders AS (
            SELECT DISTINCT order_id FROM fact_sales
        )
        SELECT p.payment_type,
               COUNT(*) AS so_luot_thanh_toan,
               COUNT(DISTINCT p.order_id) AS so_don,
               ROUND(SUM(p.payment_value), 2) AS tong_gia_tri,
               ROUND(AVG(p.payment_installments), 2) AS so_ky_tra_gop_tb
        FROM dim_payments p
        JOIN delivered_orders d ON p.order_id = d.order_id
        GROUP BY p.payment_type
        ORDER BY so_luot_thanh_toan DESC
    """)

    results = {
        "q1_overview": q1,
        "q2_monthly_revenue": q2,
        "q3_top_categories": q3,
        "q4_late_categories": q4,
        "q5_mom_growth": q5,
        "q6_top_cat_by_state": q6,
        "q7_cumulative_ma3": q7,
        "q8_weather_impact": q8,
        "q9_delivery_review": q9,
        "q10_payment_methods": q10,
    }

    # Verify DataFrame API vs Spark SQL equivalence on Q2
    q2_df_api = (
        fact.groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("so_don"),
            F.round(F.sum("revenue"), 2).alias("doanh_thu"),
            F.round(F.sum("revenue") / F.countDistinct("order_id"), 2).alias("gia_tri_tb_don"),
        )
        .orderBy("order_month")
    )
    assert q2.collect() == q2_df_api.collect(), "DataFrame API and Spark SQL results for Q2 differ!"

    if verbose:
        for name, df in results.items():
            print(f"\n--- {name} ---")
            df.show(15, truncate=False)
        print("\n=== CATALYST EXPLAIN FOR Q6 ===")
        q6.explain()

    _save_charts(results)
    fact.unpersist()
    return results
