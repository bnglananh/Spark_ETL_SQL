"""Step 4a - Load: Persist curated Parquet (partitioned) and output results (Parquet, CSV, SQLite JDBC)."""
import os
from typing import Dict
from pyspark.sql import DataFrame

from config import CURATED, OUTPUT


def run(fact: DataFrame, results: Dict[str, DataFrame], verbose: bool = True) -> None:
    """Save curated fact table and analysis outputs."""
    os.makedirs(CURATED, exist_ok=True)
    os.makedirs(OUTPUT, exist_ok=True)

    curated_path = os.path.join(CURATED, "fact_sales")
    (
        fact.write
        .mode("overwrite")
        .partitionBy("order_year")
        .parquet(curated_path)
    )

    jdbc_url = f"jdbc:sqlite:{os.path.join(OUTPUT, 'warehouse.db')}"
    jdbc_tables = {
        "q1_overview",
        "q2_monthly_revenue",
        "q3_top_categories",
        "q5_mom_growth",
        "q10_payment_methods",
    }

    for name, df in results.items():
        df.write.mode("overwrite").parquet(os.path.join(OUTPUT, name))
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(os.path.join(OUTPUT, f"{name}_csv"))
        if name in jdbc_tables:
            (
                df.write.format("jdbc")
                .option("url", jdbc_url)
                .option("dbtable", name)
                .option("driver", "org.sqlite.JDBC")
                .mode("overwrite")
                .save()
            )

    if verbose:
        print(f"\n=== STEP 4A: LOAD COMPLETE ===")
        print(f"Saved curated fact_sales (partitioned by order_year) -> {curated_path}")
        print(f"Saved {len(results)} query outputs (Parquet + CSV) and {len(jdbc_tables)} JDBC tables -> {OUTPUT}/warehouse.db")
