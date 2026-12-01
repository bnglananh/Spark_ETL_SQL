"""Main entry point to run the full Olist Spark ETL & SQL Analytics pipeline."""
import os

from config import OUTPUT, get_spark
from src import analyze, extract, load, transform, validate


def main() -> None:
    spark = get_spark("BTL_ETL_SparkSQL")
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = extract.run(spark, verbose=True)
        fact, dims, log_df = transform.run(spark, raw, verbose=True)
        results = analyze.run(spark, fact, dims, verbose=True)
        load.run(fact, results, verbose=True)
        val_df = validate.run(spark, fact, verbose=True)
        # Persist logs so the dashboard shows real numbers instead of hard-coded ones
        os.makedirs(OUTPUT, exist_ok=True)
        log_df.to_csv(os.path.join(OUTPUT, "transform_log.csv"), index=False, encoding="utf-8")
        val_df.to_csv(os.path.join(OUTPUT, "validation_report.csv"), index=False, encoding="utf-8")
        print("\n[SUCCESS] Full ETL pipeline completed and validated!")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
