"""Main entry point to run the full Olist Spark ETL & SQL Analytics pipeline."""
from config import get_spark
from src import analyze, extract, load, transform, validate


def main() -> None:
    spark = get_spark("BTL_ETL_SparkSQL")
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = extract.run(spark, verbose=True)
        fact, dims, _ = transform.run(spark, raw, verbose=True)
        results = analyze.run(spark, fact, dims, verbose=True)
        load.run(fact, results, verbose=True)
        validate.run(spark, fact, verbose=True)
        print("\n[SUCCESS] Full ETL pipeline completed and validated!")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
