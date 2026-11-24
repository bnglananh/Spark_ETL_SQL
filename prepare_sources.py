"""Prepare multi-format raw sources (CSV, SQLite, JSON, API) for the Olist ETL pipeline."""
import os
import shutil
import sqlite3
import pandas as pd

RAW = "data/raw"
BACKUP = "data/source_backup"

RENAME_MAP = {
    "olist_orders_dataset.csv": "orders.csv",
    "olist_order_items_dataset.csv": "order_items.csv",
    "olist_customers_dataset.csv": "customers.csv",
    "olist_order_payments_dataset.csv": "payments.csv",
    "product_category_name_translation.csv": "category_translation.csv",
    "olist_geolocation_dataset.csv": "geolocation.csv",
    "olist_products_dataset.csv": "products.csv",
    "olist_sellers_dataset.csv": "sellers.csv",
    "olist_order_reviews_dataset.csv": "reviews.csv",
}


def copy_from_kaggle_cache(cache_dir: str) -> None:
    os.makedirs(RAW, exist_ok=True)
    for src_name, dst_name in RENAME_MAP.items():
        src_path = os.path.join(cache_dir, src_name)
        dst_path = os.path.join(RAW, dst_name)
        if os.path.exists(src_path) and not os.path.exists(dst_path):
            shutil.copy2(src_path, dst_path)
            print(f"Copied {src_name} -> {dst_path}")


def build_sqlite_and_json() -> None:
    os.makedirs(BACKUP, exist_ok=True)

    # 1. SQLite database: products and sellers
    db_path = os.path.join(RAW, "shop.db")
    con = sqlite3.connect(db_path)
    for table in ["products", "sellers"]:
        csv_path = os.path.join(RAW, f"{table}.csv")
        if os.path.exists(csv_path):
            df = pd.read_csv(csv_path)
            df.to_sql(table, con, if_exists="replace", index=False)
            shutil.move(csv_path, os.path.join(BACKUP, f"{table}.csv"))
            print(f"Loaded {table} ({len(df)} rows) into {db_path} and moved CSV to {BACKUP}")
    con.close()

    # 2. JSON array: reviews
    reviews_csv = os.path.join(RAW, "reviews.csv")
    reviews_json = os.path.join(RAW, "reviews.json")
    if os.path.exists(reviews_csv):
        reviews = pd.read_csv(reviews_csv)
        reviews.to_json(reviews_json, orient="records", force_ascii=False)
        shutil.move(reviews_csv, os.path.join(BACKUP, "reviews.csv"))
        print(f"Converted reviews ({len(reviews)} rows) to {reviews_json} and moved CSV to {BACKUP}")


if __name__ == "__main__":
    import kagglehub

    cache_path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
    copy_from_kaggle_cache(cache_path)
    build_sqlite_and_json()
    print("Done preparing sources!")
