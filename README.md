# Bài tập lớn: ETL và Phân tích dữ liệu Thương mại điện tử Olist bằng Apache Spark & Spark SQL

Pipeline ETL hoàn chỉnh sử dụng **PySpark** và **Spark SQL** trên bộ dữ liệu **Brazilian E-Commerce Public Dataset by Olist** kết hợp dữ liệu thời tiết từ **Open-Meteo Archive API**.

## 1. Môi trường đã kiểm chứng

- **Python**: `3.13.0`
- **Java JDK**: `OpenJDK 17.0.21` (Temurin)
- **PySpark**: `3.5.1`
- **SQLite JDBC Driver**: `sqlite-jdbc-3.46.1.3`. Nếu có file `jars/sqlite-jdbc.jar` thì dùng file đó (chạy offline); nếu không, Spark tự tải `org.xerial:sqlite-jdbc:3.46.1.3` từ Maven Central ở lần chạy đầu.
- **Hadoop Winutils (Windows)**: `winutils.exe`, `hadoop.dll` (`hadoop/bin/`, tự động cấu hình `HADOOP_HOME` trong `config.py`)

## 2. Cấu trúc thư mục

```plain
spark_etl/
├── README.md                  # Hướng dẫn cài đặt và chạy pipeline
├── requirements.txt           # Danh sách thư viện Python
├── config.py                  # Cấu hình SparkSession, HADOOP_HOME, đường dẫn
├── prepare_sources.py         # Tách dữ liệu Olist thành CSV, SQLite (shop.db), JSON (reviews.json)
├── run_pipeline.py            # Chạy tuần tự toàn bộ pipeline Extract -> Transform -> Analyze -> Load -> Validate
├── data/
│   ├── raw/                   # Dữ liệu gốc (CSV, shop.db, reviews.json, weather.json) - không chỉnh sửa
│   ├── source_backup/         # Bản sao CSV gốc của products, sellers, reviews sau khi chuyển sang SQLite/JSON
│   ├── curated/               # Parquet đã làm sạch (fact_sales, phân vùng theo order_year)
│   └── output/                # Kết quả 10 truy vấn (Parquet, CSV) và warehouse.db (SQLite)
├── jars/                      # sqlite-jdbc.jar
├── hadoop/bin/                # winutils.exe & hadoop.dll cho Spark trên Windows
├── src/
│   ├── extract.py             # Bước 1: Đọc CSV (schema tường minh), SQLite JDBC, JSON, API JSON
│   ├── transform.py           # Bước 2: Profiling, làm sạch, khử trùng, làm phẳng JSON, join, cột dẫn xuất
│   ├── analyze.py             # Bước 3: 10 truy vấn Spark SQL, benchmark cache, Catalyst explain, vẽ biểu đồ
│   ├── load.py                # Bước 4a: Ghi Parquet phân vùng, CSV và SQLite JDBC
│   └── validate.py            # Bước 4b: Kiểm tra chất lượng dữ liệu & đối chiếu chéo với Pandas
├── notebooks/
│   └── btl_demo.ipynb         # Notebook demo chạy tuần tự từng bước
└── report/
    ├── bao_cao_etl.md         # Báo cáo tổng hợp kết quả
    └── charts/                # 5 biểu đồ phân tích (.png)
```

## 3. Hướng dẫn cài đặt và chạy lại

```bash
# 1. Cài đặt thư viện
pip install -r requirements.txt

# 2. (Nếu chưa có dữ liệu) Tải Olist từ Kaggle, tách thành CSV/SQLite/JSON
#    và gọi Open-Meteo API để tạo data/raw/weather.json
python prepare_sources.py

# 3. Chạy toàn bộ pipeline ETL + Spark SQL + Validate
python run_pipeline.py

# 4. Mở giao diện Dashboard Streamlit
streamlit run app.py
```

Hoặc mở `notebooks/btl_demo.ipynb` trong VS Code, chọn kernel Python và chạy tuần tự từng cell để demo.

## 4. Quy ước tính toán chính

- **Doanh thu** = `price + freight_value` theo từng dòng hàng, chỉ tính đơn `delivered`.
- **Giao trễ (`is_late`)** = ngày giao thực tế > ngày giao dự kiến (`order_estimated_delivery_date`).
- **Giá bất thường (`is_price_outlier`)** = giá > phân vị 99; chỉ gắn cờ, không xoá, để tổng doanh thu không bị hụt.
- **Thời tiết (`rain_mm`, `is_rainy`)** = đo tại TP. São Paulo nên chỉ gắn cho đơn của bang SP (các bang khác là `NULL`); ngày mưa = lượng mưa ≥ 1 mm.
- **Q8** so sánh ngày mưa/không mưa cả theo giá trị tuyệt đối và theo chỉ số so với trung bình cùng tháng (để loại ảnh hưởng mùa vụ và xu hướng tăng trưởng).
- Pipeline ghi `data/output/transform_log.csv` và `validation_report.csv`; dashboard đọc trực tiếp hai file này.

## 5. Nguồn dữ liệu & Giấy phép

- **Brazilian E-Commerce Public Dataset by Olist** (Kaggle: `olistbr/brazilian-ecommerce`, CC BY-NC-SA 4.0 — phi thương mại, ghi nguồn Olist).
- **Open-Meteo Archive API** (`https://archive-api.open-meteo.com/v1/archive`), tọa độ São Paulo (`-23.55, -46.63`), giai đoạn `2016-09-01` đến `2018-10-31`, ngày truy xuất: `2026-11-24`.
