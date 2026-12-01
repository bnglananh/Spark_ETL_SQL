# Báo cáo Bài tập lớn: ETL và Phân tích dữ liệu Thương mại điện tử Olist bằng Spark SQL

> **Lưu ý (nhánh `fix/etl-improvements`):** pipeline đã đổi một số định nghĩa — giao trễ = giao sau ngày hẹn (`estimated_ts`), không còn xoá dòng giá > q99 (chỉ gắn cờ `is_price_outlier`), thời tiết chỉ gắn cho đơn bang SP, ngày mưa = lượng mưa ≥ 1 mm và Q8 có thêm chỉ số so với trung bình tháng. Các con số trong báo cáo bên dưới là của phiên bản cũ; cần chạy lại `python run_pipeline.py` và cập nhật số liệu, biểu đồ.

## 1. Giới thiệu
Pipeline ETL được xây dựng bằng **Apache Spark (PySpark 3.5.1)** và **Spark SQL** nhằm tích hợp dữ liệu thương mại điện tử đa nguồn từ bộ **Olist (Brazil)** kết hợp dữ liệu thời tiết **São Paulo** từ API, làm sạch dữ liệu, phân tích các chỉ số kinh doanh và kiểm chứng chất lượng dữ liệu đầu ra.

### Câu hỏi nghiệp vụ
1. Tổng quan quy mô kinh doanh (số đơn, số khách hàng, doanh thu, giá trị trung bình đơn)?
2. Doanh thu và số đơn hàng theo tháng biến động thế nào, tháng nào cao nhất?
3. Top 10 danh mục sản phẩm có doanh thu cao nhất?
4. Danh mục nào có tỷ lệ giao hàng trễ (giao sau ngày hẹn) cao nhất?
5. Tốc độ tăng trưởng doanh thu theo tháng (MoM %) thay đổi ra sao?
6. Top 3 danh mục bán chạy nhất tại từng bang?
7. Doanh thu lũy kế và trung bình trượt 3 tháng diễn biến thế nào?
8. Thời tiết mưa tại São Paulo có ảnh hưởng đến số đơn và doanh thu bình quân ngày không?
9. Thời gian giao hàng ảnh hưởng thế nào đến điểm đánh giá (review score)?
10. Hình thức thanh toán nào phổ biến nhất?

## 2. Nguồn dữ liệu (Extract)
Pipeline nạp dữ liệu từ **4 loại nguồn/định dạng** khác nhau với schema tường minh (`StructType` cho CSV):

| Nguồn | Định dạng | Đường dẫn | Số dòng | Số cột |
| --- | --- | --- | ---: | ---: |
| `orders` | CSV | `data/raw/orders.csv` | 99,441 | 8 |
| `order_items` | CSV | `data/raw/order_items.csv` | 112,650 | 7 |
| `customers` | CSV | `data/raw/customers.csv` | 99,441 | 5 |
| `payments` | CSV | `data/raw/payments.csv` | 103,886 | 5 |
| `category_translation` | CSV | `data/raw/category_translation.csv` | 71 | 2 |
| `geolocation` | CSV | `data/raw/geolocation.csv` | 1,000,163 | 5 |
| `products` | SQLite (JDBC) | `data/raw/shop.db:products` | 32,951 | 9 |
| `sellers` | SQLite (JDBC) | `data/raw/shop.db:sellers` | 3,095 | 4 |
| `reviews` | JSON | `data/raw/reviews.json` | 99,224 | 7 |
| `weather` | API JSON (Open-Meteo, truy xuất 2026-11-24) | `data/raw/weather.json` | 1 (lồng mảng 791 ngày) | 9 |

## 3. Làm sạch và Biến đổi (Transform)

### Profiling dữ liệu thô (`orders`)
- Tỷ lệ null: `order_approved_at` (0.16%), `order_delivered_carrier_date` (1.79%), `order_delivered_customer_date` (2.98%), các cột còn lại 0.0%.
- Phân bố `order_status`: `delivered` (96,478), `shipped` (1,107), `canceled` (625), `unavailable` (609), `invoiced` (314), `processing` (301), `created` (5), `approved` (2).

### Nhật ký biến đổi (Trước / Sau)

| Bảng | Thao tác | Trước | Sau | Lý do |
| --- | --- | ---: | ---: | --- |
| `orders` | `dropna_keys` | 99,441 | 99,441 | Bỏ đơn thiếu khóa chính hoặc ngày mua |
| `orders` | `dropDuplicates` | 99,441 | 99,441 | Loại trùng `order_id` |
| `orders` | `filter_valid_dates` | 99,441 | 99,441 | Loại ngày giao < ngày đặt |
| `orders` | `filter_delivered` | 99,441 | 96,478 | Chỉ giữ đơn đã giao (`delivered`) để tính doanh thu & thời gian giao |
| `order_items` | `dropna_keys` | 112,650 | 112,650 | Bỏ dòng hàng thiếu khóa hoặc giá |
| `order_items` | `dropDuplicates` | 112,650 | 112,650 | Loại trùng `(order_id, order_item_id)` |
| `order_items` | `filter_price_outliers` | 112,650 | 111,417 | Loại giá <= 0 hoặc > q99 (`849.00`) và phí vận chuyển âm |
| `geolocation` | `groupby_zip_prefix` | 1,000,163 | 19,015 | Gộp ~1M dòng tọa độ theo mã bưu chính để tránh nhân bản khi join |
| `reviews` | `groupby_order_id` | 99,224 | 98,673 | Gộp đánh giá theo `order_id` để tránh nhân bản dòng |
| `fact_sales` | `join_all_sources` | 111,417 | 109,011 | Kết hợp `orders` (inner) và các bảng dim (left, broadcast bảng nhỏ) |

## 4. Kết quả Phân tích Spark SQL (Analyze)

1. **Tổng quan (`q1_overview`)**: **95,341** đơn hàng đã giao, **92,247** khách hàng duy nhất, **109,011** dòng hàng, tổng doanh thu **13,718,041.40 BRL**, giá trị trung bình đơn **143.88 BRL**.
2. **Doanh thu theo tháng (`q2_monthly_revenue` & `q5_mom_growth`)**: Đỉnh điểm vào **2017-11** (tháng Black Friday) với **7,219 đơn** và **1,044,404.17 BRL** (tăng **+58.92%** so với 2017-10 là 657,177.44 BRL).
   - ![Doanh thu theo tháng](charts/monthly_revenue.png)
   - ![Tăng trưởng MoM](charts/mom_growth.png)
3. **Top 10 danh mục (`q3_top_categories`)**: Dẫn đầu là `health_beauty` (**1,266,118.48 BRL**, 8,540 đơn), tiếp theo là `bed_bath_table` (**1,205,136.87 BRL**, 9,258 đơn) và `watches_gifts` (**1,051,647.31 BRL**, 5,333 đơn).
   - ![Top 10 danh mục](charts/top_categories.png)
4. **Danh mục giao trễ (`q4_late_categories`)**: Trong các danh mục có >= 100 dòng hàng, `office_furniture` có tỷ lệ giao trễ (> 14 ngày) cao nhất (**69.23%**, trung bình **20.8 ngày**), tiếp theo là `fashion_shoes` (**46.69%**, **15.4 ngày**).
5. **Thời gian giao hàng & Đánh giá (`q9_delivery_review`)**: Đơn đạt 5 sao có thời gian giao trung bình **10.57 ngày** (tỷ lệ trễ **21.52%**), trong khi đơn 1 sao mất trung bình **19.50 ngày** (tỷ lệ trễ **50.64%**).
   - ![Thời gian giao hàng và điểm đánh giá](charts/delivery_review.png)
6. **Hình thức thanh toán (`q10_payment_methods`)**: `credit_card` chiếm áp đảo với **73,600 lượt** (**10,707,533.09 BRL**, trung bình trả góp **3.44 kỳ**), tiếp theo là `boleto` (**19,043 lượt**, **2,533,049.08 BRL**).
   - ![Hình thức thanh toán](charts/payment_methods.png)
7. **Ảnh hưởng thời tiết tại bang SP (`q8_weather_impact`)**: Ngày có mưa (384 ngày) đạt trung bình **67.77 đơn/ngày** (**8,818.12 BRL/ngày**), cao hơn nhẹ so với ngày không mưa (227 ngày, **62.21 đơn/ngày**, **8,178.43 BRL/ngày**).

## 5. Lưu trữ & Kiểm tra chất lượng (Load & Validate)

- Dữ liệu sạch `fact_sales` được lưu dạng **Parquet phân vùng theo `order_year`** tại `data/curated/fact_sales`.
- Kết quả 10 truy vấn được lưu dưới dạng **Parquet + CSV** tại `data/output/` và nạp vào **SQLite** (`data/output/warehouse.db`).

| Kiểm tra | Mong đợi | Thực tế | Đạt |
| --- | --- | --- | --- |
| Row count (memory vs Parquet) | 109011 | 109011 | True |
| Column count (memory vs Parquet) | 29 | 29 | True |
| Null `order_id` | 0 | 0 | True |
| Null `order_item_id` | 0 | 0 | True |
| Duplicate `(order_id, order_item_id)` | 0 | 0 | True |
| Negative revenue rows | 0 | 0 | True |
| Total revenue checksum (mem vs Parquet) | 13718041.4 | 13718041.4 | True |
| JDBC `q2_monthly_revenue` non-empty | True | True | True |
| Cross-check revenue (Spark vs Pandas) | 13718041.4 | 13718041.4 | True |
