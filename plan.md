# KẾ HOẠCH TRIỂN KHAI ĐỒ ÁN MÔN HỌC: NHẬP MÔN DỮ LIỆU LỚN

> ⚠️ **THÔNG BÁO ĐỒNG BỘ KIẾN TRÚC:**  
> Kế hoạch này đã được chuẩn hóa kỹ thuật và đồng bộ hoàn toàn với bộ ba tài liệu: [ARCHITECTURE.md](file:///d:/bigdata/ARCHITECTURE.md), [RULES.md](file:///d:/bigdata/RULES.md) và [TASKS.md](file:///d:/bigdata/TASKS.md). Trong trường hợp có bất kỳ sự khác biệt nào về chi tiết triển khai, các quy tắc trong `RULES.md` và kiến trúc trong `ARCHITECTURE.md` là chuẩn mực cao nhất.

---

## 1. Thông tin Đề tài & Mục tiêu Đánh giá (Slide 10)

*   **Chặng quy trình:** `Processing → Analytics`
*   **Đề tài:** Xây dựng Pipeline Phân tích Biến động Lưu lượng, Doanh thu Taxi New York (01/2016 – 09/2026) và Dự báo Chuỗi Thời gian 3 Năm Tới bằng Apache Spark.
*   **Nguồn dữ liệu:** [NYC TLC Trip Record Data (Official Parquet)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (129 tháng liên tục từ 01/2016 đến 09/2026).
*   **Môi trường thực thi:** Google Colab (PySpark `local[*]`, Python, Statsmodels/Prophet, Seaborn) kết hợp Google Drive Checkpoint.
*   **Phân định vai trò công nghệ:**
    *   **Apache Spark:** Đảm nhiệm toàn bộ phần xử lý nặng (*Heavy Lifting*): Xử lý schema drift, lọc dữ liệu rác, tối ưu broadcast join và gom nhóm phân tán (Single-pass Aggregation) từ hàng trăm triệu dòng thô xuống bảng Master Time-Series 129 điểm.
    *   **Python / Statsmodels / Prophet:** Chạy trên Pandas sau khi đã `.toPandas()` để huấn luyện mô hình chuỗi thời gian chuyên biệt. Báo cáo giải trình rõ: Spark MLlib không tối ưu cho chuỗi đơn biến ngắn (~129 điểm), việc chuyển đổi này thể hiện tư duy kiến trúc đúng đắn.

---

## 2. Kiến trúc Tổng thể Pipeline (Single-Pass Processing)

```
 [129 File Parquet từ NYC TLC (01/2016 - 09/2026)]
                        │
                        ▼ (Tải file thô về /content/data_raw/)
        [Đọc Parquet với Column Pruning: 9 Cột Mục tiêu]
                        │
                        ▼ (Chuẩn hóa Schema: lower cột, cast kiểu, bù null pulocationid)
    [Lọc Pushdown Range: pickup >= YYYY-MM-01 AND pickup < NEXT_MONTH-01]
                        │
                        ▼ (Gọi df.cache() lưu tạm trong JVM Memory)
       ┌────────────────┴────────────────────────────────┐
       ▼                                                 ▼
 【TẦNG A: BẢNG DỰ BÁO】                       【TẦNG B: PHÂN TÍCH HÀNH VI】
 - Lọc tối thiểu:                              - Lọc sâu: passenger_count > 0,
   + fare_amount > 0, total_amount > 0           duration 1-180 phút, duration > 0,
   + total_amount < 1000, trip_distance >= 0     speed_mph = distance/(duration/60) < 65
   *(BẢO TOÀN passenger_count = 0 hoặc null)   - Gom nhóm: (hour, is_weekend),
 - Tính tổng kết hợp (Associative Sums):         Top Zone ID (chỉ tính từ 07/2016),
   n_trips, sum_distance, sum_fare, sum_total    Card Tip: n_card, sum_tip_card, sum_fare_card
       │                                                 │
       └────────────────────────┬────────────────────────┘
                                ▼
         [Ghi checkpoint_YYYY_MM.json vào Google Drive]
                                │
         [Gọi df.unpersist() & Xóa file thô khỏi Colab SSD]
                                │
                                ▼ (Sau 129 tháng)
               [Tập hợp thành df_master.parquet (129 dòng)]
                                │
        ┌───────────────────────┴───────────────────────┐
        ▼                                               ▼
 [ANALYTICS: Spark SQL / Pandas]              [MODELING: Chuỗi Thời gian]
 - Top 10 Zone (Broadcast Join)               - Baseline: Seasonal Naive (lặp 12 tháng cuối Train)
 - Phân bố 24h & cuối tuần                    - So sánh: Holt-Winters, SARIMAX, Prophet
 - Tỷ lệ Tip thẻ (sum_tip/sum_fare)           - Train: 01/2016 - 09/2023 (93 tháng)
 - Phân tích doanh thu danh nghĩa             - Test: 10/2023 - 09/2026 (36 tháng, tách đoạn phí 2025)
   vs doanh thu trên mỗi chuyến               - Dự báo: 10/2026 - 09/2029 (trips, rev/trip -> revenue)
```

---

## 3. Các Nguyên tắc Thiết kế Cốt lõi

1. **Quy mô thực tế:** Quy mô dữ liệu thô được ghi nhận bằng $\sum \text{file\_rows\_total}$ (ước tính 600–700 triệu), và quy mô chuyến hợp lệ là $\sum \text{n\_trips}$ sau Tầng A. Cả hai con số sẽ được tính toán chính xác trên Spark và ghi vào báo cáo.
2. **Khắc phục Múi giờ:** Đặt `spark.conf.set("spark.sql.session.timeZone", "UTC")` để giữ nguyên giờ địa phương New York trong dữ liệu, tránh lệch đỉnh giờ cao điểm.
3. **Cơ chế Caching & Dọn dẹp:** Thực hiện `df.cache()` sau bước lọc thời gian $\rightarrow$ tính toán cả 2 tầng $\rightarrow$ ghi checkpoint lên Drive $\rightarrow$ `df.unpersist()` $\rightarrow$ xóa file thô cục bộ để bảo toàn ổ đĩa Colab và Drive 15GB.
4. **Mô hình hóa Ngoại cảnh & Tránh Bẫy Biến giả:**
   * Bỏ `pre_covid` làm nhóm cơ sở. Chỉ dùng 2 biến dummy: `regime_covid_shock` (03/2020 – 06/2021) và `regime_post_covid_shift` (từ 07/2021 trở đi).
   * Phí tắc nghẽn 01/2025 (`policy_congestion_fee`): Bỏ khỏi SARIMAX khi backtest để tránh phương sai bằng 0 trong tập Train. Ở bước dự báo tương lai (huấn luyện lại 129 tháng), bổ sung biến này và ghi nhận minh bạch sự khác biệt như một giới hạn phương pháp luận.
5. **Nhất quán Toán học trong Dự báo & Quy chuẩn Baseline:** 
   * Dự báo độc lập `total_trips` và `revenue_per_trip` kèm khoảng tin cậy 95% (nếu dùng Holt-Winters cần CI thì dùng `ETSModel` hoặc mô phỏng), sau đó suy ra `total_revenue = total_trips * revenue_per_trip` (Point Forecast).
   * Nếu không mô hình nào thắng Baseline Seasonal Naive (lặp 12 tháng cuối Train), báo cáo trung thực và sử dụng Baseline làm dự báo; cấm tinh chỉnh tham số theo tập Test.

---

## 4. Lộ trình Triển khai Tổng quan

*   **Giai đoạn 1:** Cấu hình Colab, Drive, SparkSession (timezone UTC, memory 4g), Idempotent Downloader, và Benchmark tốc độ trên 2 tháng (2016-03, 2019-01) theo công thức tốc độ dòng/giây × tổng dòng, kèm đối chiếu logic PySpark vs DuckDB trên 3 tháng đại diện (2016-01, 2019-01, 2025-01).
*   **Giai đoạn 2:** Xây dựng Single-pass ETL Engine, chuẩn hóa Canonical Schema 9 cột, lọc 2 tầng, ghi 129 checkpoint JSON lên Drive, xuất `df_master.parquet` thuần túy (có `file_rows_total`, chưa có regime), và chạy Data Sanity Checks (Task 2.5).
*   **Giai đoạn 3:** Phân tích nghiệp vụ (Top 10 Zone qua Broadcast Join, phân bố 24h theo ngày thường/cuối tuần, tỷ lệ tip thẻ, doanh thu/chuyến).
*   **Giai đoạn 4:** Lập bảng Master Pandas (tạo 2 biến regime), chia Train/Test cố định, xây dựng Baseline Seasonal Naive, huấn luyện & đánh giá độc lập 3 mô hình (Holt-Winters/ETSModel, SARIMAX, Prophet).
*   **Giai đoạn 5:** Tái huấn luyện toàn kỳ 129 tháng (kích hoạt biến `policy_congestion_fee`), dự báo 36 tháng tương lai (10/2026 – 09/2029) đảm bảo nhất quán toán học, trực quan hóa đồ thị toàn diện.
*   **Giai đoạn 6:** Trích xuất minh chứng Spark UI (Ngrok port 4040), DAG plan, và hoàn thiện Báo cáo nghiệm thu Word 7 mục.
