# ARCHITECTURE.md — THIẾT KẾ KIẾN TRÚC HỆ THỐNG DỮ LIỆU LỚN (BẢN CHUẨN KỸ NGHỆ DỮ LIỆU)

> **Chặng quy trình:** `Processing → Analytics`  
> **Dự án:** Xử lý và Phân tích Dữ liệu Vận tải Taxi New York (2016 – 2026) & Dự báo Chuỗi Thời gian 3 Năm Tới  
> **Nền tảng:** Apache Spark (PySpark), Google Colab, Google Drive, Statsmodels/Prophet  

---

## 1. Tổng quan Kiến trúc Hệ thống (System Architecture Overview)

Hệ thống được thiết kế theo mô hình **Xử lý Đơn lượt (Single-Pass Processing)** và **Lưu trữ Cục bộ Tạm thời (Ephemeral Ingestion with Persistent Checkpointing)** nhằm tối ưu hóa triệt để tài nguyên hạn chế của Google Colab (2 vCPUs, ~12 GB RAM, 15 GB Drive miễn phí).

```mermaid
flowchart TD
    subgraph S1["1. Ingestion & Ephemeral Storage Layer"]
        A1["NYC TLC CloudFront CDN (129 Parquet Files)"]
        A2["Tải từng file về SSD Colab: /content/data_raw/"]
        A3["taxi_zone_lookup.csv (Dimension Table - 265 rows)"]
        A1 --> A2
    end

    subgraph S2["2. Distributed Single-Pass Engine (Apache Spark)"]
        B0["SparkSession Config: timeZone = 'UTC', driver.memory = '4g'"]
        B1["Schema Normalizer (9 Canonical Columns, Type Casting)"]
        B2["Pushdown Range Filter: [YYYY-MM-01, NEXT_MONTH-01)"]
        B3["df.cache() in JVM Memory"]
        B4["Tier A: Minimal Forecast Filter"]
        B5["Tier B: Deep Behavioral Filter (duration > 0, speed < 65)"]
        B6["df.unpersist() & Xóa file thô khỏi /content/data_raw/"]
        
        B0 --> B1
        A2 --> B1
        B1 --> B2
        B2 --> B3
        B3 --> B4
        B3 --> B5
        B4 & B5 --> B6
    end

    subgraph S3["3. Checkpointing Layer (Google Drive)"]
        C1["Monthly Associative Metrics: n_trips, sum_distance, sum_fare, sum_total"]
        C2["Behavioral Metrics: (hour, is_weekend), n_card, sum_tip_card, sum_fare_card"]
        C3["checkpoint_YYYY_MM.json (Drive: ~100KB/file)"]
        C4["Communication File: df_master.parquet (Drive)"]
        
        B4 --> C1
        B5 --> C2
        C1 & C2 --> C3
        C3 --> C4
    end

    subgraph S4["4. Analytics & Econometric Modeling Subsystem"]
        D1["Master Time-Series Assembler (Reads df_master.parquet)"]
        D2["Top 10 Zone Aggregation on Checkpoints"]
        D3["Regime Engineering (covid_shock, post_covid_shift)"]
        D4["Econometric Models (Baseline Seasonal Naive, Holt-Winters, SARIMAX, Prophet)"]
        
        C4 --> D1
        C3 --> D2
        A3 -.->|"Broadcast Hash Join"| D2
        D1 --> D3
        D3 --> D4
    end

    subgraph S5["5. Evaluation, Forecasting & Observability"]
        E1["Backtest 36 Months (10/2023 - 09/2026: Phân đoạn Congestion Fee)"]
        E2["Consistent Forecast: trips & rev/trip (CI 95%) -> Point total_revenue (10/2026 - 09/2029)"]
        E3["Spark UI Observability via Ngrok Tunnel (Port 4040)"]
        E4["Visualization & Executive Report (Seaborn, Matplotlib)"]
        
        D4 --> E1
        D4 --> E2
        B3 -.->|"Port 4040"| E3
        E1 & E2 --> E4
    end
```

---

## 2. Thiết kế Mô hình Dữ liệu & Chuẩn hóa 9 Cột (Canonical Schema)

Để tiết kiệm bộ nhớ và triệt tiêu các cột dư thừa không sử dụng, hệ thống rút gọn Canonical Schema xuống đúng **9 cột mục tiêu**. Các cột `dolocationid`, `airport_fee`, `RatecodeID`, `store_and_fwd_flag` bị cắt bỏ hoàn toàn ngay từ bước đọc file.

### 2.1. Đặc tả 9 Cột Mục tiêu

| STT | Tên Cột Chuẩn | Kiểu Dữ liệu | Bắt buộc | Quy tắc Xử lý Ngoại lệ / Chuẩn hóa |
| :---: | :--- | :--- | :---: | :--- |
| 1 | `tpep_pickup_datetime` | `TimestampType` | Có | Dùng để lọc dải thời gian và tách giờ/thứ |
| 2 | `tpep_dropoff_datetime` | `TimestampType` | Có | Dùng để tính `trip_duration_min` |
| 3 | `passenger_count` | `IntegerType` | Có | Ép kiểu từ `DoubleType` về `IntegerType` |
| 4 | `trip_distance` | `DoubleType` | Có | Quãng đường chuyến đi (dặm) |
| 5 | `pulocationid` | `IntegerType` | Có | **Nếu file 01/2016–06/2016 vắng mặt, gán `null`** |
| 6 | `payment_type` | `IntegerType` | Có | 1: Thẻ tín dụng, 2: Tiền mặt |
| 7 | `fare_amount` | `DoubleType` | Có | Cước phí cơ bản |
| 8 | `tip_amount` | `DoubleType` | Có | Tiền tip (chỉ phân tích với `payment_type == 1`) |
| 9 | `total_amount` | `DoubleType` | Có | Tổng chi phí thanh toán |

### 2.2. Xử lý Predicate Pushdown bằng Timestamp Range & Cố định Múi giờ
*   **Múi giờ Session:** Thiết lập `spark.conf.set("spark.sql.session.timeZone", "UTC")` để đảm bảo thời gian trong dữ liệu giữ nguyên giờ địa phương New York, không bị lệch do múi giờ máy chủ Colab.
*   **Predicate Pushdown:** Dùng khoảng thời gian nửa đóng nửa mở để Spark bỏ qua các row groups ngoài phạm vi:
```sql
tpep_pickup_datetime >= 'YYYY-MM-01 00:00:00' 
AND tpep_pickup_datetime < 'YYYY-(MM+1)-01 00:00:00'
```
*(Với tháng 12, mốc kết thúc là `' (YYYY+1)-01-01 00:00:00'`)*.

---

## 3. Kiến trúc Checkpoint Theo Tháng & Quy tắc Tính chất Kết hợp (Associative Aggregation)

Để tránh bẫy nghịch lý Simpson (Simpson's Paradox) do lấy "trung bình của các trung bình", mỗi file tháng `YYYY_MM` sinh ra một checkpoint tóm tắt trên Google Drive (`checkpoint_YYYY_MM.json`) chỉ chứa **Tổng (Sums)** và **Số đếm (Counts)**:

```json
{
  "year": 2019,
  "month": 1,
  "audit": {
    "file_rows_total": 7695120,
    "raw_records": 7671234,
    "out_of_month_records": 23886,
    "out_of_month_rate_pct": 0.31,
    "rejected_tier_a_records": 1200,
    "rejection_rate_tier_a_pct": 0.016
  },
  "tier_a_forecast": {
    "n_trips": 7670034,
    "sum_distance": 22345678.9,
    "sum_fare": 98765432.1,
    "sum_total": 123456789.0
  },
  "tier_b_behavioral": {
    "n_valid_trips": 7521000,
    "hourly_weekend_dist": [
      {"hour": 0, "is_weekend": 0, "count": 120400},
      {"hour": 0, "is_weekend": 1, "count": 190200}
    ],
    "zone_counts": {
      "236": 320000,
      "237": 310500
    },
    "card_tips": {
      "n_card": 5420000,
      "sum_tip_card": 14500000.0,
      "sum_fare_card": 78000000.0
    }
  }
}
```

*   **Tính doanh thu / chuyến:** $\text{revenue\_per\_trip} = \frac{\text{sum\_total}}{\text{n\_trips}}$.
*   **Tính tỷ lệ tip toàn kỳ:** $\text{tip\_rate} = \frac{\sum \text{sum\_tip\_card}}{\sum \text{sum\_fare\_card}}$ (tính trên tập sạch Tầng B).
*   **Tỷ lệ thị phần Top 10 Zone:** $\text{share}_{\text{zone\_i}} = \frac{\text{zone\_counts}_i}{\sum_{\text{all zones}} \text{zone\_counts}}$.

---

## 4. Đặc tả Bảng Master Time-Series (`df_master.parquet`)

> ⚠️ **LƯU Ý:** Bảng dữ liệu mẫu dưới đây **CHỈ DÙNG ĐỂ PHÁT TRIỂN VÀ KIỂM THỬ CODE SONG SONG**, không dùng làm số liệu báo cáo nghiệm thu.

Task 2.4 sẽ tập hợp 129 file checkpoint và ghi ra file giao tiếp chung:  
`/content/drive/MyDrive/checkpoints_taxi/df_master.parquet` (và `.csv`).  

*   **Bảng do Task 2.4 sinh ra:** Chỉ chứa các trường dữ liệu thống kê thuần túy (bao gồm cả `file_rows_total` phục vụ audit quy mô Big Data). **Tuyệt đối chưa có các cột regime**.
*   **Xử lý tại Task 4.1:** Đội làm mô hình nạp file này vào Pandas và tiến hành tạo thêm 2 biến regime (`regime_covid_shock`, `regime_post_covid_shift`).

### 4.1. Data Schema của `df_master` (Sinh ra từ Task 2.4)
* `ds` (`datetime64[ns]`): Ngày đầu tháng (`2016-01-01`, `2016-02-01`,...)
* `file_rows_total` (`int64`): Tổng số dòng vật lý trong file Parquet thô (phục vụ đối soát volume Big Data)
* `n_trips` (`int64`): Tổng số chuyến đi trong tháng sau lọc Tầng A
* `sum_total` (`float64`): Tổng doanh thu (USD)
* `revenue_per_trip` (`float64`): Doanh thu trung bình trên mỗi chuyến (`sum_total / n_trips`)
* `sum_distance` (`float64`): Tổng quãng đường (dặm)
* `avg_distance` (`float64`): Quãng đường trung bình mỗi chuyến (`sum_distance / n_trips`)

*(Ghi chú: Tại Task 4.1, bảng được bổ sung thêm 2 cột regime kinh tế lượng: `regime_covid_shock` và `regime_post_covid_shift`).*

### 4.2. Dữ liệu Mẫu 5 Dòng (Mock Data Sample for Development)

#### Bảng dữ liệu thuần do Task 2.4 sinh ra:
| ds | file_rows_total | n_trips | sum_total | revenue_per_trip | sum_distance | avg_distance |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 2019-12-01 | 6,912,450 | 6,890,200 | 134,358,900.0 | 19.50 | 20,188,286.0 | 2.93 |
| 2020-04-01 | 240,110 | 237,500 | 3,918,750.0 | 16.50 | 665,000.0 | 2.80 |
| 2021-06-01 | 2,845,300 | 2,830,000 | 50,940,000.0 | 18.00 | 8,490,000.0 | 3.00 |
| 2021-07-01 | 3,124,000 | 3,110,000 | 59,090,000.0 | 19.00 | 9,641,000.0 | 3.10 |
| 2024-01-01 | 3,468,900 | 3,450,000 | 79,350,000.0 | 23.00 | 10,695,000.0 | 3.10 |

#### Bảng sau khi Task 4.1 tạo thêm 2 biến Regime (Pandas DataFrame cho Modeling):
| ds | n_trips | sum_total | revenue_per_trip | regime_covid_shock | regime_post_covid_shift |
| :---: | :---: | :---: | :---: | :---: | :---: |
| 2019-12-01 | 6,890,200 | 134,358,900.0 | 19.50 | 0 | 0 |
| 2020-04-01 | 237,500 | 3,918,750.0 | 16.50 | 1 | 0 |
| 2021-06-01 | 2,830,000 | 50,940,000.0 | 18.00 | 1 | 0 |
| 2021-07-01 | 3,110,000 | 59,090,000.0 | 19.00 | 0 | 1 |
| 2024-01-01 | 3,450,000 | 79,350,000.0 | 23.00 | 0 | 1 |

---

## 5. Tối ưu hóa Thực thi Phân tán (Spark Engine Optimization)

### 5.1. Cơ chế Caching Đơn lượt (Single-Pass with Explicit Unpersist)
Để Spark không phải quét lại file Parquet nhiều lần khi thực hiện 2 luồng tổng hợp:
```mermaid
sequenceDiagram
    participant Disk as Local SSD (/content/data_raw)
    participant Spark as Spark Engine
    participant RAM as JVM Cache
    participant Drive as Google Drive (/checkpoints)

    Disk->>Spark: Đọc Parquet (Column Pruning: 9 cột)
    Spark->>Spark: Chuẩn hóa Schema & Pushdown Range Filter
    Spark->>RAM: df.cache() (Lưu tạm vào bộ nhớ)
    Spark->>RAM: Query Tier A (Lọc tối thiểu -> n_trips, sum_total,...)
    Spark->>RAM: Query Tier B (Lọc sâu -> 24h/weekend, top zones, tips)
    RAM->>Drive: Ghi checkpoint_YYYY_MM.json
    Spark->>RAM: df.unpersist() (Giải phóng RAM ngay lập tức)
    Spark->>Disk: os.remove(raw_parquet_file)
```

### 5.2. Kỹ thuật Join Tối ưu cho Top 10 Địa điểm
* Không bao giờ join bảng Zone vào hàng trăm triệu dòng thô.
* Phép gom nhóm `pulocationid` được thực hiện cục bộ theo từng file tháng $\rightarrow$ Lưu vào checkpoint $\rightarrow$ Bước phân tích cuối chỉ cần gom tổng từ 129 checkpoint (tổng cộng chỉ có ~265 khóa ID) $\rightarrow$ Lấy Top 10 $\rightarrow$ Dùng `broadcast(taxi_zone_lookup)` để lấy tên. Phép join diễn ra trên **10 dòng** thay vì 600 triệu dòng.

---

## 6. Kiến trúc Mô hình Dự báo & Tính Nhất quán Toán học

### 6.1. Nhất quán Toán học & Quy chuẩn Khoảng Tin cậy (CI)
Để tránh mâu thuẫn giữa 3 đường dự báo:
1. Dự báo độc lập **Số chuyến đi** ($\widehat{\text{Trips}}$) qua mô hình có MAPE thấp nhất trên Test Set (kèm CI 95%).
2. Dự báo độc lập **Doanh thu / Chuyến** ($\widehat{\text{RevPerTrip}}$) qua mô hình có MAPE thấp nhất trên Test Set (kèm CI 95%).
3. Suy ra **Tổng doanh thu điểm (Point Forecast)** theo công thức tích số giải tích:
   $$\widehat{\text{TotalRevenue}} = \widehat{\text{Trips}} \times \widehat{\text{RevPerTrip}}$$
4. **Quy chuẩn CI cho Holt-Winters:** Nếu mô hình Holt-Winters được chọn và cần xuất Khoảng tin cậy (CI 95%), bắt buộc sử dụng `statsmodels.tsa.exponential_smoothing.ets.ETSModel` hoặc phương pháp mô phỏng (bootstrap/simulation), do class `ExponentialSmoothing` không tích hợp tính CI sẵn.

### 6.2. Khung Backtest, Tinh chỉnh Tham số & Phân đoạn Đánh giá
* **Train Set:** `01/2016 – 09/2023` (93 tháng).
* **Test Set:** `10/2023 – 09/2026` (36 tháng).
* **Baseline chính:** Lặp lại có chu kỳ 12 tháng cuối của tập Train cho toàn bộ 36 tháng Test ($\hat{y}_t = y_{t \pmod{12} \text{ of last train year}}$).
* **Nguyên tắc Tinh chỉnh & Chống rò rỉ dữ liệu:**
  * Siêu tham số SARIMAX $(p,d,q)(P,D,Q)_{12}$ và tham số Prophet (changepoints, prior scale) chỉ được tối ưu hóa thuần túy trên tập Train (AIC/BIC hoặc rolling CV).
  * **Cấm tuyệt đối tinh chỉnh tham số theo sai số của Test Set.**
* **Nguyên tắc Chấp nhận Baseline:** Nếu không có mô hình nào thắng Baseline chính ($MAPE < MAPE_{\text{Baseline}}$) trên 36 tháng Test, nhóm **báo cáo trung thực và chọn Baseline Seasonal Naive làm mô hình dự báo chính thức**.
* **Phân đoạn báo cáo MAPE trên Test Set:**
  * Đoạn 1 (`10/2023 – 12/2024`, 15 tháng): Trước khi áp dụng phí tắc nghẽn.
  * Đoạn 2 (`01/2025 – 09/2026`, 21 tháng): Sau khi áp dụng phí tắc nghẽn (`policy_congestion_fee`).

### 6.3. Tái Huấn luyện Toàn kỳ & Dự báo Tương lai (10/2026 – 09/2029)
* **Tái huấn luyện trên 129 tháng:** Sau khi đã chọn mô hình tối ưu độc lập cho từng chuỗi, huấn luyện lại trên toàn bộ dữ liệu thực tế `01/2016 – 09/2026`.
* **Kích hoạt biến Ngoại cảnh Phí Tắc nghẽn (`policy_congestion_fee`):**
  * Gán `policy_congestion_fee = 1` từ tháng `01/2025` trở đi và giữ nguyên $= 1$ trong suốt 36 tháng tương lai.
  * Biến `regime_post_covid_shift = 1` và `regime_covid_shock = 0` cho toàn bộ 36 tháng tương lai.
* **Giới hạn Phương pháp luận (Methodological Limitation):** Báo cáo nghiệm thu ghi nhận minh bạch: Mô hình dự báo tương lai khác mô hình trong giai đoạn Backtest ở chỗ có thêm biến `policy_congestion_fee` (vì trong Backtest biến này bị loại bỏ do phương sai bằng 0 trên Train).
