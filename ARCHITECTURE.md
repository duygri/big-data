# ARCHITECTURE.md — THIẾT KẾ KIẾN TRÚC HỆ THỐNG DỮ LIỆU LỚN (BẢN CHUẨN KỸ NGHỆ DỮ LIỆU)

> **Quy trình:** `Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action`
> **Dự án:** Xử lý và Phân tích Dữ liệu Vận tải Taxi New York (2016 – 2026) & Dự báo Chuỗi Thời gian 3 Năm Tới  
> **Nền tảng:** Apache Spark (PySpark), Google Colab, Google Drive, Statsmodels/Prophet  

---

## 1. Tổng quan Kiến trúc Hệ thống

Đồ án được mô tả theo đủ bảy giai đoạn của pipeline. Phần ETL 129 tháng chạy bằng Spark `local[*]` trên một runtime Colab, tức xử lý song song trên một máy; đây không phải Spark cluster phân tán. CLI Colab dựng các lớp dữ liệu, hàng đợi rà soát và dashboard từ CSV/artifact đã có, không chạy lại ETL Spark.

```mermaid
flowchart LR
    subgraph S1["1. Sources"]
        TLC["NYC TLC Yellow Taxi Parquet"]
        LOOKUP["Taxi Zone Lookup"]
    end
    subgraph S2["2. Ingestion"]
        GET["Tải theo tháng trong Colab"]
        MAN["Manifest 129 URL: size, SHA-256, Last-Modified và lúc kiểm tra<br/>ingested_at gốc vẫn để trống"]
    end
    subgraph S3["3. Storage"]
        RAW["Raw Parquet trên SSD tạm<br/>Xóa sau khi ETL"]
        BR["Bronze: manifest tham chiếu<br/>Không lưu raw"]
        SIL["Silver: master tháng 129 dòng"]
        GOLD["Gold: analytics, model, decision CSV"]
        CHK["Checkpoint JSON + df_master trên Drive"]
    end
    subgraph S4["4. Processing"]
        SP["PySpark local[*]<br/>Một máy, xử lý song song"]
        CLEAN["Chuẩn hóa, lọc tháng, Tầng A/B"]
        AGG["Tổng hợp tháng và ghi checkpoint"]
    end
    subgraph S5["5. Analytics"]
        ANA["Top zone, giờ, tip, doanh thu"]
        BT["Backtest 36 tháng và forecast 36 tháng"]
    end
    subgraph S6["6. Presentation"]
        DASH["Dashboard HTML offline + Power BI Desktop (.pbix)"]
    end
    subgraph S7["7. Decision / Action"]
        P95["P95 APE: hiệu chỉnh 24 tháng, rà 12 tháng"]
        QUEUE["Hàng đợi P95: tháng cần rà soát"]
        API["FastAPI loopback<br/>reviews / preview / dispatch"]
        CHANNELS["Webhook / Email SMTP / Telegram<br/>Tắt mặc định"]
        HUMAN["Người phụ trách kiểm tra<br/>và quyết định hành động"]
    end
    TLC --> GET
    GET --> RAW
    GET --> MAN --> BR
    RAW --> SP --> CLEAN --> AGG --> CHK
    CHK --> SIL
    LOOKUP --> ANA
    CHK --> ANA
    SIL --> BT
    ANA --> GOLD
    BT --> GOLD
    GOLD --> DASH
    BT --> P95 --> QUEUE --> API
    API -->|dispatch rõ ràng, bật kênh, có API key| CHANNELS
    QUEUE --> HUMAN
    QUEUE --> GOLD
```

**Lưu trữ:** Bronze của bản CLI là `source_manifest.csv`, chỉ ghi nhận nguồn. Parquet thô nằm tạm trên SSD Colab trong lần ETL và không được đóng gói vào repo. Silver/Gold là các CSV được dựng từ dữ liệu/artifact đã xử lý; CLI không tạo lại checkpoint Spark.

**Quan sát tùy chọn:** profile Docker Compose `monitoring` bổ sung Prometheus và Grafana cho demo Spark standalone gồm master và hai worker. Dashboard đọc metrics thật của tiến trình Spark trên cùng máy vật lý; nó không theo dõi ETL Colab 129 tháng và không thay dashboard HTML/Power BI.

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
| 5 | `pulocationid` | `IntegerType` | Theo nguồn | Chuẩn hóa thành số nguyên; có fallback `null` nếu file thiếu cột. Tệp `2016-01` được kiểm chứng có 10.905.067 giá trị khác null. |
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

Trích đoạn thực tế cho `2019-01` (các số kiểm đếm khớp với master và nhật ký làm sạch; đây không phải toàn bộ JSON checkpoint):

```json
{
  "year": 2019,
  "month": 1,
  "audit": {
    "file_rows_total": 7696617,
    "raw_records": 7696080,
    "out_of_month_records": 537,
    "out_of_month_rate_pct": 0.006977,
    "rejected_tier_a_records": 9802,
    "rejection_rate_tier_a_pct": 0.127364
  },
  "tier_a_forecast": {
    "n_trips": 7686278,
    "sum_distance": 21766134.10,
    "sum_total": 120352654.77
  }
}
```

*   **Tính doanh thu / chuyến:** $\text{revenue\_per\_trip} = \frac{\text{sum\_total}}{\text{n\_trips}}$.
*   **Tính tỷ lệ tip toàn kỳ:** $\text{tip\_rate} = \frac{\sum \text{sum\_tip\_card}}{\sum \text{sum\_fare\_card}}$ (tính trên tập sạch Tầng B).
*   **Tỷ lệ thị phần Top 10 Zone:** $\text{share}_{\text{zone\_i}} = \frac{\text{zone\_counts}_i}{\sum_{\text{all zones}} \text{zone\_counts}}$.

---

## 4. Đặc tả Bảng Master Time-Series (`df_master.parquet`)

> Bảng dưới đây trích số liệu thật từ `artifacts/df_master_backtest_source.csv`; giá trị trình bày được làm tròn.

Task 2.4 sẽ tập hợp 129 file checkpoint và ghi ra file giao tiếp chung:  
`/content/drive/MyDrive/checkpoints_taxi/df_master.parquet` (và `.csv`).  

*   **Bảng do Task 2.4 sinh ra:** Chỉ chứa các trường dữ liệu thống kê thuần túy (bao gồm cả `file_rows_total` phục vụ audit quy mô Big Data). **Tuyệt đối chưa có các cột regime**.
*   **Xử lý tại Task 4.1:** Đội làm mô hình nạp file này vào Pandas và tiến hành tạo thêm 2 biến regime (`regime_covid_shock`, `regime_post_covid_shift`).

### 4.1. Data Schema của `df_master` (Sinh ra từ Task 2.4)
* `ds` (`datetime64[ns]`): Ngày đầu tháng (`2016-01-01`, `2016-02-01`,...)
* `file_rows_total` (`int64`): Tổng dòng vật lý lấy từ metadata footer PyArrow `pq.ParquetFile(...).metadata.num_rows` (đối soát volume, không chạy Spark `count()`)
* `n_trips` (`int64`): Tổng số chuyến đi trong tháng sau lọc Tầng A
* `sum_total` (`float64`): Tổng doanh thu (USD)
* `revenue_per_trip` (`float64`): Doanh thu trung bình trên mỗi chuyến (`sum_total / n_trips`)
* `sum_distance` (`float64`): Tổng quãng đường (dặm)
* `avg_distance` (`float64`): Quãng đường trung bình mỗi chuyến (`sum_distance / n_trips`)

*(Ghi chú: Tại Task 4.1, bảng được bổ sung thêm 2 cột regime kinh tế lượng: `regime_covid_shock` và `regime_post_covid_shift`).*

### 4.2. Năm dòng dữ liệu thật từ `df_master`

Các giá trị dưới đây lấy từ `artifacts/df_master_backtest_source.csv`; số liệu USD/dặm được làm tròn để trình bày.

| Tháng | Dòng file | Chuyến Tầng A | Tổng USD | USD/chuyến | Tổng dặm | Dặm/chuyến |
| :---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2019-12 | 6.896.317 | 6.868.815 | 135.230.524,23 | 19,69 | 20.529.731,78 | 2,99 |
| 2020-04 | 238.073 | 236.479 | 3.922.294,45 | 16,59 | 958.638,65 | 4,05 |
| 2021-06 | 2.834.264 | 2.820.464 | 55.203.528,40 | 19,57 | 19.443.445,92 | 6,89 |
| 2021-07 | 2.821.746 | 2.807.096 | 56.280.538,14 | 20,05 | 21.943.412,70 | 7,82 |
| 2024-01 | 2.964.624 | 2.926.258 | 80.319.647,54 | 27,45 | 10.712.511,91 | 3,66 |

Tại bước tạo biến regime, `regime_covid_shock = 1` cho 2020-04 và 2021-06; `regime_post_covid_shift = 1` từ 2021-07 trở đi. Các cột regime không nằm trong `df_master` gốc.
---

## 5. Tối ưu thực thi Spark trên một máy

### 5.1. Cơ chế Caching Đơn lượt (Single-Pass with Explicit Unpersist)
Để Spark không phải quét lại file Parquet nhiều lần khi thực hiện 2 luồng tổng hợp:
```mermaid
sequenceDiagram
    participant Disk as Local SSD (/content/data_raw)
    participant Spark as Spark Engine
    participant CACHE as Spark Storage (memory/disk)
    participant Drive as Google Drive (/checkpoints)

    Disk->>Spark: Đọc Parquet (Column Pruning: 9 cột)
    Spark->>Spark: Chuẩn hóa Schema & Pushdown Range Filter
    Spark->>CACHE: df.cache() (Spark 4 mặc định MEMORY_AND_DISK_DESER)
    Spark->>CACHE: Query Tier A (lọc tối thiểu → n_trips, sum_total,...)
    Spark->>CACHE: Query Tier B (lọc sâu → 24h/weekend, top zones, tips)
    CACHE->>Drive: Ghi checkpoint_YYYY_MM.json
    Spark->>CACHE: df.unpersist() (giải phóng cache)
    Spark->>Disk: os.remove(raw_parquet_file)
```

### 5.2. Kỹ thuật Join Tối ưu cho Top 10 Địa điểm
* Không nối bảng Zone vào hàng trăm triệu dòng chuyến thô. Trong từng tháng, Spark `groupBy(pulocationid)` tạo bộ đếm zone và ghi vào checkpoint; đây là bước có thể shuffle. Khi cộng counts qua nhiều tháng, mã dùng Python `Counter`, không dùng Spark `groupBy`.
* Luồng cuối đọc checkpoint từ `2016-07` trở đi theo điều kiện mã hiện tại, cộng zone counts bằng Python `Counter`, rồi tạo DataFrame Spark với khoảng 265 ID. Mã broadcast-join DataFrame này với lookup 265 dòng, sau đó mới `orderBy` và `limit(10)`. Phép nối không chạy trên 10 dòng.
* Tệp TLC `2016-01` đã kiểm chứng có `PULocationID`; phạm vi bắt đầu từ `2016-07` là giới hạn cutoff hiện tại của bước tổng hợp, chưa phải kết luận rằng sáu tháng đầu thiếu cột. Việc backfill được theo dõi ở Task 3.4.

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
* **Kịch bản chính sách:** Gán `policy_congestion_fee = 1` từ `01/2025` và trong 36 tháng tương lai. Mô hình SARIMAX/Prophet dùng biến này trực tiếp; Holt-Winters/Seasonal Naive dùng adapter offset cộng tính.
* **Giới hạn:** `revenue_per_trip` được chọn Seasonal Naive. Offset hằng bị trừ trước khi lặp mùa và cộng lại sau đó nên triệt tiêu ở điểm dự báo; không diễn giải là tác động chính sách đầy đủ hay nhân quả. CI của offset là có điều kiện trên hệ số ước lượng.

## 7. Presentation và Decision/Action

- **Presentation:** `pipeline/dashboard.py` tạo tệp HTML tự chứa từ các lớp CSV để mở offline. Nhóm cũng lưu dashboard Power BI Desktop tại `dashboard/powerbi/NYC_Taxi_Dashboard.pbix`; Hình 7.7–7.10 minh họa doanh thu năm, zone, forecast và queue P95. PBIX được mở cục bộ, chưa triển khai Power BI Service.
- **Decision/Action:** `pipeline/decisions.py` tính P95 APE tổng doanh thu từ 24 tháng hiệu chỉnh (`2023-10`–`2025-09`) rồi rà 12 tháng holdout (`2025-10`–`2026-09`). Hàng đợi CSV được cung cấp qua FastAPI local: `GET /reviews`, `POST /notifications/preview` và `POST /notifications/dispatch`. Webhook, Email SMTP và Telegram chỉ hoạt động khi được cấu hình, bật rõ ràng và xác thực bằng API key; mặc định tắt. SQLite ngăn gửi lặp. Ba mươi sáu tháng forecast chưa có actual ở trạng thái chờ; người phụ trách kiểm tra và quyết định, API không tác động hoạt động taxi.
- **CLI Colab:** `run_full_pipeline.py` chỉ xác thực các CSV hiện có, dựng manifest/lớp Bronze-Silver-Gold, decision queue và dashboard. CLI không tải Parquet, không khởi tạo Spark, không chạy lại ETL và không huấn luyện mô hình.

**Checkpoint ứng dụng và Spark checkpoint là hai khái niệm khác nhau.** `checkpoint_YYYY_MM.json` là tệp ứng dụng lưu kết quả tổng hợp tháng để chạy lại an toàn. Nó không gọi cơ chế `DataFrame/RDD.checkpoint()` của Spark và không cắt lineage Spark.

### 7.1. Giám sát demo Spark bằng Grafana

`docker/spark-cluster/compose.yaml` có profile `monitoring`; Prometheus scrape Spark master/worker và driver exporter, Grafana provision datasource/dashboard. Grafana chỉ bind `127.0.0.1:3000`. App `app-20261130031739-0002` xử lý hai tệp Yellow Taxi thật đặt trong MinIO; event log ghi 93 task, 307.963.648 byte input, 153.181.980 byte shuffle read và 153.031.496 byte shuffle write. Hai worker là container trên một host. Sau khi app dừng, driver hiển thị INACTIVE còn master và workers UP. Xem ảnh và đối chiếu metrics ở `evidence/grafana/README.md` và `evidence/grafana/`.
