# REVIEW.md — ĐỐI CHIẾU KIẾN TRÚC, LÝ THUYẾT VÀ YÊU CẦU ĐỒ ÁN

Tài liệu này đối chiếu triển khai NYC Yellow Taxi với slide học phần, báo cáo và artifact thật trong repo. Danh mục thực thi chi tiết nằm ở [TASKS.md](TASKS.md); thiết kế, quy tắc và tiến độ lần lượt ở [ARCHITECTURE.md](ARCHITECTURE.md), [RULES.md](RULES.md), [plan.md](plan.md) và [PROGRESS.md](PROGRESS.md). Cách chạy CLI Colab: [COLAB_RUN.md](COLAB_RUN.md).

---

## 1. THÔNG TIN CHUNG VỀ ĐỒ ÁN

*   **Tên đề tài:** Xây dựng Pipeline Phân tích Biến động Lưu lượng, Doanh thu Taxi New York (2016 – 2026) và Dự báo Chuỗi Thời gian 3 Năm Tới bằng Apache Spark.
*   **Quy trình trình bày:** đủ bảy giai đoạn `Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action`; phạm vi thực thi từng bước được ghi trong TASKS và sơ đồ ở Mục 4.
*   **Nguồn dữ liệu:** Dữ liệu hành trình taxi vàng chính thức từ Ủy ban Taxi và Xe công nghệ New York ([NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)).
*   **Phạm vi thời gian:** 129 tháng liên tục từ **tháng 01/2016 đến tháng 09/2026**.
*   **Quy mô đã đo:** **689,093,408 dòng vật lý** và **683,841,585 chuyến hợp lệ** sau lọc Tầng A. Manifest được stream lại từ 129 URL TLC vào ngày 2026-11-30 ghi nhận tổng **10,342,525,667 byte** cùng SHA-256 và thời điểm quan sát; đây là snapshot nguồn hiện tại, không chứng minh byte dữ liệu trùng với lần ETL lịch sử. Mức RAM đỉnh chưa đo.
*   **Môi trường thực thi & Ràng buộc phần cứng:**
    *   *Google Colab:* Phiên chẩn đoán ngày 2026-11-14 hiển thị 12.67 GB RAM và 107.72 GB dung lượng đĩa; tài nguyên được cấp theo runtime.
    *   *Google Drive:* Lưu trữ bền vững (Persistent Storage), giới hạn 15 GB miễn phí.

---

## 2. ĐỐI CHIẾU KHUNG LÝ THUYẾT MÔN HỌC (CHƯƠNG 1, 2, 4, 5)

Dự án bám sát chặt chẽ các nền tảng lý thuyết được giảng dạy trong học phần:

### 2.1. Chương 1: Giới thiệu Dữ liệu lớn & Mô hình 5V
*   **Volume:** Dữ liệu gồm 689,093,408 dòng vật lý và 683,841,585 chuyến hợp lệ. ETL toàn kỳ chạy `local[*]` trên một node Colab. Job mẫu bổ sung chạy hai worker container trên cùng host vật lý để kiểm tra shuffle, không phải thử nghiệm nhiều host.
*   **Velocity:** NYC TLC công bố dữ liệu chuyến đi; dự án tải và xử lý theo lô (batch) từng tháng.
*   **Variety (Schema Drift):** Sự biến đổi schema qua 10 năm: schema và cách ghi nhận vị trí thay đổi theo thời gian; tệp TLC `2016-01` đã kiểm chứng có `PULocationID`; kiểu dữ liệu cột biến thiên (`passenger_count` từ double sang int); xuất hiện nhiều loại phụ phí mới. Áp dụng nguyên lý *Schema-on-Read*.
*   **Veracity:** Dữ liệu có bản ghi dị biệt; pipeline áp dụng các quy tắc lọc Tầng A và Tầng B đã định nghĩa, đồng thời ghi nhận kết quả kiểm định chất lượng thực tế.
*   **Value:** Cung cấp hiểu biết sâu sắc về sự dịch chuyển thị trường sau COVID-19, tác động của phí tắc nghẽn Manhattan 2025 và dự báo kinh tế lượng 3 năm tới.

### 2.2. Chương 2: Tính toán Song song & Phân tán (Parallel & Distributed Computing)
*   **Scale-out vs Scale-up:** ETL 129 tháng dùng Spark `local[*]` trên một node Colab. Thử nghiệm Docker hai worker container ghi nhận shuffle từ worker khác, nhưng cùng một host vật lý nên chưa đo scale-out nhiều máy. Xử lý file từng tháng và checkpoint giới hạn phạm vi mỗi lượt; mức RAM đỉnh chưa được đo.
*   **Khả năng chịu lỗi (Fault Tolerance) & Checkpointing:** Khắc phục rủi ro runtime Colab bằng checkpoint ứng dụng JSON theo tháng trên Google Drive. Đây là tệp ứng dụng để tiếp tục ETL, khác `DataFrame/RDD.checkpoint()` của Spark; không cắt lineage Spark.

### 2.3. Chương 4: Hệ thống Lưu trữ (Storage Systems & Columnar Storage)
*   **Định dạng Columnar Parquet:** Benchmark Spark 3.5.7 trên tệp thật `2019-01` (19 cột, 7,696,617 dòng) đã hoàn tất 4/4 cấu hình. Đọc đủ 19 cột ghi **110,437,473 byte**; projection 9 cột ghi **100,209,589 byte**, giảm **10,227,884 byte (9.26%)**. Lọc tháng và ngày đều xuất hiện trong `PushedFilters`, nhưng Spark Input Metrics không giảm thêm byte trên mẫu này. Kết quả áp dụng cho tệp và cấu hình đã đo, không khẳng định mức tiết kiệm chung cho TLC.
    *   *Predicate Pushdown:* Spark 4.0.5 `explain(mode="formatted")` trên file `2019-01` hiển thị `PushedFilters: [IsNotNull, GreaterThanOrEqual, LessThan]` cho cả cách lọc hiện tại và ứng viên lọc cột timestamp nguồn trước cast. Physical plan được lưu tại [spark_month_filter_explain_2019_01.txt](artifacts/spark_month_filter_explain_2019_01.txt). Đây là bằng chứng kế hoạch; chưa đo mức giảm byte do lọc hay số Row Group bị bỏ qua.
*   **Phân tầng lưu trữ (Storage Tiering):** Tải file thô về SSD tạm Colab (`/content/data_raw/`), tính toán xong xóa ngay (`os.remove()`), chỉ đẩy checkpoint tóm tắt lên Google Drive để không bao giờ vượt quá hạn mức 15GB Drive miễn phí.

### 2.4. Chương 5: Apache Spark & Data Analytics
*   **Kiến trúc Động cơ:** Driver và Executor; phân tách công việc theo `Job -> Stage -> Task`.
*   **Tối ưu hóa Dependency & Shuffle:**
    *   *Narrow Dependency:* `filter()` và `select()` được nối trong cùng pipeline khi phù hợp với kế hoạch thực thi.
    *   *Broadcast Hash Join (BHJ):* Trong ETL từng tháng, Spark `groupBy(pulocationid)` tạo zone counts trước khi ghi checkpoint. Khi lập Top 10, mã Python cộng các checkpoint bằng `Counter`, tạo DataFrame khoảng 265 ID, rồi Spark broadcast-join với lookup khoảng 265 dòng và mới `orderBy().limit(10)`. Vì vậy phép cộng nhiều tháng không phải Spark `groupBy`; join cũng không phải trên 10 dòng.
*   **Cache:** `df.cache()` giúp tái sử dụng DataFrame cho Tầng A và B; Spark 4 mặc định dùng `MEMORY_AND_DISK_DESER` (DDL_5 slide 30), sau đó gọi `df.unpersist()`.
*   **Múi giờ Session UTC:** Cố định `spark.sql.session.timeZone = "UTC"` để giữ nguyên giờ địa phương New York ghi trong Parquet, không bị lệch giờ cao điểm do múi giờ local của máy chủ Colab.

---

## 3. GIẢI TRÌNH 7 TIÊU CHÍ ĐỒ ÁN CHUẨN (SLIDE 10)

### Tiêu chí 1: Quy trình lựa chọn trong pipeline
*   Quy trình: **bảy giai đoạn Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action**; Spark ETL là một phần trong luồng này.
*   Phân định công nghệ: PySpark chạy `local[*]` trên một node để xử lý dữ liệu theo tháng và tổng hợp thành bảng Master 129 điểm (`df_master.parquet`). Sau đó chuyển sang Statsmodels / Prophet (Pandas) để huấn luyện mô hình chuỗi thời gian chuyên biệt. Phiên chạy này không chứng minh triển khai trên cụm Spark phân tán.

### Tiêu chí 2: Bài toán cụ thể & Tại sao là Big Data
*   *Bài toán:* Phân tích hành vi lịch sử 10 năm (COVID-19 structural shift, phân bố 24h ngày thường/cuối tuần, tỷ lệ tip thẻ, Top 10 zone, phân tích cước phí/chuyến) và dự báo chuỗi thời gian 3 năm tới (10/2026 – 09/2029).
*   *Chứng minh Big Data:* 5V được mô tả theo phạm vi thực tế (Volume: 689,093,408 dòng vật lý; Velocity: dữ liệu công bố, xử lý batch hàng tháng; Variety: schema drift 2016–2026; Veracity: lọc và kiểm định hai tầng; Value: phân tích thay đổi thị trường và chính sách giao thông đô thị). Lần chạy Spark dùng `local[*]` trên một node.

### Tiêu chí 3: Input
*   129 file Parquet từ NYC TLC CloudFront CDN + `taxi_zone_lookup.csv` (265 dòng).
*   Canonical Schema chuẩn hóa đúng **9 cột mục tiêu**: `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `pulocationid`, `payment_type`, `fare_amount`, `tip_amount`, `total_amount`.

### Tiêu chí 4: Output
*   129 files `checkpoint_YYYY_MM.json` (Sums & Counts kết hợp).
*   Bảng Master Time-Series `df_master.parquet` (129 dòng thuần túy, có `file_rows_total`, chưa có cột regime).
*   Bảng phân tích Top 10 Zone (mẫu số là $\sum \text{zone\_counts}$ valid từ 07/2016).
*   Đồ thị phân bố 24h ngày thường vs cuối tuần; Bảng xu hướng tip thẻ tín dụng.
*   Bảng kết quả Backtest 36 tháng (`10/2023 – 09/2026`) so sánh với Baseline Seasonal Naive (tách đoạn trước và sau phí tắc nghẽn 2025).
*   Bảng dự phóng 36 tháng tương lai (`10/2026 – 09/2029`) nhất quán toán học kèm CI 95%.
*   Bộ 4 ảnh minh chứng Spark UI và đoạn trích Execution Plan (`df.explain()`).

### Tiêu chí 5: Công nghệ & Vai trò
*   **PySpark:** ETL 129 tháng chạy `local[*]` trên một node Colab để đọc Parquet, lọc, cache và broadcast join. Job Docker hai worker là minh chứng shuffle bổ sung trên cùng máy vật lý, không thay thế lần ETL này.
*   **DuckDB:** Động cơ độc lập chạy kịch bản đối chiếu logic (Cross-Validation) trên 3 tháng đại diện.
*   **Statsmodels (SARIMAX, ETSModel):** Huấn luyện mô hình hồi quy kinh tế lượng và trích xuất khoảng tin cậy CI 95%.
*   **Prophet (Meta):** Dự báo phi tuyến với các điểm đổi chiều xu hướng (changepoints) thời kỳ COVID-19.
*   **Google Colab & Drive:** Môi trường tính toán ảo hóa và lưu trữ bền vững.
*   **Ngrok:** Mở đường hầm bảo mật quan sát Spark UI (port 4040).

### Tiêu chí 6: Sơ đồ luồng xử lý End-to-End
*(Chi tiết tại sơ đồ Mermaid ở Mục 4).*

### Tiêu chí 7: Kết quả Demo / Thực nghiệm chứng minh
1.  *Cross-Validation PySpark vs DuckDB:* Thẩm định trên 3 tháng (`2016-01`, `2019-01`, `2025-01`). Số đếm khớp 100%, tổng tiền sai số tương đối $\le 10^{-9}$, phân bố 24h khớp 100%.
2.  *Data Sanity Checks 129 tháng:* Đáy COVID 04/2020 sụt $> 70\%$ so với 04/2019; tỷ lệ tháng ma $< 1\%$; tỷ lệ loại Tầng A $< 5\%$ (max $< 20\%$).
3.  *Thẩm định Mô hình trên Test Set 36 tháng:* Đối chiếu với Baseline Seasonal Naive (lặp 12 tháng cuối Train). Nếu không mô hình nào thắng, báo cáo trung thực và chọn Baseline (ADR-08).
4.  *Minh chứng Catalyst Optimizer:* monthly `explain` của `2019-01` được lưu trong [artifacts/](artifacts/); zone-join physical plan có `BroadcastHashJoin` và đã lưu trong [Google Drive](https://drive.google.com/file/d/1I49W2it3-G2ZCzRH_sHYzONRftegjkLA/view?usp=drivesdk). Filter plan có `PushedFilters`.

---

## 4. Sơ đồ luồng dữ liệu bảy giai đoạn

```mermaid
flowchart LR
    subgraph S1["1. Sources"]
        TLC["NYC TLC Yellow Taxi Parquet"]
        ZONE["Taxi Zone Lookup"]
    end
    subgraph S2["2. Ingestion"]
        ING["Tải tháng trên Colab"]
        MAN["Manifest nguồn 129 tháng<br/>Metadata stream lại; thời điểm ETL gốc để trống"]
    end
    subgraph S3["3. Storage"]
        RAW["Raw Parquet trên SSD tạm"]
        BR["Bronze: manifest, không chứa raw"]
        CHECK["Checkpoint ứng dụng + master trên Drive"]
        SIL["Silver: master tháng"]
        GOLD["Gold: analytics/model/decision CSV"]
    end
    subgraph S4["4. Processing"]
        SP["PySpark local[*], một máy"]
        FIL["Schema + filter tháng + Tầng A/B"]
        AGG["Aggregation theo tháng"]
    end
    subgraph S5["5. Analytics"]
        A["Analytics zone/giờ/tip/doanh thu"]
        M["Backtest 36 tháng + forecast 36 tháng"]
    end
    subgraph S6["6. Presentation"]
        DASH["HTML offline + Power BI Desktop PBIX"]
        REPORT["DOCX/PDF, biểu đồ, Spark UI evidence"]
    end
    subgraph S7["7. Decision/Action"]
        P95["P95: 24 tháng hiệu chỉnh → 12 tháng holdout"]
        Q["Review queue với actual, forecast, ngưỡng"]
        API["FastAPI loopback: reviews, preview, dispatch"]
        CHANNEL["Webhook / Email SMTP / Telegram<br/>Tắt mặc định"]
        HUMAN["Người phụ trách kiểm tra<br/>và quyết định hành động"]
    end
    TLC --> ING --> RAW --> SP --> FIL --> AGG --> CHECK
    ING --> MAN --> BR
    CHECK --> SIL
    ZONE --> A
    CHECK --> A
    SIL --> M
    A --> GOLD
    M --> GOLD
    GOLD --> DASH
    M --> P95 --> Q --> GOLD
    Q --> API -->|bật rõ ràng + API key| CHANNEL
    Q --> HUMAN
    GOLD --> REPORT
```

`local[*]` là xử lý song song trong một máy Colab, không phải cluster đa node. Checkpoint JSON theo tháng là checkpoint ứng dụng. Bronze chỉ lập danh mục nguồn; raw vẫn ở TLC và không được giữ trong lớp Bronze. CLI dựng lớp downstream từ CSV sẵn có, không chạy lại Spark.

---

## 5. Bảng quyết định kiến trúc (ADR-01 đến ADR-15)

| Mã ADR | Tiêu đề Quyết định | Bối cảnh & Vấn đề | Quyết định Kỹ thuật Chính |
| :---: | :--- | :--- | :--- |
| **ADR-01** | Cắt giảm Canonical Schema còn 9 cột | File Parquet chứa 19 cột, nhiều cột không dùng gây tốn I/O | Cắt bỏ hoàn toàn các cột thừa (`dolocationid`, `airport_fee`...), chỉ nạp đúng 9 cột mục tiêu. |
| **ADR-02** | Lọc Timestamp Range giữ Predicate Pushdown | Hàm `year()`/`month()` làm mất pushdown Parquet | Dùng dải chuỗi nửa đóng nửa mở `pickup >= 'YYYY-MM-01' AND pickup < 'NEXT_MONTH-01'`. |
| **ADR-03** | Associative Aggregation (Tổng & Số đếm) | Lưu giá trị trung bình ở checkpoint gây nghịch lý Simpson | Checkpoint chỉ lưu Sums và Counts, triệt tiêu sai số khi cộng dồn toàn kỳ. |
| **ADR-04** | Tránh bẫy biến giả & Cố định Train/Test | Đưa 3 biến COVID gây đa cộng tuyến hoàn hảo; chia mốc cũ làm lệch biến phí | Bỏ `pre_covid` làm nhóm cơ sở. Cố định Train: 01/2016–09/2023, Test: 10/2023–09/2026. |
| **ADR-05** | Spark ETL → Pandas time series | Mô hình có 129 điểm tháng; DDL_5 slide 9 ghi workload nhỏ có thể không phù hợp khi overhead phân tán vượt lợi ích | Spark tổng hợp dữ liệu; Statsmodels/Prophet chạy trên master nhỏ. `local[*]` một node. |
| **ADR-06** | Cố định Múi giờ UTC Session & Kiểm chứng | Giờ Parquet là giờ NY; múi giờ máy chủ Colab làm dịch chuyển đỉnh cao điểm | Đặt `session.timeZone = "UTC"`. Bắt buộc so sánh phân bố 24h giữa Spark và DuckDB trên 2019-01. |
| **ADR-07** | Thống nhất Audit & Tách 2 Tỷ lệ Loại trừ | Trộn lẫn giữa lỗi ingestion (tháng ma) và lỗi nghiệp vụ (Tầng A) | Thống nhất tên biến audit. Tách riêng tỷ lệ tháng ma ($<1\%$) và tỷ lệ loại Tầng A ($<5\%$). |
| **ADR-08** | Seasonal Naive và liêm chính | Tránh data leakage | Chọn MAPE thấp nhất theo chuỗi; Seasonal Naive hợp lệ khi là mô hình tốt nhất. Không tinh chỉnh trên Test. |
| **ADR-09** | Xử lý Khoảng tin cậy CI cho Holt-Winters | Class `ExponentialSmoothing` không tích hợp tính CI sẵn | Dùng `ETSModel` hoặc mô phỏng nếu Holt-Winters cần CI 95%. Tổng doanh thu dùng Point Forecast. |
| **ADR-10** | Đối chiếu độc lập bằng DuckDB | Cần kiểm chứng bộ lọc, ép kiểu, giờ và tiền | Đối chiếu 2016-01, 2019-01, 2025-01; tệp 2016-01 đã kiểm chứng có `PULocationID`; số đếm khớp, sai số tiền ≤ 10⁻⁹. |
| **ADR-11** | Giới hạn diễn giải offset phí | `revenue_per_trip` được chọn bằng Seasonal Naive | Mã trừ offset cộng tính trước bước lặp mùa rồi cộng lại; offset hằng triệt tiêu. Không tuyên bố đo đầy đủ/nhân quả tác động phí. |


| **ADR-12** | Đếm dòng bằng footer | Tránh quét Parquet lần hai | Dùng `pq.ParquetFile(...).metadata.num_rows`. |
| **ADR-13** | Hiệu chỉnh ngưỡng P95 | Cần giữ holdout độc lập | P95 APE trên 24 tháng đầu; áp dụng cho 12 tháng cuối; forecast chưa có actual ở trạng thái chờ. |
| **ADR-14** | CLI chạy downstream | ETL 129 tháng đã có kết quả | CLI đọc CSV, không tải Parquet, chạy Spark hoặc huấn luyện lại. |
| **ADR-15** | Metadata lịch sử trung thực | Checkpoint cũ không ghi hash/time | Có thể quan sát lại URL TLC và ghi thời điểm thu thập; không backdate thành metadata của lần ETL. `ingested_at_utc` gốc để trống. |

---

## 6. HIỆN TRẠNG DỰ ÁN & DANH MỤC NHIỆM VỤ (TASKS STATUS)

### 6.1. Hiện trạng triển khai

- ETL 129 tháng, analytics, backtest và forecast toàn kỳ được ghi trong runtime ngày 2026-11-13. Phiên preflight Colab ngày 2026-11-14 xác nhận Spark 4.0.5, Spark UI qua Ngrok và chạy một tháng mẫu.
- Task 6.1 và 6.2 hoàn tất ngày 2026-11-14: bốn ảnh Spark UI được lưu trong `evidence/`, chèn vào phụ lục C; báo cáo hiện hành ở repo có liên kết trong README.
- Các task bổ sung 1.5, 1.6, 2.6, 6.3, 7.1 và 7.2 có mã/đầu ra downstream trong repo. Task 3.4 còn mở để backfill zone counts 01–06/2016.
- Danh mục có **27 task: 26 hoàn thành, 1 đang mở** (backfill Top zone). Bốn ca I/O và demo shuffle hai worker là thực nghiệm bổ sung, không làm thay đổi kết quả ETL 129 tháng. Bảng owner, phụ thuộc, DoD và trạng thái đầy đủ tại [TASKS.md](TASKS.md); không nhân đôi bảng dễ lệch.
- Scope Top 10 hiện tại là 2016-07–2026-09 do cutoff bước tổng hợp. Tệp `2016-01` có pickup IDs nhưng chưa có output backfill cho đủ sáu tháng đầu.

### 6.2. Quy trình đã có trong repo

| Giai đoạn | Artifact/thành quả |
|---|---|
| Sources | TLC Yellow Taxi Parquet và Taxi Zone Lookup |
| Ingestion | Downloader theo tháng; metadata snapshot của 129 URL TLC có SHA-256/dung lượng/thời điểm quan sát; thời điểm ETL gốc vẫn để trống |
| Storage | Checkpoint/master Drive; Bronze manifest-only; Silver/Gold từ CSV |
| Processing | Spark `local[*]` một máy, schema, lọc, aggregation và sanity check |
| Analytics | Analytics hành vi, backtest 36 tháng và forecast 36 tháng |
| Presentation | Dashboard HTML offline; Power BI Desktop `.pbix`; Hình 7.7–7.10 trong báo cáo; chưa có Power BI Service |
| Decision/Action | P95 queue, FastAPI preview/dispatch tùy chọn; người phụ trách quyết định hành động |

**Khoảng trống hiện tại:** Top 10 chưa bao gồm sáu tháng đầu 2016; không thay biểu đồ/phần trăm cho đến khi Task 3.4 tạo và đối soát dữ liệu mới.

### 6.3. Bổ sung kiểm chứng ngày 30/11/2026

- **Manifest:** đủ 129/129 URL có kích thước và SHA-256 của snapshot nguồn quan sát ngày 2026-11-30; `ingested_at_utc` lịch sử vẫn để trống vì không thể suy ra từ checkpoint.
- **Dự báo:** Rolling Seasonal Naive one-step walk-forward có MAPE 4.34% cho USD/chuyến và 9.72% cho tổng doanh thu suy ra. Kết quả này là đánh giá bổ sung, không thay forecast open-loop cố định 36 tháng.
- **Parquet I/O:** đủ 4/4 ca. Projection 9 cột giảm 9,26% Input Metrics so với đọc đủ 19 cột; các bộ lọc tháng/ngày được push xuống nhưng không giảm thêm byte trên tệp 2019-01. Ở từng ca scan, byte đọc được ghi nhận trên một executor.
- **Cụm Spark/MinIO:** job mẫu 2019-01 và 2019-02 chạy qua một master và hai worker container. Event log có 93 task events, 153.031.496 byte shuffle ghi và 76.583.442 byte remote shuffle read. Hai worker là container trên cùng máy, không phải hai host vật lý; ETL 129 tháng không chạy lại trên cụm này.
- **Bản báo cáo:** DOCX có Bảng 5.1, Bảng 5.2 và Hình 5.7 từ log/thực nghiệm. PDF được xuất từ Word sau khi cập nhật TOC; đã raster hóa và rà đủ 53 trang, bảng mới không còn bị tách tiêu đề khỏi dữ liệu.

### 6.4. Grafana/Prometheus và hoàn thiện tiêu chí báo cáo

- Profile Docker Compose tùy chọn giám sát metrics thật từ Spark master, hai worker và driver; ảnh trong `evidence/grafana/`. Demo dùng hai tệp TLC trên cùng một máy, không đại diện cluster đa host hay ETL Colab 129 tháng.
- Event log app `app-20261130031739-0002`: 93 task; input 307.963.648 byte; shuffle read 153.181.980 byte, gồm 76.583.442 remote và 76.598.538 local; shuffle write 153.031.496 byte. Prometheus counters đã được đối chiếu với event log.
- Báo cáo đã bổ sung công thức MAE/RMSE/MAPE, Seasonal Naive, cấu hình SARIMAX/Prophet, cách dựng forecast và P95, pseudo-code ETL, profile đầy đủ theo trường/năm/tháng, lý do chọn bảy chặng, ưu/nhược điểm và tài liệu tham khảo. PDF 53 trang được raster hóa, rà tất cả trang và sửa ngắt bảng ở Mục 2.5–2.6.
