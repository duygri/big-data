# REVIEW.md — TỔNG HỢP KIẾN TRÚC, LUẬN CHỨNG LÝ THUYẾT & CHECKLIST THẨM ĐỊNH ĐỒ ÁN BIG DATA

> **Mục đích tài liệu:** Tài liệu này được biên soạn để cung cấp bức tranh toàn cảnh, chi tiết và có hệ thống về Đồ án môn học Nhập môn Dữ liệu lớn (Big Data). Người dùng có thể chuyển tiếp file này cho các chuyên gia kiến trúc / mô hình AI (như Claude) để độc lập kiểm chứng, rà soát và xác nhận tính đúng đắn về kỹ thuật, phương pháp luận và sự bám sát chương trình lý thuyết.
> 
> **Tài liệu tham chiếu trong workspace:**  
> - [plan.md](file:///d:/bigdata/plan.md) — Kế hoạch tổng thể và lộ trình 6 giai đoạn.  
> - [RULES.md](file:///d:/bigdata/RULES.md) — Quy tắc kỹ thuật bất biến, rào chắn kinh tế lượng và an toàn Colab.  
> - [ARCHITECTURE.md](file:///d:/bigdata/ARCHITECTURE.md) — Thiết kế kiến trúc chi tiết, Canonical Schema, Single-Pass sequence.  
> - [TASKS.md](file:///d:/bigdata/TASKS.md) — Danh mục 19 nhiệm vụ nguyên tử (atomic tasks) kèm Definition of Done (DoD).  
> - [PROGRESS.md](file:///d:/bigdata/PROGRESS.md) — Sổ tay 11 Quyết định Kiến trúc (ADR-01 đến ADR-11), Data Sanity Log và Risk Matrix.  

---

## 1. THÔNG TIN CHUNG VỀ ĐỒ ÁN

*   **Tên đề tài:** Xây dựng Pipeline Phân tích Biến động Lưu lượng, Doanh thu Taxi New York (2016 – 2026) và Dự báo Chuỗi Thời gian 3 Năm Tới bằng Apache Spark.
*   **Chặng quy trình lựa chọn:** **`Processing → Analytics`** (chặng trung tâm trong Data Pipeline).
*   **Nguồn dữ liệu:** Dữ liệu hành trình taxi vàng chính thức từ Ủy ban Taxi và Xe công nghệ New York ([NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)).
*   **Phạm vi thời gian:** 129 tháng liên tục từ **tháng 01/2016 đến tháng 09/2026**.
*   **Quy mô đã đo:** **689,093,408 dòng vật lý** và **683,841,585 chuyến hợp lệ** sau lọc Tầng A. Dung lượng Parquet nén và mức RAM cần thiết **chưa đo**.
*   **Môi trường thực thi & Ràng buộc phần cứng:**
    *   *Google Colab:* Phiên chẩn đoán ngày 2026-11-14 hiển thị 12.67 GB RAM và 107.72 GB dung lượng đĩa; tài nguyên được cấp theo runtime.
    *   *Google Drive:* Lưu trữ bền vững (Persistent Storage), giới hạn 15 GB miễn phí.

---

## 2. ĐỐI CHIẾU KHUNG LÝ THUYẾT MÔN HỌC (CHƯƠNG 1, 2, 4, 5)

Dự án bám sát chặt chẽ các nền tảng lý thuyết được giảng dạy trong học phần:

### 2.1. Chương 1: Giới thiệu Dữ liệu lớn & Mô hình 5V
*   **Volume:** Dữ liệu gồm 689,093,408 dòng vật lý và 683,841,585 chuyến hợp lệ. Phiên Spark được kiểm chứng chạy `local[*]` trên một node Colab; đây không phải cụm phân tán thật.
*   **Velocity:** NYC TLC công bố dữ liệu chuyến đi; dự án tải và xử lý theo lô (batch) từng tháng.
*   **Variety (Schema Drift):** Sự biến đổi schema qua 10 năm: nửa đầu 2016 dùng tọa độ GPS (thiếu cột `PULocationID`), từ 07/2016 chuyển sang 265 Taxi Zones; kiểu dữ liệu cột biến thiên (`passenger_count` từ double sang int); xuất hiện nhiều loại phụ phí mới. Áp dụng nguyên lý *Schema-on-Read*.
*   **Veracity:** Dữ liệu có bản ghi dị biệt; pipeline áp dụng các quy tắc lọc Tầng A và Tầng B đã định nghĩa, đồng thời ghi nhận kết quả kiểm định chất lượng thực tế.
*   **Value:** Cung cấp hiểu biết sâu sắc về sự dịch chuyển thị trường sau COVID-19, tác động của phí tắc nghẽn Manhattan 2025 và dự báo kinh tế lượng 3 năm tới.

### 2.2. Chương 2: Tính toán Song song & Phân tán (Parallel & Distributed Computing)
*   **Scale-out vs Scale-up:** Thực nghiệm này dùng Spark `local[*]` trên một node Colab, không phải scale-out trên cụm. Xử lý file từng tháng và checkpoint giúp giới hạn phạm vi mỗi lượt; mức RAM đỉnh chưa được đo.
*   **Khả năng chịu lỗi (Fault Tolerance) & Checkpointing:** Khắc phục rủi ro mất runtime bất ngờ của Colab bằng cơ chế **Idempotent Checkpointing** trên Google Drive. Mỗi tháng sinh ra 1 file JSON độc lập (<100KB). Khi chạy lại, hệ thống tự động bỏ qua các tháng đã có checkpoint, chỉ mất tối đa công sức của 1 tháng đang chạy dở.

### 2.3. Chương 4: Hệ thống Lưu trữ (Storage Systems & Columnar Storage)
*   **Định dạng Columnar Parquet:** Parquet tổ chức dữ liệu theo cột; pipeline chỉ chọn 9 trường canonical. Mức tiết kiệm I/O và codec nén của các file trong lần chạy này chưa được đo/xác nhận.
    *   *Predicate Pushdown:* Spark 4.0.5 `explain(mode="formatted")` trên file `2019-01` hiển thị `PushedFilters: [IsNotNull, GreaterThanOrEqual, LessThan]` cho cả cách lọc hiện tại và ứng viên lọc cột timestamp nguồn trước cast. Physical plan được lưu tại [spark_month_filter_explain_2019_01.txt](artifacts/spark_month_filter_explain_2019_01.txt). Đây là bằng chứng kế hoạch; chưa đo số Row Group hay lượng I/O thực tế.
*   **Phân tầng lưu trữ (Storage Tiering):** Tải file thô về SSD tạm Colab (`/content/data_raw/`), tính toán xong xóa ngay (`os.remove()`), chỉ đẩy checkpoint tóm tắt lên Google Drive để không bao giờ vượt quá hạn mức 15GB Drive miễn phí.

### 2.4. Chương 5: Apache Spark & Data Analytics
*   **Kiến trúc Động cơ:** Driver và Executor; phân tách công việc theo `Job -> Stage -> Task`.
*   **Tối ưu hóa Dependency & Shuffle:**
    *   *Narrow Dependency:* `filter()` và `select()` được nối trong cùng pipeline khi phù hợp với kế hoạch thực thi.
    *   *Broadcast Hash Join (BHJ):* Nhóm zone trước khi nối với bảng tra cứu broadcast, nên join làm việc trên tối đa 265 nhóm zone đã tổng hợp thay vì 689M dòng thô. `groupBy` vẫn phát sinh shuffle nhỏ; `limit(10)` hiện được áp dụng sau join.
*   **Single-Pass In-Memory Caching:** Gọi `df.cache()` trong bộ nhớ JVM để tính toán đồng thời Tầng A (Dự báo) và Tầng B (Hành vi) trong 1 lượt đọc, sau đó gọi ngay `df.unpersist()` và giải phóng bộ nhớ.
*   **Múi giờ Session UTC:** Cố định `spark.sql.session.timeZone = "UTC"` để giữ nguyên giờ địa phương New York ghi trong Parquet, không bị lệch giờ cao điểm do múi giờ local của máy chủ Colab.

---

## 3. GIẢI TRÌNH 7 TIÊU CHÍ ĐỒ ÁN CHUẨN (SLIDE 10)

### Tiêu chí 1: Quy trình lựa chọn trong pipeline
*   Chặng: **`Processing → Analytics`**.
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
*   **PySpark:** Spark chạy `local[*]` trên một node Colab; thực hiện đọc Parquet, lọc, cache và broadcast join trong môi trường đơn node.
*   **DuckDB:** Động cơ độc lập chạy kịch bản đối chiếu logic (Cross-Validation) trên 3 tháng đại diện.
*   **Statsmodels (SARIMAX, ETSModel):** Huấn luyện mô hình hồi quy kinh tế lượng và trích xuất khoảng tin cậy CI 95%.
*   **Prophet (Meta):** Dự báo phi tuyến với các điểm đổi chiều xu hướng (changepoints) thời kỳ COVID-19.
*   **Google Colab & Drive:** Môi trường tính toán ảo hóa và lưu trữ bền vững.
*   **Ngrok:** Mở đường hầm bảo mật quan sát Spark UI (port 4040).

### Tiêu chí 6: Sơ đồ luồng xử lý End-to-End
*(Chi tiết tại Mermaid Diagram ở Mục 6 bên dưới).*

### Tiêu chí 7: Kết quả Demo / Thực nghiệm chứng minh
1.  *Cross-Validation PySpark vs DuckDB:* Thẩm định trên 3 tháng (`2016-01`, `2019-01`, `2025-01`). Số đếm khớp 100%, tổng tiền sai số tương đối $\le 10^{-9}$, phân bố 24h khớp 100%.
2.  *Data Sanity Checks 129 tháng:* Đáy COVID 04/2020 sụt $> 70\%$ so với 04/2019; tỷ lệ tháng ma $< 1\%$; tỷ lệ loại Tầng A $< 5\%$ (max $< 20\%$).
3.  *Thẩm định Mô hình trên Test Set 36 tháng:* Đối chiếu với Baseline Seasonal Naive (lặp 12 tháng cuối Train). Nếu không mô hình nào thắng, báo cáo trung thực và chọn Baseline (ADR-08).
4.  *Minh chứng Catalyst Optimizer:* monthly `explain` của `2019-01` được lưu trong [artifacts/](artifacts/); zone-join physical plan có `BroadcastHashJoin` và đã lưu trong [Google Drive](https://drive.google.com/file/d/1I49W2it3-G2ZCzRH_sHYzONRftegjkLA/view?usp=drivesdk). Filter plan có `PushedFilters`.

---

## 4. SƠ ĐỒ LUỒNG DỮ LIỆU TỔNG THỂ (MERMAID DIAGRAM)

```mermaid
flowchart TD
    subgraph INGESTION["1. TẦNG THU THẬP & LƯU TẠM (Chương 1 & 4)"]
        CDN["NYC TLC CloudFront CDN (129 Parquet Files)"]
        SSD["Tải từng tháng về SSD Colab: /content/data_raw/"]
        DIM["taxi_zone_lookup.csv (265 dòng)"]
        CDN -->|"Idempotent Downloader (Task 1.3)"| SSD
    end

    subgraph SPARK["2. TẦNG PYSPARK local[*] TRÊN MỘT NODE (Chương 5)"]
        SP1["Đọc Parquet: Column Pruning (9 cột chuẩn)"]
        SP2["Schema Normalizer (cast kiểu, bù null pulocationid)"]
        SP3["Predicate Pushdown: pickup in [YYYY-MM-01, NEXT_MONTH-01)"]
        SP4["df.cache() vào RAM JVM"]
        
        T_A["【TẦNG A: DỰ BÁO】<br/>Lọc tối thiểu: fare > 0, total 0..1000<br/>BẢO TOÀN passenger_count = 0/null<br/>-> n_trips, sum_distance, sum_fare, sum_total"]
        T_B["【TẦNG B: HÀNH VI】<br/>Lọc sâu: passenger > 0, duration 1..180m, speed < 65<br/>-> Phân bố (hour, is_weekend)<br/>-> zone_counts, card_tips"]
        
        CLEAN["df.unpersist() & Xóa file thô khỏi SSD Colab"]

        SSD --> SP1 --> SP2 --> SP3 --> SP4
        SP4 --> T_A
        SP4 --> T_B
        T_A & T_B --> CLEAN
    end

    subgraph DRIVE["3. TẦNG CHECKPOINT BỀN VỮNG (Chương 2: Fault Tolerance)"]
        CHK["129 Checkpoints: checkpoint_YYYY_MM.json (<100KB)"]
        MST["df_master.parquet (129 dòng dữ liệu thuần túy)"]
        T_A & T_B -->|"Lưu độc lập từng tháng lên Drive (Task 2.3)"| CHK
        CHK -->|Gom lũy kế tại Task 2.4| MST
    end

    subgraph ANALYTICS["4. TẦNG PHÂN TÍCH & DỰ BÁO CHUYÊN BIỆT"]
        AN1["Phân tích Top 10 Zone (Task 3.1)"]
        AN2["Phân tích Phân bố 24h & Tip thẻ (Task 3.2)"]
        REG["Tạo 2 biến Regime tại Task 4.1:<br/>regime_covid_shock & regime_post_covid_shift"]
        MDL["Huấn luyện & Backtest 36 tháng (Task 4.2 & 4.3):<br/>- Baseline Seasonal Naive (lặp 12 tháng cuối Train)<br/>- Holt-Winters / ETSModel (có CI 95%)<br/>- SARIMAX (2 regime, bỏ phí tắc nghẽn)<br/>- Prophet (changepoints COVID)"]

        CHK --> AN1
        DIM -.->|"Broadcast Hash Join"| AN1
        CHK --> AN2
        MST --> REG --> MDL
    end

    subgraph SERVING["5. DỰ BÁO TƯƠNG LAI & MINH CHỨNG"]
        FC1["Tái huấn luyện toàn kỳ 129 tháng (Task 5.1)<br/>(Bổ sung biến policy_congestion_fee)"]
        FC2["Dự báo độc lập: Trips & RevPerTrip (CI 95%)"]
        FC3["Dự báo điểm Nhất quán Toán học:<br/>TotalRevenue = Trips x RevPerTrip"]
        OUT["Báo cáo Word + 4 Ảnh Spark UI Ngrok + forecast_taxi_3years.png"]

        MDL -->|Chọn mô hình thắng Baseline| FC1 --> FC2 --> FC3 --> OUT
        SP4 -.->|"Ngrok Tunnel Port 4040"| OUT
    end
```

---

## 5. BẢNG TỔNG HỢP 11 QUYẾT ĐỊNH KIẾN TRÚC (ADR-01 ĐẾN ADR-11)

| Mã ADR | Tiêu đề Quyết định | Bối cảnh & Vấn đề | Quyết định Kỹ thuật Chính |
| :---: | :--- | :--- | :--- |
| **ADR-01** | Cắt giảm Canonical Schema còn 9 cột | File Parquet chứa 19 cột, nhiều cột không dùng gây tốn I/O | Cắt bỏ hoàn toàn các cột thừa (`dolocationid`, `airport_fee`...), chỉ nạp đúng 9 cột mục tiêu. |
| **ADR-02** | Lọc Timestamp Range giữ Predicate Pushdown | Hàm `year()`/`month()` làm mất pushdown Parquet | Dùng dải chuỗi nửa đóng nửa mở `pickup >= 'YYYY-MM-01' AND pickup < 'NEXT_MONTH-01'`. |
| **ADR-03** | Associative Aggregation (Tổng & Số đếm) | Lưu giá trị trung bình ở checkpoint gây nghịch lý Simpson | Checkpoint chỉ lưu Sums và Counts, triệt tiêu sai số khi cộng dồn toàn kỳ. |
| **ADR-04** | Tránh bẫy biến giả & Cố định Train/Test | Đưa 3 biến COVID gây đa cộng tuyến hoàn hảo; chia mốc cũ làm lệch biến phí | Bỏ `pre_covid` làm nhóm cơ sở. Cố định Train: 01/2016–09/2023, Test: 10/2023–09/2026. |
| **ADR-05** | Chuyển tiếp PySpark sang Pandas Time-Series | Spark MLlib không tối ưu cho chuỗi đơn biến 129 điểm | Dùng Spark tổng hợp dữ liệu chuyến thành bảng Master 129 dòng, rồi chuyển sang Statsmodels/Prophet. |
| **ADR-06** | Cố định Múi giờ UTC Session & Kiểm chứng | Giờ Parquet là giờ NY; múi giờ máy chủ Colab làm dịch chuyển đỉnh cao điểm | Đặt `session.timeZone = "UTC"`. Bắt buộc so sánh phân bố 24h giữa Spark và DuckDB trên 2019-01. |
| **ADR-07** | Thống nhất Audit & Tách 2 Tỷ lệ Loại trừ | Trộn lẫn giữa lỗi ingestion (tháng ma) và lỗi nghiệp vụ (Tầng A) | Thống nhất tên biến audit. Tách riêng tỷ lệ tháng ma ($<1\%$) và tỷ lệ loại Tầng A ($<5\%$). |
| **ADR-08** | Chuẩn hóa Baseline Seasonal Naive & Liêm chính | Nguy cơ overfitting / data leakage nếu tinh chỉnh tham số trên Test set | Cố định Baseline lặp 12 tháng cuối Train. Cấm sửa tham số theo Test. Nếu không thắng Baseline, dùng Baseline làm dự báo. |
| **ADR-09** | Xử lý Khoảng tin cậy CI cho Holt-Winters | Class `ExponentialSmoothing` không tích hợp tính CI sẵn | Dùng `ETSModel` hoặc mô phỏng nếu Holt-Winters cần CI 95%. Tổng doanh thu dùng Point Forecast. |
| **ADR-10** | Đối chiếu Logic Độc lập (Cross-Validation) | Cần chứng minh tính đúng đắn của code PySpark trước khi chạy hàng loạt | Viết script DuckDB đối chiếu trên 3 tháng (2016-01, 2019-01, 2025-01): số đếm khớp 100%, tiền sai số $\le 10^{-9}$. |
| **ADR-11** | Kích hoạt Biến Phí Tắc nghẽn khi Tái Huấn luyện | Biến phí 2025 có phương sai = 0 trong Train Backtest nhưng là thực tế ở tương lai | Khi tái huấn luyện 129 tháng ở Task 5.1, thêm biến `policy_congestion_fee` (=1 từ 01/2025 và tương lai); nêu rõ giới hạn nghiên cứu. |

---

## 6. HIỆN TRẠNG DỰ ÁN & DANH MỤC NHIỆM VỤ (TASKS STATUS)

### 6.1. Hiện trạng triển khai
*   **Mã nguồn và thực thi:** Lần chạy ETL 129 tháng, phân tích, backtest và forecast được ghi trong runtime ngày 2026-11-13. Phiên Colab ngày 2026-11-14 đã thêm `NGROK_AUTH_TOKEN`, mở được Spark UI và chạy preflight một tháng. Spark chạy `local[*]` trên một node Colab, không phải cụm phân tán thật.
*   **Task 1.2:** Đã hoàn thành ngày 2026-11-14: Spark 4.0.5 khởi động và Ngrok mở Spark UI.
*   **Task 6.1:** Còn mở. Đã quan sát/chụp DAG, Stages, Shuffle, Memory trong phiên điều khiển, nhưng bốn ảnh chưa được lưu thành tệp trong workspace và chưa đưa vào phụ lục báo cáo. Physical plan tháng `2019-01` có `PushedFilters` ở cả cách lọc hiện tại và ứng viên lọc cột nguồn trước cast; file kết quả nằm trong `artifacts/`.
*   **Task 6.2:** Bản DOCX/PDF tại workspace đã có nguồn dữ liệu, sơ đồ luồng, bảy biểu đồ và lưu ý về forecast, Spark `local[*]` một node, Seasonal Naive và CI rộng. Task còn mở đến khi bốn ảnh Spark UI được lưu thành tệp và chèn vào phụ lục; số liệu preflight một tháng được phân biệt với runtime toàn kỳ 2026-11-13.

### 6.2. Danh mục 19 Tasks phân công theo 5 Thành viên

| Mã Task | Tên Nhiệm vụ | Owner | Phụ thuộc | Tiêu chí Hoàn thành Đo được (DoD) |
| :---: | :--- | :---: | :---: | :--- |
| **1.1** | Khởi tạo Colab & Mount Google Drive | Thành viên 1 | Không | Mount thành công, thư mục `checkpoints_taxi/` hiển thị trên Drive. |
| **1.2** | Cấu hình SparkSession UTC & Ngrok | Thành viên 1 | Task 1.1 | `spark.version` hiển thị, link Ngrok mở được Spark UI port 4040. |
| **1.3** | Idempotent Downloader & Zone Lookup | Thành viên 1 | Task 1.1 | `taxi_zone_lookup.csv` đủ 265 dòng, hàm bỏ qua tải nếu có checkpoint. |
| **1.4** | Benchmark 2 Tháng & Đối chiếu DuckDB | Thành viên 1 | Task 2.3 | Đo tốc độ dòng/giây; đối chiếu 3 tháng khớp 100% số đếm, tiền sai số $\le 10^{-9}$. |
| **2.1** | Xây dựng Schema Normalizer (9 cột) | Thành viên 2 | Task 1.2, 1.3 | Test trên `2016-01` (bù null zone) và `2024-01` ra đúng 9 cột canonical. |
| **2.2** | Bộ Lọc Pushdown Range & Lọc 2 Tầng | Thành viên 2 | Task 2.1 | Không có tháng ma, bảo toàn chuyến 0 khách ở Tầng A; `.explain()` thấy `PushedFilters`. |
| **2.3** | Single-Pass Cache, Aggregator & Unpersist | Thành viên 2 | Task 2.2 | Xuất `checkpoint_YYYY_MM.json` đúng chuẩn audit; xóa file thô giải phóng SSD. |
| **2.4** | Vòng lặp 129 Tháng & Xuất Bảng Master | Thành viên 2 | Task 1.4, 2.3 | Đủ 129 checkpoints; xuất `df_master.parquet` thuần túy (có `file_rows_total`, chưa có regime). |
| **2.5** | Data Sanity Checks Toàn kỳ | Thành viên 3 | Task 2.4 | Đáy COVID 04/2020 sụt $>70\%$; tháng ma $<1\%$; Tầng A $<5\%$; kiểm chứng volume. |
| **3.1** | Phân tích Top 10 Zone (Broadcast Join) | Thành viên 3 | Task 2.5 | Bảng Top 10 kèm % thị phần (mẫu số $\sum \text{zone\_counts}$); DAG thấy `BroadcastHashJoin`. |
| **3.2** | Phân bố 24h & Tỷ lệ Tip Thẻ | Thành viên 3 | Task 2.5 | Đồ thị 24h tách ngày thường vs cuối tuần; bảng tỷ lệ tip qua thẻ qua từng năm. |
| **3.3** | Phân tích Doanh thu Danh nghĩa vs Cước/chuyến | Thành viên 3 | Task 2.5 | Đồ thị so sánh tăng trưởng; giải trình trung tính bước nhảy phí tắc nghẽn 2025. |
| **4.1** | Lập Bảng Master Pandas & 2 Biến Regime | Thành viên 4 | Task 2.4 (Mock §4) | Bổ sung `regime_covid_shock` và `regime_post_covid_shift`; kiểm tra không có đa cộng tuyến. |
| **4.2** | Cố định Train/Test & Baseline Seasonal Naive | Thành viên 4 | Task 4.1 | Train: 01/2016–09/2023, Test: 10/2023–09/2026. Tính RMSE/MAE/MAPE của Baseline. |
| **4.3** | Huấn luyện & Đánh giá Độc lập trên Test | Thành viên 4 | Task 4.2 | Bảng so sánh 3 mô hình vs Baseline; ETSModel cho CI Holt-Winters; chấp nhận trung thực nếu không thắng. |
| **5.1** | Tái Huấn luyện Toàn kỳ & Dự báo Nhất quán | Thành viên 4 | Task 4.3 | Thêm biến `policy_congestion_fee`; dự báo độc lập Trips & Rev/Trip (CI 95%), nhân ra Total Revenue điểm. |
| **5.2** | Trực quan hóa Đồ thị Toàn diện | Thành viên 4 | Task 5.1 | File ảnh độ phân giải cao `forecast_taxi_3years.png` nối liền 10 năm lịch sử và 3 năm dự báo. |
| **6.1** | Trích xuất Minh chứng Spark UI Ngrok | Thành viên 5 | Task 1.2, 2.4 | Bộ 4 ảnh Spark UI (DAG, Stages, Shuffle, Memory) và đoạn trích `.explain()`. |
| **6.2** | Soạn thảo Báo cáo Nghiệm thu Chuẩn 7 Mục | Thành viên 5 | Tất cả | Báo cáo hoàn chỉnh (`.docx`/`.pdf`), số liệu khớp 100% với notebook thực thi. |

---

## 7. CHECKLIST KIỂM ĐỊNH DÀNH CHO CLAUDE (EXTERNAL REVIEW QUESTIONS)

Khi gửi tài liệu này sang Claude, người dùng có thể yêu cầu Claude tập trung kiểm chứng các câu hỏi bản lề sau:

1.  **Về Khung Kinh tế lượng:** Việc loại bỏ `regime_pre_covid` làm nhóm cơ sở xử lý bẫy biến giả (Dummy Variable Trap) như thế nào? Việc phân tách Train (01/2016–09/2023) và Test (10/2023–09/2026) ảnh hưởng ra sao đến phương sai của các biến can thiệp trong tập Train?
2.  **Về Xử lý Phí Tắc nghẽn 2025:** Việc bỏ biến `policy_congestion_fee` trong Backtest nhưng đưa lại vào khi tái huấn luyện toàn kỳ 129 tháng để dự báo tương lai (Task 5.1), kèm công khai giải trình như một giới hạn nghiên cứu, có hợp lý và phản ánh đúng thực tế không?
3.  **Về Tính Nhất quán Toán học:** Dự báo độc lập số chuyến và doanh thu trên chuyến (kèm CI 95%), rồi suy ra tổng doanh thu bằng tích hai dự báo điểm có những hệ quả nào khi so với mô hình hóa tổng doanh thu độc lập?
4.  **Về Tính Bền bỉ trên Google Colab & Drive:** Với cơ chế tải file tháng về SSD tạm, cache trong JVM, ghi checkpoint nhỏ lên Drive rồi xóa file thô, các giới hạn tài nguyên nào cần được theo dõi để xử lý đủ 129 tháng an toàn?
5.  **Về Chuẩn mực Kỹ nghệ Dữ liệu Spark:** Kỹ thuật lọc dải thời gian `[YYYY-MM-01, NEXT_MONTH-01)` để giữ Predicate Pushdown và cơ chế gom nhóm cục bộ kết hợp `BroadcastHashJoin` trên 265 zones có đúng chuẩn Best Practice của Apache Spark không?
6.  **Về Sự Phù hợp với Học phần Nhập môn Big Data:** Việc dùng Spark `local[*]` để xử lý dữ liệu theo tháng, rồi dùng Statsmodels/Prophet trên chuỗi tháng 129 điểm, có những ưu điểm và giới hạn nào so với Spark MLlib hoặc cụm Spark phân tán?

---
*Tài liệu được khởi tạo và đồng bộ tại workspace `d:\bigdata\REVIEW.md`.*
