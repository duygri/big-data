# TASKS.md — DANH MỤC NHIỆM VỤ CHI TIẾT (BẢN HIỆU CHỈNH CHUẨN)

> **Quy ước:** Mỗi task được thiết kế nguyên tử (atomic), độc lập, có phân công người phụ trách (`Owner`), điều kiện tiên quyết (`Phụ thuộc`) và **Tiêu chí hoàn thành đo được (Definition of Done - DoD)**.  
> **Quy tắc làm việc:** Sau khi hoàn thành một task, thành viên phụ trách đánh dấu `[x]` tại đây và ghi log kết quả/quyết định vào [PROGRESS.md](PROGRESS.md).

---

## Bảng Tổng hợp Nhiệm vụ theo Phụ thuộc & Phân công

| Mã Task | Tên Nhiệm vụ | Phân loại | Owner | Phụ thuộc | Trạng thái |
| :---: | :--- | :---: | :---: | :---: | :---: |
| **1.1** | Khởi tạo Colab & Mount Google Drive | INFRA | Thành viên 1 | Không | [x] |
| **1.2** | Cấu hình SparkSession & Ngrok Spark UI | INFRA | Thành viên 1 | Task 1.1 | [x] |
| **1.3** | Idempotent Downloader & Tải Zone Lookup | INFRA | Thành viên 1 | Task 1.1 | [x] |
| **1.4** | Benchmark Pipeline 2 Tháng & Cross-Validation Logic | INFRA | Thành viên 1 | Task 2.3 | [x] |
| **1.5** | Manifest nguồn và metadata lần nạp mới | INGESTION | Thành viên 1 | Task 1.3 | [x] |
| **1.6** | Đóng gói CLI chạy trong Colab từ artifact sẵn có | INFRA | Thành viên 5 | Task 1.5 | [x] |
| **2.1** | Xây dựng Schema Normalizer (9 Cột chuẩn) | ETL | Thành viên 2 | Task 1.2, 1.3 | [x] |
| **2.2** | Bộ Lọc Pushdown Range & Lọc 2 Tầng | ETL | Thành viên 2 | Task 2.1 | [x] |
| **2.3** | Single-Pass Cache, Aggregator & Unpersist | ETL | Thành viên 2 | Task 2.2 | [x] |
| **2.4** | Vòng lặp Xử lý 129 Tháng & Xuất Bảng Master Drive | ETL | Thành viên 2 | Task 1.4, 2.3 | [x] |
| **2.5** | Data Sanity 129 Tháng & Minh chứng làm sạch 2019-01 | ETL | Thành viên 3 | Task 2.4 | [x] |
| **2.6** | Dựng lớp Bronze/Silver/Gold từ artifact | STORAGE | Thành viên 2 | Task 2.4 | [x] |
| **3.1** | Phân tích Top 10 Địa điểm với Broadcast Join | ANALYTICS | Thành viên 3 | Task 2.5 | [x] |
| **3.2** | Phân tích 24h/Cuối tuần & Tỷ lệ Tip Thẻ | ANALYTICS | Thành viên 3 | Task 2.5 | [x] |
| **3.3** | Phân tích Doanh thu Danh nghĩa vs Doanh thu/Chuyến | ANALYTICS | Thành viên 3 | Task 2.5 | [x] |
| **3.4** | Backfill Top zone cho 01–06/2016 và dựng lại kết quả | ANALYTICS | Thành viên 3 | Checkpoint 6 tháng đầu | [ ] |
| **4.1** | Lập Bảng Master Pandas & Tạo 2 Biến Regime | MODEL | Thành viên 4 | Task 2.4 (`ARCHITECTURE.md` §4) | [x] |
| **4.2** | Cố định Phân chia Train/Test & Lập Mô hình Baseline | MODEL | Thành viên 4 | Task 4.1 | [x] |
| **4.3** | Huấn luyện & Đánh giá Độc lập Mô hình trên Test Set | MODEL | Thành viên 4 | Task 4.2 | [x] |
| **5.1** | Tái Huấn luyện Toàn kỳ & Dự báo Nhất quán Toán học | MODEL | Thành viên 4 | Task 4.3 | [x] |
| **5.2** | Trực quan hóa Đồ thị Toàn diện & Phân kỳ Sự kiện | MODEL | Thành viên 4 | Task 5.1 | [x] |
| **5.3** | Bộ 7 Biểu đồ Phân tích & Dự báo Tối thiểu | MODEL | Thành viên 4 | Task 2.5, 3.1–3.3, 5.1 | [x] |
| **6.1** | Trích xuất Minh chứng Kỹ thuật Spark UI qua Ngrok | DOCS | Thành viên 5 | Task 1.2, 2.4 | [x] |
| **6.2** | Soạn thảo Báo cáo Nghiệm thu Chuẩn 7 Mục | DOCS | Thành viên 5 | Tất cả | [x] |
| **6.3** | Dashboard HTML tự chứa, dùng offline | PRESENTATION | Thành viên 5 | Task 2.6, 3.1–5.3 | [x] |
| **7.1** | P95 và hàng đợi rà soát có người quyết định | DECISION | Thành viên 5 | Task 4.3, 5.1 | [x] |
| **7.2** | FastAPI, preview và adapter thông báo có kiểm soát | DECISION | Thành viên 5 | Task 7.1, 6.3 | [x] |

### Nhật ký phiên chạy và minh chứng — 2026-11-14

Lần chạy đủ 129 tháng và mô hình được ghi trong runtime ngày 2026-11-13; notebook nguồn có 22 code cells và 0 outputs. Phiên Colab ngày 2026-11-14 xác nhận Spark 4.0.5, Secret `NGROK_AUTH_TOKEN` và Spark UI qua Ngrok; Job 4 cho 2016-01 thành công trong 30 giây. Bốn ảnh Spark UI đã lưu tại `evidence/spark_ui_{dag,stages,shuffle,memory}.png`, trích đoạn `PushedFilters` và ảnh đã được đưa vào phụ lục báo cáo. Task 6.1 và 6.2 hoàn tất ngày 2026-11-14. Báo cáo toàn kỳ dùng số liệu từ runtime summary ngày 2026-11-13; log ngày 2026-11-14 chỉ mô tả preflight một tháng. DOCX/PDF và tài liệu tiến độ được đồng bộ lại vào Drive.

---

## Chi tiết Từng Nhiệm vụ (Detailed Task Specifications)

### Giai đoạn 1: Hạ tầng, Kết nối & Thử nghiệm Tốc độ (INFRA)

#### Task 1.1: Khởi tạo Sổ tay Google Colab & Cấu hình Mount Google Drive
- **Owner:** Thành viên 1 | **Phụ thuộc:** Không
- **Mô tả:** Tạo notebook `DoAn_BigData_Taxi_NYC.ipynb`. Tạo thư mục `/content/drive/MyDrive/checkpoints_taxi/` trên Drive để lưu các checkpoint tóm tắt và thư mục `/content/data_raw/` trên SSD Colab để chứa file tạm.
- **Tiêu chí hoàn thành (DoD):**
  - Chạy cell mount thành công. Thư mục `checkpoints_taxi/` hiển thị trên Google Drive.

#### Task 1.2: Cấu hình SparkSession An toàn & Mở đường hầm Ngrok Spark UI
- **Owner:** Thành viên 1 | **Phụ thuộc:** Task 1.1
- **Mô tả:** Khởi tạo PySpark với cấu hình an toàn cho Colab (~12GB RAM): `spark.driver.memory = "4g"` (hoặc `"6g"`), `spark.sql.shuffle.partitions = "8"`, `spark.default.parallelism = "4"`. Thiết lập token ngrok mở port 4040.
- **Tiêu chí hoàn thành (DoD):**
  - `spark.version` in ra màn hình. Link ngrok mở được giao diện Spark UI trên trình duyệt web.

#### Task 1.3: Idempotent Downloader Dựa trên Checkpoint & Tải Zone Lookup
- **Owner:** Thành viên 1 | **Phụ thuộc:** Task 1.1
- **Mô tả:** Tải `taxi_zone_lookup.csv` (265 dòng) về `/content/data_raw/`. Viết hàm tải file tháng: **Chỉ tải file thô về `/content/data_raw/` nếu file `checkpoint_YYYY_MM.json` chưa có trên Google Drive**.
- **Tiêu chí hoàn thành (DoD):**
  - File `taxi_zone_lookup.csv` có đủ 265 dòng.
  - Kiểm tra logic: nếu checkpoint đã có trên Drive, hàm bỏ qua không tải file thô.

#### Task 1.4: Benchmark Pipeline 2 Tháng & Cross-Validation Logic
- **Owner:** Thành viên 1 | **Phụ thuộc:** Task 2.3
- **Mô tả:** 
  1. Chạy thử nghiệm luồng xử lý hoàn chỉnh (từ Task 2.3) trên 2 tháng đại diện: `2019-01` (khối lượng lớn) và thêm 1 tháng năm 2016 (ví dụ `2016-03`, đại diện thời kỳ trước chuyển đổi hệ thống).
  2. Bấm giờ tách bạch: $t_{\text{download}}$ (thời gian tải file về SSD) và $t_{\text{process}}$ (thời gian Spark đọc, chuẩn hóa schema, lọc 2 tầng, tổng hợp và lưu checkpoint).
  3. Đo tốc độ xử lý: $v = \frac{\text{Tổng số dòng của 2 tháng}}{\sum t_{\text{process}}}$ (đơn vị: dòng/giây). Ước lượng tổng thời gian xử lý toàn bộ 129 tháng:  
     $$T_{\text{est}} = \frac{\text{Tổng số dòng ước tính toàn kỳ (~600M–700M)}}{v} + \sum t_{\text{download}}$$  
     *(Tuyệt đối không dùng công thức nhân đều $129 \times t$)*. Nếu $T_{\text{est}} > 2.5 \text{ giờ}$, kích hoạt phương án dự phòng chia việc chạy thành 2–3 phiên theo khối năm (2016–2019, 2020–2023, 2024–2026).
  4. **Đối chiếu Logic Độc lập (Cross-Validation theo RULE-ETHIC-06):**
     - Viết script Python độc lập dùng DuckDB (hoặc Pandas) với cùng điều kiện lọc và ép kiểu chuẩn như Spark.
     - Chạy đối chiếu độc lập trên **3 tháng đại diện**: `2016-01` (vắng mặt cột Location ID), `2019-01` (khối lượng lớn, kiểm tra múi giờ và tiền tệ), và 1 tháng năm 2025 (ví dụ `2025-01`, kiểm tra schema hiện đại).
     - Tiêu chuẩn so khớp:
       - Số đếm (`file_rows_total`, `raw_records`, `n_trips`): **Khớp tuyệt đối 100% (sai số 0)**.
       - Tổng tiền (`sum_total`, `sum_fare`...): Cho phép **sai số tương đối $\le 10^{-9}$** (do khác biệt thứ tự cộng dấu phẩy động floating-point giữa Spark JVM và DuckDB C++).
       - Múi giờ: So sánh phân bố 24 giờ Spark vs DuckDB trên `2019-01` để chứng minh không bị lệch múi giờ (RULE-SPARK-05).
- **Tiêu chí hoàn thành (DoD):**
  - Ghi nhận chi tiết tốc độ đo đạc (dòng/giây) và thời gian ước lượng $T_{\text{est}}$ theo tổng số dòng vào [PROGRESS.md](PROGRESS.md).
  - Bảng so khớp PySpark vs DuckDB trên 3 tháng (`2016-01`, `2019-01`, `2025-01`): số đếm khớp tuyệt đối, tổng tiền sai số tương đối $\le 10^{-9}$, phân bố 24h trên `2019-01` khớp tuyệt đối được ghi nhận vào [PROGRESS.md](PROGRESS.md).

---

#### Task 1.5: Manifest nguồn và metadata lần nạp mới
- **Owner:** Thành viên 1 | **Phụ thuộc:** Task 1.3
- **Mô tả:** Ghi tháng nguồn, URL, kích thước, SHA-256 và thời điểm quan sát cho lần tải mới. Với checkpoint lịch sử không còn raw để băm lại, để trống hash/thời điểm chưa quan sát.
- **DoD:** Manifest có 129 dòng tháng; metadata mới chỉ ghi khi quan sát được; không điền giả thông tin lịch sử.

#### Task 1.6: Đóng gói CLI chạy trong Colab
- **Owner:** Thành viên 5 | **Phụ thuộc:** Task 1.5
- **Mô tả:** Đóng gói runner và CSV để CLI chạy từ Google Drive, dựng các lớp dữ liệu, hàng đợi rà soát và dashboard.
- **DoD:** `Run_Full_Pipeline_Colab.ipynb` chạy runner trong Drive; lệnh chỉ đọc artifact sẵn có, không tải Parquet, khởi tạo Spark hoặc huấn luyện lại mô hình.

### Giai đoạn 2: Xử lý Đơn lượt (Single-Pass ETL) trên 129 Tháng

#### Task 2.1: Xây dựng Schema Normalizer Chuẩn 9 Cột Mục tiêu
- **Owner:** Thành viên 2 | **Phụ thuộc:** Task 1.2, 1.3
- **Mô tả:** Viết hàm đọc file Parquet với Column Pruning, chuẩn hóa chữ thường. Dùng `pulocationid = lit(None).cast(IntegerType())` làm fallback nếu một tệp nguồn thiếu cột. Tệp `2016-01` đã kiểm chứng có `PULocationID`; không suy rộng rằng cả sáu tháng đầu đều thiếu cột. Cắt bỏ hoàn toàn các cột không dùng (`dolocationid`, `airport_fee`, `RatecodeID`,...). Ép kiểu đúng 9 cột Canonical Schema theo đặc tả tại ARCHITECTURE mục 2.
- **Tiêu chí hoàn thành (DoD):**
  - Kiểm tra trên file `2016-01` (có `PULocationID`) và `2024-01`; cả hai cho schema canonical 9 cột. Fallback null vẫn xử lý trường hợp nguồn thực sự thiếu cột.

#### Task 2.2: Bộ Lọc Pushdown Range & Tách 2 Tầng (Two-Tier Filter)
- **Owner:** Thành viên 2 | **Phụ thuộc:** Task 2.1
- **Mô tả:** 
  1. Lọc Pushdown Range: `pickup >= 'YYYY-MM-01 00:00:00' AND pickup < 'YYYY-(MM+1)-01 00:00:00'`.
  2. Tầng A (Dự báo): `fare_amount > 0 AND total_amount > 0 AND total_amount < 1000 AND trip_distance >= 0`. Giữ nguyên `passenger_count` là null hoặc 0.
  3. Tầng B (Hành vi): Kế thừa Tầng A, thêm `passenger_count > 0`, `1 <= trip_duration_min <= 180` và `speed_mph < 65`. Kiểm tra `trip_duration_min > 0` là guard khi tính tốc độ, đã được bao hàm bởi ngưỡng tối thiểu 1 phút.
- **Tiêu chí hoàn thành (DoD):**
  - Không có bản ghi nào lệch tháng của file. Tầng A không mất cuốc xe 0 khách. Tầng B không bị lỗi chia cho 0.
  - **Kiểm tra Pushdown:** Gọi `df.explain()` (hoặc `.explain(mode="formatted")`), **bắt buộc phải thấy điều kiện thời gian nằm trong mục `PushedFilters`** của tầng đọc Scan Parquet.

#### Task 2.3: Single-Pass Cache, Associative Aggregator, Unpersist & Xóa File Thô
- **Owner:** Thành viên 2 | **Phụ thuộc:** Task 2.2
- **Mô tả:** 
  1. Gọi `df.cache()`.
  2. Tính Audit: `file_rows_total` (đọc metadata footer bằng PyArrow `pq.ParquetFile(...).metadata.num_rows`), `raw_records` (sau lọc thời gian), `out_of_month_records = file_rows_total - raw_records`, tỷ lệ `out_of_month_rate_pct = out_of_month_records / file_rows_total * 100%`.
  3. Tính Tầng A: `n_trips = count(1)`, `rejected_tier_a_records = raw_records - n_trips`, `rejection_rate_tier_a_pct = rejected_tier_a_records / raw_records * 100%`, `sum_distance = sum(trip_distance)`, `sum_fare = sum(fare_amount)`, `sum_total = sum(total_amount)`.
  4. Tính Tầng B: gom nhóm `(hour, is_weekend)`, gom nhóm `pulocationid` (nếu không null), và tính `n_card`, `sum_tip_card`, `sum_fare_card` (cho `payment_type == 1`).
  5. Ghi `checkpoint_YYYY_MM.json` lên Google Drive.
  6. Gọi `df.unpersist()`, xóa file Parquet thô trên `/content/data_raw/`, gọi `gc.collect()`.
- **Tiêu chí hoàn thành (DoD):**
  - Sinh ra file checkpoint định dạng JSON đúng chuẩn cấu trúc quy định tại ARCHITECTURE mục 3 (dùng đúng tên `rejected_tier_a_records` và `rejection_rate_tier_a_pct`). File Parquet thô được xóa sạch khỏi Colab SSD sau khi xử lý.

#### Task 2.4: Vòng lặp Xử lý 129 Tháng & Xuất Bảng Master Drive
- **Owner:** Thành viên 2 | **Phụ thuộc:** Task 1.4, 2.3
- **Mô tả:** Chạy vòng lặp từ `2016-01` đến `2026-09`. Gom toàn bộ 129 checkpoint thành bảng Master Time-Series `df_master.parquet` (và `.csv`) ghi trực tiếp lên `/content/drive/MyDrive/checkpoints_taxi/df_master.parquet`.  
  *Cấu trúc dữ liệu `df_master`:* **Chỉ chứa dữ liệu thống kê thuần túy** (thêm cột `file_rows_total`, cùng với `ds`, `n_trips`, `sum_total`, `revenue_per_trip`, `sum_distance`, `avg_distance`). **Tuyệt đối chưa có cột regime** (cột regime do Task 4.1 phụ trách tạo).
- **Tiêu chí hoàn thành (DoD):**
  - 129 file checkpoint nằm an toàn trên Google Drive.
  - **Bắt buộc ghi ra file `df_master.parquet` và `df_master.csv` lên Google Drive**, có đúng 129 dòng không khuyết tháng, chứa cột `file_rows_total` và không chứa cột regime.

#### Task 2.5: Data Sanity Checks & Kiểm tra Bất thường Toàn bộ Dữ liệu
- **Owner:** Thành viên 3 | **Phụ thuộc:** Task 2.4
- **Mô tả:** Kiểm tra chất lượng dữ liệu trên 129 tháng:
  1. Xác nhận tháng 04/2020 sụt giảm mạnh so với 04/2019 (>70%).
  2. Kiểm tra tính trọn vẹn của tháng cuối `2026-09` (so sánh với `2026-08` và `2026-07`, độ lệch không quá $30\%$).
  3. Kiểm tra tách bạch 2 tỷ lệ loại trừ:
     - Tỷ lệ tháng "ma": $\text{out\_of\_month\_rate\_pct} < 1\%$ (so với `file_rows_total`).
     - Tỷ lệ loại trừ Tầng A: $\text{rejection\_rate\_tier\_a\_pct} < 5\%$ (so với `raw_records`), và không tháng nào $> 20\%$.
  4. Tạo minh chứng làm sạch cho file Yellow Taxi `2019-01`: đếm dòng trước/sau lọc thời gian, ghi số dòng bị loại tuần tự theo từng điều kiện Tầng A và Tầng B, thống kê `trip_distance`, `fare_amount`, `total_amount` trước/sau Tầng A (min, max và các phân vị), và vẽ histogram `trip_distance` trước/sau Tầng A.
- **Tiêu chí hoàn thành (DoD):**
  - Báo cáo kiểm định chất lượng 129 tháng và bảng trước/sau làm sạch tháng `2019-01` (số dòng, số dòng loại theo từng điều kiện, min/max/phân phối của ba biến) được ghi tại [PROGRESS.md](PROGRESS.md).
  - Histogram trước/sau của `trip_distance` được lưu thành ảnh và nhúng trong [PROGRESS.md](PROGRESS.md).

---

#### Task 2.6: Dựng lớp Bronze/Silver/Gold từ artifact
- **Owner:** Thành viên 2 | **Phụ thuộc:** Task 2.4
- **Mô tả:** Dựng `data/bronze/source_manifest.csv`, `data/silver/monthly_master.csv` và các CSV Gold từ dữ liệu/artifact đã có. Bronze là manifest tham chiếu; raw Parquet không được giữ trong thư mục dự án.
- **DoD:** Có manifest 129 tháng, master 129 dòng và các bảng analytics/model/decision do CLI tạo; không phát sinh hash hoặc timestamp lịch sử giả.

### Giai đoạn 3: Phân tích Nghiệp vụ Chuyên sâu (ANALYTICS)

#### Task 3.1: Phân tích Top 10 Địa điểm Đón khách với Broadcast Join
- **Owner:** Thành viên 3 | **Phụ thuộc:** Task 2.5
- **Mô tả:** Mã hiện tại cộng `zone_counts` từ checkpoint `2016-07`–`2026-09` bằng Python `Counter`, tạo DataFrame khoảng 265 ID, broadcast-join lookup 265 dòng rồi mới `orderBy().limit(10)`. `2016-01` đã xác nhận có `PULocationID`; cutoff tháng 07 là phạm vi triển khai hiện tại, không phải kết luận thiếu cột cho cả sáu tháng đầu.
- **Tiêu chí hoàn thành (DoD):**
  - Bảng Top 10 hiện hành kèm tỷ lệ thị phần trên mọi zone counts trong phạm vi 2016-07–2026-09; mẫu số không dùng `n_trips`.
    *Quy chuẩn bắt buộc:* Mẫu số tính % thị phần là $\sum_{\text{all valid zones}} \text{zone\_counts}$ (tổng các chuyến có Zone hợp lệ từ 07/2016 đến 09/2026), **tuyệt đối không dùng `n_trips`** làm mẫu số để tránh làm sai lệch tỷ lệ.
  - Kế hoạch thực thi (DAG/Physical Plan) thể hiện rõ toán tử `BroadcastHashJoin`.

#### Task 3.2: Phân tích Phân bố 24 Giờ/Cuối tuần & Tỷ lệ Tip Thẻ Tín dụng
- **Owner:** Thành viên 3 | **Phụ thuộc:** Task 2.5
- **Mô tả:** 
  1. Từ các checkpoint, tổng hợp phân bố chuyến đi theo `(hour, is_weekend)`. Xác định và mô tả các khung giờ cao điểm theo dữ liệu thực tế.
  2. Tính tỷ lệ tip chuẩn: `tip_rate = sum_tip_card / sum_fare_card` theo từng năm.
- **Tiêu chí hoàn thành (DoD):**
  - Đồ thị phân bố 24 giờ tách biệt ngày thường vs cuối tuần.
  - Bảng tỷ lệ tip qua thẻ tín dụng qua từng năm (kèm ghi chú loại trừ tiền mặt).

#### Task 3.3: Phân tích Doanh thu Danh nghĩa vs Doanh thu trên mỗi Chuyến
- **Owner:** Thành viên 3 | **Phụ thuộc:** Task 2.5
- **Mô tả:** Tính `revenue_per_trip = sum_total / n_trips`. Phân tích xu hướng biến động doanh thu danh nghĩa so với giá trị trung bình mỗi cuốc xe giai đoạn 2016–2026.
- **Tiêu chí hoàn thành (DoD):**
  - Đồ thị so sánh tốc độ tăng trưởng của `n_trips` và `revenue_per_trip`.
  - Phân tích trung tính (tuân thủ RULE-ETHIC-05): Ghi nhận sự xuất hiện của phí tắc nghẽn (`cbd_congestion_fee` từ tháng 01/2025) tạo ra bước nhảy cơ học trên `revenue_per_trip`; giữ thái độ trung tính khoa học, không quy kết nguyên nhân thuần túy do lạm phát hay tăng cước taxi nếu chưa có dữ liệu chỉ số giá tiêu dùng (CPI) đối chiếu.

---

#### Task 3.4: Backfill Top zone cho 01–06/2016 và dựng lại kết quả
- **Owner:** Thành viên 3 | **Phụ thuộc:** Checkpoint zone count của sáu tháng đầu
- **Trạng thái:** Mở — cần bổ sung tổng hợp từ nguồn thật trước khi thay biểu đồ.
- **Mô tả:** Kiểm tra nguồn từng tháng 2016-01 đến 2016-06 và bổ sung zone counts nếu dữ liệu tháng có trường hợp lệ. Tệp `2016-01` đã xác nhận có `PULocationID`; không dùng lý do thiếu cột để loại cả giai đoạn.
- **DoD:** Dựng lại Top 10 và mẫu số trên toàn giai đoạn có zone counts đã kiểm chứng; cập nhật CSV, biểu đồ, dashboard, báo cáo và physical plan. Giữ phạm vi 07/2016–09/2026 đến khi đầu ra mới được đối soát.


### Giai đoạn 4: Mô hình Hóa & Kiểm chứng Khoa học (MODEL)

#### Task 4.1: Lập Bảng Master Pandas & Tạo 2 Biến Regime
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 2.4 (`ARCHITECTURE.md` §4)
- **Mô tả:** Đọc bảng Master Time-Series từ file giao tiếp chung `/content/drive/MyDrive/checkpoints_taxi/df_master.parquet` (sản phẩm bàn giao từ Task 2.4, chứa dữ liệu thống kê thuần túy kèm `file_rows_total`) vào Pandas DataFrame. Tại task này, tiến hành tạo 2 biến ngoại cảnh kinh tế lượng: `regime_covid_shock` (1 nếu 03/2020–06/2021) và `regime_post_covid_shift` (1 nếu $\ge$ 07/2021). Bỏ qua `pre_covid` làm nhóm cơ sở (reference group) để loại trừ hoàn toàn bẫy biến giả (đa cộng tuyến hoàn hảo theo RULE-STAT-01).
- **Tiêu chí hoàn thành (DoD):**
  - DataFrame 129 dòng đúng cấu trúc bảng mẫu tại ARCHITECTURE mục 4. Kiểm tra ma trận tương quan / VIF xác nhận không có đa cộng tuyến hoàn hảo.

#### Task 4.2: Cố định Phân chia Train/Test & Lập Mô hình Baseline
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 4.1
- **Mô tả:** Cố định phân chia chuỗi thời gian: Train: `01/2016 – 09/2023` (93 tháng); Test: `10/2023 – 09/2026` (36 tháng). Xây dựng mô hình đối chứng chuẩn **Baseline Seasonal Naive**: Lặp lại có chu kỳ 12 tháng cuối của tập Train ($\text{Train}_{2022-10 \dots 2023-09}$) xuyên suốt 36 tháng của tập Test ($\hat{y}_t = y_{t \pmod{12} \text{ of last train year}}$ theo RULE-STAT-04).
- **Tiêu chí hoàn thành (DoD):**
  - Tính được sai số $RMSE$, $MAE$, $MAPE$ của Baseline Seasonal Naive trên tập Test cho cả 3 chỉ số (`total_trips`, `revenue_per_trip`, `total_revenue`) làm thước đo chuẩn mực (benchmark).

#### Task 4.3: Huấn luyện & Đánh giá Độc lập Mô hình Dự báo trên Test Set
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 4.2
- **Mô tả:** 
  1. Huấn luyện 3 mô hình dự báo: **Holt-Winters**, **SARIMAX** (dùng 2 biến regime, bỏ biến congestion fee do phương sai bằng 0 trong Train), và **Prophet** (changepoints cố định tại 03/2020 và 07/2021).
  2. *Quy chuẩn Khoảng tin cậy (CI) cho Holt-Winters (RULE-STAT-06):* Nếu sử dụng Holt-Winters mà cần xuất khoảng tin cậy (CI 95%), **bắt buộc dùng `statsmodels.tsa.exponential_smoothing.ets.ETSModel`** hoặc phương pháp mô phỏng (simulation/bootstrap), vì class `ExponentialSmoothing` không hỗ trợ CI sẵn.
  3. *Quy chuẩn Chống rò rỉ dữ liệu:* Quá trình tìm bộ tham số $(p,d,q)(P,D,Q)_{12}$ của SARIMAX hoặc siêu tham số của Prophet chỉ được thực hiện thuần túy trên tập Train (dựa vào AIC/BIC hoặc rolling CV nội bộ Train). **Cấm tuyệt đối tinh chỉnh tham số (kể cả Prophet, ví dụ đổi số lượng changepoints hay prior scale) theo sai số trên tập Test**.
  4. *Lựa chọn mô hình độc lập & báo cáo trung thực (RULE-STAT-04 & RULE-STAT-05):* Với từng chuỗi (`n_trips`, `revenue_per_trip`), chọn mô hình có MAPE 36 tháng thấp nhất; Seasonal Naive có thể được chọn, kể cả khi bằng chính baseline.
  5. Báo cáo sai số $MAPE$ trên Test Set tách thành 2 giai đoạn (RULE-STAT-07): `10/2023 – 12/2024` (15 tháng trước phí tắc nghẽn) và `01/2025 – 09/2026` (21 tháng sau phí tắc nghẽn).
- **Tiêu chí hoàn thành (DoD):**
  - Bảng so sánh $MAPE, RMSE$ giữa Baseline và 3 mô hình trên Test Set. Mô hình được chọn là mô hình có MAPE thấp nhất; nếu Seasonal Naive là thấp nhất thì chọn baseline (bằng MAPE với chính baseline là hợp lệ).

---

### Giai đoạn 5: Dự báo Tương lai 3 Năm & Kịch bản (MODEL)

#### Task 5.1: Tái Huấn luyện Toàn kỳ & Dự báo Nhất quán Toán học (10/2026 – 09/2029)
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 4.3
- **Mô tả:** 
  1. Huấn luyện lại mô hình tối ưu đã chọn trên toàn bộ 129 tháng dữ liệu thực tế (01/2016 – 09/2026).
  2. **Kịch bản phí tắc nghẽn (`policy_congestion_fee`):** Đặt cờ bằng 1 từ `01/2025` và trong 36 tháng forecast. SARIMAX/Prophet dùng biến trực tiếp; Holt-Winters/Seasonal Naive dùng adapter offset cộng tính. Với Seasonal Naive của `revenue_per_trip`, offset triệt tiêu ở điểm dự báo; không diễn giải là tác động nhân quả.
  3. Khai báo biến regime tương lai: `regime_post_covid_shift = 1`, `regime_covid_shock = 0` cho 36 tháng tới.
  4. Dự báo độc lập: $\widehat{\text{Trips}}$ (kèm Khoảng tin cậy 95%) và $\widehat{\text{RevPerTrip}}$ (kèm Khoảng tin cậy 95%).
  5. Suy ra dự báo điểm (Point Forecast) nhất quán toán học (RULE-STAT-05 & RULE-STAT-06):
     $$\widehat{\text{TotalRevenue}} = \widehat{\text{Trips}} \times \widehat{\text{RevPerTrip}}$$
- **Tiêu chí hoàn thành (DoD):**
  - Bảng dự phóng 36 tháng tương lai đầy đủ 3 chỉ số, trong đó 2 chỉ số gốc có dải CI 95% và tổng doanh thu tuân thủ nghiêm ngặt công thức giải tích tích số, không gây mâu thuẫn số liệu. Báo cáo ghi rõ giới hạn về biến `policy_congestion_fee`.

#### Task 5.2: Trực quan hóa Đồ thị Toàn diện & Phân kỳ Sự kiện
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 5.1
- **Mô tả:** Vẽ biểu đồ lớn nối liền dữ liệu thực tế 10 năm và đường dự phóng 3 năm tới. Đánh dấu các mốc: Vực sâu COVID-19, thời điểm áp dụng phí tắc nghẽn 2025, dải tin cậy tương lai.
- **Tiêu chí hoàn thành (DoD):**
  - File ảnh chất lượng cao `forecast_taxi_3years.png`.

#### Task 5.3: Bộ 7 Biểu đồ Phân tích & Dự báo Tối thiểu
- **Owner:** Thành viên 4 | **Phụ thuộc:** Task 2.5, 3.1–3.3, 5.1
- **Mô tả:** Lưu và trình bày tối thiểu 7 biểu đồ dựa trên kết quả chạy thật:
  1. Chuỗi `n_trips` theo tháng trong toàn kỳ.
  2. `revenue_per_trip` theo thời gian.
  3. Phân bố số chuyến theo 24 giờ, so sánh ngày thường với cuối tuần.
  4. Top 10 taxi zone theo số chuyến, ghi rõ đơn vị và tỷ lệ thị phần.
  5. Tip rate theo năm trên các chuyến trả thẻ (`payment_type = 1`), định nghĩa `sum(tip_amount) / sum(fare_amount)`.
  6. Dự báo 36 tháng kèm khoảng tin cậy (CI) cho chuỗi được dự báo.
  7. So sánh trước/sau làm sạch, tối thiểu là histogram `trip_distance` tháng `2019-01`.
- **Tiêu chí hoàn thành (DoD):**
  - Có ít nhất 7 ảnh biểu đồ được lưu trong artifacts; mỗi hình có tiêu đề, trục, đơn vị/phạm vi thời gian và chú thích cần thiết.
  - Danh sách liên kết và nhận xét ngắn cho cả 7 hình được ghi trong [PROGRESS.md](PROGRESS.md); không dùng hình minh họa giả lập thay cho kết quả dữ liệu thật.

---

### Giai đoạn 6: Thu thập Minh chứng Spark UI & Hoàn thiện Báo cáo (DOCS)

#### Task 6.1: Trích xuất Minh chứng Kỹ thuật Spark UI qua Ngrok
- **Owner:** Thành viên 5 | **Phụ thuộc:** Task 1.2, 2.4
- **Mô tả:** Chụp ảnh màn hình Spark UI qua cổng Ngrok: DAG Visualization, Shuffle Read/Write, Tasks/Stages. Trích xuất kết quả `.explain(mode="formatted")`.
- **Tiêu chí hoàn thành (DoD):**
  - Bốn PNG `evidence/spark_ui_dag.png`, `spark_ui_stages.png`, `spark_ui_shuffle.png`, `spark_ui_memory.png` cùng đoạn trích `PushedFilters` đã được chèn vào phụ lục báo cáo; các ảnh ghi rõ đây là preflight một tháng và các truy vấn kiểm tra, không phải ETL 129 tháng.

#### Task 6.2: Soạn thảo Báo cáo Nghiệm thu Chuẩn 7 Mục
- **Owner:** Thành viên 5 | **Phụ thuộc:** Tất cả các task
- **Mô tả:** Đóng gói báo cáo Word nghiệm thu theo chuẩn Slide 10:
  * 7 mục chuẩn, cập nhật số `count()` thật, giải trình lý do kiến trúc không dùng Spark MLlib cho chuỗi 129 điểm, phân tích giới hạn taxi vàng vs xe công nghệ.
  * Có mục **Nguồn dữ liệu** ghi link NYC TLC, ngày tải, mô tả các trường canonical và đơn vị, nguồn/bộ cột `taxi_zone_lookup`, cùng giới hạn phạm vi Yellow Taxi và thời gian phân tích.
- **Tiêu chí hoàn thành (DoD):**
  - Báo cáo DOCX/PDF hiện hành có bảng “Ánh xạ 7 mục đề bài”, lập luận 5V, mục Input/Output, số liệu quy mô thật, lược đồ 9 trường, funnel làm sạch/phân vị 2019-01, diễn giải 7 biểu đồ, bảng backtest/forecast và 4 ảnh Spark UI. Số liệu toàn kỳ đối chiếu với runtime summary 2026-11-13; log preflight 2026-11-14 được ghi riêng.


#### Task 6.3: Dashboard HTML tự chứa, dùng offline
- **Owner:** Thành viên 5 | **Phụ thuộc:** Task 2.6, 3.1–5.3
- **Mô tả:** Tạo dashboard từ CSV Silver/Gold, có biểu đồ, lọc thời gian và bảng chi tiết; nhúng dữ liệu vào HTML, không phụ thuộc CDN.
- **DoD:** `dashboard/index.html` mở được offline; số liệu truy về CSV nguồn; trang ghi phạm vi, ngưỡng và giới hạn.

### Giai đoạn 7: Decision/Action

#### Task 7.1: P95 và hàng đợi rà soát có người quyết định
- **Owner:** Thành viên 5 | **Phụ thuộc:** Task 4.3, 5.1
- **Mô tả:** Tính P95 APE tổng doanh thu từ 24 tháng kiểm định đầu (`2023-10`–`2025-09`) rồi dùng ngưỡng cho 12 tháng cuối (`2025-10`–`2026-09`). Ghi tháng vượt ngưỡng và đề xuất kiểm tra vào queue. Forecast tương lai chưa có actual nên ở trạng thái chờ.
- **DoD:** `monthly_review_queue.csv` ghi phương pháp, hai kỳ, trạng thái và đề xuất; dashboard hiển thị queue; API chỉ dispatch khi được bật/xác thực và không tự thực hiện hành động nghiệp vụ.

#### Task 7.2: FastAPI và adapter thông báo có kiểm soát
- **Owner:** Thành viên 5 | **Phụ thuộc:** Task 7.1, 6.3
- **Mô tả:** Cung cấp health, review queue, preview và dispatch cho các hàng `review_required`; hỗ trợ Webhook, Email SMTP và Telegram qua adapter riêng.
- **DoD:** API bind loopback; preview dùng queue thật và không gửi; dispatch mặc định tắt, cần API key và kênh được cấu hình; chỉ nhận tháng holdout có actual; SQLite chống gửi lặp; báo cáo ghi rõ con người quyết định hành động.

**Tổng danh mục: 27 task; 26 đã hoàn thành, Task 3.4 còn mở.**

## Bổ sung thực nghiệm và bàn giao — 30/11/2026

| Hạng mục | Trạng thái | Ghi chú |
|---|---|---|
| Đồng bộ Power BI trong Mục 3.3 và Phụ lục A | ✅ Đã có | DOCX đã ghi PBIX và Hình 7.7–7.10. |
| Kéo rộng `review_action` | ✅ PBIX đã sửa | `dashboard/powerbi/resize_review_action.py` cập nhật layout; chưa xuất lại Hình 7.10 vì Power BI Desktop không có trong app trên máy. |
| Metadata manifest 129 URL | ✅ Hoàn tất | Có SHA-256, size và thời điểm quan sát từ nguồn TLC; `ingested_at_utc` gốc để trống. |
| So sánh Rolling Seasonal Naive | ✅ Hoàn tất | Thêm metrics, summary, CSV từng tháng, PNG và mục 7.1.4 trong DOCX; không thay open-loop forecast. |
| Byte I/O Parquet | ✅ 4/4 ca | Projection 9 cột giảm 9,26% Input Metrics; lọc tháng/ngày đều push predicate nhưng không giảm thêm byte trên mẫu 2019-01. |
| Spark 1 master + 2 workers, MinIO, shuffle | ✅ Hoàn tất mẫu hai tháng | Event log thật ghi 76.583.442 byte remote shuffle read trên hai worker container cùng máy; không đại diện cluster nhiều máy. |
| Cập nhật DOCX/PDF | ✅ Hoàn tất | Đã thêm hồ sơ dữ liệu, phương pháp dự báo, pseudo-code ETL, ưu/nhược điểm và tham khảo; TOC cập nhật; PDF xuất từ Word, 53 trang đã rà bố cục. |
| Gói ZIP | Không tạo | Người dùng yêu cầu không tạo lại ZIP; dùng repo `publish_repo` làm nơi bàn giao. |
| Grafana + Prometheus | ✅ Hoàn tất | Profile Compose tùy chọn; Grafana loopback; metrics đối chiếu event log cho app thật. Xem `evidence/grafana/README.md`. |
| Nâng cấp nội dung báo cáo | ✅ Hoàn tất | Bổ sung công thức/chọn mô hình/khoảng 95%/P95, nguồn và quy mô theo năm/tháng, lý do chọn 7 chặng, ETL một lượt và hai mục ưu/nhược điểm. |
