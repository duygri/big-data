# RULES.md — QUY TẮC PHÁT TRIỂN & CHUẨN MỰC KỸ THUẬT (BẢN CHUẨN KỸ NGHỆ DỮ LIỆU)

> **Tài liệu này định nghĩa các nguyên tắc bất biến (Invariants), quy chuẩn kỹ thuật và rào chắn an toàn (Guardrails) bắt buộc phải tuân thủ trong suốt quá trình thực hiện đồ án.**

---

## 1. Quy tắc Toàn vẹn Dữ liệu & Xử lý Schema (Schema & Data Integrity)

*   **RULE-DATA-01 (Nghiêm cấm đọc Wildcard toàn bộ thư mục):**  
    Tuyệt đối **KHÔNG** dùng lệnh `spark.read.parquet("data/*.parquet")` để nạp cả thư mục 129 tháng. Schema của NYC TLC thay đổi qua các năm. Bắt buộc đọc từng file tháng, chuẩn hóa schema, ép kiểu rồi mới tổng hợp.
*   **RULE-DATA-02 (Chuẩn hóa Canonical Schema 9 Cột):**  
    Chỉ chọn và chuẩn hóa đúng **9 cột mục tiêu**:
    1. `tpep_pickup_datetime` (`TimestampType`)
    2. `tpep_dropoff_datetime` (`TimestampType`)
    3. `passenger_count` (`IntegerType`)
    4. `trip_distance` (`DoubleType`)
    5. `pulocationid` (`IntegerType`)
    6. `payment_type` (`IntegerType`)
    7. `fare_amount` (`DoubleType`)
    8. `tip_amount` (`DoubleType`)
    9. `total_amount` (`DoubleType`)  
    *Loại bỏ hoàn toàn các cột không dùng:* `dolocationid`, `airport_fee`, `RatecodeID`, `store_and_fwd_flag`, `extra`, `mta_tax`, `improvement_surcharge`...
*   **RULE-DATA-03 (Chuẩn hóa cột pickup zone theo schema từng tệp):**
    Không mặc định toàn bộ tệp `2016-01`–`2016-06` thiếu `pulocationid`. Tệp TLC `2016-01` đã kiểm chứng có `PULocationID` với 10.905.067 giá trị khác null. Bộ đọc phải kiểm tra từng schema và thêm `lit(None).cast(IntegerType())` khi một tệp thực sự thiếu trường.
*   **RULE-DATA-04 (Lọc mốc thời gian bằng Timestamp Range để giữ Predicate Pushdown):**  
    Tuyệt đối **KHÔNG** dùng `year(pickup) == YYYY AND month(pickup) == MM` vì Spark không đẩy hàm xuống Parquet row groups. Bắt buộc dùng khoảng thời gian nửa đóng nửa mở:  
    `pickup >= 'YYYY-MM-01 00:00:00' AND pickup < 'YYYY-(MM+1)-01 00:00:00'`.  
    *(Lưu ý: với tháng 12 thì cận trên là `' (YYYY+1)-01-01 00:00:00'`)*. Cách này vừa lọc triệt để tháng "ma", vừa kích hoạt Parquet Predicate Pushdown.
*   **RULE-DATA-05 (Quy tắc Tính chất Kết hợp của Tổng hợp - Associative Aggregation Invariant):**  
    Tuyệt đối **KHÔNG lưu giá trị trung bình** (`avg_distance`, `avg_fare`, `avg_tip_rate`) trong các file checkpoint trung gian (tránh bẫy trung bình của các trung bình - Simpson's Paradox).  
    *Bắt buộc lưu:* `n_trips`, `sum_distance`, `sum_fare`, `sum_total`.  
    *Với phân tích tiền tip:* lưu riêng `n_card`, `sum_tip_card`, `sum_fare_card` (tính trên Tầng B). Giá trị trung bình chỉ được tính ở bước cuối: `tip_rate = sum_tip_card / sum_fare_card`.
*   **RULE-DATA-06 (Quy định Phân biệt Chỉ số Audit & Tách 2 Tỷ lệ Loại trừ):**  
    Trong mỗi file checkpoint tháng, chỉ số audit phải phân định rành mạch và thống nhất cách đặt tên:
    * `file_rows_total`: số dòng vật lý đọc từ footer bằng PyArrow `pq.ParquetFile(path).metadata.num_rows`, không quét lại Parquet bằng Spark `count()`.
    * `raw_records`: Số dòng nằm trong dải thời gian của tháng (sau khi áp dụng Pushdown Range Filter).
    * `out_of_month_records = file_rows_total - raw_records`: Số lượng bản ghi tháng "ma" bị loại bỏ để đưa vào báo cáo.
    * `out_of_month_rate_pct = (out_of_month_records / file_rows_total) * 100%`: Tỷ lệ tháng "ma" so với tổng số dòng vật lý của file (ngưỡng an toàn $< 1\%$).
    * `rejected_tier_a_records = raw_records - n_trips`: Số lượng bản ghi bị loại bởi bộ lọc Tầng A.
    * `rejection_rate_tier_a_pct = (rejected_tier_a_records / raw_records) * 100%`: Tỷ lệ loại trừ Tầng A so với số dòng trong tháng (ngưỡng an toàn $< 5\%$, tuyệt đối không tháng nào $> 20\%$).

---

## 2. Quy tắc Lọc Dữ liệu 2 Tầng (Two-Tier Filtering Invariants)

*   **RULE-FILTER-01 (Bảo toàn số chuyến cho Luồng Dự báo - Tầng A):**  
    Ở tầng tạo dữ liệu dự báo chuỗi thời gian, **TUYỆT ĐỐI KHÔNG** lọc `passenger_count > 0` hoặc loại bỏ `passenger_count is null`. Các chuyến xe có 0 hoặc null khách vẫn là cuốc xe hợp lệ có phát sinh doanh thu. Chỉ lọc các điều kiện tối thiểu: đúng khoảng thời gian của tháng, `fare_amount > 0`, `total_amount > 0` và loại bỏ outlier cực đoan (`total_amount < 1000`, `trip_distance >= 0`).
*   **RULE-FILTER-02 (Lọc sâu cho Luồng Hành vi - Tầng B):**  
    Trên tập kế thừa Tầng A, lọc `passenger_count > 0`, `1 <= trip_duration_min <= 180` và `speed_mph < 65`. Guard dương khi tính tốc độ ngăn chia cho 0; không phải bộ lọc duration độc lập thứ hai.
*   **RULE-FILTER-03 (Chống chia cho 0 khi tính vận tốc):**  
    Bắt buộc phải có điều kiện `trip_duration_min > 0` trước khi tính `speed_mph = trip_distance / (trip_duration_min / 60)` để tránh lỗi `DivideByZero` hoặc tạo giá trị `NaN`/`Infinity`.
*   **RULE-FILTER-04 (Phân tích Giờ theo Thứ):**  
    Khi gom nhóm phân bố 24 giờ, bắt buộc phải gom theo cặp `(hour, is_weekend)` trong đó `is_weekend = dayofweek(pickup).isin([1, 7])`. Không gom đơn lẻ theo `hour` để tránh việc phải quét lại 129 tháng khi phân tích so sánh ngày thường vs cuối tuần.
*   **RULE-FILTER-05 (Mẫu số và phạm vi Top 10 Zone):**
    Thị phần dùng tổng `zone_counts` của mọi zone trong phạm vi đã tổng hợp, không dùng `n_trips`. Mã hiện tại cộng checkpoint từ `2016-07`; tệp `2016-01` đã xác nhận có `PULocationID`, nên cutoff là giới hạn triển khai hiện tại, không phải kết luận thiếu cột. Task 3.4 theo dõi backfill `2016-01`–`2016-06`.

---

## 3. Quy tắc Kinh tế lượng & Mô hình Chuỗi Thời gian (Econometric & Statistical Guardrails)

*   **RULE-STAT-01 (Cấm tuyệt đối bẫy biến giả - No Dummy Variable Trap):**  
    Trong mô hình hồi quy / SARIMAX, nếu đưa cả 3 biến `regime_pre_covid`, `regime_covid_shock`, `regime_post_covid_shift` vào mô hình sẽ gây ra **đa cộng tuyến hoàn hảo (Perfect Multicollinearity)** do tổng bằng 1.  
    *Quy chuẩn:* Bắt buộc chọn `Pre-COVID` (< 03/2020) làm **nhóm cơ sở (Reference Category)** và loại bỏ biến này. Chỉ đưa vào mô hình 2 biến: `regime_covid_shock` và `regime_post_covid_shift`.
*   **RULE-STAT-02 (Hậu COVID là Dịch chuyển mức vĩnh viễn - Level Shift):**  
    Không giả định thị trường taxi vàng phục hồi về mức đỉnh năm 2019. Biến `regime_post_covid_shift` phải được gán $= 1$ cho tất cả các tháng từ 07/2021 trở đi và giữ nguyên $= 1$ trong suốt 36 tháng dự báo tương lai.
*   **RULE-STAT-03 (Không rò rỉ thông tin tham số & Biến ngoại cảnh Phí Tắc nghẽn):**  
    1. Trong giai đoạn Backtest (Train: `01/2016 – 09/2023`, Test: `10/2023 – 09/2026`), biến chính sách phí tắc nghẽn (`policy_congestion_fee` từ 01/2025) có phương sai bằng 0 trong tập Train, khiến mô hình **không thể ước lượng được hệ số của nó**. Bắt buộc loại bỏ biến này khỏi SARIMAX khi chạy Backtest.
    2. Tuyệt đối **không tinh chỉnh tham số (kể cả SARIMAX $(p,d,q)(P,D,Q)_{12}$ hay các siêu tham số của Prophet như số lượng changepoints, prior scale...) trên tập Test**. Việc lựa chọn bộ tham số tối ưu chỉ được thực hiện thuần túy trên tập Train (thông qua tiêu chuẩn AIC/BIC hoặc rolling-origin CV nội bộ tập Train). Tập Test chỉ dùng để đánh giá kiểm định khách quan cuối cùng.
    3. **Xử lý dự báo tương lai:** Cờ `policy_congestion_fee` bằng 1 từ `01/2025` và trong 36 tháng dự báo. SARIMAX/Prophet nhận cờ trực tiếp; Holt-Winters/Seasonal Naive dùng offset cộng tính. Với `revenue_per_trip` được chọn Seasonal Naive, offset bị trừ rồi cộng lại nên triệt tiêu ở điểm dự báo. Không mô tả đây là ước lượng đầy đủ hoặc nhân quả tác động phí.
*   **RULE-STAT-04 (Quy chuẩn Mô hình Baseline Seasonal Naive & Báo cáo Trung thực):**  
    Để so sánh công bằng trên cùng chân trời dự báo 36 tháng (10/2023 – 09/2026):  
    * **Baseline chính:** Lặp lại có chu kỳ 12 tháng cuối của tập Train ($\text{Train}_{2022-10 \dots 2023-09}$) cho toàn bộ 36 tháng của tập Test.  
    * Bản dùng giá trị thực $y_{t-12}$ trong Test chỉ được coi là giá trị tham chiếu phụ (vì bản này chỉ dự báo trước 12 tháng thay vì 36 tháng).  
    * **Nguyên tắc chấp nhận Baseline:** Chọn mô hình có MAPE thấp nhất theo từng chuỗi. Nếu Seasonal Naive là thấp nhất, dùng Baseline; bằng MAPE với chính Baseline là hợp lệ. Cấm tinh chỉnh theo Test.
*   **RULE-STAT-05 (Lựa chọn Mô hình Độc lập & Tính Nhất quán Toán học):**  
    1. Đánh giá và chọn mô hình tối ưu độc lập cho từng chuỗi: chọn mô hình có $MAPE$ 36 tháng thấp nhất cho `n_trips`, và chọn mô hình có $MAPE$ 36 tháng thấp nhất cho `revenue_per_trip`.
    2. Suy ra đường tổng doanh thu theo công thức giải tích: $\widehat{\text{total\_revenue}} = \widehat{\text{n\_trips}} \times \widehat{\text{revenue\_per\_trip}}$. Chỉ số này được tính toán sai số để báo cáo chứ không chạy mô hình dự báo độc lập thứ ba nhằm tránh mâu thuẫn toán học.
*   **RULE-STAT-06 (Quy chuẩn Khoảng Tin cậy CI & Mô hình Holt-Winters):**  
    1. Chỉ cung cấp Khoảng tin cậy 95% (CI 95%) cho 2 chuỗi dự báo gốc (`n_trips` và `revenue_per_trip`). Đối với `total_revenue`, chỉ cung cấp **dự báo điểm (Point Forecast)** để đảm bảo tính chặt chẽ về toán học.  
    2. **Xử lý CI cho Holt-Winters:** Nếu sử dụng mô hình Holt-Winters mà cần xuất Khoảng tin cậy (CI 95%), **bắt buộc dùng `statsmodels.tsa.exponential_smoothing.ets.ETSModel`** hoặc phương pháp mô phỏng (simulation/bootstrap), vì class `statsmodels.tsa.holtwinters.ExponentialSmoothing` thông thường không hỗ trợ tính toán CI sẵn.
*   **RULE-STAT-07 (Báo cáo Phân đoạn Hiệu ứng Phí Tắc nghẽn trong Test):**  
    Khi báo cáo sai số trên tập Test (10/2023 – 09/2026), bắt buộc phải báo cáo $MAPE$ tách thành 2 giai đoạn:
    * Giai đoạn trước phí tắc nghẽn: `10/2023 – 12/2024` (15 tháng).
    * Giai đoạn có phí tắc nghẽn: `01/2025 – 09/2026` (21 tháng).

---

## 4. Quy tắc Tối ưu Hiệu năng PySpark (Spark Optimization Rules)

*   **RULE-SPARK-01 (Cache có chủ đích):**
    Gọi `df.cache()` khi DataFrame sau chuẩn hóa/lọc tháng được dùng lại cho Tầng A và Tầng B; sau aggregation gọi `df.unpersist()`. Trong Spark 4, PySpark `cache()` mặc định tương đương `MEMORY_AND_DISK_DESER`, không phải RAM-only. Xem DDL_5, slide 30.
*   **RULE-SPARK-02 (Column Pruning triệt để 9 Cột):**  
    Khi đọc file Parquet, chỉ `select` đúng 9 cột mục tiêu. Tuyệt đối không nạp các cột dư thừa.
*   **RULE-SPARK-03 (Trình tự Top Zone Broadcast Join):**
    Không join lookup vào hàng trăm triệu dòng thô. Trong ETL từng tháng, Spark `groupBy(pulocationid)` tạo zone counts để ghi checkpoint; bước này có thể shuffle. Khi cộng counts qua nhiều tháng, mã dùng Python `Counter`, không dùng Spark `groupBy`; sau đó tạo DataFrame khoảng 265 ID, broadcast-join với lookup khoảng 265 dòng rồi mới `orderBy().limit(10)`. Không mô tả join là chỉ có 10 dòng.
*   **RULE-SPARK-04 (Cấu hình Bộ nhớ An toàn cho Colab):**  
    Google Colab miễn phí có ~12 GB RAM vật lý. Cấu hình Spark tối đa cho phép:  
    `spark.driver.memory = "4g"` (hoặc tối đa `"6g"`), `spark.sql.shuffle.partitions = "8"`, `spark.default.parallelism = "4"`. Tuyệt đối không đặt `8g` để tránh làm chết tiến trình hệ điều hành (OS kill process do OOM).
*   **RULE-SPARK-05 (Cố định Múi giờ UTC để Giữ nguyên Giờ Địa phương & Kiểm chứng Phân bố Giờ):**  
    Bắt buộc thiết lập `spark.conf.set("spark.sql.session.timeZone", "UTC")` ngay sau khi khởi tạo SparkSession. Dữ liệu timestamp trong Parquet của NYC TLC đã được ghi nhận theo giờ địa phương New York; việc ép session về `"UTC"` đảm bảo Spark không tự ý áp dụng offset múi giờ của máy chủ Colab (thường là UTC/PST), tránh làm dịch chuyển các đỉnh giờ cao điểm.  
    *Kiểm chứng bắt buộc:* Trong quá trình ETL thử nghiệm (Task 1.4), bắt buộc phải so sánh phân bố chuyến đi theo 24 giờ giữa Spark và DuckDB trên file `2019-01`. Hai phân bố giờ phải khớp nhau tuyệt đối (chứng minh múi giờ không bị lệch).

*   **RULE-SPARK-06 (Giới hạn runtime):** `local[*]` trên Colab là xử lý song song trên một máy; chỉ gọi là phân tán khi thực thi qua nhiều node.

---

## 5. Quy tắc Độ bền & Quản lý Bộ nhớ Colab (Colab Reliability Rules)

*   **RULE-INFRA-01 (Phân định Vùng Lưu trữ Rõ ràng):**  
    * **Ổ đĩa cục bộ `/content/data_raw/`:** Nơi tải file Parquet thô về để xử lý. Sau khi tính toán xong và lưu checkpoint, **bắt buộc xóa ngay file Parquet thô (`os.remove()`)** để tránh làm đầy 70GB SSD Colab.
    * **Google Drive `/content/drive/MyDrive/checkpoints_taxi/`:** Trong ETL, lưu checkpoint tháng và `df_master`; không lưu Parquet thô. CLI downstream có thể tạo manifest cùng CSV Silver/Gold trong thư mục bundle trên Drive. Raw không nằm trong các lớp dữ liệu đã đóng gói.
*   **RULE-INFRA-02 (Điều kiện Idempotent dựa trên Checkpoint):**  
    Điều kiện để bỏ qua không tải và không xử lý lại một tháng là: **File checkpoint của tháng đó đã tồn tại trên Google Drive**, chứ không dựa vào sự tồn tại của file thô cục bộ.
*   **RULE-INFRA-03 (Checkpoint theo Từng Tháng Độc lập):**  
    Checkpoint phải được lưu theo từng tháng: `checkpoint_YYYY_MM.json`. Khi Colab bị ngắt kết nối, hệ thống chỉ mất tối đa công sức của 1 tháng duy nhất đang xử lý dở.
*   **RULE-INFRA-04 (Dọn rác toàn diện JVM & Python):**  
    Cuối mỗi vòng lặp xử lý tháng, bắt buộc thực hiện chuỗi giải phóng bộ nhớ:  
    `df.unpersist()` $\rightarrow$ `del df` $\rightarrow$ `import gc; gc.collect()`.

*   **RULE-INFRA-05 (Checkpoint ứng dụng và Spark):**
    `checkpoint_YYYY_MM.json` là tệp ứng dụng giữ kết quả ETL tháng để chạy lại an toàn; không phải `DataFrame/RDD.checkpoint()` và không cắt Spark lineage.

---

## 6. Quy tắc Presentation và Decision/Action

* **RULE-PRES-01 (Dashboard offline):** `dashboard/index.html` phải tự chứa HTML/CSS/JavaScript và dữ liệu cần hiển thị, không phụ thuộc CDN. Số liệu phải truy về CSV và nêu rõ phạm vi.
* **RULE-DEC-01 (Hiệu chỉnh P95):** Tính P95 APE tổng doanh thu từ đúng 24 tháng đầu kỳ kiểm định (`2023-10`–`2025-09`); dùng ngưỡng cho 12 tháng cuối (`2025-10`–`2026-09`). Ghi phương pháp; không hiệu chỉnh trên holdout.
* **RULE-DEC-02 (Có người phụ trách):** Tháng vượt ngưỡng được đưa vào queue kèm actual, forecast, ngưỡng và đề xuất rà soát. Forecast `2026-10`–`2029-09` chưa có actual nên chờ. Thông báo chỉ là tín hiệu xem xét; người phụ trách quyết định bước tiếp theo. Không tự điều khiển taxi hoặc gán nguyên nhân cho tháng vượt ngưỡng.
* **RULE-DEC-03 (API và kênh gửi có kiểm soát):** FastAPI chỉ bind `127.0.0.1`. Webhook, Email SMTP và Telegram mặc định tắt; dispatch cần `DECISION_NOTIFICATIONS_ENABLED=true`, API key và kênh đã cấu hình. Chỉ gửi hàng holdout có actual và trạng thái `review_required`; lưu idempotency trong SQLite. Không ghi credential vào log/repo và không gửi forecast chưa có actual.

## 7. Quy tắc Đạo đức Dữ liệu & Quy trình Quản lý Dự án

*   **RULE-ETHIC-01 (Quy tắc Đánh dấu Tiến độ & Ghi chép Quyết định):**  
    Sau mỗi task hoàn thành, thành viên phụ trách bắt buộc phải:
    1. Đánh dấu `[x]` trong [TASKS.md](TASKS.md).
    2. Ghi chép kết quả đo lường, lỗi phát sinh và quyết định kỹ thuật vào [PROGRESS.md](PROGRESS.md).
*   **RULE-ETHIC-02 (Báo cáo Phân định Rõ Volume Thô và Số chuyến Hợp lệ):**  
    Báo cáo nghiệm thu bắt buộc phải trình bày rành mạch cả hai chỉ số quy mô:
    * **Tổng quy mô dữ liệu thô:** $\sum \text{file\_rows\_total}$ (chứng minh quy mô Big Data thực tế đọc từ TLC).
    * **Tổng số chuyến đi hợp lệ:** $\sum \text{n\_trips}$ (số lượng chuyến xe thực tế sau lọc Tầng A đưa vào bài toán dự báo).
*   **RULE-ETHIC-03 (Phân tích Tiền Tip có trách nhiệm):**  
    Báo cáo phải ghi chú rõ ràng: Nghiên cứu tiền tip chỉ áp dụng cho giao dịch thanh toán bằng thẻ tín dụng (`payment_type == 1`) trên tập dữ liệu sạch Tầng B. Không so sánh tỷ lệ tip giữa tiền mặt và thẻ vì hệ thống POS taxi NYC tự động gán tip tiền mặt $= 0$.
*   **RULE-ETHIC-04 (Công khai Giới hạn Nghiên cứu - Scope Limitations):**  
    Trong báo cáo, nhóm phải khẳng định rõ: Tập dữ liệu chỉ đại diện cho taxi truyền thống (Yellow Taxi), không phản ánh toàn bộ nhu cầu di chuyển của New York do sự cạnh tranh thị phần mạnh mẽ từ xe công nghệ (Uber/Lyft - HVFHV).
*   **RULE-ETHIC-05 (Trung tính trong Đánh giá & Tiêu chuẩn Báo cáo):**  
    * Không đưa kết luận có sẵn vào tiêu chí đo lường (để dữ liệu tự trả lời về các đỉnh giờ cao điểm).
    * Với chỉ số `revenue_per_trip` từ năm 2025, cần ghi nhận sự xuất hiện của phí tắc nghẽn (`cbd_congestion_fee`) có thể tạo bước nhảy cơ học; không quy kết nguyên nhân cho lạm phát hay tăng giá cước nếu chưa có số liệu đối chiếu bên ngoài (như chỉ số CPI).
*   **RULE-ETHIC-06 (Đối chiếu Logic Độc lập trên 3 Tháng Đại diện):**  
    Trước khi chạy hàng loạt 129 tháng, bắt buộc phải có bước đối chiếu logic (Cross-Validation) độc lập bằng cách dùng script Python chạy DuckDB (hoặc Pandas) trên cùng file:
    1. **Quy chuẩn đối chiếu:** DuckDB phải dùng đúng điều kiện lọc Tầng A/B và ép kiểu chuẩn Canonical Schema 9 cột như Spark.
    2. **Tiêu chuẩn chấp nhận sai số:**
       * **Số đếm** (`file_rows_total`, `raw_records`, `n_trips`): Bắt buộc phải **khớp tuyệt đối (sai số 0)**.
       * **Tổng tiền** (`sum_total`, `sum_fare`...): Cho phép **sai số tương đối $\le 10^{-9}$** (giải thích trong báo cáo do khác biệt về thứ tự cộng số thực dấu phẩy động floating-point giữa engine JVM Spark và engine C++ DuckDB).
    3. **Phạm vi kiểm tra 3 tháng đại diện:** Bắt buộc đối chiếu trên `2016-01` (schema nguồn có `PULocationID` theo tệp đã kiểm chứng), `2019-01` (khối lượng lớn, kiểm tra phân bố giờ và tiền tệ), và 1 tháng năm 2025 (ví dụ `2025-01`, kiểm tra schema hiện đại và chính sách mới). Cả 3 tháng phải đạt chuẩn mới được phép mở rộng chạy 129 tháng.
