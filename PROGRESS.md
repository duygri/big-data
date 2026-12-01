# PROGRESS.md — NHẬT KÝ TIẾN ĐỘ & QUYẾT ĐỊNH KIẾN TRÚC (ADR)

> **Dự án:** Xử lý và Phân tích Dữ liệu Vận tải Taxi New York (2016 – 2026) & Dự báo Chuỗi Thời gian 3 Năm Tới  
> **Quy trình:** `Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action`
> **Tài liệu tham chiếu:** [plan.md](plan.md) | [TASKS.md](TASKS.md) | [RULES.md](RULES.md) | [ARCHITECTURE.md](ARCHITECTURE.md)

---

## 1. Bảng Theo dõi Tiến độ Nhiệm vụ (Task Tracker)

| Mã Task | Tên Nhiệm vụ | Owner | Trạng thái | Ngày Hoàn thành | Ghi chú & Sản phẩm bàn giao |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **1.1** | Khởi tạo Colab & Mount Google Drive | Thành viên 1 | ✅ Đã hoàn thành | 2026-11-13 | Drive mount thành công; checkpoint và artifact được lưu trên Drive |
| **1.2** | Cấu hình SparkSession & Ngrok Spark UI | Thành viên 1 | ✅ Đã hoàn thành | 2026-11-14 | Đã thêm `NGROK_AUTH_TOKEN` vào Colab Secrets; Spark 4.0.5 và Spark UI qua Ngrok mở được trong phiên preflight một tháng |
| **1.3** | Idempotent Downloader & Tải Zone Lookup | Thành viên 1 | ✅ Đã hoàn thành | 2026-11-13 | Tải dữ liệu TLC và zone lookup; checkpoint dùng để bỏ qua tháng đã xử lý |
| **1.4** | Benchmark Pipeline 2 Tháng & Cross-Validation Logic | Thành viên 1 | ✅ Đã hoàn thành | 2026-11-13 | Đối chiếu DuckDB 3 tháng; benchmark 2016-03 và 2019-01 |
| **1.5** | Manifest nguồn và metadata quan sát được | Thành viên 1 | ✅ Đã hoàn thành | 2026-11-30 | Stream lại 129 URL TLC để ghi size, SHA-256, Last-Modified và thời điểm kiểm tra; không điền `ingested_at_utc` gốc |
| **1.6** | Bundle CLI Colab | Thành viên 5 | ✅ Đã hoàn thành | — | `build_colab_bundle.py` tạo bundle từ artifact CSV hiện có; runner không chạy lại Spark |
| **2.1** | Schema Normalizer (9 Cột chuẩn) | Thành viên 2 | ✅ Đã hoàn thành | 2026-11-13 | Schema 2016-01 và 2024-01 khớp |
| **2.2** | Pushdown Range Filter & Lọc 2 Tầng | Thành viên 2 | ✅ Đã hoàn thành | 2026-11-13 | Preflight/sanity đạt; explain tháng 2019-01 xác nhận PushedFilters trong cả hai thứ tự lọc |
| **2.3** | Single-Pass Cache, Aggregator & Unpersist | Thành viên 2 | ✅ Đã hoàn thành | 2026-11-13 | Checkpoint JSON theo tháng trên Drive |
| **2.4** | Vòng lặp Xử lý 129 Tháng & Xuất Bảng Master Drive | Thành viên 2 | ✅ Đã hoàn thành | 2026-11-13 | 129 tháng; master Parquet/CSV; 689,093,408 dòng vật lý |
| **2.5** | Data Sanity 129 Tháng & Minh chứng làm sạch 2019-01 | Thành viên 3 | ✅ Đã hoàn thành | 2026-11-13 | Sanity 129 tháng; bảng attrition/phân phối và histogram trước/sau trong mục 3 |
| **2.6** | Dựng lớp Bronze/Silver/Gold từ artifact | Thành viên 2 | ✅ Đã hoàn thành | — | Bronze manifest-only; Silver/Gold dựng từ CSV có sẵn |
| **3.1** | Phân tích Top 10 Địa điểm với Broadcast Join | Thành viên 3 | ✅ Đã hoàn thành | 2026-11-13 | Kết quả và physical plan được tạo |
| **3.2** | Phân tích 24h/Cuối tuần & Tỷ lệ Tip Thẻ | Thành viên 3 | ✅ Đã hoàn thành | 2026-11-13 | Phân tích theo giờ, cuối tuần và tip thẻ đã chạy |
| **3.3** | Phân tích Doanh thu Danh nghĩa vs Doanh thu/Chuyến | Thành viên 3 | ✅ Đã hoàn thành | 2026-11-13 | Chỉ số doanh thu tổng và doanh thu/chuyến đã chạy |
| **3.4** | Backfill Top zone 01–06/2016 | Thành viên 3 | ⏳ Chưa hoàn thành | — | Giữ kết quả hiện hành 07/2016–09/2026 đến khi có checkpoint và đối soát mới |
| **4.1** | Lập Bảng Master Pandas & Tạo 2 Biến Regime | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | Master 129 tháng; train 93, test 36 tháng |
| **4.2** | Phân chia Train/Test & Mô hình Baseline | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | Backtest trên tập test độc lập đã chạy |
| **4.3** | Huấn luyện & Đánh giá Độc lập Mô hình trên Test Set | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | Đã so sánh Prophet, Seasonal Naive, SARIMAX, Holt-Winters |
| **5.1** | Tái Huấn luyện Toàn kỳ & Dự báo Nhất quán Toán học | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | Dự báo 36 tháng: 2026-10 đến 2029-09 |
| **5.2** | Trực quan hóa Đồ thị Toàn diện | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | `forecast_taxi_3years.png` |
| **5.3** | Bộ 7 Biểu đồ Phân tích & Dự báo Tối thiểu | Thành viên 4 | ✅ Đã hoàn thành | 2026-11-13 | 7 PNG được tạo từ checkpoint thật, có liên kết và ghi chú tại mục 7; mã dựng hình ở `build_visualizations.py` |
| **6.1** | Trích xuất Minh chứng Spark UI qua Ngrok | Thành viên 5 | ✅ Đã hoàn thành | 2026-11-14 | Đã lưu 4 PNG DAG, Stages, Shuffle, Executors/Memory trong `evidence/`; đã chèn vào phụ lục C cùng trích đoạn `PushedFilters` |
| **6.2** | Soạn thảo Báo cáo Nghiệm thu Chuẩn 7 Mục | Thành viên 5 | ✅ Đã hoàn thành | 2026-11-14 | Báo cáo hiện hành; đối chiếu runtime summary 2026-11-13 |
| **6.3** | Dashboard HTML tự chứa, dùng offline | Thành viên 5 | ✅ Đã hoàn thành | — | `dashboard/index.html` được dựng từ CSV Gold, không phụ thuộc CDN |
| **7.1** | P95 và hàng đợi rà soát có người quyết định | Thành viên 5 | ✅ Đã hoàn thành | — | P95 hiệu chỉnh 24 tháng, áp dụng cho 12 tháng holdout; không tự động hành động |
| **7.2** | FastAPI, preview và adapter thông báo có kiểm soát | Thành viên 5 | ✅ Đã hoàn thành | 2026-11-30 | Health 200; queue có 3 tháng; Webhook nhận 1 POST. Gmail API gửi riêng một thư; adapter SMTP của dự án và Telegram chưa thử |

**Kiểm tra bổ sung 2026-12-01:** ô 42 trên Colab dùng Spark/PySpark 4.0.5 xác minh 129/129 checkpoint JSON và tổng metadata 689.093.408 dòng vật lý, 683.841.585 chuyến Tầng A. Kết quả ở `MyDrive/checkpoints_taxi/artifacts/runtime_summary_checkpoint_verification_2026-12-01.txt` và `checkpoint_index_verification_2026-12-01.csv`; đây là kiểm tra checkpoint đã lưu, không phải chạy lại ETL.

*(Chú thích trạng thái: ⏳ Chưa chạy | 🔄 Đang thực hiện | ✅ Đã hoàn thành | ⚠️ Gặp lỗi / Cần xử lý)*

---

## 2. Nhật ký Quyết định Kiến trúc (Architecture Decision Records - ADR)

### ADR-01: Cắt giảm Canonical Schema xuống đúng 9 Cột Mục tiêu
* **Bối cảnh:** Schema ban đầu liệt kê 11 cột (bao gồm `dolocationid` và `airport_fee`). Tuy nhiên `dolocationid` và `airport_fee` không được dùng ở bất kỳ bước phân tích nào.
* **Quyết định:** Cắt bỏ hoàn toàn 2 cột này. Chỉ nạp đúng 9 cột thực sự phục vụ tính toán.
* **Hệ quả:** Tiết kiệm thêm dung lượng I/O đọc Parquet, giảm tải bộ nhớ JVM và đơn giản hóa hàm chuẩn hóa schema.

### ADR-02: Áp dụng Lọc Timestamp Range để Giữ Predicate Pushdown
* **Bối cảnh:** Dùng hàm `year(col)` và `month(col)` khiến Spark không thể đẩy điều kiện lọc xuống tầng Parquet storage metadata.
* **Quyết định:** Dùng khoảng thời gian dạng chuỗi chuẩn: `pickup >= 'YYYY-MM-01 00:00:00' AND pickup < 'YYYY-(MM+1)-01 00:00:00'`.
* **Hệ quả:** Spark Engine đọc trực tiếp thống kê min/max của Parquet Row Groups để bỏ qua các khối dữ liệu ngoài tháng; hiệu quả cải thiện hiệu năng cần đo thực tế.

### ADR-03: Áp dụng Nguyên lý Associative Aggregation (Chỉ lưu Tổng và Số đếm)
* **Bối cảnh:** Việc lưu giá trị trung bình (`avg_distance`, `avg_fare`, `avg_tip`) trong từng file checkpoint trung gian gây ra sai lệch khi gộp toàn kỳ (nghịch lý Simpson).
* **Quyết định:** Checkpoint chỉ lưu `n_trips`, `sum_distance`, `sum_fare`, `sum_total`, `n_card`, `sum_tip_card`, `sum_fare_card`.
* **Hệ quả:** Khi gộp năm hoặc toàn kỳ 10 năm, phép cộng đại số luôn đảm bảo tính chính xác tuyệt đối.

### ADR-04: Xử lý Đa cộng tuyến & Phân định Biến Ngoại cảnh Cố định
* **Bối cảnh:** Đưa cả 3 biến pre/shock/post COVID gây bẫy biến giả; mốc chia Train/Test cũ khiến biến phí tắc nghẽn 2025 có phương sai bằng 0 trong tập Train.
* **Quyết định:**
  1. Bỏ `pre_covid` làm nhóm cơ sở. Chỉ giữ `regime_covid_shock` và `regime_post_covid_shift`.
  2. Cố định Train: `01/2016 – 09/2023`, Test: `10/2023 – 09/2026`.
  3. Bỏ biến phí tắc nghẽn khỏi SARIMAX backtest vì phương sai bằng 0 trong Train; cách xử lý forecast được nêu chính xác tại ADR-11.
  4. Dự báo độc lập `total_trips` và `revenue_per_trip`, rồi suy ra `total_revenue = trips * rev_per_trip` để đảm bảo nhất quán toán học.

### ADR-05: Chuyển từ Spark sang công cụ chuỗi thời gian trên bảng tổng hợp
* **Bối cảnh:** ETL lớn cần Spark; mô hình đầu vào chỉ còn 129 quan sát tháng. DDL_5 slide 9 nêu Spark không phù hợp khi workload nhỏ đến mức overhead phân tán lớn hơn lợi ích.
* **Quyết định:** Dùng Spark cho ETL/tổng hợp; chuyển master 129 dòng sang Pandas để chạy Statsmodels/Prophet.
* **Hệ quả:** Không triển khai thuật toán chuỗi thời gian bằng Spark MLlib cho tập điểm tháng nhỏ; runtime Spark của đồ án vẫn là `local[*]` một máy.

### ADR-06: Cố định Múi giờ UTC Session & Kiểm chứng Phân bố Giờ với DuckDB
* **Bối cảnh:** Parquet timestamp của NYC TLC vốn dĩ đã là giờ địa phương New York. Nếu không cố định múi giờ session, Spark sẽ nạp theo múi giờ local của máy chủ Colab (UTC/PST), làm dịch chuyển đỉnh giờ cao điểm khi tính `hour()`.
* **Quyết định:** Thiết lập `spark.sql.session.timeZone = "UTC"`. Bắt buộc so sánh phân bố chuyến 24h giữa Spark và DuckDB trên file `2019-01` để kiểm chứng.
* **Hệ quả:** Biểu đồ giờ cao điểm đảm bảo độ chính xác tuyệt đối, loại trừ hoàn toàn rủi ro sai lệch múi giờ giữa các máy chủ.

### ADR-07: Thống nhất Danh mục Chỉ số Audit & Phân tách 2 Tỷ lệ Loại trừ
* **Bối cảnh:** Cần phân định rành mạch giữa bản ghi nằm ngoài tháng của file (tháng "ma") và bản ghi bị loại bởi tiêu chí chất lượng chuyến đi (Tầng A).
* **Quyết định:** Thống nhất danh mục biến: `file_rows_total`, `raw_records`, `out_of_month_records`, `rejected_tier_a_records`. Tách biệt 2 tỷ lệ: (1) `out_of_month_rate_pct = out_of_month_records / file_rows_total * 100%` (ngưỡng $< 1\%$) và (2) `rejection_rate_tier_a_pct = rejected_tier_a_records / raw_records * 100%` (ngưỡng $< 5\%$, max $< 20\%$).
* **Hệ quả:** Báo cáo khoa học phân định rạch ròi giữa lỗi kỹ thuật ingestion (tháng ma) và lỗi dữ liệu nghiệp vụ (outlier, tiền cước âm).

### ADR-08: Chuẩn hóa Baseline Seasonal Naive Lặp 12 Tháng & Báo cáo Liêm chính
* **Bối cảnh:** Cần một mô hình đối chứng chuẩn xác trên toàn bộ 36 tháng Test Set; tránh hiện tượng "thắng ảo" do rò rỉ dữ liệu khi cố điều chỉnh siêu tham số trên tập Test.
* **Quyết định:** Cố định Baseline bằng cách lặp lại 12 tháng cuối tập Train cho 36 tháng Test. Cấm tuyệt đối tinh chỉnh tham số (kể cả Prophet) theo sai số tập Test. Chọn mô hình MAPE thấp nhất cho từng chuỗi; Seasonal Naive có thể là mô hình tối ưu và được chọn khi bằng mức tốt nhất.
* **Hệ quả:** Bảo toàn tính liêm chính học thuật và ngăn chặn triệt để hiện tượng Data Leakage.

### ADR-09: Xử lý Khoảng Tin cậy (CI) cho Holt-Winters qua ETSModel / Mô phỏng
* **Bối cảnh:** Class `statsmodels.tsa.holtwinters.ExponentialSmoothing` thông thường không tích hợp sẵn phương thức tính Khoảng tin cậy (CI).
* **Quyết định:** Khi mô hình Holt-Winters được chọn và cần CI 95%, sử dụng `statsmodels.tsa.exponential_smoothing.ets.ETSModel` hoặc phương pháp mô phỏng (bootstrap/simulation). Chỉ cung cấp CI cho `n_trips` và `revenue_per_trip`, còn `total_revenue` dùng Point Forecast để đảm bảo nhất quán toán học.
* **Hệ quả:** Ngăn chặn lỗi runtime khi chạy code và đảm bảo tính chặt chẽ về mặt toán học giải tích.

### ADR-10: Đối chiếu Logic Độc lập (Cross-Validation) với DuckDB trên 3 Mốc Đại diện
* **Bối cảnh:** Cần kiểm chứng logic lọc 2 tầng, ép kiểu và múi giờ của PySpark trước khi vận hành hàng loạt trên 129 tháng.
* **Quyết định:** Viết script DuckDB độc lập chạy trên 3 tháng: `2016-01` (tệp đã kiểm chứng có `PULocationID`), `2019-01` (khối lượng lớn, kiểm tra phân bố giờ và tiền), `2025-01` (chính sách mới). Tiêu chuẩn: số đếm khớp 100%, tổng tiền sai số tương đối $\le 10^{-9}$.
* **Hệ quả:** Phát hiện sớm mọi sai sót tiềm ẩn trong logic Spark trước khi nạp toàn bộ 600–700 triệu bản ghi.

### ADR-11: Xử lý offset phí tắc nghẽn khi dự báo
* **Bối cảnh:** Backtest SARIMAX không thể ước lượng hệ số phí vì biến bằng 0 trong Train. Trong forecast, doanh thu/chuyến được chọn bằng Seasonal Naive.
* **Quyết định:** Mã ước lượng offset cộng tính cho cờ phí, trừ offset trước bước Seasonal Naive rồi cộng lại sau dự báo. Với offset hằng, phép trừ/cộng triệt tiêu ở điểm dự báo Seasonal Naive.
* **Hệ quả:** Không tuyên bố forecast phản ánh đầy đủ hay đo tác động nhân quả của chính sách phí. Giữ cách diễn giải giới hạn này trong báo cáo.

### ADR-12: Đếm dòng file từ metadata footer Parquet
* **Bối cảnh:** `file_rows_total` cần số dòng vật lý nhưng không cần quét file lần thứ hai.
* **Quyết định:** Dùng PyArrow `pq.ParquetFile(path).metadata.num_rows` trên mỗi file Parquet tháng.
* **Hệ quả:** Tránh một lượt đọc Spark bổ sung; nếu nguồn không còn là một file Parquet, phải điều chỉnh cách đọc metadata.

### ADR-13: Hiệu chỉnh P95 cho hàng đợi kiểm định
* **Bối cảnh:** Cần ngưỡng rà soát có thể đánh giá ngoài mẫu.
* **Quyết định:** Tính P95 APE tổng doanh thu bằng linear percentile trên 24 tháng đầu kỳ kiểm định (`2023-10`–`2025-09`), ngưỡng `23.08394%`, rồi dùng trên 12 tháng cuối (`2025-10`–`2026-09`).
* **Hệ quả:** Ba tháng cuối kỳ vượt ngưỡng; đây là cờ kiểm tra, không giải thích nguyên nhân. Forecast 36 tháng chưa có actual nên chờ.

### ADR-14: CLI chỉ dựng lớp hạ nguồn từ artifact có sẵn
* **Bối cảnh:** Manifest, Silver/Gold, dashboard và decision queue cần chạy trong Colab sau lần ETL đã có.
* **Quyết định:** CLI đọc các CSV đã tổng hợp; không tải raw Parquet, khởi tạo Spark hoặc huấn luyện lại mô hình.
* **Hệ quả:** Lần chạy CLI không thay thế, cũng không được ghi là lần chạy ETL Spark 129 tháng.

### ADR-15: Không bịa metadata cho checkpoint lịch sử
* **Bối cảnh:** Các checkpoint cũ chưa lưu SHA-256 và thời điểm quan sát từng file nguồn.
* **Quyết định:** Giữ các trường lịch sử không quan sát được để trống; chỉ ghi metadata cho lần nạp mới khi thực sự có bằng chứng.
* **Hệ quả:** Manifest phân biệt được dữ liệu có nguồn gốc kiểm chứng với phần metadata chưa từng được thu thập.

### ADR-16: Cung cấp API thông báo có kiểm soát cho Decision/Action
* **Bối cảnh:** Slide gợi ý Python Rule Engine, FastAPI, Webhook và Email/Telegram API; queue P95 hiện hữu mới dừng ở CSV.
* **Quyết định:** Giữ nguyên luật P95 trong Python, thêm FastAPI loopback cho queue/preview/dispatch và adapter Webhook, SMTP, Telegram. Dispatch mặc định tắt, cần API key và chỉ nhận tháng holdout có actual ở trạng thái `review_required`; SQLite giữ idempotency.
* **Hệ quả:** Endpoint Webhook.site miễn phí nhận một POST thử cho tháng 2025-10; API trả `sent`. Bằng chứng đã lưu tại `evidence/decision_webhook_delivery_2025_10.json`. Đây là phép thử endpoint tạm, không thay cho kiểm chứng receiver production. Gmail API gửi riêng một thư kiểm tra, nhưng phép thử này không gọi adapter SMTP trong dự án; Telegram chưa thử. Dispatch vẫn mặc định tắt.

---

## 3. Nhật ký Kiểm định Chất lượng Dữ liệu (Data Sanity Log - Cập nhật tại Task 2.5)

| Tiêu chí Kiểm định | Mục tiêu / Kỳ vọng | Kết quả Thực tế | Đánh giá |
| :--- | :--- | :--- | :--- |
| **Sụt giảm Đáy dịch COVID (04/2020)** | Số chuyến 04/2020 sụt $> 70\%$ so với 04/2019 | Giảm 96.83037% | ✅ |
| **Tính trọn vẹn tháng cuối (09/2026)** | Không lệch quá $30\%$ so với tháng 08/2026 | Lệch 16.26851% so với 08/2026; 9.85837% so với 07/2026 | ✅ |
| **Tỷ lệ Tháng "Ma" (`out_of_month_rate_pct`)** | Không tháng nào $> 1\%$ (so với `file_rows_total`) | Cao nhất 0.05545% | ✅ |
| **Tỷ lệ Loại trừ Tầng A (`rejection_rate_tier_a_pct`)** | Trung bình $< 5\%$, không tháng nào $> 20\%$ (so với `raw_records`) | Trung bình gia quyền 0.75932%; cao nhất 9.50890% ở 2025-11 (397,607/4,181,420 dòng) | ✅ |
| **Tổng số Dòng Thô ($\sum \text{file\_rows\_total}$)** | Kiểm chứng chính thức quy mô Big Data vật lý 10 năm (~600M–700M) | 689,093,408 dòng | ✅ |
| **Tổng số Chuyến Hợp lệ ($\sum \text{n\_trips}$)** | Kiểm chứng tổng số cuốc xe hợp lệ sau lọc Tầng A phục vụ dự báo | 683,841,585 chuyến | ✅ |

*(Ghi chú: Các ngưỡng là kỳ vọng ban đầu; nếu vượt thì ghi nhận và điều tra, không sửa bộ lọc cho vừa ngưỡng). Audit lại Parquet 2025-11: 397,555 dòng dừng tại fare_amount null/≤0; 42 tại total_amount null/≤0; 10 tại total_amount ≥1,000 USD; 0 tại trip_distance null/âm. Tổng 397,607 dòng bị loại; 3,783,813 dòng còn lại khớp master. Đây là phân bổ theo điều kiện đầu tiên, không kết luận nguyên nhân upstream. Chi tiết, nguồn và SHA-256: [CSV](evidence/tier_a_audit_2025_11.csv), [JSON](evidence/tier_a_audit_2025_11.json).*

### Minh chứng làm sạch — Yellow Taxi 2019-01 (Task 2.5)

Nguồn là file Parquet tháng 01/2019 từ TLC; tải/kiểm chứng ngày `2026-11-13`. “Trước Tầng A” là các dòng có pickup nằm trong tháng sau lọc khoảng thời gian; “Sau Tầng A” là số dòng còn lại sau bốn điều kiện lọc phục vụ dự báo ở Task 2.2. Số loại theo điều kiện là số dòng bị loại tuần tự ở điều kiện đầu tiên không đạt, nên không đếm trùng.

| Bước lọc tuần tự | Dòng trước bước | Bị loại ở bước này | Dòng còn lại |
| :--- | ---: | ---: | ---: |
| Footer Parquet — toàn file vật lý | — | — | 7,696,617 |
| Pickup thuộc tháng `2019-01` | 7,696,617 | 537 ngoài tháng | 7,696,080 |
| Tầng A: `fare_amount > 0` | 7,696,080 | 9,766 | 7,686,314 |
| Tầng A: `total_amount > 0` | 7,686,314 | 13 | 7,686,301 |
| Tầng A: `total_amount < 1000` | 7,686,301 | 23 | 7,686,278 |
| Tầng A: `trip_distance >= 0` | 7,686,278 | 0 | 7,686,278 |
| **Tổng Tầng A** | **7,696,080** | **9,802 (0.12736%)** | **7,686,278** |

Tầng B chỉ phục vụ phân tích hành vi, bắt đầu từ 7,686,278 dòng sau Tầng A:

| Điều kiện Tầng B (tuần tự) | Dòng trước bước | Bị loại ở bước này | Dòng còn lại |
| :--- | ---: | ---: | ---: |
| `passenger_count > 0` | 7,686,278 | 145,703 | 7,540,575 |
| `trip_duration_min >= 1` | 7,540,575 | 67,976 | 7,472,599 |
| `trip_duration_min <= 180` | 7,472,599 | 20,803 | 7,451,796 |
| `trip_duration_min > 0` | 7,451,796 | 0 | 7,451,796 |
| `speed_mph < 65` | 7,451,796 | 527 | 7,451,269 |
| **Tổng Tầng B** | **7,686,278** | **235,009** | **7,451,269** |

Bảng phân phối dùng toàn bộ giá trị không null, không cắt đuôi; `P50` là trung vị. Phân vị được làm tròn đến 2 chữ số thập phân.

| Biến | Trạng thái | N | Min | P25 | P50 | P75 | P90 | P95 | P99 | Max |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_distance` (mile) | Trước Tầng A | 7,696,080 | 0.00 | 0.90 | 1.53 | 2.83 | 6.55 | 10.71 | 18.96 | 831.80 |
| `trip_distance` (mile) | Sau Tầng A | 7,686,278 | 0.00 | 0.90 | 1.54 | 2.84 | 6.56 | 10.72 | 18.96 | 831.80 |
| `fare_amount` (USD) | Trước Tầng A | 7,696,080 | -362.00 | 6.00 | 9.00 | 13.50 | 24.00 | 35.95 | 52.00 | 623,259.86 |
| `fare_amount` (USD) | Sau Tầng A | 7,686,278 | 0.01 | 6.00 | 9.00 | 13.50 | 24.00 | 35.95 | 52.00 | 760.00 |
| `total_amount` (USD) | Trước Tầng A | 7,696,080 | -362.80 | 8.30 | 11.30 | 16.60 | 29.06 | 45.63 | 70.27 | 623,261.66 |
| `total_amount` (USD) | Sau Tầng A | 7,686,278 | 0.11 | 8.30 | 11.30 | 16.60 | 29.10 | 45.66 | 70.27 | 855.80 |

![Histogram trip_distance trước và sau lọc Tầng A, Yellow Taxi 2019-01](evidence/cleaning-2019-01-trip-distance.png)

Histogram chuẩn hóa tỷ trọng riêng trong cửa sổ hiển thị `[-5, 50)` mile; các thống kê min/max/phân vị ở bảng dùng toàn miền dữ liệu. Tệp hình: [cleaning-2019-01-trip-distance.png](evidence/cleaning-2019-01-trip-distance.png). Tầng A loại 0 dòng bởi điều kiện `trip_distance >= 0`; thay đổi nhẹ ở phân phối đến từ các điều kiện fare/total. Giá trị cực đại distance 831.8 mile vẫn còn sau Tầng A do bộ lọc hiện tại không đặt ngưỡng trên cho quãng đường.

---

## 4. Bảng Theo dõi Rủi ro & Giải pháp Dự phòng (Risk Management)

| Rủi ro Kỹ thuật | Khả năng xảy ra | Mức độ ảnh hưởng | Giải pháp Dự phòng Đã Chuẩn bị |
| :--- | :---: | :---: | :--- |
| **Colab ngắt kết nối runtime giữa chừng** | Cao | Trung bình | Checkpoint lưu theo từng tháng trên Google Drive. Khi chạy lại, script tự động bỏ qua các tháng đã có checkpoint. |
| **Tràn bộ nhớ Colab RAM (OOM)** | Trung bình | Nghiêm trọng | Đặt `driver.memory = "4g"`. Áp dụng chuỗi `df.unpersist()`, `del df`, `gc.collect()` và xóa file thô ngay sau khi xong tháng. |
| **Đầy dung lượng Google Drive miễn phí (15GB)** | Thấp | Nghiêm trọng | Tuyệt đối không lưu file Parquet thô lên Drive; chỉ lưu checkpoint JSON nhỏ (< 100KB/file, tổng 129 file < 15MB). |
| **Mô hình phức tạp không thắng được Baseline** | Trung bình | Cao | Báo cáo trung thực và dùng Baseline Seasonal Naive làm dự báo chính thức (ADR-08); cấm tinh chỉnh tham số theo sai số Test. |

## 5. Bản ghi lần chạy và sản phẩm (2026-11-14)

| Hạng mục | Ghi nhận |
| :--- | :--- |
| Mã nguồn cell | [DoAn_BigData_Taxi_NYC.py](DoAn_BigData_Taxi_NYC.py) |
| Notebook Colab | [DoAn_BigData_Taxi_NYC.ipynb](DoAn_BigData_Taxi_NYC.ipynb) |
| Dựng lại notebook | [build_notebook.py](build_notebook.py) |
| Phạm vi đã viết | Mount Drive/Spark/Ngrok tùy chọn; tải file tháng; schema 9 cột; lọc hai tầng; checkpoint; đối chiếu DuckDB; benchmark; vòng ETL 129 tháng; master table; sanity checks; analytics; backtest; dự báo; hình và báo cáo Word. |
| Trạng thái chạy | Notebook đã chạy trong Colab ngày 2026-11-13: preflight đạt, ETL 129 tháng hoàn tất, master 129 dòng được xuất; sanity, analytics, backtest, dự báo và báo cáo đã chạy. |
| Kết quả quy mô | 689,093,408 dòng vật lý; 683,841,585 chuyến hợp lệ. ETL ghi nhận mọi tháng từ 2016-01 đến 2026-09. |
| Preflight / benchmark | Spark 4.0.5. Đối chiếu Spark-DuckDB trên 2016-01, 2019-01, 2025-01 khớp số đếm/nhóm; sai số tương đối tổng tối đa lần lượt 7.71e-11, 3.06e-11, 1.12e-13. Throughput 272,318 dòng/giây chỉ đo trên hai tệp 2016-03 và 2019-01; không ngoại suy runtime 129 tháng và chưa đo A/B khi bật/tắt pushdown. |
| Sanity | Sụt giảm 04/2020: 96.83037%; tháng 09/2026 lệch 16.26851% so với tháng 08; out-of-month cao nhất 0.05545%; loại trừ Tầng A trung bình gia quyền 0.75932%, cao nhất 9.50890%. Audit 11/2025 tách được điều kiện loại và khớp master; các kiểm định tổng hợp đều đạt ngưỡng. |
| Backtest / forecast | Mô hình chọn cho số chuyến: Prophet (MAPE 7.47644%); revenue/trip: Seasonal Naive (MAPE 7.27711%). Đã tạo dự báo 36 tháng từ 2026-10 đến 2029-09 và hình PNG. |
| Artifacts Drive | `/content/drive/MyDrive/checkpoints_taxi/artifacts/`: CSV/PNG dự báo, DOCX báo cáo, Spark execution plan và `runtime_summary.txt`; master CSV/Parquet ở thư mục `checkpoints_taxi`. |
| Báo cáo nghiệm thu đã đồng bộ | [DOCX trên Drive](https://docs.google.com/document/d/1SGN9LVYjJmJezt3Ej4nfcaejPE1OsYo4/edit?usp=drivesdk) · [PDF trên Drive](https://drive.google.com/file/d/1vCXgPwdElQYdm-CWkiYWYbYUNAo1kyIs/view?usp=drivesdk); cập nhật 2026-11-14. |
| Tài liệu tiến độ/minh chứng đã đồng bộ | [PROGRESS.md](https://drive.google.com/file/d/13LVfQSJkNda99r97C5yPhHYocyGi0V2N/view?usp=drivesdk) · [TASKS.md](https://drive.google.com/file/d/1jZFOM_nYGyLsvAr1Ec8lE2LwL9axTun4/view?usp=drivesdk) · [REVIEW.md](https://drive.google.com/file/d/1n685TsRJT2j2Xioz4Ii9cQmCKnb51uCv/view?usp=drivesdk) · [runtime summary 2026-11-14](https://drive.google.com/file/d/1GlQ9CR5VyL8B4uauQ81SG8y1IgqtcIy-/view?usp=drivesdk). |
| Spark UI minh chứng đã đồng bộ | [DAG](https://drive.google.com/file/d/1uklejuQXqzJhxf7TaiXMarkpyLwN7kO0/view?usp=drivesdk) · [Stages](https://drive.google.com/file/d/1pzPJg9v8-wvw_GYIxKe99jvOuTbz8oxN/view?usp=drivesdk) · [Shuffle](https://drive.google.com/file/d/1SWhDEz41qIiIxI_e0H1IOCRczFAO09N5/view?usp=drivesdk) · [Executors/Memory](https://drive.google.com/file/d/1JhUgFkZMynVNR9dIdq8yJXYNd5Wiqvbx/view?usp=drivesdk); bốn ảnh được chèn vào phụ lục C của báo cáo. |
| Sơ đồ luồng đã đồng bộ | [PNG](https://drive.google.com/file/d/18cOiQPsACHz3UsdHHX67TiZK1zsz6g0Y/view?usp=drivesdk) · [Mermaid source](https://drive.google.com/file/d/1LE1_x0TpMK873s0FGtTYdkcKJEePGfUQ/view?usp=drivesdk); Mermaid Live preview validated 2026-11-14. |
| Visualization artifacts | 7 PNG và 4 CSV dữ liệu biểu đồ được tạo trong [artifacts/](artifacts/) từ 129 checkpoint JSON, master CSV, forecast CSV và taxi zone lookup; đã đồng bộ và Drive xác nhận đủ 11 tệp tại `checkpoints_taxi/artifacts/`. |
| Phiên Colab 2026-11-14 | Đã khai báo Secret `NGROK_AUTH_TOKEN`, khởi động Spark 4.0.5 và mở Spark UI qua Ngrok. Job 4 cho tháng 2016-01 thành công trong 30 giây (1 stage, 130.8 MiB input). Trang Stages: 19 completed / 11 skipped; Stage 19: 450.2 MiB / 1,091 records và 3.9 KiB / 258 records shuffle write; Stage 23: 3.9 KiB read, 4.0 KiB write. Executors: 1 driver, 2 cores, 37 tasks, 2.3 GiB input, 15.6 KiB read, 10.6 KiB write; storage memory 918.9 KiB / 2.2 GiB. Bốn PNG đã lưu và chèn vào báo cáo. Đây là preflight một tháng cùng truy vấn kiểm tra, không phải lần ETL đủ 129 tháng. |
| Task 6.1/6.2 | Đã đóng ngày 2026-11-14 sau khi lưu bốn ảnh Spark UI vào `evidence/`, chèn vào phụ lục C, thêm đoạn trích `PushedFilters` và cập nhật DOCX/PDF. Notebook nguồn vẫn có 22 code cells, 0 outputs; kết quả toàn kỳ dựa trên runtime summary ngày 2026-11-13, còn runtime summary 2026-11-14 chỉ ghi preflight. |

### Minh chứng explain bộ lọc tháng và notebook có output

- Ngày **2026-11-14**, chạy riêng cell chẩn đoán trên Colab với Spark 4.0.5 và file TLC `2019-01` (`TimestampNTZType`). Cách hiện tại cast rồi lọc và ứng viên lọc cột nguồn trước cast đều có `PushedFilters: [IsNotNull(tpep_pickup_datetime), GreaterThanOrEqual(...,2019-01-01T00:00), LessThan(...,2019-02-01T00:00)]`. Không cần đổi thứ tự lọc ETL. Physical plan đầy đủ: [workspace](artifacts/spark_month_filter_explain_2019_01.txt), [Google Drive](https://drive.google.com/file/d/1M7JfF3BAFyaozcybrw3RSWNTieNiXWL_/view?usp=drivesdk).
- Notebook nguồn trong workspace sau khi dựng có **22 code cells, 0 outputs**. `build_notebook.py` chủ động đặt `execution_count=None` và `outputs=[]`; nó là bản nguồn, không phải bản minh chứng đã chạy. Để lưu bản Colab có output: **Tệp → Tải xuống → Tải xuống .ipynb**, lưu riêng, ví dụ `evidence/DoAn_BigData_Taxi_NYC_executed.ipynb`. Không chạy `build_notebook.py` ghi đè bản đã xuất vì thao tác đó xóa output. Log tổng kết runtime hiện có tại Drive `checkpoints_taxi/artifacts/runtime_summary.txt`.

### Spark UI qua Ngrok — phiên preflight 2026-11-14

- `NGROK_AUTH_TOKEN` đã được thêm vào Colab Secrets; Spark 4.0.5 chạy trên `local[*]` của một node Colab. Spark UI truy cập được qua tunnel trong phiên chạy và đã xem đủ bốn trang DAG, Stages, Shuffle, Executors/Memory.
- Job 4 cho file tháng `2016-01` báo SUCCEEDED trong 30 giây, một stage và 130.8 MiB input. Trang Stages ghi 19 completed / 11 skipped; Stage 19 (job 13) xử lý 450.2 MiB / 1,091 records, shuffle write 3.9 KiB / 258 records; Stage 23 có 3.9 KiB shuffle read và 4.0 KiB shuffle write. Trang Executors có 1 driver, 2 cores, 37 tasks hoàn tất, 2.3 GiB input, 15.6 KiB shuffle read, 10.6 KiB shuffle write; storage memory 918.9 KiB / 2.2 GiB.
- Đây chỉ là preflight một tháng cùng các truy vấn kiểm tra; không thay thế lần chạy ETL toàn kỳ. Bốn ảnh đã lưu và chèn vào báo cáo: [DAG](evidence/spark_ui_dag.png), [Stages](evidence/spark_ui_stages.png), [Shuffle](evidence/spark_ui_shuffle.png), [Executors/Memory](evidence/spark_ui_memory.png).
- Log toàn kỳ: [runtime_summary_drive_2026-11-13.txt](evidence/runtime_summary_drive_2026-11-13.txt). Log preflight: [runtime_summary_2026-11-14.txt](evidence/runtime_summary_2026-11-14.txt). Notebook nguồn có 22 code cells, 0 outputs; bản này không phải notebook đã thực thi. Số liệu nghiệm thu được đối chiếu với runtime summary toàn kỳ, không mô tả lần preflight một tháng như kết quả toàn pipeline.

### Các lưu ý forecast cần đưa vào báo cáo nghiệm thu

- Chuỗi `revenue_per_trip` danh nghĩa lịch sử tăng khoảng gấp đôi (xấp xỉ **15.64 USD** ở 2016-01 lên **32.37 USD** ở 2026-09). Dự báo chọn Seasonal Naive theo **ADR-08**, lặp mẫu 12 tháng gần nhất nên đường dự báo giữ quanh **30 USD** và không ngoại suy xu hướng tăng dài hạn; đây là hệ quả của quy tắc mô hình, không phải kết luận rằng xu hướng lịch sử đã dừng.
- Đến 2029-09, dự báo `n_trips` khoảng **3.92 triệu**, CI 95% khoảng **1.54–6.97 triệu**. Khoảng rộng nên dự báo ba năm cần trình bày như một **kịch bản**, không phải con số chắc chắn.



---

## 6. Nguồn dữ liệu

### Nguồn chuyến Yellow Taxi

- **Trang dữ liệu TLC:** [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). TLC mô tả dữ liệu Yellow/Green Taxi gồm thời gian đón/trả, vị trí, quãng đường, cước, phương thức thanh toán và số hành khách do tài xế khai báo; dữ liệu được gửi bởi nhà cung cấp công nghệ và TLC không bảo đảm độ chính xác tuyệt đối.
- **Từ điển trường Yellow Taxi:** [Yellow Taxi Trip Records Data Dictionary (PDF)](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).
- **File kiểm chứng `2019-01`:** [yellow_tripdata_2019-01.parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2019-01.parquet). Ngày tải/kiểm chứng trong lần chạy này: **2026-11-13**. Pipeline Colab ghi nhận tải dữ liệu tháng cho phạm vi dự án trong ngày chạy **2026-11-13**.

Các trường canonical dự án sử dụng (sau chuẩn hóa schema; đơn vị tiền USD, quãng đường mile):

| Trường canonical | Trường nguồn / ý nghĩa |
| :--- | :--- |
| `pickup_datetime` | `tpep_pickup_datetime`: thời điểm đồng hồ tính cước bắt đầu. |
| `dropoff_datetime` | `tpep_dropoff_datetime`: thời điểm đồng hồ tính cước kết thúc. |
| `passenger_count` | Số hành khách do nhà cung cấp/tài xế báo cáo. |
| `trip_distance` | Quãng đường chuyến đi theo taximeter, đơn vị mile. |
| `pulocationid` | `PULocationID`: Taxi Zone nơi đồng hồ bắt đầu tính cước. |
| `payment_type` | Mã phương thức thanh toán; `1` = thẻ tín dụng, `2` = tiền mặt. |
| `fare_amount` | Cước tính theo thời gian và quãng đường của đồng hồ, USD. |
| `tip_amount` | Tiền tip; TLC tự ghi nhận tip thẻ, không gồm tip tiền mặt. |
| `total_amount` | Tổng tiền tính cho khách, không gồm tip tiền mặt, USD. |

### Taxi zone lookup và giới hạn phạm vi

- **Nguồn bảng tra cứu:** [taxi_zone_lookup.csv](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv), liên kết được công bố từ trang dữ liệu TLC. Tải ngày **2026-11-13**. Bản dùng trong pipeline có 265 dòng; gồm `LocationID`, `Borough`, `Zone`, `service_zone`. `LocationID` được nối với `pulocationid` để hiển thị quận/vùng.
- **Phạm vi nghiên cứu:** chỉ **NYC Yellow Taxi**; 129 tháng từ `2016-01` đến `2026-09`. Không gộp Green Taxi, FHV/HVFHV hoặc dữ liệu Uber/Lyft. Tệp TLC `2016-01` được tải và kiểm chứng riêng ngày 2026-11-29: 151.251.087 byte, SHA-256 `ce6e01b31ec0bae7514e47058e85933ecaf7d75030b024bb368a82f1ebdb2544`, 10.905.067 dòng và 10.905.067 `PULocationID` khác null. Bằng chứng này chỉ áp dụng cho tệp tháng 01/2016; cutoff Top 10 hiện tại từ 07/2016 là giới hạn mã, không phải thiếu cột đã xác nhận cho sáu tháng đầu.
- **Giới hạn nguồn:** các bản ghi do nhà cung cấp công nghệ gửi TLC; TLC nêu rằng không thể bảo đảm dữ liệu luôn chính xác/đầy đủ. Báo cáo cần trình bày các kiểm định chất lượng và giới hạn này.

> Trạng thái tài liệu ngày 2026-11-14: DOCX/PDF đã có đủ 7 mục, nguồn dữ liệu, sơ đồ, 7 biểu đồ, ghi chú giới hạn và bốn ảnh Spark UI trong phụ lục C. Nội dung báo cáo dùng runtime summary 2026-11-13 cho kết quả toàn kỳ và log 2026-11-14 cho preflight. Các phiên bản Drive được đồng bộ lại sau khi cập nhật. Task 6.1 và 6.2 hoàn thành.

---

## 7. Bộ biểu đồ Task 5.3 (dựng từ kết quả chạy thật)

Cả 7 hình dưới đây được dựng ngày **2026-11-13** từ bản sao checkpoint 129 tháng của lần chạy Colab, bảng master 129 dòng, forecast 36 tháng và `taxi_zone_lookup.csv`. Ảnh PNG cùng CSV nguồn để tái sử dụng nằm trong [artifacts/](artifacts/); mã dựng là [build_visualizations.py](build_visualizations.py). Bảy PNG đã được rà soát trực quan và 7 PNG + 4 CSV đã được đồng bộ vào Google Drive tại `checkpoints_taxi/artifacts/`.

1. [Số chuyến hợp lệ `n_trips` theo tháng](artifacts/monthly-n-trips.png) — Yellow Taxi, 2016-01–2026-09; vùng COVID và mốc bắt đầu phí tắc nghẽn được đánh dấu.
2. [Doanh thu danh nghĩa trên mỗi chuyến](artifacts/monthly-revenue-per-trip.png) — `total_amount / n_trips`, USD/chuyến, chưa điều chỉnh lạm phát.
3. [Phân bố 24 giờ: ngày thường và cuối tuần](artifacts/hourly-weekday-weekend.png) — số chuyến Tầng B trung bình trên mỗi ngày lịch cùng loại; cuối tuần gồm thứ Bảy và Chủ nhật.
4. [Top 10 pickup taxi zone](artifacts/top-10-pickup-zones.png) — số chuyến và phần trăm trên tổng **573,279,741** chuyến có pickup zone hợp lệ, phạm vi đang được tổng hợp 2016-07–2026-09 do cutoff mã hiện tại; Task 3.4 backfill 2016-01–06 còn mở.
5. [Tip rate theo năm, chuyến thanh toán bằng thẻ](artifacts/annual-card-tip-rate.png) — `sum(tip_amount) / sum(fare_amount)` với `payment_type = 1`, Tầng B; 2026 chỉ gồm tháng 01–09.
6. [Dự báo 36 tháng kèm CI 95%](artifacts/forecast-36-months-with-ci.png) — 2026-10–2029-09; CI áp dụng cho `n_trips` và `revenue_per_trip`; tổng doanh thu là tích của hai điểm dự báo và không có CI riêng.
7. [Histogram `trip_distance` trước/sau làm sạch](artifacts/cleaning-trip-distance-2019-01.png) — tháng 2019-01, Tầng A; số mẫu trước lọc 7,696,080 và sau lọc 7,686,278. Histogram chuẩn hóa riêng trong cửa sổ hiển thị `[-5, 50)` mile; thống kê min/max và phân vị đầy đủ nằm tại mục 3.

CSV hỗ trợ đọc số liệu: [Top 10 zone](artifacts/top-10-pickup-zones.csv), [bucket giờ/ngày](artifacts/hourly-weekday-weekend.csv), [tip rate năm](artifacts/annual-card-tip-rate.csv), [forecast 36 tháng](artifacts/forecast-36-months.csv).

## 8. Báo cáo hiện hành và phạm vi minh chứng

README liên kết bản hiện hành `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx` và `.pdf`. Các con số dưới đây đối chiếu với runtime summary, master CSV, artifact biểu đồ và nhật ký làm sạch; không dùng tên bản cũ hoặc số trang đã lỗi thời.

- Mẫu 2019-01: 7,696,617 dòng vật lý; 537 dòng ngoài tháng; 9,802 dòng bị loại Tầng A (0.12736%); còn 7,686,278 dòng. Tầng B còn 7,451,269 dòng cho phân tích hành vi.
- Top 10 pickup zone: 202,700,586 chuyến, 35.35806% trong mẫu số 573,279,741 chuyến có zone hợp lệ.
- Hourly: đỉnh ngày thường 18:00 = 11,321.54 chuyến/ngày; đỉnh cuối tuần 18:00 = 9,395.26.
- Forecast: CI n_trips từ 3.64–4.92 triệu ở 2026-10 tới 1.54–6.97 triệu ở 2029-09; width cuối kỳ 5.43 triệu. Đây là kịch bản có bất định cao.
- Throughput 272,318 dòng/giây trên hai tệp 2016-03 và 2019-01 vẫn chỉ là benchmark mẫu, không ngoại suy cho 129 tháng. Bốn cấu hình trên tệp thật 2019-01 đã hoàn tất: projection 9 cột ghi 100,209,589 byte, thấp hơn đọc đủ 19 cột 10,227,884 byte (9.26%). Bộ lọc tháng và ngày đều có range predicate trong `PushedFilters`, nhưng không giảm thêm byte theo Spark Input Metrics trên tệp này; mỗi ca scan ghi nhận byte đọc ở một executor.
- Demo Docker Compose dùng hai tệp TLC thật 2019-01 và 2019-02, một master và hai worker container trên cùng máy vật lý. Event log ghi 14,745,987 chuyến có pickup zone, tổng hợp 263 zone, 93 task events, 153,031,487 byte shuffle ghi và 76,584,070 byte đọc từ worker khác. Đây là kiểm chứng trao đổi shuffle giữa container, không phải phép đo scale-out nhiều máy; ETL 129 tháng vẫn dùng kết quả Colab local[*].

Full ETL/analytics/forecast thuộc phiên Colab 2026-11-13; ảnh Spark UI thuộc preflight một tháng 2026-11-14. CLI bổ sung chỉ dựng các lớp downstream từ CSV hiện có.

## 9. Bổ sung kiểm chứng ngày 30/11/2026

| Hạng mục | Trạng thái | Bằng chứng / giới hạn |
|---|---|---|
| Manifest metadata 129 tháng | ✅ Hoàn tất | `artifacts/ingestion_manifest.csv`: 129/129 có size và SHA-256; tổng 10,342,525,667 byte. Raw không lưu; `ingested_at_utc` gốc để trống. |
| Rolling Seasonal Naive | ✅ Hoàn tất | MAPE USD/chuyến 4.34% so với baseline cố định 7.28%; MAPE tổng tiền suy ra 9.72% so với 12.42%. Đây là one-step walk-forward, không thay dự báo cố định 36 tháng. |
| Kéo rộng `review_action` trong PBIX | ✅ Tệp đã cập nhật | Thay đổi nằm trong `dashboard/powerbi/NYC_Taxi_Dashboard.pbix`; ảnh Hình 7.10 chưa xuất lại vì Power BI Desktop không có trong app trên máy. |
| Benchmark byte Parquet 4 cấu hình | ✅ Hoàn tất | Trên cùng tệp 2019-01: projection 9 cột giảm 10.227.884 byte (9,26%); lọc tháng/ngày có PushedFilters nhưng không giảm thêm Input Metrics. |
| Spark 1 master + 2 workers, MinIO, shuffle | ✅ Hoàn tất mẫu hai tháng | Event log ghi 93 task events, 153.031.496 byte shuffle ghi, 76.583.442 byte remote read. Hai worker chạy trong container trên một máy; không đo scale-out nhiều máy. |
| Cập nhật DOCX/PDF | ✅ Hoàn tất | DOCX có bảng I/O, bảng shuffle, hình từ event log và TOC đã cập nhật; PDF xuất từ Word, 53 trang đã raster hóa và rà bố cục. |

Docker Desktop disk image đã chuyển sang `D:\DockerDesktopData`; các image và container hiện có được giữ nguyên. Cụm Spark/MinIO đã khởi động lại để chạy benchmark mẫu.

### 9.1. Grafana và cập nhật báo cáo — 30/11/2026

- Grafana/Prometheus chạy trong profile Compose tùy chọn, bind localhost; dashboard quan sát app Spark Docker hai tệp TLC, không phải ETL Colab 129 tháng.
- App `app-20261130031739-0002`: 93 task, 307.963.648 byte input, 153.181.980 byte shuffle read (76.583.442 remote + 76.598.538 local), 153.031.496 byte shuffle write. Hai worker container cùng một host.
- `evidence/grafana/grafana-spark-monitoring.png` chụp khi app hoạt động; `grafana-spark-monitoring-after-run.png` cho thấy driver INACTIVE, master và hai worker UP. Số liệu dashboard khớp event log.
- Báo cáo được bổ sung profile nguồn 129 tháng, thuật toán và chỉ số đánh giá, cấu hình mô hình, khoảng 95%, P95, pseudo-code ETL một lượt, lý do đủ bảy chặng, ưu/nhược điểm và nguồn tham khảo chính thức. Bản cập nhật ngày 30/11 sửa mô tả Top 10 theo đúng mã, làm rõ schema `PULocationID`, phân biệt phiên bản Spark theo từng phép thử và nối lại phần kết luận. PDF hiện hành có 64 trang A4; đã render và kiểm tra toàn bộ trang. ZIP không tạo theo yêu cầu.
