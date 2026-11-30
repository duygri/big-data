# KẾ HOẠCH ĐỒ ÁN NYC YELLOW TAXI

> Quy trình trình bày theo bảy giai đoạn: Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action. Tài liệu chi tiết: [ARCHITECTURE.md](ARCHITECTURE.md), [RULES.md](RULES.md), [TASKS.md](TASKS.md), [COLAB_RUN.md](COLAB_RUN.md), [DECISION_API.md](DECISION_API.md).

## 1. Đề tài và phạm vi

- **Bài toán:** phân tích dữ liệu NYC TLC Yellow Taxi từ `2016-01` đến `2026-09` (129 tháng), đánh giá backtest 36 tháng và lập dự báo 36 tháng tiếp theo.
- **Nguồn:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) và Taxi Zone Lookup.
- **Môi trường:** Colab, PySpark `local[*]`, Google Drive, Python/Pandas, Statsmodels và Prophet.
- **Giới hạn triển khai:** `local[*]` chạy song song trên một máy; lần chạy này không phải xử lý phân tán đa node. Mô hình chuỗi tháng chạy trên 129 điểm tổng hợp, không phải hàng trăm triệu dòng.

## 2. Luồng từ nguồn đến đầu ra

```mermaid
flowchart LR
    A["Sources: TLC Parquet + Zone Lookup"] --> B["Ingestion: tải theo tháng + source manifest"]
    B --> C["Storage: raw tạm; manifest, checkpoint, master"]
    C --> D["Processing: Spark local[*], schema, filter A/B, aggregate"]
    D --> E["Analytics: thống kê, backtest, forecast"]
    E --> F["Presentation: dashboard HTML offline"]
    E --> G["Decision/Action: P95 review queue + FastAPI"]
    F --> G
    G -->|dispatch rõ ràng, bật kênh, có API key| N["Webhook / Email / Telegram"]
    G --> H["Người phụ trách kiểm tra và quyết định"]
```

### Giai đoạn 1 — Sources

Dùng đúng dữ liệu Yellow Taxi công khai của NYC TLC và bảng lookup vùng đón khách. Phạm vi dữ liệu, định dạng Parquet và giới hạn về đại diện taxi truyền thống được ghi trong báo cáo.

### Giai đoạn 2 — Ingestion

Notebook Colab tải từng tháng và ghi metadata quan sát được. Ngày 30/11/2026, nhóm stream lại URL của đủ 129 tháng để ghi dung lượng, SHA-256, Last-Modified và thời điểm kiểm tra. Các giá trị này mô tả nguồn lúc kiểm tra, không khôi phục hash hoặc thời điểm của lần ETL ban đầu; `ingested_at_utc` vẫn để trống.

### Giai đoạn 3 — Storage

- Raw Parquet được xử lý trên SSD tạm Colab rồi xóa; không đóng gói raw vào repo.
- Checkpoint JSON theo tháng và `df_master` được lưu trên Drive.
- Bronze là manifest tham chiếu, không chứa raw. Silver là master tháng; Gold chứa analytics, model và decision CSV được dựng từ artifact hiện có.

### Giai đoạn 4 — Processing

Spark chạy trên `local[*]` một máy. Pipeline chuẩn hóa chín cột, lọc khoảng thời gian tháng, tạo hai nhánh: Tầng A giữ tập chuyến cho dự báo; Tầng B lọc sâu cho phân tích hành vi. Dataset được cache và unpersist; Spark 4 mặc định dùng `MEMORY_AND_DISK_DESER`. `checkpoint_YYYY_MM.json` là checkpoint ứng dụng, khác cơ chế checkpoint của Spark.

### Giai đoạn 5 — Analytics

Phân tích số chuyến, doanh thu/chuyến, giờ hoạt động, tip thẻ và Top 10 pickup zone; so sánh mô hình trên train `2016-01`–`2023-09` và test `2023-10`–`2026-09`. Zone counts hiện được cộng từ checkpoint bắt đầu `2016-07`; Task 3.4 theo dõi việc backfill sáu tháng đầu. Mô hình được chọn theo MAPE tốt nhất cho từng chuỗi; Baseline được giữ nếu đó là kết quả tốt nhất.

### Giai đoạn 6 — Presentation

Tạo biểu đồ từ artifact CSV thật và dashboard HTML tự chứa có thể mở offline. Báo cáo DOCX/PDF và ảnh Spark UI là minh chứng trình bày; tên tệp hiện hành ghi trong [README.md](README.md).

### Giai đoạn 7 — Decision/Action

Tính P95 APE doanh thu trên 24 tháng đầu của kỳ kiểm định rồi rà 12 tháng cuối. Xuất hàng đợi gồm tháng, actual, forecast, ngưỡng, trạng thái và đề xuất kiểm tra. FastAPI local cho phép đọc queue, xem trước cảnh báo và dispatch qua Webhook, Email SMTP hoặc Telegram khi được bật rõ ràng và xác thực bằng API key. 36 tháng dự báo tương lai chưa có actual nên chỉ ở trạng thái chờ. Người phụ trách quyết định bước tiếp theo; hệ thống không tác động hoạt động taxi.

## 3. Rào chắn kỹ thuật

1. **Dữ liệu:** các số liệu trong báo cáo phải truy về tệp TLC, master, CSV hoặc ảnh minh chứng trong repo.
2. **Lọc:** Tầng A dùng cho số chuyến và doanh thu; Tầng B bổ sung `passenger_count > 0`, `1 <= trip_duration_min <= 180` và `speed_mph < 65`.
3. **Zone:** mã hiện tại cộng checkpoint bằng Python `Counter`, tạo DataFrame cỡ khoảng 265 zone, broadcast-join lookup rồi mới sắp xếp và lấy 10 dòng. Spark `groupBy` theo tháng tạo counts checkpoint và có thể shuffle; bước cộng checkpoint nhiều tháng dùng Python `Counter`, không phải Spark `groupBy`.
4. **Cache:** giải phóng bằng `unpersist()` khi hoàn thành các lượt tổng hợp.
5. **Đánh giá:** cấm tinh chỉnh theo tập test; `revenue_per_trip` có thể chọn Seasonal Naive với MAPE bằng baseline.
6. **Phí tắc nghẽn:** offset cộng tính trong luồng forecast không chứng minh tác động nhân quả; với Seasonal Naive, offset hằng bị triệt tiêu giữa bước trừ và cộng lại.
7. **CLI:** Colab runner dựng storage layers, decision queue và dashboard từ CSV đã có; không tải raw, không chạy Spark và không huấn luyện lại.

## 4. Lộ trình thực hiện

| Giai đoạn pipeline | Nhóm task | Đầu ra/tiêu chí |
|---|---|---|
| Sources | 1.1, 1.3 | TLC Yellow Taxi, lookup và công bố phạm vi |
| Ingestion | 1.3, 1.5 | Tải theo tháng, manifest và metadata quan sát được |
| Storage | 1.6, 2.6 | Checkpoint/master, Bronze manifest-only, Silver/Gold CSV |
| Processing | 2.1–2.5 | Schema, lọc hai tầng, 129 tháng và kiểm định |
| Analytics | 3.1–3.4, 4.1–5.1 | Zone, giờ/tip/doanh thu, backtest và forecast; 3.4 còn mở |
| Presentation | 5.2–5.3, 6.1–6.3 | Biểu đồ, minh chứng, báo cáo và dashboard offline |
| Decision/Action | 7.1–7.2 | P95 queue, FastAPI preview và dispatch tùy chọn; người phụ trách quyết định |

Tiến độ và quyết định kỹ thuật: [PROGRESS.md](PROGRESS.md). Checklist task có DoD: [TASKS.md](TASKS.md). Quy tắc bảo toàn dữ liệu/mô hình: [RULES.md](RULES.md).
