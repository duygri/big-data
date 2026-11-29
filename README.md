# NYC Yellow Taxi Big Data Project

Đồ án xử lý dữ liệu NYC TLC Yellow Taxi theo tháng, giai đoạn `2016-01` đến `2026-09` (129 tháng). Dữ liệu chuyến đi lấy từ nguồn công khai của [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Các bảng và dự báo trong thư mục dự án được tạo từ dữ liệu thật đã xử lý.

## Báo cáo

- [Tải bản DOCX](Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx)
- [Tải bản PDF](Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.pdf)
- [Mã nguồn GitHub](https://github.com/duygri/big-data) (public, đã kiểm tra ngày 29/11/2026).

## Bảy giai đoạn của đồ án

| Giai đoạn | Nội dung thực hiện |
|---|---|
| Sources | NYC TLC Yellow Taxi Trip Records và Taxi Zone Lookup. |
| Ingestion | Notebook Colab tải Parquet theo tháng; lần nạp mới ghi nguồn, kích thước, SHA-256 và thời điểm quan sát. |
| Storage | Raw Parquet chỉ nằm trên SSD tạm Colab rồi bị xóa. Bronze là manifest tham chiếu, không giữ raw; Silver là master; Gold là analytics, model và decision CSV dựng từ artifact đã có. |
| Processing | PySpark chuẩn hóa schema, lọc hai tầng và tổng hợp theo tháng. `local[*]` là xử lý song song trên một máy Colab, không phải cụm phân tán. |
| Analytics | CSV phân tích, backtest 36 tháng và dự báo 36 tháng tương lai. Không tính lại mô hình khi chạy CLI. |
| Presentation | Dashboard HTML tự chứa, có biểu đồ, bộ lọc thời gian và bảng chi tiết; có thể tải xuống để mở offline. |
| Decision/Action | Bảng rà soát đề xuất cho người phụ trách. Hệ thống không tự gửi cảnh báo hay điều khiển taxi. |

## Chạy CLI trên Colab

Mở `Run_Full_Pipeline_Colab.ipynb` trong Google Colab và chạy các ô theo thứ tự. Lần đầu, chọn tệp `nyc_tlc_pipeline_bundle.zip` khi được yêu cầu. Notebook chép bundle lên Drive rồi chạy CLI trong thư mục `MyDrive/NYC_TLC_Full_Pipeline/`.

Lệnh CLI tương đương:

```python
!python /content/drive/MyDrive/NYC_TLC_Full_Pipeline/run_full_pipeline.py --root /content/drive/MyDrive/NYC_TLC_Full_Pipeline
```

CLI chỉ dùng các CSV có sẵn và manifest checkpoint nếu có. Nó không khởi tạo Spark, không tải lại 129 file Parquet và không huấn luyện lại mô hình. Muốn kiểm tra CLI trên máy cá nhân, có thể chạy `python run_full_pipeline.py --root .`; đây là tùy chọn.

## Đầu ra

- `data/bronze/source_manifest.csv`: danh mục 129 tháng; hash và thời điểm của checkpoint cũ được để trống nếu chưa từng ghi.
- `data/silver/monthly_master.csv`: master 129 tháng.
- `data/gold/analytics/`: tip rate thẻ, hoạt động theo giờ và top pickup zone.
- `data/gold/models/`: backtest, metrics và dự báo.
- `data/gold/decision/monthly_review_queue.csv`: 36 tháng kiểm định và 36 tháng dự báo chờ actual.
- `dashboard/index.html`: dashboard offline, tạo từ các CSV nói trên.
- `data/pipeline_run_summary.json`: số dòng, ngưỡng, tháng cần rà soát và đường dẫn đầu ra.
- `evidence/tier_a_audit_2025_11.csv` và `.json`: phân rã bộ lọc từ Parquet TLC tháng 11/2025, kèm SHA-256 và cách đếm.

## Quy tắc rà soát

Ngưỡng P95 được tính từ APE tổng tiền của 24 tháng kiểm định đầu (`2023-10`–`2025-09`) rồi dùng riêng cho 12 tháng cuối (`2025-10`–`2026-09`). Trên artifact hiện có, ngưỡng là khoảng `23,08394%`; các tháng vượt ngưỡng được sinh từ phép tính khi chạy CLI. Đây là tín hiệu để con người kiểm tra actual, dự báo và bối cảnh, không chứng minh nguyên nhân sai số.

36 tháng từ `2026-10` đến `2029-09` là dự báo, chưa có actual nên không phát cảnh báo. Nguồn chỉ có khoảng 95% riêng cho số chuyến và USD/chuyến; không suy ra khoảng tổng tiền bằng cách nhân hai dải.

## Tài liệu trong repo

- [ARCHITECTURE.md](ARCHITECTURE.md): sơ đồ và thiết kế bảy giai đoạn.
- [RULES.md](RULES.md): quy tắc dữ liệu, Spark, dashboard và rà soát.
- [plan.md](plan.md): kế hoạch theo pipeline.
- [TASKS.md](TASKS.md): task và tiêu chí hoàn thành.
- [PROGRESS.md](PROGRESS.md): kết quả kiểm định và quyết định kỹ thuật.
- [REVIEW.md](REVIEW.md): đối chiếu đồ án và giới hạn.
- [COLAB_RUN.md](COLAB_RUN.md): cách chạy CLI trong Colab.
- [Đặc tả pipeline](docs/superpowers/specs/full-pipeline-nyc-tlc.md): yêu cầu và tiêu chí nghiệm thu.

## Nguồn và giới hạn

- Master, phân tích, backtest, forecast, biểu đồ và bằng chứng Spark hiện có nằm trong `artifacts/` và `evidence/`.
- Raw Parquet không được đóng gói. Bronze chỉ là manifest tham chiếu, không phải raw landing zone. Với 129 tháng lịch sử, hash/thời điểm chưa từng lưu được để trống, không dựng lại. Riêng 11/2025 được tải lại để audit; SHA-256 và số đếm được lưu trong `evidence/tier_a_audit_2025_11.json`.
- Dữ liệu tiền là USD danh nghĩa. Quy trình xử lý theo lô tháng; đồ án không dùng Kafka/streaming.
- Top 10 hiện cộng zone counts từ `2016-07` đến `2026-09` do cutoff trong bước tổng hợp; tệp TLC `2016-01` đã kiểm chứng có `PULocationID`, nhưng Task 3.4 backfill sáu tháng đầu còn mở. Không coi biểu đồ hiện tại là đủ 2016–2026.
