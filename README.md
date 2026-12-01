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
| Presentation | Dashboard HTML offline và Power BI Desktop (`dashboard/powerbi/NYC_Taxi_Dashboard.pbix`); Hình 7.7–7.10 trong báo cáo. Chưa triển khai Power BI Service. Grafana/Prometheus là giám sát kỹ thuật tùy chọn cho demo Spark Docker, không thay dashboard phân tích. |
| Decision/Action | Hàng đợi P95 được xem qua FastAPI trên loopback. Webhook đã được thử; Gmail API gửi riêng một thư kiểm tra. Thử nghiệm Gmail không gọi adapter SMTP của dự án; adapter SMTP và Telegram chưa được thử. Kênh dispatch vẫn mặc định tắt. |

## Chạy CLI trên Colab

Mở `Run_Full_Pipeline_Colab.ipynb` trong Google Colab và chạy các ô theo thứ tự. Nếu chưa có bundle, tạo khi cần bằng `python build_colab_bundle.py`, rồi chọn `nyc_tlc_pipeline_bundle.zip` khi notebook yêu cầu tải tệp lên. Notebook chép bundle lên Drive rồi chạy CLI trong thư mục `MyDrive/NYC_TLC_Full_Pipeline/`.

Lệnh CLI tương đương:

```python
!python /content/drive/MyDrive/NYC_TLC_Full_Pipeline/run_full_pipeline.py --root /content/drive/MyDrive/NYC_TLC_Full_Pipeline
```

CLI chỉ dùng các CSV có sẵn và manifest checkpoint nếu có. Nó không khởi tạo Spark, không tải lại 129 file Parquet và không huấn luyện lại mô hình. Muốn kiểm tra CLI trên máy cá nhân, có thể chạy `python run_full_pipeline.py --root .`; đây là tùy chọn.

## Đầu ra

- `data/bronze/source_manifest.csv`: danh mục 129 tháng; SHA-256, dung lượng, Last-Modified và thời điểm thu thập metadata được stream lại từ URL TLC ngày 30/11/2026. `ingested_at_utc` để trống vì không có log nạp gốc.
- `data/silver/monthly_master.csv`: master 129 tháng.
- `data/gold/analytics/`: tip rate thẻ, hoạt động theo giờ và top pickup zone.
- `data/gold/models/`: backtest, metrics và dự báo.
- `data/gold/decision/monthly_review_queue.csv`: 36 tháng kiểm định và 36 tháng dự báo chờ actual.
- `dashboard/index.html`: dashboard offline, tạo từ các CSV nói trên.
- dashboard/powerbi/NYC_Taxi_Dashboard.pbix: báo cáo Power BI Desktop minh họa ở Hình 7.7–7.10; chưa triển khai Power BI Service.
- `data/pipeline_run_summary.json`: số dòng, ngưỡng, tháng cần rà soát và đường dẫn đầu ra.
- `artifacts/ingestion_manifest.csv`: manifest nguồn đầy đủ metadata quan sát cho 129 URL; raw Parquet không được giữ.
- `artifacts/rolling-seasonal-naive-metrics.csv` và `rolling-seasonal-naive-comparison.csv`: đối chiếu baseline cố định với dự báo cuốn chiếu một bước; không thay dự báo open-loop 36 tháng.
- `artifacts/revenue_per_trip_scenario_0_2_4pct.csv`: kịch bản mức tăng danh nghĩa 0%, 2%, 4% áp lên dự báo USD/chuyến, không phải chuỗi CPI hay dự báo mới.
- `evidence/tier_a_distance_200_sensitivity.csv` và `.json`: kiểm tra thật trên ba tháng mẫu; không đổi quy tắc Tầng A.
- `evidence/spark_io/io-byte-results.csv` và `.json`: Spark Input Metrics của bốn cấu hình Parquet trên tệp 2019-01; pushdown tháng/ngày không giảm thêm byte trên mẫu này.
- `evidence/spark_cluster/two_worker_shuffle_metrics.json`, `two_worker_shuffle_stage_metrics.csv`, event log và `spark-two-worker-metrics.png`: kết quả shuffle giữa hai worker container từ job dùng hai tệp TLC thật. Hai worker cùng chạy trên một máy vật lý; đây không phải thử nghiệm scale-out nhiều máy.
- `evidence/tier_a_audit_2025_11.csv` và `.json`: phân rã bộ lọc từ Parquet TLC tháng 11/2025, kèm SHA-256 và cách đếm.
- `evidence/gmail_api_test_2026_11_30.json`: tóm tắt đã ẩn địa chỉ của thư thử qua Gmail API; không kiểm tra adapter SMTP của dự án.
- Colab, 01/12/2026: ô 42 xác minh 129 checkpoint đã lưu. Bản tóm tắt và chỉ mục ở `MyDrive/checkpoints_taxi/artifacts/runtime_summary_checkpoint_verification_2026-12-01.txt` và `checkpoint_index_verification_2026-12-01.csv`; không chạy lại ETL.

Benchmark I/O trên tệp 2019-01 đã hoàn tất bốn cấu hình. Chọn 9 cột giảm 9,26% Spark Input Metrics so với đọc đủ 19 cột; lọc tháng/ngày có `PushedFilters` nhưng không giảm thêm byte trong mẫu này. Demo hai worker ghi nhận 76.583.442 byte remote shuffle read trong app `app-20261130031739-0002`. Các phép thử bổ sung không thay thế lần ETL Colab 129 tháng.

## Quy tắc rà soát

Ngưỡng P95 được tính từ APE tổng tiền của 24 tháng kiểm định đầu (`2023-10`–`2025-09`) rồi dùng riêng cho 12 tháng cuối (`2025-10`–`2026-09`). Trên artifact hiện có, ngưỡng là khoảng `23,08394%`; các tháng vượt ngưỡng được sinh từ phép tính khi chạy CLI. Đây là tín hiệu để con người kiểm tra actual, dự báo và bối cảnh, không chứng minh nguyên nhân sai số.

36 tháng từ `2026-10` đến `2029-09` là dự báo, chưa có actual nên không phát cảnh báo. Nguồn chỉ có khoảng 95% riêng cho số chuyến và USD/chuyến; không suy ra khoảng tổng tiền bằng cách nhân hai dải.

## Grafana và Prometheus

Compose có profile `monitoring` tùy chọn, hiển thị Spark master, hai worker và driver trên Grafana tại `http://127.0.0.1:3000`; Prometheus thu metrics cục bộ. Minh chứng thật tại [`evidence/grafana/`](evidence/grafana/): 93 task, 307.963.648 byte input, 153.181.980 byte shuffle read và 153.031.496 byte shuffle write, khớp event log. Phép thử dùng hai tệp TLC trong MinIO trên một máy vật lý; đây không phải giám sát ETL 129 tháng trên Colab. Cách chạy và giới hạn: [`evidence/grafana/README.md`](evidence/grafana/README.md).

## API Decision/Action

`pipeline/decision_api.py` cung cấp health check, danh sách rà soát, preview không gửi và dispatch có kiểm soát. Dịch vụ chỉ bind `127.0.0.1`; kênh ngoài mặc định tắt. Xem [DECISION_API.md](DECISION_API.md) để chạy trong Colab hoặc local. Queue thật hiện có ba tháng holdout cần rà soát: `2025-10`, `2025-11`, `2025-12`; forecast chưa có actual không được dispatch.

## Tài liệu trong repo

- [ARCHITECTURE.md](ARCHITECTURE.md): sơ đồ và thiết kế bảy giai đoạn.
- [RULES.md](RULES.md): quy tắc dữ liệu, Spark, dashboard và rà soát.
- [plan.md](plan.md): kế hoạch theo pipeline.
- [TASKS.md](TASKS.md): task và tiêu chí hoàn thành.
- [PROGRESS.md](PROGRESS.md): kết quả kiểm định và quyết định kỹ thuật.
- [REVIEW.md](REVIEW.md): đối chiếu đồ án và giới hạn.
- [COLAB_RUN.md](COLAB_RUN.md): cách chạy CLI trong Colab.
- [DECISION_API.md](DECISION_API.md): cách xem queue, preview và cấu hình kênh gửi tùy chọn.
- [Đặc tả pipeline](docs/superpowers/specs/full-pipeline-nyc-tlc.md): yêu cầu và tiêu chí nghiệm thu.
- [Đặc tả Decision/Action](docs/superpowers/specs/decision-action-fastapi-notifications.md): FastAPI và adapter thông báo.

## Nguồn và giới hạn

- Master, phân tích, backtest, forecast, biểu đồ và bằng chứng Spark hiện có nằm trong `artifacts/` và `evidence/`.
- Raw Parquet không được đóng gói. Bronze chỉ là manifest tham chiếu, không phải raw landing zone. SHA-256 và dung lượng 129 URL được quan sát lại qua stream ngày 30/11/2026; các giá trị này mô tả nguồn tại thời điểm kiểm tra, không xác nhận raw cũ của lần ETL. `ingested_at_utc` vẫn để trống. Riêng 11/2025 được tải lại để audit; SHA-256 và số đếm nằm trong `evidence/tier_a_audit_2025_11.json`.
- Dữ liệu tiền là USD danh nghĩa. Quy trình xử lý theo lô tháng; đồ án không dùng Kafka/streaming.
- Top 10 pickup zone hiện dùng phạm vi `07/2016–09/2026`. Sáu tháng đầu 2016 có 69.375.993 dòng vật lý, chiếm 10,07% trong tổng 689.093.408 dòng, nhưng chưa được backfill vào bảng xếp hạng. Tệp TLC `2016-01` đã kiểm chứng có `PULocationID`; cần tổng hợp lại sáu tháng này trước khi mở rộng phạm vi Top 10.
