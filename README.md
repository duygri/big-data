# NYC Yellow Taxi Big Data Project

Đồ án xử lý và phân tích dữ liệu NYC TLC Yellow Taxi theo tháng, trong phạm vi 2016-01 đến 2026-09 (129 tháng).

## Nội dung

- Thu thập dữ liệu chuyến taxi từ NYC TLC và bảng `taxi_zone_lookup.csv`.
- ETL bằng PySpark: đọc Parquet theo tháng, chuẩn hóa trường, lọc dữ liệu hai tầng, tổng hợp và checkpoint.
- Phân tích số chuyến, doanh thu danh nghĩa/chuyến, tip rate, phân bố theo giờ và pickup zone.
- Backtest và dự báo 36 tháng (`2026-10` đến `2029-09`) với khoảng tin cậy cho số chuyến và doanh thu/chuyến.

## Bắt đầu

Mở `DoAn_BigData_Taxi_NYC.ipynb` trong Google Colab và chạy theo thứ tự từ trên xuống. Notebook dùng Google Drive cho checkpoint và cần các secrets Colab được mô tả trong notebook. Dữ liệu Parquet và checkpoint dung lượng lớn không nằm trong repository; xem `ARCHITECTURE.md` và `plan.md` để biết đường dẫn và quy trình.

## Kết quả và minh chứng

- Báo cáo: `DoAn_NhomXX_Processing_Analytics.docx` và `.pdf`.
- Weights & Biases: theo dõi backtest bằng dự đoán so với thực tế từng tháng, bảng MAPE/RMSE và bảng dự báo 36 tháng; đây là experiment tracking, không phải training loss/epoch. Ảnh và run URL/ID/ngày chạy trong báo cáo hiện là placeholders.
- MAPE tham chiếu cần khớp: 7.47644% (`n_trips`, Prophet) và 7.27711% (`revenue_per_trip`, Seasonal Naive).
- Các biểu đồ, bảng CSV, sơ đồ luồng và physical plan: thư mục `artifacts/`.
- Runtime summary và bốn ảnh Spark UI: thư mục `evidence/`.
- `PROGRESS.md`, `TASKS.md` và `REVIEW.md` ghi trạng thái, số liệu và giới hạn thực nghiệm.

## Giới hạn thực nghiệm

Spark chạy `local[*]` trên một node Colab, không phải cụm phân tán. Runtime summary ngày 2026-11-13 ghi kết quả toàn kỳ; ảnh Spark UI và log ngày 2026-11-14 minh chứng phiên preflight một tháng cùng các truy vấn kiểm tra. Notebook trong repository là mã nguồn, không có output đã lưu. `revenue_per_trip` dùng Seasonal Naive theo ADR-08; khoảng tin cậy của dự báo `n_trips` mở rộng đáng kể tới năm 2029. W&B chỉ bổ sung cho phần mô hình hóa; không thay thế minh chứng Spark/ETL.
