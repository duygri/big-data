# Chạy CLI trên Google Colab

1. Tạo bundle bằng lệnh `python build_colab_bundle.py` trong thư mục dự án.
2. Mở `Run_Full_Pipeline_Colab.ipynb` bằng Google Colab và chạy các ô theo thứ tự.
3. Lần đầu, chọn `nyc_tlc_pipeline_bundle.zip` khi Colab yêu cầu tải tệp lên. Bundle được chép vào Google Drive để dùng lại.
4. Kết quả xuất hiện trong `MyDrive/NYC_TLC_Full_Pipeline/`.

CLI chỉ đọc các CSV trong bundle và manifest checkpoint nếu có trên Drive. Nó không tải lại raw Parquet, không khởi tạo Spark và không chạy lại mô hình. Dashboard HTML được lưu ở `dashboard/index.html`; có thể tải xuống rồi mở offline.

Lệnh CLI tương đương trong Colab:

```python
!python /content/drive/MyDrive/NYC_TLC_Full_Pipeline/run_full_pipeline.py --root /content/drive/MyDrive/NYC_TLC_Full_Pipeline
```

## Preview Decision/Action qua FastAPI

Sau khi CLI tạo `data/gold/decision/monthly_review_queue.csv`, có thể chạy API trong cùng runtime Colab để xem queue và dựng preview từ số liệu thật. Cài dependency riêng bằng `%pip install -r requirements-decision-api.txt`, sau đó chạy các cell tại [DECISION_API.md](DECISION_API.md). API chỉ bind `127.0.0.1`; không cần tunnel. Notification dispatch mặc định tắt.

## Grafana/Prometheus cho demo Spark

Grafana chạy qua Docker Compose trên máy cục bộ, không chạy bên trong Colab và không giám sát ETL 129 tháng. Dashboard theo dõi riêng app Spark demo với hai tệp TLC thật; xem [phạm vi, lệnh chạy và minh chứng](evidence/grafana/README.md).
