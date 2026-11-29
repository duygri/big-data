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
