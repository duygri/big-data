# Giám sát Spark bằng Grafana và Prometheus

## Mục tiêu

Bổ sung dashboard Grafana để theo dõi metrics thật của thử nghiệm Spark Docker hai worker. Grafana chạy local như một phần tùy chọn của stack; dashboard HTML offline và Power BI Desktop vẫn giữ nguyên vai trò.

## Hiện trạng đã xác nhận

- `docker/spark-cluster/compose.yaml` có Spark 3.5.7 standalone gồm một master và hai worker container trên cùng một máy vật lý.
- `evidence/spark_cluster/run_shuffle_demo.py` chạy ứng dụng shuffle trên tệp Yellow Taxi thật, ghi event log và giữ SparkContext hoạt động thêm 120 giây để có thời gian quan sát.
- Event log của lần chạy trước ghi nhận tác vụ trên hai worker và shuffle giữa chúng. Đây là thử nghiệm một máy, không phải cụm nhiều máy vật lý.
- ETL đầy đủ 129 tháng đã chạy trước đó trên Colab `local[*]`. Grafana trong đặc tả này không giám sát trực tiếp lần chạy đó.
- Báo cáo hiện có Power BI Desktop và dashboard HTML offline. Hai dashboard này không bị thay thế.

## Thiết kế

### Luồng metrics

Thêm Prometheus và Grafana dưới profile `monitoring` trong stack Docker hiện tại. Prometheus lấy metrics qua mạng nội bộ Compose; Grafana truy vấn Prometheus bằng data source Prometheus có sẵn. Port giao diện chỉ bind vào `127.0.0.1` trên máy host.

Ứng dụng Spark bật `spark.ui.prometheus.enabled=true` để công bố executor metrics tại endpoint Prometheus của Spark UI. Master và hai worker công bố metrics qua Spark Prometheus servlet nếu endpoint được xác nhận hoạt động với Spark 3.5.7. Tài liệu Spark đánh dấu servlet tổng quát này là experimental, vì vậy dashboard và báo cáo phải nêu rõ giới hạn đó.

Prometheus scrape mỗi năm giây trong lúc demo. Dữ liệu scrape được giữ bằng volume cục bộ trong bảy ngày để có thể mở Grafana sau khi ứng dụng kết thúc. Không gửi metrics lên Grafana Cloud hoặc hệ thống bên ngoài.

### Nội dung dashboard

Dashboard tập trung vào giám sát thử nghiệm Spark, không lặp lại phân tích nghiệp vụ đã có trong Power BI:

- Trạng thái scrape của Spark master, worker 1, worker 2 và driver khi ứng dụng còn chạy.
- Executor/task: số task hoàn tất, đang chạy, lỗi và số executor quan sát được.
- Dữ liệu vào và shuffle read/write theo executor khi endpoint cung cấp các trường này.
- Bộ nhớ executor nếu metric có trong bản Spark 3.5.7 đang chạy.
- ID ứng dụng, thời điểm scrape và khoảng thời gian dữ liệu Prometheus đang hiển thị.

Chỉ tạo panel từ metric Prometheus đã quan sát được. Nếu một endpoint không cung cấp metric cần thiết, panel phải báo thiếu dữ liệu hoặc bị lược bỏ, không dùng số giả hay giá trị kỳ vọng làm dữ liệu.

### Cấu hình và bảo mật

- Provision data source và dashboard bằng tệp YAML/JSON được quản lý trong Git.
- Grafana yêu cầu mật khẩu lấy từ biến môi trường trong `.env`; không commit mật khẩu.
- Chỉ mở Grafana trên `127.0.0.1:3000`. Prometheus chỉ cần truy cập nội bộ Compose; nếu mở giao diện chẩn đoán thì chỉ bind `127.0.0.1:9090`.
- Không thêm dispatch, email, Telegram, webhook hoặc hành động tự động vào Grafana.
- Profile monitoring là tùy chọn, không tự chạy khi người dùng chỉ khởi động các dịch vụ Spark hiện có.

### Demo và minh chứng

Chạy lại job mẫu trên hai tệp TLC thật đã có trong MinIO, bật metrics và giữ driver chạy đủ lâu cho Prometheus scrape. Xác nhận target và dashboard bằng dữ liệu của application ID mới. Lưu cấu hình scrape, kết quả xác minh target, metrics đã thu và ảnh chụp dashboard trong `evidence/grafana/`.

Nếu cập nhật báo cáo, mô tả Grafana là công cụ giám sát bổ sung cho thử nghiệm Docker hai worker trên một máy. Không gọi đây là giám sát live cho ETL 129 tháng trên Colab, không khẳng định scale-out nhiều máy, và không gọi metrics sau khi ứng dụng dừng là số liệu realtime.

## Ngoài phạm vi

- Thay thế Power BI Desktop hoặc dashboard HTML offline.
- Theo dõi live lần chạy lịch sử 129 tháng trên Colab.
- Kafka, streaming, triển khai cloud/public, alert dispatch hoặc tự động tác động nghiệp vụ.
- Chạy lại toàn bộ ETL hoặc huấn luyện lại mô hình.

## Tiêu chí chấp nhận

1. Profile monitoring có thể bật riêng và không làm các lệnh hiện có khởi động Grafana/Prometheus ngoài ý muốn.
2. Grafana và Prometheus chỉ lắng nghe trên loopback hoặc mạng nội bộ Compose; mật khẩu không xuất hiện trong Git hay log.
3. Prometheus xác nhận được Spark master và cả hai worker; endpoint driver được scrape khi job mẫu đang chạy.
4. Dashboard hiển thị các metrics thật đã thu từ application ID mới, phân biệt executor và đơn vị đo; panel không có metric thì báo thiếu dữ liệu hoặc không xuất hiện.
5. Metrics và ảnh minh chứng lưu được trong repository mà không chứa dữ liệu chuyến đi cấp cá nhân hoặc thông tin xác thực.
6. README và báo cáo nêu rõ đây là demo Spark Docker trên một máy; không gán kết quả đó cho ETL Colab 129 tháng.
7. Power BI Desktop và dashboard HTML tiếp tục hoạt động như trước.
