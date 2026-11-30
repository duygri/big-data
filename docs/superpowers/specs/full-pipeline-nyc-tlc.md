# Mở rộng đồ án NYC TLC thành pipeline đầu cuối

> Phần Decision/Action ban đầu được mở rộng theo [đặc tả API và thông báo](decision-action-fastapi-notifications.md) cập nhật ngày 2026-11-30.

## Mục tiêu

Mở rộng đồ án hiện có để mô tả và chạy được luồng Sources → Ingestion → Storage → Processing → Analytics → Presentation → Decision/Action. Giữ dữ liệu NYC TLC thật, xử lý theo lô và các kết quả Spark/backtest đã có. Không chạy lại ETL 129 tháng chỉ để tạo dashboard.

## Hiện trạng đã xác nhận

- Notebook DoAn_BigData_Taxi_NYC.ipynb tải Parquet tháng từ NYC TLC, chuẩn hóa schema, chạy Spark và ghi checkpoint theo tháng lên Google Drive.
- Phạm vi xử lý có 129 tháng, 01/2016–09/2026. Master chứa số dòng vật lý của từng tệp và số chuyến Tầng A.
- Thư mục artifacts có master 129 tháng, phân tích CSV, backtest theo tháng 10/2023–09/2026, metrics và dự báo 36 tháng 10/2026–09/2029.
- Tệp Parquet gốc được xử lý trong vùng tạm Colab và xóa sau đó. Hash và thời điểm nạp của lần chạy cũ không được lưu, vì vậy không được dựng lại các giá trị này như thể đã đo.
- Phần trình bày hiện gồm DOCX/PDF, PNG tĩnh và dashboard HTML offline.
- Luật P95 đã tạo review queue; FastAPI cung cấp endpoint đọc, preview và dispatch tùy chọn theo đặc tả bổ sung.

## Thiết kế

### Sources và Ingestion

Giữ nguồn NYC TLC và tải theo lô tháng bằng notebook hiện tại. Bổ sung manifest tháng gồm URI nguồn chính thức, tháng, số dòng Parquet lấy từ footer/checkpoint hoặc master, tình trạng xử lý, kích thước/thời gian tải nếu log thật có, trạng thái lưu raw và thời điểm/hash nếu được ghi trong lần chạy mới.

Với 129 tháng lịch sử, phân biệt thời điểm ETL gốc với metadata nguồn quan sát lại. Raw của lần ETL không còn và `ingested_at_utc` gốc không được ghi. Nếu nhóm stream lại URL hiện tại để thu thập SHA-256, dung lượng hoặc Last-Modified, phải lưu `metadata_collected_at_utc` và không tuyên bố các giá trị đó đại diện chắc chắn cho raw lịch sử. Không giả lập thời gian tải.

### Storage

Giữ checkpoint JSON và master trên Google Drive như nơi lưu kết quả Spark. Tạo các lớp dữ liệu có cấu trúc trong thư mục dự án trên Drive để CLI chạy trong Colab và dashboard đọc; có thể sao chép thư mục đầu ra về máy cá nhân nếu cần:

- data/bronze/source_manifest.csv: danh mục nguồn và trạng thái raw.
- data/silver/monthly_master.csv: master tháng do Spark tạo.
- data/gold/analytics/: các CSV phân tích.
- data/gold/models/: backtest, metrics và forecast.
- data/gold/decision/: hàng đợi rà soát do quy tắc tạo.

Bronze là manifest tham chiếu, không phải bản sao raw Parquet. README phải nói rõ raw vẫn ở NYC TLC và không được giữ trong thư mục đầu ra.

### Processing và Analytics

Không thay logic Spark hai tầng, master, backtest hoặc mô hình. CLI Python kiểm tra schema, thứ tự 129 tháng và liên kết actual của backtest với master; sau đó đóng gói các CSV hiện có thành lớp silver/gold. Chạy CLI từ Colab sau khi mount Drive, truyền thư mục dự án trên Drive qua `--root`; chạy local là tùy chọn. Runner, thư mục `pipeline/` và các artifact CSV đầu vào phải có trong thư mục dự án trên Drive để Colab truy cập được. Không tính lại mô hình nếu không được yêu cầu.

### Presentation

Tạo dashboard HTML tự chứa bằng dữ liệu CSV thật, lưu trong thư mục dự án trên Drive. Có thể tải tệp HTML xuống rồi mở offline, không cần tài khoản, dịch vụ đám mây hay thư viện JavaScript từ CDN:

- KPI quy mô và phạm vi dữ liệu.
- Lịch sử số chuyến và tiền danh nghĩa/chuyến.
- Thực tế so với dự báo trong kỳ kiểm định.
- Dự báo 36 tháng kèm dải 95% cho từng chuỗi.
- Biểu đồ giờ, Top pickup zone và tip thẻ.
- Bộ lọc thời gian và bảng chi tiết có thể tra cứu.

Dashboard hiển thị nguồn, kỳ dữ liệu và hạn chế sử dụng ngay trên trang.

### Decision/Action

Giữ hàng đợi rà soát cho người phụ trách. Ngưỡng được tính bằng P95 của APE tổng tiền tháng từ 24 tháng kiểm định đầu (10/2023–09/2025), dùng để rà 12 tháng cuối (10/2025–09/2026). Bộ dữ liệu hiện cho ngưỡng khoảng 23,08%; ba tháng trong phần rà soát vượt ngưỡng. FastAPI cung cấp queue, preview và dispatch qua Webhook, Email SMTP hoặc Telegram khi kênh được bật và request có API key. Không gửi theo lịch hoặc tự động thay đổi hoạt động taxi. Mỗi thông báo yêu cầu người phụ trách kiểm tra actual, dự báo và bối cảnh trước khi quyết định. Không gán nguyên nhân nếu dữ liệu chưa chứng minh.

Với 36 tháng tương lai, chưa có actual để phát cảnh báo. Dashboard chỉ ghi hành động chờ: khi TLC công bố actual của tháng, so sánh APE tổng tiền với ngưỡng hiệu chỉnh và đưa tháng vượt ngưỡng cho người phụ trách xem xét. Không suy ra khoảng tin cậy tổng tiền bằng cách nhân hai khoảng riêng.

## Giao diện module

- pipeline/manifest.py: dựng và xuất manifest từ master/checkpoint, giữ trạng thái thiếu metadata lịch sử.
- pipeline/storage.py: xác thực và tạo silver/gold từ artifact hiện có.
- pipeline/decisions.py: hiệu chỉnh ngưỡng từ 24 tháng, rà 12 tháng sau và sinh khuyến nghị cho forecast horizon.
- pipeline/dashboard.py: đóng gói dữ liệu kiểm chứng được vào trang HTML tương tác offline.
- run_full_pipeline.py: một lệnh điều phối chạy được từ Colab hoặc local, nhận đường dẫn gốc dự án và trả lỗi nếu thiếu tệp/không khớp actual. Trong Colab, notebook mount Drive rồi gọi CLI bằng `!python` với `--root` trỏ tới thư mục dự án trên Drive.

Giao diện điều phối: build_pipeline(project_root) -> PipelineRunSummary. Chạy lại chỉ thay các tệp generated dưới data/ và dashboard/; không sửa dữ liệu nguồn, checkpoint Drive hoặc artifact gốc.

## Tài liệu giao nộp

- Cập nhật README với yêu cầu môi trường, lệnh dựng dashboard và vị trí đầu ra.
- Cập nhật sơ đồ pipeline và báo cáo để trình bày đủ bảy giai đoạn, phân biệt rõ chặng đã có với phần mới.
- Ghi minh chứng chạy CLI trong Colab và nguồn dữ liệu cạnh từng đầu ra; local có thể dùng để kiểm tra tùy chọn.

## Tiêu chí chấp nhận

1. Một lệnh CLI chạy trong Colab trên thư mục Drive dựng manifest, các lớp silver/gold, bảng khuyến nghị và dashboard từ artifact hiện có; local là tùy chọn.
2. Manifest có 129 tháng liên tiếp; hash/dung lượng được ghi khi đã quan sát từ URL thật và kèm thời điểm thu thập. `ingested_at_utc` lịch sử chưa từng được ghi phải để trống.
3. Dashboard hoạt động offline và mọi số trong chart/table truy ngược được về CSV.
4. APE actual của 36 tháng backtest khớp master; ngưỡng 24 tháng không dùng 12 tháng rà soát.
5. Ba tháng vượt ngưỡng được ghi từ dữ liệu chạy, không hard-code tên tháng hoặc kết quả.
6. Tương lai được ghi là dự báo, chưa có actual; khuyến nghị yêu cầu con người rà soát.
7. Sau khi runner, package và artifact đầu vào có trong thư mục dự án Drive, CLI chạy trong Colab và không chạy lại Spark hoặc tải raw Parquet. Báo cáo phân biệt xử lý Spark theo lô với bước dựng manifest, decision và dashboard chạy bằng CLI trong Colab.

## Ngoài phạm vi

- Chuyển Spark sang cluster hoặc thêm Kafka/streaming.
- Tải lại toàn bộ raw Parquet hoặc chạy lại 129 tháng.
- Tự động điều khiển giá, phân xe hoặc tạo quyết định có tác động ngoài hệ thống; tự gửi thông báo không qua request dispatch đã xác thực.
- Suy luận nguyên nhân từ tương quan hoặc đặt ngưỡng nghiệp vụ không có căn cứ dữ liệu.
