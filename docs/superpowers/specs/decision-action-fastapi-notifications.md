# Bổ sung Decision/Action theo công nghệ gợi ý trên slide

## Mục tiêu

Hoàn thiện giai đoạn Decision/Action bằng đúng bộ công nghệ gợi ý: Python Rule Engine, FastAPI, Webhook, Email/Telegram API. Giữ nguyên pipeline dữ liệu và quy tắc P95 hiện có; thêm API để tra cứu hàng đợi và gửi thông báo có kiểm soát. Mọi quyết định nghiệp vụ vẫn do người phụ trách xem xét.

## Hiện trạng đã xác nhận

- `pipeline/decisions.py` tính P95 APE doanh thu từ 24 tháng hiệu chỉnh, áp dụng cho 12 tháng holdout và ghi `monthly_review_queue.csv`.
- Bảng đã có các trạng thái `review_required`, `within_threshold`, `calibration_reference` và `forecast_pending_actual`.
- `pipeline/runner.py` dựng hàng đợi từ các CSV đầu vào mà không chạy lại Spark hay mô hình.
- Trạng thái ban đầu trước khi triển khai đặc tả: chưa có API hoặc bộ gửi thông báo; pipeline chỉ ghi review queue.
- Forecast tương lai chưa có actual, vì vậy không đủ dữ liệu để tính APE hoặc phát cảnh báo vượt ngưỡng.

## Phạm vi thiết kế

### Quy tắc và API

- Dùng lại luật P95 trong Python; không thay ngưỡng, dữ liệu kiểm định hay phép tính hiện tại.
- Thêm ứng dụng FastAPI trong `pipeline/` với các endpoint:
  - `GET /health`: trạng thái dịch vụ và phiên bản schema.
  - `GET /reviews`: đọc các hàng trong review queue, hỗ trợ lọc theo trạng thái và tháng.
  - `POST /notifications/preview`: dựng nội dung thông báo từ một hoặc nhiều hàng `review_required`, không gửi.
  - `POST /notifications/dispatch`: gửi thông báo đã xác thực qua các kênh được bật.
- API chỉ đọc queue đã tạo; không tính lại mô hình và không thay đổi artifact nguồn.
- `dispatch` chỉ nhận tháng backtest có actual và trạng thái `review_required`. Từ chối dữ liệu calibration, tháng trong ngưỡng, forecast tương lai và tháng không tồn tại.
- Payload gồm tháng, actual, forecast, APE, ngưỡng, nguồn artifact và đề xuất rà soát. Không chứa dữ liệu chuyến đi cấp cá nhân.

### Kênh thông báo

- Tạo adapter tùy chọn cho webhook HTTP, email SMTP và Telegram Bot API.
- Mỗi kênh độc lập bật/tắt bằng cấu hình. Không cấu hình kênh nào thì preview và API đọc queue vẫn dùng được.
- Thông tin xác thực lấy từ biến môi trường hoặc Colab Secrets; không ghi khóa, token, địa chỉ nhận hay nội dung nhạy cảm vào Git, manifest hoặc log.
- Chạy local và trong Colab đều bind `127.0.0.1` theo mặc định. Không mở public endpoint, không dùng tunnel/ngrok trong phạm vi này.
- Thông báo gửi ra ngoài chỉ xảy ra khi quản trị viên bật `DECISION_NOTIFICATIONS_ENABLED=true`, cấu hình kênh và gọi endpoint dispatch có API key. Mặc định là tắt.
- Không gửi thông báo thật trong lúc phát triển hoặc khi tạo minh chứng nếu người dùng chưa cung cấp cấu hình và yêu cầu gửi cụ thể.

### Chống gửi trùng và audit

- Dùng SQLite của Python chuẩn để lưu trạng thái dispatch bền vững trong `data/gold/decision/notification_state.sqlite`.
- Tạo idempotency key theo tháng, dataset role, trạng thái cảnh báo và kênh; request lặp lại không gửi trùng.
- Lưu thời điểm, kênh, tháng, kết quả thành công/thất bại và mã lỗi đã làm sạch. Không lưu API key, bot token, mật khẩu SMTP hay response chứa bí mật.
- Trả kết quả từng kênh; lỗi một kênh không làm mất trạng thái các kênh còn lại.

### Triển khai và trình diễn

- Bổ sung dependency tùy chọn riêng cho API để runner CLI/dashboard hiện có không cần cài FastAPI.
- Thêm hướng dẫn chạy local và trong Colab. Trong Colab, dịch vụ chỉ được gọi từ notebook/runtime đó qua loopback; không cần xuất bản server công khai.
- Demo mặc định dùng preview/dry-run trên queue thật và không gọi dịch vụ bên ngoài. Nếu chưa có credentials, báo cáo chỉ được ghi nhận API và adapter đã sẵn sàng, không khẳng định email/Telegram/webhook đã gửi thành công.
- Báo cáo và README nêu rõ đây là cảnh báo hỗ trợ rà soát, không tự đổi giá, điều phối xe hoặc quyết định nghiệp vụ.

## Ngoài phạm vi

- Tự động thay đổi giá, phân xe, gọi taxi, hay thực hiện hành động vận hành.
- Gửi thông báo khi chưa được cấu hình hoặc chưa được người dùng yêu cầu.
- Public hosting, xác thực người dùng nhiều vai trò, tunnel Colab, Kafka hoặc xử lý streaming.
- Sửa dữ liệu, quy tắc P95, backtest hoặc dự báo hiện có.

## Tiêu chí chấp nhận

1. Quy tắc P95 và kết quả review queue hiện tại được giữ nguyên.
2. FastAPI đọc được queue thật và cho phép preview thông báo mà không gửi ra ngoài.
3. Chỉ các tháng holdout có actual và `review_required` mới đủ điều kiện dispatch.
4. Mặc định tắt gửi thật; dispatch cần cấu hình rõ, API key và kênh được bật.
5. Webhook, SMTP và Telegram được tách thành adapter; thiếu cấu hình một kênh không làm hỏng API đọc hoặc preview.
6. Gửi lặp lại cùng cảnh báo/kênh được phát hiện bằng idempotency và không gửi trùng.
7. Không có credential trong repository, log, artifact chia sẻ hoặc minh chứng.
8. Hướng dẫn trình diễn chỉ dùng số liệu queue thật; khi không có credentials, không tuyên bố đã gửi thông báo thật.
9. Mọi thông báo yêu cầu người phụ trách kiểm tra và quyết định; không có hành động tự động tác động dịch vụ taxi.
