# Bộ phát lại lịch sử → dữ liệu cho AI tự tạo quy tắc

Giải nén ZIP, mở PowerShell trong thư mục chứa replay.py. Dùng Python 3.10 trở lên, không cần cài thư viện, mở ví, gọi API hay đăng nhập.

    py -3 replay.py --demo
    py -3 rule_lab.py --csv playback/learning.csv --synthetic-csv --out playback/rule_report.json
    py -3 -m unittest -v

Demo tạo dữ liệu nhân tạo. Đây là cách kiểm tra luồng dữ liệu, không phải kết quả giao dịch. Gói có sẵn hai tệp dữ liệu ví dụ trong thu_mau để bạn xem cấu trúc.

## Hai tệp CSV cục bộ

**quotes.csv**: market_id,received_ms,bid,ask,ask_size
- Mỗi market_id là một cơ hội trên một hợp đồng nhị phân và một phía đã chọn trước, không mặc định tài sản. Mỗi ảnh chụp có thời điểm hệ thống nhận dữ liệu (Unix UTC mili giây); không thay bằng thời gian về sau. Giá từ 0 đến 1; ask_size là số cổ phần tại giá chào bán tốt nhất. Không dùng giá khớp gần nhất thay cho giá chào.
- Không lặp market_id + received_ms. Dòng dữ liệu không hợp lệ làm chương trình dừng để bạn sửa, không tự suy đoán.

**opportunities.csv**: market_id,decision_s,close_s,known_s,payout,fee_rate
- Một dòng cho mỗi thị trường, và mỗi decision_s là duy nhất. Chọn thời điểm quyết định theo quy tắc cố định đã biết trước, không chọn ngược từ kết quả. Các cột _s dùng Unix UTC giây. close_s là mốc ngừng giao dịch, không phải lúc có kết quả.
- known_s là lúc kết quả thanh toán chính thức đã biết; payout là 0 hoặc 1 cho đúng phía đã chọn. Nếu chưa có kết quả, để trống cả hai cột. fee_rate là hệ số phí áp dụng đúng thị trường và thời kỳ, phải nhập rõ (0 nếu đã xác minh không có phí).

    py -3 replay.py --quotes quotes.csv --opportunities opportunities.csv --out playback_real
    py -3 rule_lab.py --csv playback_real/learning.csv --features x_liquidity,x_spread,x_movement,x_price,x_time_to_close --out playback_real/rule_report.json

## Giả định mô phỏng

Hành động mẫu: thử mua số cổ phần cố định tại một thời điểm đã chọn, giữ đến phân xử. Tín hiệu chỉ dùng các ảnh chụp đã nhận đến lúc quyết định. Bộ phát lại dùng ảnh chụp đầu tiên từ thời điểm giả định lệnh tới, trong cửa sổ chờ và trước khi đóng. Ước tính khớp toàn bộ hoặc không khớp theo giá trần và khối lượng hiện ở mức ask, có đệm giá bất lợi. Giá trần = ask lúc quyết định + cap-bps/10000; giá khớp giả định = ask tại ảnh chụp sau độ trễ + adverse-bps/10000. Đây là điểm giá tuyệt đối, không phải phần trăm tương đối. Các tham số mặc định chỉ để chạy demo; dùng --help để xem tùy chọn.

- learning.csv: dòng có nhãn và sẵn cho rule_lab.py. Không khớp thì PnL bằng 0; thiếu dữ liệu không được gán 0.
- audit.csv: tất cả cơ hội, với lý do, thời điểm ảnh chụp và các trường giá/phí có thể xác định.
- summary.json: số khớp, không khớp, thiếu dữ liệu và cài đặt.

Phí ước tính: số cổ phần × hệ số phí × giá × (1 − giá), theo [tài liệu Polymarket](https://docs.polymarket.com/trading/fees#fee-structure). Chưa mô phỏng hàng đợi, khớp một phần, cấp vốn đồng thời, tác động lên sổ lệnh hoặc thoát sớm. Có ảnh chụp không chứng minh rằng lệnh thật sẽ khớp. Kiểm tra độ phủ dữ liệu theo giai đoạn; nếu các dòng bị thiếu tập trung ở một nhóm thị trường, kết quả có thể lệch. Không tối ưu tham số bằng tập kiểm tra cuối.

Bạn cần hai tệp gốc hoặc xuất dữ liệu từ nguồn lịch sử sang đúng cấu trúc trên; gói không giả định một nhà cung cấp hay tự tải dữ liệu.
