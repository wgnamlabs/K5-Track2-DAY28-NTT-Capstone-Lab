# Demo Day 28

Khởi động stack theo [README](../README.md) rồi chạy `python tests/demo_day28.py` trên dữ liệu lab. Kịch bản chọn một khách hàng từ CRM, đổi hạn mức và đợi Airflow công bố bản Gold kế tiếp. Sau đó nó hỏi Agent rà soát khách hàng, đối chiếu hạn mức và doanh thu với dữ liệu thật, và in mã trace Langfuse của lượt gọi các công cụ CRM, ERP, Gold và Knowledge.

Kịch bản gửi đề xuất nâng hạn mức và kiểm ERP chưa có dòng. Viewer nhận HTTP 403 khi duyệt. Analyst duyệt thành công và truy vấn SQL xác nhận có đúng một dòng `submitted`. Kịch bản in mã trace của lần duyệt, trả lại hạn mức ban đầu và dọn bản ghi demo. [Log diễn tập](../evidence/cp7-demo.txt).

Để trình bày, mở [Airflow](http://127.0.0.1:28102) xem DAG `day28_lakehouse`, [Grafana](http://127.0.0.1:28105) xem phiên bản Gold và lượt gọi tool, rồi mở [Langfuse](http://localhost:28109) và tìm bằng mã trace do lần chạy hiện tại in ra. Trace trong báo cáo thuộc volume của bản nghiệm thu sạch. Tài khoản và biến mật khẩu ở [README](../README.md#cổng-và-tài-khoản).

Các case công khai về replay, contract và quyền xem tài liệu có thể chạy riêng theo [hướng dẫn CP3](../docs/DATA-PIPELINE.md) và [bộ nghiệm thu](../tests/ACCEPTANCE.md).
