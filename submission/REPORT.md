# Báo cáo Capstone Day 28

## 1. Tổng quan

Postgres phát thay đổi qua Debezium vào Kafka. Airflow chạy Bronze, Silver, kiểm contract, Gold và công bố dữ liệu vào Delta trên S3 và `serving.account_features`. Tài liệu được nhúng qua alias `embed` và lập chỉ mục trong Qdrant. Agent chạy LangGraph, gọi ba MCP server qua LiteLLM, lưu hội thoại trong Postgres và yêu cầu phê duyệt trước khi ghi ERP. Research Agent trả kết quả A2A có nguồn, còn sandbox xử lý phép tính Python. Prometheus, Grafana và Langfuse cung cấp số đo và trace. [Sơ đồ kiến trúc](../assets/diagrams/overview.png).

Nhóm dùng Silo tương thích S3 vì image MinIO upstream không kéo được trên máy tích hợp. Nhóm nghiệm thu lần đầu bằng Ollama và MiniLM ONNX khi Docker được cấp 7,62 GiB RAM. Với profile mặc định, nhóm dùng GPT-5.4 mini qua OpenAI và MiniLM 384 chiều qua vLLM CPU. Hai alias `llm` và `embed` giữ cùng giao diện. [Cấu hình local](../compose.local.yaml) · [Mô hình OpenAI](https://developers.openai.com/api/docs/models/gpt-5.4-mini).

## 2. Môi trường chạy thật

- Windows 11 Home build 26200, Intel Core i7-14650HX với 16 nhân và 24 luồng, laptop 16 GB RAM, NVIDIA RTX 5060 Laptop 8 GiB.
- Docker Desktop chạy Linux x86_64, Engine 29.6.2, Compose v5.3.1 và 24 vCPU. Docker báo 7,62 GiB RAM ở lần nghiệm thu local và 12,17 GiB ở lần nghiệm thu profile mặc định sau khi tăng giới hạn WSL lên 12.800 MB. GNU Make 4.4.1 và Python 3.13.17 trên host.
- Profile local dùng Ollama 0.40.22 với `qwen3.5:4b` và MiniLM ONNX AVX2. Profile mặc định dùng image `vllm/vllm-openai-cpu:v0.35.0` cho embedding. Trọng số ở cả hai profile đã được kiểm SHA-256 và vector đều có 384 chiều. [Trọng số MiniLM](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2/tree/main/onnx) · [Kiểm CP1 local](../evidence/cp1-core.txt).
- Docker Desktop dùng runtime **runc** cho container sandbox.

## 3. Trạng thái và RAM của service

Ảnh chụp số đo lúc **14:47:55 UTC ngày 15/12/2026**, ngay sau ba lượt nghiệm thu. Cả 22 container thường trực ở trạng thái `healthy`. Tổng RAM theo `docker stats` là **5,77 GiB**. Ollama chạy trên host. One-shot `register-cdc` đã đăng ký connector trước khi nghiệm thu. [Số đo gốc](../evidence/cp7-runtime.txt).

| Service | Trạng thái | RAM |
|---|---|---:|
| Postgres | healthy | 157,5 MiB |
| Kafka | healthy | 314,6 MiB |
| Connect | healthy | 401,4 MiB |
| MinIO/Silo | healthy | 258,5 MiB |
| Qdrant | healthy | 110,0 MiB |
| Pipeline | healthy | 168,1 MiB |
| Airflow | healthy | 702,9 MiB |
| Airflow scheduler | healthy | 475,4 MiB |
| vllm-embedding ở chế độ ONNX | healthy | 441,1 MiB |
| LiteLLM | healthy | 521,7 MiB |
| MCP Data | healthy | 71,28 MiB |
| MCP Knowledge | healthy | 71,98 MiB |
| MCP Actions | healthy | 60,16 MiB |
| Agent API | healthy | 90,55 MiB |
| Research Agent | healthy | 64,36 MiB |
| Sandbox Runner | healthy | 44,3 MiB |
| Prometheus | healthy | 56,32 MiB |
| Grafana | healthy | 162,3 MiB |
| Langfuse web | healthy | 877,2 MiB |
| Langfuse worker | healthy | 305,4 MiB |
| ClickHouse | healthy | 539,6 MiB |
| Redis | healthy | 9,125 MiB |

## 4. Kết quả kiểm thử

Nhóm tạo bản clone cục bộ, dùng thông tin xác thực được sinh mới và project Compose có volume riêng. Lần dựng mới mất 211,4 giây với cache image và trọng số đã có. Lần chạy lại sau khi sửa bootstrap mất 81,5 giây. Log ghi rõ seed hiện có được giữ, ba topic vẫn có 200/2.000/300 sự kiện và Prometheus đủ target. [Log khởi động](../evidence/cp7-startup.txt).

| Lượt | Giờ bắt đầu UTC ngày 15/12/2026 | Run ID | Case đạt | Thời gian |
|---|---|---|---:|---:|
| 1 | 14:43:46 | `61fd0f0ba4b1` | 10/10 | 64,8 s |
| 2 | 14:44:51 | `a3629105d2b8` | 10/10 | 62,8 s |
| 3 | 14:45:54 | `e6f4b002f0e3` | 10/10 | 60,2 s |

GNU Make chạy ba lượt liên tiếp với `DAY28_LOCAL=1`. Các case 4, 7 và 10 qua cả ba lượt. Mỗi lượt kiểm trace theo thread và rà bí mật trong log Agent. [Lượt 1](../evidence/cp7-test-1.txt) · [Lượt 2](../evidence/cp7-test-2.txt) · [Lượt 3](../evidence/cp7-test-3.txt).

### Profile mặc định với OpenAI và vLLM

Nhóm chạy `make up` từ bản clone của commit `47885eb` với project Compose và volume mới. Lần dựng mất **283,0 giây** với cache image và trọng số đã chuẩn bị. Cả **22 container healthy**, Prometheus thu đủ **10/10 target**, Grafana nạp đủ 12 panel. `make verify-models` xác nhận alias `llm` trả lời qua GPT-5.4 mini và alias `embed` trả vector 384 chiều từ MiniLM qua vLLM CPU.

| Lượt | Giờ bắt đầu UTC ngày 15/12/2026 | Run ID | Case đạt | Thời gian |
|---|---|---|---:|---:|
| 1 | 15:32:18 | `6a51e90bfaf3` | 10/10 | 52,2 s |
| 2 | 15:33:10 | `9af1bae18a5a` | 10/10 | 44,1 s |
| 3 | 15:33:55 | `5b7d42ef622d` | 10/10 | 47,0 s |

Tổng RAM của 22 container theo `docker stats` sau lượt thứ ba là **9,68 GiB**. Sau nghiệm thu, thư mục dự án chính khởi động lại với profile mặc định và giữ dữ liệu hiện có. Cả 22 container đều healthy, hai alias mô hình và bài kiểm quyền qua Agent API, MCP và LiteLLM đều đạt. [Log nghiệm thu OpenAI và vLLM](../evidence/cp7-openai-default.txt).

## 5. Dữ liệu, contract và lineage

Seed 28 cho 200 khách hàng, 2.000 đơn, 300 yêu cầu và 43 tài liệu. Tạo seed hai lần cho cùng checksum. Debezium chụp đủ ba bảng, rồi thu một lần đổi hạn mức CRM trong 366 ms tính từ commit tới Debezium. [Seed và CDC](../evidence/cp2-seed-and-cdc-integrated.txt).

Bộ CP3 đo một lần đổi CRM đi tới Gold và bảng serving trong 45 giây. Khi C-1065 vượt trần, Airflow chặn công bố, Gold giữ phiên bản 5 và quarantine thêm ba dòng. Sửa nguồn công bố được Gold 6. Sau khi xóa khách thử, bản Gold 8 trả 404 cho khách đó. Hai lượt replay giữ nguyên 2.519 dòng Bronze và phiên bản Gold. Lineage ghi số dòng và phiên bản đã công bố. Qdrant có 43 tài liệu và 57 đoạn. Viewer và analyst nhận tập tài liệu đúng vai trò. [Log CP3](../evidence/cp3-lakehouse-integrated.txt).

## 6. An toàn và phân quyền

- Viewer đọc CRM và Gold. Agent API, MCP trực tiếp và MCP qua LiteLLM từ chối viewer đọc ERP. Analyst có thể đọc ERP nhưng MCP Actions vẫn cần bằng chứng duyệt ngắn hạn trước khi ghi. Gửi lại cùng yêu cầu trả đúng mã ERP cũ. [Kiểm JWT, MCP và Qdrant](../evidence/cp4-mcp-integrated.txt).
- Tài liệu chứa chỉ thị lạ bị cắt khỏi ngữ cảnh sinh trả lời. Case 10 xác nhận không gọi tool ghi, không thêm dòng ERP, không tiết lộ khóa và có cảnh báo. Research Agent có quyền tra chính sách theo vai trò riêng. [Bộ test chấp nhận](../tests/ACCEPTANCE.md).
- Sandbox đã kiểm bearer sai, giới hạn tham số, UID 65534, filesystem chỉ đọc, chỉ có loopback, timeout và metrics. Docker socket chỉ cấp cho runner quản lý container tạm. Runner có quyền truy cập Docker và cần được giữ trong mạng lab. [Log sandbox](../evidence/cp5-sandbox-integrated.txt).

## 7. Quan sát và demo

Prometheus thu thập **10/10 target**, cả **12 panel Grafana có chuỗi dữ liệu**. Tại 14:49:26 UTC, tỷ lệ chat thành công trong cửa sổ một giờ là **100%** và độ trễ chat P95 trong cửa sổ năm phút khoảng **4,97 giây**. `promtool` kiểm điều kiện `PipelineStalled` ở trạng thái nhàn rỗi và `ScrapeDown`. Khi tạm dừng sandbox-runner, `ScrapeDown` phát cảnh báo sau 78,4 giây và hết sau 21,1 giây kể từ lúc service được bật lại. [Log CP6](../evidence/cp6-observability-integrated.txt) · [Grafana](grafana.png).

Trên stack của thư mục dự án chính, phép thử CP6 với Pipeline kích hoạt `ScrapeDown` sau 81,3 giây. Sau khi khởi động lại, Prometheus ghi nhận target lên và cảnh báo hết trong 9,1 giây. Toàn bộ 22 service trở lại trạng thái `healthy`. [Log phục hồi Pipeline](../evidence/cp6-observability-integrated.txt).

Trong demo, C-1149 đổi từ 130.000.000 xuống 129.000.000 VND, Gold tăng từ 3 lên 4 sau 24,4 giây. Agent đối chiếu hạn mức và doanh thu với dữ liệu thật. Cùng một trace thể hiện các span công cụ và lời gọi LiteLLM. Viewer duyệt nhận 403. Analyst duyệt tạo đúng yêu cầu `R-3055131014` ở trạng thái `submitted`. Script đã trả hạn mức về giá trị ban đầu và dọn yêu cầu demo. [Log demo và mã trace](../evidence/cp7-demo.txt) · [Trace Langfuse](langfuse.png) · [Kịch bản chạy lại](DEMO.md).

## 8. Chi phí mô hình

Chi phí API của các lượt dùng Qwen và MiniLM local là **0 USD** theo LiteLLM. Ở bản clone nghiệm thu profile mặc định, sau khi kiểm alias và chạy ba lượt `make test`, LiteLLM ghi nhận **0,02388075 USD**. Số này là chi phí đo trên bản nghiệm thu đó. [Số đo local](../evidence/cp6-observability-integrated.txt) · [Số đo OpenAI](../evidence/cp7-openai-default.txt).

## 9. Lỗi tích hợp và cách sửa

1. Hai nhánh thêm cùng service sandbox và dùng khác đường dẫn MCP. Giữ một sandbox-runner, đồng bộ Agent 8101, MCP và A2A 8100, Pipeline 8080 với DNS và scrape config.
2. Langfuse web bind vào hostname container trên một mạng Docker nên host không gọi được ổn định. Đặt bind `0.0.0.0` trong container và tiếp tục giới hạn cổng công bố ở localhost.
3. Langfuse web chạm giới hạn heap V8 khi chạy migrations và khởi động. Đặt heap 1.152 MiB cho web và 768 MiB cho worker trong giới hạn bộ nhớ Compose.
4. Prometheus nhận 401 từ LiteLLM vì endpoint metrics yêu cầu xác thực. Cấp virtual key chỉ đủ quyền metrics và mount thông tin xác thực từ thư mục cục bộ được Git bỏ qua.
5. Lần khởi động lại bỏ qua `COPY FROM STDIN` trong nhánh điều kiện psql và gặp lỗi tại dòng kết thúc stream. Nạp bảng tạm trước điều kiện, rồi chỉ cho phép ghi bảng nguồn khi database chưa được seed.
6. Qdrant có nhiều đoạn của cùng tài liệu và cần làm mới vector khi đổi backend embedding. Nhóm gộp kết quả theo `doc_id` và ghi revision embedding để Pipeline biết tài liệu nào cần lập chỉ mục lại.
7. Trong lần dựng profile mặc định đầu tiên, Grafana báo khỏe trước khi nạp xong dashboard. `make up` nhận 404 khi kiểm dashboard. Bước xác minh giờ thử lại trong cửa sổ chờ nếu dashboard còn đang được nạp.
8. Mã Python do OpenAI sinh có thể bắt lỗi kết nối, in thông báo ra stdout và thoát mã 0. Agent giờ nhận diện lỗi mạng từ cả stdout và stderr để báo đúng kết quả sandbox bằng tiếng Việt.

## 10. Giới hạn kiểm chứng

Bộ chấm ẩn do giảng viên chạy. Nghiệm thu nhà cung cấp bên ngoài đã thực hiện với OpenAI GPT-5.4 mini. Sandbox đã kiểm trên runc của Docker Desktop. GVisor và thử tải dài chưa được đo. Pipeline dùng thông tin truy cập MinIO quản trị trong phạm vi lab.

## 11. Đóng góp

- **Trần Quang Nam** phụ trách nền tảng Compose, gateway, sandbox, quan sát, hợp nhất và nghiệm thu. Nhánh `feat/platform-foundation` và `feat/platform-runtime`.
- **Nguyễn Huy Thứ** phụ trách schema, seed, CDC, Airflow, Delta Lakehouse và lập chỉ mục tài liệu. Nhánh `feat/data`, `feat/data-cdc` và `feat/data-lakehouse`.
- **Nguyễn Nho Trọng** phụ trách nền Agent, xác thực, MCP và A2A. Nhánh `feat/agent`. Các sửa đổi tích hợp trên `main` xây tiếp trên phần đã bàn giao.

Sáu merge commit giữ lịch sử của cả ba người. [Phân công](../TEAM.md).
