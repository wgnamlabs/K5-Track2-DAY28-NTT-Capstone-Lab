# Day 28 · Trợ lý dữ liệu nội bộ

Trợ lý trả lời bằng tiếng Việt từ CRM, ERP, Gold và tài liệu chính sách. Yêu cầu nâng hạn mức phải qua lượt phê duyệt của người có quyền mới được ghi vào ERP. Hệ thống chạy bằng Docker Compose và có 22 container thường trực.

## Chạy từ máy mới

Chuẩn bị Docker Engine hoặc Docker Desktop ở chế độ Linux containers, Compose v2.24.4 trở lên, Git, Python 3.11+ và GNU Make. Cấu hình theo đề cấp cho Docker ít nhất 12 GiB RAM, 6 CPU và khoảng 40 GiB đĩa.

```bash
git clone https://github.com/wgnamlabs/K5-Track2-DAY28-NTT-Capstone-Lab.git
cd K5-Track2-DAY28-NTT-Capstone-Lab
nano .llm.env
make up
make test
```

Trong `.llm.env`, đặt `LLM_API_KEY` thành khóa của bạn và `LLM_MODEL` thành tên `provider/model` có tool calling. Trên PowerShell, mở tệp bằng `notepad .llm.env` và thay các lệnh Make bằng `python scripts/lab.py up` và `python scripts/lab.py test`.

Nhóm dùng `LLM_MODEL=openai/gpt-5.4-mini` khi kiểm thử với khóa OpenAI.

`up` sinh các bí mật còn thiếu trong `.env`, tải embedding, khởi tạo seed 28 trên cơ sở dữ liệu mới, đợi CDC, công bố Gold và lập chỉ mục tài liệu. Sau đó lệnh chờ Agent và hệ quan sát sẵn sàng. Chạy lại giữ dữ liệu và volume. Có thể xem trạng thái bằng `make status` và dừng bằng `make stop`. Cả `.env` và `.llm.env` đều được Git bỏ qua.

## Chạy local với Ollama

Trên máy Docker Desktop có Ollama đang nghe cổng 11434, dùng tùy chọn sau để chạy Qwen 3.5 4B và embedding MiniLM ONNX 384 chiều. Đây là cấu hình dùng để nghiệm thu trên máy tích hợp của nhóm. Profile mặc định dùng nhà cung cấp trong `.llm.env` và vLLM embedding.

```powershell
ollama pull qwen3.5:4b
python scripts/lab.py up --local
python scripts/lab.py test --local
```

Với Make, đặt biến môi trường `DAY28_LOCAL=1` trước khi chạy. Giữ cùng profile cho các lệnh `status` và `stop`.

## Chạy bản nền

Dùng `python scripts/lab.py core-up` hoặc `make core-up` để chỉ dựng Postgres, Kafka, S3 và Qdrant. `make verify` kiểm WAL logical, pgvector, Kafka, ba bucket S3 và khóa Qdrant. Khi hệ thống đầy đủ đang chạy, có thể chọn riêng một case bằng `python tests/run_acceptance.py --case policy_grounded`.

## Cổng và tài khoản

| Cổng localhost | Dịch vụ | Truy cập |
|---|---|---|
| 28101 | Agent API | `POST /auth/login` với `analyst` hoặc `viewer`, mật khẩu đọc từ `.env` |
| 28102 | Airflow | `admin` và `AIRFLOW_ADMIN_PASSWORD` |
| 28103 / 28104 | S3 API / console | `day28-admin` và `MINIO_ROOT_PASSWORD` |
| 28105 / 28106 | Grafana / Prometheus | Grafana dùng `admin` và `GRAFANA_ADMIN_PASSWORD` |
| 28107 / 28108 | Qdrant / LiteLLM | API key cục bộ |
| 28109 | Langfuse | Mở `http://localhost:28109`, dùng `admin@day28.local` và `LANGFUSE_ADMIN_PASSWORD` |
| 28111 | Research Agent A2A | Agent card công khai, tác vụ dùng `A2A_TOKEN` |
| 28112–28114 | MCP Data / Knowledge / Actions | JWT của người dùng |
| 28115 / 28116 | Kafka Connect / Pipeline | Pipeline dùng `PIPELINE_TOKEN` |

Postgres, Kafka broker, embedding server và sandbox-runner giao tiếp qua mạng Docker. [Danh sách service và phiên bản](docs/SERVICES.md).

## Kiến trúc

![Sơ đồ luồng dữ liệu, Agent và hệ quan sát](assets/diagrams/overview.png)

Airflow điều phối Bronze → Silver → kiểm contract → Gold → serving. Agent chạy LangGraph, lưu hội thoại trong Postgres và gọi MCP qua LiteLLM. MCP Knowledge lọc vai trò trong truy vấn Qdrant. MCP Actions xác minh thêm bằng chứng phê duyệt trước khi ghi. Sandbox chạy Python trong container tạm cách ly mạng. Prometheus, Grafana và Langfuse ghi số đo và trace.

## Thành viên và tài liệu

- **Trần Quang Nam** phụ trách nền tảng, tích hợp, sandbox, quan sát và báo cáo.
- **Nguyễn Huy Thứ** phụ trách seed, CDC, Airflow, Lakehouse và Qdrant.
- **Nguyễn Nho Trọng** phụ trách JWT, MCP, A2A và luồng Agent. [Phân công và bàn giao](TEAM.md).

Đọc [hợp đồng dữ liệu](docs/DATA-SPEC.md), [hợp đồng API](docs/API-SPEC.md), [hướng dẫn CP0–CP7](guides/PHASES.md), [bộ nghiệm thu](tests/ACCEPTANCE.md) và [yêu cầu nộp bài](SUBMISSION.md). Xem [TROUBLESHOOTING.md](TROUBLESHOOTING.md) khi gặp lỗi.
