# Capstone Day 28 · Trợ lý dữ liệu nội bộ (repo học viên)

Nhóm 3–6 người dựng lại **toàn bộ** một nền tảng "trợ lý dữ liệu nội bộ" chạy bằng Docker Compose trên laptop, rồi nộp **link repo công khai** lên LMS.

Repo nhóm đã có bản nền cho Postgres, Kafka, S3 và Qdrant. Các chặng CDC, Lakehouse, Agent và quan sát được triển khai qua các PR trong [TEAM.md](TEAM.md).

## Chạy bản nền

Docker Compose và Python 3.11+ là đủ cho bản nền. Trên PowerShell:

```powershell
python scripts/lab.py up
python scripts/lab.py verify
python scripts/lab.py status
```

Trên Linux hoặc WSL có thể dùng `make up`, `make verify`, `make status`. Lệnh `up` sinh `.env` khi chưa có, dựng 4 service nền, tạo 3 bucket và kiểm lại. Chạy lặp giữ volume và dữ liệu. Dừng bằng `python scripts/lab.py stop` hoặc `make stop`. Nếu thay bí mật hoặc schema sau lần khởi tạo Postgres đầu, cập nhật vai trò/schema bằng migration cho volume hiện có.

- S3 lưu ở service `minio`, dùng image [PGSTY Silo tương thích MinIO](https://hub.docker.com/r/pgsty/minio) ghim digest vì image upstream không kéo được. Cổng API là 28103, console 28104, user `day28-admin`. Qdrant dùng cổng 28107 và header `api-key`. Các cổng bind localhost.
- Để bật profile `models`, tạo `.llm.env` cục bộ với `LLM_API_KEY` của bạn và `LLM_MODEL=provider/model`. Dùng `make models` để tải embedding riêng, `make model-up` để khởi động gateway và embedding, `make verify-models` để gọi hai alias thật. Trên PowerShell dùng `python scripts/lab.py` với cùng tên lệnh. Trên Linux/WSL lưu `.llm.env` với quyền 600.
- `make test` sẽ gọi `tests/run_acceptance.py` khi nhóm bàn giao bộ test. Ở mốc nền lệnh báo lỗi rõ ràng nếu file còn thiếu.

## Agent CP4–CP5

Trên nhánh `feat/agent`, chuẩn bị Docker, tạo `.env`, nạp migration/seed CP2, rồi khởi chạy toàn bộ dịch vụ Agent:

```powershell
python scripts/lab.py up
python scripts/data.py seed
docker compose up --build -d agent-api research-agent
.venv\Scripts\python scripts/check_agent_complete.py --restart-agent
```

Agent API dùng Postgres cho CRM/ERP và lưu thread/checkpoint trong database `agent`. Ba MCP server chạy ở cổng 28112–28114; research-agent ở 28111; sandbox-runner chỉ nằm trong mạng nội bộ. Lệnh kiểm tra xác minh quyền viewer/analyst, lọc tài liệu, A2A có trích dẫn, sandbox không mạng, memory sau restart, HITL, idempotency và dọn các dòng thử do nó tạo.

LiteLLM và semantic retrieval cần `.llm.env` có `LLM_API_KEY`/`LLM_MODEL` cùng embedding weights từ `python scripts/lab.py models`. Sau đó chạy `python scripts/lab.py model-up`; để Agent API gọi MCP qua LiteLLM, đặt `MCP_GATEWAY_URL=http://litellm:4000` trong `.env` rồi dựng lại dịch vụ Agent. Nếu chưa cấu hình model, chat chạy safe fallback theo intent; tìm chính sách dùng bộ tài liệu seed cục bộ. MCP Knowledge dùng Qdrant khi `QDRANT_URL=http://qdrant:6333` được cấu hình và collection `docs` đã được nạp.

## Bài toán

Một nhà phân phối thiết bị văn phòng cần trợ lý trả lời bằng tiếng Việt về khách hàng, đơn hàng, hạn mức tín dụng và chính sách nội bộ; được phép đề xuất **nâng hạn mức** nhưng chỉ ghi vào ERP sau khi người có quyền duyệt. Mọi câu trả lời phải đi qua dữ liệu thật của hệ thống (CRM/ERP -> CDC -> lakehouse Gold), có phân quyền, có vết (trace) và đo được (metrics).

## Hệ thống cần dựng (22 container, ~9 GiB RAM đo thực tế)

```
Postgres(CRM,ERP) --Debezium--> Kafka --> Bronze -> Silver -> [contract] -> Gold -> publish   (Delta trên MinIO, Airflow điều phối)
Tài liệu chính sách --> embed (LiteLLM -> vLLM embedding) --> Qdrant (lọc theo vai trò)
Agent API (FastAPI + LangChain/LangGraph, nhớ hội thoại trong Postgres, duyệt người trước khi ghi)
   -> LiteLLM gateway (alias `llm` -> nhà cung cấp mô hình của nhóm: OpenRouter, OpenAI, Anthropic...) -> 3 MCP server (data / knowledge / actions) -> Postgres, Gold, Qdrant
   -> sandbox-runner (chạy Python lạ, không mạng) ; research-agent (A2A)
Prometheus + Grafana (SLO) ; Langfuse (+ClickHouse, Redis) trace
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Đọc theo thứ tự

1. [guides/00-SETUP-LAPTOP.md](guides/00-SETUP-LAPTOP.md) : máy, Docker, API key mô hình của nhóm, chia vai
2. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md) : kiến trúc, danh sách service, cổng, phiên bản
3. [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md) : dữ liệu và hợp đồng API
4. [guides/PHASES.md](guides/PHASES.md) : 7 chặng với checkpoint tự kiểm
5. [pseudocode/](pseudocode/) : thuật toán từng thành phần (không phải code để chép)
6. [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md) : 10 case chấp nhận + cách giảng viên chấm
7. [RUBRIC.md](RUBRIC.md), [SUBMISSION.md](SUBMISSION.md), [TROUBLESHOOTING.md](TROUBLESHOOTING.md)

## Quy trình làm việc

Mỗi vai một nhánh, hợp nhất bằng Pull Request có review chéo. Điền họ tên, MSSV và GitHub trong [TEAM.md](TEAM.md). Giữ bí mật cục bộ và lịch sử đóng góp trong Git.
