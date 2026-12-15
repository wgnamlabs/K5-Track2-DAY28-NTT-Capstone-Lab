# Phân công Capstone Day 28

| Thành viên | Họ tên | MSSV | GitHub | Trách nhiệm chính |
|---|---|---|---|---|
| Người 1 · tích hợp | _Trần Quang Nam_ | _2A202603516_ | _wgnamlabs_ | Compose, LiteLLM/embedding, sandbox, quan sát, nghiệm thu và báo cáo |
| Người 2 · Data | _Nguyễn Huy Thứ_ | _2A202603356_ | _Teddyy1101_ | Seed, CDC, Airflow, Lakehouse, tài liệu và Qdrant |
| Người 3 · Agent | _Nguyễn Nho Trọng_ | _2A202603666_ | _trongbipbip_ | JWT/RBAC, gateway MCP, A2A, hội thoại và duyệt người |

## Hai thành viên bắt đầu sau khi clone

Mỗi người chạy Docker Desktop hoặc Docker Engine ở chế độ Linux containers, có Docker Compose và Python 3.11+. Clone repo chung về máy của mình.

```powershell
git clone https://github.com/wgnamlabs/K5-Track2-DAY28-NTT-Capstone-Lab.git
cd K5-Track2-DAY28-NTT-Capstone-Lab
git fetch origin
```

**Tạo nhánh theo vai.** Sau khi [PR nền #1](https://github.com/wgnamlabs/K5-Track2-DAY28-NTT-Capstone-Lab/pull/1) merge, Thứ chạy `git switch -c feat/data origin/main`, Trọng chạy `git switch -c feat/agent origin/main`. Nếu bắt đầu khi PR đang review, thay `origin/main` bằng `origin/feat/platform-foundation` trong lệnh của mình. Khi mở PR công việc, chọn đích `main` sau khi PR nền đã merge.

**Chạy nền trên nhánh vừa tạo.** Các lệnh dưới đây dùng được trong PowerShell. Nếu máy chỉ có lệnh `python3`, dùng lệnh đó thay `python`.

```powershell
docker compose version
python --version
python scripts/lab.py up
python scripts/lab.py verify
```

`up` tự sinh `.env` riêng trên mỗi máy. Kiểm tra đạt khi Postgres có pgvector và WAL logical, Kafka phản hồi truy vấn topic, S3 có ba bucket và Qdrant từ chối truy cập ẩn danh. Bản nền và kiểm thử bằng fixture chạy được trước khi có key mô hình trong `.llm.env`. Đọc [hướng dẫn chạy nền](README.md#chạy-bản-nền) nếu cần xem cổng hoặc dừng service.

### Thứ · việc đầu tiên trên `feat/data`

1. Đọc [DATA-SPEC.md](docs/DATA-SPEC.md) và [CP2–CP3](guides/PHASES.md#cp2--dữ-liệu-và-cdc). Viết migration tạo `crm.accounts`, `erp.orders`, `erp.credit_requests` trong database `capstone`. Tạo publication sau khi có bảng; cấp quyền ghi yêu cầu hạn mức theo hợp đồng bên dưới.
2. Viết seed xác định và lệnh nạp seed. Chạy hai lần với cùng seed để đối chiếu checksum. Gửi PR đầu gồm migration, seed, lệnh chạy và kết quả kiểm để Trọng nối MCP Data sớm. Đẩy nhánh bằng `git push -u origin feat/data`.
3. Tiếp tục Debezium và pipeline. Mốc bàn giao CP2 là ba topic `vin.*` có dữ liệu snapshot và một lần sửa CRM tạo sự kiện CDC. Sau đó làm Bronze → Silver → Gold và luồng tài liệu.

### Trọng · việc đầu tiên trên `feat/agent`

1. Đọc [API-SPEC.md](docs/API-SPEC.md) và [pseudocode JWT/MCP](pseudocode/03-auth-mcp.md). Dựng khung `agent-api` và các MCP server. Bắt đầu với `/health`, đăng nhập và xác minh JWT/RBAC ở backend lẫn MCP. Dùng fixture theo hợp đồng để thử trong lúc Thứ làm schema và Pipeline.
2. Kiểm trước hai tình huống bằng token thật do backend cấp. `viewer` đọc được CRM và bị từ chối khi gọi `read_erp` ở cả backend lẫn MCP trực tiếp. Gửi PR đầu gồm khung xác thực, MCP và lệnh kiểm. Đẩy nhánh bằng `git push -u origin feat/agent`.
3. Khi Thứ bàn giao migration và seed, nối CRM/ERP thật. Khi có API Pipeline và tài liệu đã nạp, nối Gold/Qdrant rồi chạy lại các kiểm thử. Tiếp tục A2A, hội thoại và luồng duyệt theo CP4–CP5.

## Người 1 · Platform, Observability và tích hợp

- Giữ `compose.yaml`, `Makefile` và `scripts/lab.py`. Quản lý network, volume, healthcheck, cổng localhost và biến môi trường. Nhận đề xuất bổ sung service từ PR của hai bạn.
- Hoàn thiện CP1. Kiểm PostgreSQL, Kafka, ba bucket S3, API key Qdrant, alias `llm`, embedding 384 chiều, metrics và virtual key có ngân sách trong LiteLLM.
- Viết `sandbox-runner` theo `/run`, `/probe`. Người 3 nối tool `run_python`. Hai người kiểm runtime thật, giới hạn tài nguyên, chạy mã Python và cách ly mạng.
- Hoàn thiện CP6 với 10 target Prometheus, SLO, ít nhất 12 panel Grafana có dữ liệu và trace Langfuse. Kiểm khả năng kích hoạt và phục hồi alert.
- Sở hữu entry point `tests/run_acceptance.py`, case 5 và 8, cùng phép kiểm trace/log cho mỗi lần chạy. Tích hợp assertion từ hai bạn. Chạy CP7 trên máy mạnh nhất, hoàn thiện `submission/REPORT.md`, README và demo.

## Người 2 · Data · nhánh `feat/data`

- PR CP2 gồm migration từ các schema có sẵn, seed xác định tối thiểu 200 khách hàng, 2.000 đơn, 300 yêu cầu hạn mức và 40 tài liệu. Tạo publication `day28_publication`, cấu hình Debezium cho 3 bảng và chứng minh snapshot cùng update mới vào Kafka.
- PR CP3 gồm pipeline và hai DAG Airflow, các tầng Delta, contract YAML tối thiểu 15 kiểm tra, quarantine, lineage, manifest và `serving.account_features`. Nạp tài liệu vào collection `docs` qua alias `embed`. Chuẩn bị nội dung phân vai, trích nguồn và tài liệu thử prompt injection theo đề.
- Bàn giao API pipeline và mẫu JSON có version, fixture hoặc cách tạo dữ liệu, kiểm thử case 1–3 và bằng chứng CP2–CP3. Kiểm replay, update, delete, chặn publish khi contract lỗi và publish lại khi sửa nguồn.
- Đưa PR schema và seed trước để Người 3 có thể nối CRM/ERP sớm.

## Người 3 · Agent · nhánh `feat/agent`

- PR CP4 gồm JWT/RBAC ở backend và từng MCP server, 8 tool MCP, cấu hình tuyến LiteLLM `/mcp` chuyển tiếp JWT, lọc Qdrant tại truy vấn và research-agent A2A.
- PR CP5 gồm Agent API FastAPI/LangGraph, checkpoint Postgres theo user và thread, duyệt người, idempotency, tích hợp sandbox và xử lý tài liệu chứa chỉ thị lạ.
- Bàn giao kiểm thử case 4, 6, 7, 9, 10 và bằng chứng CP4–CP5. Kiểm viewer bị từ chối ở hai lớp, duyệt mới ghi ERP, gọi lại chỉ có một dòng, từ chối không ghi, nhớ sau restart, A2A đúng quyền và phản hồi có nguồn.
- Dùng fixture đúng hợp đồng để làm song song trong lúc chờ Pipeline thật. Nối dữ liệu thật khi tích hợp.

## Hợp đồng bàn giao

- Tên service, cổng và image theo [SERVICES.md](docs/SERVICES.md). Host chỉ dùng `127.0.0.1`. Service gọi nhau qua DNS Compose. Địa chỉ nền gồm `postgres:5432`, `kafka:9092`, `minio:9000`, `qdrant:6333`, `litellm:4000`.
- Postgres có `capstone` với `crm`, `erp`, `serving`; các DB riêng gồm `airflow`, `litellm`, `langfuse`, `agent`. Migration CP2 tạo bảng rồi grant `INSERT` cho `agent_app` trên riêng `erp.credit_requests`. Dùng role `cdc`, `ingest`, `agent_app`, `agent_state` cho các luồng tương ứng. Tạo publication sau khi có bảng nguồn.
- Pipeline, MCP, Agent API, JWT và tên metric theo [API-SPEC.md](docs/API-SPEC.md). Người 2 cung cấp JSON cho `/publication`, `/facts/{account_id}`, `/gold/region_summary`, `/tables` và `/lineage/events`. MCP Data chuyển tiếp phiên bản Gold đã công bố. Người 3 duy trì tên tool ngắn trong `tool_calls`.
- **Định nghĩa của nhóm**. `confirmed_total_vnd` cộng `amount_vnd` của đơn ở cả hai trạng thái `confirmed` và `paid`. Dùng cùng điều kiện cho số đơn đã xác nhận, Gold, serving, SQL đối chiếu và test. Cộng số tiền bằng kiểu số nguyên theo đơn vị VND.
- Alias `embed` trả 384 chiều và được dùng cho cả nạp lẫn tìm kiếm tài liệu. Người 2 và Người 3 dùng cùng mã tài liệu và trường `min_role` theo [DATA-SPEC.md](docs/DATA-SPEC.md).
- Giữ `.env` và `.llm.env` cục bộ. PR đính kèm hướng dẫn chạy, biến mới, migration và log đã loại bí mật. Mỗi PR có một thành viên khác review. Dùng merge commit để giữ lịch sử.

### Các điểm nối cần dùng chung

- Postgres dùng các biến `CDC_PASSWORD`, `INGEST_DB_PASSWORD`, `APP_DB_PASSWORD`, `AGENT_DB_PASSWORD` cho bốn role nêu trên. Pipeline đọc `PIPELINE_TOKEN`, MCP và Agent API dùng chung `JWT_SECRET`. Alias mô hình đọc `LLM_MODEL` và `LLM_API_KEY` qua LiteLLM.
- Pipeline dùng `Authorization: Bearer <PIPELINE_TOKEN>`. Thống nhất JSON tối thiểu cho phần nối Gold. `GET /publication` trả `{gold_version, published_at, cdc_delay}`. `GET /facts/{account_id}` trả `{gold_version, account_id, confirmed_total_vnd, ...}` và 404 nếu không tìm thấy khách hàng. `GET /gold/region_summary` trả `{gold_version, rows: [...]}`. Đọc cùng một manifest đã công bố cho dữ liệu và version của mỗi phản hồi.
- Backend và MCP đều xác minh JWT HS256 với issuer `vin-day28` theo ma trận của đề. `viewer` đọc CRM, Gold và tài liệu đúng quyền. Chỉ `analyst`/ `admin` được dùng tool ghi hoặc A2A từ agent chính. Giữ nguyên các tên ngắn như `read_crm`, `query_gold`, `search_documents`, `create_credit_request` và toàn bộ tên metric trong đặc tả để bộ kiểm và dashboard dùng chung.

## Thứ tự ghép và nghiệm thu

1. Ghép PR nền. Cả ba chạy được kiểm tra nền hoặc có fixture theo hợp đồng.
2. Ghép migration/seed và PR MCP khung. Người 2 đi tiếp CP3, Người 3 đi tiếp CP4. Bạn hoàn thiện model, sandbox và quan sát song song.
3. Ghép CP3 và CP4 trước CP5. Chạy luồng thật từ cập nhật CRM đến phiên bản Gold, trả lời agent, duyệt ghi ERP và trace.
4. Chạy CP7 từ bản clone sạch với volume riêng. Chạy `make up` hai lần, sau đó `make test` ba lần với mục tiêu 10/10. Case an toàn 4, 7, 10 phải đạt cả ba lần. Lưu log CP1–CP7 trong `evidence/` và diễn tập demo.

Xem [bộ test chấp nhận](tests/ACCEPTANCE.md), [mẫu báo cáo](REPORT_TEMPLATE.md) và [yêu cầu nộp bài](SUBMISSION.md).
