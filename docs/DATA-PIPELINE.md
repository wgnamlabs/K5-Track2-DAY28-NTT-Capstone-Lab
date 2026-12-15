# Pipeline CP3 · Lakehouse, Airflow và tài liệu

Hợp đồng chung nằm ở [API-SPEC.md](API-SPEC.md) và [DATA-SPEC.md](DATA-SPEC.md). Tài liệu này mô tả phần Người 2 bàn giao: service `pipeline`, hai DAG, data contract và cách kiểm.

## Chạy

```powershell
python scripts/lab.py up                       # nền: postgres, kafka, minio, qdrant
python scripts/data.py seed                    # migration + seed 28
python scripts/data.py cdc                     # Debezium + snapshot
docker compose up -d --wait pipeline airflow   # pipeline, airflow-scheduler, airflow
python scripts/lab.py model-up                 # LiteLLM + vllm-embedding, cần cho docs_embed
python tests/data/check_cp3.py                 # 6 tự kiểm CP3, xong trả nguồn về seed
python tests/run_acceptance.py --case crm_lookup --case gold_revenue_lineage --case policy_grounded  # cần agent-api (CP4–CP5)
```

Airflow chạy ở `http://127.0.0.1:28102` với user `admin` và mật khẩu `AIRFLOW_ADMIN_PASSWORD` trong `.env`. Pipeline nghe ở cổng 8080 trong container (`pipeline:8080`, khớp job Prometheus) và ở `http://127.0.0.1:28116` trên host, dùng header `Authorization: Bearer <PIPELINE_TOKEN>`.

Biến mới: `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`. Từ PR #3, `python scripts/lab.py init-env` hoặc `up` tự thêm biến còn thiếu vào `.env` đã có mà không đổi bí mật cũ. Có thể đặt thêm `PIPELINE_LITELLM_KEY` nếu muốn dùng virtual key có ngân sách riêng; nếu không đặt, pipeline dùng master key.

## Luồng và bất biến

| Bước | Đọc → ghi | Idempotent vì |
|---|---|---|
| `bronze` | Kafka `vin.*` → `bronze/cdc` (append) | đọc từ offset lớn nhất đã có trong `bronze/cdc` hoặc `quarantine/cdc` cộng 1 |
| `silver` | `bronze/cdc` → `silver/{accounts,orders,credit_requests}` | bản mới nhất theo `key_id`; `op=d` xóa dòng; tombstone (`op=t`) bỏ qua; chỉ ghi version mới khi nội dung đổi |
| `contract` | Silver → `contracts/…json`, `quarantine/contract` | 21 kiểm tra trong [data/contracts/silver.yaml](../data/contracts/silver.yaml); vi phạm trả **422** |
| `gold` | Silver → `gold/account_facts`, `gold/region_summary` | trả 409 nếu báo cáo contract gần nhất chưa đạt trên đúng version Silver hiện tại; chỉ ghi khi nội dung đổi |
| `publish` | Gold → `serving.account_features` (một transaction, role `ingest`) → `manifests/latest.json` | ghi đè theo `account_id`, xóa khách không còn trong Gold |
| `docs_bronze` | `data/documents/*.json` → `bronze/documents` | mỗi tài liệu có `revision = sha256` nội dung; chỉ nối revision mới hoặc thao tác xóa |
| `docs_silver` | → `silver/documents` | bản mới nhất theo `doc_id`, bỏ tài liệu đã xóa |
| `docs_contract` | → báo cáo | 6 kiểm tra tài liệu (id, trường, `min_role`, `category`) |
| `docs_embed` | → Qdrant `docs` (384 chiều, cosine; index `doc_id`, `category`, `min_role`) | mỗi tài liệu cắt thành đoạn ~350 ký tự kèm tiêu đề; chỉ embed lại tài liệu đổi revision; xóa point của tài liệu đã bỏ; point id suy ra từ `doc_id#chunk` |

Mọi trạng thái đều nằm trong `s3://lake`, gồm Delta, manifest, `state/`, `contracts/` và `lineage/`. Mỗi bước ghi OpenLineage `START`, rồi `COMPLETE` hoặc `FAIL`, vào `lineage/YYYYMMDD/`. Sự kiện `COMPLETE` có `rowCount` cho đầu ra, kèm `gold_version` ở bước gold và publish.

**`cdc_to_bronze` trả `changed`** khi có sự kiện mới *hoặc* `bronze/cdc` còn version chưa được publish. Vì vậy, khi contract còn lỗi, mỗi phút DAG lại đỏ ở `contract_check` cho tới khi nguồn được sửa, đúng như TROUBLESHOOTING mô tả. Khi đã publish xong và không có gì mới, bước bronze trả `changed=false` và DAG dừng sớm.

`confirmed_total_vnd` cộng `amount_vnd` của đơn `confirmed` và `paid`. `confirmed_orders` đếm cùng tập đơn đó, còn `open_requests` đếm yêu cầu `submitted`.

## DAG

- `day28_lakehouse`, chạy mỗi phút: `cdc_to_bronze` (ShortCircuit) → `bronze_to_silver` → `contract_check` → `silver_to_gold` → `publish`. Đặt `max_active_runs=1`, `retries=2`. Khi nhận 422 (contract) hoặc 409, task ném `AirflowFailException` nên không retry. Hai task phía sau chuyển sang `upstream_failed`.
- `day28_documents`, chạy 5 phút một lần: `docs_bronze` (ShortCircuit) → `docs_silver` → `docs_contract` → `docs_embed`.

## API cho MCP Data và bộ test

`GET /publication`, `GET /facts/{account_id}` (404 khi không có), `GET /gold/region_summary`, `GET /tables`, `GET /lineage/events?limit=`, `GET /contracts/latest` (thêm ngoài đặc tả), `GET /metrics` và `GET /health` (hai đường này không cần token). Các phản hồi về Gold đọc đúng version ghi trong `manifests/latest.json`, không đọc version Delta mới nhất. Mẫu JSON nằm trong [docs/samples/pipeline/](samples/pipeline/).

Metrics gồm `day28_pipeline_steps_total{step,outcome}` (outcome là `ok`, `failed` hoặc `error`), `day28_pipeline_gold_version`, `day28_pipeline_published_seconds`, `day28_pipeline_cdc_delay_seconds`, `day28_pipeline_contract_failures_total{check}`, `day28_pipeline_cdc_quarantined_total`, `day28_pipeline_bronze_rows_total` và `day28_pipeline_step_seconds`. Riêng bước bronze luôn ghi `ok` khi chạy xong, kể cả lúc không có sự kiện, nên Nam dùng được làm nhịp tim cho alert `PipelineStalled`.

## Qdrant `docs` cho MCP Knowledge

Mỗi point là một đoạn của tài liệu. Payload có `doc_id`, `chunk`, `chunk_text`, `title`, `category`, `min_role`, `content` (toàn văn tài liệu) và `revision`. Mô hình được huấn luyện với 128 token: khi đo trên 8 câu hỏi chính sách, cắt đoạn đưa tài liệu đúng lên hạng 1 cho 8/8 câu, còn một vector cho cả tài liệu chỉ được 6/8 (chi tiết trong `evidence/cp3-lakehouse.txt`).

Tìm kiếm nên gộp theo tài liệu và lọc vai trò ngay trong truy vấn:

```json
POST /collections/docs/points/search/groups
{"vector": [...384 số từ alias embed...], "group_by": "doc_id", "group_size": 1, "limit": 5,
 "with_payload": true,
 "filter": {"must": [{"key": "min_role", "match": {"any": ["viewer", "analyst"]}}]}}
```

Đọc `result.groups[i].hits[0].payload`. `get_document(doc_id)` lấy `content` của bất kỳ point nào có `doc_id` đó.

## Case chấp nhận 1–3

`tests/cases/crm_lookup.py`, `gold_revenue_lineage.py` và `policy_grounded.py` theo giao diện `check(lab)` của `tests/run_acceptance.py`. Giá trị đối chiếu được đọc độc lập trong `tests/cases/_data_truth.py`:
- `crm.accounts` qua psql;
- `/facts` của pipeline, đối chiếu thêm với `serving.account_features` và SQL tổng đơn `confirmed`+`paid` trên nguồn;
- tài liệu đứng đầu khi tìm trên Qdrant, kèm các con số trong tài liệu đó.

Khách được chọn ngẫu nhiên, không hardcode. Bộ chạy có thể đọc thêm `ACCEPTANCE_PIPELINE_URL`, `ACCEPTANCE_LITELLM_URL`, `ACCEPTANCE_QDRANT_URL`; nếu không đặt thì dùng cổng localhost mặc định.

## Giới hạn đã biết

- `vllm-embedding` cần `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` để giữ `--max-model-len 512`. Không có biến này, vLLM 0.35 từ chối khởi động vì mô hình khai báo 128 token.

- Pipeline dùng tài khoản root của MinIO, chưa có user S3 riêng.
- Envelope sai được đưa vào `quarantine/cdc`. Sự kiện CDC tới sau vẫn được xử lý bình thường.
- Topic Kafka bị tạo lại (volume Kafka mới nhưng MinIO giữ dữ liệu cũ) được nhận ra khi offset cao nhất nhỏ hơn vị trí đã đọc; khi đó bronze đọc lại từ đầu.
