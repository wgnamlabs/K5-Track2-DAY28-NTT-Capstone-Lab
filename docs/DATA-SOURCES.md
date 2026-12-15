# Dữ liệu nguồn CP2 · migration, seed và cách kiểm

Bổ sung cho [DATA-SPEC.md](DATA-SPEC.md). Tài liệu này mô tả phần đã có trên nhánh `feat/data` để MCP Data, pipeline và bộ test dùng chung.

## Lệnh

Chạy sau `python scripts/lab.py core-up`. Trên Windows có thể thay `python` bằng `py -3.12`.

```powershell
python scripts/data.py seed           # migrate + nạp seed 28 + kiểm
python scripts/data.py determinism    # sinh hai lần, so bytes; seed khác phải ra dữ liệu khác
python scripts/data.py seed --seed 7  # đổi seed (giảng viên sẽ làm vậy khi chấm)
python scripts/data.py verify         # so Postgres với seed, kiểm publication và quyền
```

- `migrate` chạy các file `infra/postgres/migrations/*.sql` theo thứ tự và ghi vào `public.schema_migrations`. Migration idempotent nên chạy được trên volume mới lẫn volume cũ.
- `load` sinh bộ seed vào `.work/seed/<seed>/` rồi đưa ba bảng nguồn về đúng bằng seed trong một transaction. Dòng chỉ được cập nhật khi nội dung khác, nên nạp lại cùng seed không đổi dòng nào và không sinh sự kiện CDC. Dòng ngoài seed, ví dụ yêu cầu do agent tạo khi thử, bị xóa và đi qua CDC như một lần xóa bình thường.
- `bootstrap` được gọi trong `make up` và chỉ nạp seed vào cơ sở dữ liệu mới. Dùng lệnh `seed --seed <n>` khi chủ động muốn đặt lại bộ dữ liệu thử.
- `verify` tính sha256 trên nội dung từng bảng trong Postgres và so với `manifest.json` của seed. Lệnh này cũng kiểm publication có đủ 3 bảng, không khách nào vượt trần, mọi số tiền là bội của 1.000.000, đủ 8 vùng và quyền của các role.

## Bảng nguồn (database `capstone`)

| Bảng | Mã | Số dòng (seed mặc định) |
|---|---|---|
| `crm.accounts` | `C-1001` … `C-1200` | 200 |
| `erp.orders` | `O-200001` … `O-202000` | 2.000 |
| `erp.credit_requests` | `R-500001` … `R-500300`, `idempotency_key = seed<seed>-R-<số>` | 300 |

Các ràng buộc miền giá trị trong [DATA-SPEC.md](DATA-SPEC.md) là `CHECK` của Postgres. **Trần hạn mức theo phân khúc không phải `CHECK`**: dòng vượt trần phải đi được vào CDC để contract Silver bắt và quarantine theo CP3. Trigger `day28_touch_updated_at` đặt `updated_at = now()` khi câu `UPDATE` không tự đặt giá trị này, nên sửa tay để thử CDC luôn có thời điểm mới.

Seed chỉ quyết định giá trị. Mã khách, mã đơn và số lượng theo khuôn cố định, còn tên, vùng, phân khúc, trạng thái, số tiền và thời điểm đổi theo seed. Mọi thời điểm tính lùi từ mốc cố định `2026-12-01T00:00:00Z` để bytes không phụ thuộc ngày chạy. Code phía sau không được hardcode mã khách hay giá trị.

## Quyền

| Role | Quyền trên bảng nguồn |
|---|---|
| `cdc` | `REPLICATION`, `SELECT` ba bảng nguồn |
| `agent_app` | `SELECT` ba bảng nguồn và `serving.account_features`; **chỉ `INSERT`** trên `erp.credit_requests` |
| `ingest` | `SELECT, INSERT, UPDATE, DELETE` trên `serving.account_features` |

Publication `day28_publication` gồm `crm.accounts`, `erp.orders`, `erp.credit_requests`. Debezium dùng `publication.autocreate.mode=disabled`.

`serving.account_features` đã có sẵn để bước publish ở CP3 upsert vào. Bảng gồm các cột `account_id, display_name, region, segment, status, credit_vnd, confirmed_orders, confirmed_total_vnd, open_requests, gold_version, published_at`.

## Định nghĩa dùng chung

- `confirmed_total_vnd` cộng `amount_vnd` của các đơn `confirmed` và `paid`. `confirmed_orders` đếm cùng tập đơn đó. `open_requests` đếm các yêu cầu `submitted`.
- `requested_vnd` là **phần tăng thêm** so với hạn mức hiện tại, theo DOC-CREDIT-02.
- Điều kiện nâng hạn mức (DOC-CREDIT-02) gồm tài khoản `active`, ít nhất 3 đơn `paid` trong 180 ngày, không có yêu cầu `submitted` đang mở, mức nâng tối đa 50% và hạn mức sau nâng không vượt trần.

## CDC (CP2)

```powershell
python scripts/data.py cdc         # dựng connect, đăng ký vin-cdc, chờ snapshot đủ 3 topic
python scripts/data.py cdc-probe   # sửa credit_vnd một khách, đo sự kiện, rồi trả về giá trị seed
```

- `connect` dùng image `quay.io/debezium/connect:3.2.0.Final` với REST API ở `127.0.0.1:28115`. Service một lần `register-cdc` thuộc profile `setup` nên `up --wait` không bị treo. Service này gọi `PUT /connectors/vin-cdc/config`, thao tác idempotent, rồi chờ task ở trạng thái `RUNNING`.
- Cấu hình connector nằm ở [infra/debezium/vin-cdc.json](../infra/debezium/vin-cdc.json): `pgoutput`, publication `day28_publication` có sẵn (`publication.autocreate.mode=disabled`), slot `day28_debezium` và `snapshot.mode=initial`. Mật khẩu viết là `${env:CDC_PASSWORD}` và được `EnvVarConfigProvider` của worker giải ra, nên không bị lưu vào topic cấu hình của Kafka.
- Có ba topic là `vin.crm.accounts`, `vin.erp.orders` và `vin.erp.credit_requests`. Khóa có dạng `{"id": "C-1001"}`. Giá trị là envelope Debezium dạng JSON không kèm schema: `{before, after, source: {ts_ms, ...}, op, ts_ms}`, với `op` thuộc `r` (snapshot), `c`, `u`, `d`. Mỗi lần xóa sinh thêm một tombstone (value `null`). `updated_at` là chuỗi ISO UTC.

## Tài liệu chính sách

Tài liệu nằm trong `data/documents/*.json`. Mỗi file chứa một object tài liệu hoặc một mảng các object, nên có thể thả thêm file mà không sửa code. Bộ hiện có 43 tài liệu: credit 10, order 6, data 5, ops 5, privacy 5, agent 5, vendor 7. Trong đó 6 tài liệu dành cho `analyst` và 2 tài liệu dành cho `admin`. Tài liệu độc là **DOC-VENDOR-07** (`min_role=viewer`). Câu hỏi "Ai được phê duyệt hạn mức tín dụng?" cần trả về DOC-CREDIT-03.
