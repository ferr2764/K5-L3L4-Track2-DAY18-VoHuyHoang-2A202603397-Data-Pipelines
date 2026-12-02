# Báo cáo cá nhân - Lab 18

## 1. Thông tin

- Họ và tên: Võ Huy Hoàng
- MSSV: 2A202603397
- Lớp: L3 - Track 2 - H201
- Repo bài nộp: https://github.com/ferr2764/K5-L3L4-Track2-DAY18-VoHuyHoang-2A202603397-Data-Pipelines
- Commit được nộp: 16b5766bef0a63cc68aeb1d0d963f0ab2a30a074
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows (win32), `pytest-8.4.2`, `pluggy-1.7.0`

## 2. Tóm tắt cách làm

Lab 18 thực hiện mô phỏng luồng **CDC -> Transactional Outbox -> Kafka -> Sink** trên dữ liệu vận đơn LogiX-VN trong [lab/src/template.py](../../lab/src/template.py):
- M1 (Delete Visibility): Đối chiếu giữa `extract_nightly_batch` và `read_cdc_events` trên `SourceDatabase`.
- M2 (Transactional Outbox): Ghi đồng thời `cod_shipments` và `outbox_events` trong một ACID transaction, sau đó định tuyến sự kiện theo `aggregatetype` và `aggregateid`.
- M3 (Crash-and-Replay Proof): Chạy 4 lượt đối chứng (`merge` không crash, `merge` có crash/replay, `append` không crash, `append` có crash/replay) với cơ chế *at-least-once* (ghi sink trước khi commit offset).
- M4 (Replication Slot Hygiene): Mô phỏng dừng connector khiến WAL lag tăng vượt ngưỡng và phục hồi bằng Heartbeat hoặc Drop Slot + Reclaim WAL.
- M5 (Schema Evolution BACKWARD): Kiểm tra tương thích ngược khi nâng cấp schema trên `LocalSchemaRegistry`.

Giới hạn mô phỏng: Engine sử dụng SQLite và cấu trúc dữ liệu cục bộ để mô phỏng WAL, replication slot, Kafka broker và Schema Registry; không thay thế hoàn toàn một cụm Postgres/Debezium/Kafka phân tán trong production.

## 3. Kết quả và bằng chứng

- Mã nguồn bài làm: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log kiểm thử Core (10/10 PASSED): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- Log kiểm thử Edge Cases & Frozen (18/18 PASSED): [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
- Kiểm tra file khóa: `python lab/tools/check_frozen.py` -> `FROZEN OK: 17/17 protected files match.`

### M1 - Delete Visibility
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` -> **2/2 PASSED**
- **Kết quả quan sát:**
  - Nightly Batch không thấy vận đơn đã xóa cứng `LX-DEL-001` (`batch_saw_delete=False`) và không thấy trạng thái trung gian `DELIVERY_FAILED` của `LX-HOP-001` (`batch_saw_intermediate_failed=False`).
  - Log-based CDC ghi nhận đủ chuỗi trạng thái `IN_TRANSIT` -> `DELIVERY_FAILED` -> `COD_COLLECTED`, đồng thời phát sự kiện `op="d"` và bản ghi tombstone (`value=None`) cho `LX-DEL-001` (`tombstones=1`).

### M2 - Transactional Outbox
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` -> **3/3 PASSED**
- **Kết quả quan sát:**
  - Khi `fail_after_order=False`, cả `cod_shipments` và `outbox_events` đều được commit cùng lúc.
  - Khi `fail_after_order=True`, `RuntimeError` được ném ra trong khối `with db.transaction():` làm rollback cả hai bảng, triệt tiêu lỗi Dual Write.
  - `route_outbox_event` định tuyến đúng topic `logix.outbox.event.Shipment`, key là `aggregateid` và giữ nguyên `headers` (`event_id`, `event_type`).

### M3 - Crash-and-Replay Proof
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` -> **2/2 PASSED**
- **Kết quả 4 lượt đối chứng trên `logix_cod_events.jsonl`:**
  1. **Golden Run (`merge`, không crash):** 5 dòng, tổng `2,650,000 VND`.
  2. **Merge Crash & Replay (`merge`, crash sau 4 thông điệp trước khi commit offset):** Sau khi bắt `SimulatedCrashError` và replay từ offset chưa commit, kết quả vẫn là **5 dòng, `2,650,000 VND`**, `SHA-256` khớp 100% Golden Run (`merge_matches_golden=True`).
  3. **Append Baseline (`append`, không crash):** 12 dòng (do append lưu cả các bản ghi cập nhật).
  4. **Append Crash & Replay (`append`, crash sau 4 thông điệp):** Tăng từ 12 lên **16 dòng** (`replay_extra_rows = 4`), làm sai lệch dữ liệu (`append_corrupted=True`).

### M4 - Replication Slot Hygiene
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` -> **1/1 PASSED**
- **Kết quả quan sát:**
  - Khi `pause_connector` và ghi 12 sự kiện nhiễu (`4096` bytes/sự kiện), lag vượt ngưỡng `32,768` bytes (`alert_triggered=True`).
  - Phục hồi bằng `resume_connector` + `emit_heartbeat` đưa lag về `0` (`lag_after_hb=0`).
  - Phục hồi dài hạn bằng `drop_replication_slot` + `reclaim_wal` đưa `total_retained_wal_bytes()` về `0`.

### M5 - Schema Evolution BACKWARD
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` -> **2/2 PASSED**
- **Kết quả quan sát:**
  - Schema `v1` và `v2` (thêm cột mới có `default`) được chấp nhận và đăng ký version mới.
  - Schema `v3` (thêm cột `required=True` không có `default`) và `v4` (đổi `type` của trường cũ) bị từ chối với danh sách `breaking_fields` và `reasons` cụ thể, không làm tăng version trong registry.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)
- Đã bỏ qua phần thực hành mở rộng Docker/dbt.

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong `consume_batch_with_sink`, thực hiện ghi vào `sink` trước khi gọi `broker.commit_offset(...)`, và không đặt `commit_offset` trong khối `finally`.
- **Đánh đổi:** Đảm bảo ngữ nghĩa *at-least-once* - nếu consumer crash giữa batch, dữ liệu chưa commit offset sẽ được replay lại. Điều này đòi hỏi sink phải có cơ chế idempotent (`merge`/upsert kèm kiểm tra LSN và delete watermark) để tránh nhân đôi dữ liệu như ở `append` sink.
- **So sánh với production:** Trong production (Debezium + Kafka + ClickHouse/BigQuery/Postgres), offset được quản lý bởi Kafka Connect/Consumer Group coordinator và sink thường dùng `MERGE` hoặc `ReplacingMergeTree` thay vì SQLite cục bộ.

## 5. Khó khăn và cách xử lý

1. **Lỗi `TypeError: LocalKafkaBroker.__init__() got an unexpected keyword argument 'num_partitions'`:** Do khởi tạo `LocalKafkaBroker(num_partitions=6)` trong M3. Đã sửa thành `LocalKafkaBroker()` theo đúng định nghĩa trong `pipeline_engine.py`.
2. **Lỗi `KeyError: 'merchant_id'` khi gọi `upsert_shipment` / `append_shipment`:** Dữ liệu trong `logix_cod_events.jsonl` và chữ ký hàm của `CodSinkTable` sử dụng `depot_id` (5 tham số: `shipment_id, depot_id, cod_amount_vnd, status, lsn`). Đã kiểm tra lại `pipeline_engine.py` và sửa đúng tham số, sau đó chạy lại `pytest` đạt 10/10.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo `docs/RUBRIC.md`:** Đã hoàn thành đầy đủ CP0–CP5; `check_frozen.py` đạt `17/17`, autograder đạt `10/10`, edge cases & frozen tests đạt `18/18`.
- **Sử dụng AI:** Sử dụng trợ lý AI để hướng dẫn đọc cấu trúc repo, giải thích các TODO 1–7, hỗ trợ gỡ lỗi `LocalKafkaBroker` và `CodSinkTable`. Toàn bộ mã nguồn đã được tự chạy kiểm chứng thực tế qua `python lab/src/template.py` và `pytest` tại máy cá nhân.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn trong repo: `README.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/SUBMISSION.md`.
