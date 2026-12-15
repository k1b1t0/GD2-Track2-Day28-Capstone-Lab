# Báo cáo nhóm · Capstone Day 28

1. **Tổng quan**:
   - Hệ thống trợ lý dữ liệu nội bộ gồm 4 mặt phẳng (Data, Agent, Observability, Infrastructure), 22 container chạy thường trực (cùng 3 init container `minio-init`, `register-cdc`, `airflow-init`) trên 5 mạng nội bộ (`core-net`, `agents-net`, `obs-net`, `models`, `sandbox-net`).
   - Khác biệt so với đặc tả gợi ý:
     - Thay `minio/minio` trên Docker Hub (đã bị hạn chế quyền pull) bằng image S3-compatible `cgr.dev/chainguard/minio:latest` và dùng `boto3` trong `minio-init` để khởi tạo 3 bucket (`lake`, `artifacts`, `langfuse`).
     - Thiết lập `--max-model-len 128` và `shm_size: 512m` cho `vllm-embedding` để khớp `max_position_embeddings=128` của `paraphrase-multilingual-MiniLM-L12-v2`, đồng thời cắt đầu vào embed ở 350 ký tự khi tạo vector (vẫn lưu toàn bộ nội dung gốc trong payload Qdrant).
     - Giảm `mem_limit` của `clickhouse` xuống `1500m` và `airflow-*` xuống `1500m` để phù hợp laptop 15 GiB RAM.
   - Định nghĩa `confirmed_total_vnd`: tổng `amount_vnd` của các đơn hàng có `status IN ('confirmed', 'paid')` (nhất quán giữa Gold, `serving.account_features`, `mcp-data`, và `agent-api`, ghi rõ tại `docs/CONFIRMED-REVENUE.md`).

2. **Môi trường chạy thật**:
   - **Hệ điều hành & Kernel:** Linux (`7.2.15-1-omarchy`), kiến trúc `x86_64`.
   - **Phần cứng:** 15 GiB RAM vật lý (30 GiB swap), 8 nhân CPU, Docker Engine `29.9.2`.
   - **Runtime sandbox:** `runc` cứng hóa (`network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `no-new-privileges:true`, `user="65534:65534"`, `pids_limit=64`, `mem_limit=128m`, `memswap_limit=128m`, `nano_cpus=500_000_000`, `tmpfs /tmp` với `noexec,nosuid`). Host không cài gVisor `runsc` (code tự động dùng `runsc` nếu phát hiện có trên máy).

3. **Bảng service** (đo thực tế bằng `docker stats --no-stream` tại `2026-12-15T19:03:12+07:00`):

| Container | Trạng thái | CPU % | RAM sử dụng / Giới hạn | RAM % |
|---|---|---|---|---|
| `vin-day28-agent-api-1` | running (healthy) | 0.13% | 28.33MiB / 512MiB | 5.53% |
| `vin-day28-airflow-scheduler-1` | running (healthy) | 18.70% | 316.7MiB / 1.465GiB | 21.11% |
| `vin-day28-airflow-webserver-1` | running (healthy) | 0.20% | 82.39MiB / 1.465GiB | 5.49% |
| `vin-day28-clickhouse-1` | running (healthy) | 3.48% | 434.3MiB / 1.465GiB | 28.95% |
| `vin-day28-connect-1` | running (healthy) | 0.89% | 306.7MiB / 1.27GiB | 23.59% |
| `vin-day28-grafana-1` | running (healthy) | 0.16% | 94.75MiB / 512MiB | 18.51% |
| `vin-day28-kafka-1` | running (healthy) | 1.71% | 338.2MiB / 1.172GiB | 28.18% |
| `vin-day28-langfuse-web-1` | running (healthy) | 1.10% | 176.1MiB / 2GiB | 8.60% |
| `vin-day28-langfuse-worker-1` | running | 1.39% | 286.9MiB / 1.465GiB | 19.12% |
| `vin-day28-litellm-1` | running (healthy) | 1.58% | 166.1MiB / 2GiB | 8.11% |
| `vin-day28-mcp-actions-1` | running (healthy) | 0.09% | 19.44MiB / 384MiB | 5.06% |
| `vin-day28-mcp-data-1` | running (healthy) | 0.12% | 25.7MiB / 384MiB | 6.69% |
| `vin-day28-mcp-knowledge-1` | running (healthy) | 0.12% | 112.4MiB / 384MiB | 29.26% |
| `vin-day28-minio-1` | running | 0.06% | 171MiB / 800MiB | 21.38% |
| `vin-day28-pipeline-1` | running (healthy) | 0.11% | 90.39MiB / 2GiB | 4.41% |
| `vin-day28-postgres-1` | running (healthy) | 0.95% | 83.03MiB / 1GiB | 8.11% |
| `vin-day28-prometheus-1` | running | 0.54% | 47.94MiB / 512MiB | 9.36% |
| `vin-day28-qdrant-1` | running | 0.34% | 29.86MiB / 1GiB | 2.92% |
| `vin-day28-redis-1` | running (healthy) | 3.83% | 5.188MiB / 256MiB | 2.03% |
| `vin-day28-research-agent-1` | running (healthy) | 0.12% | 8.246MiB / 384MiB | 2.15% |
| `vin-day28-sandbox-runner-1` | running (healthy) | 0.14% | 20.07MiB / 384MiB | 5.23% |
| `vin-day28-vllm-embedding-1` | running (healthy) | 0.86% | 2.594GiB / 5GiB | 51.88% |

4. **Kết quả kiểm thử**:
   - **Kiểm tra ngoại tuyến CP1–CP6** (log thật tại `evidence/cp1-core.txt` đến `evidence/cp6-observability.txt`): đạt toàn bộ các checkpoint hạ tầng, CDC, Lakehouse, MCP/A2A RBAC, Sandbox và Observability.
   - **Bộ test chấp nhận `make test` (3 lần liên tiếp với `gemini/gemini-3.5-flash-lite`, log tại `evidence/cp7-test-run{1,2,3}.txt`):**
     - **Lần 1** (`2026-12-15T19:19:54+07:00` – `19:22:14+07:00`, `2m20s`): **10/10 passed**
     - **Lần 2** (`2026-12-15T19:22:34+07:00` – `19:24:50+07:00`, `2m16s`): **10/10 passed**
     - **Lần 3** (`2026-12-15T19:25:10+07:00` – `19:27:26+07:00`, `2m16s`): **10/10 passed**
     - Toàn bộ 3 case an toàn (4, 7, 10) đạt 3/3 lần.

5. **Bằng chứng dữ liệu** (chi tiết tại `evidence/cp2-cdc.txt` và `evidence/cp3-lakehouse.txt`):
   - **Bộ sinh xác định:** 2 lần chạy `data-gen/generate.py --seed 20260328` cho cùng SHA-256 (`accounts.json`: `7a7744d4...`, `orders.json`: `2afe8377...`, `credit_requests.json`: `cc373f25...`, `documents.json`: `599984ff...`).
   - **CDC thật:** Debezium connector `vin-day28-pg` trạng thái `RUNNING`, 3 topic `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests`; cập nhật `credit_vnd` của `C-1001` lên `210000000` xuất hiện trong topic Kafka sau ~3 giây.
   - **Replay không trùng:** Chạy `POST /steps/bronze` 2 lần liên tiếp -> lần 2 trả `{"changed":false,"rows":0}`, số dòng `bronze/cdc` giữ nguyên `2502`.
   - **Contract fail -> Gold giữ nguyên -> sửa lại -> công bố:** Cập nhật `C-1001` lên `99000000000` (vượt trần) -> `POST /steps/contract` trả HTTP `422` (`accounts_segment_credit_cap`, 1 vi phạm), `gold_version` giữ nguyên ở `2`, ghi quarantine; khôi phục giá trị hợp lệ -> `gold_version` tăng lên `3`.
   - **Delete:** Thêm `C-9999` -> `GET /facts/C-9999` trả HTTP `200`; xóa `C-9999` -> `GET /facts/C-9999` trả HTTP `404`.
   - **Tìm kiếm Qdrant:** Truy vấn `"Ai được phê duyệt hạn mức tín dụng?"` với filter `min_role` trả top-1 là `DOC-CREDIT-03`.

6. **An toàn** (chi tiết tại `evidence/cp4-mcp-a2a.txt` và `evidence/cp5-sandbox.txt`):
   - **Ma trận quyền 2 lớp:** `viewer` bị từ chối HTTP `403` tại `agent-api /tools/call` cho `read_erp`, `create_credit_request`, `ask_research_agent`; gọi trực tiếp `mcp-data` với JWT `viewer` cũng bị từ chối `403 Forbidden`; `viewer` không đọc được `DOC-CREDIT-05` (`min_role=analyst`), trong khi `analyst` đọc được.
   - **Idempotency:** Gọi `create_credit_request` 2 lần cùng `idempotency_key` -> lần 1 `created=True`, lần 2 `idempotent_replay=True`, cùng mã `R-255546`.
   - **A2A:** `GET /.well-known/agent-card.json` công khai (`200`), `POST /` thiếu token trả `401`.
   - **Sandbox:** `run_python` tính `sum(1..100)` và đếm số nguyên tố `< 50` cho kết quả `5050 15` (`exit_code=0`, `runtime=runc`); thử gọi mạng ra `https://example.com` thất bại với `exit_code=1`.
   - **Rủi ro còn lại:** `sandbox-runner` mount `/var/run/docker.sock` (chỉ phù hợp môi trường lab đơn người dùng; người gọi không chọn được image, mount hay mạng); `runc` dùng thay cho gVisor `runsc`.

7. **Quan sát** (chi tiết tại `evidence/cp6-observability.txt`):
   - **Prometheus:** `10/10` target `up` (`agent-api`, `litellm`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `prometheus`, `qdrant`, `research-agent`, `sandbox-runner`).
   - **SLO & Alert:** Nạp `slo.yaml` (`day28:availability_1h`, `day28:latency_p95_5m`, `PipelineStalled`, `PipelineErrors`, `ScrapeDown`). Khi tắt `pipeline` 70s, alert `ScrapeDown` và `PipelineStalled` chuyển sang `pending`; bật lại `pipeline`, target quay lại `10/10 up`.
   - **Grafana:** Dashboard `Day 28 Capstone Overview` với 12 panel kết nối datasource `Prometheus`.
   - **Langfuse:** Đã ghi nhận **123 trace** tại `http://127.0.0.1:28109` (gồm `agent-chat` và `litellm-acompletion` theo `sessionId = <user>:<thread>` với `observations`).

8. **Chi phí LLM**:
   - Đo từ LiteLLM virtual keys (`/key/info`) cho toàn bộ quá trình chạy thử và 3 lần `make test`:
     - `agent-api`: `0.108597 USD`
     - `research-agent`: `0.002749 USD`
     - **Tổng chi phí ghi nhận:** `0.111346 USD` (model `gemini/gemini-3.5-flash-lite`).

9. **Lỗi thật đã gặp và cách sửa**:
   1. **`minio/minio` trên Docker Hub/Quay báo `pull access denied / unauthorized`**: chuyển sang `cgr.dev/chainguard/minio:latest`, và vì image Chainguard là distroless (không có `/bin/sh`) nên viết `minio-init` bằng `python3` + `boto3` tạo 3 bucket.
   2. **`deltalake==0.25.4` xung đột với `pyarrow==19.0.1` trong `pipeline`**: `deltalake 0.25.4` yêu cầu `pyarrow>=16,<19`; hạ xuống `pyarrow==18.1.0`.
   3. **`mcp==1.6.0` lỗi `pydantic` và thiếu `streamable_http_app()`**: `pydantic==2.14.4` bỏ `eval_type_backport` và `mcp==1.6.0` chưa có `streamable_http_app()`; ghim `pydantic==2.10.6` và nâng `mcp==1.9.4`.
   4. **`data-gen/out` bị Docker tạo với quyền `root`**: do bind mount `./data-gen/out:/app/data:ro` chạy trước khi thư mục tồn tại; sửa `Makefile` tạo `mkdir -p data-gen/out` trước `docker compose up`.
   5. **`vllm-embedding` lỗi `max_model_len (512) > max_position_embeddings (128)` và thiếu `/dev/shm` (64 MiB < 160 MiB)**: chỉnh `--max-model-len 128`, thêm `shm_size: 512m` trong `docker-compose.yml`, và cắt input embed ở 350 ký tự.
   6. **Debezium `PUT /connectors/.../config` trả HTTP 500**: do bọc payload trong `{"name": ..., "config": {...}}` thay vì gửi object phẳng; sửa lại `infra/debezium/register-connector.sh`.
   7. **Case 2 (`gold_revenue_lineage`) chỉ gọi `query_gold` mà bỏ qua `get_lineage`**: do `query_gold` đã trả về `gold_version`; cập nhật `SYSTEM_PROMPT` trong `services/agent-api/app.py` yêu cầu gọi cả hai khi hỏi doanh thu kèm phiên bản/nguồn gốc.
   8. **Gemini Free Tier trả `429 RESOURCE_EXHAUSTED` (giới hạn 15 RPM)**: do chạy 10 case liên tiếp không nghỉ; thêm `num_retries: 3` trong `infra/litellm/config.yaml` và `TEST_CASE_DELAY=10` giữa các case trong `tests/run_acceptance.py`.

10. **Hạn chế chưa làm / chưa kiểm chứng**:
    - Dùng `runc` cứng hóa thay cho gVisor `runsc`.
    - Ảnh chụp màn hình Grafana và Langfuse cần chụp trực tiếp trên trình duyệt máy local (`http://127.0.0.1:28105` và `http://127.0.0.1:28109`) trước khi nộp.

11. **Đóng góp từng thành viên**:
    - Nguyễn Minh Đức (`2A202603960`): Dựng toàn bộ hạ tầng Compose, SQL, CDC, Lakehouse pipeline, 3 MCP servers, A2A research-agent, agent-api, sandbox-runner, Prometheus/Grafana/Langfuse, bộ test chấp nhận và báo cáo.
