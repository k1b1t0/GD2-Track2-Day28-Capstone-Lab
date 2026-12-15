# Capstone Day 28 · Trợ lý dữ liệu nội bộ

Nền tảng trợ lý dữ liệu nội bộ chạy bằng Docker Compose: Postgres (+pgvector, CDC Debezium), Kafka, MinIO (Delta Lake Bronze/Silver/Gold + ODCS Data Contract + OpenLineage), Airflow, vLLM Embedding + Qdrant, LiteLLM Gateway, 3 MCP Server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), A2A `research-agent`, `sandbox-runner`, `agent-api` (FastAPI + LangGraph + Postgres checkpoint), Prometheus + Grafana + Langfuse.

## Chạy từ máy trống (<= 10 lệnh)

```bash
# 1. Sinh file .env ngẫu nhiên và tạo mẫu .llm.env (không commit)
make init-env

# 2. Điền API key và model vào .llm.env (ví dụ openai/gpt-4o-mini hoặc openrouter/anthropic/claude-3-5-haiku)
#    nano .llm.env

# 3. Tải mô hình embedding 384 chiều về ./models (chỉ 1 lần)
make models

# 4. Dựng toàn bộ hệ thống, nạp dữ liệu mẫu và chờ sẵn sàng
make up

# 5. Kiểm tra nhanh hạ tầng & dữ liệu (không cần LLM key)
make verify

# 6. Chạy bộ test chấp nhận 10 case (cần LLM key trong .llm.env)
make test
```

Các lệnh tiện ích khác: `make status`, `make stop`.

## Bảng cổng (tất cả bind `127.0.0.1`)

| Service | Cổng | Mục đích |
|---|---|---|
| `agent-api` | `127.0.0.1:28101` | API chính (`/chat`, `/chat/resume`, `/auth/login`, `/tools/call`) |
| `airflow-webserver` | `127.0.0.1:28102` | Giao diện Airflow (`cdc_lakehouse`, `docs_qdrant`) |
| `minio` | `127.0.0.1:28103` / `28104` | S3 API / MinIO Console |
| `grafana` | `127.0.0.1:28105` | Dashboard quan sát & SLO (>= 12 panel) |
| `prometheus` | `127.0.0.1:28106` | Metrics & Alert rules |
| `qdrant` | `127.0.0.1:28107` | Vector DB tài liệu chính sách |
| `litellm` | `127.0.0.1:28108` | LLM & Embedding Gateway |
| `langfuse-web` | `127.0.0.1:28109` | Trace LLM & Agent |
| `research-agent` | `127.0.0.1:28111` | A2A Policy Research Agent |
| `mcp-data` | `127.0.0.1:28112` | MCP Server dữ liệu CRM/ERP/Gold/Lineage |
| `mcp-knowledge` | `127.0.0.1:28113` | MCP Server tìm kiếm tài liệu Qdrant |
| `mcp-actions` | `127.0.0.1:28114` | MCP Server tạo yêu cầu hạn mức idempotent |
| `connect` | `127.0.0.1:28115` | Debezium Kafka Connect REST API |
| `pipeline` | `127.0.0.1:28116` | Lakehouse Pipeline API (Delta + DuckDB) |

## Tài liệu chi tiết

- Kiến trúc & dịch vụ: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md)
- Dữ liệu & API: [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md), [docs/CONFIRMED-REVENUE.md](docs/CONFIRMED-REVENUE.md)
- Thành viên & phân vai: [TEAM.md](TEAM.md)
- Báo cáo nhóm: [submission/REPORT.md](submission/REPORT.md)
