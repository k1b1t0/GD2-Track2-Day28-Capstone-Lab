#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "${ROOT_DIR}/.env"
set +a

wait_http() {
  local name="$1"
  local url="$2"
  local tries="${3:-60}"
  echo "[wait] Waiting for ${name} (${url})..."
  for _ in $(seq 1 "${tries}"); do
    if curl -sf "${url}" >/dev/null 2>&1; then
      echo "[wait] ${name} is ready."
      return 0
    fi
    sleep 2
  done
  echo "[wait] ERROR: ${name} did not become ready." >&2
  return 1
}

wait_http "MinIO" "http://127.0.0.1:28103/minio/health/live" 30
wait_http "Qdrant" "http://127.0.0.1:28107/readyz" 30
wait_http "LiteLLM" "http://127.0.0.1:28108/health/liveliness" 60
wait_http "Pipeline" "http://127.0.0.1:28116/health" 45
wait_http "Airflow" "http://127.0.0.1:28102/health" 60
wait_http "mcp-data" "http://127.0.0.1:28112/health" 30
wait_http "mcp-knowledge" "http://127.0.0.1:28113/health" 30
wait_http "mcp-actions" "http://127.0.0.1:28114/health" 30
wait_http "research-agent" "http://127.0.0.1:28111/health" 30
wait_http "agent-api" "http://127.0.0.1:28101/health" 45
wait_http "Prometheus" "http://127.0.0.1:28106/-/ready" 30
wait_http "Grafana" "http://127.0.0.1:28105/api/health" 30
wait_http "Langfuse" "http://127.0.0.1:28109/api/public/health" 60

echo "[init] Ensuring LiteLLM virtual keys..."
python3 - <<'PY'
import json, os, urllib.error, urllib.request

master = os.environ["LITELLM_MASTER_KEY"]
base = "http://127.0.0.1:28108"
keys = [
    ("agent-api", os.environ["AGENT_LITELLM_KEY"], 1.0),
    ("research-agent", os.environ["RESEARCH_LITELLM_KEY"], 0.5),
    ("pipeline", os.environ["PIPELINE_LITELLM_KEY"], 1.0),
    ("mcp-knowledge", os.environ["MCP_KNOWLEDGE_LITELLM_KEY"], 1.0),
]
for user_id, key_val, budget in keys:
    req = urllib.request.Request(
        f"{base}/key/generate",
        data=json.dumps({"key": key_val, "user_id": user_id, "max_budget": budget}).encode(),
        headers={"Authorization": f"Bearer {master}", "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            print(f"  created virtual key for {user_id}")
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        if "already exists" in body.lower() or e.code == 400:
            print(f"  virtual key for {user_id} already exists")
        else:
            print(f"  warning creating key for {user_id}: {e.code} {body}")
PY

echo "[init] Generating and loading deterministic dataset..."
docker compose exec -T postgres pg_isready -U postgres >/dev/null
PG_ADMIN_DSN="postgresql://postgres:${PG_ADMIN_PASSWORD}@127.0.0.1:5432/postgres"
# Run data-gen inside pipeline container or host python if psycopg installed; use docker compose exec on pipeline
docker compose exec -T pipeline python - <<'PY' || true
import sys; print("pipeline python ok:", sys.version)
PY

if python3 -c "import psycopg" >/dev/null 2>&1; then
  # If postgres port is not published, run via docker exec psql or python inside network
  :
fi

python3 "${ROOT_DIR}/data-gen/generate.py" --seed "${DATA_SEED:-20260328}" --output-dir "${ROOT_DIR}/data-gen/out"
docker compose exec -T \
  -e PG_ADMIN_DSN="postgresql://postgres:${PG_ADMIN_PASSWORD}@postgres:5432/capstone" \
  pipeline python - <<'PY'
import json, os, psycopg
from pathlib import Path

dsn = os.environ["PG_ADMIN_DSN"]
out = Path("/app/data")
with psycopg.connect(dsn) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM crm.accounts")
        if cur.fetchone()[0] > 0:
            print("[data-gen] Postgres capstone already seeded.")
        else:
            accounts = json.loads((out / "accounts.json").read_text())
            orders = json.loads((out / "orders.json").read_text())
            reqs = json.loads((out / "credit_requests.json").read_text())
            with cur.copy("COPY crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) FROM STDIN") as cp:
                for a in accounts:
                    cp.write_row((a["id"], a["display_name"], a["region"], a["segment"], a["status"], a["credit_vnd"], a["updated_at"]))
            with cur.copy("COPY erp.orders (id, account_id, amount_vnd, status, updated_at) FROM STDIN") as cp:
                for o in orders:
                    cp.write_row((o["id"], o["account_id"], o["amount_vnd"], o["status"], o["updated_at"]))
            with cur.copy("COPY erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at) FROM STDIN") as cp:
                for r in reqs:
                    cp.write_row((r["id"], r["account_id"], r["requested_vnd"], r["reason"], r["status"], r["idempotency_key"], r["updated_at"]))
            conn.commit()
            print(f"[data-gen] Seeded {len(accounts)} accounts, {len(orders)} orders, {len(reqs)} credit_requests.")
PY

echo "[init] Unpausing Airflow DAGs..."
docker compose exec -T airflow-webserver airflow dags unpause cdc_lakehouse >/dev/null 2>&1 || true
docker compose exec -T airflow-webserver airflow dags unpause docs_qdrant >/dev/null 2>&1 || true
echo "[wait-ready] All systems ready."
