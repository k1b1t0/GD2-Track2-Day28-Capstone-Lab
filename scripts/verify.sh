#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "${ROOT_DIR}/.env"
set +a

echo "=== CP1: Core ==="
docker compose exec -T postgres pg_isready -U postgres
docker compose exec -T postgres psql -U postgres -d capstone -c "\dx" | grep -q vector
echo "pgvector OK"

CODE_UNAUTH=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:28107/collections)
test "${CODE_UNAUTH}" = "401" -o "${CODE_UNAUTH}" = "403"
echo "Qdrant auth enforced (${CODE_UNAUTH})"

curl -sf http://127.0.0.1:28108/health/liveliness >/dev/null
EMB_DIM=$(curl -sf -X POST http://127.0.0.1:28108/v1/embeddings \
  -H "Authorization: Bearer ${PIPELINE_LITELLM_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"model":"embed","input":["kiểm tra embedding"]}' | python3 -c "import sys,json; print(len(json.load(sys.stdin)['data'][0]['embedding']))")
test "${EMB_DIM}" = "384"
echo "LiteLLM embed 384-dim OK"

echo "=== CP2: CDC ==="
curl -sf http://127.0.0.1:28115/connectors/vin-day28-pg/status | grep -q '"state":"RUNNING"'
echo "Debezium connector RUNNING"

echo "=== CP3: Lakehouse ==="
curl -sf -H "Authorization: Bearer ${PIPELINE_TOKEN}" http://127.0.0.1:28116/publication
echo ""

echo "=== CP4: MCP & A2A ==="
curl -sf http://127.0.0.1:28111/.well-known/agent-card.json | grep -q "policy-research"
echo "A2A agent card OK"

echo "=== CP5: Sandbox ==="
ANALYST_TOKEN=$(curl -sf -X POST http://127.0.0.1:28101/auth/login \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"analyst\",\"password\":\"${ANALYST_PASSWORD}\"}" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
curl -sf -H "Authorization: Bearer ${ANALYST_TOKEN}" http://127.0.0.1:28101/sandbox/probe
echo ""

echo "=== CP6: Observability ==="
UP_COUNT=$(curl -sf http://127.0.0.1:28106/api/v1/targets | python3 -c "import sys,json; t=json.load(sys.stdin)['data']['activeTargets']; print(sum(1 for x in t if x.get('health')=='up'), '/', len(t))")
echo "Prometheus targets up: ${UP_COUNT}"
echo "Verification complete."
