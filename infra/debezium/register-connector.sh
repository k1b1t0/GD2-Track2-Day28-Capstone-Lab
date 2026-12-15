#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="vin-day28-pg"

echo "[register-cdc] Waiting for Kafka Connect at ${CONNECT_URL}..."
for _ in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

if ! curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
  echo "[register-cdc] ERROR: Kafka Connect did not become ready." >&2
  exit 1
fi

PAYLOAD=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "plugin.name": "pgoutput",
  "publication.name": "day28_publication",
  "slot.name": "day28_slot",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "snapshot.mode": "initial",
  "decimal.handling.mode": "double",
  "time.precision.mode": "connect",
  "tombstones.on.delete": "true"
}
EOF
)

STATUS=$(curl -s -o /tmp/cdc_resp.json -w "%{http_code}" -X PUT \
  -H "Content-Type: application/json" \
  --data "${PAYLOAD}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

echo "[register-cdc] PUT /connectors/${CONNECTOR_NAME}/config -> HTTP ${STATUS}"
cat /tmp/cdc_resp.json
echo ""
if [[ "${STATUS}" -lt 200 || "${STATUS}" -ge 300 ]]; then
  exit 1
fi

for _ in $(seq 1 30); do
  STATE=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('connector',{}).get('state',''))" 2>/dev/null || true)
  TASK_STATE=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" | python3 -c "import sys,json; d=json.load(sys.stdin); t=d.get('tasks',[]); print(t[0].get('state','') if t else '')" 2>/dev/null || true)
  if [[ "${STATE}" == "RUNNING" && "${TASK_STATE}" == "RUNNING" ]]; then
    echo "[register-cdc] Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "[register-cdc] WARNING: Connector did not reach RUNNING in 60s, continuing."
exit 0
