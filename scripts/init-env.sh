#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ROOT_DIR}/.env"
LLM_ENV_FILE="${ROOT_DIR}/.llm.env"

rand_hex() {
  openssl rand -hex 16
}

rand_fernet() {
  python3 - <<'PY'
import base64, os
print(base64.urlsafe_b64encode(os.urandom(32)).decode())
PY
}

if [[ -f "${ENV_FILE}" ]]; then
  echo "[init-env] ${ENV_FILE} already exists, keeping existing values."
else
  cp "${ROOT_DIR}/.env.example" "${ENV_FILE}"

  set_kv() {
    local k="$1"
    local v="$2"
    python3 - "${ENV_FILE}" "${k}" "${v}" <<'PY'
import sys, pathlib
p = pathlib.Path(sys.argv[1])
k, v = sys.argv[2], sys.argv[3]
lines = p.read_text().splitlines()
out = []
found = False
for line in lines:
    if line.startswith(f"{k}="):
        out.append(f"{k}={v}")
        found = True
    else:
        out.append(line)
if not found:
    out.append(f"{k}={v}")
p.write_text("\n".join(out) + "\n")
PY
  }

  for k in \
    PG_ADMIN_PASSWORD CDC_PASSWORD INGEST_DB_PASSWORD APP_DB_PASSWORD \
    AIRFLOW_DB_PASSWORD LITELLM_DB_PASSWORD LANGFUSE_DB_PASSWORD AGENT_DB_PASSWORD \
    MINIO_ROOT_PASSWORD QDRANT_API_KEY JWT_SECRET PIPELINE_TOKEN \
    SANDBOX_TOKEN A2A_TOKEN ANALYST_PASSWORD VIEWER_PASSWORD \
    AIRFLOW_ADMIN_PASSWORD REDIS_PASSWORD CLICKHOUSE_PASSWORD \
    LANGFUSE_NEXTAUTH_SECRET LANGFUSE_SALT LANGFUSE_INIT_USER_PASSWORD \
    GRAFANA_ADMIN_PASSWORD
  do
    set_kv "${k}" "$(rand_hex)"
  done

  set_kv "LITELLM_MASTER_KEY" "sk-litellm-$(rand_hex)"
  set_kv "LITELLM_SALT_KEY" "sk-salt-$(rand_hex)"
  set_kv "AGENT_LITELLM_KEY" "sk-agent-$(rand_hex)"
  set_kv "RESEARCH_LITELLM_KEY" "sk-research-$(rand_hex)"
  set_kv "PIPELINE_LITELLM_KEY" "sk-pipeline-$(rand_hex)"
  set_kv "MCP_KNOWLEDGE_LITELLM_KEY" "sk-mcpk-$(rand_hex)"
  set_kv "AIRFLOW_FERNET_KEY" "$(rand_fernet)"
  set_kv "LANGFUSE_ENCRYPTION_KEY" "$(openssl rand -hex 32)"
  set_kv "LANGFUSE_INIT_PROJECT_PUBLIC_KEY" "pk-lf-$(rand_hex)"
  set_kv "LANGFUSE_INIT_PROJECT_SECRET_KEY" "sk-lf-$(rand_hex)"

  chmod 600 "${ENV_FILE}"
  echo "[init-env] Generated ${ENV_FILE} with random secrets (chmod 600)."
fi

if [[ ! -f "${LLM_ENV_FILE}" ]]; then
  cat > "${LLM_ENV_FILE}" <<'EOF'
# Dien API key cua ban vao day khi chay LLM that (KHONG commit file nay)
# Vi du OpenRouter:
#   LLM_MODEL=openrouter/anthropic/claude-3-5-haiku
#   LLM_API_KEY=sk-or-v1-...
#   OPENROUTER_API_KEY=sk-or-v1-...
# Vi du OpenAI:
#   LLM_MODEL=openai/gpt-4o-mini
#   LLM_API_KEY=sk-...
#   OPENAI_API_KEY=sk-...
LLM_MODEL=openai/gpt-4o-mini
LLM_API_KEY=dummy-offline-placeholder
EOF
  chmod 600 "${LLM_ENV_FILE}"
  echo "[init-env] Created placeholder ${LLM_ENV_FILE} (chmod 600)."
fi
