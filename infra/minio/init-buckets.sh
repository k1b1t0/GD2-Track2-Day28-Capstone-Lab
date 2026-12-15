#!/usr/bin/env bash
set -euo pipefail

# Wait for MinIO and create buckets: lake, artifacts, langfuse
python3 - <<'PY'
import os, time, urllib.request
endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
for _ in range(60):
    try:
        with urllib.request.urlopen(f"{endpoint}/minio/health/live", timeout=2) as r:
            if r.status == 200:
                break
    except Exception:
        time.sleep(1)
else:
    raise SystemExit("MinIO not ready")
PY

mc alias set local "${MINIO_ENDPOINT:-http://minio:9000}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"
for b in lake artifacts langfuse; do
  mc mb --ignore-existing "local/${b}"
done
echo "[minio-init] Buckets ensured: lake, artifacts, langfuse"
