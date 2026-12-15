#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODEL_DIR="${ROOT_DIR}/models/paraphrase-multilingual-MiniLM-L12-v2"

if [[ -f "${MODEL_DIR}/config.json" ]] && [[ -f "${MODEL_DIR}/model.safetensors" || -f "${MODEL_DIR}/pytorch_model.bin" ]]; then
  echo "[models] Embedding model already present at ${MODEL_DIR}"
  exit 0
fi

mkdir -p "${MODEL_DIR}"
echo "[models] Downloading sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 to ${MODEL_DIR}..."

python3 - "${MODEL_DIR}" <<'PY'
import sys
from pathlib import Path
from urllib.request import urlretrieve

target = Path(sys.argv[1])
base = "https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2/resolve/main"
files = [
    "config.json",
    "config_sentence_transformers.json",
    "model.safetensors",
    "modules.json",
    "sentence_bert_config.json",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "unigram.json",
    "1_Pooling/config.json",
]
for rel in files:
    dest = target / rel
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        print(f"  skip {rel}")
        continue
    url = f"{base}/{rel}"
    print(f"  downloading {rel} ...")
    try:
        urlretrieve(url, dest)
    except Exception as e:
        print(f"  warning: failed {rel}: {e}")
        if rel in ("config.json", "model.safetensors", "tokenizer.json", "1_Pooling/config.json"):
            raise
print("[models] Download complete.")
PY
