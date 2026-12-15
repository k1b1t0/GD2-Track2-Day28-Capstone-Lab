import hashlib
import hmac
import json
import os
import re
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, KafkaError, TopicPartition
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

app = FastAPI(title="Day28 Lakehouse Pipeline", version="1.0.0")

PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_INGEST_DSN = os.environ["PG_INGEST_DSN"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ["PIPELINE_LITELLM_KEY"]
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/app/data/documents.json"))

TOPICS = ["vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"]
ID_PATTERN = re.compile(r"^[A-Z]+-[0-9]+$")
DOC_ID_PATTERN = re.compile(r"^DOC-[A-Z0-9]+-[0-9]+$")
VALID_ROLES = {"viewer", "analyst", "admin"}
VALID_CATEGORIES = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}

STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
    "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    "AWS_REGION": "us-east-1",
}

STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Pipeline step outcomes",
    ["step", "outcome"],
)
GOLD_VERSION_GAUGE = Gauge(
    "day28_pipeline_gold_version",
    "Current published Gold Delta version",
)
PUBLISHED_SECONDS_GAUGE = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of last Gold publish",
)
CDC_DELAY_GAUGE = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "CDC delay in seconds at last publish",
)


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def put_json_s3(key: str, data: Any) -> None:
    s3_client().put_object(
        Bucket=LAKE_BUCKET,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def get_json_s3(key: str) -> Any | None:
    try:
        obj = s3_client().get_object(Bucket=LAKE_BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return None


def delta_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path}"


def read_delta_arrow(rel_path: str) -> pa.Table | None:
    try:
        dt = DeltaTable(delta_uri(rel_path), storage_options=STORAGE_OPTIONS)
        return dt.to_pyarrow_table()
    except Exception:
        return None


def delta_version(rel_path: str) -> int | None:
    try:
        dt = DeltaTable(delta_uri(rel_path), storage_options=STORAGE_OPTIONS)
        return dt.version()
    except Exception:
        return None


def emit_lineage(run_id: str, step: str, event_type: str, row_count: int = 0, details: dict | None = None) -> None:
    now = datetime.now(timezone.utc)
    day = now.strftime("%Y%m%d")
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "run": {"runId": run_id, "facets": details or {}},
        "job": {"namespace": "vin-day28", "name": f"pipeline.{step}"},
        "outputs": [
            {
                "namespace": f"s3://{LAKE_BUCKET}",
                "name": step,
                "facets": {"outputStatistics": {"rowCount": row_count}},
            }
        ],
    }
    safe_run = re.sub(r"[^a-zA-Z0-9_.-]", "_", run_id)
    key = f"lineage/{day}/{int(now.timestamp()*1000)}_{safe_run}_{step}_{event_type}.json"
    put_json_s3(key, event)


def verify_bearer(request: Request) -> None:
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = auth.removeprefix("Bearer ").strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


class StepReq(BaseModel):
    airflow_run_id: str = "manual"


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/bronze", dependencies=[Depends(verify_bearer)])
def step_bronze(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "bronze", "START")
    try:
        existing = read_delta_arrow("bronze/cdc")
        max_offsets: dict[str, int] = {t: -1 for t in TOPICS}
        if existing is not None and existing.num_rows > 0:
            con = duckdb.connect()
            con.register("b", existing)
            for topic, max_off in con.execute("SELECT topic, MAX(offset_id) FROM b GROUP BY topic").fetchall():
                max_offsets[topic] = int(max_off)

        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": f"pipeline-bronze-{int(time.time())}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )

        rows = []
        quarantined = []
        try:
            for topic in TOPICS:
                tp = TopicPartition(topic, 0)
                low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                start_off = max(low, max_offsets[topic] + 1)
                if start_off >= high:
                    continue
                consumer.assign([TopicPartition(topic, 0, start_off)])
                empty_polls = 0
                while len(rows) + len(quarantined) < 10000:
                    msg = consumer.poll(0.5)
                    if msg is None:
                        empty_polls += 1
                        if empty_polls >= 3:
                            break
                        continue
                    empty_polls = 0
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        continue

                    offset_id = int(msg.offset())
                    raw_key = msg.key()
                    key_id = ""
                    if raw_key:
                        try:
                            kd = json.loads(raw_key.decode("utf-8"))
                            kp = kd.get("payload", kd)
                            key_id = str(kp.get("id", ""))
                        except Exception:
                            key_id = ""

                    raw_val = msg.value()
                    if raw_val is None:
                        if ID_PATTERN.match(key_id):
                            rows.append(
                                {
                                    "topic": topic,
                                    "offset_id": offset_id,
                                    "key_id": key_id,
                                    "op": "tombstone",
                                    "after_json": "",
                                    "source_ms": int(time.time() * 1000),
                                }
                            )
                        continue

                    try:
                        vd = json.loads(raw_val.decode("utf-8"))
                        vp = vd.get("payload", vd)
                        op = str(vp.get("op", ""))
                        after = vp.get("after")
                        before = vp.get("before")
                        if not key_id:
                            src_obj = after or before or {}
                            key_id = str(src_obj.get("id", ""))
                        source_ms = int((vp.get("source") or {}).get("ts_ms") or vp.get("ts_ms") or time.time() * 1000)

                        if op not in {"c", "u", "d", "r"} or not ID_PATTERN.match(key_id):
                            quarantined.append({"topic": topic, "offset_id": offset_id, "key_id": key_id, "op": op})
                            continue

                        rows.append(
                            {
                                "topic": topic,
                                "offset_id": offset_id,
                                "key_id": key_id,
                                "op": op,
                                "after_json": json.dumps(after, ensure_ascii=False) if after is not None else "",
                                "source_ms": source_ms,
                            }
                        )
                    except Exception as exc:
                        quarantined.append({"topic": topic, "offset_id": offset_id, "error": str(exc)})

                    if offset_id + 1 >= high:
                        break
        finally:
            consumer.close()

        if quarantined:
            put_json_s3(f"quarantine/envelope/{int(time.time()*1000)}.json", quarantined)
            STEPS_TOTAL.labels(step="bronze_envelope", outcome="error").inc(len(quarantined))

        if not rows:
            emit_lineage(req.airflow_run_id, "bronze", "COMPLETE", row_count=0)
            STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("topic", pa.string()),
                ("offset_id", pa.int64()),
                ("key_id", pa.string()),
                ("op", pa.string()),
                ("after_json", pa.string()),
                ("source_ms", pa.int64()),
            ]
        )
        table = pa.Table.from_pylist(rows, schema=schema)
        write_deltalake(delta_uri("bronze/cdc"), table, mode="append", storage_options=STORAGE_OPTIONS)
        emit_lineage(req.airflow_run_id, "bronze", "COMPLETE", row_count=len(rows))
        STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
        return {"changed": True, "rows": len(rows)}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "bronze", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="bronze", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def _parse_ts(val: Any) -> str:
    if isinstance(val, (int, float)):
        # Debezium micro/millisecond epoch or ISO string
        sec = val / 1_000_000 if val > 1e14 else (val / 1000 if val > 1e11 else val)
        return datetime.fromtimestamp(sec, tz=timezone.utc).isoformat()
    return str(val or datetime.now(timezone.utc).isoformat())


@app.post("/steps/silver", dependencies=[Depends(verify_bearer)])
def step_silver(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "silver", "START")
    try:
        bronze = read_delta_arrow("bronze/cdc")
        if bronze is None or bronze.num_rows == 0:
            emit_lineage(req.airflow_run_id, "silver", "COMPLETE", row_count=0)
            STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
            return {"changed": False, "counts": {}}

        con = duckdb.connect()
        con.register("bronze", bronze)

        counts = {}
        topic_map = {
            "vin.crm.accounts": "accounts",
            "vin.erp.orders": "orders",
            "vin.erp.credit_requests": "credit_requests",
        }
        for topic, table_name in topic_map.items():
            latest = con.execute(
                """
                SELECT op, after_json
                FROM (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze
                    WHERE topic = ? AND op != 'tombstone'
                ) t
                WHERE rn = 1 AND op != 'd' AND after_json != ''
                """,
                [topic],
            ).fetchall()

            parsed = []
            for _, after_str in latest:
                obj = json.loads(after_str)
                if table_name == "accounts":
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "display_name": str(obj["display_name"]),
                            "region": str(obj["region"]),
                            "segment": str(obj["segment"]),
                            "status": str(obj["status"]),
                            "credit_vnd": int(obj["credit_vnd"]),
                            "updated_at": _parse_ts(obj.get("updated_at")),
                        }
                    )
                elif table_name == "orders":
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "account_id": str(obj["account_id"]),
                            "amount_vnd": int(obj["amount_vnd"]),
                            "status": str(obj["status"]),
                            "updated_at": _parse_ts(obj.get("updated_at")),
                        }
                    )
                else:
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "account_id": str(obj["account_id"]),
                            "requested_vnd": int(obj["requested_vnd"]),
                            "reason": str(obj["reason"]),
                            "status": str(obj["status"]),
                            "idempotency_key": str(obj["idempotency_key"]),
                            "updated_at": _parse_ts(obj.get("updated_at")),
                        }
                    )

            if table_name == "accounts":
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("display_name", pa.string()),
                        ("region", pa.string()),
                        ("segment", pa.string()),
                        ("status", pa.string()),
                        ("credit_vnd", pa.int64()),
                        ("updated_at", pa.string()),
                    ]
                )
            elif table_name == "orders":
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("amount_vnd", pa.int64()),
                        ("status", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                )
            else:
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("requested_vnd", pa.int64()),
                        ("reason", pa.string()),
                        ("status", pa.string()),
                        ("idempotency_key", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                )

            pa_tbl = pa.Table.from_pylist(parsed, schema=schema)
            write_deltalake(
                delta_uri(f"silver/{table_name}"),
                pa_tbl,
                mode="overwrite",
                schema_mode="overwrite",
                storage_options=STORAGE_OPTIONS,
            )
            counts[table_name] = len(parsed)

        total_rows = sum(counts.values())
        emit_lineage(req.airflow_run_id, "silver", "COMPLETE", row_count=total_rows)
        STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
        return {"changed": True, "counts": counts}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "silver", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="silver", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/contract", dependencies=[Depends(verify_bearer)])
def step_contract(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "contract", "START")
    try:
        contracts = yaml.safe_load(Path("/app/contracts.yaml").read_text(encoding="utf-8"))
        con = duckdb.connect()
        for name in ("accounts", "orders", "credit_requests"):
            tbl = read_delta_arrow(f"silver/{name}")
            if tbl is None:
                raise HTTPException(status_code=422, detail=f"Missing silver/{name}")
            con.register(f"silver_{name}", tbl)

        failed = []
        results = []
        for chk in contracts["checks"]:
            violations = int(con.execute(chk["sql"]).fetchone()[0])
            entry = {"name": chk["name"], "dataset": chk["dataset"], "violations": violations}
            results.append(entry)
            if violations > 0:
                failed.append(entry)

        safe_run = re.sub(r"[^a-zA-Z0-9_.-]", "_", req.airflow_run_id)
        report = {
            "run_id": req.airflow_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "ok": len(failed) == 0,
            "checks": results,
            "failed": failed,
        }
        put_json_s3(f"contracts/{safe_run}.json", report)

        if failed:
            put_json_s3(f"quarantine/contracts/{safe_run}.json", report)
            emit_lineage(req.airflow_run_id, "contract", "FAIL", details={"failed": failed})
            STEPS_TOTAL.labels(step="contract", outcome="error").inc()
            raise HTTPException(
                status_code=422,
                detail={"message": "Data contract failed", "failed": failed},
            )

        emit_lineage(req.airflow_run_id, "contract", "COMPLETE", row_count=len(results))
        STEPS_TOTAL.labels(step="contract", outcome="ok").inc()
        return {"changed": True, "ok": True, "checks": len(results)}
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "contract", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="contract", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/gold", dependencies=[Depends(verify_bearer)])
def step_gold(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "gold", "START")
    try:
        con = duckdb.connect()
        for name in ("accounts", "orders", "credit_requests"):
            tbl = read_delta_arrow(f"silver/{name}")
            if tbl is None:
                raise RuntimeError(f"Missing silver/{name}")
            con.register(f"silver_{name}", tbl)

        # confirmed_total_vnd includes orders with status IN ('confirmed', 'paid')
        account_facts = con.execute(
            """
            WITH ord_agg AS (
                SELECT
                    account_id,
                    COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS confirmed_orders_count,
                    COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS confirmed_total_vnd
                FROM silver_orders
                GROUP BY account_id
            ),
            req_agg AS (
                SELECT
                    account_id,
                    COUNT(*) FILTER (WHERE status = 'submitted') AS open_credit_requests_count
                FROM silver_credit_requests
                GROUP BY account_id
            )
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                a.credit_vnd,
                COALESCE(o.confirmed_orders_count, 0)::BIGINT AS confirmed_orders_count,
                COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                COALESCE(r.open_credit_requests_count, 0)::BIGINT AS open_credit_requests_count
            FROM silver_accounts a
            LEFT JOIN ord_agg o ON a.id = o.account_id
            LEFT JOIN req_agg r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("account_facts", account_facts)
        region_summary = con.execute(
            """
            SELECT
                region,
                COUNT(*)::BIGINT AS accounts_count,
                COALESCE(SUM(credit_vnd), 0)::BIGINT AS total_credit_vnd,
                COALESCE(SUM(confirmed_orders_count), 0)::BIGINT AS total_confirmed_orders,
                COALESCE(SUM(confirmed_total_vnd), 0)::BIGINT AS total_confirmed_vnd,
                COALESCE(SUM(open_credit_requests_count), 0)::BIGINT AS total_open_requests
            FROM account_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        write_deltalake(
            delta_uri("gold/account_facts"),
            account_facts,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        write_deltalake(
            delta_uri("gold/region_summary"),
            region_summary,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        ver = delta_version("gold/account_facts") or 0
        emit_lineage(req.airflow_run_id, "gold", "COMPLETE", row_count=account_facts.num_rows, details={"gold_version": ver})
        STEPS_TOTAL.labels(step="gold", outcome="ok").inc()
        return {"changed": True, "gold_version": ver, "rows": account_facts.num_rows}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "gold", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="gold", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/publish", dependencies=[Depends(verify_bearer)])
def step_publish(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "publish", "START")
    try:
        facts = read_delta_arrow("gold/account_facts")
        ver = delta_version("gold/account_facts")
        if facts is None or ver is None:
            raise RuntimeError("gold/account_facts not found")

        bronze = read_delta_arrow("bronze/cdc")
        cdc_delay = 0.0
        now_ms = int(time.time() * 1000)
        if bronze is not None and bronze.num_rows > 0:
            con = duckdb.connect()
            con.register("b", bronze)
            max_ms = con.execute("SELECT MAX(source_ms) FROM b").fetchone()[0]
            if max_ms:
                cdc_delay = max(0.0, (now_ms - int(max_ms)) / 1000.0)

        rows = facts.to_pylist()
        now_dt = datetime.now(timezone.utc)
        with psycopg.connect(PG_INGEST_DSN) as conn:
            with conn.cursor() as cur:
                ids = [r["account_id"] for r in rows]
                if ids:
                    cur.execute("DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))", (ids,))
                for r in rows:
                    cur.execute(
                        """
                        INSERT INTO serving.account_features (
                            account_id, display_name, region, segment, status, credit_vnd,
                            confirmed_orders_count, confirmed_total_vnd, open_credit_requests_count,
                            gold_version, updated_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (account_id) DO UPDATE SET
                            display_name = EXCLUDED.display_name,
                            region = EXCLUDED.region,
                            segment = EXCLUDED.segment,
                            status = EXCLUDED.status,
                            credit_vnd = EXCLUDED.credit_vnd,
                            confirmed_orders_count = EXCLUDED.confirmed_orders_count,
                            confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                            open_credit_requests_count = EXCLUDED.open_credit_requests_count,
                            gold_version = EXCLUDED.gold_version,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            r["account_id"],
                            r["display_name"],
                            r["region"],
                            r["segment"],
                            r["status"],
                            int(r["credit_vnd"]),
                            int(r["confirmed_orders_count"]),
                            int(r["confirmed_total_vnd"]),
                            int(r["open_credit_requests_count"]),
                            int(ver),
                            now_dt,
                        ),
                    )
            conn.commit()

        manifest = {
            "gold_version": int(ver),
            "published_at": now_dt.isoformat(),
            "cdc_delay_seconds": round(cdc_delay, 2),
            "rows": len(rows),
        }
        put_json_s3("manifests/latest.json", manifest)
        GOLD_VERSION_GAUGE.set(ver)
        PUBLISHED_SECONDS_GAUGE.set(now_dt.timestamp())
        CDC_DELAY_GAUGE.set(cdc_delay)
        emit_lineage(req.airflow_run_id, "publish", "COMPLETE", row_count=len(rows), details={"gold_version": ver})
        STEPS_TOTAL.labels(step="publish", outcome="ok").inc()
        return {"changed": True, **manifest}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "publish", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="publish", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_bronze", dependencies=[Depends(verify_bearer)])
def step_docs_bronze(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "docs_bronze", "START")
    try:
        if not DOCS_JSON_PATH.exists():
            raise RuntimeError(f"Documents file not found: {DOCS_JSON_PATH}")
        docs = json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))
        existing = read_delta_arrow("bronze/documents")
        seen_revs: set[str] = set()
        if existing is not None and existing.num_rows > 0:
            seen_revs = set(existing["revision"].to_pylist())

        now_ms = int(time.time() * 1000)
        new_rows = []
        for d in docs:
            payload_str = json.dumps(d, ensure_ascii=False, sort_keys=True)
            rev = hashlib.sha256(payload_str.encode("utf-8")).hexdigest()
            if rev not in seen_revs:
                new_rows.append(
                    {
                        "doc_id": str(d["id"]),
                        "revision": rev,
                        "payload_json": payload_str,
                        "ingested_ms": now_ms,
                    }
                )
        if not new_rows:
            emit_lineage(req.airflow_run_id, "docs_bronze", "COMPLETE", row_count=0)
            STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("doc_id", pa.string()),
                ("revision", pa.string()),
                ("payload_json", pa.string()),
                ("ingested_ms", pa.int64()),
            ]
        )
        tbl = pa.Table.from_pylist(new_rows, schema=schema)
        write_deltalake(delta_uri("bronze/documents"), tbl, mode="append", storage_options=STORAGE_OPTIONS)
        emit_lineage(req.airflow_run_id, "docs_bronze", "COMPLETE", row_count=len(new_rows))
        STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
        return {"changed": True, "rows": len(new_rows)}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "docs_bronze", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_bronze", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_silver", dependencies=[Depends(verify_bearer)])
def step_docs_silver(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "docs_silver", "START")
    try:
        bronze = read_delta_arrow("bronze/documents")
        if bronze is None or bronze.num_rows == 0:
            emit_lineage(req.airflow_run_id, "docs_silver", "COMPLETE", row_count=0)
            STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
            return {"changed": False, "rows": 0}

        con = duckdb.connect()
        con.register("b", bronze)
        latest = con.execute(
            """
            SELECT payload_json
            FROM (
                SELECT payload_json, ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_ms DESC) AS rn
                FROM b
            ) t
            WHERE rn = 1
            """
        ).fetchall()
        rows = []
        for (pstr,) in latest:
            d = json.loads(pstr)
            rows.append(
                {
                    "doc_id": str(d.get("id", "")),
                    "title": str(d.get("title", "")),
                    "category": str(d.get("category", "")),
                    "min_role": str(d.get("min_role", "")),
                    "content": str(d.get("content", "")),
                }
            )
        schema = pa.schema(
            [
                ("doc_id", pa.string()),
                ("title", pa.string()),
                ("category", pa.string()),
                ("min_role", pa.string()),
                ("content", pa.string()),
            ]
        )
        tbl = pa.Table.from_pylist(rows, schema=schema)
        write_deltalake(
            delta_uri("silver/documents"),
            tbl,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        emit_lineage(req.airflow_run_id, "docs_silver", "COMPLETE", row_count=len(rows))
        STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
        return {"changed": True, "rows": len(rows)}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "docs_silver", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_silver", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_contract", dependencies=[Depends(verify_bearer)])
def step_docs_contract(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "docs_contract", "START")
    try:
        tbl = read_delta_arrow("silver/documents")
        if tbl is None or tbl.num_rows == 0:
            raise HTTPException(status_code=422, detail="silver/documents is empty")
        failed = []
        seen_ids = set()
        for row in tbl.to_pylist():
            did = row["doc_id"]
            if not DOC_ID_PATTERN.match(did):
                failed.append({"doc_id": did, "reason": "invalid id format"})
            if did in seen_ids:
                failed.append({"doc_id": did, "reason": "duplicate doc_id"})
            seen_ids.add(did)
            if not row["title"].strip() or not row["content"].strip():
                failed.append({"doc_id": did, "reason": "empty title or content"})
            if row["min_role"] not in VALID_ROLES:
                failed.append({"doc_id": did, "reason": f"invalid min_role: {row['min_role']}"})
            if row["category"] not in VALID_CATEGORIES:
                failed.append({"doc_id": did, "reason": f"invalid category: {row['category']}"})

        if failed:
            put_json_s3(f"quarantine/docs/{int(time.time()*1000)}.json", failed)
            emit_lineage(req.airflow_run_id, "docs_contract", "FAIL", details={"failed": failed})
            STEPS_TOTAL.labels(step="docs_contract", outcome="error").inc()
            raise HTTPException(status_code=422, detail={"message": "Docs contract failed", "failed": failed})

        emit_lineage(req.airflow_run_id, "docs_contract", "COMPLETE", row_count=tbl.num_rows)
        STEPS_TOTAL.labels(step="docs_contract", outcome="ok").inc()
        return {"changed": True, "ok": True, "rows": tbl.num_rows}
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "docs_contract", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_contract", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_embed", dependencies=[Depends(verify_bearer)])
def step_docs_embed(req: StepReq) -> dict:
    emit_lineage(req.airflow_run_id, "docs_embed", "START")
    try:
        tbl = read_delta_arrow("silver/documents")
        if tbl is None or tbl.num_rows == 0:
            return {"changed": False, "rows": 0}

        docs = tbl.to_pylist()
        qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
        existing_cols = [c.name for c in qc.get_collections().collections]
        if "docs" not in existing_cols:
            qc.create_collection(
                collection_name="docs",
                vectors_config=qmodels.VectorParams(size=384, distance=qmodels.Distance.COSINE),
            )
            for field in ("doc_id", "category", "min_role"):
                qc.create_payload_index("docs", field_name=field, field_schema=qmodels.PayloadSchemaType.KEYWORD)

        points: list[qmodels.PointStruct] = []
        valid_point_ids: set[int] = set()
        with httpx.Client(timeout=60.0) as client:
            for i in range(0, len(docs), 16):
                batch = docs[i : i + 16]
                texts = [f"{d['title']}\n\n{d['content']}"[:350] for d in batch]
                resp = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers={"Authorization": f"Bearer {LITELLM_KEY}"},
                    json={"model": "embed", "input": texts},
                )
                resp.raise_for_status()
                embs = resp.json()["data"]
                for d, e in zip(batch, embs):
                    vec = e["embedding"]
                    if len(vec) != 384:
                        raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
                    pid = zlib.crc32(d["doc_id"].encode("utf-8"))
                    valid_point_ids.add(pid)
                    points.append(
                        qmodels.PointStruct(
                            id=pid,
                            vector=vec,
                            payload=d,
                        )
                    )

        qc.upsert(collection_name="docs", points=points, wait=True)

        # Remove stale points no longer in silver/documents
        existing_points, _ = qc.scroll(collection_name="docs", limit=1000, with_payload=False, with_vectors=False)
        stale_ids = [p.id for p in existing_points if p.id not in valid_point_ids]
        if stale_ids:
            qc.delete(collection_name="docs", points_selector=qmodels.PointIdsList(points=stale_ids), wait=True)

        emit_lineage(req.airflow_run_id, "docs_embed", "COMPLETE", row_count=len(points))
        STEPS_TOTAL.labels(step="docs_embed", outcome="ok").inc()
        return {"changed": True, "upserted": len(points), "deleted": len(stale_ids)}
    except Exception as exc:
        emit_lineage(req.airflow_run_id, "docs_embed", "FAIL", details={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_embed", outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/publication", dependencies=[Depends(verify_bearer)])
def get_publication() -> dict:
    manifest = get_json_s3("manifests/latest.json")
    if manifest is None:
        return {"gold_version": None, "published_at": None, "cdc_delay_seconds": None}
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(verify_bearer)])
def get_facts(account_id: str) -> dict:
    tbl = read_delta_arrow("gold/account_facts")
    ver = delta_version("gold/account_facts")
    if tbl is None:
        raise HTTPException(status_code=404, detail="Gold table not built yet")
    con = duckdb.connect()
    con.register("af", tbl)
    rows = con.execute("SELECT * FROM af WHERE account_id = ?", [account_id]).fetch_arrow_table().to_pylist()
    if not rows:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    manifest = get_json_s3("manifests/latest.json") or {}
    return {"gold_version": manifest.get("gold_version", ver), **rows[0]}


@app.get("/gold/region_summary", dependencies=[Depends(verify_bearer)])
def get_region_summary() -> dict:
    tbl = read_delta_arrow("gold/region_summary")
    ver = delta_version("gold/account_facts")
    if tbl is None:
        raise HTTPException(status_code=404, detail="Gold region_summary not built yet")
    manifest = get_json_s3("manifests/latest.json") or {}
    return {"gold_version": manifest.get("gold_version", ver), "regions": tbl.to_pylist()}


@app.get("/tables", dependencies=[Depends(verify_bearer)])
def get_tables() -> dict:
    tables = [
        "bronze/cdc",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "gold/account_facts",
        "gold/region_summary",
        "bronze/documents",
        "silver/documents",
    ]
    out = {}
    for t in tables:
        tbl = read_delta_arrow(t)
        ver = delta_version(t)
        out[t] = {"version": ver, "rows": tbl.num_rows if tbl is not None else 0}
    return out


@app.get("/lineage/events", dependencies=[Depends(verify_bearer)])
def get_lineage_events(limit: int = 20) -> dict:
    resp = s3_client().list_objects_v2(Bucket=LAKE_BUCKET, Prefix="lineage/")
    objs = sorted(resp.get("Contents", []), key=lambda x: x["LastModified"], reverse=True)[:limit]
    events = []
    for o in objs:
        ev = get_json_s3(o["Key"])
        if ev:
            events.append(ev)
    return {"count": len(events), "events": events}
