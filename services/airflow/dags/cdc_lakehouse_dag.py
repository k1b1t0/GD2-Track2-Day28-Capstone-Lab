import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:28116")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]


def call_pipeline(step: str, **context) -> dict:
    run_id = context["run_id"]
    req = urllib.request.Request(
        f"{PIPELINE_URL}/steps/{step}",
        data=json.dumps({"airflow_run_id": run_id}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            # Never retry contract violations (HTTP 422)
            raise AirflowFailException(f"Contract/validation failed (422): {body}") from exc
        raise RuntimeError(f"Pipeline step {step} failed ({exc.code}): {body}") from exc


def run_bronze(**context) -> bool:
    res = call_pipeline("bronze", **context)
    return bool(res.get("changed", False))


default_args = {
    "owner": "day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="cdc_lakehouse",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "lakehouse"],
) as dag:
    t_bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=run_bronze)
    t_silver = PythonOperator(task_id="bronze_to_silver", python_callable=lambda **ctx: call_pipeline("silver", **ctx))
    t_contract = PythonOperator(task_id="contract_check", python_callable=lambda **ctx: call_pipeline("contract", **ctx))
    t_gold = PythonOperator(task_id="silver_to_gold", python_callable=lambda **ctx: call_pipeline("gold", **ctx))
    t_publish = PythonOperator(task_id="publish", python_callable=lambda **ctx: call_pipeline("publish", **ctx))

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish
