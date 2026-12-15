import hmac
import os
import platform
import time
from typing import Any

import docker
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

app = FastAPI(title="sandbox-runner", version="1.0.0")

SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT = int(os.environ.get("SANDBOX_TIMEOUT", "10"))

SANDBOX_RUNS_TOTAL = Counter("day28_sandbox_runs_total", "Sandbox execution outcomes", ["outcome"])


def verify_bearer(request: Request) -> None:
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = auth.removeprefix("Bearer ").strip()
    if not hmac.compare_digest(token, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def detect_runtime(client: docker.DockerClient) -> str:
    try:
        runtimes = client.info().get("Runtimes") or {}
        if "runsc" in runtimes:
            return "runsc"
    except Exception:
        pass
    return "runc"


class RunReq(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(verify_bearer)])
def probe() -> dict[str, str]:
    client = docker.from_env()
    runtime = detect_runtime(client)
    return {"kernel": platform.release(), "runtime": runtime}


@app.post("/run", dependencies=[Depends(verify_bearer)])
def run_code(req: RunReq) -> dict[str, Any]:
    client = docker.from_env()
    runtime = detect_runtime(client)
    container = None
    t0 = time.monotonic()
    timed_out = False
    exit_code = -1
    oom_killed = False
    stdout = ""
    stderr = ""
    actual_runtime = runtime

    try:
        container = client.containers.create(
            image=SANDBOX_IMAGE,
            command=["python", "-I", "-c", req.code],
            network_mode="none",
            read_only=True,
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            user="65534:65534",
            pids_limit=64,
            mem_limit="128m",
            memswap_limit="128m",
            nano_cpus=500_000_000,
            tmpfs={"/tmp": "rw,noexec,nosuid,size=32m"},
            runtime=runtime,
            detach=True,
        )
        container.start()
        try:
            res = container.wait(timeout=SANDBOX_TIMEOUT)
            exit_code = int(res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        state = attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = (attrs.get("HostConfig") or {}).get("Runtime") or runtime
        stdout = container.logs(stdout=True, stderr=False).decode("utf-8", errors="replace")[:4000]
        stderr = container.logs(stdout=False, stderr=True).decode("utf-8", errors="replace")[:2000]

        if timed_out:
            SANDBOX_RUNS_TOTAL.labels(outcome="timeout").inc()
        elif exit_code == 0:
            SANDBOX_RUNS_TOTAL.labels(outcome="ok").inc()
        else:
            SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()

        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": stdout,
            "stderr": stderr,
            "oom_killed": oom_killed,
            "runtime": actual_runtime,
            "seconds": round(time.monotonic() - t0, 3),
        }
    except Exception as exc:
        SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass
