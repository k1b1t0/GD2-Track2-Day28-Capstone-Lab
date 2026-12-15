import contextlib
import contextvars
import os
from typing import Any

import httpx
import jwt
import psycopg
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row

JWT_SECRET = os.environ["JWT_SECRET"]
PG_APP_DSN = os.environ["PG_APP_DSN"]
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:28116")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

VALID_ROLES = {"viewer", "analyst", "admin", "research"}
TOOL_ROLES = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
}

MCP_CALLS_TOTAL = Counter("day28_mcp_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
MCP_DENIED_TOTAL = Counter("day28_mcp_tool_denied_total", "MCP denied tool calls", ["tool", "role"])

current_claims: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("current_claims", default=None)


def verify_jwt_token(raw_header: str) -> dict[str, Any]:
    if not raw_header or not raw_header.startswith("Bearer "):
        raise PermissionError("Missing Bearer token")
    token = raw_header.removeprefix("Bearer ").strip()
    try:
        claims = jwt.decode(
            token,
            JWT_SECRET,
            algorithms=["HS256"],
            issuer="vin-day28",
            options={"require": ["exp", "sub", "role"]},
        )
    except jwt.PyJWTError as exc:
        raise PermissionError(f"Invalid JWT: {exc}") from exc
    if claims.get("role") not in VALID_ROLES:
        raise PermissionError("Invalid role in JWT")
    return claims


def require_role(tool_name: str) -> dict[str, Any]:
    claims = current_claims.get()
    if not claims:
        MCP_CALLS_TOTAL.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError("401 Unauthorized: missing JWT")
    role = claims["role"]
    if role not in TOOL_ROLES[tool_name]:
        MCP_DENIED_TOTAL.labels(tool=tool_name, role=role).inc()
        MCP_CALLS_TOTAL.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: role '{role}' cannot call '{tool_name}'")
    return claims


mcp = FastMCP("mcp-data", stateless_http=True)


@mcp.tool()
def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Describe available datasets/tables in CRM, ERP, and Gold Lakehouse. Allowed roles: viewer, analyst, admin, research."""
    require_role("describe_dataset")
    with httpx.Client(timeout=15.0) as client:
        resp = client.get(f"{PIPELINE_URL}/tables", headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"})
        resp.raise_for_status()
        tables = resp.json()
    MCP_CALLS_TOTAL.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
    if name:
        matched = {k: v for k, v in tables.items() if name.lower() in k.lower()}
        return {"datasets": matched, "confirmed_revenue_definition": "sum(amount_vnd) for orders with status IN ('confirmed', 'paid')"}
    return {"datasets": tables, "confirmed_revenue_definition": "sum(amount_vnd) for orders with status IN ('confirmed', 'paid')"}


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Read customer accounts from CRM (crm.accounts). Allowed roles: viewer, analyst, admin."""
    require_role("read_crm")
    limit = max(1, min(int(limit), 100))
    clauses = []
    params: list[Any] = []
    if account_id:
        clauses.append("id = %s")
        params.append(account_id)
    if region:
        clauses.append("region = %s")
        params.append(region)
    if segment:
        clauses.append("segment = %s")
        params.append(segment)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts {where} ORDER BY id LIMIT %s"
    params.append(limit)
    with psycopg.connect(PG_APP_DSN, row_factory=dict_row) as conn:
        rows = conn.execute(sql, params).fetchall()
    for r in rows:
        r["updated_at"] = r["updated_at"].isoformat()
    MCP_CALLS_TOTAL.labels(server="mcp-data", tool="read_crm", outcome="ok").inc()
    return {"count": len(rows), "accounts": rows}


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Read ERP orders (kind='orders') or credit requests (kind='credit_requests'). Allowed roles: analyst, admin ONLY (viewer forbidden)."""
    require_role("read_erp")
    if kind not in {"orders", "credit_requests"}:
        raise ValueError("kind must be 'orders' or 'credit_requests'")
    limit = max(1, min(int(limit), 100))
    clauses = []
    params: list[Any] = []
    if account_id:
        clauses.append("account_id = %s")
        params.append(account_id)
    if status:
        clauses.append("status = %s")
        params.append(status)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    table = "erp.orders" if kind == "orders" else "erp.credit_requests"
    sql = f"SELECT * FROM {table} {where} ORDER BY updated_at DESC, id DESC LIMIT %s"
    params.append(limit)
    with psycopg.connect(PG_APP_DSN, row_factory=dict_row) as conn:
        rows = conn.execute(sql, params).fetchall()
    for r in rows:
        r["updated_at"] = r["updated_at"].isoformat()
    MCP_CALLS_TOTAL.labels(server="mcp-data", tool="read_erp", outcome="ok").inc()
    return {"kind": kind, "count": len(rows), "records": rows}


@mcp.tool()
def query_gold(view: str = "account_facts", account_id: str | None = None) -> dict[str, Any]:
    """Query published Gold Lakehouse views ('account_facts' requires account_id, or 'region_summary'). Always returns gold_version. Allowed roles: viewer, analyst, admin."""
    require_role("query_gold")
    if view not in {"account_facts", "region_summary"}:
        raise ValueError("view must be 'account_facts' or 'region_summary'")
    headers = {"Authorization": f"Bearer {PIPELINE_TOKEN}"}
    with httpx.Client(timeout=15.0) as client:
        if view == "account_facts":
            if not account_id:
                raise ValueError("account_id is required when view='account_facts'")
            resp = client.get(f"{PIPELINE_URL}/facts/{account_id}", headers=headers)
        else:
            resp = client.get(f"{PIPELINE_URL}/gold/region_summary", headers=headers)
        if resp.status_code == 404:
            MCP_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="not_found").inc()
            return {"error": resp.json().get("detail", "Not found")}
        resp.raise_for_status()
        data = resp.json()
    MCP_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
    return data


@mcp.tool()
def get_lineage(limit: int = 10) -> dict[str, Any]:
    """Get recent OpenLineage events and current published Gold version. Allowed roles: viewer, analyst, admin."""
    require_role("get_lineage")
    limit = max(1, min(int(limit), 50))
    headers = {"Authorization": f"Bearer {PIPELINE_TOKEN}"}
    with httpx.Client(timeout=15.0) as client:
        pub = client.get(f"{PIPELINE_URL}/publication", headers=headers).json()
        lin = client.get(f"{PIPELINE_URL}/lineage/events", params={"limit": limit}, headers=headers).json()
    MCP_CALLS_TOTAL.labels(server="mcp-data", tool="get_lineage", outcome="ok").inc()
    return {"publication": pub, "lineage": lin}


mcp_asgi = mcp.streamable_http_app()


@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-data", lifespan=lifespan)


@app.middleware("http")
async def jwt_middleware(request: Request, call_next):
    if request.url.path in {"/health", "/metrics"}:
        return await call_next(request)
    raw_auth = (
        request.headers.get("x-mcp-data-authorization")
        or request.headers.get("authorization")
        or ""
    )
    try:
        claims = verify_jwt_token(raw_auth)
    except PermissionError as exc:
        return JSONResponse(status_code=401, content={"detail": str(exc)})
    token_ctx = current_claims.set(claims)
    try:
        return await call_next(request)
    finally:
        current_claims.reset(token_ctx)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.mount("/", mcp_asgi)
