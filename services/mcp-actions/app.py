import contextlib
import contextvars
import hashlib
import os
import re
from typing import Any

import jwt
import psycopg
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row

JWT_SECRET = os.environ["JWT_SECRET"]
PG_APP_DSN = os.environ["PG_APP_DSN"]

VALID_ROLES = {"viewer", "analyst", "admin", "research"}
ALLOWED_ROLES = {"analyst", "admin"}
ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")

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


def require_action_role() -> dict[str, Any]:
    claims = current_claims.get()
    if not claims:
        MCP_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="denied").inc()
        raise PermissionError("401 Unauthorized: missing JWT")
    role = claims["role"]
    if role not in ALLOWED_ROLES:
        MCP_DENIED_TOTAL.labels(tool="create_credit_request", role=role).inc()
        MCP_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: role '{role}' cannot call 'create_credit_request'")
    return claims


mcp = FastMCP("mcp-actions", stateless_http=True)


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Create a credit limit increase request in ERP (idempotent). Allowed roles: analyst, admin ONLY (viewer forbidden)."""
    require_action_role()
    if not ACCOUNT_ID_RE.match(account_id or ""):
        raise ValueError("account_id must match C-<digits>")
    requested_vnd = int(requested_vnd)
    if requested_vnd <= 0 or requested_vnd > 5_000_000_000:
        raise ValueError("requested_vnd must be > 0 and <= 5,000,000,000")
    if not reason or not reason.strip():
        raise ValueError("reason must not be empty")
    if not idempotency_key or not (8 <= len(idempotency_key) <= 80):
        raise ValueError("idempotency_key length must be between 8 and 80 characters")

    req_num = int(hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:8], 16) % 900000 + 100000
    request_id = f"R-{req_num}"

    with psycopg.connect(PG_APP_DSN, row_factory=dict_row) as conn:
        acc = conn.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,)).fetchone()
        if not acc:
            raise ValueError(f"Account {account_id} does not exist")

        row = conn.execute(
            """
            INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key)
            VALUES (%s, %s, %s, %s, 'submitted', %s)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id, status
            """,
            (request_id, account_id, requested_vnd, reason.strip(), idempotency_key),
        ).fetchone()
        conn.commit()

        if row is not None:
            MCP_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="created").inc()
            return {
                "request_id": row["id"],
                "status": row["status"],
                "created": True,
                "idempotent_replay": False,
            }

        existing = conn.execute(
            "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
            (idempotency_key,),
        ).fetchone()
        MCP_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="replay").inc()
        return {
            "request_id": existing["id"],
            "status": existing["status"],
            "created": False,
            "idempotent_replay": True,
        }


mcp_asgi = mcp.streamable_http_app()


@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-actions", lifespan=lifespan)


@app.middleware("http")
async def jwt_middleware(request: Request, call_next):
    if request.url.path in {"/health", "/metrics"}:
        return await call_next(request)
    raw_auth = (
        request.headers.get("x-mcp-actions-authorization")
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
