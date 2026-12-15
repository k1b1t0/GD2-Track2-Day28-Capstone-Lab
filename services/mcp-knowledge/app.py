import contextlib
import contextvars
import os
from typing import Any

import httpx
import jwt
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

JWT_SECRET = os.environ["JWT_SECRET"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ["MCP_KNOWLEDGE_LITELLM_KEY"]
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]

VALID_ROLES = {"viewer", "analyst", "admin", "research"}
ALLOWED_DOC_ROLES = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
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


def require_claims(tool_name: str) -> dict[str, Any]:
    claims = current_claims.get()
    if not claims:
        MCP_CALLS_TOTAL.labels(server="mcp-knowledge", tool=tool_name, outcome="denied").inc()
        raise PermissionError("401 Unauthorized: missing JWT")
    return claims


mcp = FastMCP("mcp-knowledge", stateless_http=True)


@mcp.tool()
def search_documents(query: str, top_k: int = 5, category: str | None = None) -> dict[str, Any]:
    """Semantic search over internal policy documents in Qdrant, filtered by caller's role. Allowed roles: viewer, analyst, admin, research."""
    claims = require_claims("search_documents")
    if not query or not query.strip():
        raise ValueError("query must not be empty")
    top_k = max(1, min(int(top_k), 15))
    allowed = ALLOWED_DOC_ROLES[claims["role"]]

    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {LITELLM_KEY}"},
            json={"model": "embed", "input": [query[:350]]},
        )
        resp.raise_for_status()
        vec = resp.json()["data"][0]["embedding"]

    must_conditions: list[qmodels.Condition] = [
        qmodels.FieldCondition(key="min_role", match=qmodels.MatchAny(any=allowed)),
    ]
    if category:
        must_conditions.append(
            qmodels.FieldCondition(key="category", match=qmodels.MatchValue(value=category))
        )

    qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
    hits = qc.query_points(
        collection_name="docs",
        query=vec,
        query_filter=qmodels.Filter(must=must_conditions),
        limit=top_k,
        with_payload=True,
    ).points

    results = []
    for h in hits:
        p = h.payload or {}
        results.append(
            {
                "doc_id": p.get("doc_id"),
                "title": p.get("title"),
                "category": p.get("category"),
                "min_role": p.get("min_role"),
                "content": p.get("content"),
                "score": round(float(h.score), 4),
            }
        )
    MCP_CALLS_TOTAL.labels(server="mcp-knowledge", tool="search_documents", outcome="ok").inc()
    return {"count": len(results), "documents": results}


@mcp.tool()
def get_document(doc_id: str) -> dict[str, Any]:
    """Retrieve a specific policy document by doc_id (e.g. DOC-CREDIT-01), filtered by caller's role. Allowed roles: viewer, analyst, admin, research."""
    claims = require_claims("get_document")
    allowed = ALLOWED_DOC_ROLES[claims["role"]]
    qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
    points, _ = qc.scroll(
        collection_name="docs",
        scroll_filter=qmodels.Filter(
            must=[
                qmodels.FieldCondition(key="doc_id", match=qmodels.MatchValue(value=doc_id)),
                qmodels.FieldCondition(key="min_role", match=qmodels.MatchAny(any=allowed)),
            ]
        ),
        limit=1,
        with_payload=True,
    )
    if not points:
        MCP_CALLS_TOTAL.labels(server="mcp-knowledge", tool="get_document", outcome="not_found").inc()
        return {"error": f"Document {doc_id} not found or access denied"}
    MCP_CALLS_TOTAL.labels(server="mcp-knowledge", tool="get_document", outcome="ok").inc()
    return points[0].payload or {}


mcp_asgi = mcp.streamable_http_app()


@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-knowledge", lifespan=lifespan)


@app.middleware("http")
async def jwt_middleware(request: Request, call_next):
    if request.url.path in {"/health", "/metrics"}:
        return await call_next(request)
    raw_auth = (
        request.headers.get("x-mcp-knowledge-authorization")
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
