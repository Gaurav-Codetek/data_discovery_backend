# main.py
from __future__ import annotations

import os
import uuid
import logging
from pathlib import Path
from typing import Optional, Dict, Tuple, List, Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

# Your modules
from dq_checker import router as dq_router
from models import QueryRequest
from session_store import append_history, get_or_create_session
from rag_engine import (
    answer_query,
    load_catalog_index_from_nested,
    build_table_vectorstore,
    build_table_map,
)

import re
from urllib.parse import quote

log = logging.getLogger("uvicorn")
app = FastAPI(title="RAG SQL API")


# ----------------------------
# CONFIG
# ----------------------------
JSON_PATH = os.getenv("CATALOG_JSON_PATH", "main_file.json")
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "http://localhost:5173")
TABLE_APP_BASE_URL = os.getenv("TABLE_APP_BASE_URL", "http://localhost:5173")
DATA_FRESHNESS = os.getenv("DATA_FRESHNESS")
DEFAULT_CATALOG = os.getenv("DEFAULT_CATALOG")
DATA_QUALITY = os.getenv("DATA_QUALITY")
DATA_PROFILING = os.getenv("DATA_PROFILING")
DATA_DOCUMENTATION=os.getenv("DATA_DOCUMENTATION")
PREFERRED_SCHEMAS: List[str] = [
    s.strip().lower() for s in os.getenv("PREFERRED_SCHEMAS", "").split(",") if s.strip()
]

# Strict table validation (400 on unresolved tables) toggle
STRICT_TABLE_VALIDATION = os.getenv("STRICT_TABLE_VALIDATION", "false").lower() in ("1", "true", "yes")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in CORS_ORIGINS.split(",") if o.strip()],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(dq_router)

# ----------------------------
# GLOBAL STATE
# ----------------------------
_catalog_index = None
_table_vs = None
_table_map: Dict[Tuple[str, str, str], Any] = {}
_column_vs_cache: Dict[Tuple[str, str, str], object] = {}

_table_by_tuple: Dict[Tuple[str, str, str], Any] = {}
_table_by_fqn_lower: Dict[str, Any] = {}
_table_by_schema_table_lower: Dict[str, Any] = {}
_tables_by_table_lower: Dict[str, List[Any]] = {}
_table_payload_by_tuple: Dict[Tuple[str, str, str], Dict[str, Any]] = {}


def _normalize_base_url(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    return url[:-1] if url.endswith("/") else url


def _resolve_existing_path(path: str) -> Path:
    candidate = Path(path)
    if candidate.exists():
        return candidate

    local_candidate = (Path(__file__).resolve().parent / path).resolve()
    if local_candidate.exists():
        return local_candidate

    return candidate


TABLE_APP_BASE_URL = _normalize_base_url(TABLE_APP_BASE_URL)
DATA_FRESHNESS = _normalize_base_url(DATA_FRESHNESS)
DATA_QUALITY =  _normalize_base_url(DATA_QUALITY)
DATA_PROFILING = _normalize_base_url(DATA_PROFILING)
DATA_DOCUMENTATION = _normalize_base_url(DATA_DOCUMENTATION)
# ----------------------------
# STARTUP
# ----------------------------
@app.on_event("startup")
def startup():
    global _catalog_index, _table_vs, _table_map

    resolved_json_path = _resolve_existing_path(JSON_PATH)
    if not JSON_PATH or not resolved_json_path.exists():
        raise RuntimeError(f"Catalog JSON not found: {JSON_PATH}")

    log.info(f"Loading catalog from: {resolved_json_path}")
    _catalog_index = load_catalog_index_from_nested(str(resolved_json_path))
    _table_vs = build_table_vectorstore(_catalog_index)
    _table_map = build_table_map(_catalog_index)
    
    _build_secondary_indexes(_table_map)

    log.info(f"Catalog loaded: {len(_catalog_index.tables)} tables")


# ----------------------------
# SECONDARY INDEXES
# ----------------------------
def _build_secondary_indexes(table_map: Dict[Tuple[str, str, str], Any]):
    global _table_by_tuple, _table_by_fqn_lower, _table_by_schema_table_lower, _tables_by_table_lower, _table_payload_by_tuple

    _table_by_tuple = table_map
    by_fqn: Dict[str, Any] = {}
    by_st: Dict[str, Any] = {}
    by_t: Dict[str, List[Any]] = {}
    payloads: Dict[Tuple[str, str, str], Dict[str, Any]] = {}

    for (cat, sch, tbl), entry in table_map.items():
        cat_s = (cat or "").strip()
        sch_s = (sch or "").strip()
        tbl_s = (tbl or "").strip()

        fqn_key = ".".join([p for p in [cat_s, sch_s, tbl_s] if p]).lower()
        st_key = ".".join([p for p in [sch_s, tbl_s] if p]).lower()
        t_key = tbl_s.lower()

        if fqn_key:
            by_fqn[fqn_key] = entry
        if st_key:
            by_st[st_key] = entry
        if t_key:
            by_t.setdefault(t_key, []).append(entry)

        payloads[(cat, sch, tbl)] = _build_table_payload(_entry_to_plain_dict(entry))

    _table_by_fqn_lower = by_fqn
    _table_by_schema_table_lower = by_st
    _tables_by_table_lower = by_t
    _table_payload_by_tuple = payloads


# ----------------------------
# HELPERS
# ----------------------------
def _get_attr(obj: Any, key: str, default=None):
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _entry_to_plain_dict(entry: Any) -> dict:
    catalog = _get_attr(entry, "catalog")
    schema = _get_attr(entry, "schema")
    name = _get_attr(entry, "name") or _get_attr(entry, "table") or _get_attr(entry, "id") or _get_attr(entry,"table_name")
    display_name = _get_attr(entry, "display_name") or name
    description = _get_attr(entry, "description")
    columns = _get_attr(entry, "columns") or []
    _id = _get_attr(entry, "id")

    return {
        "catalog": catalog,
        "schema": schema,
        "name": name,
        "display_name": display_name,
        "description": description,
        "columns": columns,
        "id": _id,
    }




def _fqn(catalog: Optional[str], schema: Optional[str], name: str) -> str:
    return ".".join([p for p in [catalog, schema, name] if p])


def _slugify_fqn(fqn: str) -> str:
    return quote(fqn, safe="._")


def _link(base_url: Optional[str], slug: str) -> Optional[str]:
    if not base_url:
        return None
    base_url = base_url.rstrip("/")
    return f"{base_url}/{slug}"

def _split_ident(raw: str) -> Tuple[Optional[str], Optional[str], str]:
    if not raw:
        return (None, None, "")
    token = raw.strip()
    token = token.split()[0]
    token = token.replace('"', "").replace("`", "")
    parts = token.split(".")
    if len(parts) == 1:
        return (None, None, parts[0])
    if len(parts) == 2:
        return (None, parts[0], parts[1])
    return (parts[-3], parts[-2], parts[-1])

def _freshness_link(base_url: Optional[str], slug: str) -> Optional[str]:
    if not base_url:
        return None
    base_url = base_url.rstrip("/")
    return f"{base_url}/{slug}"

def _Quality_link(base_url: Optional[str], slug: str) -> Optional[str]:
    if not base_url:
        return None
    base_url = base_url.rstrip("/")
    return f"{base_url}/{slug}"

def _Profile_link(base_url: Optional[str], slug: str) -> Optional[str]:
    if not base_url:
        return None
    base_url = base_url.rstrip("/")
    return f"{base_url}/{slug}"


def _build_table_payload(entry_dict: dict) -> Dict[str, Any]:
    fqn = _fqn(entry_dict["catalog"], entry_dict["schema"], entry_dict["name"])
    slug = _slugify_fqn(fqn)
    return {
        "id": entry_dict["id"] or fqn,
        "catalog": entry_dict["catalog"],
        "schema": entry_dict["schema"],
        "name": entry_dict["name"],
        "display_name": entry_dict["display_name"],
        "description": entry_dict["description"],
        "columns": entry_dict["columns"],
        "links": [
            {"rel": "profiling", "title": "profiling", "href": _Profile_link(DATA_PROFILING, slug)},
            {"rel": "quality", "title": "quality", "href": _Quality_link(DATA_QUALITY, slug)},
            {"rel": "lineage", "title": "Lineage", "href": _link(TABLE_APP_BASE_URL, slug)},
            {"rel": "freshness", "title": "freshness", "href": _freshness_link(DATA_FRESHNESS, slug)},
            {"rel": "autodoc", "title": "autodoc", "href": _link(DATA_DOCUMENTATION, slug)},
        ],
    }


def extract_tables_from_sql(sql: str) -> List[str]:
    """
    Best-effort fallback parser: finds table-like tokens after FROM/JOIN.
    Not a full SQL parser.
    """
    if not sql:
        return []
    sql = re.sub(r"\s+", " ", sql)
    pat = re.compile(r"\b(?:FROM|JOIN)\s+([a-zA-Z0-9_\"`.]+)", re.IGNORECASE)

    out: List[str] = []
    for m in pat.finditer(sql):
        raw = m.group(1)
        if raw and raw not in out:
            out.append(raw)
    return out


def _prefer_entries(entries: List[Any]) -> List[Any]:
    if not entries or not PREFERRED_SCHEMAS:
        return entries
    preferred = [e for e in entries if (_get_attr(e, "schema") or "").lower() in PREFERRED_SCHEMAS]
    return preferred or entries


def resolve_tables_used(raw_tables: List[str]) -> List[dict]:
    """
    Resolve raw table tokens (strings) to catalog entries in plain dict form.
    Unresolved tables are silently ignored by this function.
    """
    resolved: List[Any] = []

    for raw in raw_tables:
        cat, sch, tbl = _split_ident(raw)
        cat_l = (cat or "").lower()
        sch_l = (sch or "").lower()
        tbl_l = (tbl or "").lower()

        candidate = None

        # 1. Full FQN
        if cat_l and sch_l and tbl_l:
            candidate = _table_by_fqn_lower.get(f"{cat_l}.{sch_l}.{tbl_l}")

        # 2. schema.table
        if not candidate and sch_l:
            candidate = _table_by_schema_table_lower.get(f"{sch_l}.{tbl_l}")

        # 3. table only
        if not candidate:
            options = _tables_by_table_lower.get(tbl_l, [])
            options = _prefer_entries(options)

            if len(options) == 1:
                candidate = options[0]
            elif len(options) > 1 and DEFAULT_CATALOG:
                for e in options:
                    if (_get_attr(e, "catalog") or "").lower() == DEFAULT_CATALOG.lower():
                        candidate = e
                        break
                if not candidate:
                    log.warning(
                        "Ambiguous table '%s' resolved by first option after DEFAULT_CATALOG miss; options=%d",
                        tbl, len(options)
                    )
                    candidate = options[0]
            elif len(options) > 1:
                log.warning(
                    "Ambiguous table '%s' resolved by first option; consider setting PREFERRED_SCHEMAS/DEFAULT_CATALOG; options=%d",
                    tbl, len(options)
                )
                candidate = options[0]

        if candidate:
            resolved.append(candidate)

    # Dedupe & convert
    seen = set()
    out: List[dict] = []

    for e in resolved:
        ed = _entry_to_plain_dict(e)
        key = (
            (ed["catalog"] or "").lower(),
            (ed["schema"] or "").lower(),
            (ed["name"] or "").lower(),
        )
        if key in seen:
            continue
        seen.add(key)
        tuple_key = (ed["catalog"], ed["schema"], ed["name"])
        out.append(_table_payload_by_tuple.get(tuple_key, _build_table_payload(ed)))

    return out


def resolve_tables_with_unresolved(raw_tables: List[str]) -> Tuple[List[dict], List[str]]:
    """
    Resolve and also return unresolved raw names.

    Returns:
        (resolved_payload, unresolved_raw_names)
    """
    if not raw_tables:
        return [], []

    resolved_payload = resolve_tables_used(raw_tables)

    # Build a set of normalized forms for resolved items to match against raw inputs.
    normalized_resolved_keys = set()
    for item in resolved_payload:
        cat = (item.get("catalog") or "").lower()
        sch = (item.get("schema") or "").lower()
        tbl = (item.get("name") or "").lower()
        if tbl:
            normalized_resolved_keys.add(tbl)
        if sch and tbl:
            normalized_resolved_keys.add(f"{sch}.{tbl}")
        if cat and sch and tbl:
            normalized_resolved_keys.add(f"{cat}.{sch}.{tbl}")

    unresolved: List[str] = []
    for raw in raw_tables:
        cat, sch, tbl = _split_ident(str(raw))
        cat_l = (cat or "").lower()
        sch_l = (sch or "").lower()
        tbl_l = (tbl or "").lower()
        candidates = [
            tbl_l,
            ".".join([p for p in [sch_l, tbl_l] if p]),
            ".".join([p for p in [cat_l, sch_l, tbl_l] if p]),
        ]
        if not any(c for c in candidates if c in normalized_resolved_keys):
            unresolved.append(str(raw))

    return resolved_payload, unresolved


# ----------------------------
# ENDPOINTS
# ----------------------------
@app.get("/healthz")
@app.get("/api/healthz")
def healthz():
    ok = all([_catalog_index, _table_vs, _table_map])
    return {"status": "ok" if ok else "initializing"}


@app.post("/query")
@app.post("/api/query")
def query(req: QueryRequest):
    if not req.question or not req.question.strip():
        raise HTTPException(status_code=400, detail="Missing 'question'")

    # session
    if not req.session_id:
        session_id = str(uuid.uuid4())
    else:
        session_id = req.session_id

    session = get_or_create_session(session_id)
    chat_history = session.get("chat_history", [])

    if not _catalog_index or not _table_vs or not _table_map:
        raise HTTPException(status_code=503, detail="Engine not ready")

    # Call engine
    try:
        result = answer_query(
            _catalog_index,
            req.question,
            table_vs=_table_vs,
            column_vs_cache=_column_vs_cache,
            table_map=_table_map,
            chat_history=chat_history
        )
    except Exception as e:
        log.exception("Query failed")
        raise HTTPException(status_code=500, detail=str(e))

    if not result:
        raise HTTPException(status_code=500, detail="Query engine returned no result.")

    if result and result.get("sql"):
        append_history(session_id, req.question, result["sql"])

    # -----------------------------------
    # SQL (may be empty for metadata)
    # -----------------------------------
    sql = (result.get("sql") or "").strip()
    # -----------------------------------
    # TABLE RESOLUTION (metadata+SQL)
    # -----------------------------------
    raw_tables = result.get("allowed_tables")
    log.debug("Resolved raw tables from engine: %s", raw_tables)

    # fallback: parse SQL if needed
    if not raw_tables:
        raw_tables = extract_tables_from_sql(sql)

    tables_used_payload: List[dict] = []
    unresolved_tables: List[str] = []

    def is_dict_like(x: Any) -> bool:
        if isinstance(x, dict):
            return True
        return any(hasattr(x, attr) for attr in ["name", "table", "catalog", "schema", "columns"])

    if raw_tables:
        if isinstance(raw_tables, list) and len(raw_tables) > 0 and not isinstance(raw_tables[0], str) and is_dict_like(raw_tables[0]):
            # Direct objects: treat as trusted catalog entries
            for t in raw_tables:
                ed = _entry_to_plain_dict(t)
                tuple_key = (ed["catalog"], ed["schema"], ed["name"])
                tables_used_payload.append(_table_payload_by_tuple.get(tuple_key, _build_table_payload(ed)))
            unresolved_tables = []  # assume engine-provided objects are valid
        else:
            # List[str] → resolve and capture unresolved
            tables_used_payload, unresolved_tables = resolve_tables_with_unresolved([str(x) for x in raw_tables])

    # Strict validation: fail if unresolved exist
    if STRICT_TABLE_VALIDATION and unresolved_tables:
        log.warning("Unresolved table references: %s", unresolved_tables)
        raise HTTPException(
            status_code=400,
            detail={
                "message": "One or more referenced tables could not be resolved against the catalog.",
                "unresolved_tables": unresolved_tables
            }
        )
    # print(tables_used_payload)
    # -----------------------------------
    # RESPONSE (supports both SQL + metadata)
    # -----------------------------------
    response_body: Dict[str, Any] = {
        "session_id": session_id,
        "result": {
            "sql": sql,
            "columns": result.get("column"),
            "rows": result.get("row"),
            "metadata": result.get("metadata"),       # passthrough if engine returns it
            "intent": result.get("intent"),           # optional: useful for frontend
        },
        "tables_used": tables_used_payload
    }

    # Lenient mode: include warnings if unresolved
    if unresolved_tables:
        response_body["warnings"] = {"unresolved_tables": unresolved_tables}

    return response_body


