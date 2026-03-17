# # rag_engine.py
# from __future__ import annotations

# import os
# import re
# import json
# import logging
# from pathlib import Path
# from typing import (
#     Any, Dict, List, Optional, Tuple, Set, Literal
# )

# import pandas as pd
# from pydantic import BaseModel, Field, ValidationError

# # Optional: load .env if python-dotenv is available
# try:
#     from dotenv import load_dotenv
#     load_dotenv()
# except Exception:
#     pass

# # Databricks SQL connector
# from databricks import sql

# # LangChain + models
# from langchain_google_genai import ChatGoogleGenerativeAI
# from langchain_community.vectorstores import FAISS
# from langchain_huggingface import HuggingFaceEmbeddings
# from langchain_openai import OpenAI
# # HTTP + caching
# import requests
# from requests.utils import quote
# from functools import lru_cache

# log = logging.getLogger(__name__)

# # ------------------------------------------------------------------------------
# # Environment toggles and optional config
# # ------------------------------------------------------------------------------
# NO_SQL_MODE = os.getenv("NO_SQL_MODE", "false").strip().lower() in {"1", "true", "yes", "y", "on"}

# DIM_MAP_PATH = os.getenv("DIM_MAP_PATH")

# LINEAGE_API_URL = os.getenv("LINEAGE_API_URL")              # e.g., "https://your-service/lineage"
# LINEAGE_API_AUTH = os.getenv("LINEAGE_API_AUTH")            # e.g., "Bearer <token>"
# LINEAGE_API_QUERY_PARAM = os.getenv("LINEAGE_API_QUERY_PARAM", "table")  # kept for reference
# LINEAGE_API_TIMEOUT_SECS = int(os.getenv("LINEAGE_API_TIMEOUT_SECS", "8"))
# LINEAGE_FILTER_TO_INDEX = os.getenv("LINEAGE_FILTER_TO_INDEX", "true").strip().lower() in {
#     "1", "true", "yes", "y", "on"
# }

# EMBED_MODEL_NAME = os.getenv("HF_EMBED_MODEL", "sentence-transformers/all-MiniLM-L6-v2")

# # ------------------------------------------------------------------------------
# # Lazy singletons (LLM + Embeddings)
# # ------------------------------------------------------------------------------

# @lru_cache(maxsize=1)
# def get_llm() -> ChatGoogleGenerativeAI:
#     key = os.getenv("GOOGLE_API_KEY")
#     if not key:
#         raise RuntimeError("Missing GOOGLE_API_KEY")
#     return ChatGoogleGenerativeAI(model="gemini-2.5-flash", api_key=key, temperature=0)


# @lru_cache(maxsize=1)
# def get_embeddings() -> HuggingFaceEmbeddings:
#     return HuggingFaceEmbeddings(
#         model_name=EMBED_MODEL_NAME,
#         encode_kwargs={"normalize_embeddings": True},
#     )


# # ------------------------------------------------------------------------------
# # Pydantic MODELS matching your nested JSON + normalized models
# # ------------------------------------------------------------------------------
# class Column(BaseModel):
#     column_name: str
#     data_type: str
#     description: Optional[str] = None


# class TablePayload(BaseModel):
#     table_name: str
#     table_description: Optional[str] = None
#     columns: List[Column] = Field(default_factory=list)


# class NestedTableItem(BaseModel):
#     """
#     Your JSON item shape:
#     {
#       "catalog": "...",
#       "schema": "...",
#       "table": {
#         "table_name": "...",
#         "table_description": "...",
#         "columns": [ ... ]
#       }
#     }
#     """
#     catalog: str
#     schema: str
#     table: TablePayload


# class TableEntry(BaseModel):
#     catalog: str
#     schema: str
#     table_name: str
#     table_description: Optional[str] = None
#     columns: List[Column] = Field(default_factory=list)


# class CatalogIndex(BaseModel):
#     """Flat list of tables, each with its own (catalog, schema)."""
#     tables: List[TableEntry]


# # ------------------------------------------------------------------------------
# # JSON LOADER (expects nested list shape and normalizes it)
# # ------------------------------------------------------------------------------
# def load_catalog_index_from_nested(path: str) -> CatalogIndex:
#     """
#     Load JSON in the shape:
#     [
#       {
#         "catalog": "...",
#         "schema": "...",
#         "table": {
#           "table_name": "...",
#           "table_description": "...",
#           "columns": [ ... ]
#         }
#       },
#       ...
#     ]
#     Convert to a normalized CatalogIndex with flat TableEntry records.
#     """
#     p = Path(path)
#     if not p.exists():
#         raise FileNotFoundError(f"Catalog JSON not found: {path}")

#     with p.open("r", encoding="utf-8") as f:
#         data = json.load(f)

#     if not isinstance(data, list):
#         raise ValueError("Expected a JSON array (list) at the top level.")

#     normalized: List[TableEntry] = []
#     for i, item in enumerate(data):
#         try:
#             parsed = NestedTableItem(**item)
#         except ValidationError as ve:
#             raise ValueError(f"Invalid JSON item at index {i}: {ve}") from ve

#         normalized.append(
#             TableEntry(
#                 catalog=parsed.catalog,
#                 schema=parsed.schema,
#                 table_name=parsed.table.table_name,
#                 table_description=parsed.table.table_description,
#                 columns=parsed.table.columns,
#             )
#         )

#     if not normalized:
#         raise ValueError("No tables found in JSON.")

#     return CatalogIndex(tables=normalized)


# # ------------------------------------------------------------------------------
# # Databricks SQL
# # ------------------------------------------------------------------------------
# def run_databricks_query(query: str) -> pd.DataFrame:
#     """
#     Execute SQL against Databricks SQL Warehouse using env vars:
#     DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, DATABRICKS_ACCESS_TOKEN
#     """
#     host = os.getenv("DATABRICKS_SERVER_HOSTNAME")
#     path = os.getenv("DATABRICKS_HTTP_PATH")
#     token = os.getenv("DATABRICKS_ACCESS_TOKEN")
#     if not (host and path and token):
#         raise RuntimeError("Missing Databricks env: DATABRICKS_SERVER_HOSTNAME / DATABRICKS_HTTP_PATH / DATABRICKS_ACCESS_TOKEN")

#     with sql.connect(
#         server_hostname=host,
#         http_path=path,
#         access_token=token,
#     ) as conn, conn.cursor() as cursor:
#         cursor.execute(query)
#         cols = [c[0] for c in cursor.description]
#         rows = cursor.fetchall()

#     return pd.DataFrame(rows, columns=cols)


# # ------------------------------------------------------------------------------
# # SQL Cleanup & Safety
# # ------------------------------------------------------------------------------
# _CODE_FENCE_RE = re.compile(r"^\s*```(?:sql)?\s*|\s*```\s*$", re.IGNORECASE | re.MULTILINE)

# def clean_sql(raw: str) -> str:
#     """
#     Normalize LLM output to a runnable SQL string:
#       - Remove markdown fences
#       - Keep only from first WITH/SELECT to the end (drop explanations)
#     """
#     if raw is None:
#         return ""
#     txt = _CODE_FENCE_RE.sub("", raw).strip()
#     m = re.search(r"(?is)\b(with|select)\b", txt)
#     if m:
#         txt = txt[m.start():].strip()
#     return txt


# def ensure_limit(sql_text: str, default_limit: int = 1000) -> str:
#     """Ensure a LIMIT clause exists (adds one if missing)."""
#     if not sql_text:
#         return sql_text
#     text = sql_text.strip()
#     if re.search(r"(?is)\blimit\s+\d+\b", text):
#         return text
#     if text.endswith(";"):
#         text = text[:-1].strip()
#     return f"{text}\nLIMIT {default_limit}"


# # Safer validator that supports CTEs and JOINs and multiple tables
# _COMMENT_INLINE_RE = re.compile(r"--.*?$", re.MULTILINE)
# _COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
# _STRING_RE = re.compile(
#     r"(\'([^\'\\]|\\.)*\')"     # '...'
#     r'|(\"([^\"\\]|\\.)*\")'    # "...'"
#     r"|(\`([^`\\]|\\.)*\`)",    # `...`
#     re.DOTALL,
# )

# _TABLE_FROM_JOIN_RE = re.compile(
#     r"""(?ix)
#     \b(from|join)\s+
#     (
#         (?:`[^`]+`|"[^"]+"|[a-zA-Z_][\w$]*)
#         (?:\.
#             (?:`[^`]+`|"[^"]+"|[a-zA-Z_][\w$]*)
#         ){0,2}
#     )
#     """,
# )

# _FORBIDDEN_KEYWORDS_RE = re.compile(
#     r"""(?ix)
#     \b(
#         update|insert|delete|merge|drop|alter|create|grant|revoke|
#         truncate|call|use|describe|desc|show
#     )\b
#     """
# )

# def _strip_comments_and_strings(sql_text: str) -> str:
#     sql_text = _COMMENT_BLOCK_RE.sub(" ", sql_text)
#     sql_text = _COMMENT_INLINE_RE.sub(" ", sql_text)
#     sql_text = _STRING_RE.sub("''", sql_text)
#     return sql_text


# def _normalize_identifier(identifier: str) -> str:
#     parts = []
#     for part in identifier.split("."):
#         p = part.strip()
#         if len(p) >= 2 and ((p[0] == p[-1] == "`") or (p[0] == p[-1] == '"')):
#             p = p[1:-1]
#         parts.append(p.lower())
#     return ".".join(parts)


# def is_safe_select(sql_text: str, allowed_tables: Set[str]) -> Tuple[bool, str]:
#     """
#     Validate a generated SQL query:
#       - Only a single SELECT (or WITH ... SELECT)
#       - No DDL/DML or forbidden keywords
#       - Only references allowed tables in FROM/JOIN
#     """
#     if not sql_text or not sql_text.strip():
#         return False, "Empty SQL."

#     raw = sql_text.strip()

#     if not re.match(r"(?is)^\s*(with\b|select\b)", raw):
#         return False, "Only SELECT statements (including CTE WITH) are allowed."

#     text = raw[:-1].strip() if raw.endswith(";") else raw
#     scrubbed = _strip_comments_and_strings(text)

#     if ";" in scrubbed:
#         return False, "Multiple statements detected."

#     if _FORBIDDEN_KEYWORDS_RE.search(scrubbed):
#         return False, "Forbidden keyword detected."

#     matches = _TABLE_FROM_JOIN_RE.findall(scrubbed)
#     extracted_tables = set()
#     for _kw, ident in matches:
#         norm = _normalize_identifier(ident)
#         if norm:
#             extracted_tables.add(norm)

#     if not extracted_tables:
#         return False, "No table found in query."

#     allowed_lower = {t.lower() for t in allowed_tables}
#     illegal = {t for t in extracted_tables if t not in allowed_lower}
#     if illegal:
#         return False, f"Query references tables not allowed: {sorted(illegal)}"

#     return True, ""


# # ------------------------------------------------------------------------------
# # Vector Store Builders
# # ------------------------------------------------------------------------------
# def build_table_vectorstore(index: CatalogIndex) -> FAISS:
#     """
#     Build an index over tables using richer text:
#     - table name, catalog, schema
#     - table description
#     - column names and descriptions
#     """
#     embeddings = get_embeddings()
#     texts, metadatas = [], []
#     for t in index.tables:
#         col_names = ", ".join([c.column_name for c in t.columns])
#         col_descs = "; ".join([f"{c.column_name}: {c.description}" for c in t.columns if c.description])
#         table_text = (
#             f"Catalog: {t.catalog}\n"
#             f"Schema: {t.schema}\n"
#             f"Table: {t.table_name}\n"
#             f"Table Description: {t.table_description or ''}\n"
#             f"Column Names: {col_names}\n"
#             f"Column Descriptions: {col_descs}"
#         )
#         texts.append(table_text)
#         metadatas.append({
#             "table_name": t.table_name,
#             "catalog": t.catalog,
#             "schema": t.schema,
#         })
#     return FAISS.from_texts(texts, embeddings, metadatas=metadatas)


# def build_column_vectorstore(table: TableEntry) -> FAISS:
#     embeddings = get_embeddings()
#     fq_table = f"{table.catalog}.{table.schema}.{table.table_name}"
#     texts, metadatas = [], []
#     for col in table.columns:
#         col_text = (
#             f"Table: {fq_table}\n"
#             f"Column: {col.column_name}\n"
#             f"Type: {col.data_type}\n"
#             f"Description: {col.description or ''}"
#         )
#         texts.append(col_text)
#         metadatas.append({
#             "column_name": col.column_name,
#             "data_type": col.data_type
#         })
#     return FAISS.from_texts(texts, embeddings, metadatas=metadatas)


# # ------------------------------------------------------------------------------
# # Intent Classification & Metadata Answering
# # ------------------------------------------------------------------------------
# Decision = Literal["METADATA_ONLY", "REQUIRES_SQL"]

# _DECISION_JSON_SCHEMA = (
#     'Return ONLY a compact JSON object on a single line with this shape:\n'
#     '{"decision":"METADATA_ONLY"|"REQUIRES_SQL"}'
# )

# _INTENT_SYSTEM_PROMPT = """You are a data governance assistant.
# Decide if a user's question can be answered exclusively from table metadata
# (table description, column names, column descriptions, data types) or requires querying actual data.

# Rules:
# - If the question asks about structure, definitions, schema, column meaning, data types → METADATA_ONLY
# - If the question asks for counts, sums, aggregations, filtering, sampling, example/actual values,
#   time-windowed results (e.g., latest/newest/last week), or anything requiring reading table rows → REQUIRES_SQL
# - If unsure/ambiguous → REQUIRES_SQL
# - Output must be STRICT JSON per the specified schema. No extra text.
# """

# def _safe_json_line(text: str) -> Dict[str, Any]:
#     m = re.search(r"\{.*\}", text.strip(), flags=re.DOTALL)
#     if not m:
#         raise ValueError("No JSON object found in model output.")
#     return json.loads(m.group(0))


# def _format_columns_for_prompt(cols: List[Column], max_cols: int = 200) -> str:
#     cols_slice = cols[:max_cols]
#     body = "\n".join(
#         f"- {c.column_name} ({c.data_type})" + (f": {c.description}" if c.description else "")
#         for c in cols_slice
#     )
#     if len(cols) > max_cols:
#         body += "\n[Note: columns list truncated for length]"
#     return body


# def classify_query_intent(
#     llm_client: ChatGoogleGenerativeAI,
#     question: str,
#     table_obj: TableEntry,
#     *,
#     max_cols: int = 200
# ) -> Decision:
#     """Return 'METADATA_ONLY' or 'REQUIRES_SQL'. Defaults to REQUIRES_SQL on any parse error."""
#     metadata_context = (
#         f"Table: {table_obj.catalog}.{table_obj.schema}.{table_obj.table_name}\n"
#         f"Table Description: {table_obj.table_description or 'None'}\n\n"
#         f"Columns:\n{_format_columns_for_prompt(table_obj.columns, max_cols=max_cols)}\n"
#     )

#     prompt = (
#         f"{_INTENT_SYSTEM_PROMPT}\n\n"
#         f"Metadata:\n{metadata_context}\n"
#         f"User Question:\n{question}\n\n"
#         f"{_DECISION_JSON_SCHEMA}\n"
#     )

#     response = llm_client.invoke(prompt)
#     raw = getattr(response, "content", "").strip()
#     try:
#         obj = _safe_json_line(raw)
#         decision = str(obj.get("decision", "")).strip().upper()
#         if decision not in ("METADATA_ONLY", "REQUIRES_SQL"):
#             return "REQUIRES_SQL"
#         return decision  # type: ignore
#     except Exception:
#         return "REQUIRES_SQL"


# def answer_from_metadata(
#     llm_client: ChatGoogleGenerativeAI,
#     question: str,
#     table_obj: TableEntry
# ) -> str:
#     """Answer strictly from metadata; never suggest running SQL."""
#     columns_str = "\n".join(
#         f"- {c.column_name} ({c.data_type})" + (f": {c.description}" if c.description else "")
#         for c in table_obj.columns
#     )
#     metadata_prompt = f"""
# You are a metadata assistant.

# Answer the user's question using ONLY the metadata below.
# - DO NOT speculate or infer actual data values.
# - DO NOT propose running SQL or querying data.
# - If the answer is not derivable from metadata, state that clearly and explain which metadata is missing.
# - Where possible, cite specific column names, data types, or the table description.

# Metadata:
# Table: {table_obj.catalog}.{table_obj.schema}.{table_obj.table_name}
# Description: {table_obj.table_description or 'None'}

# Columns:
# {columns_str}

# User Question:
# {question}
# """
#     response = llm_client.invoke(metadata_prompt)
#     return getattr(response, "content", "").strip()


# def answer_from_metadata_multi(
#     llm_client: ChatGoogleGenerativeAI,
#     question: str,
#     table_hits: List[Tuple[Any, Optional[float]]],  # (Document, score) or (Document, None)
#     table_map: Dict[Tuple[str, str, str], TableEntry],
# ) -> Tuple[str, List[Dict[str, Any]]]:
#     seen: Set[Tuple[str, str, str]] = set()
#     answers_struct: List[Dict[str, Any]] = []

#     for doc, score in table_hits:
#         md = getattr(doc, "metadata", {}) or {}
#         catalog = md.get("catalog")
#         schema = md.get("schema")
#         table_name = md.get("table_name")
#         if not catalog or not schema or not table_name:
#             continue
#         key = (catalog, schema, table_name)
#         if key in seen:
#             continue
#         seen.add(key)

#         table_obj = table_map.get(key)
#         if not table_obj:
#             continue

#         try:
#             ans = answer_from_metadata(llm_client, question, table_obj)
#         except Exception as e:
#             ans = f"[Error answering from metadata: {e}]"

#         answers_struct.append({
#             "catalog": catalog,
#             "schema": schema,
#             "table": table_name,
#             "score": float(score) if score is not None else None,
#             "answer": ans
#         })

#     blocks = []
#     for item in answers_struct:
#         header = f"--- {item['catalog']}.{item['schema']}.{item['table']} ---"
#         if item["score"] is not None:
#             header += f" (score: {item['score']:.3f})"
#         blocks.append(f"\n{header}\n{item['answer']}")

#     final_answer = "\n".join(blocks) if blocks else "No relevant tables found."
#     return final_answer, answers_struct


# # ------------------------------------------------------------------------------
# # Lineage (DIM) discovery
# # ------------------------------------------------------------------------------
# def _load_dim_map_from_file(path: Optional[str]) -> Dict[str, List[str]]:
#     """
#     Load a mapping {fact_fqn: [dim_fqn, ...]} from a JSON file if provided.
#     Returns {} if not set or file missing/invalid.
#     """
#     if not path:
#         return {}
#     p = Path(path)
#     if not p.exists():
#         log.warning("DIM_MAP_PATH set but file not found: %s", path)
#         return {}
#     try:
#         with p.open("r", encoding="utf-8") as f:
#             data = json.load(f)
#         if not isinstance(data, dict):
#             log.warning("DIM_MAP_PATH file must contain a JSON object mapping fact->dims.")
#             return {}
#         fixed = {}
#         for k, v in data.items():
#             if isinstance(v, list):
#                 fixed[str(k)] = [str(x) for x in v]
#         return fixed
#     except Exception as e:
#         log.warning("Failed to read DIM_MAP_PATH: %s", e)
#         return {}


# _DIM_MAP = _load_dim_map_from_file(DIM_MAP_PATH)


# def get_dim(selected_table_fqn: str, table_map: Dict[Tuple[str, str, str], TableEntry]) -> List[str]:
#     """
#     Return fully-qualified related tables (e.g., star-schema dims).
#     Strategy:
#       1) If a DIM map is provided via DIM_MAP_PATH env var, use it.
#       2) Else, heuristic within same catalog.schema:
#          - *_id or *_key columns suggest dims: dim_customer, customer, customer_dim
#          - date-like columns add dim_date/date_dim/calendar if present
#     Always return only tables that exist in table_map.
#     """
#     if selected_table_fqn in _DIM_MAP:
#         dims = _DIM_MAP[selected_table_fqn]
#         dim_keys = set(table_map.keys())
#         dims_valid = [d for d in dims if tuple(d.split(".")) in dim_keys]
#         if not dims_valid:
#             log.info("DIM map provided but no valid tables found for %s.", selected_table_fqn)
#         return dims_valid

#     try:
#         catalog, schema, table_name = selected_table_fqn.split(".")
#     except ValueError:
#         log.warning("Invalid selected_table_fqn: %s", selected_table_fqn)
#         return [selected_table_fqn]

#     same_ns_keys = [k for k in table_map.keys() if k[0] == catalog and k[1] == schema]
#     same_ns_fqns = {".".join(k) for k in same_ns_keys}
#     dims: Set[str] = set()

#     sel_obj = table_map.get((catalog, schema, table_name))
#     if not sel_obj:
#         return [selected_table_fqn]

#     entity_tokens: Set[str] = set()
#     date_hint = False
#     for c in sel_obj.columns:
#         cn = c.column_name.lower()
#         if cn.endswith("_id"):
#             entity_tokens.add(cn[:-3])
#         elif cn.endswith("_key"):
#             entity_tokens.add(cn[:-4])
#         elif any(h in cn for h in ["date_key", "date_id", "order_date", "dt_key", "txn_date", "event_date"]):
#             date_hint = True

#     candidates = set()
#     for ent in entity_tokens:
#         if not ent or ent in {"id", "pk", "key"}:
#             continue
#         candidates.update({
#             f"{catalog}.{schema}.dim_{ent}",
#             f"{catalog}.{schema}.{ent}",
#             f"{catalog}.{schema}.{ent}_dim",
#             f"{catalog}.{schema}.dim_{ent}s",
#             f"{catalog}.{schema}.{ent}s",
#         })

#     if date_hint:
#         candidates.update({
#             f"{catalog}.{schema}.dim_date",
#             f"{catalog}.{schema}.date_dim",
#             f"{catalog}.{schema}.calendar",
#         })

#     dims.update({c for c in candidates if c in same_ns_fqns})

#     if not dims:
#         return [selected_table_fqn]

#     ordered = sorted(dims)
#     ordered.append(selected_table_fqn)
#     return ordered


# # ------------------------------------------------------------------------------
# # External lineage GET fetcher + helpers
# # ------------------------------------------------------------------------------
# def _dedup_preserve_order(items: List[str]) -> List[str]:
#     seen = set()
#     out = []
#     for x in items:
#         if x not in seen:
#             seen.add(x)
#             out.append(x)
#     return out


# @lru_cache(maxsize=1024)
# def fetch_lineage_tables_via_get(selected_table_fqn: str) -> List[str]:
#     """
#     Calls an external GET endpoint that returns a list of related tables (dims + facts)
#     for the provided fully-qualified table name.

#     Expected response JSON examples:
#       - ["cat.sch.fact_sales", "cat.sch.dim_product", ...]
#       - {"tables": ["cat.sch.fact_sales", "cat.sch.dim_product", ...]}
#       - {"related": [...]} or {"data": [...]}
#     """
#     if not LINEAGE_API_URL:
#         log.info("LINEAGE_API_URL not set; skipping external lineage fetch.")
#         return []

#     headers = {"Accept": "application/json"}
#     if LINEAGE_API_AUTH:
#         headers["Authorization"] = LINEAGE_API_AUTH

#     # Path-style: .../<fully.qualified.table>
#     # Ensure URL-encoding of FQN to be safe.
#     url = f"{LINEAGE_API_URL.rstrip('/')}/{quote(selected_table_fqn, safe='')}"

#     try:
#         resp = requests.get(url, headers=headers, timeout=LINEAGE_API_TIMEOUT_SECS)
#         resp.raise_for_status()
#         payload = resp.json()

#         if isinstance(payload, list):
#             candidates = [str(x).strip() for x in payload if x]
#         elif isinstance(payload, dict):
#             raw = payload.get("tables") or payload.get("related") or payload.get("data") or []
#             if isinstance(raw, list):
#                 candidates = [str(x).strip() for x in raw if x]
#             else:
#                 log.warning("Lineage API returned dict but not a list under 'tables'/'related'/'data'.")
#                 return []
#         else:
#             log.warning("Lineage API returned unsupported type: %s", type(payload))
#             return []

#         if selected_table_fqn not in candidates:
#             candidates.append(selected_table_fqn)

#         candidates = _dedup_preserve_order(candidates)
#         return candidates

#     except Exception as e:
#         log.warning("Lineage API call failed for %s: %s", selected_table_fqn, e)
#         return []


# # ------------------------------------------------------------------------------
# # Helpers
# # ------------------------------------------------------------------------------
# def build_table_map(index: CatalogIndex) -> Dict[Tuple[str, str, str], TableEntry]:
#     return {(t.catalog, t.schema, t.table_name): t for t in index.tables}


# def pretty_list_tables(index: CatalogIndex) -> List[str]:
#     return [f"{t.catalog}.{t.schema}.{t.table_name}" for t in index.tables]


# # ------------------------------------------------------------------------------
# # Main Answer Function (lineage-aware multi-table SQL)
# # ------------------------------------------------------------------------------
# def answer_query(
#     catalog_index: CatalogIndex,
#     question: str,
#     table_vs: FAISS,
#     column_vs_cache: Dict[Tuple[str, str, str], FAISS],
#     table_map: Dict[Tuple[str, str, str], TableEntry],
#     k_tables: int = 3,
#     k_cols: int = 12,
#     default_limit: int = 1000,
#     enforce_no_sql: Optional[bool] = None,
#     chat_history: Optional[List[Dict[str, str]]] = None
# ) -> Optional[Dict[str, Any]]:

#     llm = get_llm()  # lazy
#     effective_no_sql = NO_SQL_MODE if enforce_no_sql is None else enforce_no_sql

#     # ---- Stage 1: Find Best Tables ----
#     try:
#         table_hits = table_vs.similarity_search_with_score(question, k=k_tables)
#     except Exception:
#         docs = table_vs.similarity_search(question, k=k_tables)
#         table_hits = [(d, None) for d in docs]

#     if not table_hits:
#         log.info("No matching table found for question: %s", question)
#         return None

#     top_doc, _top_score = table_hits[0]
#     selected_table_name = top_doc.metadata.get("table_name")
#     selected_catalog = top_doc.metadata.get("catalog")
#     selected_schema = top_doc.metadata.get("schema")
#     if not (selected_catalog and selected_schema and selected_table_name):
#         log.error("Top document missing required metadata fields.")
#         return None

#     table_key = (selected_catalog, selected_schema, selected_table_name)
#     fq_table = f"{selected_catalog}.{selected_schema}.{selected_table_name}"
#     log.info("📌 Selected Table: %s", fq_table)

#     table_obj = table_map.get(table_key)
#     if not table_obj:
#         log.error("Table object not found in index: %s", table_key)
#         return None

#     # ---- Stage 0: Intent Classification ----
#     intent = classify_query_intent(llm, question, table_obj)
#     log.info("🧠 Intent: %s", intent)

#     if intent == "METADATA_ONLY":
#         log.info("📘 Answering from metadata across top-k tables (no SQL)")
#         final_answer, answers_struct = answer_from_metadata_multi(llm, question, table_hits, table_map)
#         return {
#             "mode": "metadata_multi",
#             "tables": [f"{a['catalog']}.{a['schema']}.{a['table']}" for a in answers_struct],
#             "intent": intent,
#             "metadata": final_answer,
#             "metadata_details": answers_struct,
#         }

#     if effective_no_sql:
#         msg = ("This question requires querying actual data (e.g., counts/values/filters). "
#                "As requested, no SQL will be generated or executed.")
#         log.info("No-SQL mode is enabled.")
#         return {
#             "mode": "requires_sql",
#             "selected_table": fq_table,
#             "intent": intent,
#             "answer": msg
#         }

#     # ---- Stage 2: Get lineage tables via external service (fallback to heuristic) ----
#     lineage_tables: List[str] = fetch_lineage_tables_via_get(fq_table)
#     if not lineage_tables:
#         lineage_tables = get_dim(fq_table, table_map)

#     if fq_table not in lineage_tables:
#         lineage_tables.append(fq_table)
#     lineage_tables = _dedup_preserve_order(lineage_tables)

#     if LINEAGE_FILTER_TO_INDEX:
#         lineage_tables = [t for t in lineage_tables if tuple(t.split(".")) in table_map]

#     if not lineage_tables:
#         return {"mode": "no_tables", "answer": "No lineage tables were available or present in the local catalog index."}

#     allowed_tables = set(lineage_tables)
#     log.info("🔗 Allowed (lineage) tables: %s", lineage_tables)

#     # ---- Stage 3: Build columns per allowed table (to guide LLM) ----
#     table_column_map: Dict[str, List[str]] = {}
#     for tbl in lineage_tables:
#         parts = tbl.split(".")
#         if len(parts) != 3:
#             log.warning("Skipping invalid FQN: %s", tbl)
#             continue
#         key = tuple(parts)
#         meta = table_map.get(key)
#         if not meta:
#             log.info("Skipping %s: not present in catalog index.", tbl)
#             continue
#         table_column_map[tbl] = [c.column_name for c in meta.columns]

#     if not table_column_map:
#         return {"mode": "no_columns", "answer": "No columns found in lineage tables present in the index."}

#     # ---- Stage 4: SQL Generation (multi-table) ----
#     tables_section = "\n".join(f"- {t}" for t in lineage_tables)
#     columns_section_lines = [f"{t}: {', '.join(cols[:80])}" for t, cols in table_column_map.items()]
#     columns_section = "\n".join(columns_section_lines)

#     if chat_history:
#         recent = chat_history[-5:]
#         history_text = "\n".join(
#             f"User: {m.get('user','')}\nAssistant: {m.get('assistant','')}"
#             for m in recent
#         )
#     else:
#         history_text = ""

#     prompt = f"""
# You are a Databricks SQL expert.
# Conversation History:
# {history_text}
# Return ONLY one valid SELECT statement (Spark SQL dialect).
# You may use ONLY the following fully-qualified tables (never reference others):
# {tables_section}

# Columns available per table:
# {columns_section}

# Rules:
# - Use proper JOINs when necessary.
# - Prefer joining {fq_table} (fact) to related dimension tables when it improves the answer.
# - Do NOT use any tables outside this list.
# - Avoid DDL/DML and administrative commands.
# - Always include LIMIT {default_limit} unless the user specifies a different limit.

# User Question:
# {question}
# """.strip()

#     raw = getattr(llm.invoke(prompt), "content", "")
#     sql_query = clean_sql(raw)
#     sql_query = ensure_limit(sql_query, default_limit=default_limit)
    
#     log.info("🧠 Generated SQL:\n%s", sql_query)
   
#     # ---- Stage 5: Safety checks (multi-table) ----
#     ok, reason = is_safe_select(sql_query, allowed_tables)
#     if not ok:
#         log.warning("❌ Blocked unsafe SQL. Reason: %s", reason)
#         return {
#             "mode": "blocked_sql",
#             "reason": reason,
#             "allowed_tables": list(allowed_tables),
#             "sql": sql_query
#         }

#     if chat_history is not None:
#         chat_history.append({"user": question, "assistant": sql_query})

#     # ---- Stage 6: Execute ----
#     try:
#         df = run_databricks_query(sql_query)
#         payload = {
#             "columns": list(df.columns),
#             "rows": df.head(1000).values.tolist()  # cap to protect payload size
#         }
#         log.info("Result rows (capped): %s", len(payload["rows"]))
#         return {
#             "mode": "sql",
#             "intent": intent,
#             "selected_table": fq_table,
#             "allowed_tables": list(allowed_tables),
#             "sql": sql_query,
#             "result": payload
#         }
#     except Exception as e:
#         log.exception("Execution Error")
#         return {
#             "mode": "sql_error",
#             "selected_table": fq_table,
#             "intent": intent,
#             "allowed_tables": list(allowed_tables),
#             "sql": sql_query,
#             "answer": f"Execution Error: {e}"
#         }

# rag_engine.py
from __future__ import annotations

import os
import re
import json
import hashlib
import logging
from pathlib import Path
from typing import (
    Any, Dict, List, Optional, Tuple, Set, Literal
)
from types import SimpleNamespace

from pydantic import BaseModel, Field, ValidationError

# Optional: load .env if python-dotenv is available
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# Databricks SQL connector
from databricks import sql

# LangChain + models
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_community.vectorstores import FAISS
from langchain_huggingface import HuggingFaceEmbeddings

# OpenAI SDKs (Azure OpenAI + OpenAI)
from openai import OpenAI, AzureOpenAI

# HTTP + caching
import requests
from requests.utils import quote
from functools import lru_cache

log = logging.getLogger(__name__)
_HTTP_SESSION = requests.Session()

# ------------------------------------------------------------------------------
# Environment toggles and optional config
# ------------------------------------------------------------------------------
NO_SQL_MODE = os.getenv("NO_SQL_MODE", "false").strip().lower() in {"1", "true", "yes", "y", "on"}

DIM_MAP_PATH = os.getenv("DIM_MAP_PATH")

LINEAGE_API_URL = os.getenv("LINEAGE_API_URL")              # e.g., "https://your-service/lineage"
LINEAGE_API_AUTH = os.getenv("LINEAGE_API_AUTH")            # e.g., "Bearer <token>"
LINEAGE_API_QUERY_PARAM = os.getenv("LINEAGE_API_QUERY_PARAM", "table")  # kept for reference
LINEAGE_API_TIMEOUT_SECS = max(1, int(os.getenv("LINEAGE_API_TIMEOUT_SECS", "8")))
LINEAGE_FILTER_TO_INDEX = os.getenv("LINEAGE_FILTER_TO_INDEX", "true").strip().lower() in {
    "1", "true", "yes", "y", "on"
}

EMBED_MODEL_NAME = os.getenv("HF_EMBED_MODEL", "sentence-transformers/all-MiniLM-L6-v2")
MAX_RESULT_ROWS = max(1, int(os.getenv("MAX_RESULT_ROWS", "1000")))
TABLE_VECTORSTORE_CACHE_DIR = os.getenv("TABLE_VECTORSTORE_CACHE_DIR", ".cache/table_vectorstore")

# ------------------------------------------------------------------------------
# LLM Provider Config (Azure OpenAI / OpenAI / Google Gemini)
# ------------------------------------------------------------------------------
LLM_PROVIDER = os.getenv("LLM_PROVIDER", "azure_openai").strip().lower()

# Azure OpenAI env vars (support both your snippet names and the standard ones)
AZURE_OPENAI_API_KEY = os.getenv("AZURE_OPENAI_API_KEY")
AZURE_OPENAI_API_VERSION =os.getenv("AZURE_OPENAI_API_VERSION")
AZURE_OPENAI_ENDPOINT = os.getenv("AZURE_OPENAI_ENDPOINT")
# IMPORTANT: For Azure OpenAI, `model` must be your DEPLOYMENT name (the name you set in Azure)
AZURE_OPENAI_DEPLOYMENT = os.getenv("AZURE_OPENAI_DEPLOYMENT", "gpt-5-mini")

# OpenAI (non-Azure) optional support
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_MODEL = os.getenv("OPENAI_MODEL") or "gpt-4o-mini"


# ------------------------------------------------------------------------------
# Lazy singletons (LLM + Embeddings)
# ------------------------------------------------------------------------------

class AzureOpenAIResponsesAdapter:
    """
    Simple adapter to unify interface across providers:
      .invoke(prompt) -> SimpleNamespace(content=<str>)
    Prefers Azure OpenAI 'responses' API; falls back to chat.completions if needed.
    """
    def __init__(self, client: AzureOpenAI, model: str):
        self.client = client
        self.model = model

    def invoke(self, prompt: str):
        # Try Responses API (preferred)
        try:
            resp = self.client.responses.create(
                model=self.model,
                input=prompt,
            )
            # Try multiple extraction strategies to be robust to SDK variants:
            text = getattr(resp, "output_text", None)
            if not text:
                try:
                    blocks = getattr(resp, "output", [])
                    # blocks is often a list of Output objects; each has .content (list of text/audio/...)
                    if blocks and hasattr(blocks[0], "content"):
                        text = "".join(
                            getattr(c, "text", "")
                            for c in blocks[0].content
                            if hasattr(c, "text")
                        )
                except Exception:
                    pass
            if not text and hasattr(resp, "choices"):
                # Some SDK variants expose choices like chat.completions
                text = resp.choices[0].message.content
            return SimpleNamespace(content=(text or "").strip())
        except Exception:
            # Fallback to Chat Completions if Responses API is not available
            cc = self.client.chat.completions.create(
                model=self.model,
                messages=[{"role": "user", "content": prompt}],
            )
            text = cc.choices[0].message.content
            return SimpleNamespace(content=(text or "").strip())


class OpenAIResponsesAdapter:
    """
    Adapter for non-Azure OpenAI with the same .invoke(prompt) -> .content interface.
    """
    def __init__(self, client: OpenAI, model: str):
        self.client = client
        self.model = model
    def invoke(self, prompt: str):
        try:
            resp = self.client.responses.create(
                model=self.model,
                input=prompt,
            )
            text = getattr(resp, "output_text", None)
            if not text:
                try:
                    blocks = getattr(resp, "output", [])
                    if blocks and hasattr(blocks[0], "content"):
                        text = "".join(
                            getattr(c, "text", "")
                            for c in blocks[0].content
                            if hasattr(c, "text")
                        )
                except Exception:
                    pass
            if not text and hasattr(resp, "choices"):
                text = resp.choices[0].message.content
            return SimpleNamespace(content=(text or "").strip())
        except Exception:
            cc = self.client.chat.completions.create(
                model=self.model,
                messages=[{"role": "user", "content": prompt}],
            )
            text = cc.choices[0].message.content
            return SimpleNamespace(content=(text or "").strip())


@lru_cache(maxsize=1)
def get_llm() -> Any:
    """
    Returns an object with .invoke(prompt) -> object having .content (str).
    Provider is selected via LLM_PROVIDER env var:
      - "azure_openai" (default): Azure OpenAI Responses API (model = deployment name)
      - "openai": OpenAI Responses API
      - "google": Google Gemini via langchain_google_genai
    """
    provider = LLM_PROVIDER

    if provider == "azure_openai":
        if not (AZURE_OPENAI_API_KEY and AZURE_OPENAI_API_VERSION and AZURE_OPENAI_ENDPOINT and AZURE_OPENAI_DEPLOYMENT):
            raise RuntimeError(
                "Missing Azure OpenAI env vars. Required: "
                "API_KEY (or AZURE_OPENAI_API_KEY), "
                "API_VERSION (or AZURE_OPENAI_API_VERSION), "
                "ENDPOINT (or AZURE_OPENAI_ENDPOINT), "
                "AZURE_OPENAI_DEPLOYMENT (deployment name)."
            )
        client = AzureOpenAI(
            api_key=AZURE_OPENAI_API_KEY,
            api_version=AZURE_OPENAI_API_VERSION,
            azure_endpoint=AZURE_OPENAI_ENDPOINT
        )
        return AzureOpenAIResponsesAdapter(client, AZURE_OPENAI_DEPLOYMENT)

    if provider == "openai":
        if not (OPENAI_API_KEY and OPENAI_MODEL):
            raise RuntimeError("Missing OPENAI_API_KEY and/or OPENAI_MODEL.")
        client = OpenAI(api_key=OPENAI_API_KEY)
        return OpenAIResponsesAdapter(client, OPENAI_MODEL)

    # Default to Google Gemini (existing behavior)
    key = os.getenv("GOOGLE_API_KEY")
    if not key:
        raise RuntimeError("Missing GOOGLE_API_KEY for Google provider.")
    return ChatGoogleGenerativeAI(model="gemini-2.5-flash", api_key=key)

@lru_cache(maxsize=1)
def get_embeddings() -> HuggingFaceEmbeddings:
    return HuggingFaceEmbeddings(
        model_name=EMBED_MODEL_NAME,
        encode_kwargs={"normalize_embeddings": True},
    )


# ------------------------------------------------------------------------------
# Pydantic MODELS matching your nested JSON + normalized models
# ------------------------------------------------------------------------------
class Column(BaseModel):
    column_name: str
    data_type: str
    description: Optional[str] = None


class TablePayload(BaseModel):
    table_name: str
    table_description: Optional[str] = None
    columns: List[Column] = Field(default_factory=list)


class NestedTableItem(BaseModel):
    """
    Your JSON item shape:
    {
      "catalog": "...",
      "schema": "...",
      "table": {
        "table_name": "...",
        "table_description": "...",
        "columns": [ ... ]
      }
    }
    """
    catalog: str
    schema: str
    table: TablePayload


class TableEntry(BaseModel):
    catalog: str
    schema: str
    table_name: str
    table_description: Optional[str] = None
    columns: List[Column] = Field(default_factory=list)


class CatalogIndex(BaseModel):
    """Flat list of tables, each with its own (catalog, schema)."""
    tables: List[TableEntry]


# ------------------------------------------------------------------------------
# JSON LOADER (expects nested list shape and normalizes it)
# ------------------------------------------------------------------------------
def load_catalog_index_from_nested(path: str) -> CatalogIndex:
    """
    Load JSON in the shape:
    [
      {
        "catalog": "...",
        "schema": "...",
        "table": {
          "table_name": "...",
          "table_description": "...",
          "columns": [ ... ]
        }
      },
      ...
    ]
    Convert to a normalized CatalogIndex with flat TableEntry records.
    """
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Catalog JSON not found: {path}")

    with p.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, list):
        raise ValueError("Expected a JSON array (list) at the top level.")

    normalized: List[TableEntry] = []
    for i, item in enumerate(data):
        try:
            parsed = NestedTableItem(**item)
        except ValidationError as ve:
            raise ValueError(f"Invalid JSON item at index {i}: {ve}") from ve

        normalized.append(
            TableEntry(
                catalog=parsed.catalog,
                schema=parsed.schema,
                table_name=parsed.table.table_name,
                table_description=parsed.table.table_description,
                columns=parsed.table.columns,
            )
        )

    if not normalized:
        raise ValueError("No tables found in JSON.")

    return CatalogIndex(tables=normalized)


# ------------------------------------------------------------------------------
# Databricks SQL
# ------------------------------------------------------------------------------
def run_databricks_query(query: str, *, max_rows: int = MAX_RESULT_ROWS) -> Tuple[List[str], List[List[Any]]]:
    """
    Execute SQL against Databricks SQL Warehouse using env vars:
    DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, DATABRICKS_ACCESS_TOKEN
    """
    host = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    path = os.getenv("DATABRICKS_HTTP_PATH")
    token = os.getenv("DATABRICKS_ACCESS_TOKEN")
    if not (host and path and token):
        raise RuntimeError("Missing Databricks env: DATABRICKS_SERVER_HOSTNAME / DATABRICKS_HTTP_PATH / DATABRICKS_ACCESS_TOKEN")

    with sql.connect(
        server_hostname=host,
        http_path=path,
        access_token=token,
    ) as conn, conn.cursor() as cursor:
        cursor.execute(query)
        cols = [c[0] for c in cursor.description]
        rows = cursor.fetchmany(max_rows)

    return cols, [list(row) for row in rows]


# ------------------------------------------------------------------------------
# SQL Cleanup & Safety
# ------------------------------------------------------------------------------
_CODE_FENCE_RE = re.compile(r"^\s*```(?:sql)?\s*|\s*```\s*$", re.IGNORECASE | re.MULTILINE)

def clean_sql(raw: str) -> str:
    """
    Normalize LLM output to a runnable SQL string:
      - Remove markdown fences
      - Keep only from first WITH/SELECT to the end (drop explanations)
    """
    if raw is None:
        return ""
    txt = _CODE_FENCE_RE.sub("", raw).strip()
    m = re.search(r"(?is)\b(with|select)\b", txt)
    if m:
        txt = txt[m.start():].strip()
    return txt


def ensure_limit(sql_text: str, default_limit: int = 1000) -> str:
    """Ensure a LIMIT clause exists (adds one if missing)."""
    if not sql_text:
        return sql_text
    text = sql_text.strip()
    if re.search(r"(?is)\blimit\s+\d+\b", text):
        return text
    if text.endswith(";"):
        text = text[:-1].strip()
    return f"{text}\nLIMIT {default_limit}"


# Safer validator that supports CTEs and JOINs and multiple tables
_COMMENT_INLINE_RE = re.compile(r"--.*?$", re.MULTILINE)
_COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_STRING_RE = re.compile(
    r"(\'([^\'\\]|\\.)*\')"     # '...'
    r'|(\"([^\"\\]|\\.)*\")'    # "...'"
    r"|(\`([^`\\]|\\.)*\`)",    # `...`
    re.DOTALL,
)

_TABLE_FROM_JOIN_RE = re.compile(
    r"""(?ix)
    \b(from|join)\s+
    (
        (?:`[^`]+`|"[^"]+"|[a-zA-Z_][\w$]*)
        (?:\.
            (?:`[^`]+`|"[^"]+"|[a-zA-Z_][\w$]*)
        ){0,2}
    )
    """,
)

_FORBIDDEN_KEYWORDS_RE = re.compile(
    r"""(?ix)
    \b(
        update|insert|delete|merge|drop|alter|create|grant|revoke|
        truncate|call|use|describe|show
    )\b
    """
)

def _strip_comments_and_strings(sql_text: str) -> str:
    sql_text = _COMMENT_BLOCK_RE.sub(" ", sql_text)
    sql_text = _COMMENT_INLINE_RE.sub(" ", sql_text)
    sql_text = _STRING_RE.sub("''", sql_text)
    return sql_text


def _normalize_identifier(identifier: str) -> str:
    parts = []
    for part in identifier.split("."):
        p = part.strip()
        if len(p) >= 2 and ((p[0] == p[-1] == "`") or (p[0] == p[-1] == '"')):
            p = p[1:-1]
        parts.append(p.lower())
    return ".".join(parts)


def is_safe_select(sql_text: str, allowed_tables: Set[str]) -> Tuple[bool, str]:
    """
    Validate a generated SQL query:
      - Only a single SELECT (or WITH ... SELECT)
      - No DDL/DML or forbidden keywords
      - Only references allowed tables in FROM/JOIN
    """
    if not sql_text or not sql_text.strip():
        return False, "Empty SQL."

    raw = sql_text.strip()

    if not re.match(r"(?is)^\s*(with\b|select\b)", raw):
        return False, "Only SELECT statements (including CTE WITH) are allowed."

    text = raw[:-1].strip() if raw.endswith(";") else raw
    scrubbed = _strip_comments_and_strings(text)

    if ";" in scrubbed:
        return False, "Multiple statements detected."

    if _FORBIDDEN_KEYWORDS_RE.search(scrubbed):
        return False, "Forbidden keyword detected."

    matches = _TABLE_FROM_JOIN_RE.findall(scrubbed)
    extracted_tables = set()
    for _kw, ident in matches:
        norm = _normalize_identifier(ident)
        if norm:
            extracted_tables.add(norm)

    if not extracted_tables:
        return False, "No table found in query."

    allowed_lower = {t.lower() for t in allowed_tables}
    illegal = {t for t in extracted_tables if t not in allowed_lower}
    if illegal:
        return False, f"Query references tables not allowed: {sorted(illegal)}"

    return True, ""


# ------------------------------------------------------------------------------
# Vector Store Builders
# ------------------------------------------------------------------------------
def _table_vectorstore_cache_key(index: CatalogIndex) -> str:
    payload = [
        {
            "catalog": table.catalog,
            "schema": table.schema,
            "table_name": table.table_name,
            "table_description": table.table_description,
            "columns": [
                {
                    "column_name": column.column_name,
                    "data_type": column.data_type,
                    "description": column.description,
                }
                for column in table.columns
            ],
        }
        for table in index.tables
    ]
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def _load_cached_table_vectorstore(cache_dir: Path, embeddings: HuggingFaceEmbeddings) -> Optional[FAISS]:
    if not cache_dir.exists():
        return None

    try:
        return FAISS.load_local(
            str(cache_dir),
            embeddings,
            allow_dangerous_deserialization=True,
        )
    except TypeError:
        return FAISS.load_local(str(cache_dir), embeddings)
    except Exception as exc:
        log.warning("Failed to load cached table vectorstore from %s: %s", cache_dir, exc)
        return None


def build_table_vectorstore(index: CatalogIndex) -> FAISS:
    """
    Build an index over tables using richer text:
    - table name, catalog, schema
    - table description
    - column names and descriptions
    """
    embeddings = get_embeddings()
    cache_dir = Path(TABLE_VECTORSTORE_CACHE_DIR) / _table_vectorstore_cache_key(index)
    cached_store = _load_cached_table_vectorstore(cache_dir, embeddings)
    if cached_store is not None:
        log.info("Loaded cached table vectorstore from %s", cache_dir)
        return cached_store

    texts, metadatas = [], []
    for t in index.tables:
        col_names = ", ".join([c.column_name for c in t.columns])
        col_descs = "; ".join([f"{c.column_name}: {c.description}" for c in t.columns if c.description])
        table_text = (
            f"Catalog: {t.catalog}\n"
            f"Schema: {t.schema}\n"
            f"Table: {t.table_name}\n"
            f"Table Description: {t.table_description or ''}\n"
            f"Column Names: {col_names}\n"
            f"Column Descriptions: {col_descs}"
        )
        texts.append(table_text)
        metadatas.append({
            "table_name": t.table_name,
            "catalog": t.catalog,
            "schema": t.schema,
        })

    vectorstore = FAISS.from_texts(texts, embeddings, metadatas=metadatas)

    try:
        cache_dir.parent.mkdir(parents=True, exist_ok=True)
        vectorstore.save_local(str(cache_dir))
    except Exception as exc:
        log.warning("Failed to persist table vectorstore cache to %s: %s", cache_dir, exc)

    return vectorstore


def build_column_vectorstore(table: TableEntry) -> FAISS:
    embeddings = get_embeddings()
    fq_table = f"{table.catalog}.{table.schema}.{table.table_name}"
    texts, metadatas = [], []
    for col in table.columns:
        col_text = (
            f"Table: {fq_table}\n"
            f"Column: {col.column_name}\n"
            f"Type: {col.data_type}\n"
            f"Description: {col.description or ''}"
        )
        texts.append(col_text)
        metadatas.append({
            "column_name": col.column_name,
            "data_type": col.data_type
        })
    return FAISS.from_texts(texts, embeddings, metadatas=metadatas)


# ------------------------------------------------------------------------------
# Intent Classification & Metadata Answering
# ------------------------------------------------------------------------------
Decision = Literal["METADATA_ONLY", "REQUIRES_SQL"]

_DECISION_JSON_SCHEMA = (
    'Return ONLY a compact JSON object on a single line with this shape:\n'
    '{"decision":"METADATA_ONLY"|"REQUIRES_SQL"}'
)

_INTENT_SYSTEM_PROMPT = """You are a strict intent classifier for a data platform.

Your task is to decide whether the user’s question can be answered 
using ONLY table metadata (table description, column names, column descriptions, data types),
or whether it requires querying actual table rows (SQL execution).

Definitions:

METADATA_ONLY:
- Questions about structure, schema, definitions, documentation
- Column meanings, data types, table descriptions
- Whether a table or column exists
- Primary/foreign key relationships if described in metadata
- What fields are available
- Clarifications about table purpose
- Questions answerable without reading actual data rows

REQUIRES_SQL:
- Any question requiring actual data values
- Counts, sums, averages, aggregations
- Filtering or grouping
- "How many", "What is the total", "Top N", "Latest", "Oldest"
- Time-based queries (last week, last month, latest record)
- Sampling, example values, distinct values
- Data quality checks based on row content
- Anything that depends on reading table rows

Strict Rules:
- If answering requires accessing even a single row of data → REQUIRES_SQL
- If unsure or ambiguous → REQUIRES_SQL
- Never guess based on possible data.
- Only return JSON in the format:

{"decision":"METADATA_ONLY"} 
or
{"decision":"REQUIRES_SQL"}

No explanation. No extra text. No formatting.
"""

_ROW_LEVEL_INTENT_PATTERNS = (
    re.compile(r"\bhow many\b", re.IGNORECASE),
    re.compile(r"\bcount\b", re.IGNORECASE),
    re.compile(r"\btotal\b", re.IGNORECASE),
    re.compile(r"\bsum\b", re.IGNORECASE),
    re.compile(r"\baverage\b", re.IGNORECASE),
    re.compile(r"\bavg\b", re.IGNORECASE),
    re.compile(r"\btop\s+\d+\b", re.IGNORECASE),
    re.compile(r"\b(highest|lowest|maximum|minimum|max|min)\b", re.IGNORECASE),
    re.compile(r"\bdistinct values?\b", re.IGNORECASE),
    re.compile(r"\b(last|past)\s+(day|week|month|year|quarter)\b", re.IGNORECASE),
    re.compile(r"\b(today|yesterday)\b", re.IGNORECASE),
    re.compile(r"\b(latest|oldest)\s+(record|row|value|entry)\b", re.IGNORECASE),
    re.compile(r"\b(group by|filter|where)\b", re.IGNORECASE),
    re.compile(r"\b(sample|example)\s+values?\b", re.IGNORECASE),
    re.compile(r"\b(null|missing)\s+values?\b", re.IGNORECASE),
)

_METADATA_INTENT_PATTERNS = (
    re.compile(r"\bcolumns?\b", re.IGNORECASE),
    re.compile(r"\bfields?\b", re.IGNORECASE),
    re.compile(r"\bschema\b", re.IGNORECASE),
    re.compile(r"\bdata\s+types?\b", re.IGNORECASE),
    re.compile(r"\bdescription\b", re.IGNORECASE),
    re.compile(r"\bmetadata\b", re.IGNORECASE),
    re.compile(r"\bwhat\s+does\b", re.IGNORECASE),
    re.compile(r"\bwhat\s+is\s+this\s+table\b", re.IGNORECASE),
    re.compile(r"\btable\s+purpose\b", re.IGNORECASE),
    re.compile(r"\b(primary|foreign)\s+key\b", re.IGNORECASE),
    re.compile(r"\bavailable\b", re.IGNORECASE),
    re.compile(r"\bexists?\b", re.IGNORECASE),
)

def _safe_json_line(text: str) -> Dict[str, Any]:
    m = re.search(r"\{.*\}", text.strip(), flags=re.DOTALL)
    if not m:
        raise ValueError("No JSON object found in model output.")
    return json.loads(m.group(0))


def _format_columns_for_prompt(cols: List[Column], max_cols: int = 200) -> str:
    cols_slice = cols[:max_cols]
    body = "\n".join(
        f"- {c.column_name} ({c.data_type})" + (f": {c.description}" if c.description else "")
        for c in cols_slice
    )
    if len(cols) > max_cols:
        body += "\n[Note: columns list truncated for length]"
    return body


def infer_intent_from_question(question: str) -> Optional[Decision]:
    text = (question or "").strip()
    if not text:
        return None

    has_row_level_signal = any(pattern.search(text) for pattern in _ROW_LEVEL_INTENT_PATTERNS)
    has_metadata_signal = any(pattern.search(text) for pattern in _METADATA_INTENT_PATTERNS)

    if has_row_level_signal and not has_metadata_signal:
        return "REQUIRES_SQL"
    if has_metadata_signal and not has_row_level_signal:
        return "METADATA_ONLY"
    return None


def _collect_metadata_candidates(
    table_hits: List[Tuple[Any, Optional[float]]],
    table_map: Dict[Tuple[str, str, str], TableEntry],
) -> List[Dict[str, Any]]:
    seen: Set[Tuple[str, str, str]] = set()
    candidates: List[Dict[str, Any]] = []

    for doc, score in table_hits:
        md = getattr(doc, "metadata", {}) or {}
        catalog = md.get("catalog")
        schema = md.get("schema")
        table_name = md.get("table_name")
        if not catalog or not schema or not table_name:
            continue

        key = (catalog, schema, table_name)
        if key in seen:
            continue
        seen.add(key)

        table_obj = table_map.get(key)
        if not table_obj:
            continue

        candidates.append(
            {
                "catalog": catalog,
                "schema": schema,
                "table": table_name,
                "score": float(score) if score is not None else None,
                "table_obj": table_obj,
            }
        )

    return candidates


def classify_query_intent(
    llm_client: Any,
    question: str,
    table_obj: TableEntry,
    *,
    max_cols: int = 200
) -> Decision:
    """Return 'METADATA_ONLY' or 'REQUIRES_SQL'. Defaults to REQUIRES_SQL on any parse error."""
    metadata_context = (
        f"Table: {table_obj.catalog}.{table_obj.schema}.{table_obj.table_name}\n"
        f"Table Description: {table_obj.table_description or 'None'}\n\n"
        f"Columns:\n{_format_columns_for_prompt(table_obj.columns, max_cols=max_cols)}\n"
    )

    prompt = (
        f"{_INTENT_SYSTEM_PROMPT}\n\n"
        f"Metadata:\n{metadata_context}\n"
        f"User Question:\n{question}\n\n"
        f"{_DECISION_JSON_SCHEMA}\n"
    )

    response = llm_client.invoke(prompt)
    raw = getattr(response, "content", "").strip()
    try:
        obj = _safe_json_line(raw)
        decision = str(obj.get("decision", "")).strip().upper()
        if decision not in ("METADATA_ONLY", "REQUIRES_SQL"):
            return "REQUIRES_SQL"
        return decision  # type: ignore
    except Exception:
        return "REQUIRES_SQL"


def answer_from_metadata(
    llm_client: Any,
    question: str,
    table_obj: TableEntry
) -> str:
    """Answer strictly from metadata; never suggest running SQL."""
    columns_str = _format_columns_for_prompt(table_obj.columns, max_cols=120)

    metadata_prompt = f"""
You are a metadata assistant.

Answer the user's question using ONLY the metadata provided.

STRICT RULES:
- Provide a concise summary (maximum 4–5 sentences).
- Be direct and precise.
- Do NOT speculate or infer actual data values.
- Do NOT propose SQL queries or data execution.
- If the answer cannot be derived from metadata, clearly state:
  "Not derivable from metadata." (one sentence only)

When relevant, mention specific column names or data types briefly.

Metadata:
Table: {table_obj.catalog}.{table_obj.schema}.{table_obj.table_name}
Description: {table_obj.table_description or 'None'}

Columns:
{columns_str}

User Question:
{question}
"""
    response = llm_client.invoke(metadata_prompt)
    return getattr(response, "content", "").strip()


def answer_from_metadata_multi(
    llm_client: Any,
    question: str,
    table_hits: List[Tuple[Any, Optional[float]]],  # (Document, score) or (Document, None)
    table_map: Dict[Tuple[str, str, str], TableEntry],
) -> Tuple[str, List[Dict[str, Any]]]:
    candidates = _collect_metadata_candidates(table_hits, table_map)
    if not candidates:
        return "No relevant tables found.", []

    metadata_blocks = []
    for item in candidates:
        table_obj = item["table_obj"]
        metadata_blocks.append(
            "\n".join(
                [
                    f"Table: {item['catalog']}.{item['schema']}.{item['table']}",
                    f"Description: {table_obj.table_description or 'None'}",
                    "Columns:",
                    _format_columns_for_prompt(table_obj.columns, max_cols=80),
                ]
            )
        )

    metadata_prompt = f"""
You are a metadata assistant.

Answer the user's question using ONLY the provided metadata candidates.

STRICT RULES:
- Return ONLY compact JSON with this shape:
  {{"answers":[{{"catalog":"...","schema":"...","table":"...","answer":"..."}}]}}
- Include one object for each candidate table.
- Keep answers concise and table-specific.
- Do NOT speculate or infer actual data values.
- Do NOT propose SQL queries or data execution.
- If a table cannot answer the question from metadata alone, set "answer" to exactly "Not derivable from metadata."

User Question:
{question}

Candidate Tables:
{chr(10).join(metadata_blocks)}
""".strip()

    answers_struct: List[Dict[str, Any]] = []
    try:
        response = llm_client.invoke(metadata_prompt)
        raw = getattr(response, "content", "").strip()
        parsed = _safe_json_line(raw)
        raw_answers = parsed.get("answers") or []
        answer_by_key: Dict[Tuple[str, str, str], str] = {}
        if isinstance(raw_answers, list):
            for item in raw_answers:
                if not isinstance(item, dict):
                    continue
                key = (
                    str(item.get("catalog") or ""),
                    str(item.get("schema") or ""),
                    str(item.get("table") or ""),
                )
                if all(key):
                    answer_by_key[key] = str(item.get("answer") or "Not derivable from metadata.").strip()

        for item in candidates:
            key = (item["catalog"], item["schema"], item["table"])
            answers_struct.append(
                {
                    "catalog": item["catalog"],
                    "schema": item["schema"],
                    "table": item["table"],
                    "score": item["score"],
                    "answer": answer_by_key.get(key, "Not derivable from metadata."),
                }
            )
    except Exception:
        for item in candidates:
            table_obj = item["table_obj"]
            try:
                answer = answer_from_metadata(llm_client, question, table_obj)
            except Exception as exc:
                answer = f"[Error answering from metadata: {exc}]"
            answers_struct.append(
                {
                    "catalog": item["catalog"],
                    "schema": item["schema"],
                    "table": item["table"],
                    "score": item["score"],
                    "answer": answer,
                }
            )

    blocks = []
    for item in answers_struct:
        header = f"--- {item['catalog']}.{item['schema']}.{item['table']} ---"
        if item["score"] is not None:
            header += f" (score: {item['score']:.3f})"
        blocks.append(f"\n{header}\n{item['answer']}")

    final_answer = "\n".join(blocks) if blocks else "No relevant tables found."
    return final_answer, answers_struct


# ------------------------------------------------------------------------------
# Lineage (DIM) discovery
# ------------------------------------------------------------------------------
def _load_dim_map_from_file(path: Optional[str]) -> Dict[str, List[str]]:
    """
    Load a mapping {fact_fqn: [dim_fqn, ...]} from a JSON file if provided.
    Returns {} if not set or file missing/invalid.
    """
    if not path:
        return {}
    p = Path(path)
    if not p.exists():
        log.warning("DIM_MAP_PATH set but file not found: %s", path)
        return {}
    try:
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            log.warning("DIM_MAP_PATH file must contain a JSON object mapping fact->dims.")
            return {}
        fixed = {}
        for k, v in data.items():
            if isinstance(v, list):
                fixed[str(k)] = [str(x) for x in v]
        return fixed
    except Exception as e:
        log.warning("Failed to read DIM_MAP_PATH: %s", e)
        return {}


_DIM_MAP = _load_dim_map_from_file(DIM_MAP_PATH)


def discover_local_lineage_tables(
    selected_table_fqn: str,
    table_map: Dict[Tuple[str, str, str], TableEntry],
) -> List[str]:
    """
    Best-effort local fallback when the external lineage API is unavailable.
    Keeps the same lineage-aware concept, but derives related tables from the
    local catalog namespace and common fact/dimension naming patterns.
    """
    valid_fqns = {".".join(key) for key in table_map.keys()}

    mapped = _DIM_MAP.get(selected_table_fqn, [])
    if mapped:
        candidates = _dedup_preserve_order([selected_table_fqn, *mapped])
        return [table for table in candidates if table in valid_fqns]

    try:
        catalog, schema, table_name = selected_table_fqn.split(".")
    except ValueError:
        log.warning("Invalid selected_table_fqn for local lineage fallback: %s", selected_table_fqn)
        return [selected_table_fqn] if selected_table_fqn in valid_fqns else []

    selected = table_map.get((catalog, schema, table_name))
    if not selected:
        return [selected_table_fqn] if selected_table_fqn in valid_fqns else []

    same_namespace = sorted(".".join(key) for key in table_map.keys() if key[0] == catalog and key[1] == schema)
    dim_tables = [table for table in same_namespace if table.split(".")[-1].startswith("dim_")]
    fact_tables = [table for table in same_namespace if table.split(".")[-1].startswith("fact_")]

    candidates: List[str] = [selected_table_fqn]

    if table_name.startswith("fact_"):
        candidates.extend(dim_tables)
    elif table_name.startswith("dim_"):
        candidates.extend(fact_tables)

    for column in selected.columns:
        column_name = column.column_name.lower()
        token = None
        if column_name.endswith("_id"):
            token = column_name[:-3]
        elif column_name.endswith("_key"):
            token = column_name[:-4]

        if token and token not in {"", "id", "key", "pk"}:
            candidates.extend(
                [
                    f"{catalog}.{schema}.dim_{token}",
                    f"{catalog}.{schema}.{token}",
                    f"{catalog}.{schema}.{token}_dim",
                    f"{catalog}.{schema}.dim_{token}s",
                    f"{catalog}.{schema}.{token}s",
                ]
            )

    candidates = _dedup_preserve_order(candidates)
    return [table for table in candidates if table in valid_fqns]


# ------------------------------------------------------------------------------
# External lineage GET fetcher + helpers
# ------------------------------------------------------------------------------
def _dedup_preserve_order(items: List[str]) -> List[str]:
    seen = set()
    out = []
    for x in items:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


@lru_cache(maxsize=1024)
def fetch_lineage_tables_via_get(selected_table_fqn: str) -> List[str]:
    """
    Calls an external GET endpoint that returns a list of related tables (dims + facts)
    for the provided fully-qualified table name.

    Expected response JSON examples:
      - ["cat.sch.fact_sales", "cat.sch.dim_product", ...]
      - {"tables": ["cat.sch.fact_sales", "cat.sch.dim_product", ...]}
      - {"related": [...]} or {"data": [...]}
    """
    if not LINEAGE_API_URL:
        log.info("LINEAGE_API_URL not set; skipping external lineage fetch.")
        return []

    headers = {"Accept": "application/json"}
    if LINEAGE_API_AUTH:
        headers["Authorization"] = LINEAGE_API_AUTH

    # Path-style: .../<fully.qualified.table>
    # Ensure URL-encoding of FQN to be safe.
    url = f"{LINEAGE_API_URL.rstrip('/')}/{quote(selected_table_fqn, safe='')}"
    log.debug("Fetching lineage for %s from %s", selected_table_fqn, url)

    try:
        resp = _HTTP_SESSION.get(url, headers=headers, timeout=LINEAGE_API_TIMEOUT_SECS)
        resp.raise_for_status()
        payload = resp.json()

        if isinstance(payload, list):
            candidates = [str(x).strip() for x in payload if x]
        elif isinstance(payload, dict):
            raw = payload.get("tables") or payload.get("related") or payload.get("data") or []
            if isinstance(raw, list):
                candidates = [str(x).strip() for x in raw if x]
            else:
                log.warning("Lineage API returned dict but not a list under 'tables'/'related'/'data'.")
                return []
        else:
            log.warning("Lineage API returned unsupported type: %s", type(payload))
            return []

        if selected_table_fqn not in candidates:
            candidates.append(selected_table_fqn)

        candidates = _dedup_preserve_order(candidates)
        return candidates

    except Exception as e:
        log.warning("Lineage API call failed for %s: %s", selected_table_fqn, e)
        return []


# ------------------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------------------
def build_table_map(index: CatalogIndex) -> Dict[Tuple[str, str, str], TableEntry]:
    return {(t.catalog, t.schema, t.table_name): t for t in index.tables}


def pretty_list_tables(index: CatalogIndex) -> List[str]:
    return [f"{t.catalog}.{t.schema}.{t.table_name}" for t in index.tables]


# ------------------------------------------------------------------------------
# Main Answer Function (lineage-aware multi-table SQL)
# ------------------------------------------------------------------------------
def answer_query(
    catalog_index: CatalogIndex,
    question: str,
    table_vs: FAISS,
    column_vs_cache: Dict[Tuple[str, str, str], FAISS],
    table_map: Dict[Tuple[str, str, str], TableEntry],
    k_tables: int = 3,
    k_cols: int = 12,
    default_limit: int = 1000,
    enforce_no_sql: Optional[bool] = None,
    chat_history: Optional[List[Dict[str, str]]] = None
) -> Optional[Dict[str, Any]]:
    effective_no_sql = NO_SQL_MODE if enforce_no_sql is None else enforce_no_sql
    llm: Optional[Any] = None

    # ---- Stage 1: Find Best Tables ----
    try:
        table_hits = table_vs.similarity_search_with_score(question, k=k_tables)
    except Exception:
        docs = table_vs.similarity_search(question, k=k_tables)
        table_hits = [(d, None) for d in docs]

    if not table_hits:
        log.info("No matching table found for question: %s", question)
        return {"mode": "no_match", "answer": "No matching table found for the question."}

    top_doc, _top_score = table_hits[0]
    selected_table_name = top_doc.metadata.get("table_name")
    selected_catalog = top_doc.metadata.get("catalog")
    selected_schema = top_doc.metadata.get("schema")
    if not (selected_catalog and selected_schema and selected_table_name):
        log.error("Top document missing required metadata fields.")
        return {"mode": "error", "answer": "Selected table metadata was incomplete."}

    table_key = (selected_catalog, selected_schema, selected_table_name)
    fq_table = f"{selected_catalog}.{selected_schema}.{selected_table_name}"
    log.info("📌 Selected Table: %s", fq_table)

    table_obj = table_map.get(table_key)
    if not table_obj:
        log.error("Table object not found in index: %s", table_key)
        return {"mode": "error", "answer": "Selected table metadata was not found in the catalog index."}

    # ---- Stage 0: Intent Classification ----
    intent = infer_intent_from_question(question)
    if intent:
        log.info("Intent resolved via heuristic: %s", intent)
    else:
        llm = get_llm()
        intent = classify_query_intent(llm, question, table_obj)
        log.info("Intent resolved via LLM classifier: %s", intent)
    log.info("🧠 Intent: %s", intent)

    if intent == "METADATA_ONLY":
        llm = llm or get_llm()
        log.info("📘 Answering from metadata across top-k tables (no SQL)")
        final_answer, answers_struct = answer_from_metadata_multi(llm, question, table_hits, table_map)
        return {
            "mode": "metadata_multi",
            "tables": [f"{a['catalog']}.{a['schema']}.{a['table']}" for a in answers_struct],
            "intent": intent,
            "metadata": final_answer,
            "metadata_details": answers_struct,
        }

    if effective_no_sql:
        msg = ("This question requires querying actual data (e.g., counts/values/filters). "
               "As requested, no SQL will be generated or executed.")
        log.info("No-SQL mode is enabled.")
        return {
            "mode": "requires_sql",
            "selected_table": fq_table,
            "intent": intent,
            "answer": msg
        }

    # ---- Stage 2: Get lineage tables via external service (fallback to heuristic) ----
    lineage_tables: List[str] = fetch_lineage_tables_via_get(fq_table)
    if not lineage_tables:
        lineage_tables = discover_local_lineage_tables(fq_table, table_map)
        if lineage_tables:
            log.info("Using local lineage fallback for %s: %s", fq_table, lineage_tables)

    if fq_table not in lineage_tables:
        lineage_tables.append(fq_table)

    
    lineage_tables = _dedup_preserve_order(lineage_tables)

    if LINEAGE_FILTER_TO_INDEX:
        lineage_tables = [t for t in lineage_tables if tuple(t.split(".")) in table_map]

    if len(lineage_tables) <= 1:
        fallback_tables = discover_local_lineage_tables(fq_table, table_map)
        if len(fallback_tables) > len(lineage_tables):
            lineage_tables = fallback_tables
            log.info("Expanded lineage tables via local fallback for %s: %s", fq_table, lineage_tables)

    if not lineage_tables:
        return {"mode": "no_tables", "answer": "No lineage tables were available or present in the local catalog index."}

    allowed_tables = set(lineage_tables)
    log.info("🔗 Allowed (lineage) tables: %s", lineage_tables)

    # ---- Stage 3: Build columns per allowed table (to guide LLM) ----
    table_column_map: Dict[str, List[str]] = {}
    for tbl in lineage_tables:
        parts = tbl.split(".")
        if len(parts) != 3:
            log.warning("Skipping invalid FQN: %s", tbl)
            continue
        key = tuple(parts)
        meta = table_map.get(key)
        if not meta:
            log.info("Skipping %s: not present in catalog index.", tbl)
            continue
        table_column_map[tbl] = [c.column_name for c in meta.columns]

    if not table_column_map:
        return {"mode": "no_columns", "answer": "No columns found in lineage tables present in the index."}

    # ---- Stage 4: SQL Generation (multi-table) ----
    tables_section = "\n".join(f"- {t}" for t in lineage_tables)
    columns_section_lines = [f"{t}: {', '.join(cols[:80])}" for t, cols in table_column_map.items()]
    columns_section = "\n".join(columns_section_lines)

    if chat_history:
        recent = chat_history[-5:]
        history_text = "\n".join(
            f"User: {m.get('user','')}\nAssistant: {m.get('assistant','')}"
            for m in recent
        )
    else:
        history_text = ""

    prompt = f"""
You are a Databricks SQL expert.
Conversation History:
{history_text}
Return ONLY one valid SELECT statement (Spark SQL dialect).
You may use ONLY the following fully-qualified tables (never reference others):
{tables_section}

Columns available per table:
{columns_section}

Rules:
- Use proper JOINs when necessary.
- Prefer joining {fq_table} (fact) to related dimension tables when it improves the answer.
- Do NOT use any tables outside this list.
- Avoid DDL/DML and administrative commands.
- Always include LIMIT {default_limit} unless the user specifies a different limit.

User Question:
{question}
""".strip()

    llm = llm or get_llm()
    raw = getattr(llm.invoke(prompt), "content", "")
    sql_query = clean_sql(raw)
    sql_query = ensure_limit(sql_query, default_limit=default_limit)
    
    log.info("🧠 Generated SQL:\n%s", sql_query)
   
    # ---- Stage 5: Safety checks (multi-table) ----
    ok, reason = is_safe_select(sql_query, allowed_tables)
    if not ok:
        log.warning("❌ Blocked unsafe SQL. Reason: %s", reason)
        return {
            "mode": "blocked_sql",
            "reason": reason,
            "allowed_tables": list(allowed_tables),
            "sql": sql_query
        }

    # ---- Stage 6: Execute ----
    try:
        columns, rows = run_databricks_query(sql_query, max_rows=MAX_RESULT_ROWS)
        log.info("Result rows returned (capped): %s", len(rows))
        return {
            "mode": "sql",
            "intent": intent,
            "selected_table": fq_table,
            "allowed_tables": list(allowed_tables),
            "sql": sql_query,
            "row": rows,
            "column": columns,
        }
    except Exception as e:
        log.exception("Execution Error")
        return {
            "mode": "sql_error",
            "selected_table": fq_table,
            "intent": intent,
            "allowed_tables": list(allowed_tables),
            "sql": sql_query,
            "answer": f"Execution Error: {e}"
        }
    

