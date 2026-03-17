# # main.py
# from __future__ import annotations

# import os
# import uuid
# import logging
# from pathlib import Path
# from typing import Optional, Dict, Tuple

# from fastapi import FastAPI, HTTPException
# from fastapi.middleware.cors import CORSMiddleware

# # Your modules
# from models import QueryRequest  # must have: question: str, session_id: Optional[str] = None
# from session_store import SESSION_STORE, create_session  # SESSION_STORE: Dict[str, {"chat_history": List[...]}]
# from rag_engine import (
#     answer_query,
#     load_catalog_index_from_nested,
#     build_table_vectorstore,
#     build_table_map,
# )

# log = logging.getLogger("uvicorn")
# app = FastAPI(title="RAG SQL API")

# # ---- Config ----
# JSON_PATH = os.getenv("CATALOG_JSON_PATH", "auto_documentation_main.json")
# CORS_ORIGINS = os.getenv("CORS_ORIGINS", "http://localhost:5173")

# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=[o.strip() for o in CORS_ORIGINS.split(",") if o.strip()],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# # ---- Global state initialized on startup ----
# _catalog_index = None
# _table_vs = None
# _table_map = None
# _column_vs_cache: Dict[Tuple[str, str, str], object] = {}

# @app.on_event("startup")
# def startup():
#     global _catalog_index, _table_vs, _table_map
#     if not JSON_PATH or not Path(JSON_PATH).exists():
#         raise RuntimeError(f"Catalog JSON not found or not set (CATALOG_JSON_PATH): {JSON_PATH}")
#     log.info(f"Loading catalog from: {JSON_PATH}")
#     _catalog_index = load_catalog_index_from_nested(JSON_PATH)
#     _table_vs = build_table_vectorstore(_catalog_index)
#     _table_map = build_table_map(_catalog_index)
#     log.info(f"Catalog loaded: {len(_catalog_index.tables)} tables")

# @app.get("/healthz")
# def healthz():
#     ok = all([_catalog_index is not None, _table_vs is not None, _table_map is not None])
#     return {"status": "ok" if ok else "initializing"}

# @app.post("/query")
# def query(req: QueryRequest):
#     """
#     Body:
#       {
#         "question": "What are the top 10 customers by sales last month?",
#         "session_id": "optional-uuid"
#       }
#     """
#     if not req.question or not str(req.question).strip():
#         raise HTTPException(status_code=400, detail="Missing 'question'")

#     # create or reuse session
#     if not req.session_id:
#         session_id = str(uuid.uuid4())
#         create_session(session_id)
#     else:
#         session_id = req.session_id
#         if session_id not in SESSION_STORE:
#             create_session(session_id)

#     session = SESSION_STORE[session_id]
#     chat_history = session.get("chat_history", [])

#     if _catalog_index is None or _table_vs is None or _table_map is None:
#         raise HTTPException(status_code=503, detail="Engine not ready")

#     try:
#         result = answer_query(
#             _catalog_index,
#             req.question,
#             table_vs=_table_vs,
#             column_vs_cache=_column_vs_cache,
#             table_map=_table_map,
#             chat_history=chat_history
#         )
#     except Exception as e:
#         # Don’t leak stack traces to client
#         log.exception("Query failed")
#         raise HTTPException(status_code=500, detail=f"Query failed: {e}")

#     # IMPORTANT: ensure result is JSON-serializable
#     # If your answer_query returns a DataFrame, convert inside answer_query;
#     # otherwise convert here (columns/rows). Below we assume it is already safe.

#     return {
#         "session_id": session_id,
#         "result": result
#     }