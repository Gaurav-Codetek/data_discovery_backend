from __future__ import annotations

import json
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Body, HTTPException, Query

try:
    import yaml

    YAML_AVAILABLE = True
except Exception:
    YAML_AVAILABLE = False

try:
    from databricks import sql as dbsql

    DATABRICKS_AVAILABLE = True
except Exception:
    DATABRICKS_AVAILABLE = False

from rag_engine import build_table_map, get_llm, load_catalog_index_from_nested


router = APIRouter(tags=["dq-checker"])
MODULE_DIR = Path(__file__).resolve().parent

DEFAULT_DQ_TABLE_FQN = os.getenv(
    "DQ_DEFAULT_TABLE_FQN",
    "intelliegencedatacatalog.silver_pharma_sales.data_profile",
)
DEFAULT_DQ_CATALOG_PATH = os.getenv("DQ_CATALOG_JSON_PATH") or os.getenv("CATALOG_JSON_PATH", "main_file.json")

RULE_ORDER = [
    "not_null",
    "no_blank_strings",
    "length_validation",
    "unique_values",
    "numeric_range_validation",
    "zero_value_check",
    "no_future_dates",
    "freshness_validation",
]

RULE_TITLES = {
    "not_null": "Not NULL",
    "no_blank_strings": "No Blank Strings",
    "length_validation": "Length Validation",
    "unique_values": "Uniqueness",
    "numeric_range_validation": "Numeric Range",
    "zero_value_check": "Zero Value Check",
    "no_future_dates": "No Future Dates",
    "freshness_validation": "Freshness Check",
}

_LLM_RULES_DEF = """
Allowed DQ rules (use only these exact keys):
- not_null: Column should not be NULL when business rules say "required", "must", or equivalent.
- no_blank_strings: For STRING-like text, disallow empty/blank or whitespace-only values.
- length_validation: For STRING-like text with explicit length hints, enforce reasonable maximum length.
- unique_values: Use only when the description implies column-level uniqueness; do NOT assume for generic foreign keys.
- numeric_range_validation: For numeric fields with explicit constraints (e.g., >= 0, > 0, integer-only).
- zero_value_check: For numeric fields where 0 is suspicious/invalid per description.
- no_future_dates: For date/time semantics where future dates should not occur.
- freshness_validation: For lineage/reporting dates where recency is expected.
"""


def _metadata_from_table_entry(entry: Any) -> Dict[str, Any]:
    return {
        "catalog": entry.catalog,
        "schema": entry.schema,
        "table": {
            "table_name": entry.table_name,
            "table_description": entry.table_description or "",
            "columns": [
                {
                    "column_name": column.column_name,
                    "data_type": column.data_type,
                    "description": column.description or "",
                }
                for column in entry.columns
            ],
        },
    }


def _resolve_existing_path(path: str) -> str:
    candidate = Path(path)
    if candidate.exists():
        return str(candidate)

    local_candidate = (MODULE_DIR / path).resolve()
    if local_candidate.exists():
        return str(local_candidate)

    return str(candidate)


@lru_cache(maxsize=8)
def _catalog_lookup(catalog_json_path: str) -> Dict[str, Dict[str, Any]]:
    index = load_catalog_index_from_nested(_resolve_existing_path(catalog_json_path))
    table_map = build_table_map(index)
    lookup: Dict[str, Dict[str, Any]] = {}
    for key, entry in table_map.items():
        lookup[".".join(key).lower()] = _metadata_from_table_entry(entry)
    return lookup


def _load_metadata_from_file(path: str) -> Any:
    resolved_path = _resolve_existing_path(path)
    if not path:
        raise ValueError("metadata_path is empty.")
    if not os.path.exists(resolved_path):
        raise FileNotFoundError(f"Metadata file not found: {path}")

    if resolved_path.lower().endswith((".yaml", ".yml")):
        if not YAML_AVAILABLE:
            raise RuntimeError(
                "YAML metadata provided but PyYAML is not installed. Install with: pip install pyyaml"
            )
        with open(resolved_path, "r", encoding="utf-8") as handle:
            return yaml.safe_load(handle) or {}

    with open(resolved_path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _validate_metadata(meta: Dict[str, Any]) -> None:
    if not isinstance(meta, dict):
        raise ValueError("Metadata must be a JSON/YAML object.")
    for key in ["catalog", "schema", "table"]:
        if key not in meta:
            raise ValueError(f"Metadata missing required key: '{key}'")
    table = meta["table"]
    if not isinstance(table, dict) or "table_name" not in table or "columns" not in table:
        raise ValueError("Metadata.table must include 'table_name' and 'columns' array.")
    if not isinstance(table["columns"], list):
        raise ValueError("Metadata.table.columns must be a list.")


def _resolve_from_catalog(catalog_json_path: str, table_fqn: Optional[str]) -> Dict[str, Any]:
    lookup = _catalog_lookup(catalog_json_path)
    if not lookup:
        raise ValueError(f"No tables found in catalog: {catalog_json_path}")

    requested = (table_fqn or DEFAULT_DQ_TABLE_FQN).strip().lower()
    if requested in lookup:
        return lookup[requested]

    if requested:
        matches = [meta for fqn, meta in lookup.items() if fqn.endswith(f".{requested}") or fqn.endswith(requested)]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise ValueError(
                f"Ambiguous table reference '{table_fqn}'. Use a fully-qualified name like catalog.schema.table."
            )

    if table_fqn:
        raise ValueError(f"Table not found in catalog '{catalog_json_path}': {table_fqn}")

    if DEFAULT_DQ_TABLE_FQN.lower() in lookup:
        return lookup[DEFAULT_DQ_TABLE_FQN.lower()]

    return next(iter(lookup.values()))


def _get_metadata(
    metadata_path: Optional[str],
    table_fqn: Optional[str],
    catalog_json_path: Optional[str],
) -> Tuple[Dict[str, Any], str]:
    if metadata_path:
        raw = _load_metadata_from_file(metadata_path)
        if isinstance(raw, list):
            selected = _resolve_from_catalog(metadata_path, table_fqn)
            return selected, metadata_path
        _validate_metadata(raw)
        return raw, metadata_path

    catalog_path = catalog_json_path or DEFAULT_DQ_CATALOG_PATH
    selected = _resolve_from_catalog(catalog_path, table_fqn)
    return selected, _resolve_existing_path(catalog_path)


def _static_suggest(dtype: str) -> List[str]:
    dtype = (dtype or "").upper()
    rules = ["not_null", "unique_values"]
    if dtype == "STRING":
        rules += ["no_blank_strings", "length_validation"]
    if dtype in {"LONG", "DOUBLE", "INTEGER"}:
        rules += ["numeric_range_validation", "zero_value_check"]
    if dtype in {"TIMESTAMP", "DATE"}:
        rules += ["no_future_dates", "freshness_validation"]
    return rules


def _build_suggestions_static(columns: List[Dict[str, Any]]) -> Tuple[Dict[str, List[str]], Dict[str, str]]:
    suggested_by_rule = {rule: [] for rule in RULE_ORDER}
    dtype_by_col: Dict[str, str] = {}
    for column in columns:
        name = column["column_name"]
        dtype = column.get("data_type", "")
        dtype_by_col[name] = dtype
        for rule in _static_suggest(dtype):
            suggested_by_rule.setdefault(rule, []).append(name)
    suggested_by_rule = {rule: cols for rule, cols in suggested_by_rule.items() if cols}
    return suggested_by_rule, dtype_by_col


def _safe_json_from_text(text: str) -> Optional[Dict[str, Any]]:
    if not text:
        return None
    try:
        return json.loads(text)
    except Exception:
        pass

    match = re.search(r"\{[\s\S]*\}", text)
    if not match:
        return None

    try:
        return json.loads(match.group(0))
    except Exception:
        return None


def _sanitize_llm_mapping(raw: Dict[str, Any], valid_rules: List[str], valid_cols: List[str]) -> Dict[str, List[str]]:
    mapping = raw.get("rule_to_columns", raw if isinstance(raw, dict) else {})
    if not isinstance(mapping, dict):
        return {}

    rule_set = set(valid_rules)
    col_set = set(valid_cols)
    out: Dict[str, List[str]] = {}
    for rule, cols in mapping.items():
        if rule in rule_set and isinstance(cols, list):
            filtered = sorted({col for col in cols if col in col_set})
            if filtered:
                out[rule] = filtered
    return out


def build_suggestions(metadata: Dict[str, Any]) -> Tuple[Dict[str, List[str]], Dict[str, str]]:
    columns = metadata["table"]["columns"]
    valid_cols = [column["column_name"] for column in columns]
    dtype_map = {column["column_name"]: column.get("data_type", "") for column in columns}

    table_meta = {
        "catalog": metadata["catalog"],
        "schema": metadata["schema"],
        "table_name": metadata["table"]["table_name"],
        "table_description": metadata["table"].get("table_description", ""),
        "columns": columns,
    }

    prompt = f"""
You are a precise data-quality rule suggester.
Only use the provided columns and descriptions.
Never invent column names or rules.
Return ONLY strict JSON with the mapping from rule to array of column names.

{_LLM_RULES_DEF}

Constraints:
- Use ONLY these rule keys exactly: {RULE_ORDER}
- Use ONLY these column names exactly: {valid_cols}
- Base suggestions strictly on column descriptions and business rules. If a rule is not clearly applicable, omit it.
- Return ONLY JSON in the shape: {{"rule_to_columns": {{"rule_name": ["COLUMN_NAME"]}}}}

INPUT METADATA:
{json.dumps(table_meta, indent=2)}
""".strip()

    try:
        llm = get_llm()
        response = llm.invoke(prompt)
        raw = getattr(response, "content", str(response))
        parsed = _safe_json_from_text(raw) or {}
        suggestions = _sanitize_llm_mapping(parsed, RULE_ORDER, valid_cols)
    except Exception:
        suggestions = {}

    if not suggestions:
        return _build_suggestions_static(columns)

    return suggestions, dtype_map


def get_db_connection_error() -> Optional[str]:
    if not DATABRICKS_AVAILABLE:
        return "databricks-sql-connector is not installed. Install with: pip install databricks-sql-connector"
    required = [
        os.getenv("DATABRICKS_SERVER_HOSTNAME"),
        os.getenv("DATABRICKS_HTTP_PATH"),
        os.getenv("DATABRICKS_ACCESS_TOKEN"),
    ]
    if not all(required):
        return (
            "Missing Databricks env vars "
            "(DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, DATABRICKS_ACCESS_TOKEN)."
        )
    return None


def run_count_query(count_sql: str) -> Tuple[Optional[int], Optional[str]]:
    err = get_db_connection_error()
    if err:
        return None, err

    try:
        conn = dbsql.connect(
            server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
            http_path=os.getenv("DATABRICKS_HTTP_PATH"),
            access_token=os.getenv("DATABRICKS_ACCESS_TOKEN"),
        )
        with conn:
            with conn.cursor() as cursor:
                cursor.execute(count_sql)
                row = cursor.fetchone()
                if row is None:
                    return 0, None
                return int(row[0]) if row[0] is not None else 0, None
    except Exception as exc:
        return None, f"Execution error: {exc}"


def q_ident(name: str) -> str:
    return f"`{name}`".replace(".", "`.`")


def full_table_name(metadata: Dict[str, Any]) -> str:
    return (
        f"{q_ident(metadata['catalog'])}."
        f"{q_ident(metadata['schema'])}."
        f"{q_ident(metadata['table']['table_name'])}"
    )


def constraints() -> Dict[str, Any]:
    return {
        "MARKET_NAME_MAX_LEN": int(os.getenv("MARKET_NAME_MAX_LEN", "100")),
        "STAGED_FILE_NAME_MAX_LEN": int(os.getenv("STAGED_FILE_NAME_MAX_LEN", "1024")),
        "FRESHNESS_DAYS": int(os.getenv("FRESHNESS_DAYS", "7")),
        "MONTH_END_ENCODING": os.getenv("MONTH_END_ENCODING", "yyyyMMdd"),
    }


def make_count_sql(metadata: Dict[str, Any], rule: str, column: str, dtype: str) -> Optional[str]:
    table_name = full_table_name(metadata)
    config = constraints()
    col = f"`{column}`"
    dtype_upper = (dtype or "").upper()

    def isnan_expr() -> str:
        return f" OR ISNAN({col})" if dtype_upper == "DOUBLE" else ""

    if rule == "not_null":
        return f"SELECT COUNT(*) FROM {table_name} WHERE {col} IS NULL"

    if rule == "no_blank_strings":
        if dtype_upper != "STRING":
            return None
        return f"SELECT COUNT(*) FROM {table_name} WHERE {col} IS NOT NULL AND TRIM({col}) = ''"

    if rule == "length_validation":
        if column == "MARKET_NAME":
            return f"SELECT COUNT(*) FROM {table_name} WHERE LENGTH({col}) > {config['MARKET_NAME_MAX_LEN']}"
        if column == "STAGED_FILE_NAME":
            return f"SELECT COUNT(*) FROM {table_name} WHERE LENGTH({col}) > {config['STAGED_FILE_NAME_MAX_LEN']}"
        return None

    if rule == "unique_values":
        return (
            f"SELECT COALESCE(SUM(1),0) FROM ("
            f"SELECT {col}, COUNT(*) AS cnt FROM {table_name} "
            f"WHERE {col} IS NOT NULL GROUP BY {col} HAVING COUNT(*) > 1"
            f") d"
        )

    if rule == "numeric_range_validation":
        if column == "MARKET_ID":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0"
        if column == "PRODUCT_ID":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} IS NULL OR {col} <= 0"
        if column == "REL_ID":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0"
        if column == "WAC_DOLLARS":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0{isnan_expr()}"
        if column == "AWP":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0{isnan_expr()}"
        if column == "VOLUME_UNITS":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0{isnan_expr()}"
        if column == "PACK_UNITS":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 1{isnan_expr()}"
        if column == "EXTENDED_UNITS":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} < 0{isnan_expr()}"
        return None

    if rule == "zero_value_check":
        if column in {"WAC_DOLLARS", "PACK_UNITS"}:
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} = 0"
        return None

    if rule == "no_future_dates":
        if dtype_upper == "DATE":
            return f"SELECT COUNT(*) FROM {table_name} WHERE {col} > CURRENT_DATE()"
        if column == "MONTH_ENDING_DATE":
            if config["MONTH_END_ENCODING"] == "epoch_ms":
                parsed = f"TO_DATE(TO_TIMESTAMP({col} / 1000))"
            else:
                parsed = f"TO_DATE(CAST({col} AS STRING), 'yyyyMMdd')"
            return f"SELECT COUNT(*) FROM {table_name} WHERE {parsed} IS NULL OR {parsed} > CURRENT_DATE()"
        return None

    if rule == "freshness_validation":
        if column == "STAGED_FILE_DATE":
            return (
                f"SELECT COUNT(*) FROM {table_name} "
                f"WHERE {col} < DATEADD(day, -{config['FRESHNESS_DAYS']}, CURRENT_DATE())"
            )
        return None

    return None


def full_table_target_str(metadata: Dict[str, Any]) -> str:
    return f"{metadata['catalog']}.{metadata['schema']}.{metadata['table']['table_name']}"


def _parse_selections_from_payload(payload: Dict[str, Any]) -> List[Tuple[str, str]]:
    selections: List[Tuple[str, str]] = []

    if isinstance(payload.get("selections"), list):
        for item in payload["selections"]:
            rule = (item or {}).get("rule")
            column = (item or {}).get("column")
            if rule and column:
                selections.append((rule, column))

    if isinstance(payload.get("selected_keys"), list):
        for key in payload["selected_keys"]:
            if isinstance(key, str) and key.startswith("sel__"):
                _, rule, column = key.split("__", 2)
                selections.append((rule, column))

    for key, value in payload.items():
        if isinstance(key, str) and key.startswith("sel__") and value:
            _, rule, column = key.split("__", 2)
            selections.append((rule, column))

    seen = set()
    unique: List[Tuple[str, str]] = []
    for selection in selections:
        if selection not in seen:
            seen.add(selection)
            unique.append(selection)
    return unique


@router.get("/dq")
@router.get("/api/dq")
@router.get("/dq-checker")
@router.get("/api/dq-checker")
def dq_home(
    metadata_path: Optional[str] = Query(default=None, description="Path to metadata JSON/YAML file"),
    table_fqn: Optional[str] = Query(default=None, description="Table to inspect, e.g. catalog.schema.table"),
    catalog_json_path: Optional[str] = Query(default=None, description="Catalog JSON path in the backend nested-table format"),
):
    try:
        metadata, metadata_source = _get_metadata(metadata_path, table_fqn, catalog_json_path)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    suggestions, dtypes = build_suggestions(metadata)
    return {
        "target": full_table_target_str(metadata),
        "note": "Suggested columns per DQ rule grounded in table metadata.",
        "rules_order": RULE_ORDER,
        "rule_titles": RULE_TITLES,
        "suggested_columns_by_rule": suggestions,
        "dtypes_by_column": dtypes,
        "metadata_source": metadata_source,
    }


@router.post("/dq/run")
@router.post("/api/dq/run")
@router.post("/dq-checker/run")
@router.post("/api/dq-checker/run")
async def dq_run(payload: Dict[str, Any] = Body(..., description="Payload with metadata selectors and selections")):
    metadata_path = payload.get("metadata_path")
    table_fqn = payload.get("table_fqn")
    catalog_json_path = payload.get("catalog_json_path")

    try:
        metadata, metadata_source = _get_metadata(metadata_path, table_fqn, catalog_json_path)
    except Exception as exc:
        return {
            "error": str(exc),
            "hint": (
                "Provide metadata_path, or provide table_fqn with catalog_json_path "
                "(or rely on CATALOG_JSON_PATH / DQ_CATALOG_JSON_PATH)."
            ),
        }

    selections = _parse_selections_from_payload(payload)
    if not selections:
        return {
            "target": full_table_target_str(metadata),
            "selections": [],
            "failures_by_column": {},
            "errors": [],
            "summary": {
                "total_checks_requested": 0,
                "total_checks_evaluated": 0,
                "total_columns_with_failures": 0,
                "all_passed": True,
            },
            "metadata_source": metadata_source,
            "message": "No checks were selected.",
        }

    dtype_map = {column["column_name"]: column.get("data_type", "") for column in metadata["table"]["columns"]}
    failures_by_col: Dict[str, List[Dict[str, Any]]] = {}
    errors: List[Dict[str, Any]] = []

    for rule, column in selections:
        count_sql = make_count_sql(metadata, rule, column, dtype_map.get(column, ""))
        if not count_sql:
            continue

        violations, err = run_count_query(count_sql)
        if err is not None or violations is None:
            errors.append({"column": column, "rule": rule, "error": err or "Unknown error"})
            continue

        if violations > 0:
            failures_by_col.setdefault(column, []).append(
                {
                    "rule": rule,
                    "title": RULE_TITLES.get(rule, rule),
                    "violations": int(violations),
                    "sql": count_sql,
                }
            )

    evaluated = sum(
        1
        for rule, column in selections
        if make_count_sql(metadata, rule, column, dtype_map.get(column, "")) is not None
    )
    all_passed = evaluated > 0 and not failures_by_col and not errors

    response = {
        "target": full_table_target_str(metadata),
        "selections": [{"rule": rule, "column": column} for rule, column in selections],
        "failures_by_column": failures_by_col,
        "errors": errors,
        "summary": {
            "total_checks_requested": len(selections),
            "total_checks_evaluated": evaluated,
            "total_columns_with_failures": len(failures_by_col),
            "all_passed": all_passed,
        },
        "metadata_source": metadata_source,
    }
    if all_passed:
        response["message"] = "All selected checks passed - no violations found."
    return response


@router.get("/dq/healthz")
@router.get("/api/dq/healthz")
@router.get("/dq-checker/healthz")
@router.get("/api/dq-checker/healthz")
def dq_healthz():
    return {
        "status": "ok",
        "catalog_json_path": DEFAULT_DQ_CATALOG_PATH,
        "default_table_fqn": DEFAULT_DQ_TABLE_FQN,
    }
