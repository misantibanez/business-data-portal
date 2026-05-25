import struct
import time
import pyodbc
from azure.identity import DefaultAzureCredential
from backend.config import FABRIC_SQL_ENDPOINT, FABRIC_DATABASE

# Default table kept for backwards compat; dynamic table comes from metadata
TABLE = "export.fact_sales_flat"
FLAT_TABLES_CONTROL = "metadata.export_flat_tables_control"

# Cache credential and token to avoid repeated Azure AD calls
_credential = DefaultAzureCredential()
_cached_token = None
_token_expires_at = 0


def _get_token_struct() -> bytes:
    """Get a cached token struct, refreshing only when expired."""
    global _cached_token, _token_expires_at
    if _cached_token is None or time.time() >= _token_expires_at - 60:
        token = _credential.get_token("https://database.windows.net/.default")
        _token_expires_at = token.expires_on
        token_bytes = token.token.encode("utf-16-le")
        _cached_token = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    return _cached_token


def _get_connection() -> pyodbc.Connection:
    """Create a connection to the Fabric Lakehouse SQL analytics endpoint."""
    token_struct = _get_token_struct()

    conn_str = (
        f"Driver={{ODBC Driver 17 for SQL Server}};"
        f"Server={FABRIC_SQL_ENDPOINT};"
        f"Database={FABRIC_DATABASE};"
        f"Encrypt=Yes;"
        f"TrustServerCertificate=No;"
    )

    conn = pyodbc.connect(conn_str, attrs_before={1256: token_struct})
    return conn


_cached_columns: dict[str, list[str]] = {}
_cached_metadata: dict[str, list[dict]] = {}
_cached_datasets: list[dict] | None = None
_cached_measures: list[dict] | None = None

METADATA_TABLE = "metadata.export_dataset_columns_control"
MEASURES_TABLE = "metadata.semantic_measures"


def fetch_datasets() -> list[dict]:
    """Return available datasets from flat tables control."""
    global _cached_datasets
    if _cached_datasets is not None:
        return _cached_datasets

    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT export_dataset, target_table, description, semantic_model_name, report_name "
            f"FROM {FLAT_TABLES_CONTROL} "
            f"WHERE is_active = 1 "
            f"ORDER BY report_name, semantic_model_name"
        )
        datasets = []
        for row in cursor.fetchall():
            datasets.append({
                "id": row[0],
                "target_table": row[1],
                "description": row[2],
                "semantic_model": row[3],
                "report": row[4],
            })
        _cached_datasets = datasets
        return datasets
    finally:
        conn.close()


def fetch_measures() -> list[dict]:
    """Return measures that have a SQL equivalent expression."""
    global _cached_measures
    if _cached_measures is not None:
        return _cached_measures

    conn = _get_connection()
    try:
        cursor = conn.cursor()
        # Discover actual columns
        cursor.execute(f"SELECT TOP 1 * FROM {MEASURES_TABLE}")
        col_names = [desc[0] for desc in cursor.description]
        # Find the sql expression column (may vary in name)
        sql_col = None
        for c in col_names:
            if 'sql' in c.lower():
                sql_col = c
                break
        if not sql_col:
            _cached_measures = []
            return []
        cursor.execute(
            f"SELECT table_name, measure_name, dax_expression, [{sql_col}] "
            f"FROM {MEASURES_TABLE} "
            f"WHERE [{sql_col}] IS NOT NULL AND [{sql_col}] != 'NULL'"
        )
        measures = []
        for row in cursor.fetchall():
            measures.append({
                "table_name": row[0],
                "measure_name": row[1],
                "dax_expression": row[2],
                "sql_expression": row[3],
            })
        _cached_measures = measures
        return measures
    finally:
        conn.close()


def _resolve_table(dataset: str | None) -> str:
    """Resolve dataset id to its target table name. Returns validated table reference."""
    if not dataset:
        return TABLE
    datasets = fetch_datasets()
    for ds in datasets:
        if ds["id"] == dataset:
            return ds["target_table"]
    raise ValueError(f"Invalid dataset: {dataset}")


def get_valid_columns(dataset: str | None = None) -> list[str]:
    table = _resolve_table(dataset)
    if table not in _cached_columns:
        conn = _get_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(f"SELECT TOP 0 * FROM {table}")
            _cached_columns[table] = [desc[0] for desc in cursor.description]
        finally:
            conn.close()
    return _cached_columns[table]


def fetch_column_metadata(dataset: str | None = None) -> list[dict]:
    """Return column metadata cross-referenced with the actual table columns."""
    table = _resolve_table(dataset)
    if table in _cached_metadata:
        return _cached_metadata[table]

    conn = _get_connection()
    try:
        cursor = conn.cursor()

        # Get actual columns from the target table
        cursor.execute(f"SELECT TOP 0 * FROM {table}")
        flat_columns = {desc[0] for desc in cursor.description}

        # Get all metadata from control table — cross-reference with actual columns
        # handles both flat tables (multi-source) and single-source tables
        cursor.execute(
            f"SELECT export_dataset, semantic_column, display_name, data_type, is_exportable "
            f"FROM {METADATA_TABLE} "
            f"WHERE is_exportable = 1 "
            f"ORDER BY export_dataset, display_name"
        )

        metadata = []
        matched_columns = set()
        for row in cursor.fetchall():
            ds_name, semantic_col, display_name, data_type, _ = row
            if semantic_col in flat_columns and semantic_col not in matched_columns:
                is_numeric = data_type in ('int64', 'int32', 'decimal', 'double', 'float')
                metadata.append({
                    "name": semantic_col,
                    "display_name": display_name or semantic_col,
                    "category": ds_name,
                    "data_type": data_type,
                    "numeric": is_numeric,
                })
                matched_columns.add(semantic_col)

        # Add table columns not in metadata under "Otros"
        unmatched = flat_columns - matched_columns
        for col in sorted(unmatched):
            metadata.append({
                "name": col,
                "display_name": col,
                "category": "otros",
                "data_type": None,
                "numeric": False,
            })

        _cached_metadata[table] = metadata
        _cached_columns[table] = [m["name"] for m in metadata]
        return metadata
    finally:
        conn.close()


def fetch_distinct_values(column: str, dataset: str | None = None, limit: int = 200) -> list:
    """Get distinct values for a column (for filter dropdowns)."""
    table = _resolve_table(dataset)
    valid = get_valid_columns(dataset)
    if column not in valid:
        raise ValueError(f"Invalid column: {column}")
    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT DISTINCT TOP {limit} [{column}] FROM {table} ORDER BY [{column}]")
        return [row[0] for row in cursor.fetchall()]
    finally:
        conn.close()


def build_and_execute_query(
    selected_columns: list[str],
    filters: list[dict],
    group_by: list[str],
    aggregations: list[dict],
    dataset: str | None = None,
    limit: int | None = None,
    measures: list[str] | None = None,
) -> tuple[list[str], list[list]]:
    """Build and execute a dynamic query with filters and grouping."""
    table = _resolve_table(dataset)
    valid = get_valid_columns(dataset)

    # Validate all column references
    for col in selected_columns:
        if col not in valid:
            raise ValueError(f"Invalid column: {col}")
    for col in group_by:
        if col not in valid:
            raise ValueError(f"Invalid column: {col}")
    for f in filters:
        if f["column"] not in valid:
            raise ValueError(f"Invalid filter column: {f['column']}")
    for a in aggregations:
        if a["column"] not in valid:
            raise ValueError(f"Invalid aggregation column: {a['column']}")
        if a["function"] not in ("SUM", "COUNT", "AVG", "MIN", "MAX"):
            raise ValueError(f"Invalid aggregation function: {a['function']}")

    # Resolve measure expressions if requested
    measure_expressions = []
    if measures:
        available = fetch_measures()
        measures_map = {m["measure_name"]: m["sql_expression"] for m in available}
        for m_name in measures:
            if m_name not in measures_map:
                raise ValueError(f"Invalid measure: {m_name}")
            measure_expressions.append((m_name, measures_map[m_name]))

    # Build SELECT clause
    # If measures are requested without explicit GROUP BY, auto-group by selected columns
    if not group_by and measure_expressions:
        group_by = list(selected_columns)

    if group_by:
        select_parts = [f"[{col}]" for col in group_by]
        for agg in aggregations:
            alias = f"{agg['function']}_{agg['column']}"
            select_parts.append(f"{agg['function']}([{agg['column']}]) AS [{alias}]")
        for m_name, m_expr in measure_expressions:
            select_parts.append(f"({m_expr}) AS [{m_name}]")
        select_clause = ", ".join(select_parts)
    else:
        select_parts = [f"[{col}]" for col in selected_columns]
        select_clause = ", ".join(select_parts)

    query = f"SELECT {select_clause} FROM {table}"

    # Build WHERE clause with parameterized values
    params = []
    if filters:
        where_parts = []
        for f in filters:
            op = f.get("operator", "=")
            if op not in ("=", "!=", ">", "<", ">=", "<=", "LIKE", "IN"):
                raise ValueError(f"Invalid operator: {op}")
            if op == "IN":
                values = f["value"] if isinstance(f["value"], list) else [f["value"]]
                placeholders = ", ".join(["?"] * len(values))
                where_parts.append(f"[{f['column']}] IN ({placeholders})")
                params.extend(values)
            else:
                where_parts.append(f"[{f['column']}] {op} ?")
                params.append(f["value"])
        query += " WHERE " + " AND ".join(where_parts)

    # Build GROUP BY clause
    if group_by:
        query += " GROUP BY " + ", ".join(f"[{col}]" for col in group_by)

    # Apply row limit for preview
    if limit is not None:
        query = query.replace("SELECT ", f"SELECT TOP {int(limit)} ", 1)

    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(query, params)
        columns = [desc[0] for desc in cursor.description]
        rows = [list(row) for row in cursor.fetchall()]
        return columns, rows
    finally:
        conn.close()


def fetch_sales_data(dataset: str | None = None) -> tuple[list[str], list[list]]:
    """Execute a full query on the target table and return (columns, rows)."""
    table = _resolve_table(dataset)
    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT * FROM {table}")
        columns = [desc[0] for desc in cursor.description]
        rows = [list(row) for row in cursor.fetchall()]
        return columns, rows
    finally:
        conn.close()
