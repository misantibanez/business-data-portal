import struct
import time
import pyodbc
from azure.identity import DefaultAzureCredential
from backend.config import FABRIC_SQL_ENDPOINT, FABRIC_DATABASE

TABLE = "export.fact_sales_flat"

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


def _get_valid_columns() -> list[str]:
    """Get the actual column names from the table to prevent SQL injection."""
    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT TOP 0 * FROM {TABLE}")
        return [desc[0] for desc in cursor.description]
    finally:
        conn.close()


_cached_columns: list[str] | None = None
_cached_metadata: list[dict] | None = None

METADATA_TABLE = "metadata.export_dataset_columns_control"


def get_valid_columns() -> list[str]:
    global _cached_columns
    if _cached_columns is None:
        _cached_columns = _get_valid_columns()
    return _cached_columns


def fetch_column_metadata() -> list[dict]:
    """Return column metadata cross-referenced with the actual flat table columns."""
    global _cached_metadata, _cached_columns
    if _cached_metadata is not None:
        return _cached_metadata

    conn = _get_connection()
    try:
        cursor = conn.cursor()

        # Get actual columns from the flat table
        cursor.execute(f"SELECT TOP 0 * FROM {TABLE}")
        flat_columns = {desc[0] for desc in cursor.description}

        # Get metadata from control table
        cursor.execute(
            f"SELECT export_dataset, semantic_column, display_name, data_type, is_exportable "
            f"FROM {METADATA_TABLE} "
            f"WHERE is_exportable = 1 "
            f"ORDER BY export_dataset, display_name"
        )
        metadata = []
        matched_columns = set()
        for row in cursor.fetchall():
            dataset, semantic_col, display_name, data_type, _ = row
            if semantic_col in flat_columns and semantic_col not in matched_columns:
                is_numeric = data_type in ('int64', 'int32', 'decimal', 'double', 'float')
                metadata.append({
                    "name": semantic_col,
                    "display_name": display_name or semantic_col,
                    "category": dataset,
                    "data_type": data_type,
                    "numeric": is_numeric,
                })
                matched_columns.add(semantic_col)

        # Add flat table columns not in metadata under "Otros"
        unmatched = flat_columns - matched_columns
        for col in sorted(unmatched):
            metadata.append({
                "name": col,
                "display_name": col,
                "category": "factsales",
                "data_type": None,
                "numeric": False,
            })

        # Cache for future calls
        _cached_metadata = metadata
        _cached_columns = [m["name"] for m in metadata]
        return metadata
    finally:
        conn.close()


def fetch_distinct_values(column: str, limit: int = 200) -> list:
    """Get distinct values for a column (for filter dropdowns)."""
    valid = get_valid_columns()
    if column not in valid:
        raise ValueError(f"Invalid column: {column}")
    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT DISTINCT TOP {limit} [{column}] FROM {TABLE} ORDER BY [{column}]")
        return [row[0] for row in cursor.fetchall()]
    finally:
        conn.close()


def build_and_execute_query(
    selected_columns: list[str],
    filters: list[dict],
    group_by: list[str],
    aggregations: list[dict],
    limit: int | None = None,
) -> tuple[list[str], list[list]]:
    """Build and execute a dynamic query with filters and grouping."""
    valid = get_valid_columns()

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

    # Build SELECT clause
    if group_by:
        select_parts = [f"[{col}]" for col in group_by]
        for agg in aggregations:
            alias = f"{agg['function']}_{agg['column']}"
            select_parts.append(f"{agg['function']}([{agg['column']}]) AS [{alias}]")
        select_clause = ", ".join(select_parts)
    else:
        select_clause = ", ".join(f"[{col}]" for col in selected_columns)

    query = f"SELECT {select_clause} FROM {TABLE}"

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


def fetch_sales_data() -> tuple[list[str], list[list]]:
    """Execute the sales query and return (columns, rows)."""
    conn = _get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT * FROM {TABLE}")
        columns = [desc[0] for desc in cursor.description]
        rows = [list(row) for row in cursor.fetchall()]
        return columns, rows
    finally:
        conn.close()
