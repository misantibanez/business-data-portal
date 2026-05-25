import io
from datetime import datetime
from typing import Optional

import pandas as pd
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from backend.database import (
    build_and_execute_query,
    fetch_column_metadata,
    fetch_distinct_values,
    fetch_sales_data,
)

app = FastAPI(title="Fabric Data Export Portal")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class FilterItem(BaseModel):
    column: str
    operator: str = "="
    value: str | list[str]


class QueryRequest(BaseModel):
    selected_columns: list[str]
    filters: list[FilterItem] = []
    group_by: list[str] = []
    aggregations: list[dict] = []


@app.get("/api/columns")
def get_columns():
    """Return column metadata (name + type info)."""
    return fetch_column_metadata()


@app.get("/api/distinct/{column}")
def get_distinct(column: str):
    """Return distinct values for a column."""
    values = fetch_distinct_values(column)
    return {"column": column, "values": [str(v) if v is not None else None for v in values]}


@app.get("/api/data")
def get_data():
    """Return all data from export.fact_sales_flat."""
    columns, rows = fetch_sales_data()
    return {"columns": columns, "rows": rows}


@app.post("/api/query")
def run_query(req: QueryRequest):
    """Execute a preview query (TOP 100) with filters and grouping."""
    columns, rows = build_and_execute_query(
        selected_columns=req.selected_columns,
        filters=[f.model_dump() for f in req.filters],
        group_by=req.group_by,
        aggregations=req.aggregations,
        limit=100,
    )
    # Serialize values that aren't JSON-friendly
    serialized_rows = []
    for row in rows:
        serialized_rows.append([str(v) if v is not None and not isinstance(v, (int, float, bool)) else v for v in row])
    return {"columns": columns, "rows": serialized_rows}


@app.post("/api/export/csv")
def export_csv(req: QueryRequest):
    """Export query results as CSV."""
    columns, rows = build_and_execute_query(
        selected_columns=req.selected_columns,
        filters=[f.model_dump() for f in req.filters],
        group_by=req.group_by,
        aggregations=req.aggregations,
    )
    df = pd.DataFrame(rows, columns=columns)

    buffer = io.StringIO()
    df.to_csv(buffer, index=False)
    buffer.seek(0)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return StreamingResponse(
        iter([buffer.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=export_{timestamp}.csv"},
    )


@app.post("/api/export/excel")
def export_excel(req: QueryRequest):
    """Export query results as Excel."""
    columns, rows = build_and_execute_query(
        selected_columns=req.selected_columns,
        filters=[f.model_dump() for f in req.filters],
        group_by=req.group_by,
        aggregations=req.aggregations,
    )
    df = pd.DataFrame(rows, columns=columns)

    buffer = io.BytesIO()
    df.to_excel(buffer, index=False, engine="openpyxl")
    buffer.seek(0)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return StreamingResponse(
        buffer,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename=export_{timestamp}.xlsx"},
    )


# Serve frontend
app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")
