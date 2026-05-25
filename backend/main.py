import asyncio
import io
import time
from datetime import datetime
from typing import Optional

import httpx
import pandas as pd
from azure.identity import DefaultAzureCredential
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from backend.config import FABRIC_DATA_AGENT_URL
from backend.database import (
    build_and_execute_query,
    fetch_column_metadata,
    fetch_datasets,
    fetch_distinct_values,
    fetch_measures,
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
    dataset: str | None = None
    measures: list[str] = []


@app.get("/api/datasets")
def get_datasets():
    """Return available datasets grouped by report and semantic model."""
    return fetch_datasets()


@app.get("/api/measures")
def get_measures():
    """Return semantic measures with SQL equivalents."""
    return fetch_measures()


@app.get("/api/columns")
def get_columns(dataset: str | None = None):
    """Return column metadata (name + type info)."""
    return fetch_column_metadata(dataset)


@app.get("/api/distinct/{column}")
def get_distinct(column: str, dataset: str | None = None):
    """Return distinct values for a column."""
    values = fetch_distinct_values(column, dataset)
    return {"column": column, "values": [str(v) if v is not None else None for v in values]}


@app.get("/api/data")
def get_data(dataset: str | None = None):
    """Return all data from the selected dataset."""
    columns, rows = fetch_sales_data(dataset)
    return {"columns": columns, "rows": rows}


@app.post("/api/query")
def run_query(req: QueryRequest):
    """Execute a preview query (TOP 100) with filters and grouping."""
    columns, rows = build_and_execute_query(
        selected_columns=req.selected_columns,
        filters=[f.model_dump() for f in req.filters],
        group_by=req.group_by,
        aggregations=req.aggregations,
        dataset=req.dataset,
        limit=100,
        measures=req.measures or None,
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
        dataset=req.dataset,
        measures=req.measures or None,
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
        dataset=req.dataset,
        measures=req.measures or None,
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


# --- Chat with Fabric Data Agent (Assistants API) ---
_chat_credential = DefaultAzureCredential()
_chat_token = None
_chat_token_expires = 0

# Published URL is the base for the Assistants API
_AGENT_BASE = FABRIC_DATA_AGENT_URL
_API_VERSION = "2024-05-01-preview"


def _get_chat_token() -> str:
    global _chat_token, _chat_token_expires
    if _chat_token is None or time.time() >= _chat_token_expires - 60:
        token = _chat_credential.get_token("https://api.fabric.microsoft.com/.default")
        _chat_token = token.token
        _chat_token_expires = token.expires_on
    return _chat_token


def _agent_headers() -> dict:
    return {
        "Authorization": f"Bearer {_get_chat_token()}",
        "Content-Type": "application/json",
    }


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    messages: list[ChatMessage]


@app.post("/api/chat")
async def chat_with_agent(req: ChatRequest):
    """Proxy chat messages to the Fabric Data Agent using Assistants API."""
    # Get just the last user message
    user_messages = [m for m in req.messages if m.role == "user"]
    if not user_messages:
        raise HTTPException(status_code=400, detail="No user message provided")
    question = user_messages[-1].content

    params = {"api-version": _API_VERSION}
    async with httpx.AsyncClient(timeout=120.0) as client:
        try:
            headers = _agent_headers()

            # 1. Create assistant
            resp = await client.post(
                f"{_AGENT_BASE}/assistants",
                json={"model": "not used"},
                headers=headers,
                params=params,
            )
            resp.raise_for_status()
            assistant_id = resp.json()["id"]

            # 2. Create thread
            resp = await client.post(
                f"{_AGENT_BASE}/threads",
                json={},
                headers=headers,
                params=params,
            )
            resp.raise_for_status()
            thread_id = resp.json()["id"]

            try:
                # 3. Add user message to thread
                resp = await client.post(
                    f"{_AGENT_BASE}/threads/{thread_id}/messages",
                    json={"role": "user", "content": question},
                    headers=headers,
                    params=params,
                )
                resp.raise_for_status()

                # 4. Create run
                resp = await client.post(
                    f"{_AGENT_BASE}/threads/{thread_id}/runs",
                    json={"assistant_id": assistant_id},
                    headers=headers,
                    params=params,
                )
                resp.raise_for_status()
                run_id = resp.json()["id"]

                # 5. Poll until run completes
                terminal_states = {"completed", "failed", "cancelled", "requires_action"}
                start_time = time.time()
                timeout_seconds = 90
                poll_interval = 2

                while True:
                    await asyncio.sleep(poll_interval)
                    resp = await client.get(
                        f"{_AGENT_BASE}/threads/{thread_id}/runs/{run_id}",
                        headers=_agent_headers(),
                        params=params,
                    )
                    resp.raise_for_status()
                    run_data = resp.json()
                    status = run_data.get("status", "")

                    if status in terminal_states:
                        break
                    if time.time() - start_time > timeout_seconds:
                        raise TimeoutError("El agente tardó demasiado en responder")

                if status != "completed":
                    raise Exception(f"Run terminó con estado: {status}")

                # 6. Get messages from thread
                resp = await client.get(
                    f"{_AGENT_BASE}/threads/{thread_id}/messages",
                    headers=_agent_headers(),
                    params={**params, "order": "desc", "limit": "5"},
                )
                resp.raise_for_status()
                messages_data = resp.json().get("data", [])

                # Find the assistant's reply
                reply = "No se obtuvo respuesta del agente."
                for msg in messages_data:
                    if msg.get("role") == "assistant":
                        content_parts = msg.get("content", [])
                        if content_parts and content_parts[0].get("type") == "text":
                            reply = content_parts[0]["text"]["value"]
                        break

                return {"reply": reply}

            finally:
                # 7. Cleanup: delete thread
                try:
                    await client.delete(
                        f"{_AGENT_BASE}/threads/{thread_id}",
                        headers=_agent_headers(),
                        params=params,
                    )
                except Exception:
                    pass

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=f"Data Agent error: {e.response.text}")
        except TimeoutError as e:
            raise HTTPException(status_code=504, detail=str(e))
        except Exception as e:
            raise HTTPException(status_code=502, detail=f"Error al contactar Data Agent: {str(e)}")


# Serve frontend
app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")
