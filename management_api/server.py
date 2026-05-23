"""
Management API — browse recordings, trigger replays, inspect captured state.

This FastAPI app serves as the control plane for the stateful wrapper system.
Agents and humans use this API to:
- Browse and search recordings
- Inspect specific interactions and their IO side effects
- Trigger replay sessions against modified apps
- Compare replay results against originals
- Find failure scenarios that need fixing

Also serves a Web UI at / for visual inspection of recordings.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from stateful_wrapper.models import (
    ReplaySession,
)
from stateful_wrapper.replay import ReplayEngine
from stateful_wrapper.store import RecordingStore, RecordingRelay

app = FastAPI(
    title="Stateful API Wrapper — Management API",
    description="Browse recordings, trigger replays, and inspect captured state for debugging.",
    version="0.2.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global store instance (configured at startup)
_store: RecordingStore | None = None


def get_store() -> RecordingStore:
    if _store is None:
        raise HTTPException(500, "Store not configured. Call init_store() first.")
    return _store


def init_store(db_path: str = "./recordings.db") -> RecordingStore:
    global _store
    _store = RecordingStore(db_path)
    return _store


# ---------------------------------------------------------------------------
# Request/Response Models
# ---------------------------------------------------------------------------


class ReplayRequest(BaseModel):
    """Request to start a replay session."""

    recording_id: str
    interaction_ids: list[str] | None = None
    stop_on_error: bool = False
    modifications: list[str] | None = None
    # Point at a running app URL (recommended)
    target_url: str | None = None  # e.g. "http://localhost:8000"
    # Or import an app in-process (for IO mocking)
    app_factory: str | None = None  # e.g. "myapp:app" or "myapp:create_app"
    timeout: float = 30.0


class RelayRequest(BaseModel):
    """Request to relay a recording to a remote API."""

    recording_id: str
    endpoint: str
    api_key: str | None = None


class TagRequest(BaseModel):
    """Add tags to a recording."""

    tags: list[str]


# ---------------------------------------------------------------------------
# Web UI
# ---------------------------------------------------------------------------

_TEMPLATE_DIR = Path(__file__).parent / "templates"


@app.get("/", response_class=HTMLResponse)
def serve_ui():
    """Serve the single-page Web UI for browsing recordings."""
    html_path = _TEMPLATE_DIR / "index.html"
    return HTMLResponse(html_path.read_text())


# ---------------------------------------------------------------------------
# Recording Endpoints
# ---------------------------------------------------------------------------


@app.get("/api/v1/recordings")
def list_recordings(
    app_name: str | None = None,
    status: str | None = None,
    tags: str | None = Query(None, description="Comma-separated tags"),
    has_error: bool | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    """List all recordings with optional filters."""
    store = get_store()
    tag_list = tags.split(",") if tags else None
    recordings = store.list(
        app_name=app_name,
        status=status,
        tags=tag_list,
        has_error=has_error,
        limit=limit,
        offset=offset,
    )
    return {
        "count": len(recordings),
        "recordings": [
            {
                "id": r.id,
                "app_name": r.app_name,
                "created_at": r.created_at,
                "status": r.status,
                "interaction_count": len(r.interactions),
                "tags": r.tags,
                "has_errors": any(i.error or (i.response and i.response.status_code >= 500) for i in r.interactions),
            }
            for r in recordings
        ],
    }


@app.get("/api/v1/recordings/{recording_id}")
def get_recording(recording_id: str):
    """Get a full recording with all interactions and IO."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")
    return recording


@app.get("/api/v1/recordings/{recording_id}/timeline")
def get_timeline(recording_id: str):
    """Get a timeline view of all interactions in a recording."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")

    engine = ReplayEngine(recording)
    return {
        "recording_id": recording_id,
        "interactions": engine.get_interaction_timeline(),
    }


@app.get("/api/v1/recordings/{recording_id}/errors")
def get_errors(recording_id: str):
    """Get all interactions that had errors or 5xx responses."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")

    return {
        "recording_id": recording_id,
        "errors": store.get_interactions_with_errors(recording_id),
    }


@app.get("/api/v1/recordings/{recording_id}/interactions/{interaction_id}")
def get_interaction(recording_id: str, interaction_id: str):
    """Get a specific interaction with full request, response, and IO details."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")

    for interaction in recording.interactions:
        if interaction.id == interaction_id:
            return interaction

    raise HTTPException(404, f"Interaction {interaction_id} not found in recording {recording_id}")


@app.get("/api/v1/recordings/{recording_id}/state-snapshot")
def get_state_snapshot(recording_id: str):
    """Get the environment and DB state captured with the recording."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")

    return {
        "recording_id": recording_id,
        "environment": recording.environment,
        "db_snapshot": recording.db_snapshot,
        "file_snapshot": recording.file_snapshot,
    }


@app.post("/api/v1/recordings/{recording_id}/tags")
def add_tags(recording_id: str, request: TagRequest):
    """Add tags to a recording for categorization."""
    store = get_store()
    recording = store.get(recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {recording_id} not found")

    for tag in request.tags:
        if tag not in recording.tags:
            recording.tags.append(tag)
    store.save(recording)
    return {"tags": recording.tags}


@app.delete("/api/v1/recordings/{recording_id}")
def delete_recording(recording_id: str):
    """Delete a recording."""
    store = get_store()
    if not store.delete(recording_id):
        raise HTTPException(404, f"Recording {recording_id} not found")
    return {"deleted": True}


# ---------------------------------------------------------------------------
# Replay Endpoints
# ---------------------------------------------------------------------------

_replay_sessions: dict[str, ReplaySession] = {}


@app.post("/api/v1/replays")
async def create_replay(request: ReplayRequest):
    """
    Start a replay session.

    Two modes:
    - target_url: Point at a running app (e.g. "http://localhost:8000").
      Sends real HTTP requests to it.
    - app_factory: Import a FastAPI app in-process (e.g. "myapp:app").
      Mocks IO from the recording.

    You must provide one of target_url or app_factory.
    """
    if not request.target_url and not request.app_factory:
        raise HTTPException(400, "Provide either target_url or app_factory")

    store = get_store()
    recording = store.get(request.recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {request.recording_id} not found")

    engine = ReplayEngine(recording)

    if request.target_url:
        # URL mode — send requests to a running app
        session = await engine.replay_url(
            target_url=request.target_url,
            interaction_ids=request.interaction_ids,
            stop_on_error=request.stop_on_error,
            modifications=request.modifications,
            timeout=request.timeout,
        )
    else:
        # App mode — import in-process with IO mocking
        target_app = _import_app(request.app_factory or recording.app_name)
        if not target_app:
            raise HTTPException(400, f"Could not import app: {request.app_factory or recording.app_name}")
        session = await engine.replay_app(
            app=target_app,
            interaction_ids=request.interaction_ids,
            stop_on_error=request.stop_on_error,
            modifications=request.modifications,
        )

    _replay_sessions[session.id] = session
    return session


@app.get("/api/v1/replays")
def list_replays():
    """List all replay sessions."""
    return {
        "count": len(_replay_sessions),
        "sessions": list(_replay_sessions.values()),
    }


@app.get("/api/v1/replays/{session_id}")
def get_replay(session_id: str):
    """Get details of a replay session."""
    session = _replay_sessions.get(session_id)
    if not session:
        raise HTTPException(404, f"Replay session {session_id} not found")
    return session


# ---------------------------------------------------------------------------
# Relay Endpoints
# ---------------------------------------------------------------------------


@app.post("/api/v1/relay")
def relay_recording(request: RelayRequest):
    """Relay a recording to a remote API."""
    store = get_store()
    recording = store.get(request.recording_id)
    if not recording:
        raise HTTPException(404, f"Recording {request.recording_id} not found")

    relay = RecordingRelay(
        endpoint=request.endpoint,
        api_key=request.api_key,
    )
    result = relay.send(recording)
    return result


# ---------------------------------------------------------------------------
# Stats / Health
# ---------------------------------------------------------------------------


@app.get("/api/v1/stats")
def get_stats():
    """Get aggregate statistics about recordings."""
    store = get_store()
    return store.get_stats()


@app.get("/health")
def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# App import helper
# ---------------------------------------------------------------------------


def _import_app(import_path: str) -> Any:
    """Import a FastAPI app from a module path like 'myapp:app' or 'myapp:create_app'."""
    try:
        if ":" in import_path:
            module_path, attr_name = import_path.rsplit(":", 1)
        else:
            module_path = import_path
            attr_name = "app"

        import importlib

        module = importlib.import_module(module_path)
        obj = getattr(module, attr_name, None)

        # If it's a factory function, call it
        if callable(obj) and not hasattr(obj, "routes"):
            obj = obj()

        return obj
    except Exception:
        return None


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def main():
    """Run the management API server."""
    import argparse
    import uvicorn

    parser = argparse.ArgumentParser(description="Stateful API Wrapper — Management Server")
    parser.add_argument("--db", default="./recordings.db", help="Path to recordings database")
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind")
    parser.add_argument("--port", type=int, default=8900, help="Port to bind")
    args = parser.parse_args()

    init_store(args.db)
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
