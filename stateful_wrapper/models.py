"""
Data models for recordings, IO captures, sessions, and replay results.

These Pydantic models define the wire format for everything the wrapper captures
and the replay engine uses.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# IO Capture Models
# ---------------------------------------------------------------------------


class IOType(str, Enum):
    """Types of IO operations we intercept."""

    DATABASE = "database"
    HTTP_OUTBOUND = "http_outbound"
    FILE_READ = "file_read"
    FILE_WRITE = "file_write"
    ENVIRON = "environ"
    CACHE = "cache"
    CUSTOM = "custom"


class IOInteraction(BaseModel):
    """A single intercepted IO operation."""

    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:12])
    io_type: IOType
    operation: str  # e.g. "SELECT", "GET", "read", "hget"
    target: str  # e.g. "users table", "https://api.stripe.com/...", "/etc/config.json"
    input_data: Any = None  # query params, request body, file content written
    output_data: Any = None  # rows returned, response body, file content read
    metadata: dict[str, Any] = Field(default_factory=dict)  # timing, status, etc.
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    duration_ms: float | None = None


# ---------------------------------------------------------------------------
# HTTP Interaction Models
# ---------------------------------------------------------------------------


class CapturedRequest(BaseModel):
    """An incoming HTTP request captured by the middleware."""

    method: str
    path: str
    query_params: dict[str, str] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    body: Any = None
    path_params: dict[str, str] = Field(default_factory=dict)
    client_host: str | None = None


class CapturedResponse(BaseModel):
    """An outgoing HTTP response captured by the middleware."""

    status_code: int
    headers: dict[str, str] = Field(default_factory=dict)
    body: Any = None


class HTTPInteraction(BaseModel):
    """A complete request→response cycle with all associated IO."""

    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:12])
    request: CapturedRequest
    response: CapturedResponse | None = None
    io_interactions: list[IOInteraction] = Field(default_factory=list)
    error: str | None = None
    started_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    completed_at: str | None = None
    duration_ms: float | None = None


# ---------------------------------------------------------------------------
# Session / Recording Models
# ---------------------------------------------------------------------------


class SessionStatus(str, Enum):
    RECORDING = "recording"
    COMPLETED = "completed"
    ERROR = "error"
    ARCHIVED = "archived"


class Recording(BaseModel):
    """
    A full recording session — a sequence of HTTP interactions, their IO side effects,
    and environment state. This is the core artifact.
    """

    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:16])
    app_name: str = "unknown"
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    status: SessionStatus = SessionStatus.RECORDING

    # The sequence of HTTP interactions captured
    interactions: list[HTTPInteraction] = Field(default_factory=list)

    # Environment snapshot
    environment: dict[str, str] = Field(default_factory=dict)

    # Database state dumps (table_name -> list of rows as dicts)
    db_snapshot: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)

    # File state snapshots (file_path -> content hash or content)
    file_snapshot: dict[str, str] = Field(default_factory=dict)

    # Tags for filtering (e.g. ["500-error", "production", "stripe-webhook"])
    tags: list[str] = Field(default_factory=list)

    # Notes / annotations
    notes: str | None = None

    # Metadata
    metadata: dict[str, Any] = Field(default_factory=dict)

    def to_json(self) -> str:
        return self.model_dump_json(indent=2)

    @classmethod
    def from_json(cls, data: str) -> Recording:
        return cls.model_validate_json(data)


# ---------------------------------------------------------------------------
# Replay Models
# ---------------------------------------------------------------------------


class ReplayStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class ReplayResult(BaseModel):
    """Result of replaying a single interaction."""

    interaction_id: str
    original_status: int
    replay_status: int
    original_body: Any = None
    replay_body: Any = None
    match: bool  # did the replay produce the same result?
    error: str | None = None


class ReplaySession(BaseModel):
    """
    A replay session — takes a Recording, stands up a mock environment,
    replays the interactions, and captures the results.
    """

    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:16])
    recording_id: str
    status: ReplayStatus = ReplayStatus.PENDING
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    completed_at: str | None = None

    # Results of each replayed interaction
    results: list[ReplayResult] = Field(default_factory=list)

    # Any modifications made before replay (code patches, env changes)
    modifications: list[str] = Field(default_factory=list)

    # Summary
    total_interactions: int = 0
    matched: int = 0
    mismatched: int = 0
    errors: int = 0


# ---------------------------------------------------------------------------
# Relay Models (for sending recordings to a central API)
# ---------------------------------------------------------------------------


class RelayPayload(BaseModel):
    """Payload sent to the relay API."""

    recording: Recording
    source: str = "local"  # hostname or container id
    api_key: str | None = None


class RelayResponse(BaseModel):
    """Response from the relay API."""

    success: bool
    recording_id: str | None = None
    replay_url: str | None = None
    message: str | None = None
