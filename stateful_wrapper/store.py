"""
Recording Store — SQLite-backed storage for recordings with relay-to-remote support.

Recordings are stored as JSON blobs in SQLite for easy querying.
The relay feature allows shipping recordings to a central API for
agent-accessible replay.
"""

from __future__ import annotations

import json
import os
import sqlite3
from typing import Any

import httpx

from .models import Recording as RecordingModel, RelayPayload, RelayResponse


class RecordingStore:
    """
    Persistent storage for recordings using SQLite.

    Usage:
        store = RecordingStore("./recordings.db")
        store.save(recording)
        recording = store.get(recording_id)
        all_recordings = store.list()
    """

    def __init__(self, db_path: str = "./recordings.db") -> None:
        self.db_path = db_path
        self._persistent_conn: sqlite3.Connection | None = None
        self._init_db()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS recordings (
                    id TEXT PRIMARY KEY,
                    app_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    tags TEXT DEFAULT '[]',
                    notes TEXT,
                    interaction_count INTEGER DEFAULT 0,
                    has_error INTEGER DEFAULT 0,
                    recording_json TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_recordings_app ON recordings(app_name)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_recordings_status ON recordings(status)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_recordings_created ON recordings(created_at)
            """)

    def _connect(self) -> sqlite3.Connection:
        if self.db_path == ":memory:":
            if self._persistent_conn is None:
                self._persistent_conn = sqlite3.connect(self.db_path, check_same_thread=False)
                self._persistent_conn.row_factory = sqlite3.Row
            return self._persistent_conn
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def save(self, recording: RecordingModel) -> None:
        """Save a recording to the store."""
        error_count = sum(1 for i in recording.interactions if i.error)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO recordings
                (id, app_name, status, created_at, tags, notes, interaction_count, has_error, recording_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    recording.id,
                    recording.app_name,
                    recording.status,
                    recording.created_at,
                    json.dumps(recording.tags),
                    recording.notes,
                    len(recording.interactions),
                    1 if error_count > 0 else 0,
                    recording.to_json(),
                ),
            )

    def get(self, recording_id: str) -> RecordingModel | None:
        """Get a recording by ID."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT recording_json FROM recordings WHERE id = ?",
                (recording_id,),
            ).fetchone()
            if row:
                return RecordingModel.from_json(row["recording_json"])
        return None

    def list(
        self,
        app_name: str | None = None,
        status: str | None = None,
        tags: list[str] | None = None,
        has_error: bool | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[RecordingModel]:
        """List recordings with optional filters."""
        query = "SELECT recording_json FROM recordings WHERE 1=1"
        params: list[Any] = []

        if app_name:
            query += " AND app_name = ?"
            params.append(app_name)
        if status:
            query += " AND status = ?"
            params.append(status)
        if has_error is not None:
            query += " AND has_error = ?"
            params.append(1 if has_error else 0)

        query += " ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()

        recordings = []
        for row in rows:
            try:
                recordings.append(RecordingModel.from_json(row["recording_json"]))
            except Exception:
                continue  # Skip corrupted recordings

        # Filter by tags in-memory (tags are stored as JSON array)
        if tags:
            recordings = [r for r in recordings if any(t in r.tags for t in tags)]

        return recordings

    def delete(self, recording_id: str) -> bool:
        """Delete a recording. Returns True if it existed."""
        with self._connect() as conn:
            cursor = conn.execute("DELETE FROM recordings WHERE id = ?", (recording_id,))
            return cursor.rowcount > 0

    def get_interactions_with_errors(self, recording_id: str) -> list[dict]:
        """Get all interactions that had errors from a recording."""
        recording = self.get(recording_id)
        if not recording:
            return []
        return [
            {
                "interaction_id": i.id,
                "request": f"{i.request.method} {i.request.path}",
                "status": i.response.status_code if i.response else None,
                "error": i.error,
                "io_count": len(i.io_interactions),
            }
            for i in recording.interactions
            if i.error or (i.response and i.response.status_code >= 500)
        ]

    def get_stats(self) -> dict[str, Any]:
        """Get aggregate statistics about stored recordings."""
        with self._connect() as conn:
            total = conn.execute("SELECT COUNT(*) as c FROM recordings").fetchone()["c"]
            by_status = dict(conn.execute("SELECT status, COUNT(*) as c FROM recordings GROUP BY status").fetchall())
            with_errors = conn.execute("SELECT COUNT(*) as c FROM recordings WHERE has_error = 1").fetchone()["c"]

        return {
            "total_recordings": total,
            "with_errors": with_errors,
            "by_status": by_status,
        }


class RecordingRelay:
    """
    Relays recordings to a remote API for centralized storage and replay.

    Usage:
        relay = RecordingRelay(endpoint="https://replay.example.com/api/v1/recordings")
        relay.send(recording)
    """

    def __init__(
        self,
        endpoint: str,
        api_key: str | None = None,
        source: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.api_key = api_key or os.environ.get("STATEFUL_API_KEY")
        self.source = source or os.environ.get("HOSTNAME", "local")
        self.timeout = timeout

    def send(self, recording: RecordingModel) -> RelayResponse:
        """Send a recording to the relay endpoint."""
        payload = RelayPayload(
            recording=recording,
            source=self.source,
            api_key=self.api_key,
        )

        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(
                    f"{self.endpoint}",
                    content=payload.model_dump_json(),
                    headers=headers,
                )
                data = response.json()
                return RelayResponse(**data)
        except Exception as exc:
            return RelayResponse(
                success=False,
                message=f"Relay failed: {exc}",
            )

    async def send_async(self, recording: RecordingModel) -> RelayResponse:
        """Async version of send."""
        payload = RelayPayload(
            recording=recording,
            source=self.source,
            api_key=self.api_key,
        )

        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.post(
                    f"{self.endpoint}",
                    content=payload.model_dump_json(),
                    headers=headers,
                )
                data = response.json()
                return RelayResponse(**data)
        except Exception as exc:
            return RelayResponse(
                success=False,
                message=f"Relay failed: {exc}",
            )
