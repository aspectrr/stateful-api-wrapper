"""
Replay Engine — replays captured recordings against a running app.

Two replay modes:
━━━━━━━━━━━━━━━

1. URL mode (recommended):
   Point at a running app (http://localhost:8000) and blast the recorded
   requests at it. The target app uses its own real DB/services.
   This is the simplest and most practical approach — your fixed app
   runs wherever you want (Docker, staging, localhost) and replay just
   sends HTTP requests to it.

2. App mode (in-process):
   Import a FastAPI app object directly. IO gets mocked from the recording.
   Useful for unit-test style replay where you want to isolate from all
   external dependencies.

Example (URL mode — the common case):
    engine = ReplayEngine(recording)
    session = await engine.replay_url("http://localhost:8000")
    print(f"{session.matched}/{session.total_interactions} matched")

Example (App mode — in-process with IO mocking):
    from my_fixed_app import app
    engine = ReplayEngine(recording)
    session = await engine.replay_app(app)

Example (via management API):
    curl -X POST http://localhost:8900/api/v1/replays \\
      -d '{"recording_id": "abc123", "target_url": "http://localhost:8000"}'
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any, Generator
from unittest.mock import MagicMock, patch

import httpx

from .models import (
    HTTPInteraction,
    IOInteraction,
    IOType,
    Recording,
    ReplayResult,
    ReplaySession,
    ReplayStatus,
)


class ReplayEngine:
    """
    Replays a recording against a running app.

    Usage:
        engine = ReplayEngine(recording)

        # URL mode — point at any running app
        session = await engine.replay_url("http://localhost:8000")

        # App mode — in-process with IO mocking
        session = await engine.replay_app(app)
    """

    def __init__(self, recording: Recording) -> None:
        self.recording = recording
        self._io_lookup: dict[str, list[IOInteraction]] = {}
        self._build_io_lookup()

    def _build_io_lookup(self) -> None:
        for interaction in self.recording.interactions:
            self._io_lookup[interaction.id] = list(interaction.io_interactions)

    # ──────────────────────────────────────────────────────────────────
    # URL Mode — the primary replay method
    # ──────────────────────────────────────────────────────────────────

    async def replay_url(
        self,
        target_url: str,
        interaction_ids: list[str] | None = None,
        stop_on_error: bool = False,
        modifications: list[str] | None = None,
        timeout: float = 30.0,
    ) -> ReplaySession:
        """
        Replay captured requests against a running app at the given URL.

        This sends real HTTP requests to the target — no imports, no in-process
        tricks. Your fixed app runs wherever you want (Docker, staging, localhost)
        and this just replays the same traffic at it.

        Args:
            target_url: Base URL of the app to test (e.g. "http://localhost:8000")
            interaction_ids: Specific interactions to replay (None = all)
            stop_on_error: Stop replaying after the first error
            modifications: Description of code changes made
            timeout: Per-request timeout in seconds
        """
        session = ReplaySession(
            recording_id=self.recording.id,
            modifications=modifications or [],
        )
        targets = self._target_interactions(interaction_ids)
        session.total_interactions = len(targets)

        async with httpx.AsyncClient(
            base_url=target_url.rstrip("/"),
            timeout=httpx.Timeout(timeout),
        ) as client:
            for interaction in targets:
                result = await self._replay_request(client, interaction)
                session.results.append(result)
                if result.error and stop_on_error:
                    break

        self._summarize(session)
        return session

    # ──────────────────────────────────────────────────────────────────
    # App Mode — in-process with IO mocking
    # ──────────────────────────────────────────────────────────────────

    async def replay_app(
        self,
        app: Any,
        interaction_ids: list[str] | None = None,
        stop_on_error: bool = False,
        modifications: list[str] | None = None,
    ) -> ReplaySession:
        """
        Replay against an imported FastAPI app with IO mocked from the recording.

        The app runs in-process. All DB queries and outbound HTTP calls are
        intercepted and return recorded values. This is useful for isolated
        unit-test style replay.
        """
        session = ReplaySession(
            recording_id=self.recording.id,
            modifications=modifications or [],
        )
        targets = self._target_interactions(interaction_ids)
        session.total_interactions = len(targets)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://replay",
        ) as client:
            for interaction in targets:
                result = await self._replay_request_mocked(client, interaction)
                session.results.append(result)
                if result.error and stop_on_error:
                    break

        self._summarize(session)
        return session

    # Keep the old .replay() name as an alias for backward compat
    async def replay(self, app: Any = None, target_url: str | None = None, **kwargs) -> ReplaySession:
        """Dispatch to replay_url or replay_app depending on args."""
        if target_url:
            return await self.replay_url(target_url, **kwargs)
        if app:
            return await self.replay_app(app, **kwargs)
        msg = "Provide either target_url= or app="
        raise ValueError(msg)

    # ──────────────────────────────────────────────────────────────────
    # Request replay (shared logic)
    # ──────────────────────────────────────────────────────────────────

    async def _replay_request(self, client: httpx.AsyncClient, interaction: HTTPInteraction) -> ReplayResult:
        """Send a single recorded request to the target and compare the response."""
        req = interaction.request
        original_resp = interaction.response
        original_status = original_resp.status_code if original_resp else 0

        try:
            # Build the request body
            content = None
            if req.body is not None:
                if isinstance(req.body, (dict, list)):
                    content = json.dumps(req.body).encode()
                elif isinstance(req.body, str):
                    content = req.body.encode()
                else:
                    content = None

            response = await client.request(
                method=req.method,
                url=req.path,
                params=req.query_params or None,
                headers=self._replay_headers(req.headers),
                content=content,
            )

            replay_body = _parse_body(response)

            return ReplayResult(
                interaction_id=interaction.id,
                original_status=original_status,
                replay_status=response.status_code,
                original_body=original_resp.body if original_resp else None,
                replay_body=replay_body,
                match=self._is_match(original_status, response.status_code, interaction.error),
            )

        except Exception as exc:
            return ReplayResult(
                interaction_id=interaction.id,
                original_status=original_status,
                replay_status=0,
                match=False,
                error=f"{type(exc).__name__}: {exc}",
            )

    async def _replay_request_mocked(self, client: httpx.AsyncClient, interaction: HTTPInteraction) -> ReplayResult:
        """Like _replay_request but with IO mocking for in-process replay."""
        req = interaction.request
        original_resp = interaction.response
        original_status = original_resp.status_code if original_resp else 0

        try:
            with self._mock_io_for(interaction):
                content = None
                if req.body is not None:
                    if isinstance(req.body, (dict, list)):
                        content = json.dumps(req.body).encode()
                    elif isinstance(req.body, str):
                        content = req.body.encode()

                response = await client.request(
                    method=req.method,
                    url=req.path,
                    params=req.query_params or None,
                    headers=self._replay_headers(req.headers),
                    content=content,
                )

            replay_body = _parse_body(response)

            return ReplayResult(
                interaction_id=interaction.id,
                original_status=original_status,
                replay_status=response.status_code,
                original_body=original_resp.body if original_resp else None,
                replay_body=replay_body,
                match=self._is_match(original_status, response.status_code, interaction.error),
            )

        except Exception as exc:
            return ReplayResult(
                interaction_id=interaction.id,
                original_status=original_status,
                replay_status=0,
                match=False,
                error=f"{type(exc).__name__}: {exc}",
            )

    # ──────────────────────────────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────────────────────────────

    def _target_interactions(self, ids: list[str] | None) -> list[HTTPInteraction]:
        if ids:
            return [i for i in self.recording.interactions if i.id in ids]
        return list(self.recording.interactions)

    @staticmethod
    def _replay_headers(original_headers: dict[str, str]) -> dict[str, str]:
        """Strip hop-by-hop headers that shouldn't be forwarded."""
        skip = {"host", "content-length", "transfer-encoding", "connection"}
        return {k: v for k, v in original_headers.items() if k.lower() not in skip}

    @staticmethod
    def _is_match(original_status: int, replay_status: int, had_error: str | None) -> bool:
        """
        Determine if the replay result matches.

        Exact status match: always a match.
        Original was an error (5xx) and replay is now non-5xx: also a match,
        because the point of replay is to verify that bugs are fixed.
        """
        if replay_status == original_status:
            return True
        # Original was a server error or crash — if the replay returns
        # anything else (including a different error code), the bug changed
        # behavior, which is what we want to detect
        if original_status >= 500 or had_error:
            return replay_status < 500
        return False

    @staticmethod
    def _summarize(session: ReplaySession) -> None:
        session.matched = sum(1 for r in session.results if r.match)
        session.mismatched = sum(1 for r in session.results if not r.match and not r.error)
        session.errors = sum(1 for r in session.results if r.error)
        session.status = ReplayStatus.COMPLETED
        session.completed_at = _now_iso()

    # ──────────────────────────────────────────────────────────────────
    # IO Mocking (for in-process app mode only)
    # ──────────────────────────────────────────────────────────────────

    @contextmanager
    def _mock_io_for(self, interaction: HTTPInteraction) -> Generator[None, None, None]:
        """Mock all IO for an in-process interaction."""
        recorded_ios = self._io_lookup.get(interaction.id, [])
        if not recorded_ios:
            yield
            return

        db_ios = [io for io in recorded_ios if io.io_type == IOType.DATABASE]
        http_ios = [io for io in recorded_ios if io.io_type == IOType.HTTP_OUTBOUND]

        patchers = []
        try:
            if db_ios:
                mock_conn = self._build_sqlite_mock(db_ios)
                p = patch("sqlite3.connect", return_value=mock_conn)
                p.start()
                patchers.append(p)

            if http_ios:
                p = patch("httpx.AsyncClient.send", new=self._build_http_mock(http_ios))
                p.start()
                patchers.append(p)

            yield
        finally:
            for p in patchers:
                p.stop()

    def _build_sqlite_mock(self, db_ios: list[IOInteraction]) -> MagicMock:
        mock_conn = MagicMock()
        mock_cursor = MagicMock()

        execute_results = []
        fetchall_results = []
        fetchone_results = []

        for io in db_ios:
            result = io.output_data
            rows = result if isinstance(result, list) else []

            mock_result = MagicMock()
            mock_result.fetchall.return_value = rows
            mock_result.fetchone.return_value = rows[0] if rows else None
            mock_result.description = True if rows else None
            mock_result.rowcount = len(rows)
            mock_result.lastrowid = None

            execute_results.append(mock_result)
            fetchall_results.append(rows)
            fetchone_results.append(rows[0] if rows else None)

        mock_cursor.execute.side_effect = execute_results
        mock_cursor.fetchall.side_effect = fetchall_results
        mock_cursor.fetchone.side_effect = fetchone_results
        mock_cursor.description = True

        mock_conn.cursor.return_value = mock_cursor
        mock_conn.execute.return_value = mock_cursor
        mock_conn.commit.return_value = None
        mock_conn.rollback.return_value = None
        mock_conn.close.return_value = None
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)

        return mock_conn

    def _build_http_mock(self, http_ios: list[IOInteraction]) -> Any:
        responses = []
        for io in http_ios:
            output = io.output_data or {}
            status_code = output.get("status_code", 200)
            headers = output.get("headers", {})
            body = output.get("body")

            if isinstance(body, (dict, list)):
                content = json.dumps(body).encode()
            elif isinstance(body, str):
                content = body.encode()
            else:
                content = b""

            response = httpx.Response(
                status_code=status_code,
                headers=dict(headers),
                content=content,
                request=httpx.Request("GET", io.target),
            )
            responses.append(response)

        async def mock_send(self_client, request, **kwargs):
            if responses:
                return responses.pop(0)
            return httpx.Response(500, request=request)

        return mock_send

    # ──────────────────────────────────────────────────────────────────
    # Inspection helpers
    # ──────────────────────────────────────────────────────────────────

    def get_error_interactions(self) -> list[HTTPInteraction]:
        return [i for i in self.recording.interactions if i.error or (i.response and i.response.status_code >= 500)]

    def get_interaction_timeline(self) -> list[dict[str, Any]]:
        return [
            {
                "id": i.id,
                "request": f"{i.request.method} {i.request.path}",
                "response_status": i.response.status_code if i.response else None,
                "error": i.error,
                "duration_ms": i.duration_ms,
                "io_count": len(i.io_interactions),
                "io_summary": [
                    {"type": io.io_type.value, "op": io.operation, "target": io.target} for io in i.io_interactions
                ],
            }
            for i in self.recording.interactions
        ]


def _parse_body(response: httpx.Response) -> Any:
    try:
        return response.json()
    except Exception:
        try:
            return response.text
        except Exception:
            return None


def _now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()
