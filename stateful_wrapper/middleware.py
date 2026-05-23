"""
ASGI middleware that captures every request/response through the FastAPI app.

This is the primary capture mechanism. It wraps the app and records:
- Full request details (method, path, headers, body, query params)
- Full response details (status, headers, body)
- Timing information
- Any IO interactions that occurred during the request (via IOInterceptor)
- Any errors/exceptions
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from .models import (
    CapturedRequest,
    CapturedResponse,
    HTTPInteraction,
    Recording,
    SessionStatus,
)


class CaptureMiddleware(BaseHTTPMiddleware):
    """
    ASGI middleware that captures all HTTP interactions.

    Usage:
        app = FastAPI()
        app.add_middleware(CaptureMiddleware, recorder=my_recorder)
    """

    def __init__(
        self,
        app: Any,
        recorder: Recorder | None = None,
        capture_request_body: bool = True,
        capture_response_body: bool = True,
        max_body_size: int = 1_000_000,  # 1MB max body capture
        exclude_paths: list[str] | None = None,
    ) -> None:
        super().__init__(app)
        self.recorder = recorder
        self.capture_request_body = capture_request_body
        self.capture_response_body = capture_response_body
        self.max_body_size = max_body_size
        self.exclude_paths = exclude_paths or ["/health", "/metrics", "/docs", "/openapi.json"]

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        # Skip excluded paths
        if any(request.url.path.startswith(p) for p in self.exclude_paths):
            return await call_next(request)

        # Activate IO tracking for this request
        interaction_id = uuid.uuid4().hex[:12]
        _set_current_interaction_id(interaction_id)

        start = time.monotonic()
        started_at = _now_iso()

        # Capture request
        captured_req = await self._capture_request(request)

        interaction = HTTPInteraction(
            id=interaction_id,
            request=captured_req,
            started_at=started_at,
        )

        error = None
        response = None

        try:
            response = await call_next(request)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            elapsed_ms = (time.monotonic() - start) * 1000

            # Capture response
            captured_resp = None
            if response is not None:
                captured_resp = await self._capture_response(response)

            interaction.response = captured_resp
            interaction.error = error
            interaction.completed_at = _now_iso()
            interaction.duration_ms = round(elapsed_ms, 2)

            # Collect any IO interactions that occurred during this request
            from .io_interceptor import get_pending_io

            interaction.io_interactions = get_pending_io(interaction_id)

            # Store the interaction
            if self.recorder:
                self.recorder.record_interaction(interaction)

            _clear_current_interaction_id()

        return response

    async def _capture_request(self, request: Request) -> CapturedRequest:
        body = None
        if self.capture_request_body:
            body_bytes = await request.body()
            if body_bytes and len(body_bytes) <= self.max_body_size:
                body = self._try_parse_body(body_bytes, request.headers.get("content-type"))

        return CapturedRequest(
            method=request.method,
            path=str(request.url.path),
            query_params=dict(request.query_params),
            headers=dict(request.headers),
            body=body,
            path_params=dict(request.path_params) if request.path_params else {},
            client_host=request.client.host if request.client else None,
        )

    async def _capture_response(self, response: Response) -> CapturedResponse:
        body = None
        if self.capture_response_body:
            # Read response body — for StreamingResponse we collect chunks
            chunks = []
            async for chunk in response.body_iterator:
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                chunks.append(chunk)

            body_bytes = b"".join(chunks)
            if len(body_bytes) <= self.max_body_size:
                body = self._try_parse_body(body_bytes, response.headers.get("content-type"))

            # Re-create the response so the body can be consumed downstream
            async def replay_body():
                yield body_bytes

            response.body_iterator = replay_body()

        return CapturedResponse(
            status_code=response.status_code,
            headers=dict(response.headers),
            body=body,
        )

    @staticmethod
    def _try_parse_body(body_bytes: bytes, content_type: str | None = None) -> Any:
        if not body_bytes:
            return None
        try:
            if content_type and "json" in content_type:
                return json.loads(body_bytes)
            return body_bytes.decode("utf-8", errors="replace")
        except (json.JSONDecodeError, UnicodeDecodeError):
            return f"<binary {len(body_bytes)} bytes>"


# ---------------------------------------------------------------------------
# Recorder — simple interface for middleware → storage
# ---------------------------------------------------------------------------


class Recorder:
    """
    Collects HTTP interactions into a Recording session.

    Usage:
        recorder = Recorder(app_name="my-api")
        app.add_middleware(CaptureMiddleware, recorder=recorder)
        # ... app runs, interactions accumulate ...
        recording = recorder.finish()
    """

    def __init__(self, app_name: str = "unknown", tags: list[str] | None = None):
        self.recording = Recording(
            app_name=app_name,
            tags=tags or [],
            status=SessionStatus.RECORDING,
        )

    def record_interaction(self, interaction: HTTPInteraction) -> None:
        self.recording.interactions.append(interaction)

    def finish(self, status: SessionStatus = SessionStatus.COMPLETED) -> Recording:
        self.recording.status = status
        return self.recording

    @property
    def interaction_count(self) -> int:
        return len(self.recording.interactions)

    def add_tag(self, tag: str) -> None:
        if tag not in self.recording.tags:
            self.recording.tags.append(tag)

    def set_note(self, note: str) -> None:
        self.recording.notes = note

    def set_environment(self, env: dict[str, str]) -> None:
        self.recording.environment = env

    def set_db_snapshot(self, snapshot: dict[str, list[dict]]) -> None:
        self.recording.db_snapshot = snapshot

    def set_file_snapshot(self, snapshot: dict[str, str]) -> None:
        self.recording.file_snapshot = snapshot


# ---------------------------------------------------------------------------
# Context-local interaction tracking (links IO interceptor to middleware)
# Uses contextvars to work across sync threadpool handlers
# ---------------------------------------------------------------------------

import contextvars

_interaction_context: dict[str, list] = {}
_current_interaction_id: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "_current_interaction_id", default=None
)


def _set_current_interaction_id(interaction_id: str) -> None:
    _interaction_context[interaction_id] = []
    _current_interaction_id.set(interaction_id)


def _clear_current_interaction_id() -> None:
    iid = _current_interaction_id.get()
    if iid:
        _interaction_context.pop(iid, None)
    _current_interaction_id.set(None)


def get_current_interaction_id() -> str | None:
    return _current_interaction_id.get()


def add_io_to_current(io_interaction) -> None:
    """Called by IOInterceptor to associate IO with the current request."""
    iid = _current_interaction_id.get()
    if iid and iid in _interaction_context:
        _interaction_context[iid].append(io_interaction)


def _now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()
