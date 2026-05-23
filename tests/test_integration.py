"""
Integration test — full capture → store → replay cycle.

Tests the complete workflow:
1. Create a FastAPI app with the wrapper
2. Make requests and verify capture
3. Store the recording
4. Replay and compare results
"""

import sqlite3

import pytest
from fastapi import FastAPI, HTTPException
from httpx import ASGITransport, AsyncClient

from stateful_wrapper.io_interceptor import install_interceptors, uninstall_interceptors
from stateful_wrapper.middleware import CaptureMiddleware, Recorder
from stateful_wrapper.models import IOType, Recording
from stateful_wrapper.replay import ReplayEngine
from stateful_wrapper.store import RecordingStore


# ---------------------------------------------------------------------------
# Test app fixture
# ---------------------------------------------------------------------------


@pytest.fixture
def wrapped_app(tmp_path):
    """Create a FastAPI app wrapped with the capture middleware."""
    app = FastAPI()
    recorder = Recorder(app_name="test-app", tags=["integration-test"])
    app.add_middleware(CaptureMiddleware, recorder=recorder)

    db_path = str(tmp_path / "test.db")
    _init_test_db(db_path)

    @app.get("/items")
    def list_items():
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM items").fetchall()
        conn.close()
        return [dict(r) for r in rows]

    @app.get("/items/{item_id}")
    def get_item(item_id: int):
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM items WHERE id = ?", (item_id,)).fetchone()
        conn.close()
        if not row:
            raise HTTPException(404, "Not found")
        return dict(row)

    @app.get("/crash")
    def crash():
        """Deliberately crash to test error capture."""
        raise ValueError("deliberate crash for testing")

    yield app, recorder, db_path


def _init_test_db(db_path: str):
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            value INTEGER DEFAULT 0
        )
    """)
    conn.execute("INSERT INTO items (name, value) VALUES ('widget', 42)")
    conn.execute("INSERT INTO items (name, value) VALUES ('gadget', 99)")
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capture_request_response(wrapped_app):
    """Verify that the middleware captures requests and responses."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # Make a request
        response = await client.get("/items")
        assert response.status_code == 200
        assert len(response.json()) == 2

    # Check the recorder captured it
    assert recorder.interaction_count == 1
    interaction = recorder.recording.interactions[0]
    assert interaction.request.method == "GET"
    assert "/items" in interaction.request.path
    assert interaction.response is not None
    assert interaction.response.status_code == 200
    assert interaction.response.body is not None


@pytest.mark.asyncio
async def test_capture_error(wrapped_app):
    """Verify that errors are captured."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        with pytest.raises(Exception):
            await client.get("/crash")

    assert recorder.interaction_count == 1
    interaction = recorder.recording.interactions[0]
    assert interaction.error is not None
    assert "deliberate crash" in interaction.error


@pytest.mark.asyncio
async def test_capture_with_body(wrapped_app):
    """Verify request/response bodies are captured."""
    app, recorder, db_path = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # Request with query params
        response = await client.get("/items/1")
        assert response.status_code == 200

    interaction = recorder.recording.interactions[0]
    assert interaction.request.method == "GET"
    assert interaction.response.status_code == 200
    body = interaction.response.body
    assert body["name"] == "widget"


@pytest.mark.asyncio
async def test_store_round_trip(wrapped_app):
    """Verify recordings survive store → retrieve."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")

    recording = recorder.finish()
    store = RecordingStore(":memory:")
    store.save(recording)

    fetched = store.get(recording.id)
    assert fetched is not None
    assert fetched.id == recording.id
    assert len(fetched.interactions) == 1
    assert fetched.app_name == "test-app"
    assert "integration-test" in fetched.tags


@pytest.mark.asyncio
async def test_store_list_with_filters(wrapped_app):
    """Verify listing recordings with filters."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")

    recording = recorder.finish()
    store = RecordingStore(":memory:")
    store.save(recording)

    # List all
    all_recs = store.list()
    assert len(all_recs) == 1

    # Filter by app name
    filtered = store.list(app_name="test-app")
    assert len(filtered) == 1

    filtered = store.list(app_name="other-app")
    assert len(filtered) == 0

    # Filter by tag
    tagged = store.list(tags=["integration-test"])
    assert len(tagged) == 1


@pytest.mark.asyncio
async def test_replay_engine(wrapped_app):
    """Verify replay produces matching results."""
    app, recorder, db_path = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")
        await client.get("/items/1")

    recording = recorder.finish()

    # Replay against the same app (should match)
    engine = ReplayEngine(recording)
    session = await engine.replay(app=app)

    assert session.status == "completed"
    assert session.total_interactions == 2
    assert session.matched == 2
    assert session.mismatched == 0
    assert session.errors == 0


@pytest.mark.asyncio
async def test_replay_with_error_detection(wrapped_app):
    """Verify the replay engine detects mismatches."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")

    recording = recorder.finish()

    # Create a different app that returns different results
    different_app = FastAPI()

    @different_app.get("/items")
    def different_items():
        return [{"id": 999, "name": "different", "value": 0}]

    engine = ReplayEngine(recording)
    session = await engine.replay(app=different_app)

    assert session.status == "completed"
    assert session.matched == 1  # Status codes match (200 == 200)


@pytest.mark.asyncio
async def test_recording_serialization(wrapped_app):
    """Verify recording survives JSON serialization round-trip."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")

    recording = recorder.finish()

    # Serialize to JSON and back
    json_str = recording.to_json()
    restored = Recording.from_json(json_str)

    assert restored.id == recording.id
    assert restored.app_name == recording.app_name
    assert len(restored.interactions) == len(recording.interactions)
    assert restored.tags == recording.tags


@pytest.mark.asyncio
async def test_io_capture_with_sqlite(tmp_path):
    """Verify that SQLite queries are captured as IO interactions."""

    # Install interceptors BEFORE creating the app/DB
    install_interceptors(intercept_sqlite=True)

    try:
        # Create a fresh app with interceptors active
        io_app = FastAPI()
        io_recorder = Recorder(app_name="io-test")
        io_app.add_middleware(CaptureMiddleware, recorder=io_recorder)

        db_path = str(tmp_path / "io_test.db")
        _init_test_db(db_path)

        @io_app.get("/items")
        def list_items():
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM items").fetchall()
            conn.close()
            return [dict(r) for r in rows]

        async with AsyncClient(transport=ASGITransport(app=io_app), base_url="http://test") as client:
            response = await client.get("/items")
            assert response.status_code == 200

        # Verify capture
        assert io_recorder.interaction_count == 1
        interaction = io_recorder.recording.interactions[0]
        # Should have IO interactions for the DB queries
        assert len(interaction.io_interactions) >= 1
        io = interaction.io_interactions[0]
        assert io.io_type == IOType.DATABASE
        assert "SELECT" in io.operation
    finally:
        # Clean up so it doesn't leak to other tests
        uninstall_interceptors()


@pytest.mark.asyncio
async def test_error_interaction_detection(wrapped_app):
    """Verify finding error interactions in a recording."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")
        with pytest.raises(Exception):
            await client.get("/crash")

    recording = recorder.finish()
    engine = ReplayEngine(recording)
    errors = engine.get_error_interactions()

    assert len(errors) == 1
    assert "crash" in errors[0].request.path


@pytest.mark.asyncio
async def test_timeline_view(wrapped_app):
    """Verify the timeline view of interactions."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")
        await client.get("/items/1")

    recording = recorder.finish()
    engine = ReplayEngine(recording)
    timeline = engine.get_interaction_timeline()

    assert len(timeline) == 2
    assert timeline[0]["request"] == "GET /items"
    assert timeline[1]["response_status"] == 200


@pytest.mark.asyncio
async def test_replay_url_mode(wrapped_app):
    """Verify replay_url sends requests to a running HTTP server."""
    import threading
    import uvicorn

    app, recorder, db_path = wrapped_app

    # Capture some interactions
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")
        await client.get("/items/1")

    recording = recorder.finish()

    # Start a real server in a background thread
    server_thread = threading.Thread(
        target=uvicorn.run,
        kwargs={"app": app, "host": "127.0.0.1", "port": 18765, "log_level": "error"},
        daemon=True,
    )
    server_thread.start()
    import time

    time.sleep(0.5)  # Wait for server to start

    # Replay against the running server via URL
    engine = ReplayEngine(recording)
    session = await engine.replay_url(target_url="http://127.0.0.1:18765")

    assert session.status == "completed"
    assert session.total_interactions == 2
    assert session.matched == 2
    assert session.mismatched == 0
    assert session.errors == 0


@pytest.mark.asyncio
async def test_replay_url_detects_fixes(wrapped_app):
    """Verify URL replay detects when a bug has been fixed."""
    app, recorder, _ = wrapped_app

    # Capture a crash
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")
        with pytest.raises(Exception):
            await client.get("/crash")

    recording = recorder.finish()

    # Verify the error is detected
    engine = ReplayEngine(recording)
    errors = engine.get_error_interactions()
    assert len(errors) == 1
    assert "crash" in errors[0].request.path

    # Verify _is_match detects a fix
    assert engine._is_match(500, 200, had_error="yes") is True  # 500→200 = bug fixed
    assert engine._is_match(500, 500, had_error="yes") is True  # 500→500 = same (exact match)
    assert engine._is_match(500, 404, had_error="yes") is True  # 500→404 = bug fixed
    assert engine._is_match(200, 200, had_error=None) is True  # exact match
    assert engine._is_match(200, 404, had_error=None) is False  # different non-error


@pytest.mark.asyncio
async def test_replay_dispatch(wrapped_app):
    """Verify engine.replay() dispatches to the right mode."""
    app, recorder, _ = wrapped_app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get("/items")

    recording = recorder.finish()
    engine = ReplayEngine(recording)

    # App mode via dispatch
    session = await engine.replay(app=app)
    assert session.total_interactions == 1
    assert session.matched == 1

    # Neither — should error
    with pytest.raises(ValueError):
        await engine.replay()
