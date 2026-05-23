# Stateful API Wrapper

> **Time-travel debugging for FastAPI.** Capture every request, every DB query, every outbound HTTP call. Replay exact failure scenarios against your fixed app to verify the fix works.

## The Problem

Your API throws a 500. You check the logs — they don't make sense. You need to reproduce the issue locally, but you can't — the state was ephemeral, the database has moved on, the external service responded differently. You're stuck guessing.

## The Solution

**Wrap your FastAPI app** with the stateful wrapper. When something breaks, you have the **full interaction graph** — the exact sequence of requests, DB queries, outbound HTTP calls, and their results that led to the error. You can then **replay** that scenario against your fixed app to verify the fix works.

```
Production Failure → Capture Everything → Fix the Code → Replay Against Fixed App
```

## Quick Start

### 1. Install

```bash
uv add stateful-api-wrapper
```

### 2. Wrap your app

```python
from fastapi import FastAPI
from stateful_wrapper.middleware import CaptureMiddleware, Recorder
from stateful_wrapper.io_interceptor import install_interceptors

app = FastAPI()

recorder = Recorder(app_name="my-api")
app.add_middleware(CaptureMiddleware, recorder=recorder)

install_interceptors(
    intercept_sqlite=True,
    intercept_aiosqlite=True,
    intercept_asyncpg=True,
    intercept_http=True,
)
```

### 3. Run with Docker

```bash
docker-compose up
```

### 4. Open the Web UI

**http://localhost:8900** — browse recordings, inspect IO traces, trigger replays.

## How Replay Works

You have a Recording (captured from production) containing every request and its IO side effects. You fix your code, spin up the fixed app somewhere (Docker, localhost, staging), then **point the replay at it**:

```
┌─────────────────────────────────────────────────────────┐
│              CAPTURE (production)                        │
│                                                         │
│  GET /todos/999/priority ──▶ 500 Error 💥              │
│  IO: SELECT * FROM todos WHERE id=999 → None            │
│  Error: TypeError on None["priority"]                   │
│                                                         │
│  Everything recorded → Recording artifact               │
└─────────────────────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────┐
│              REPLAY (your fixed app)                     │
│                                                         │
│  Same GET /todos/999/priority ──▶ 404 Not Found ✅      │
│                                                         │
│  Your fixed app is running at http://localhost:8000      │
│  Replay just sends the same requests to it              │
│  500 → 404 = bug is fixed!                              │
└─────────────────────────────────────────────────────────┘
```

### Step-by-step example

```bash
# 1. Your production app captured a failure. Let's find it:
curl http://localhost:8900/api/v1/recordings?has_error=true
# → recording "abc123" has a 500 error

# 2. Inspect what went wrong:
curl http://localhost:8900/api/v1/recordings/abc123/errors
# → GET /todos/999/priority → 500
#   IO: SELECT * FROM todos WHERE id = 999 → returned None
#   Error: TypeError on None["priority"]

# 3. Fix the bug in your code:
#    Add a null check: if row is None: raise HTTPException(404, ...)

# 4. Rebuild and start your fixed app:
docker build -t myapp-fixed .
docker run -p 8000:8000 myapp-fixed

# 5. Replay the failure against the fixed app:
curl -X POST http://localhost:8900/api/v1/replays \
  -H "Content-Type: application/json" \
  -d '{
    "recording_id": "abc123",
    "target_url": "http://localhost:8000",
    "modifications": ["Added null check — raises 404 for missing todos"]
  }'

# → {
#     "total_interactions": 3,
#     "matched": 3,
#     "results": [
#       {"original_status": 200, "replay_status": 200, "match": true},
#       {"original_status": 201, "replay_status": 201, "match": true},
#       {"original_status": 500, "replay_status": 404, "match": true}  ← fixed!
#     ]
#   }
```

**That's it.** No imports, no test harness. Your fixed app runs wherever you want, replay just sends HTTP to it.

> **Why is 500→404 a "match"?** When the original was a 5xx error (a bug), and the replay returns any non-5xx status, that counts as a successful fix. The bug is gone.

### Using the Web UI

Open **http://localhost:8900**, select a recording, click the **Replay** tab:

1. Enter your fixed app's URL (e.g. `http://localhost:8000`)
2. Click **▶ Replay**
3. See results: which requests match, which don't, which errors are fixed

### Programmatic replay

```python
from stateful_wrapper.store import RecordingStore
from stateful_wrapper.replay import ReplayEngine

store = RecordingStore("./recordings.db")
recording = store.get("abc123")
engine = ReplayEngine(recording)

# Point at your fixed app running anywhere
session = await engine.replay_url("http://localhost:8000")
print(f"{session.matched}/{session.total_interactions} matched")

for result in session.results:
    if result.original_status >= 500 and result.replay_status < 500:
        print(f"  🐛→✅ Bug fixed: {result.original_status} → {result.replay_status}")

# Or replay only the error interactions
errors = engine.get_error_interactions()
session = await engine.replay_url(
    "http://localhost:8000",
    interaction_ids=[e.id for e in errors],
)
```

### Replay modes

| Mode    | How                                  | IO Mocking                          | Use case                               |
| ------- | ------------------------------------ | ----------------------------------- | -------------------------------------- |
| **URL** | `target_url="http://localhost:8000"` | None — app uses real DB/services    | Integration test against a running app |
| **App** | `app=my_fastapi_app`                 | Yes — DB/HTTP mocked from recording | Unit test with isolated IO             |

```python
# URL mode (recommended) — app runs wherever you want
session = await engine.replay_url("http://localhost:8000")

# App mode (in-process) — IO gets mocked
from myapp import app
session = await engine.replay_app(app)
```

For the management API, use `target_url` or `app_factory`:

```bash
# URL mode
curl -X POST .../replays -d '{"recording_id": "...", "target_url": "http://localhost:8000"}'

# App import mode
curl -X POST .../replays -d '{"recording_id": "...", "app_factory": "myapp:app"}'
```

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                     CAPTURE PHASE                            │
│                                                              │
│  Request ──▶ CaptureMiddleware ──▶ Your App ──▶ Response    │
│                    │                │                         │
│                    │         ┌──────▼──────┐                 │
│                    │         │IOInterceptor│                 │
│                    │         │ sqlite3     │                 │
│                    │         │ aiosqlite   │                 │
│                    │         │ asyncpg     │                 │
│                    │         │ httpx.Async │                 │
│                    │         └──────┬──────┘                 │
│                    ▼               ▼                         │
│               ┌─────────────────────────┐                   │
│               │      Recording          │                   │
│               │  HTTPInteraction[]      │                   │
│               │  ├─ Request + Response  │                   │
│               │  └─ IOInteraction[]     │                   │
│               │     ├─ DATABASE         │                   │
│               │     ├─ HTTP_OUTBOUND    │                   │
│               │     └─ FILE_READ/WRITE  │                   │
│               │  + DB Snapshot          │                   │
│               │  + Environment          │                   │
│               └──────────┬──────────────┘                   │
│                          ▼                                   │
│               ┌─────────────────────────┐                   │
│               │  RecordingStore (SQLite)│                   │
│               │  RecordingRelay (HTTP)  │                   │
│               └─────────────────────────┘                   │
└──────────────────────────────────────────────────────────────┘
```

### Core Components

| Component             | File                | Purpose                                                |
| --------------------- | ------------------- | ------------------------------------------------------ |
| **CaptureMiddleware** | `middleware.py`     | ASGI middleware — captures every HTTP request/response |
| **IOInterceptor**     | `io_interceptor.py` | Proxy classes for sqlite3, aiosqlite, asyncpg, httpx   |
| **Recorder**          | `middleware.py`     | Collects interactions into a Recording session         |
| **Recording**         | `models.py`         | The full captured state artifact (Pydantic model)      |
| **RecordingStore**    | `store.py`          | SQLite-backed persistent storage                       |
| **RecordingRelay**    | `store.py`          | Ships recordings to a remote API                       |
| **ReplayEngine**      | `replay.py`         | Replays recordings against a running app URL           |
| **Management API**    | `server.py`         | REST API + Web UI                                      |

### Supported IO Interceptors

| Library             | Type          | Capture | Replay Mock   |
| ------------------- | ------------- | ------- | ------------- |
| `sqlite3` (sync)    | Database      | ✅      | ✅ (app mode) |
| `aiosqlite` (async) | Database      | ✅      | ✅ (app mode) |
| `asyncpg` (async)   | Database      | ✅      | ✅ (app mode) |
| `httpx.AsyncClient` | HTTP outbound | ✅      | ✅ (app mode) |
| `builtins.open`     | File IO       | ✅      | ✅ (app mode) |

## Management API Reference

### Recordings

```bash
# List recordings (with filters)
GET /api/v1/recordings?has_error=true&tags=500-error&limit=20

# Get a full recording
GET /api/v1/recordings/{id}

# Get just the timeline
GET /api/v1/recordings/{id}/timeline

# Get only errors
GET /api/v1/recordings/{id}/errors

# Inspect a specific interaction's IO
GET /api/v1/recordings/{id}/interactions/{interaction_id}

# Get DB/environment state snapshot
GET /api/v1/recordings/{id}/state-snapshot

# Add tags
POST /api/v1/recordings/{id}/tags  {"tags": ["production", "stripe"]}

# Delete
DELETE /api/v1/recordings/{id}
```

### Replays

```bash
# Replay against a running app (recommended)
POST /api/v1/replays
{
    "recording_id": "abc123",
    "target_url": "http://localhost:8000",
    "modifications": ["Fixed null check"],
    "timeout": 30
}

# Replay against an imported app (in-process, IO mocked)
POST /api/v1/replays
{
    "recording_id": "abc123",
    "app_factory": "myapp:app",
    "interaction_ids": ["xyz789"],
    "modifications": ["Fixed null check"]
}

# List replay sessions
GET /api/v1/replays

# Get replay results
GET /api/v1/replays/{session_id}
```

### Relay / Stats

```bash
# Send recording to a remote API
POST /api/v1/relay  {"recording_id": "abc123", "endpoint": "https://..."}

# Aggregate stats
GET /api/v1/stats
```

## Agent Integration

The API is designed for **AI agent** integration:

```python
# 1. Find failures
failures = httpx.get("/api/v1/recordings?has_error=true").json()

# 2. Inspect the error context
error = httpx.get(f"/api/v1/recordings/{id}/errors").json()

# 3. See the IO trace
interaction = httpx.get(f"/api/v1/recordings/{id}/interactions/{iid}").json()

# 4. (Agent makes code changes...)

# 5. Verify the fix against the running app
result = httpx.post("/api/v1/replays", json={
    "recording_id": id,
    "target_url": "http://localhost:8000",
    "modifications": ["Agent: Fixed null check"],
}).json()

if result["errors"] == 0:
    print("Fix verified! 🎉")
```

## Configuration

### Middleware

```python
app.add_middleware(CaptureMiddleware, recorder=recorder,
    capture_request_body=True,
    capture_response_body=True,
    max_body_size=1_000_000,
    exclude_paths=["/health", "/metrics"],
)
```

### IO Interceptors

```python
install_interceptors(
    intercept_sqlite=True,
    intercept_aiosqlite=True,
    intercept_asyncpg=True,
    intercept_http=True,
    intercept_files=False,  # noisy, off by default
)
```

### CLI: Management Server

```bash
stateful-replay --db ./recordings.db --port 8900
```

## Development

```bash
uv sync --dev
uv run pytest
uv run uvicorn examples.todo_app.app:app --reload --port 8000
uv run stateful-replay --db ./recordings.db --port 8900
```

## License

MIT
