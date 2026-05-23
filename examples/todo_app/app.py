"""
Example Todo API — demonstrates the stateful wrapper with async DB.

A simple FastAPI + aiosqlite todo app wrapped with capture middleware.
Includes an intentional bug to demonstrate the capture → fix → replay cycle.
"""

from __future__ import annotations

import aiosqlite
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from stateful_wrapper.middleware import CaptureMiddleware, Recorder
from stateful_wrapper.io_interceptor import install_interceptors

# ─── Setup wrapper ─────────────────────────────────────────────────────
recorder = Recorder(app_name="todo-api", tags=["example"])

app = FastAPI(title="Todo API", version="1.0.0")
app.add_middleware(CaptureMiddleware, recorder=recorder)
install_interceptors(intercept_sqlite=True, intercept_aiosqlite=True, intercept_http=True)

# ─── DB Config ──────────────────────────────────────────────────────────
DB_PATH = "/data/todos.db"


async def get_db():
    conn = await aiosqlite.connect(DB_PATH)
    conn.row_factory = aiosqlite.Row
    return conn


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS todos (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                description TEXT DEFAULT '',
                completed BOOLEAN DEFAULT FALSE,
                priority INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()


# ─── Models ─────────────────────────────────────────────────────────────


class TodoCreate(BaseModel):
    title: str
    description: str = ""
    priority: int = 0


class TodoUpdate(BaseModel):
    title: str | None = None
    description: str | None = None
    completed: bool | None = None
    priority: int | None = None


# ─── Routes ─────────────────────────────────────────────────────────────


@app.on_event("startup")
async def startup():
    await init_db()


@app.get("/todos")
async def list_todos(completed: bool | None = None):
    async with await get_db() as db:
        if completed is not None:
            cursor = await db.execute(
                "SELECT * FROM todos WHERE completed = ? ORDER BY priority DESC",
                (completed,),
            )
        else:
            cursor = await db.execute("SELECT * FROM todos ORDER BY priority DESC")
        rows = await cursor.fetchall()
    return [dict(r) for r in rows]


@app.get("/todos/{todo_id}")
async def get_todo(todo_id: int):
    async with await get_db() as db:
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        row = await cursor.fetchone()
    if not row:
        raise HTTPException(404, f"Todo {todo_id} not found")
    return dict(row)


@app.post("/todos", status_code=201)
async def create_todo(todo: TodoCreate):
    async with await get_db() as db:
        cursor = await db.execute(
            "INSERT INTO todos (title, description, priority) VALUES (?, ?, ?)",
            (todo.title, todo.description, todo.priority),
        )
        todo_id = cursor.lastrowid
        await db.commit()
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        row = await cursor.fetchone()
    return dict(row)


@app.put("/todos/{todo_id}")
async def update_todo(todo_id: int, update: TodoUpdate):
    async with await get_db() as db:
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        existing = await cursor.fetchone()
        if not existing:
            raise HTTPException(404, f"Todo {todo_id} not found")

        fields, values = [], []
        for key, value in update.model_dump(exclude_unset=True).items():
            fields.append(f"{key} = ?")
            values.append(value)

        if not fields:
            return dict(existing)

        values.append(todo_id)
        await db.execute(
            f"UPDATE todos SET {', '.join(fields)}, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            values,
        )
        await db.commit()
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        row = await cursor.fetchone()
    return dict(row)


@app.delete("/todos/{todo_id}", status_code=204)
async def delete_todo(todo_id: int):
    async with await get_db() as db:
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        row = await cursor.fetchone()
        if not row:
            raise HTTPException(404, f"Todo {todo_id} not found")
        await db.execute("DELETE FROM todos WHERE id = ?", (todo_id,))
        await db.commit()


# ─── 🐛 Intentional Bug (for demo purposes) ────────────────────────────


@app.get("/todos/{todo_id}/priority")
async def get_priority_buggy(todo_id: int):
    """
    BUG: This endpoint crashes when the todo doesn't exist.
    The query returns None, but the code accesses row["priority"] without checking.
    This demonstrates how the wrapper captures the full error context.
    """
    async with await get_db() as db:
        cursor = await db.execute("SELECT * FROM todos WHERE id = ?", (todo_id,))
        row = await cursor.fetchone()

    # BUG: row could be None here!
    return {"todo_id": todo_id, "priority": dict(row)["priority"]}


# ─── Wrapper Control Endpoints ─────────────────────────────────────────


@app.post("/_stateful/finish-recording")
async def finish_recording():
    """Finish the current recording and return it."""
    recording = recorder.finish()
    return {"recording_id": recording.id, "interactions": len(recording.interactions)}


@app.get("/_stateful/recording")
async def get_recording():
    """Get the current recording."""
    return recorder.recording


@app.post("/_stateful/snapshot-db")
async def snapshot_db():
    """Take a snapshot of the current database state."""
    async with await get_db() as db:
        cursor = await db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = await cursor.fetchall()
        snapshot = {}
        for table in tables:
            cursor = await db.execute(f"SELECT * FROM {table['name']}")
            rows = await cursor.fetchall()
            snapshot[table["name"]] = [dict(r) for r in rows]
    recorder.set_db_snapshot(snapshot)
    return {"tables": list(snapshot.keys()), "rows": {k: len(v) for k, v in snapshot.items()}}


@app.post("/_stateful/tag/{tag}")
async def add_tag(tag: str):
    """Add a tag to the current recording."""
    recorder.add_tag(tag)
    return {"tags": recorder.recording.tags}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
