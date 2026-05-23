"""
IO Interceptor — intercepts IO operations to capture all side effects.

Supports:
- SQLite3 database queries (sync) — via proxy wrapper classes
- aiosqlite database queries (async) — via proxy wrapper classes
- asyncpg queries (async) — via proxy wrapper classes
- HTTP outbound calls via httpx.AsyncClient — captured and replayable
- File read/write operations
- Environment variable access

All captured IO is associated with the current request via the middleware's
interaction context (using contextvars for threadpool safety).
"""

from __future__ import annotations

import builtins
import json
import os
import sqlite3
import time
from typing import Any

from .models import IOInteraction, IOType

# Track whether we've installed interceptors
_patched: dict[str, bool] = {
    "sqlite3": False,
    "aiosqlite": False,
    "asyncpg": False,
    "httpx": False,
    "fileio": False,
    "environ": False,
}
_originals: dict[str, Any] = {}


# ---------------------------------------------------------------------------
# Pending IO retrieval (used by middleware)
# ---------------------------------------------------------------------------


def get_pending_io(interaction_id: str) -> list[IOInteraction]:
    """Called by middleware to collect IO that happened during a request."""
    from .middleware import _interaction_context

    return _interaction_context.pop(interaction_id, [])


# ═══════════════════════════════════════════════════════════════════════════
# SQLite3 Sync Proxy Classes
# ═══════════════════════════════════════════════════════════════════════════


class CursorProxy:
    """Wraps a sqlite3.Cursor and records all execute calls."""

    def __init__(self, cursor: sqlite3.Cursor, db_path: str) -> None:
        self._cursor = cursor
        self._db_path = db_path

    def execute(self, sql: str, parameters: Any = None) -> CursorProxy:
        start = time.monotonic()
        try:
            if parameters is not None:
                self._cursor.execute(sql, parameters)
            else:
                self._cursor.execute(sql)

            output = None
            if self._cursor.description:
                output = _safe_serialize(self._cursor.fetchall())

            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "sqlite3"},
                output_data=output,
                metadata={"rows_affected": self._cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "sqlite3"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise
        return self

    def executemany(self, sql: str, seq_of_parameters: Any) -> CursorProxy:
        start = time.monotonic()
        try:
            self._cursor.executemany(sql, seq_of_parameters)
            count = len(seq_of_parameters) if hasattr(seq_of_parameters, "__len__") else "unknown"
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql) + "_many",
                self._db_path,
                input_data={"sql": sql, "params_count": count, "driver": "sqlite3"},
                output_data=None,
                metadata={"rows_affected": self._cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql) + "_many",
                self._db_path,
                input_data={"sql": sql, "driver": "sqlite3"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise
        return self

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()

    def fetchmany(self, size=None):
        return self._cursor.fetchmany(size) if size else self._cursor.fetchmany()

    def close(self):
        self._cursor.close()

    def __iter__(self):
        return iter(self._cursor)

    @property
    def description(self):
        return self._cursor.description

    @property
    def rowcount(self):
        return self._cursor.rowcount

    @property
    def lastrowid(self):
        return self._cursor.lastrowid

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class ConnectionProxy:
    """Wraps a sqlite3.Connection so that cursor() returns a CursorProxy."""

    def __init__(self, conn: sqlite3.Connection, db_path: str) -> None:
        self._conn = conn
        self._db_path = db_path

    def cursor(self) -> CursorProxy:
        return CursorProxy(self._conn.cursor(), self._db_path)

    def execute(self, sql: str, parameters: Any = None) -> CursorProxy:
        start = time.monotonic()
        try:
            real_cursor = self._conn.execute(sql, parameters) if parameters is not None else self._conn.execute(sql)
            output = None
            if real_cursor.description:
                output = _safe_serialize(real_cursor.fetchall())
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "sqlite3"},
                output_data=output,
                metadata={"rows_affected": real_cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return CursorProxy(real_cursor, self._db_path)
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "sqlite3"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()

    def close(self):
        self._conn.close()

    @property
    def row_factory(self):
        return self._conn.row_factory

    @row_factory.setter
    def row_factory(self, v):
        self._conn.row_factory = v

    @property
    def total_changes(self):
        return self._conn.total_changes

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self._conn.close()

    def __getattr__(self, name):
        return getattr(self._conn, name)


# ═══════════════════════════════════════════════════════════════════════════
# aiosqlite Async Proxy Classes
# ═══════════════════════════════════════════════════════════════════════════


class AsyncCursorProxy:
    """Wraps an aiosqlite cursor and records all execute calls."""

    def __init__(self, cursor: Any, db_path: str) -> None:
        self._cursor = cursor
        self._db_path = db_path

    async def execute(self, sql: str, parameters: Any = None) -> AsyncCursorProxy:
        start = time.monotonic()
        try:
            if parameters is not None:
                await self._cursor.execute(sql, parameters)
            else:
                await self._cursor.execute(sql)
            output = None
            if self._cursor.description:
                rows = await self._cursor.fetchall()
                output = _safe_serialize(rows)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "aiosqlite"},
                output_data=output,
                metadata={"rows_affected": self._cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "aiosqlite"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise
        return self

    async def executemany(self, sql: str, seq_of_parameters: Any) -> AsyncCursorProxy:
        start = time.monotonic()
        try:
            await self._cursor.executemany(sql, seq_of_parameters)
            count = len(seq_of_parameters) if hasattr(seq_of_parameters, "__len__") else "unknown"
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql) + "_many",
                self._db_path,
                input_data={"sql": sql, "params_count": count, "driver": "aiosqlite"},
                output_data=None,
                metadata={"rows_affected": self._cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql) + "_many",
                self._db_path,
                input_data={"sql": sql, "driver": "aiosqlite"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise
        return self

    async def fetchone(self):
        return await self._cursor.fetchone()

    async def fetchall(self):
        return await self._cursor.fetchall()

    async def fetchmany(self, size=None):
        return await self._cursor.fetchmany(size) if size else await self._cursor.fetchmany()

    async def close(self):
        await self._cursor.close()

    @property
    def description(self):
        return self._cursor.description

    @property
    def rowcount(self):
        return self._cursor.rowcount

    @property
    def lastrowid(self):
        return self._cursor.lastrowid

    def __aiter__(self):
        return self._cursor.__aiter__()

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class AsyncConnectionProxy:
    """Wraps an aiosqlite connection so cursor() returns an AsyncCursorProxy."""

    def __init__(self, conn: Any, db_path: str) -> None:
        self._conn = conn
        self._db_path = db_path

    def cursor(self) -> AsyncCursorProxy:
        return AsyncCursorProxy(self._conn.cursor(), self._db_path)

    async def execute(self, sql: str, parameters: Any = None) -> AsyncCursorProxy:
        start = time.monotonic()
        try:
            real_cursor = (
                await self._conn.execute(sql, parameters) if parameters is not None else await self._conn.execute(sql)
            )
            output = None
            if real_cursor.description:
                rows = await real_cursor.fetchall()
                output = _safe_serialize(rows)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "aiosqlite"},
                output_data=output,
                metadata={"rows_affected": real_cursor.rowcount},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return AsyncCursorProxy(real_cursor, self._db_path)
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(sql),
                self._db_path,
                input_data={"sql": sql, "params": _safe_serialize(parameters), "driver": "aiosqlite"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    async def commit(self):
        await self._conn.commit()

    async def rollback(self):
        await self._conn.rollback()

    async def close(self):
        await self._conn.close()

    @property
    def row_factory(self):
        return self._conn.row_factory

    @row_factory.setter
    def row_factory(self, v):
        self._conn.row_factory = v

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        await self._conn.close()

    def __getattr__(self, name):
        return getattr(self._conn, name)


# ═══════════════════════════════════════════════════════════════════════════
# asyncpg Proxy Classes
# ═══════════════════════════════════════════════════════════════════════════


class AsyncPGConnectionProxy:
    """Wraps an asyncpg.Connection and records all queries."""

    def __init__(self, conn: Any, dsn: str) -> None:
        self._conn = conn
        self._dsn = dsn

    async def execute(self, query: str, *args, **kwargs) -> str:
        start = time.monotonic()
        try:
            result = await self._conn.execute(query, *args, **kwargs)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=result,
                metadata={},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return result
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    async def fetch(self, query: str, *args, **kwargs) -> list[Any]:
        start = time.monotonic()
        try:
            rows = await self._conn.fetch(query, *args, **kwargs)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=_safe_serialize([dict(r) for r in rows]),
                metadata={"row_count": len(rows)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return rows
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    async def fetchrow(self, query: str, *args, **kwargs) -> Any:
        start = time.monotonic()
        try:
            row = await self._conn.fetchrow(query, *args, **kwargs)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=dict(row) if row else None,
                metadata={},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return row
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    async def fetchval(self, query: str, *args, **kwargs) -> Any:
        start = time.monotonic()
        try:
            val = await self._conn.fetchval(query, *args, **kwargs)
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=_safe_serialize(val),
                metadata={},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            return val
        except Exception as exc:
            _record_io(
                IOType.DATABASE,
                _extract_sql_operation(query),
                self._dsn,
                input_data={"sql": query, "args": _safe_serialize(args), "driver": "asyncpg"},
                output_data=None,
                metadata={"error": str(exc)},
                duration_ms=(time.monotonic() - start) * 1000,
            )
            raise

    async def close(self):
        await self._conn.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        await self._conn.close()

    def __getattr__(self, name):
        return getattr(self._conn, name)


# ═══════════════════════════════════════════════════════════════════════════
# Interceptor Installers
# ═══════════════════════════════════════════════════════════════════════════


def _install_sqlite3_interceptor() -> None:
    if _patched["sqlite3"]:
        return
    original_connect = sqlite3.connect
    _originals["sqlite3_connect"] = original_connect

    def patched_connect(*args, **kwargs):
        real_conn = original_connect(*args, **kwargs)
        db_path = str(args[0]) if args else ":memory:"
        return ConnectionProxy(real_conn, db_path)

    sqlite3.connect = patched_connect
    _patched["sqlite3"] = True


def _install_aiosqlite_interceptor() -> None:
    if _patched["aiosqlite"]:
        return
    try:
        import aiosqlite

        original_connect = aiosqlite.connect
        _originals["aiosqlite_connect"] = original_connect

        def patched_connect(*args, **kwargs):
            real_conn = original_connect(*args, **kwargs)
            db_path = str(args[0]) if args else ":memory:"
            return AsyncConnectionProxy(real_conn, db_path)

        aiosqlite.connect = patched_connect
        _patched["aiosqlite"] = True
    except ImportError:
        return


def _install_asyncpg_interceptor() -> None:
    if _patched["asyncpg"]:
        return
    try:
        import asyncpg

        original_connect = asyncpg.connect
        _originals["asyncpg_connect"] = original_connect

        async def patched_connect(dsn=None, **kwargs):
            real_conn = await original_connect(dsn, **kwargs)
            return AsyncPGConnectionProxy(real_conn, dsn or "postgresql")

        asyncpg.connect = patched_connect

        # Also patch asyncpg.create_pool if available
        if hasattr(asyncpg, "create_pool"):
            original_create_pool = asyncpg.create_pool
            _originals["asyncpg_create_pool"] = original_create_pool

            async def patched_create_pool(dsn=None, **kwargs):
                pool = await original_create_pool(dsn, **kwargs)

                # Wrap pool.acquire to return proxy connections
                original_acquire = pool.acquire

                class PoolProxy:
                    def __init__(self, real_pool):
                        self._pool = real_pool

                    def acquire(self):
                        return _AcquireContext(self._pool)

                    async def close(self):
                        await self._pool.close()

                    def __getattr__(self, name):
                        return getattr(self._pool, name)

                class _AcquireContext:
                    def __init__(self, pool):
                        self._pool = pool

                    async def __aenter__(self):
                        conn = await self._pool.acquire()
                        return AsyncPGConnectionProxy(conn, dsn or "postgresql")

                    async def __aexit__(self, *a):
                        pass

                return PoolProxy(pool)

            asyncpg.create_pool = patched_create_pool

        _patched["asyncpg"] = True
    except ImportError:
        return


def _install_httpx_interceptor() -> None:
    """Patch httpx.AsyncClient.send to capture outbound HTTP calls."""
    if _patched["httpx"]:
        return
    try:
        import httpx

        original_send = httpx.AsyncClient.send
        _originals["httpx_async_send"] = original_send

        async def patched_send(self_client, request: httpx.Request, **kwargs) -> httpx.Response:
            start = time.monotonic()
            try:
                response = await original_send(self_client, request, **kwargs)
                body = None
                try:
                    body = response.json()
                except Exception:
                    try:
                        body = response.text
                    except Exception:
                        body = f"<binary {len(response.content)} bytes>"

                _record_io(
                    IOType.HTTP_OUTBOUND,
                    operation=str(request.method),
                    target=str(request.url),
                    input_data={
                        "method": str(request.method),
                        "url": str(request.url),
                        "headers": dict(request.headers),
                        "body": _safe_serialize_json(request.content) if request.content else None,
                    },
                    output_data={
                        "status_code": response.status_code,
                        "headers": dict(response.headers),
                        "body": body,
                    },
                    metadata={"http_version": response.http_version},
                    duration_ms=(time.monotonic() - start) * 1000,
                )
                return response
            except Exception as exc:
                _record_io(
                    IOType.HTTP_OUTBOUND,
                    operation=str(request.method),
                    target=str(request.url),
                    input_data={"method": str(request.method), "url": str(request.url)},
                    output_data=None,
                    metadata={"error": str(exc)},
                    duration_ms=(time.monotonic() - start) * 1000,
                )
                raise

        httpx.AsyncClient.send = patched_send
        _patched["httpx"] = True
    except ImportError:
        return


def _install_file_interceptor() -> None:
    if _patched["fileio"]:
        return
    _originals["open"] = builtins.open

    def patched_open(file, mode="r", *args, **kwargs):
        start = time.monotonic()
        f = _originals["open"](file, mode, *args, **kwargs)
        if isinstance(file, (str, os.PathLike)):
            path_str = str(file)
            if "r" in mode:
                _record_io(
                    IOType.FILE_READ,
                    "read",
                    path_str,
                    input_data={"mode": mode},
                    duration_ms=(time.monotonic() - start) * 1000,
                )
            elif "w" in mode or "a" in mode:
                _record_io(
                    IOType.FILE_WRITE,
                    "write" if "w" in mode else "append",
                    path_str,
                    input_data={"mode": mode},
                    duration_ms=(time.monotonic() - start) * 1000,
                )
        return f

    builtins.open = patched_open
    _patched["fileio"] = True


# ═══════════════════════════════════════════════════════════════════════════
# Public API
# ═══════════════════════════════════════════════════════════════════════════


def install_interceptors(
    intercept_sqlite: bool = True,
    intercept_aiosqlite: bool = True,
    intercept_asyncpg: bool = True,
    intercept_http: bool = True,
    intercept_files: bool = False,
    intercept_environ: bool = False,
) -> dict[str, bool]:
    """
    Install all IO interceptors. Returns which interceptors are active.

    Usage:
        install_interceptors(intercept_sqlite=True, intercept_http=True)
    """
    if intercept_sqlite:
        _install_sqlite3_interceptor()
    if intercept_aiosqlite:
        _install_aiosqlite_interceptor()
    if intercept_asyncpg:
        _install_asyncpg_interceptor()
    if intercept_http:
        _install_httpx_interceptor()
    if intercept_files:
        _install_file_interceptor()
    return dict(_patched)


def uninstall_interceptors() -> None:
    """Remove all interceptors, restoring original behavior."""
    if _patched["sqlite3"] and "sqlite3_connect" in _originals:
        sqlite3.connect = _originals["sqlite3_connect"]
    if _patched["aiosqlite"] and "aiosqlite_connect" in _originals:
        try:
            import aiosqlite

            aiosqlite.connect = _originals["aiosqlite_connect"]
        except ImportError:
            pass
    if _patched["asyncpg"] and "asyncpg_connect" in _originals:
        try:
            import asyncpg

            asyncpg.connect = _originals["asyncpg_connect"]
            if "asyncpg_create_pool" in _originals:
                asyncpg.create_pool = _originals["asyncpg_create_pool"]
        except ImportError:
            pass
    if _patched["httpx"] and "httpx_async_send" in _originals:
        try:
            import httpx

            httpx.AsyncClient.send = _originals["httpx_async_send"]
        except ImportError:
            pass
    if _patched["fileio"] and "open" in _originals:
        builtins.open = _originals["open"]
    for key in _patched:
        _patched[key] = False


# ═══════════════════════════════════════════════════════════════════════════
# Internal helpers
# ═══════════════════════════════════════════════════════════════════════════


def _record_io(
    io_type: IOType,
    operation: str,
    target: str,
    input_data: Any = None,
    output_data: Any = None,
    metadata: dict[str, Any] | None = None,
    duration_ms: float | None = None,
) -> None:
    from .middleware import add_io_to_current

    io = IOInteraction(
        io_type=io_type,
        operation=operation,
        target=target,
        input_data=input_data,
        output_data=output_data,
        metadata=metadata or {},
        duration_ms=round(duration_ms, 2) if duration_ms else None,
    )
    add_io_to_current(io)


def _extract_sql_operation(sql: str) -> str:
    if not sql:
        return "unknown"
    first_word = sql.strip().split()[0].upper() if sql.strip() else "unknown"
    return first_word


def _safe_serialize(obj: Any) -> Any:
    if obj is None:
        return None
    try:
        json.dumps(obj)
        return obj
    except (TypeError, ValueError):
        return str(obj)


def _safe_serialize_json(raw: bytes) -> Any:
    """Try to parse bytes as JSON, fall back to string."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return raw.decode("utf-8", errors="replace")
