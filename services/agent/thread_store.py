"""Postgres-backed per-user conversation checkpoints with a local in-memory mode."""

from __future__ import annotations

import os
import uuid

from psycopg.types.json import Jsonb

from database import connect_state, initialize_state

_memory_threads: dict[tuple[str, str], dict] = {}
_memory_approvals: dict[tuple[str, str], dict] = {}


def initialize() -> None:
    if os.getenv("STATE_DATABASE_URL"):
        initialize_state()


def get_thread(user_sub: str, thread_id: str) -> dict | None:
    if not os.getenv("STATE_DATABASE_URL"):
        row = _memory_threads.get((user_sub, thread_id))
        return dict(row) if row else None
    with connect_state() as conn:
        row = conn.execute("SELECT messages, checkpoint_id FROM agent_threads "
                           "WHERE user_sub=%s AND thread_id=%s", (user_sub, thread_id)).fetchone()
    return dict(row) if row else None


def save_thread(user_sub: str, thread_id: str, messages: list[dict]) -> str:
    checkpoint_id = str(uuid.uuid4())
    if not os.getenv("STATE_DATABASE_URL"):
        _memory_threads[(user_sub, thread_id)] = {
            "messages": messages, "checkpoint_id": checkpoint_id,
        }
        return checkpoint_id
    with connect_state() as conn:
        conn.execute("""
            INSERT INTO agent_threads (user_sub, thread_id, messages, checkpoint_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (user_sub, thread_id) DO UPDATE SET
              messages=EXCLUDED.messages, checkpoint_id=EXCLUDED.checkpoint_id, updated_at=now()
        """, (user_sub, thread_id, Jsonb(messages), checkpoint_id))
    return checkpoint_id


def get_approval(user_sub: str, thread_id: str) -> dict | None:
    if not os.getenv("STATE_DATABASE_URL"):
        row = _memory_approvals.get((user_sub, thread_id))
        return dict(row) if row else None
    with connect_state() as conn:
        row = conn.execute("SELECT request, state, result FROM agent_approvals "
                           "WHERE user_sub=%s AND thread_id=%s", (user_sub, thread_id)).fetchone()
    return dict(row) if row else None


def save_approval(user_sub: str, thread_id: str, request: dict, state: str,
                  result: dict | None = None) -> None:
    if not os.getenv("STATE_DATABASE_URL"):
        _memory_approvals[(user_sub, thread_id)] = {"request": request, "state": state, "result": result}
        return
    with connect_state() as conn:
        conn.execute("""
            INSERT INTO agent_approvals (user_sub, thread_id, request, state, result)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (user_sub, thread_id) DO UPDATE SET request=EXCLUDED.request,
              state=EXCLUDED.state, result=EXCLUDED.result, updated_at=now()
        """, (user_sub, thread_id, Jsonb(request), state, Jsonb(result) if result is not None else None))
