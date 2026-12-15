"""Small Postgres helpers. Source reads use the least-privilege agent_app role."""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row


@contextmanager
def connect_source() -> Iterator[psycopg.Connection]:
    dsn = os.getenv("SOURCE_DATABASE_URL")
    if not dsn:
        raise RuntimeError("SOURCE_DATABASE_URL is not configured")
    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=5) as conn:
        yield conn


@contextmanager
def connect_state() -> Iterator[psycopg.Connection]:
    dsn = os.getenv("STATE_DATABASE_URL")
    if not dsn:
        raise RuntimeError("STATE_DATABASE_URL is not configured")
    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=5) as conn:
        yield conn


def initialize_state() -> None:
    with connect_state() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS agent_threads (
                user_sub text NOT NULL,
                thread_id text NOT NULL,
                messages jsonb NOT NULL DEFAULT '[]'::jsonb,
                checkpoint_id text NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (user_sub, thread_id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS agent_approvals (
                user_sub text NOT NULL,
                thread_id text NOT NULL,
                request jsonb NOT NULL,
                state text NOT NULL CHECK (state IN ('pending', 'approved', 'rejected')),
                result jsonb,
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (user_sub, thread_id)
            )
        """)


def rows_as_dicts(cursor) -> list[dict]:
    return [dict(row) for row in cursor.fetchall()]
