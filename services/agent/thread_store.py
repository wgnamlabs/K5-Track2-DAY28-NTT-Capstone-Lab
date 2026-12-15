"""Persistent, serialized conversation and approval updates in Postgres."""

from contextlib import asynccontextmanager
import json
import os
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


class Thread:
    def __init__(self, connection, subject, thread_id):
        self.connection = connection
        self.key = (subject, thread_id)

    async def load(self):
        cursor = await self.connection.execute(
            "SELECT messages, checkpoint_id FROM agent_threads WHERE user_sub=%s AND thread_id=%s", self.key,
        )
        return await cursor.fetchone()

    async def save(self, messages):
        checkpoint_id = str(uuid4())
        await self.connection.execute(
            """
            INSERT INTO agent_threads (user_sub, thread_id, messages, checkpoint_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (user_sub, thread_id) DO UPDATE SET
              messages=EXCLUDED.messages, checkpoint_id=EXCLUDED.checkpoint_id, updated_at=now()
            """,
            (*self.key, Jsonb(messages), checkpoint_id),
        )

    async def approval(self):
        cursor = await self.connection.execute(
            "SELECT request, state, result FROM agent_approvals WHERE user_sub=%s AND thread_id=%s", self.key,
        )
        return await cursor.fetchone()

    async def save_approval(self, request, state, result=None):
        await self.connection.execute(
            """
            INSERT INTO agent_approvals (user_sub, thread_id, request, state, result)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (user_sub, thread_id) DO UPDATE SET request=EXCLUDED.request,
              state=EXCLUDED.state, result=EXCLUDED.result, updated_at=now()
            """,
            (*self.key, Jsonb(request), state, Jsonb(result) if result is not None else None),
        )


@asynccontextmanager
async def open_thread(subject, thread_id):
    async with await psycopg.AsyncConnection.connect(
        os.environ["STATE_DATABASE_URL"], row_factory=dict_row, connect_timeout=5,
    ) as connection:
        await connection.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (json.dumps((subject, thread_id)),),
        )
        yield Thread(connection, subject, thread_id)
