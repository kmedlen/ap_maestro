"""Real PostgreSQL checks; run through verify_distribution.py --postgres."""

import asyncio
from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError

from ap_maestro import Scheduler
from ap_maestro.executions import ExecutionStore


class PostgreSQLStorageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        base = os.environ.get("AP_MAESTRO_TEST_POSTGRES_URL")
        if not base:
            raise RuntimeError("Run through tests/verify_distribution.py --postgres")
        self.admin = create_engine(base)
        self.addCleanup(self.admin.dispose)
        schema = "maestro_test_" + uuid4().hex
        with self.admin.begin() as connection:
            connection.exec_driver_sql("CREATE SCHEMA " + schema)
        def drop_schema():
            with self.admin.begin() as connection:
                connection.exec_driver_sql("DROP SCHEMA " + schema + " CASCADE")
        self.addCleanup(drop_schema)
        self.url = make_url(base).update_query_dict({"options": "-csearch_path=" + schema}).render_as_string(hide_password=False)
        self.engine = create_engine(self.url)
        self.addCleanup(self.engine.dispose)
        self.now = datetime.now(timezone.utc)
        clock = patch("ap_maestro.executions.datetime", wraps=datetime)
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.clock.now.return_value = self.now
        self.store = ExecutionStore(self.engine)
        self.store.initialize()

    def create(self, message_id="request", **kwargs):
        return self.store.create(message_id, '{"event":"collect"}', [("worker", "session", True)], **kwargs)

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)
        self.clock.now.return_value = self.now

    async def test_custom_scheduled_job_survives_restart(self):
        for restart in (False, True):
            node = Scheduler(role="scheduler", datastore_url=self.url, api_token="postgres-test-only-token")
            async with node.start():
                if restart:
                    self.assertIsNotNone(node.scheduler.get_job("persisted"))
                else:
                    node.scheduler.add_job(asyncio.sleep, "interval", seconds=3600, args=[0], id="persisted")
        with self.engine.connect() as connection:
            self.assertEqual(connection.exec_driver_sql("SELECT COUNT(*) FROM apscheduler_jobs").scalar_one(), 1)

    async def test_dispatch_acknowledgement_and_transaction_rollback(self):
        self.create()
        self.store.acknowledge("request", "worker", "session", "completed", result={"saved": True})
        before = self.store.read("request")
        self.assertEqual(before["executions"][0]["result"], {"saved": True})
        with self.assertRaises(ValueError):
            self.create()
        self.assertEqual(self.store.read("request"), before)
        with self.assertRaises(IntegrityError):
            self.store.create("invalid", "{}", [("same", "one", True), ("same", "two", True)])
        self.assertIsNone(self.store.read("invalid"))
        self.create("after-rollback")
        self.assertIsNotNone(self.store.read("after-rollback"))

    async def test_retry_budget_fresh_deadline_and_stale_acknowledgement(self):
        policy = dict(max_attempts=2, retry_delay=1, idempotent=True, retry_unknown=False)
        first = self.create(retry_policy=policy, execution_timeout=5)["worker"]
        self.store.acknowledge("request", "worker", "session", "failed", error="temporary", attempt_id=first)
        self.advance(2)
        self.assertEqual(len(self.store.due_retries()), 1)
        second = self.store.claim_retry("request", "worker", 1, "session")
        self.assertIsNotNone(second)
        self.assertNotEqual(second["attempt_id"], first)
        self.store.acknowledge("request", "worker", "session", "completed", attempt_id=first)
        row = self.store.read("request")["executions"][0]
        self.assertEqual(row["status"], "pending")
        self.assertEqual(datetime.fromisoformat(row["deadline_at"]), self.now + timedelta(seconds=5))
        self.store.acknowledge("request", "worker", "session", "failed", error="permanent", attempt_id=second["attempt_id"])
        row = self.store.read("request")["executions"][0]
        self.assertEqual(row["retry_state"], "exhausted")
        self.assertEqual([attempt["status"] for attempt in row["attempt_history"]], ["failed", "failed"])
        self.assertEqual(self.store.due_retries(), [])

    async def test_startup_expires_deadline_and_accepts_valid_late_result(self):
        attempt = self.create(execution_timeout=1)["worker"]
        deadline = self.store.read("request")["executions"][0]["deadline_at"]
        self.advance(2)
        node = Scheduler(role="scheduler", datastore_url=self.url, api_token="postgres-test-only-token")
        async with node.start():
            record = await node.get_dispatch("request")
            row = record["executions"][0]
            self.assertEqual(row["status"], "unknown")
            self.assertEqual(row["error"], "Execution deadline exceeded")
            self.assertEqual(row["deadline_at"], deadline)
            self.assertIsNotNone(row["timed_out_at"])
            self.store.acknowledge("request", "worker", "session", "completed", attempt_id=attempt)
            completed = await node.get_dispatch("request")
            self.assertEqual(completed["executions"][0]["status"], "completed")
            self.assertEqual(completed["executions"][0]["timed_out_at"], row["timed_out_at"])

    async def test_retention_deletes_related_rows_and_preserves_active_work(self):
        attempt = self.create("old", execution_timeout=5)["worker"]
        self.store.acknowledge("old", "worker", "session", "completed", attempt_id=attempt)
        self.create("pending")
        policy = dict(max_attempts=2, retry_delay=1, idempotent=True, retry_unknown=True)
        scheduled = self.create("scheduled", retry_policy=policy)["worker"]
        self.store.acknowledge("scheduled", "worker", "session", "failed", error="temporary", attempt_id=scheduled)
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE preserved (value TEXT)")
            connection.exec_driver_sql("INSERT INTO preserved VALUES ('unchanged')")
        self.advance(8 * 86400)
        self.create("recent")
        self.store.acknowledge("recent", "worker", "session", "completed")
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertIsNone(self.store.read("old"))
        for message_id in ("pending", "scheduled", "recent"):
            self.assertIsNotNone(self.store.read(message_id))
        with self.engine.connect() as connection:
            for table in (self.store.executions, self.store.execution_attempts, self.store.retry_policies, self.store.deadline_policies):
                self.assertEqual(connection.execute(select(table).where(table.c.message_id == "old")).all(), [])
            self.assertEqual(connection.execute(select(self.store.attempt_deadlines)).all(), [])
            self.assertEqual(connection.exec_driver_sql("SELECT value FROM preserved").scalar_one(), "unchanged")

    async def test_retention_failure_rolls_back_child_deletions(self):
        attempt = self.create(execution_timeout=5)["worker"]
        self.store.acknowledge("request", "worker", "session", "completed", attempt_id=attempt)
        before = self.store.read("request")
        self.advance(8 * 86400)
        def fail_parent_delete(connection, cursor, statement, parameters, context, executemany):
            if statement.startswith("DELETE FROM ap_maestro_dispatches"):
                raise RuntimeError("cleanup failure")
        event.listen(self.engine, "before_cursor_execute", fail_parent_delete)
        try:
            with self.assertRaisesRegex(RuntimeError, "cleanup failure"):
                self.store.purge((self.now - timedelta(days=7)).isoformat())
        finally:
            event.remove(self.engine, "before_cursor_execute", fail_parent_delete)
        self.assertEqual(self.store.read("request"), before)

    async def test_connection_loss_rolls_back_uncommitted_request(self):
        with self.assertRaises(DBAPIError):
            with self.engine.begin() as connection:
                connection.execute(self.store.dispatches.insert().values(
                    message_id="lost", payload_json="{}", created_at=self.now.isoformat(),
                ))
                connection.exec_driver_sql("SELECT pg_terminate_backend(pg_backend_pid())")
        self.assertIsNone(self.store.read("lost"))
        self.create("recovered")
        self.assertIsNotNone(self.store.read("recovered"))
