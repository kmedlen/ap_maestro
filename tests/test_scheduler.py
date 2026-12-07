import asyncio
from pathlib import Path
import sqlite3
import tempfile
import unittest

from apscheduler.events import (
    EVENT_JOB_ERROR,
    EVENT_JOB_EXECUTED,
    EVENT_JOB_SUBMITTED,
)

from ap_maestro import Scheduler


class SchedulerBackendTests(unittest.IsolatedAsyncioTestCase):
    async def test_jobs_persist_without_changing_legacy_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "scheduler.db"

            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE schedules "
                    "(id TEXT PRIMARY KEY, next_fire_time TEXT)"
                )
                connection.execute(
                    "INSERT INTO schedules VALUES (?, ?)",
                    ("heartbeat", "legacy-next-run"),
                )

            for attempt in range(2):
                node = Scheduler(
                    role="scheduler",
                    datastore_url="sqlite:///" + str(database),
                    api_token="test-only-token",
                )
                async with node.start():
                    if attempt:
                        self.assertIsNotNone(
                            node.scheduler.get_job("persisted")
                        )

                    node.scheduler.add_job(
                        asyncio.sleep,
                        "interval",
                        seconds=3600,
                        args=[0],
                        id="persisted",
                        replace_existing=True,
                    )
                    self.assertEqual(
                        len(node.scheduler.get_jobs()), 1
                    )

                self.assertFalse(node.scheduler.running)

            with sqlite3.connect(database) as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT * FROM schedules"
                    ).fetchall(),
                    [("heartbeat", "legacy-next-run")],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM apscheduler_jobs"
                    ).fetchone()[0],
                    1,
                )

    async def test_native_coroutine_job_executes(self):
        completed = asyncio.Event()
        node = Scheduler(
            role="scheduler",
            datastore_url="sqlite:///:memory:",
            api_token="test-only-token",
        )

        async with node.start():
            node.scheduler.add_listener(
                lambda event: completed.set(),
                EVENT_JOB_EXECUTED,
            )
            node.scheduler.add_job(
                asyncio.sleep,
                "date",
                args=[0],
                id="once",
            )
            await asyncio.wait_for(completed.wait(), timeout=5)
            self.assertIsNone(node.scheduler.get_job("once"))

        self.assertFalse(node.scheduler.running)

    async def test_shutdown_cancels_inflight_coroutine_job(self):
        submitted = asyncio.Event()
        cancelled = asyncio.Event()
        node = Scheduler(
            role="scheduler",
            datastore_url="sqlite:///:memory:",
            api_token="test-only-token",
        )

        def job_error(event):
            if isinstance(event.exception, asyncio.CancelledError):
                cancelled.set()

        with self.assertLogs(
            "apscheduler.executors.default", level="ERROR"
        ):
            async with node.start():
                node.scheduler.add_listener(
                    lambda event: submitted.set(),
                    EVENT_JOB_SUBMITTED,
                )
                node.scheduler.add_listener(
                    job_error, EVENT_JOB_ERROR
                )
                node.scheduler.add_job(
                    asyncio.sleep,
                    "date",
                    args=[3600],
                    id="long-running",
                )
                await asyncio.wait_for(
                    submitted.wait(), timeout=5
                )

            await asyncio.wait_for(
                cancelled.wait(), timeout=5
            )

        self.assertFalse(node.scheduler.running)
