import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi import HTTPException

import main as demo
from demo_worker import SnapshotWorker


class DemoTests(unittest.IsolatedAsyncioTestCase):
    async def test_manual_collection_requires_connected_workers(self):
        with patch.object(demo.node, "connections", set()):
            with self.assertRaises(HTTPException) as caught:
                await demo.collect_snapshots()

        self.assertEqual(caught.exception.status_code, 503)

    async def test_manual_collection_dispatches_its_identifier(self):
        with (
            patch.object(demo.node, "connections", {object(), object()}),
            patch.object(
                demo.node, "dispatch", new_callable=AsyncMock
            ) as dispatch,
            patch("builtins.print"),
        ):
            collection = await demo.collect_snapshots()

        self.assertEqual(collection.connected_workers, 2)
        dispatch.assert_awaited_once_with({
            "event": "snapshot.requested",
            **collection.model_dump(mode="json"),
        }, message_id=str(collection.collection_id))

    async def test_health_reports_readiness_and_worker_count(self):
        with patch.object(demo, "ready", False):
            with self.assertRaises(HTTPException) as caught:
                await demo.health()
        self.assertEqual(caught.exception.status_code, 503)

        with (
            patch.object(demo, "ready", True),
            patch.object(demo.node, "connections", {object()}),
        ):
            self.assertEqual(
                await demo.health(),
                {"status": "ready", "connected_workers": 1},
            )

    async def test_worker_saves_report_and_api_filters_results(self):
        collection_id = uuid4()
        requested_at = "2026-12-04T00:00:00+00:00"

        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.dict("os.environ", {"REPORTS_DIR": directory}),
                patch("demo_worker.socket.gethostname",
                      return_value="worker-a"),
            ):
                worker = SnapshotWorker()

            with patch("builtins.print"):
                result = await worker.handle_message({
                    "event": "snapshot.requested",
                    "collection_id": str(collection_id),
                    "requested_at": requested_at,
                })

            reports = list(Path(directory).glob("*.json"))
            self.assertEqual(len(reports), 1)
            self.assertEqual(result, {"report_path": str(reports[0])})
            self.assertEqual(
                list(Path(directory).glob("*.tmp")), []
            )

            report = json.loads(reports[0].read_text())
            validated = demo.Report.model_validate(report)
            self.assertEqual(validated.collection_id, collection_id)
            self.assertEqual(validated.worker_id, "worker-a")
            self.assertEqual(report["requested_at"], requested_at)

            other_id = uuid4()
            other_report = {
                **report,
                "collection_id": str(other_id),
            }
            Path(directory, f"{other_id}-worker-a.json").write_text(
                json.dumps(other_report)
            )
            Path(directory, "unfinished.tmp").write_text("{")

            with patch.object(demo, "REPORTS_DIR", Path(directory)):
                self.assertEqual(
                    demo.list_reports(collection_id), [report]
                )
                self.assertEqual(len(demo.list_reports()), 2)
                self.assertEqual(demo.list_reports(uuid4()), [])

    async def test_worker_ignores_other_events(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(
                "os.environ", {"REPORTS_DIR": directory}
            ):
                worker = SnapshotWorker()

            await worker.handle_message({"event": "unrelated"})
            self.assertEqual(list(Path(directory).iterdir()), [])

    async def test_repeated_snapshot_preserves_completed_report(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict("os.environ", {"REPORTS_DIR": directory}):
                worker = SnapshotWorker()
            message = {
                "event": "snapshot.requested", "collection_id": str(uuid4()),
                "requested_at": "2026-12-07T12:00:00+00:00",
            }
            with patch("builtins.print"):
                first = await worker.handle_message(message)
            path = Path(first["report_path"])
            contents = path.read_bytes()
            modified = path.stat().st_mtime_ns
            with patch("demo_worker.platform.python_version", side_effect=AssertionError("report regenerated")):
                repeated = await worker.handle_message(message)
            self.assertEqual(repeated, first)
            self.assertEqual(path.read_bytes(), contents)
            self.assertEqual(path.stat().st_mtime_ns, modified)
