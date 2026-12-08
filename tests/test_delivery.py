import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from websockets.exceptions import ConnectionClosed
from websockets.frames import Close

from ap_maestro import Scheduler
from ap_maestro import worker


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        token_patch = patch.dict(
            "os.environ",
            {"AP_MAESTRO_API_TOKEN": "test-only-token"},
        )
        token_patch.start()
        self.addCleanup(token_patch.stop)

    async def test_result_reports_success_failure_and_closes_socket(self):
        node = Scheduler(role="scheduler")
        healthy = AsyncMock()
        failed = AsyncMock()
        failed.send_json.side_effect = OSError("connection lost")
        node.connections.update((healthy, failed))
        node.workers.update({"healthy": healthy, "failed": failed})
        node.handle_worker_disconnected = AsyncMock()
        node.handle_delivery_failed = AsyncMock()
        message = {"event": "collect"}

        result = await node.broadcast(
            message, message_id="message-1"
        )

        self.assertEqual(result.message_id, "message-1")
        self.assertEqual(result.sent_to, ["healthy"])
        self.assertEqual(
            result.failed_for, {"failed": "connection lost"}
        )
        healthy.send_json.assert_awaited_once_with(message)
        failed.close.assert_awaited_once_with(
            code=1011, reason="Delivery failed"
        )
        self.assertEqual(node.workers, {"healthy": healthy})
        node.handle_worker_disconnected.assert_awaited_once_with(
            "failed", "connection lost"
        )
        node.handle_delivery_failed.assert_awaited_once_with(
            "failed", "message-1", "connection lost"
        )

    async def test_broadcast_without_workers_returns_empty_result(self):
        node = Scheduler(role="scheduler")
        result = await node.broadcast({"event": "collect"})
        self.assertTrue(result.message_id)
        self.assertEqual(result.sent_to, [])
        self.assertEqual(result.failed_for, {})

    async def test_duplicate_id_does_not_replace_existing_worker(self):
        node = Scheduler(role="scheduler")
        existing = AsyncMock()
        duplicate = AsyncMock()
        duplicate.receive_json.return_value = {
            "event": "worker.ready",
            "worker": "worker-1",
        }
        node.connections.add(existing)
        node.workers["worker-1"] = existing
        node.handle_worker_disconnected = AsyncMock()

        with self.assertLogs("ap_maestro", level="WARNING"):
            await node.signals(duplicate)

        duplicate.close.assert_awaited_once_with(
            code=1008, reason="Worker ID already connected"
        )
        self.assertIs(node.workers["worker-1"], existing)
        self.assertEqual(node.connections, {existing})
        node.handle_worker_disconnected.assert_not_awaited()

    async def test_invalid_registration_is_not_counted_as_worker(self):
        node = Scheduler(role="scheduler")
        websocket = AsyncMock()
        websocket.receive_json.return_value = {
            "event": "worker.ready"
        }

        with self.assertLogs("ap_maestro", level="WARNING"):
            await node.signals(websocket)

        websocket.close.assert_awaited_once_with(
            code=1008, reason="Invalid worker registration"
        )
        self.assertEqual(node.workers, {})
        self.assertEqual(node.connections, set())

    async def test_registration_timeout_closes_connection(self):
        node = Scheduler(role="scheduler", send_timeout=0.01)
        websocket = AsyncMock()

        async def stall():
            await asyncio.Event().wait()

        websocket.receive_json.side_effect = stall

        with self.assertLogs("ap_maestro", level="WARNING"):
            await asyncio.wait_for(node.signals(websocket), timeout=1)

        websocket.close.assert_awaited_once_with(
            code=1008, reason="Registration timed out"
        )
        self.assertEqual(node.workers, {})

    async def test_hook_errors_do_not_hide_delivery_result(self):
        node = Scheduler(role="scheduler")
        websocket = AsyncMock()
        websocket.send_json.side_effect = OSError("lost")
        node.connections.add(websocket)
        node.workers["worker-1"] = websocket
        node.handle_worker_disconnected = AsyncMock(
            side_effect=RuntimeError("disconnect hook failed")
        )
        node.handle_delivery_failed = AsyncMock(
            side_effect=RuntimeError("delivery hook failed")
        )

        with self.assertLogs("ap_maestro", level="ERROR"):
            result = await node.broadcast({"event": "collect"})

        self.assertEqual(result.failed_for, {"worker-1": "lost"})
        self.assertEqual(node.workers, {})
        websocket.close.assert_awaited_once()

    async def test_socket_close_timeout_is_bounded(self):
        node = Scheduler(role="scheduler", send_timeout=0.01)
        websocket = AsyncMock()
        websocket.send_json.side_effect = OSError("lost")

        async def stall(**kwargs):
            await asyncio.Event().wait()

        websocket.close.side_effect = stall
        node.connections.add(websocket)
        node.workers["worker-1"] = websocket

        with self.assertLogs("ap_maestro", level="WARNING"):
            result = await asyncio.wait_for(
                node.broadcast({"event": "collect"}), timeout=1
            )

        self.assertEqual(result.failed_for, {"worker-1": "lost"})
        self.assertEqual(node.connections, set())

    async def test_explicit_worker_id_is_sent_when_registering(self):
        websocket = MagicMock()
        websocket.send = AsyncMock()
        websocket.__aiter__.return_value = []
        connector = MagicMock()
        connector.__aiter__.return_value = [websocket]

        with patch.object(worker, "connect", return_value=connector):
            await worker.main(
                "ws://scheduler/signals", worker_id="reports-1"
            )

        self.assertEqual(
            json.loads(websocket.send.await_args.args[0]),
            {
                "event": "worker.ready", "worker": "reports-1",
                "capabilities": ["dispatch.v1", "dispatch.v2"],
            },
        )

    async def test_registration_rejection_is_fatal(self):
        websocket = MagicMock()
        websocket.send = AsyncMock(
            side_effect=ConnectionClosed(
                Close(1008, "Worker ID already connected"), None
            )
        )
        connector = MagicMock()
        connector.__aiter__.return_value = [websocket]

        with patch.object(worker, "connect", return_value=connector):
            with self.assertRaisesRegex(
                RuntimeError, "Worker registration rejected"
            ):
                await worker.main(
                    "ws://scheduler/signals", worker_id="reports-1"
                )
