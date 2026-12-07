import asyncio
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import WebSocketDisconnect
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError

from ap_maestro import Scheduler, worker
from ap_maestro.executions import ExecutionStore


class DispatchTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.url = "sqlite:///" + str(Path(self.directory.name) / "scheduler.db")
        self.engine = create_engine(self.url)
        self.addCleanup(self.engine.dispose)
        self.store = ExecutionStore(self.engine)
        self.store.initialize()
        self.node = Scheduler(
            role="scheduler", datastore_url=self.url,
            api_token="test-only-token",
        )
        self.node.scheduler = MagicMock(running=True)
        self.node._execution_store = self.store
        self.node.handle_worker_disconnected = AsyncMock()
        self.node.handle_delivery_failed = AsyncMock()

    def connect(self, worker_id="worker-1", supported=True):
        websocket = AsyncMock()
        self.node.workers[worker_id] = websocket
        self.node.connections.add(websocket)
        self.node._worker_sessions[worker_id] = "session-" + worker_id
        if supported:
            self.node._dispatch_workers.add(worker_id)
        return websocket

    def execution(self, message_id="request-1", index=0):
        return self.store.read(message_id)["executions"][index]

    async def test_request_and_all_targets_are_committed_before_send(self):
        first = self.connect("a")
        second = self.connect("b")
        payload = {"event": "collect", "nested": {"value": 1}}

        async def send(envelope):
            record = self.store.read("request-1")
            self.assertEqual(record["payload"], payload)
            self.assertEqual(len(record["executions"]), 2)
            self.assertTrue(all(
                row["status"] == "pending" for row in record["executions"]
            ))
            self.assertEqual(envelope, {
                "event": "ap_maestro.dispatch",
                "message_id": "request-1", "payload": payload,
            })

        first.send_json.side_effect = send
        second.send_json.side_effect = send
        result = await self.node.dispatch(payload, message_id="request-1")
        self.assertEqual(result.sent_to, ["a", "b"])
        self.assertEqual(result.failed_for, {})
        payload["nested"]["value"] = 2
        self.assertEqual(
            self.store.read("request-1")["payload"]["nested"]["value"], 1
        )

    async def test_persistence_failure_prevents_every_send(self):
        websocket = self.connect()
        with patch.object(self.store, "create", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                await self.node.dispatch({}, message_id="request-1")
        websocket.send_json.assert_not_awaited()
        self.assertIsNone(self.store.read("request-1"))

    async def test_duplicate_message_id_does_not_send_again(self):
        websocket = self.connect()
        await self.node.dispatch({"original": True}, message_id="request-1")
        with self.assertRaisesRegex(ValueError, "already exists"):
            await self.node.dispatch({"original": False}, message_id="request-1")
        websocket.send_json.assert_awaited_once()
        self.assertEqual(self.store.read("request-1")["payload"], {"original": True})

    async def test_failed_execution_batch_rolls_back_request(self):
        with self.assertRaises(IntegrityError):
            self.store.create("request-1", "{}", [
                ("same-worker", "one", True),
                ("same-worker", "two", True),
            ])
        self.assertIsNone(self.store.read("request-1"))

    async def test_empty_dispatch_is_recorded_without_targets(self):
        outcome = await self.node.dispatch({"event": "collect"})
        self.assertEqual(outcome.sent_to, [])
        self.assertEqual((await self.node.get_dispatch(outcome.message_id))["executions"], [])

    async def test_dispatch_and_read_require_running_scheduler(self):
        self.node.scheduler.running = False
        for method, argument in (
            (self.node.dispatch, {}), (self.node.get_dispatch, "request-1"),
        ):
            with self.assertRaisesRegex(RuntimeError, "running scheduler"):
                await method(argument)

    async def test_invalid_payload_and_empty_id_do_not_send(self):
        websocket = self.connect()
        for payload, message_id, error in (
            ({"value": object()}, "request-1", TypeError),
            ({"value": float("nan")}, "request-1", ValueError),
            ({}, "  ", ValueError),
        ):
            with self.subTest(message_id=message_id, error=error):
                with self.assertRaises(error):
                    await self.node.dispatch(payload, message_id=message_id)
        websocket.send_json.assert_not_awaited()

    async def test_legacy_worker_is_recorded_failed_but_remains_connected(self):
        legacy = self.connect("legacy", supported=False)
        modern = self.connect("modern")
        result = await self.node.dispatch({}, message_id="request-1")
        self.assertEqual(result.sent_to, ["modern"])
        self.assertEqual(result.failed_for, {
            "legacy": "Worker does not support durable dispatch",
        })
        legacy.send_json.assert_not_awaited()
        modern.send_json.assert_awaited_once()
        self.assertEqual(self.execution(index=0)["status"], "failed")
        self.assertEqual(self.execution(index=1)["status"], "pending")
        self.assertIn("legacy", self.node.workers)
        self.assertEqual(self.execution(index=0)["attempts"], 1)

    async def test_ordinary_broadcast_does_not_create_execution_records(self):
        websocket = self.connect(supported=False)
        message = {"event": "heartbeat"}
        await self.node.broadcast(message, message_id="broadcast-1")
        websocket.send_json.assert_awaited_once_with(message)
        self.assertIsNone(self.store.read("broadcast-1"))

    async def test_send_error_is_unknown_and_removes_connection(self):
        websocket = self.connect()
        websocket.send_json.side_effect = OSError("lost connection")
        result = await self.node.dispatch({}, message_id="request-1")
        self.assertEqual(result.failed_for, {"worker-1": "lost connection"})
        self.assertEqual(self.execution()["status"], "unknown")
        self.assertEqual(self.execution()["error"], "lost connection")
        self.assertNotIn("worker-1", self.node.workers)
        self.assertEqual(self.node._worker_sessions, {})
        websocket.close.assert_awaited_once_with(code=1011, reason="Delivery failed")

    async def test_cancelled_dispatch_remains_visible_as_unknown(self):
        websocket = self.connect()
        sending = asyncio.Event()

        async def stall(envelope):
            sending.set()
            await asyncio.Event().wait()

        websocket.send_json.side_effect = stall
        task = asyncio.create_task(self.node.dispatch({}, message_id="request-1"))
        await asyncio.wait_for(sending.wait(), timeout=1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.execution()["status"], "unknown")

    async def test_duplicate_and_wrong_owner_acknowledgements_do_not_overwrite(self):
        self.connect()
        await self.node.dispatch({}, message_id="request-1")
        for owner, session in (("other", "session-worker-1"), ("worker-1", "old-session")):
            self.store.acknowledge("request-1", owner, session, "completed")
            self.assertEqual(self.execution()["status"], "pending")
        self.store.acknowledge(
            "request-1", "worker-1", "session-worker-1", "completed",
            result={"report_path": "/reports/one.json"},
        )
        original = self.execution()
        self.store.acknowledge(
            "request-1", "worker-1", "session-worker-1", "failed", error="duplicate",
        )
        self.assertEqual(self.execution(), original)
        self.assertEqual(original["result"], {"report_path": "/reports/one.json"})
        self.store.acknowledge("missing", "worker-1", "session-worker-1", "completed")
        self.assertIsNone(self.store.read("missing"))

    async def test_valid_late_acknowledgement_can_resolve_unknown_outcome(self):
        self.connect()
        await self.node.dispatch({}, message_id="request-1")
        self.store.interrupt("Caller cancelled", message_id="request-1")
        self.store.acknowledge("request-1", "worker-1", "session-worker-1", "completed")
        self.assertEqual(self.execution()["status"], "completed")
        self.assertIsNone(self.execution()["error"])

    async def test_restart_marks_only_pending_work_unknown(self):
        self.connect()
        for message_id in ("pending", "complete", "failed"):
            await self.node.dispatch({}, message_id=message_id)
        self.store.acknowledge("complete", "worker-1", "session-worker-1", "completed", result=42)
        self.store.acknowledge("failed", "worker-1", "session-worker-1", "failed", error="write failed")
        restored = ExecutionStore(self.engine)
        restored.initialize()
        self.assertEqual(restored.read("pending")["executions"][0]["status"], "unknown")
        self.assertEqual(restored.read("complete")["executions"][0]["result"], 42)
        self.assertEqual(restored.read("failed")["executions"][0]["error"], "write failed")

    async def test_signals_records_completion_and_failure_from_assigned_connection(self):
        for event, expected in (("ap_maestro.completed", "completed"), ("ap_maestro.failed", "failed")):
            with self.subTest(event=event):
                message_id = event
                websocket = AsyncMock()
                phase = 0

                async def receive():
                    nonlocal phase
                    phase += 1
                    if phase == 1:
                        return {"event": "worker.ready", "worker": "worker-1", "capabilities": ["dispatch.v1"]}
                    if phase == 2:
                        await self.node.dispatch({}, message_id=message_id)
                        return {"event": event, "message_id": message_id, "result": {"saved": True}, "error": "write failed"}
                    raise WebSocketDisconnect()

                websocket.receive_json.side_effect = receive
                await self.node.signals(websocket)
                record = self.execution(message_id)
                self.assertEqual(record["status"], expected)
                self.assertEqual(record["error"], "write failed" if expected == "failed" else None)
                self.assertEqual(record["result"], None if expected == "failed" else {"saved": True})

    async def test_acknowledgement_cannot_impersonate_another_worker(self):
        self.store.create("request-1", "{}", [("victim", "victim-session", True)])
        websocket = AsyncMock()
        websocket.receive_json.side_effect = [
            {"event": "worker.ready", "worker": "attacker"},
            {"event": "ap_maestro.completed", "message_id": "request-1", "worker": "victim"},
            WebSocketDisconnect(),
        ]
        await self.node.signals(websocket)
        self.assertEqual(self.execution()["status"], "pending")

    async def test_reconnected_worker_cannot_acknowledge_an_old_session(self):
        self.store.create("request-1", "{}", [("worker-1", "old-session", True)])
        self.store.interrupt("Disconnected", connection_id="old-session")
        websocket = AsyncMock()
        websocket.receive_json.side_effect = [
            {"event": "worker.ready", "worker": "worker-1", "capabilities": ["dispatch.v1"]},
            {"event": "ap_maestro.completed", "message_id": "request-1"},
            WebSocketDisconnect(),
        ]
        await self.node.signals(websocket)
        self.assertEqual(self.execution()["status"], "unknown")

    async def test_additive_tables_preserve_scheduler_and_legacy_rows(self):
        database = Path(self.directory.name) / "legacy.db"
        with sqlite3.connect(database) as connection:
            connection.execute("CREATE TABLE legacy (id TEXT PRIMARY KEY, data BLOB)")
            connection.execute("INSERT INTO legacy VALUES (?, ?)", ("one", b"unchanged"))
        node = Scheduler(role="scheduler", datastore_url="sqlite:///" + str(database), api_token="test-only-token")
        async with node.start():
            node.scheduler.add_job(asyncio.sleep, "interval", seconds=3600, args=[0], id="preserved-job")
            with sqlite3.connect(database) as connection:
                before = {name: connection.execute("SELECT * FROM " + name).fetchall() for name in ("legacy", "apscheduler_jobs")}
            node._execution_store.initialize()
            await node.dispatch({}, message_id="empty")
            with sqlite3.connect(database) as connection:
                after = {name: connection.execute("SELECT * FROM " + name).fetchall() for name in ("legacy", "apscheduler_jobs")}
            self.assertEqual(before, after)

    async def test_shutdown_marks_pending_work_unknown_and_preserves_it(self):
        node = Scheduler(role="scheduler", datastore_url=self.url, api_token="test-only-token")
        async with node.start():
            node.workers["worker-1"] = AsyncMock()
            node._worker_sessions["worker-1"] = "session-1"
            node._dispatch_workers.add("worker-1")
            await node.dispatch({}, message_id="shutdown")
        self.assertIsNone(node._execution_store)
        self.assertEqual(self.store.read("shutdown")["executions"][0]["status"], "unknown")


class WorkerAcknowledgementTests(unittest.IsolatedAsyncioTestCase):
    async def receive(self, handler, *, websocket=None, send_timeout=5):
        websocket = websocket if websocket is not None else MagicMock()
        if not isinstance(websocket.send, AsyncMock):
            websocket.send = AsyncMock()
        websocket.__aiter__.return_value = [json.dumps({
            "event": "ap_maestro.dispatch", "message_id": "request-1",
            "payload": {"event": "collect"},
        })]
        connector = MagicMock()
        connector.__aiter__.return_value = [websocket]
        with patch.object(worker, "connect", return_value=connector):
            await worker.main(
                "ws://scheduler/signals", handler, api_token="test-only-token",
                send_timeout=send_timeout,
            )
        return websocket

    async def test_handler_receives_only_payload_and_result_is_acknowledged(self):
        handler = AsyncMock(return_value={"report_path": "/reports/one.json"})
        websocket = await self.receive(handler)
        handler.assert_awaited_once_with({"event": "collect"})
        self.assertEqual(json.loads(websocket.send.await_args.args[0]), {
            "event": "ap_maestro.completed", "message_id": "request-1",
            "result": {"report_path": "/reports/one.json"},
        })

    async def test_handler_failure_is_acknowledged_and_original_error_propagates(self):
        error = OSError("read-only storage")
        websocket = MagicMock()
        websocket.send = AsyncMock()
        with self.assertRaises(OSError) as caught:
            await self.receive(AsyncMock(side_effect=error), websocket=websocket)
        self.assertIs(caught.exception, error)
        self.assertEqual(json.loads(websocket.send.await_args.args[0]), {
            "event": "ap_maestro.failed", "message_id": "request-1",
            "error": "OSError: read-only storage",
        })

    async def test_failed_error_acknowledgement_does_not_hide_handler_error(self):
        error = OSError("original error")
        websocket = MagicMock()
        websocket.send = AsyncMock(side_effect=[None, RuntimeError("send failed")])
        with self.assertLogs("ap_maestro.worker", level="ERROR"):
            with self.assertRaises(OSError) as caught:
                await self.receive(AsyncMock(side_effect=error), websocket=websocket)
        self.assertIs(caught.exception, error)

    async def test_non_json_result_is_reported_as_failure(self):
        websocket = MagicMock()
        websocket.send = AsyncMock()
        with self.assertRaises(TypeError):
            await self.receive(AsyncMock(return_value=object()), websocket=websocket)
        acknowledgement = json.loads(websocket.send.await_args.args[0])
        self.assertEqual(acknowledgement["event"], "ap_maestro.failed")
        self.assertIn("TypeError", acknowledgement["error"])

    async def test_acknowledgement_timeout_is_bounded(self):
        websocket = MagicMock()

        async def send(message):
            if json.loads(message)["event"] == "ap_maestro.completed":
                await asyncio.Event().wait()

        websocket.send = AsyncMock(side_effect=send)
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(self.receive(AsyncMock(return_value=None), websocket=websocket, send_timeout=.01), timeout=1)

    async def test_default_handler_acknowledges_completion(self):
        with patch("builtins.print"):
            websocket = await self.receive(None)
        self.assertEqual(json.loads(websocket.send.await_args.args[0]), {
            "event": "ap_maestro.completed", "message_id": "request-1", "result": None,
        })
