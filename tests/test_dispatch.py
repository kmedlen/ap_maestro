import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import WebSocketDisconnect
from sqlalchemy import create_engine, event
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

    async def test_targeted_dispatch_only_sends_and_records_selected_workers(self):
        first = self.connect("first")
        second = self.connect("second")
        receipt = await self.node.dispatch({"event": "targeted"}, message_id="targeted", worker_ids=["second"])
        first.send_json.assert_not_awaited()
        second.send_json.assert_awaited_once()
        self.assertEqual(receipt.sent_to, ["second"])
        self.assertEqual([row["worker_id"] for row in self.store.read("targeted")["executions"]], ["second"])

    async def test_invalid_or_missing_targets_do_not_create_or_send_work(self):
        websocket = self.connect("one")
        for targets in ([], "one", {"one"}, ["one", "one"], [None], [1], [""], ["offline"]):
            with self.subTest(targets=targets):
                with self.assertRaises(ValueError):
                    await self.node.dispatch({}, message_id="targeted", worker_ids=targets)
        websocket.send_json.assert_not_awaited()
        self.assertIsNone(self.store.read("targeted"))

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


class RetryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database = Path(self.directory.name) / "retries.db"
        self.engine = create_engine("sqlite:///" + str(self.database))
        self.addCleanup(self.engine.dispose)
        self.store = ExecutionStore(self.engine)
        self.store.initialize()
        self.node = Scheduler(role="scheduler", api_token="test-only-token")
        self.node.scheduler = MagicMock(running=True)
        self.node._execution_store = self.store
        self.node.handle_worker_disconnected = AsyncMock()
        self.node.handle_delivery_failed = AsyncMock()
        self.session = 0
        self.websocket = self.connect()

    def connect(self, retry_capable=True):
        self.session += 1
        websocket = AsyncMock()
        self.node.workers["worker-1"] = websocket
        self.node._worker_sessions["worker-1"] = "session-" + str(self.session)
        self.node._dispatch_workers.add("worker-1")
        if retry_capable:
            self.node._retry_workers.add("worker-1")
        else:
            self.node._retry_workers.discard("worker-1")
        return websocket

    async def dispatch(self, **kwargs):
        options = dict(message_id="retry", max_attempts=3, retry_delay=.02, idempotent=True)
        options.update(kwargs)
        return await self.node.dispatch({"event": "collect", "key": "stable"}, **options)

    def execution(self):
        return self.store.read("retry")["executions"][0]

    def acknowledge(self, status="failed", **kwargs):
        attempt = self.execution()["attempt_history"][-1]
        values = dict(
            result={"saved": True} if status == "completed" else None,
            error="temporary failure" if status == "failed" else None,
            attempt_id=attempt["attempt_id"],
        )
        values.update(kwargs)
        self.store.acknowledge(
            "retry", "worker-1", self.node._worker_sessions["worker-1"], status, **values
        )

    async def test_invalid_policy_is_rejected_before_persistence_or_send(self):
        cases = [
            {"max_attempts": 0}, {"max_attempts": True}, {"max_attempts": 1.5},
            {"max_attempts": 2, "idempotent": False}, {"retry_delay": 0},
            {"retry_delay": -1}, {"retry_delay": float("inf")},
            {"retry_delay": float("nan")}, {"retry_delay": True},
            {"idempotent": "yes"}, {"retry_unknown": "yes"},
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    await self.dispatch(**kwargs)
        self.assertIsNone(self.store.read("retry"))
        self.websocket.send_json.assert_not_awaited()

    async def test_initial_policy_and_attempt_are_committed_before_send(self):
        async def send(envelope):
            record = self.store.read("retry")
            self.assertEqual(record["retry_policy"], {
                "max_attempts": 3, "retry_delay": .02,
                "idempotent": True, "retry_unknown": False,
            })
            history = record["executions"][0]["attempt_history"]
            self.assertEqual(history[0]["attempt_id"], envelope["attempt_id"])
            self.assertEqual(record["executions"][0]["retry_state"], "waiting")
        self.websocket.send_json.side_effect = send
        await self.dispatch()

    async def test_history_write_failure_rolls_back_every_table_before_sending(self):
        self.node.workers["worker-2"] = AsyncMock()
        self.node._worker_sessions["worker-2"] = "session-two"
        self.node._retry_workers.add("worker-2")
        with patch("ap_maestro.executions.uuid4", return_value="same-attempt-id"):
            with self.assertRaises(IntegrityError):
                await self.dispatch()
        self.assertIsNone(self.store.read("retry"))
        self.websocket.send_json.assert_not_awaited()
        self.node.workers["worker-2"].send_json.assert_not_awaited()
        with self.engine.connect() as connection:
            for name in ("ap_maestro_retry_policies", "ap_maestro_execution_attempts"):
                self.assertEqual(connection.exec_driver_sql("SELECT COUNT(*) FROM " + name).scalar_one(), 0)

    async def test_failure_retries_after_delay_and_success_stops_retries(self):
        now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
        with patch("ap_maestro.executions.datetime", wraps=datetime) as clock:
            clock.now.return_value = now
            await self.dispatch()
            first_id = self.execution()["attempt_history"][0]["attempt_id"]
            self.acknowledge()
            self.assertEqual(self.execution()["retry_state"], "scheduled")
            await self.node._retry_due()
            self.websocket.send_json.assert_awaited_once()
            clock.now.return_value = now + timedelta(seconds=1)
            await self.node._retry_due()
            self.assertEqual(self.websocket.send_json.await_count, 2)
            second = self.execution()
            self.assertEqual(second["attempts"], 2)
            self.assertNotEqual(second["attempt_history"][1]["attempt_id"], first_id)
            self.assertEqual(self.websocket.send_json.await_args.args[0]["attempt_id"], second["attempt_history"][1]["attempt_id"])
            self.acknowledge("completed")
            clock.now.return_value = now + timedelta(seconds=2)
            await self.node._retry_due()
            self.assertEqual(self.websocket.send_json.await_count, 2)
            self.assertEqual(self.execution()["retry_state"], "completed")
            self.assertIsNone(self.execution()["next_retry_at"])
            self.assertEqual([row["status"] for row in self.execution()["attempt_history"]], ["failed", "completed"])

    async def test_permanent_failure_exhausts_total_attempt_limit(self):
        await self.dispatch(max_attempts=2)
        self.acknowledge()
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.acknowledge()
        record = self.execution()
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["retry_state"], "exhausted")
        self.assertEqual(record["attempts"], 2)
        self.assertEqual(len(record["attempt_history"]), 2)
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.assertEqual(self.websocket.send_json.await_count, 2)
        self.assertEqual(self.store.due_retries(), [])

    async def test_unknown_outcome_is_not_retried_by_default(self):
        await self.dispatch()
        self.store.interrupt("lost", message_id="retry")
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.assertEqual(self.execution()["status"], "unknown")
        self.assertEqual(self.execution()["retry_state"], "not_retryable")
        self.websocket.send_json.assert_awaited_once()

    async def test_opted_in_unknown_waits_for_original_worker_to_reconnect(self):
        await self.dispatch(retry_unknown=True)
        original_socket = self.websocket
        await self.node._disconnect("worker-1", original_socket, "connection lost")
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.assertEqual(self.execution()["attempts"], 1)
        self.websocket = self.connect()
        await self.node._retry_due()
        self.assertEqual(self.execution()["attempts"], 2)
        self.websocket.send_json.assert_awaited_once()
        self.acknowledge("completed")
        self.assertEqual(self.execution()["retry_state"], "completed")
        self.assertEqual(self.execution()["attempt_history"][0]["status"], "unknown")

    async def test_v1_worker_is_unsupported_for_retries_and_is_not_retargeted(self):
        self.websocket = self.connect(retry_capable=False)
        result = await self.dispatch()
        self.assertIn("dispatch.v2", result.failed_for["worker-1"])
        self.assertEqual(self.execution()["retry_state"], "not_retryable")
        self.websocket.send_json.assert_not_awaited()
        self.websocket = self.connect()
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.websocket.send_json.assert_not_awaited()

    async def test_missing_wrong_and_stale_attempt_ids_cannot_complete_new_attempt(self):
        await self.dispatch(retry_unknown=True)
        old_id = self.execution()["attempt_history"][0]["attempt_id"]
        self.acknowledge("completed", attempt_id=None)
        self.acknowledge("completed", attempt_id="wrong")
        self.assertEqual(self.execution()["status"], "pending")
        self.store.interrupt("caller cancelled", message_id="retry")
        await asyncio.sleep(.03)
        await self.node._retry_due()
        before = self.execution()
        self.acknowledge("completed", attempt_id=old_id)
        self.assertEqual(self.execution(), before)
        self.acknowledge("completed")
        self.assertEqual(self.execution()["retry_state"], "completed")

    async def test_restart_preserves_retry_policy_history_and_due_time(self):
        await self.dispatch()
        self.acknowledge()
        before = self.store.read("retry")
        restored = ExecutionStore(self.engine)
        restored.initialize()
        self.assertEqual(restored.read("retry"), before)
        self.node._execution_store = restored
        await asyncio.sleep(.03)
        await self.node._retry_due()
        self.assertEqual(self.execution()["attempts"], 2)

    async def test_restart_reconciles_pending_attempts_with_unknown_opt_in(self):
        for allowed in (False, True):
            message_id = "restart-" + str(allowed)
            await self.dispatch(message_id=message_id, retry_unknown=allowed)
        restored = ExecutionStore(self.engine)
        restored.initialize()
        for allowed in (False, True):
            execution = restored.read("restart-" + str(allowed))["executions"][0]
            self.assertEqual(execution["status"], "unknown")
            self.assertEqual(execution["attempt_history"][0]["status"], "unknown")
            self.assertEqual(execution["retry_state"], "scheduled" if allowed else "not_retryable")

    async def test_restart_reconciles_a_legacy_readers_aggregate_update(self):
        await self.dispatch(retry_unknown=True)
        with self.engine.begin() as connection:
            connection.exec_driver_sql("UPDATE ap_maestro_executions SET status='unknown', error='old application stopped'")
        self.store.initialize()
        row = self.execution()
        self.assertEqual(row["retry_state"], "scheduled")
        self.assertEqual(row["attempt_history"][0]["status"], "unknown")

    async def test_database_claim_failure_does_not_increment_or_send(self):
        await self.dispatch()
        self.acknowledge()
        await asyncio.sleep(.03)
        with patch.object(self.store, "claim_retry", side_effect=OSError("database unavailable")):
            with self.assertLogs("ap_maestro", level="ERROR"):
                await self.node._retry_due()
        self.websocket.send_json.assert_awaited_once()
        self.assertEqual(self.execution()["attempts"], 1)
        await self.node._retry_due()
        self.assertEqual(self.execution()["attempts"], 2)

    async def test_failed_second_claim_does_not_strand_first_committed_retry(self):
        second = AsyncMock()
        self.node.workers["worker-2"] = second
        self.node._worker_sessions["worker-2"] = "session-two"
        self.node._dispatch_workers.add("worker-2")
        self.node._retry_workers.add("worker-2")
        now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
        with patch("ap_maestro.executions.datetime", wraps=datetime) as clock:
            clock.now.return_value = now
            await self.dispatch()
            for row in self.store.read("retry")["executions"]:
                worker_id = row["worker_id"]
                self.store.acknowledge(
                    "retry", worker_id, self.node._worker_sessions[worker_id],
                    "failed", error="temporary failure",
                    attempt_id=row["attempt_history"][0]["attempt_id"],
                )
            clock.now.return_value = now + timedelta(seconds=1)
            due = sorted(self.store.due_retries(), key=lambda row: row["worker_id"])
            claim = self.store.claim_retry

            def partial_failure(message_id, worker_id, previous_attempt, connection_id):
                if worker_id == "worker-2":
                    raise OSError("database unavailable")
                return claim(message_id, worker_id, previous_attempt, connection_id)

            with (
                patch.object(self.store, "due_retries", return_value=due),
                patch.object(self.store, "claim_retry", side_effect=partial_failure),
                self.assertLogs("ap_maestro", level="ERROR"),
            ):
                await self.node._retry_due()
            self.assertEqual(self.websocket.send_json.await_count, 2)
            second.send_json.assert_awaited_once()
            rows = self.store.read("retry")["executions"]
            self.assertEqual((rows[0]["attempts"], rows[0]["status"]), (2, "pending"))
            self.assertEqual((rows[1]["attempts"], rows[1]["status"]), (1, "failed"))
            self.assertEqual(rows[1]["retry_state"], "scheduled")
            self.assertEqual(
                self.websocket.send_json.await_args.args[0]["attempt_id"],
                rows[0]["attempt_history"][-1]["attempt_id"],
            )
            await self.node._retry_due()
            self.assertEqual(self.websocket.send_json.await_count, 2)
            self.assertEqual(second.send_json.await_count, 2)
            self.assertEqual(self.store.read("retry")["executions"][1]["attempts"], 2)

    async def test_retry_loop_logs_database_failure_and_cancels_cleanly(self):
        entered = asyncio.Event()
        async def unavailable():
            entered.set()
            raise OSError("database unavailable")
        with patch.object(self.node, "_retry_due", side_effect=unavailable):
            with self.assertLogs("ap_maestro", level="ERROR"):
                task = asyncio.create_task(self.node._retry_loop())
                await asyncio.wait_for(entered.wait(), timeout=1)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_retention_runs_at_startup_then_hourly(self):
        with (
            patch.object(self.node, "_retry_due", new_callable=AsyncMock) as retry,
            patch.object(self.store, "purge") as purge,
            patch("ap_maestro.monotonic", side_effect=[0, 3599, 3600, 3601]),
            patch("ap_maestro.asyncio.sleep", new_callable=AsyncMock) as sleep,
        ):
            sleep.side_effect = [None, None, None, asyncio.CancelledError()]
            with self.assertRaises(asyncio.CancelledError):
                await self.node._retry_loop()
        self.assertEqual(purge.call_count, 2)
        self.assertEqual(retry.await_count, 4)
        for call in purge.call_args_list:
            cutoff = datetime.fromisoformat(call.args[0])
            self.assertLess(abs((datetime.now(timezone.utc) - timedelta(days=7) - cutoff).total_seconds()), 5)

    async def test_retention_disabled_keeps_retry_processing(self):
        self.node.record_retention_days = None
        with (
            patch.object(self.node, "_retry_due", new_callable=AsyncMock) as retry,
            patch.object(self.store, "purge") as purge,
            patch("ap_maestro.asyncio.sleep", new_callable=AsyncMock, side_effect=asyncio.CancelledError()),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await self.node._retry_loop()
        purge.assert_not_called()
        retry.assert_awaited_once()

    async def test_retention_failure_is_logged_without_stopping_retries(self):
        with (
            patch.object(self.node, "_retry_due", new_callable=AsyncMock) as retry,
            patch.object(self.store, "purge", side_effect=OSError("database unavailable")) as purge,
            patch("ap_maestro.monotonic", side_effect=[0, 1]),
            patch("ap_maestro.asyncio.sleep", new_callable=AsyncMock) as sleep,
            self.assertLogs("ap_maestro", level="ERROR") as logs,
        ):
            sleep.side_effect = [None, asyncio.CancelledError()]
            with self.assertRaises(asyncio.CancelledError):
                await self.node._retry_loop()
        purge.assert_called_once()
        self.assertEqual(retry.await_count, 2)
        self.assertTrue(any("Execution record cleanup failed" in line for line in logs.output))

    async def test_scheduler_context_owns_and_stops_retry_task(self):
        node = Scheduler(role="scheduler", datastore_url="sqlite:///" + str(self.database), api_token="test-only-token")
        async with node.start():
            task = next(t for t in asyncio.all_tasks() if getattr(t.get_coro(), "__name__", "") == "_retry_loop")
            self.assertFalse(task.done())
        self.assertTrue(task.cancelled())
        self.assertIsNone(node._execution_store)

    async def test_new_tables_preserve_legacy_schema_rows_and_no_retry_response(self):
        with self.engine.connect() as connection:
            schema = connection.exec_driver_sql("SELECT name, sql FROM sqlite_master WHERE type='table' AND name IN ('ap_maestro_dispatches', 'ap_maestro_executions') ORDER BY name").all()
        old_database = Path(self.directory.name) / "old.db"
        with sqlite3.connect(old_database) as connection:
            for name, sql in schema:
                connection.execute(sql)
            connection.execute("INSERT INTO ap_maestro_dispatches VALUES (?, ?, ?)", ("legacy", '{}', '2026-12-07T12:00:00+00:00'))
            connection.execute("INSERT INTO ap_maestro_executions VALUES (?, ?, ?, ?, ?, ?, ?, ?)", ("legacy", "old-worker", "old-session", "completed", 1, 'null', None, '2026-12-07T12:00:00+00:00'))
            before = connection.execute("SELECT * FROM ap_maestro_executions").fetchall()
        engine = create_engine("sqlite:///" + str(old_database))
        self.addCleanup(engine.dispose)
        store = ExecutionStore(engine)
        store.initialize()
        with sqlite3.connect(old_database) as connection:
            self.assertEqual(connection.execute("SELECT * FROM ap_maestro_executions").fetchall(), before)
            after_schema = connection.execute("SELECT name, sql FROM sqlite_master WHERE type='table' AND name IN ('ap_maestro_dispatches', 'ap_maestro_executions') ORDER BY name").fetchall()
        self.assertEqual([tuple(row) for row in schema], after_schema)
        self.assertNotIn("retry_policy", store.read("legacy"))
        self.assertNotIn("attempt_history", store.read("legacy")["executions"][0])


class RetryWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_v2_failure_stays_connected_and_acknowledges_each_attempt(self):
        websocket = MagicMock()
        websocket.send = AsyncMock()
        websocket.__aiter__.return_value = [json.dumps({
            "event": "ap_maestro.dispatch", "message_id": "retry",
            "attempt_id": attempt_id, "payload": {"key": "stable"},
        }) for attempt_id in ("attempt-one", "attempt-two")]
        connector = MagicMock()
        connector.__aiter__.return_value = [websocket]
        handler = AsyncMock(side_effect=[OSError("temporary"), {"saved": True}])
        with patch.object(worker, "connect", return_value=connector):
            with self.assertLogs("ap_maestro.worker", level="WARNING"):
                await worker.main("ws://scheduler/signals", handler, api_token="test-only-token")
        sent = [json.loads(call.args[0]) for call in websocket.send.await_args_list]
        self.assertEqual(sent[0]["capabilities"], ["dispatch.v1", "dispatch.v2"])
        self.assertEqual(sent[1]["event"], "ap_maestro.failed")
        self.assertEqual(sent[1]["attempt_id"], "attempt-one")
        self.assertEqual(sent[2]["event"], "ap_maestro.completed")
        self.assertEqual(sent[2]["attempt_id"], "attempt-two")
        self.assertEqual(handler.await_count, 2)


class DeadlineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database = Path(self.directory.name) / "deadlines.db"
        self.engine = create_engine("sqlite:///" + str(self.database))
        self.addCleanup(self.engine.dispose)
        self.now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
        clock_patch = patch("ap_maestro.executions.datetime", wraps=datetime)
        self.clock = clock_patch.start()
        self.addCleanup(clock_patch.stop)
        self.clock.now.return_value = self.now
        self.store = ExecutionStore(self.engine)
        self.store.initialize()
        self.node = Scheduler(role="scheduler", api_token="test-only-token")
        self.node.scheduler = MagicMock(running=True)
        self.node._execution_store = self.store
        self.node.handle_worker_disconnected = AsyncMock()
        self.node.handle_delivery_failed = AsyncMock()
        self.websocket = AsyncMock()
        self.node.workers["worker-1"] = self.websocket
        self.node._worker_sessions["worker-1"] = "session-1"
        self.node._dispatch_workers.add("worker-1")
        self.node._retry_workers.add("worker-1")

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)
        self.clock.now.return_value = self.now

    async def test_retention_removes_all_related_rows_and_allows_id_reuse(self):
        await self.dispatch(max_attempts=3, idempotent=True)
        self.acknowledge("failed")
        self.advance(6)
        await self.node._retry_due()
        self.acknowledge()
        self.advance(8 * 86400)
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE legacy_records (value TEXT)")
            connection.exec_driver_sql("INSERT INTO legacy_records VALUES ('preserve')")
            connection.exec_driver_sql("CREATE TABLE apscheduler_jobs (value TEXT)")
            connection.exec_driver_sql("INSERT INTO apscheduler_jobs VALUES ('preserve')")
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertIsNone(self.store.read("deadline"))
        with self.engine.connect() as connection:
            for table in self.store.metadata.sorted_tables:
                self.assertEqual(connection.exec_driver_sql("SELECT COUNT(*) FROM " + table.name).scalar_one(), 0)
            for name in ("legacy_records", "apscheduler_jobs"):
                self.assertEqual(connection.exec_driver_sql("SELECT value FROM " + name).scalar_one(), "preserve")
        await self.dispatch()
        self.assertEqual(self.execution()["status"], "pending")

    async def test_retention_uses_last_update_and_preserves_cutoff_boundary(self):
        await self.dispatch()
        self.advance(8 * 86400)
        self.acknowledge()
        before = self.store.read("deadline")
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("deadline"), before)
        self.advance(7 * 86400)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("deadline"), before)
        self.advance(1)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertIsNone(self.store.read("deadline"))

    async def test_retention_preserves_old_pending_work_and_its_history(self):
        await self.dispatch(execution_timeout=None, max_attempts=3, idempotent=True)
        before = self.store.read("deadline")
        self.advance(8 * 86400)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("deadline"), before)

    async def test_retention_preserves_scheduled_retries_for_offline_workers(self):
        await self.dispatch(execution_timeout=None, max_attempts=3, idempotent=True, retry_unknown=True)
        self.store.interrupt("worker disconnected")
        before = self.store.read("deadline")
        self.assertEqual(before["executions"][0]["retry_state"], "scheduled")
        self.advance(8 * 86400)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("deadline"), before)

    async def test_retention_keeps_whole_dispatch_if_one_worker_is_pending(self):
        self.store.create("mixed", "{}", [("done", "one", True), ("pending", "two", True)])
        self.store.acknowledge("mixed", "done", "one", "completed")
        before = self.store.read("mixed")
        self.advance(8 * 86400)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("mixed"), before)

    async def test_retention_expires_terminal_and_empty_legacy_dispatches(self):
        for status in ("completed", "failed", "unknown"):
            self.store.create(status, "{}", [("worker", "session", True)])
            if status == "unknown":
                self.store.interrupt("worker lost", message_id=status)
            else:
                self.store.acknowledge(status, "worker", "session", status)
        self.store.create("empty", "{}", [])
        self.advance(8 * 86400)
        self.store.purge((self.now - timedelta(days=7)).isoformat())
        for message_id in ("completed", "failed", "unknown", "empty"):
            self.assertIsNone(self.store.read(message_id))

    async def test_retention_failure_rolls_back_every_related_delete(self):
        await self.dispatch()
        self.acknowledge()
        self.advance(8 * 86400)
        before = self.store.read("deadline")
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TRIGGER fail_retention BEFORE DELETE ON ap_maestro_dispatches BEGIN SELECT RAISE(ABORT, 'cleanup failure'); END")
        with self.assertRaises(IntegrityError):
            self.store.purge((self.now - timedelta(days=7)).isoformat())
        self.assertEqual(self.store.read("deadline"), before)

    async def dispatch(self, **kwargs):
        options = dict(message_id="deadline", execution_timeout=5)
        options.update(kwargs)
        return await self.node.dispatch({"event": "collect"}, **options)

    def execution(self, message_id="deadline"):
        return self.store.read(message_id)["executions"][0]

    def acknowledge(self, status="completed", message_id="deadline", **kwargs):
        attempt = self.execution(message_id)["attempt_history"][-1]
        values = dict(
            attempt_id=attempt["attempt_id"],
            result={"saved": True} if status == "completed" else None,
            error="handler failed" if status == "failed" else None,
        )
        values.update(kwargs)
        self.store.acknowledge(message_id, "worker-1", "session-1", status, **values)

    async def test_timeout_validation_prevents_persistence_and_send(self):
        for value in (0, -1, True, "5", float("nan"), float("inf"), -float("inf"), 1e300, 10 ** 1000):
            with self.subTest(value=value):
                with patch.object(self.store, "create", wraps=self.store.create) as create:
                    with self.assertRaisesRegex(ValueError, "execution_timeout"):
                        await self.dispatch(execution_timeout=value)
                    create.assert_not_called()
        self.websocket.send_json.assert_not_awaited()
        self.assertIsNone(self.store.read("deadline"))

    async def test_deadline_policy_and_attempt_are_committed_before_send(self):
        async def send(envelope):
            record = self.store.read("deadline")
            row = record["executions"][0]
            self.assertEqual(record["execution_timeout"], 5)
            self.assertEqual(record["retry_policy"]["max_attempts"], 1)
            self.assertEqual(row["deadline_at"], (self.now + timedelta(seconds=5)).isoformat())
            self.assertIsNone(row["timed_out_at"])
            self.assertEqual(row["attempt_history"][0]["attempt_id"], envelope["attempt_id"])
            self.assertEqual(row["attempt_history"][0]["deadline_at"], row["deadline_at"])
        self.websocket.send_json.side_effect = send
        await self.dispatch()

    async def test_deadline_insert_failure_rolls_back_request_and_all_metadata(self):
        def fail_deadline_insert(connection, cursor, statement, parameters, context, many):
            if statement.startswith("INSERT INTO ap_maestro_attempt_deadlines"):
                raise OSError("deadline storage unavailable")
        event.listen(self.engine, "before_cursor_execute", fail_deadline_insert)
        try:
            with self.assertRaisesRegex(OSError, "deadline storage unavailable"):
                await self.dispatch()
        finally:
            event.remove(self.engine, "before_cursor_execute", fail_deadline_insert)
        self.websocket.send_json.assert_not_awaited()
        self.assertIsNone(self.store.read("deadline"))
        with self.engine.connect() as connection:
            for table in self.store.metadata.tables:
                self.assertEqual(connection.exec_driver_sql("SELECT COUNT(*) FROM " + table).scalar_one(), 0)

    async def test_healthy_connection_expires_without_cancelling_worker_or_retrying(self):
        await self.dispatch()
        self.advance(4)
        await self.node._retry_due()
        self.assertEqual(self.execution()["status"], "pending")
        self.advance(1)
        await self.node._retry_due()
        row = self.execution()
        self.assertEqual(row["status"], "unknown")
        self.assertEqual(row["error"], "Execution deadline exceeded")
        self.assertEqual(row["retry_state"], "not_retryable")
        self.assertEqual(row["timed_out_at"], self.now.isoformat())
        self.assertEqual(row["attempt_history"][0]["timed_out_at"], row["timed_out_at"])
        self.assertIs(self.node.workers["worker-1"], self.websocket)
        self.websocket.close.assert_not_awaited()
        self.websocket.send_json.assert_awaited_once()

    async def test_expiry_is_idempotent_and_does_not_push_retry_time_forward(self):
        await self.dispatch(max_attempts=3, retry_delay=.5, idempotent=True, retry_unknown=True)
        self.advance(5)
        self.store.expire_due()
        first = self.execution()
        self.assertEqual(first["retry_state"], "scheduled")
        self.advance(10)
        self.store.expire_due()
        self.assertEqual(self.execution(), first)

    async def test_remaining_retry_budget_does_not_enable_unknown_retries_implicitly(self):
        await self.dispatch(max_attempts=3, idempotent=True)
        self.advance(50)
        await self.node._retry_due()
        self.assertEqual(self.execution()["status"], "unknown")
        self.assertEqual(self.execution()["retry_state"], "not_retryable")
        self.assertEqual(self.execution()["attempts"], 1)
        self.websocket.send_json.assert_awaited_once()

    async def test_single_attempt_exhausts_even_when_unknown_retry_is_enabled(self):
        await self.dispatch(retry_unknown=True)
        self.advance(5)
        await self.node._retry_due()
        self.assertEqual(self.execution()["status"], "unknown")
        self.assertEqual(self.execution()["retry_state"], "exhausted")
        self.assertEqual(self.execution()["attempts"], 1)

    async def test_opted_in_retry_gets_new_deadline_and_keeps_prior_timeout(self):
        await self.dispatch(max_attempts=3, retry_delay=.5, idempotent=True, retry_unknown=True)
        self.advance(5)
        await self.node._retry_due()
        first = self.execution()["attempt_history"][0]
        self.advance(.5)
        await self.node._retry_due()
        second = self.execution()
        self.assertEqual(second["attempts"], 2)
        self.assertEqual(second["status"], "pending")
        self.assertIsNone(second["timed_out_at"])
        self.assertEqual(second["deadline_at"], (self.now + timedelta(seconds=5)).isoformat())
        self.assertEqual(second["attempt_history"][0], first)
        self.assertNotEqual(second["attempt_history"][1]["attempt_id"], first["attempt_id"])
        self.acknowledge()
        self.assertEqual(self.execution()["status"], "completed")

    async def test_late_ack_before_poll_resolves_outcome_but_retains_timeout_marker(self):
        await self.dispatch()
        self.advance(6)
        self.acknowledge()
        row = self.execution()
        self.assertEqual(row["status"], "completed")
        self.assertEqual(row["retry_state"], "completed")
        self.assertIsNone(row["error"])
        self.assertEqual(row["timed_out_at"], self.now.isoformat())
        before = self.store.read("deadline")
        self.advance(100)
        self.store.expire_due()
        self.assertEqual(self.store.read("deadline"), before)

    async def test_late_ack_after_poll_resolves_unknown_without_erasing_marker(self):
        await self.dispatch()
        self.advance(5)
        self.store.expire_due()
        expired_at = self.execution()["timed_out_at"]
        self.advance(1)
        self.acknowledge()
        self.assertEqual(self.execution()["status"], "completed")
        self.assertEqual(self.execution()["timed_out_at"], expired_at)
        self.assertEqual(self.execution()["attempt_history"][0]["status"], "completed")

    async def test_late_failure_becomes_known_failure_under_existing_retry_policy(self):
        await self.dispatch(max_attempts=3, retry_delay=.5, idempotent=True)
        self.advance(6)
        self.acknowledge("failed")
        row = self.execution()
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["retry_state"], "scheduled")
        self.assertEqual(row["error"], "handler failed")
        self.assertEqual(row["timed_out_at"], self.now.isoformat())

    async def test_stale_ack_does_not_expire_or_complete_newer_overdue_attempt(self):
        await self.dispatch(max_attempts=3, retry_delay=.5, idempotent=True, retry_unknown=True)
        old_id = self.execution()["attempt_history"][0]["attempt_id"]
        self.advance(5)
        await self.node._retry_due()
        self.advance(.5)
        await self.node._retry_due()
        before = self.execution()
        self.advance(6)
        self.acknowledge(attempt_id=old_id)
        self.assertEqual(self.execution(), before)
        self.store.expire_due()
        self.assertEqual(self.execution()["status"], "unknown")
        self.assertIsNotNone(self.execution()["timed_out_at"])

    async def test_terminal_outcomes_are_not_overwritten_by_deadline_polling(self):
        for status in ("completed", "failed"):
            await self.dispatch(message_id=status)
            self.acknowledge(status, message_id=status)
        before = {key: self.store.read(key) for key in ("completed", "failed")}
        self.advance(50)
        self.store.expire_due()
        for key, saved in before.items():
            self.assertEqual(self.store.read(key), saved)
            self.assertIsNone(self.execution(key)["timed_out_at"])

    async def test_restart_records_expired_deadline_before_restart_interruption(self):
        await self.dispatch()
        deadline = self.execution()["deadline_at"]
        self.advance(6)
        restored = ExecutionStore(self.engine)
        restored.initialize()
        row = restored.read("deadline")["executions"][0]
        self.assertEqual(row["deadline_at"], deadline)
        self.assertEqual(row["status"], "unknown")
        self.assertEqual(row["error"], "Execution deadline exceeded")
        self.assertEqual(row["timed_out_at"], self.now.isoformat())

    async def test_restart_before_deadline_records_interruption_without_false_timeout(self):
        await self.dispatch()
        self.advance(2)
        restored = ExecutionStore(self.engine)
        restored.initialize()
        row = restored.read("deadline")["executions"][0]
        self.assertEqual(row["status"], "unknown")
        self.assertIn("restarted", row["error"])
        self.assertIsNone(row["timed_out_at"])

    async def test_startup_reconstructs_missing_deadlines_only_for_saved_timeout_policies(self):
        await self.dispatch()
        await self.node.dispatch({}, message_id="untimed", max_attempts=3, idempotent=True)
        with self.engine.begin() as connection:
            connection.execute(self.store.attempt_deadlines.delete())
        self.advance(6)
        restored = ExecutionStore(self.engine)
        restored.initialize()
        timed = restored.read("deadline")["executions"][0]
        self.assertEqual(timed["deadline_at"], (self.now - timedelta(seconds=1)).isoformat())
        self.assertIsNotNone(timed["timed_out_at"])
        self.assertNotIn("execution_timeout", restored.read("untimed"))
        self.assertNotIn("deadline_at", restored.read("untimed")["executions"][0])
        with self.engine.connect() as connection:
            self.assertEqual(connection.exec_driver_sql("SELECT COUNT(*) FROM ap_maestro_attempt_deadlines").scalar_one(), 1)

    async def test_expiry_database_failure_prevents_retry_claims_and_sends(self):
        await self.dispatch()
        await self.node.dispatch({}, message_id="due", max_attempts=3, retry_delay=1, idempotent=True)
        pending = self.store.read("due")["executions"][0]
        self.store.acknowledge("due", "worker-1", "session-1", "failed", error="temporary", attempt_id=pending["attempt_history"][0]["attempt_id"])
        self.advance(6)
        with (
            patch.object(self.store, "expire_due", side_effect=OSError("database unavailable")),
            patch.object(self.store, "claim_retry", wraps=self.store.claim_retry) as claim,
        ):
            with self.assertRaisesRegex(OSError, "database unavailable"):
                await self.node._retry_due()
            claim.assert_not_called()
        self.assertEqual(self.websocket.send_json.await_count, 2)
        self.assertEqual(self.execution("due")["attempts"], 1)

    async def test_expiry_transaction_rolls_back_if_timestamp_write_fails(self):
        await self.dispatch()
        self.advance(6)
        def fail_timestamp(connection, cursor, statement, parameters, context, many):
            if statement.startswith("UPDATE ap_maestro_attempt_deadlines"):
                raise OSError("timeout metadata unavailable")
        event.listen(self.engine, "before_cursor_execute", fail_timestamp)
        try:
            with self.assertRaisesRegex(OSError, "timeout metadata unavailable"):
                self.store.expire_due()
        finally:
            event.remove(self.engine, "before_cursor_execute", fail_timestamp)
        self.assertEqual(self.execution()["status"], "pending")
        self.assertIsNone(self.execution()["timed_out_at"])
        self.store.expire_due()
        self.assertEqual(self.execution()["status"], "unknown")

    async def test_untimed_default_and_retry_records_keep_their_existing_shape(self):
        for key, options in (("default", {}), ("retry", {"max_attempts": 3, "idempotent": True})):
            await self.node.dispatch({}, message_id=key, **options)
            record = self.store.read(key)
            self.assertNotIn("execution_timeout", record)
            self.assertNotIn("deadline_at", record["executions"][0])
            for attempt in record["executions"][0].get("attempt_history", []):
                self.assertNotIn("deadline_at", attempt)
                self.assertNotIn("timed_out_at", attempt)

    async def test_unsupported_v1_worker_does_not_receive_timed_envelope(self):
        self.node._retry_workers.clear()
        outcome = await self.dispatch()
        self.assertIn("dispatch.v2 deadlines", outcome.failed_for["worker-1"])
        self.assertEqual(self.execution()["status"], "failed")
        self.advance(50)
        self.store.expire_due()
        self.assertEqual(self.execution()["status"], "failed")
        self.assertIsNone(self.execution()["timed_out_at"])
        self.websocket.send_json.assert_not_awaited()

    async def test_empty_timed_dispatch_saves_policy_without_creating_targets(self):
        self.node.workers.clear()
        await self.dispatch()
        record = self.store.read("deadline")
        self.assertEqual(record["execution_timeout"], 5)
        self.assertEqual(record["executions"], [])

    async def test_additional_tables_preserve_existing_schemas_and_completed_rows(self):
        await self.node.dispatch({}, message_id="legacy")
        self.store.acknowledge("legacy", "worker-1", "session-1", "completed")
        names = ["ap_maestro_dispatches", "ap_maestro_executions", "ap_maestro_retry_policies", "ap_maestro_execution_attempts"]
        with sqlite3.connect(self.database) as connection:
            schemas = {name: connection.execute("SELECT sql FROM sqlite_master WHERE name=?", (name,)).fetchone()[0] for name in names}
            rows = {name: connection.execute("SELECT * FROM " + name).fetchall() for name in names}
        old_database = Path(self.directory.name) / "old.db"
        with sqlite3.connect(old_database) as connection:
            for name in names:
                connection.execute(schemas[name])
                for row in rows[name]:
                    connection.execute("INSERT INTO " + name + " VALUES (" + ','.join('?' for value in row) + ")", row)
        old_engine = create_engine("sqlite:///" + str(old_database))
        self.addCleanup(old_engine.dispose)
        restored = ExecutionStore(old_engine)
        restored.initialize()
        with sqlite3.connect(old_database) as connection:
            for name in names:
                self.assertEqual(connection.execute("SELECT sql FROM sqlite_master WHERE name=?", (name,)).fetchone()[0], schemas[name])
                self.assertEqual(connection.execute("SELECT * FROM " + name).fetchall(), rows[name])
        self.assertNotIn("execution_timeout", restored.read("legacy"))
