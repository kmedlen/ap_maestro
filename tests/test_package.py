import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch, sentinel

from fastapi import WebSocketDisconnect
from websockets.exceptions import ConnectionClosed

import ap_maestro as package
from ap_maestro import Scheduler
from ap_maestro import worker


class PackageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        token_patch = patch.dict(
            "os.environ",
            {"AP_MAESTRO_API_TOKEN": "test-only-token"},
        )
        token_patch.start()
        self.addCleanup(token_patch.stop)
        self.node = Scheduler(role="scheduler")
        self.connections = self.node.connections

    def _engine(self):
        engine = MagicMock()
        engine.running = False

        def start():
            engine.running = True

        def shutdown(wait=True):
            def finish():
                engine.running = False
                callback = engine.add_listener.call_args.args[0]
                callback(sentinel.shutdown_event)

            asyncio.get_running_loop().call_soon(finish)

        engine.start.side_effect = start
        engine.shutdown.side_effect = shutdown
        return engine

    def test_default_datastore(self):
        node = Scheduler(role="scheduler")
        self.assertEqual(node.datastore_url, "sqlite:///scheduler.db")

    def test_record_retention_configuration(self):
        self.assertEqual(self.node.record_retention_days, 7)
        self.assertEqual(Scheduler(role="scheduler", record_retention_days=30).record_retention_days, 30)
        self.assertIsNone(Scheduler(role="scheduler", record_retention_days=None).record_retention_days)
        for days in (0, -1, True, 1.5, "7", float("inf"), 10 ** 20):
            with self.subTest(days=days):
                with self.assertRaisesRegex(ValueError, "record_retention_days"):
                    Scheduler(role="scheduler", record_retention_days=days)

    def test_custom_datastore(self):
        node = Scheduler(
            role="scheduler",
            datastore_url="sqlite:///custom.db",
        )
        self.assertEqual(node.datastore_url, "sqlite:///custom.db")

    async def test_missing_postgres_driver_explains_extra_and_url(self):
        for driver in ("psycopg", "psycopg2"):
            with self.subTest(driver=driver):
                node = Scheduler(role="scheduler", datastore_url="postgresql+psycopg://user:private-value@database/maestro")
                with patch.object(package, "SQLAlchemyJobStore", side_effect=ModuleNotFoundError(name=driver)):
                    with self.assertRaises(ImportError) as raised:
                        async with node.start():
                            self.fail("Missing driver must prevent startup")
                message = str(raised.exception)
                self.assertIn("ap-maestro[postgres]", message)
                self.assertIn("postgresql+psycopg://", message)
                self.assertIn("provided separately", message)
                self.assertNotIn("private-value", message)
                self.assertIsNone(node._execution_store)

    async def test_unrelated_missing_module_error_is_preserved(self):
        error = ModuleNotFoundError(name="unrelated_dependency")
        with patch.object(package, "SQLAlchemyJobStore", side_effect=error):
            with self.assertRaises(ModuleNotFoundError) as raised:
                async with self.node.start():
                    self.fail("Missing dependency must prevent startup")
        self.assertIs(raised.exception, error)

    def test_invalid_roles_are_rejected(self):
        for role in ("", None, "both"):
            with self.subTest(role=role):
                with self.assertRaisesRegex(ValueError, "role must be"):
                    Scheduler(role=role)

    def test_worker_requires_scheduler_url(self):
        with self.assertRaisesRegex(ValueError, "scheduler_url"):
            Scheduler(role="worker")

    async def test_scheduler_starts_and_shuts_down(self):
        engine = self._engine()
        node = Scheduler(
            role="scheduler",
            datastore_url="sqlite:///custom.db",
        )

        store = MagicMock()
        with (
            patch.object(
                package, "SQLAlchemyJobStore",
                return_value=store,
            ) as create_store,
            patch.object(
                package, "AsyncIOScheduler", return_value=engine
            ) as create_scheduler,
        ):
            async with node.start() as started:
                self.assertIs(started, node)
                self.assertIs(node.scheduler, engine)
                engine.start.assert_called_once_with()
                self.assertTrue(engine.running)

        create_store.assert_called_once_with(
            url="sqlite:///custom.db"
        )
        create_scheduler.assert_called_once_with(
            jobstores={"default": store},
            job_defaults={"misfire_grace_time": None},
        )
        engine.shutdown.assert_called_once_with(wait=True)
        self.assertFalse(engine.running)

    async def test_scheduler_cleans_up_after_application_error(self):
        engine = self._engine()

        with (
            patch.object(package, "SQLAlchemyJobStore"),
            patch.object(
                package, "AsyncIOScheduler", return_value=engine
            ),
        ):
            with self.assertRaisesRegex(
                RuntimeError, "application failed"
            ):
                async with Scheduler(role="scheduler").start():
                    raise RuntimeError("application failed")

        engine.shutdown.assert_called_once_with(wait=True)
        self.assertFalse(engine.running)

    async def test_scheduler_startup_error_propagates(self):
        engine = self._engine()
        engine.start.side_effect = RuntimeError("startup failed")
        store = MagicMock()

        with (
            patch.object(
                package, "SQLAlchemyJobStore", return_value=store
            ),
            patch.object(
                package, "AsyncIOScheduler", return_value=engine
            ),
        ):
            with self.assertRaisesRegex(
                RuntimeError, "startup failed"
            ):
                async with Scheduler(role="scheduler").start():
                    self.fail("Startup should have failed")

        store.shutdown.assert_called_once_with()
        engine.shutdown.assert_not_called()

    async def test_worker_cancels_cleanly_without_opening_datastore(self):
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def receive(url, handle_message, worker_id=None, api_token=None, send_timeout=5):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        node = Scheduler(
            role="worker",
            scheduler_url="ws://scheduler:8000/scheduler/signals",
        )

        with (
            patch.object(worker, "main", side_effect=receive) as run_worker,
            patch.object(package, "SQLAlchemyJobStore") as create_store,
        ):
            async with node.start():
                await asyncio.wait_for(started.wait(), timeout=1)

            self.assertTrue(stopped.is_set())
            self.assertIsNone(node.scheduler)
            create_store.assert_not_called()
            run_worker.assert_awaited_once_with(
                node.scheduler_url,
                node.handle_message,
                worker_id=node.worker_id,
                api_token="test-only-token",
                send_timeout=node.send_timeout,
            )

    async def test_broadcast_without_connections_completes(self):
        await asyncio.wait_for(
            self.node.broadcast({"event": "heartbeat"}), timeout=1
        )

    async def test_failed_connection_does_not_prevent_delivery(self):
        healthy = AsyncMock()
        failed = AsyncMock()
        failed.send_json.side_effect = OSError("disconnected")
        self.connections.update((healthy, failed))
        self.node.workers.update({
            "healthy": healthy,
            "failed": failed,
        })
        message = {"event": "heartbeat"}

        await self.node.broadcast(message)

        healthy.send_json.assert_awaited_once_with(message)
        self.assertIn(healthy, self.connections)
        self.assertNotIn(failed, self.connections)

    async def test_websocket_disconnect_removes_connection(self):
        websocket = AsyncMock()
        websocket.receive_json.side_effect = [
            {"event": "worker.ready", "worker": "worker-1"},
            WebSocketDisconnect(),
        ]

        with patch.object(
            self.node,
            "handle_worker_disconnected",
            new_callable=AsyncMock,
        ) as disconnected:
            await self.node.signals(websocket)

        websocket.accept.assert_awaited_once()
        disconnected.assert_awaited_once_with(
            "worker-1", "WebSocket closed (1000)"
        )
        self.assertNotIn(websocket, self.connections)
        self.assertEqual(self.node.workers, {})

    async def test_invalid_message_removes_connection(self):
        websocket = AsyncMock()
        websocket.receive_json.side_effect = ValueError("invalid JSON")

        with self.assertRaisesRegex(ValueError, "invalid JSON"):
            await self.node.signals(websocket)

        self.assertNotIn(websocket, self.connections)

    async def test_worker_registers_and_receives_messages(self):
        for argument in (None, "ws://explicit/signals"):
            with self.subTest(argument=argument):
                websocket = MagicMock()
                websocket.send = AsyncMock()
                websocket.__aiter__.return_value = ["heartbeat"]
                connector = MagicMock()
                connector.__aiter__.return_value = [websocket]

                with (
                    patch.dict(
                        "os.environ",
                        {"SCHEDULER_URL": "ws://environment/signals"},
                    ),
                    patch.object(
                        worker, "connect", return_value=connector
                    ) as connect,
                    patch.object(
                        worker.socket, "gethostname", return_value="worker-1"
                    ),
                    patch("builtins.print") as output,
                ):
                    await worker.main(argument)

                connect.assert_called_once_with(
                    argument or "ws://environment/signals",
                    additional_headers={
                        "Authorization": "Bearer test-only-token"
                    },
                )
                registration = json.loads(
                    websocket.send.await_args.args[0]
                )
                self.assertEqual(
                    registration,
                    {
                        "event": "worker.ready", "worker": "worker-1",
                        "capabilities": ["dispatch.v1", "dispatch.v2"],
                    },
                )
                output.assert_called_once_with(
                    "Received: heartbeat", flush=True
                )

    async def test_worker_tries_next_connection_after_disconnect(self):
        disconnected = MagicMock()
        disconnected.send = AsyncMock(
            side_effect=ConnectionClosed(None, None)
        )
        connected = MagicMock()
        connected.send = AsyncMock()
        connected.__aiter__.return_value = ["heartbeat"]
        connector = MagicMock()
        connector.__aiter__.return_value = [disconnected, connected]

        with (
            patch.object(worker, "connect", return_value=connector),
            patch("builtins.print") as output,
        ):
            await worker.main("ws://scheduler/signals")

        connected.send.assert_awaited_once()
        output.assert_called_once_with("Received: heartbeat", flush=True)

    def test_instances_have_separate_routers_and_connections(self):
        other = Scheduler(role="scheduler")
        self.assertIsNot(self.node.router, other.router)
        self.assertIsNot(self.node.connections, other.connections)

    def test_worker_cannot_start_server(self):
        with self.assertRaisesRegex(ValueError, "only schedulers"):
            Scheduler(
                role="worker",
                scheduler_url="ws://scheduler/signals",
                serve=True,
            )

    def test_send_timeout_must_be_positive(self):
        for timeout in (0, -1):
            with self.subTest(timeout=timeout):
                with self.assertRaisesRegex(ValueError, "positive"):
                    Scheduler(role="scheduler", send_timeout=timeout)

    async def test_broadcast_does_not_reach_another_instance(self):
        other = Scheduler(role="scheduler")
        client = AsyncMock()
        other.connections.add(client)
        other.workers["other"] = client

        await self.node.broadcast({"event": "heartbeat"})

        client.send_json.assert_not_awaited()

    async def test_stalled_connection_is_removed(self):
        cancelled = asyncio.Event()

        async def stall(message):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        stalled = AsyncMock()
        stalled.send_json.side_effect = stall
        healthy = AsyncMock()
        self.node.send_timeout = 0.01
        self.connections.update((stalled, healthy))
        self.node.workers.update({
            "stalled": stalled,
            "healthy": healthy,
        })
        message = {"event": "heartbeat"}

        await asyncio.wait_for(
            self.node.broadcast(message), timeout=1
        )

        healthy.send_json.assert_awaited_once_with(message)
        self.assertTrue(cancelled.is_set())
        self.assertNotIn(stalled, self.connections)
        self.assertIn(healthy, self.connections)

    async def test_worker_dispatches_decoded_message_to_handler(self):
        websocket = MagicMock()
        websocket.send = AsyncMock()
        websocket.__aiter__.return_value = [
            '{"event":"reports.requested","report_id":42}'
        ]
        connector = MagicMock()
        connector.__aiter__.return_value = [websocket]
        handler = AsyncMock()

        with patch.object(worker, "connect", return_value=connector):
            await worker.main("ws://scheduler/signals", handler)

        handler.assert_awaited_once_with({
            "event": "reports.requested",
            "report_id": 42,
        })

    async def test_worker_handler_error_propagates_immediately(self):
        node = Scheduler(
            role="worker",
            scheduler_url="ws://scheduler/signals",
        )

        async def fail(url, handle_message, worker_id=None, api_token=None, send_timeout=5):
            await handle_message({"event": "heartbeat"})

        node.handle_message = AsyncMock(
            side_effect=RuntimeError("handler failed")
        )

        with patch.object(worker, "main", side_effect=fail):
            with self.assertRaises(ExceptionGroup) as caught:
                async with node.start():
                    await asyncio.wait_for(
                        asyncio.Event().wait(), timeout=1
                    )

        self.assertIsInstance(
            caught.exception.exceptions[0], RuntimeError
        )
        self.assertEqual(
            str(caught.exception.exceptions[0]), "handler failed"
        )

    async def test_worker_unexpected_exit_is_reported(self):
        node = Scheduler(
            role="worker",
            scheduler_url="ws://scheduler/signals",
        )

        with patch.object(worker, "main", new_callable=AsyncMock):
            with self.assertRaises(ExceptionGroup) as caught:
                async with node.start():
                    await asyncio.wait_for(
                        asyncio.Event().wait(), timeout=1
                    )

        self.assertEqual(
            str(caught.exception.exceptions[0]),
            "Worker stopped unexpectedly",
        )

    async def test_standalone_server_starts_and_stops(self):
        server = MagicMock()
        server.started = False
        server.should_exit = False

        async def serve():
            server.started = True
            while not server.should_exit:
                await asyncio.sleep(0)

        server.serve = AsyncMock(side_effect=serve)
        engine = self._engine()
        node = Scheduler(
            role="scheduler",
            serve=True,
            host="127.0.0.1",
            port=8123,
        )

        with (
            patch.object(package, "SQLAlchemyJobStore"),
            patch.object(package, "AsyncIOScheduler", return_value=engine),
            patch.object(package, "_Server", return_value=server),
            patch.object(package.uvicorn, "Config") as config,
        ):
            async with node.start():
                self.assertTrue(server.started)

        self.assertTrue(server.should_exit)
        server.serve.assert_awaited_once()
        self.assertEqual(config.call_args.kwargs["host"], "127.0.0.1")
        self.assertEqual(config.call_args.kwargs["port"], 8123)

    async def test_embedded_scheduler_does_not_start_server(self):
        engine = self._engine()

        with (
            patch.object(package, "SQLAlchemyJobStore"),
            patch.object(package, "AsyncIOScheduler", return_value=engine),
            patch.object(package, "_Server") as server,
        ):
            async with self.node.start():
                server.assert_not_called()

    async def test_standalone_startup_failure_propagates(self):
        server = MagicMock()
        server.started = False
        server.serve = AsyncMock(
            side_effect=RuntimeError("server failed")
        )
        engine = self._engine()

        with (
            patch.object(package, "SQLAlchemyJobStore"),
            patch.object(package, "AsyncIOScheduler", return_value=engine),
            patch.object(package, "_Server", return_value=server),
        ):
            with self.assertRaises(ExceptionGroup):
                async with Scheduler(
                    role="scheduler", serve=True
                ).start():
                    self.fail("Server startup should have failed")

    def test_default_scheduler_port(self):
        with patch.dict("os.environ", {}, clear=True):
            node = Scheduler(role="scheduler")
        self.assertEqual(node.port, 8000)

    def test_scheduler_port_from_environment(self):
        with patch.dict("os.environ", {"SCHEDULER_PORT": "9000"}):
            node = Scheduler(role="scheduler")
        self.assertEqual(node.port, 9000)

    def test_explicit_scheduler_port_overrides_environment(self):
        with patch.dict("os.environ", {"SCHEDULER_PORT": "9000"}):
            node = Scheduler(role="scheduler", port=9100)
        self.assertEqual(node.port, 9100)
