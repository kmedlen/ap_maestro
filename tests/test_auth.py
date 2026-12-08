import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import FastAPI

import ap_maestro as package
from ap_maestro import Scheduler, worker
import main as demo


class AuthenticationTests(unittest.IsolatedAsyncioTestCase):
    def _app(self, api_token="test-only-token"):
        node = Scheduler(role="scheduler", api_token=api_token)
        app = FastAPI()

        @node.router.get("/status")
        async def status():
            return {"ok": True}

        @app.get("/public")
        async def public():
            return {"public": True}

        app.include_router(node.router, prefix="/scheduler")
        return node, app

    async def _call(
        self,
        app,
        path="/scheduler/status",
        authorization=None,
        kind="http",
        method="GET",
    ):
        headers = [(b"host", b"test")]
        if authorization is not None:
            headers.append(
                (b"authorization", authorization.encode("utf-8"))
            )

        scope = {
            "type": kind,
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "scheme": "ws" if kind == "websocket" else "http",
            "method": method,
            "path": path,
            "raw_path": path.encode(),
            "root_path": "",
            "query_string": b"",
            "headers": headers,
            "server": ("test", 80),
            "client": ("127.0.0.1", 12345),
            "subprotocols": [],
        }
        if kind == "websocket":
            events = [
                {"type": "websocket.connect"},
                {
                    "type": "websocket.receive",
                    "text": json.dumps({
                        "event": "worker.ready",
                        "worker": "worker-1",
                    }),
                },
                {
                    "type": "websocket.disconnect",
                    "code": 1000,
                    "reason": "",
                },
            ]
        else:
            events = [{
                "type": "http.request",
                "body": b"",
                "more_body": False,
            }]

        sent = []

        async def send(message):
            sent.append(message)

        await app(scope, AsyncMock(side_effect=events), send)
        return sent

    async def test_http_accepts_only_valid_bearer_token(self):
        node, app = self._app()

        for authorization, expected in (
            (None, 401),
            ("Bearer incorrect", 401),
            ("Basic test-only-token", 401),
            ("Bearer test-only-token", 200),
            ("bearer test-only-token", 200),
        ):
            with self.subTest(authorization=authorization):
                messages = await self._call(
                    app, authorization=authorization
                )
                self.assertEqual(messages[0]["status"], expected)
                if expected == 401:
                    self.assertEqual(
                        dict(messages[0]["headers"])[
                            b"www-authenticate"
                        ],
                        b"Bearer",
                    )
                body = b"".join(
                    message.get("body", b"")
                    for message in messages
                )
                self.assertNotIn(b"test-only-token", body)

    async def test_all_demo_operations_require_authentication(self):
        app = FastAPI()
        app.include_router(demo.node.router, prefix="/scheduler")

        with patch.object(
            demo.node, "_api_token", "test-only-token"
        ):
            for path, method in (
                ("/scheduler/health", "GET"),
                ("/scheduler/upgrades", "GET"),
                ("/scheduler/upgrades", "POST"),
                ("/scheduler/upgrades/f0efc040-6d69-4f57-8655-e3d75625e639", "GET"),
                ("/scheduler/samus", "GET"),
                ("/scheduler/reports", "GET"),
                ("/scheduler/schedules", "GET"),
                ("/scheduler/collections", "POST"),
                (
                    "/scheduler/collections/"
                    "f0efc040-6d69-4f57-8655-e3d75625e639/executions",
                    "GET",
                ),
            ):
                with self.subTest(path=path):
                    messages = await self._call(
                        app, path=path, method=method
                    )
                    self.assertEqual(messages[0]["status"], 401)

    async def test_websocket_authenticates_before_registration(self):
        for authorization, accepted in (
            (None, False),
            ("Bearer incorrect", False),
            ("Bearer test-only-token", True),
        ):
            with self.subTest(authorization=authorization):
                node, app = self._app()
                node.handle_worker_disconnected = AsyncMock()

                messages = await self._call(
                    app,
                    path="/scheduler/signals",
                    authorization=authorization,
                    kind="websocket",
                )

                if accepted:
                    self.assertEqual(
                        messages[0]["type"], "websocket.accept"
                    )
                    node.handle_worker_disconnected.assert_awaited_once()
                else:
                    self.assertEqual(
                        messages[0]["type"], "websocket.close"
                    )
                    self.assertEqual(messages[0]["code"], 1008)
                    node.handle_worker_disconnected.assert_not_awaited()

                self.assertEqual(node.workers, {})

    async def test_start_requires_token_before_opening_resources(self):
        with (
            patch.dict("os.environ", {}, clear=True),
            patch.object(package, "SQLAlchemyJobStore") as store,
            patch.object(package, "_Server") as server,
            patch.object(worker, "connect") as connect,
        ):
            for role in ("scheduler", "worker"):
                for token in (None, "", "   ", 42):
                    with self.subTest(role=role, token=token):
                        node = Scheduler(
                            role=role,
                            scheduler_url=(
                                "ws://scheduler/signals"
                                if role == "worker"
                                else None
                            ),
                            api_token=token,
                        )
                        with self.assertRaisesRegex(
                            ValueError, "API token is required"
                        ):
                            async with node.start():
                                self.fail("Startup should fail")

            store.assert_not_called()
            server.assert_not_called()
            connect.assert_not_called()

    async def test_raw_worker_requires_token_before_connecting(self):
        with (
            patch.dict("os.environ", {}, clear=True),
            patch.object(worker, "connect") as connect,
        ):
            with self.assertRaisesRegex(
                ValueError, "API token is required"
            ):
                await worker.main("ws://scheduler/signals")
            connect.assert_not_called()

    async def test_environment_token_and_explicit_override(self):
        with patch.dict(
            "os.environ",
            {"AP_MAESTRO_API_TOKEN": "environment-test-token"},
        ):
            node, app = self._app(api_token=None)
            messages = await self._call(
                app,
                authorization="Bearer environment-test-token",
            )
            self.assertEqual(messages[0]["status"], 200)

            node, app = self._app(api_token="explicit-test-token")
            messages = await self._call(
                app,
                authorization="Bearer explicit-test-token",
            )
            self.assertEqual(messages[0]["status"], 200)
            messages = await self._call(
                app,
                authorization="Bearer environment-test-token",
            )
            self.assertEqual(messages[0]["status"], 401)

    async def test_worker_passes_token_in_header(self):
        connector = AsyncMock()
        connector.__aiter__.return_value = []

        with patch.object(
            worker, "connect", return_value=connector
        ) as connect:
            await worker.main(
                "ws://scheduler/signals",
                api_token="explicit-test-token",
            )

        connect.assert_called_once_with(
            "ws://scheduler/signals",
            additional_headers={
                "Authorization": "Bearer explicit-test-token"
            },
        )

    async def test_host_application_routes_are_unchanged(self):
        node, app = self._app()
        messages = await self._call(app, path="/public")
        self.assertEqual(messages[0]["status"], 200)

    def test_openapi_exposes_bearer_authorization(self):
        node, app = self._app()
        schema = app.openapi()
        self.assertEqual(
            schema["components"]["securitySchemes"][
                "APMaestroToken"
            ],
            {"type": "http", "scheme": "bearer"},
        )
        self.assertEqual(
            schema["paths"]["/scheduler/status"]["get"][
                "security"
            ],
            [{"APMaestroToken": []}],
        )

    async def test_upgrade_api_contract_and_unknown_workflow(self):
        workflow_id = "f0efc040-6d69-4f57-8655-e3d75625e639"
        run = {
            "workflow_id": workflow_id, "status": "queued", "stage": 0,
            "current_step": "apply", "waiting_for": None, "results": {},
            "error": None, "notification_status": "pending", "observer_dispatch_id": None,
            "created_at": "2026-12-08T12:00:00Z", "updated_at": "2026-12-08T12:00:00Z",
        }
        workflows = MagicMock()
        workflows.create.return_value = run
        workflows.inspect = AsyncMock(return_value={**run, "dispatches": {"apply": None, "explain": None, "complete": None}, "observer_dispatch": None})
        workflows.list.return_value = [run]
        workflows.profile.return_value = {"profile": None, "workflow_id": None, "applied_at": None}
        app = FastAPI()
        app.include_router(demo.node.router, prefix="/scheduler")
        with patch.object(demo.node, "_api_token", "test-token"), patch.object(demo, "ready", True), patch.object(demo, "workflows", workflows):
            response = await self._call(app, "/scheduler/upgrades", authorization="Bearer test-token", method="POST")
            self.assertEqual(response[0]["status"], 202)
            self.assertEqual(json.loads(response[1]["body"])["workflow_id"], workflow_id)
            response = await self._call(app, "/scheduler/upgrades", authorization="Bearer test-token")
            self.assertEqual(response[0]["status"], 200)
            self.assertEqual(json.loads(response[1]["body"])[0]["status"], "queued")
            response = await self._call(app, "/scheduler/samus", authorization="Bearer test-token")
            self.assertEqual(response[0]["status"], 200)
            self.assertIsNone(json.loads(response[1]["body"])["profile"])
            workflows.inspect.return_value = None
            response = await self._call(app, "/scheduler/upgrades/" + workflow_id, authorization="Bearer test-token")
            self.assertEqual(response[0]["status"], 404)

    async def test_collection_execution_endpoint_contract(self):
        collection_id = "f0efc040-6d69-4f57-8655-e3d75625e639"
        record = {
            "message_id": collection_id,
            "payload": {"event": "snapshot.requested"},
            "created_at": "2026-12-07T12:00:00Z",
            "executions": [{
                "worker_id": "worker-1", "status": "completed", "attempts": 1,
                "result": {"report_path": "/reports/one.json"}, "error": None,
                "updated_at": "2026-12-07T12:00:01Z",
            }],
        }
        app = FastAPI()
        app.include_router(demo.node.router, prefix="/scheduler")
        path = "/scheduler/collections/" + collection_id + "/executions"
        with (
            patch.object(demo.node, "_api_token", "test-only-token"),
            patch.object(demo.node, "get_dispatch", new_callable=AsyncMock) as read,
        ):
            read.return_value = record
            response = await self._call(app, path=path, authorization="Bearer test-only-token")
            self.assertEqual(response[0]["status"], 200)
            body = b"".join(item.get("body", b"") for item in response)
            self.assertEqual(json.loads(body), record)
            read.assert_awaited_once_with(collection_id)
            read.return_value = None
            response = await self._call(app, path=path, authorization="Bearer test-only-token")
            self.assertEqual(response[0]["status"], 404)
            read.reset_mock()
            response = await self._call(app, path="/scheduler/collections/invalid/executions", authorization="Bearer test-only-token")
            self.assertEqual(response[0]["status"], 422)
            read.assert_not_awaited()
        contract = app.openapi()["paths"]["/scheduler/collections/{collection_id}/executions"]["get"]
        self.assertTrue({"200", "401", "404", "422"}.issubset(contract["responses"]))
        self.assertEqual(contract["responses"]["200"]["content"]["application/json"]["schema"]["$ref"], "#/components/schemas/DispatchRecord")

    async def test_retry_inspection_fields_are_optional_and_typed(self):
        collection_id = "f0efc040-6d69-4f57-8655-e3d75625e639"
        record = {
            "message_id": collection_id, "payload": {"key": "stable"},
            "created_at": "2026-12-07T12:00:00Z",
            "retry_policy": {"max_attempts": 3, "retry_delay": 5.0, "idempotent": True, "retry_unknown": False},
            "executions": [{
                "worker_id": "worker-1", "status": "failed", "attempts": 3,
                "result": None, "error": "permanent failure",
                "updated_at": "2026-12-07T12:00:10Z",
                "retry_state": "exhausted", "next_retry_at": None,
                "attempt_history": [{
                    "attempt_number": 3, "attempt_id": "unique-attempt",
                    "status": "failed", "result": None, "error": "permanent failure",
                    "started_at": "2026-12-07T12:00:09Z", "finished_at": "2026-12-07T12:00:10Z",
                }],
            }],
        }
        app = FastAPI()
        app.include_router(demo.node.router, prefix="/scheduler")
        with (
            patch.object(demo.node, "_api_token", "test-only-token"),
            patch.object(demo.node, "get_dispatch", new_callable=AsyncMock, return_value=record),
        ):
            response = await self._call(app, path="/scheduler/collections/" + collection_id + "/executions", authorization="Bearer test-only-token")
        self.assertEqual(response[0]["status"], 200)
        body = b"".join(item.get("body", b"") for item in response)
        self.assertEqual(json.loads(body), record)
        schema = app.openapi()["components"]["schemas"]
        self.assertIn("RetryPolicy", schema)
        self.assertIn("ExecutionAttempt", schema)

    async def test_deadline_inspection_fields_are_optional_and_typed(self):
        collection_id = "f0efc040-6d69-4f57-8655-e3d75625e639"
        attempt = {
            "attempt_number": 1, "attempt_id": "deadline-attempt", "status": "unknown",
            "result": None, "error": "Execution deadline exceeded",
            "started_at": "2026-12-07T12:00:00Z", "finished_at": "2026-12-07T12:00:06Z",
            "deadline_at": "2026-12-07T12:00:05Z", "timed_out_at": "2026-12-07T12:00:06Z",
        }
        record = {
            "message_id": collection_id, "payload": {"key": "stable"},
            "created_at": "2026-12-07T12:00:00Z", "execution_timeout": 5.0,
            "retry_policy": {"max_attempts": 1, "retry_delay": 5.0, "idempotent": False, "retry_unknown": False},
            "executions": [{
                "worker_id": "worker-1", "status": "unknown", "attempts": 1,
                "result": None, "error": "Execution deadline exceeded",
                "updated_at": "2026-12-07T12:00:06Z", "retry_state": "not_retryable",
                "next_retry_at": None, "attempt_history": [attempt],
                "deadline_at": attempt["deadline_at"], "timed_out_at": attempt["timed_out_at"],
            }],
        }
        app = FastAPI()
        app.include_router(demo.node.router, prefix="/scheduler")
        with (
            patch.object(demo.node, "_api_token", "test-only-token"),
            patch.object(demo.node, "get_dispatch", new_callable=AsyncMock, return_value=record),
        ):
            response = await self._call(app, path="/scheduler/collections/" + collection_id + "/executions", authorization="Bearer test-only-token")
        self.assertEqual(response[0]["status"], 200)
        body = b"".join(item.get("body", b"") for item in response)
        self.assertEqual(json.loads(body), record)
        schemas = app.openapi()["components"]["schemas"]
        self.assertIn("execution_timeout", schemas["DispatchRecord"]["properties"])
        self.assertIn("timed_out_at", schemas["ExecutionAttempt"]["properties"])
