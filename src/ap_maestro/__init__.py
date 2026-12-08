import asyncio
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import logging
import math
import os
import secrets
import socket
from time import monotonic
from uuid import uuid4

from apscheduler.events import EVENT_SCHEDULER_SHUTDOWN
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    WebSocket,
    WebSocketDisconnect,
    WebSocketException,
)
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.requests import HTTPConnection
import uvicorn

from .executions import ExecutionStore


logger = logging.getLogger(__name__)


@dataclass
class BroadcastResult:
    message_id: str
    sent_to: list[str] = field(default_factory=list)
    failed_for: dict[str, str] = field(default_factory=dict)


class _Bearer(HTTPBearer):
    async def __call__(self, connection: HTTPConnection):
        return await super().__call__(connection)


class _Server(uvicorn.Server):
    def capture_signals(self):
        return nullcontext()

    async def serve(self, sockets=None):
        try:
            await super().serve(sockets=sockets)
        except SystemExit as exc:
            raise RuntimeError("Server startup failed") from exc
        except asyncio.CancelledError:
            if self.started:
                await self.shutdown(sockets=sockets)
            raise

        if not self.should_exit:
            raise RuntimeError("Server stopped unexpectedly")


class Scheduler:
    def __init__(
        self,
        role,
        datastore_url="sqlite:///scheduler.db",
        scheduler_url=None,
        serve=False,
        host="0.0.0.0",
        port=None,
        send_timeout=5,
        worker_id=None,
        api_token=None,
        record_retention_days=7,
    ):
        if role not in ("scheduler", "worker"):
            raise ValueError("role must be 'scheduler' or 'worker'")
        if role == "worker" and not scheduler_url:
            raise ValueError("workers require scheduler_url")
        if serve and role != "scheduler":
            raise ValueError("only schedulers can serve")
        if send_timeout <= 0:
            raise ValueError("send_timeout must be positive")
        if worker_id is not None and (
            not isinstance(worker_id, str) or not worker_id.strip()
        ):
            raise ValueError("worker_id must be a nonempty string")

        if record_retention_days is not None:
            if (
                isinstance(record_retention_days, bool)
                or not isinstance(record_retention_days, int)
                or record_retention_days <= 0
            ):
                raise ValueError("record_retention_days must be a positive integer or None")
            try:
                datetime.now(timezone.utc) - timedelta(days=record_retention_days)
            except OverflowError as exc:
                raise ValueError("record_retention_days is too large") from exc

        self.role = role
        self.datastore_url = datastore_url
        self.scheduler_url = scheduler_url
        self.serve = serve
        self.host = host
        self.port = (
            int(os.environ.get("SCHEDULER_PORT", "8000"))
            if port is None
            else port
        )
        self.send_timeout = send_timeout
        self.record_retention_days = record_retention_days
        self.scheduler = None
        self.connections = set()
        self.worker_id = worker_id or socket.gethostname()
        self.workers = {}
        self._worker_sessions = {}
        self._dispatch_workers = set()
        self._retry_workers = set()
        self._execution_store = None
        self._api_token = (
            os.environ.get("AP_MAESTRO_API_TOKEN")
            if api_token is None
            else api_token
        )
        self.router = APIRouter(
            dependencies=[Depends(self._authenticate)],
            responses={
                401: {"description": "Missing or invalid API token"}
            },
        )
        self.router.add_api_websocket_route("/signals", self.signals)

    async def _authenticate(
        self,
        connection: HTTPConnection,
        credentials: HTTPAuthorizationCredentials | None = Depends(
            _Bearer(auto_error=False, scheme_name="APMaestroToken")
        ),
    ):
        valid = (
            isinstance(self._api_token, str)
            and bool(self._api_token.strip())
            and credentials is not None
            and secrets.compare_digest(
                credentials.credentials.encode("utf-8"),
                self._api_token.encode("utf-8"),
            )
        )
        if valid:
            return

        if connection.scope["type"] == "websocket":
            raise WebSocketException(
                code=1008,
                reason="Invalid or missing API token",
            )

        raise HTTPException(
            status_code=401,
            detail="Invalid or missing API token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    async def broadcast(self, message, *, message_id=None):
        outcome = BroadcastResult(
            message_id=(
                str(message_id)
                if message_id is not None
                else str(uuid4())
            )
        )
        clients = tuple(self.workers.items())
        results = await asyncio.gather(
            *(
                asyncio.wait_for(
                    websocket.send_json(message),
                    timeout=self.send_timeout,
                )
                for worker_id, websocket in clients
            ),
            return_exceptions=True,
        )

        failures = []
        for (worker_id, websocket), result in zip(clients, results):
            if isinstance(result, Exception):
                reason = str(result) or type(result).__name__
                outcome.failed_for[worker_id] = reason
                failures.append((worker_id, websocket, reason))
            else:
                outcome.sent_to.append(worker_id)

        await asyncio.gather(*(
            self._disconnect(
                worker_id, websocket, reason, close=True
            )
            for worker_id, websocket, reason in failures
        ))
        for worker_id, websocket, reason in failures:
            await self._notify(
                self.handle_delivery_failed,
                worker_id,
                outcome.message_id,
                reason,
            )

        return outcome

    async def dispatch(
        self, message, *, message_id=None, max_attempts=1, retry_delay=5,
        idempotent=False, retry_unknown=False, execution_timeout=None, worker_ids=None,
    ):
        if (
            self.role != "scheduler" or self._execution_store is None
            or self.scheduler is None or not self.scheduler.running
        ):
            raise RuntimeError("dispatch requires a running scheduler")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        if (
            isinstance(retry_delay, bool) or not isinstance(retry_delay, (int, float))
            or not math.isfinite(retry_delay) or retry_delay <= 0
        ):
            raise ValueError("retry_delay must be positive and finite")
        if not isinstance(idempotent, bool) or not isinstance(retry_unknown, bool):
            raise ValueError("idempotent and retry_unknown must be booleans")
        if max_attempts > 1 and not idempotent:
            raise ValueError("retries require idempotent=True")
        if execution_timeout is not None:
            try:
                if (
                    isinstance(execution_timeout, bool)
                    or not isinstance(execution_timeout, (int, float))
                    or not math.isfinite(execution_timeout) or execution_timeout <= 0
                ):
                    raise ValueError
                datetime.now(timezone.utc) + timedelta(seconds=execution_timeout)
            except (OverflowError, ValueError):
                raise ValueError(
                    "execution_timeout must be positive, finite and representable"
                ) from None
        retry_policy = None if max_attempts == 1 and execution_timeout is None else {
            "max_attempts": max_attempts, "retry_delay": retry_delay,
            "idempotent": idempotent, "retry_unknown": retry_unknown,
        }
        capable = self._retry_workers if retry_policy else self._dispatch_workers
        message_id = str(uuid4()) if message_id is None else str(message_id)
        if not message_id.strip():
            raise ValueError("message_id must be nonempty")
        payload_json = json.dumps(message, allow_nan=False)
        payload = json.loads(payload_json)
        if worker_ids is None:
            clients = tuple(self.workers.items())
        else:
            if (
                not isinstance(worker_ids, (list, tuple)) or not worker_ids
                or any(not isinstance(worker_id, str) or not worker_id.strip() for worker_id in worker_ids)
                or len(set(worker_ids)) != len(worker_ids)
            ):
                raise ValueError("worker_ids must be a nonempty list or tuple of unique worker IDs")
            missing = [worker_id for worker_id in worker_ids if worker_id not in self.workers]
            if missing:
                raise ValueError("Workers are not connected: " + ", ".join(missing))
            clients = tuple((worker_id, self.workers[worker_id]) for worker_id in worker_ids)
        attempt_ids = self._execution_store.create(message_id, payload_json, [
            (
                worker_id, self._worker_sessions[worker_id],
                worker_id in capable,
            )
            for worker_id, websocket in clients
        ], retry_policy=retry_policy, execution_timeout=execution_timeout)
        outcome = BroadcastResult(message_id=message_id)
        supported = []
        for worker_id, websocket in clients:
            if worker_id in capable:
                supported.append((worker_id, websocket))
            else:
                outcome.failed_for[worker_id] = (
                    "Worker does not support dispatch.v2 deadlines"
                    if execution_timeout is not None else
                    "Worker does not support dispatch.v2 retries" if retry_policy
                    else "Worker does not support durable dispatch"
                )
        envelope = {
            "event": "ap_maestro.dispatch",
            "message_id": message_id,
            "payload": payload,
        }
        try:
            results = await asyncio.gather(*(
                asyncio.wait_for(
                    websocket.send_json(
                        {**envelope, "attempt_id": attempt_ids[worker_id]}
                        if retry_policy else envelope
                    ), timeout=self.send_timeout
                )
                for worker_id, websocket in supported
            ), return_exceptions=True)
            for (worker_id, websocket), result in zip(supported, results):
                if isinstance(result, BaseException):
                    reason = str(result) or type(result).__name__
                    outcome.failed_for[worker_id] = reason
                    await self._disconnect(
                        worker_id, websocket, reason, close=True
                    )
                else:
                    outcome.sent_to.append(worker_id)
            for worker_id, reason in outcome.failed_for.items():
                await self._notify(
                    self.handle_delivery_failed, worker_id, message_id, reason
                )
            return outcome
        except BaseException:
            try:
                self._execution_store.interrupt(
                    "Dispatch interrupted", message_id=message_id
                )
            except Exception:
                logger.exception("Failed to record interrupted dispatch")
            raise

    async def _retry_due(self):
        self._execution_store.expire_due()
        self._execution_store.reconcile_connections(self._worker_sessions.values())
        sends = []
        for retry in self._execution_store.due_retries():
            worker_id = retry["worker_id"]
            websocket = self.workers.get(worker_id)
            if websocket is None or worker_id not in self._retry_workers:
                continue
            try:
                envelope = self._execution_store.claim_retry(
                    retry["message_id"], worker_id, retry["attempt_number"],
                    self._worker_sessions[worker_id],
                )
            except Exception:
                logger.exception(
                    "Failed to save retry attempt for %s/%s",
                    retry["message_id"], worker_id,
                )
                continue
            if envelope is not None:
                sends.append((worker_id, websocket, envelope))
        results = await asyncio.gather(*(
            asyncio.wait_for(websocket.send_json(envelope), timeout=self.send_timeout)
            for worker_id, websocket, envelope in sends
        ), return_exceptions=True)
        for (worker_id, websocket, envelope), result in zip(sends, results):
            if isinstance(result, BaseException):
                reason = str(result) or type(result).__name__
                await self._disconnect(worker_id, websocket, reason, close=True)
                await self._notify(
                    self.handle_delivery_failed, worker_id, envelope["message_id"], reason
                )

    async def _retry_loop(self):
        next_cleanup = 0
        while True:
            try:
                await self._retry_due()
            except Exception:
                logger.exception("Durable retry processing failed")
            now = monotonic()
            if self.record_retention_days is not None and now >= next_cleanup:
                next_cleanup = now + 3600
                try:
                    cutoff = (datetime.now(timezone.utc) - timedelta(
                        days=self.record_retention_days
                    )).isoformat()
                    self._execution_store.purge(cutoff)
                except Exception:
                    logger.exception("Execution record cleanup failed")
            await asyncio.sleep(1)

    async def get_dispatch(self, message_id):
        if (
            self.role != "scheduler" or self._execution_store is None
            or self.scheduler is None or not self.scheduler.running
        ):
            raise RuntimeError("get_dispatch requires a running scheduler")
        return self._execution_store.read(str(message_id))

    async def _close_connection(self, websocket, code, reason):
        try:
            await asyncio.wait_for(
                websocket.close(code=code, reason=reason),
                timeout=self.send_timeout,
            )
        except Exception:
            logger.exception("Failed to close worker connection")

    async def _notify(self, callback, *args):
        try:
            await callback(*args)
        except Exception:
            logger.exception("Worker event hook failed")

    async def _disconnect(
        self, worker_id, websocket, reason, close=False
    ):
        if self.workers.get(worker_id) is not websocket:
            return

        del self.workers[worker_id]
        self.connections.discard(websocket)
        connection_id = self._worker_sessions.pop(worker_id, None)
        self._dispatch_workers.discard(worker_id)
        self._retry_workers.discard(worker_id)
        if self._execution_store is not None and connection_id is not None:
            try:
                self._execution_store.interrupt(
                    reason, connection_id=connection_id
                )
            except Exception:
                logger.exception("Failed to record worker disconnection")

        if close:
            await self._close_connection(
                websocket, 1011, "Delivery failed"
            )

        await self._notify(
            self.handle_worker_disconnected, worker_id, reason
        )

    async def signals(self, websocket: WebSocket):
        await websocket.accept()
        worker_id = None
        reason = "Connection closed"

        try:
            try:
                registration = await asyncio.wait_for(
                    websocket.receive_json(),
                    timeout=self.send_timeout,
                )
            except TimeoutError:
                logger.warning("Worker registration timed out")
                await self._close_connection(
                    websocket, 1008, "Registration timed out"
                )
                return

            if (
                not isinstance(registration, dict)
                or registration.get("event") != "worker.ready"
                or not isinstance(registration.get("worker"), str)
                or not registration["worker"].strip()
            ):
                logger.warning("Invalid worker registration")
                await self._close_connection(
                    websocket, 1008, "Invalid worker registration"
                )
                return

            candidate = registration["worker"]
            if candidate in self.workers:
                logger.warning(
                    "Rejected duplicate worker ID %s", candidate
                )
                await self._close_connection(
                    websocket, 1008, "Worker ID already connected"
                )
                return

            worker_id = candidate
            self.workers[worker_id] = websocket
            self._worker_sessions[worker_id] = str(uuid4())
            capabilities = registration.get("capabilities")
            if isinstance(capabilities, list) and "dispatch.v1" in capabilities:
                self._dispatch_workers.add(worker_id)
            if isinstance(capabilities, list) and "dispatch.v2" in capabilities:
                self._retry_workers.add(worker_id)
            self.connections.add(websocket)
            logger.info("Worker %s connected", worker_id)

            while True:
                message = await websocket.receive_json()
                if isinstance(message, dict) and message.get("event") in (
                    "ap_maestro.completed", "ap_maestro.failed"
                ):
                    if (
                        self._execution_store is None
                        or self.workers.get(worker_id) is not websocket
                    ):
                        continue
                    message_id = message.get("message_id")
                    failed = message["event"] == "ap_maestro.failed"
                    if (
                        not isinstance(message_id, str)
                        or not message_id.strip()
                        or (failed and not isinstance(message.get("error"), str))
                    ):
                        logger.warning("Invalid execution acknowledgement")
                        continue
                    self._execution_store.acknowledge(
                        message_id, worker_id,
                        self._worker_sessions[worker_id],
                        "failed" if failed else "completed",
                        result=None if failed else message.get("result"),
                        error=message["error"] if failed else None,
                        attempt_id=message.get("attempt_id"),
                    )
                logger.debug(
                    "Message received from worker %s", worker_id
                )
        except WebSocketDisconnect as exc:
            reason = f"WebSocket closed ({exc.code})"
            if exc.reason:
                reason += f": {exc.reason}"
        except Exception as exc:
            reason = str(exc) or type(exc).__name__
            raise
        finally:
            if worker_id is not None:
                await self._disconnect(
                    worker_id, websocket, reason
                )

    async def handle_worker_disconnected(self, worker_id, reason):
        logger.warning(
            "Worker %s disconnected: %s", worker_id, reason
        )

    async def handle_delivery_failed(
        self, worker_id, message_id, reason
    ):
        logger.error(
            "Message %s failed for worker %s: %s",
            message_id,
            worker_id,
            reason,
        )

    async def handle_message(self, message):
        print(f"Received: {message}", flush=True)

    async def _run_worker(self):
        from .worker import main

        await main(
            self.scheduler_url,
            self.handle_message,
            worker_id=self.worker_id,
            api_token=self._api_token,
            send_timeout=self.send_timeout,
        )
        raise RuntimeError("Worker stopped unexpectedly")

    @asynccontextmanager
    async def _serve(self):
        app = FastAPI()
        app.include_router(self.router, prefix="/scheduler")
        server = _Server(
            uvicorn.Config(
                app,
                host=self.host,
                port=self.port,
                lifespan="off",
                timeout_graceful_shutdown=self.send_timeout,
            )
        )

        async with asyncio.TaskGroup() as group:
            task = group.create_task(server.serve())
            try:
                while not server.started:
                    if task.done():
                        task.result()
                        raise RuntimeError("Server exited before startup")
                    await asyncio.sleep(0.01)
                yield
            finally:
                server.should_exit = True

    @asynccontextmanager
    async def start(self):
        if (
            not isinstance(self._api_token, str)
            or not self._api_token.strip()
        ):
            raise ValueError(
                "API token is required; set "
                "AP_MAESTRO_API_TOKEN or api_token"
            )
        if self.role == "scheduler":
            try:
                store = SQLAlchemyJobStore(url=self.datastore_url)
            except ModuleNotFoundError as exc:
                if exc.name in ("psycopg", "psycopg2"):
                    raise ImportError(
                        "PostgreSQL requires the postgres extra: install "
                        "'ap-maestro[postgres]' with uv, then use a "
                        "postgresql+psycopg:// datastore URL. "
                        "The PostgreSQL server must be provided separately."
                    ) from None
                raise
            try:
                execution_store = ExecutionStore(store.engine)
                execution_store.initialize()
                self._execution_store = execution_store
                scheduler = AsyncIOScheduler(
                    jobstores={"default": store},
                    job_defaults={"misfire_grace_time": None},
                )
                self.scheduler = scheduler
                stopped = asyncio.Event()
                scheduler.add_listener(
                    lambda event: stopped.set(),
                    EVENT_SCHEDULER_SHUTDOWN,
                )
                scheduler.start()
            except BaseException:
                self._execution_store = None
                store.shutdown()
                raise

            try:
                async with (self._serve() if self.serve else nullcontext()):
                    retry_task = asyncio.create_task(self._retry_loop())
                    try:
                        yield self
                    finally:
                        retry_task.cancel()
                        try:
                            await retry_task
                        except asyncio.CancelledError:
                            pass
            finally:
                try:
                    execution_store.interrupt(
                        "Scheduler stopped before acknowledgement"
                    )
                except Exception:
                    logger.exception("Failed to record scheduler shutdown")
                self._execution_store = None
                if scheduler.running:
                    scheduler.shutdown(wait=True)
                    await stopped.wait()
        else:
            async with asyncio.TaskGroup() as group:
                task = group.create_task(self._run_worker())
                try:
                    yield self
                finally:
                    task.cancel()
