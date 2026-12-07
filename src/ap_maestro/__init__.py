import asyncio
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
import logging
import os
import secrets
import socket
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
        self.scheduler = None
        self.connections = set()
        self.worker_id = worker_id or socket.gethostname()
        self.workers = {}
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
            self.connections.add(websocket)
            logger.info("Worker %s connected", worker_id)

            while True:
                message = await websocket.receive_json()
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
            store = SQLAlchemyJobStore(url=self.datastore_url)
            try:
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
                store.shutdown()
                raise

            try:
                if self.serve:
                    async with self._serve():
                        yield self
                else:
                    yield self
            finally:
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
