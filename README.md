# AP Maestro

A Python package for a scheduler and connected workers.
Built with APScheduler 3.11.3, FastAPI, and WebSockets.

## Install

From this directory, using Python 3.11 or newer:

```sh
pip install .
```

The package is installed from this local project; it is not published to PyPI.

## API authentication

The scheduler and workers require a shared API token when started.
There is no default secret. Installing, importing, and constructing objects
do not start services.

Generate a random token:

```sh
export AP_MAESTRO_API_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
```

Supply the same value to the scheduler, workers, and authorized API clients.
Both roles read `AP_MAESTRO_API_TOKEN`. An explicit
`Scheduler(..., api_token=...)` argument takes precedence.

API clients send the token in the Authorization header:

```sh
curl -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  http://localhost:8000/scheduler/health
```

All HTTP operations and WebSocket connections on `node.router` require
authentication. Missing or incorrect HTTP credentials return 401.
Unauthorized WebSocket connections are rejected before registration.

The API documentation and OpenAPI schema remain public. In Swagger UI,
click Authorize and enter the token without the `Bearer` prefix.

This initial implementation uses one shared credential for all operations.
It does not provide separate administrator and worker permissions.
Unrelated routes in an embedding FastAPI application are unaffected.

Compose requires the token and passes it to both roles and its healthcheck.

Generate the token once and preserve it in deployment secret storage.
An exported variable lasts only for the current shell session.
In Kubernetes, inject it from a Secret or an external secrets manager.

Keep the token outside the scheduler database. Do not commit it, include it
in container images, or log it. Replacing the token requires updating all
components that use it.

Use HTTPS/WSS when transmitting the token outside the local demo.

## Roles and storage

```python
from ap_maestro import Scheduler

scheduler = Scheduler(role="scheduler")
worker = Scheduler(
    role="worker",
    scheduler_url="ws://localhost:8000/scheduler/signals",
)
```

The scheduler owns schedules and storage. Its default datastore is
`sqlite:///scheduler.db`, a file in the working directory.

Use `datastore_url` to choose the SQLite file. PostgreSQL support is planned
for a later release; SQLite will remain the default.
Workers use the scheduler's storage indirectly and do not open a database.

## Standalone scheduler

Set `serve=True` to start a background FastAPI server inside your process.
Installation and imports do not start services.

```python
import asyncio
from datetime import datetime, timezone

from apscheduler.triggers.interval import IntervalTrigger

from ap_maestro import Scheduler


node = Scheduler(
    role="scheduler",
    serve=True,
    host="0.0.0.0",
    port=8000,
)


async def heartbeat():
    await node.broadcast({"event": "heartbeat"})


async def main():
    async with node.start():
        node.scheduler.add_job(
            heartbeat,
            IntervalTrigger(seconds=5),
            id="heartbeat",
            replace_existing=True,
            next_run_time=datetime.now(timezone.utc),
        )
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
```

Run the file with Python. Workers connect to
`ws://localhost:8000/scheduler/signals`.

`start()` waits until the server is ready. Leaving the context stops the
server and scheduler. The host application owns process signal handling.

Use `serve=False`, the default, when attaching to an existing FastAPI server.

## Minimum scheduler example

Save as `example.py`:

```python
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from apscheduler.triggers.interval import IntervalTrigger
from fastapi import FastAPI

from ap_maestro import Scheduler


class MyScheduler(Scheduler):
    def __init__(self):
        super().__init__(
            role="scheduler",
            datastore_url="sqlite:///scheduler.db",
        )


node = MyScheduler()


async def heartbeat():
    await node.broadcast({"event": "heartbeat"})


@asynccontextmanager
async def lifespan(app):
    async with node.start():
        node.scheduler.add_job(
            heartbeat,
            IntervalTrigger(seconds=5),
            id="heartbeat",
            replace_existing=True,
            next_run_time=datetime.now(timezone.utc),
        )
        yield


app = FastAPI(lifespan=lifespan)
app.include_router(node.router, prefix="/scheduler")
```

Start the scheduler:

```sh
uvicorn example:app --host 0.0.0.0 --port 8000 --workers 1
```

For an existing FastAPI application, enter `node.start()` inside its
existing lifespan and include `node.router` on that application.

## Minimum worker example

Save as `example_worker.py`:

```python
import asyncio

from ap_maestro import Scheduler


class MyWorker(Scheduler):
    def __init__(self):
        super().__init__(
            role="worker",
            scheduler_url="ws://localhost:8000/scheduler/signals",
        )

    async def handle_message(self, message):
        if message["event"] == "heartbeat":
            print("Heartbeat received")


async def main():
    node = MyWorker()
    async with node.start():
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
```

Run it in another terminal:

```sh
python example_worker.py
```

The scheduler logs the worker’s registration. The worker calls your `handle_message()` method for each decoded JSON message.

## Docker demonstration

The demo runs one standalone scheduler and three SnapshotWorker instances.
It uses the installed package's `serve=True` mode and subclass handler API.

Start everything:

```sh
docker compose -p multi-scheduler-demo up --build -d
docker compose -p multi-scheduler-demo ps
docker compose -p multi-scheduler-demo logs -f
```

The scheduler requests snapshots every 30 seconds when workers are connected.
Each worker saves its own JSON report containing:

- Collection ID and worker ID
- Request and collection timestamps
- Python version, platform, and visible CPU count

The scheduler defaults to port 8000. Set `SCHEDULER_PORT` to choose another:

```sh
SCHEDULER_PORT=9000 docker compose -p multi-scheduler-demo up --build -d
```

Compose updates the scheduler listener, published port, worker URL, and
healthcheck together. API documentation is then at http://localhost:9000/docs.
The remaining examples use the default port 8000.

The package also reads `SCHEDULER_PORT` outside Docker. An explicit
`Scheduler(..., port=9100)` argument overrides the environment variable.
Workers need no inbound ports.

### Manual collection

Check readiness and the connected-worker count:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" http://localhost:8000/scheduler/health
```

Request snapshots from the currently connected workers:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" -X POST http://localhost:8000/scheduler/collections
```

The response is HTTP 202 with this shape:

```json
{
  "collection_id": "f0efc040-6d69-4f57-8655-e3d75625e639",
  "requested_at": "2026-12-04T00:00:00Z",
  "connected_workers": 3
}
```

HTTP 503 means no workers are connected. Retry after workers register.

HTTP 401 means the API token is missing or incorrect.

The count records connections when the broadcast began. Delivery and report
completion are best effort; HTTP 202 does not guarantee a report from every
worker.

### Inspect reports

List all saved reports:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" http://localhost:8000/scheduler/reports
```

Filter by the collection ID returned by the manual request:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" 'http://localhost:8000/scheduler/reports?collection_id=f0efc040-6d69-4f57-8655-e3d75625e639'
```

Reports arrive asynchronously. Repeat the GET request to inspect progress.
An empty array means no matching reports are saved yet; it can also mean an
unknown collection ID. An invalid UUID returns HTTP 422.

Inspect the schedule:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" http://localhost:8000/scheduler/schedules
```

### Scale and stop

Change the worker count:

```sh
docker compose -p multi-scheduler-demo up -d --scale worker=5
```

Stop the demo:

```sh
docker compose -p multi-scheduler-demo stop
```

The existing `scheduler-data` volume retains SQLite. The `demo-reports` volume
retains worker reports across container replacements. Reports accumulate
without automatic cleanup.

This demo shares report files through a Docker volume. That report-storage
arrangement is specific to the local demo; a Kubernetes deployment would
need storage accessible to its worker and scheduler Pods.

The scheduler's report mount is read-only. Workers write complete reports
using a temporary file followed by a rename.

## Unit tests

After installing the package, run:

```sh
python -B -m unittest discover -s tests -v
```

The tests replace database and network dependencies with test doubles.
They cover configuration, lifecycle cleanup, broadcasts, connection cleanup,
and the worker registration and receive loop.

## Connection health and delivery results

Workers register before receiving broadcasts. Their IDs default to hostname.
Set an explicit ID when multiple workers run on the same host:

```python
worker = Scheduler(
    role="worker",
    worker_id="reports-1",
    scheduler_url="ws://localhost:8000/scheduler/signals",
)
```

IDs must be unique among connected workers. Duplicate live IDs are rejected.
The default hostname may change when a container is replaced; configure an
explicit ID when identity must persist across replacements.

The existing WebSocket ping/pong mechanism detects unresponsive connections.
This measures connection responsiveness, not handler readiness or successful
work completion.

Inspect a broadcast's send results:

```python
result = await scheduler.broadcast(
    {"event": "reports.requested", "report_id": 42},
    message_id="report-request-42",
)

print(result.message_id)
print(result.sent_to)
print(result.failed_for)
```

`message_id` is generated when omitted. It is local reporting metadata and
does not modify the message payload.

`sent_to` contains IDs whose socket sends completed. `failed_for` maps worker
IDs to failure reasons. These results do not acknowledge receipt or completion.
Only workers registered when the broadcast begins are targeted. With no
registered workers, both collections are empty.

Failed sends remove and close the connection, allowing the worker's existing
reconnect loop to establish a fresh connection.

Schedulers can override these async hooks:

```python
class MyScheduler(Scheduler):
    async def handle_worker_disconnected(self, worker_id, reason):
        print(f"Worker {worker_id} disconnected: {reason}")

    async def handle_delivery_failed(
        self, worker_id, message_id, reason
    ):
        print(f"{message_id} failed for {worker_id}: {reason}")
```

The default hooks log disconnects and send failures through Python logging.
Connection registrations use INFO level. Configure logging in your application
to display INFO messages:

```python
import logging

logging.basicConfig(level=logging.INFO)
```

Hooks are awaited and should finish promptly. Hook exceptions are logged
without hiding broadcast results or interrupting other connection cleanup.
Applications can inspect the result and decide whether dependent work should
fail, alert, or continue.

## Migration from APScheduler 4 alpha

AP Maestro now uses APScheduler 3.11.3. SQLite remains the default datastore.

Version 3.x creates its own `apscheduler_jobs` table in the configured database.
Existing 4.x tables are preserved and are not read or converted by version 3.x.

The demo recreates its `heartbeat` job on startup. Other existing 4.x schedule
definitions and queued jobs require an explicit migration plan; changing the
dependency does not convert them automatically.

`node.scheduler` now exposes the native 3.x API: use synchronous `add_job()`
and `get_jobs()` calls. `async with node.start()` remains unchanged.

Stop the old scheduler before starting the new version. Run one scheduler
process and replica; worker processes can scale independently.

Back up the database before migration. For rollback, stop version 3.x and
restore the previous application code and dependency. The preserved 4.x tables
remain available, but jobs created under 3.x are not available to version 4.x.

Scheduler shutdown waits for the backend shutdown event. It does not guarantee
completion of in-flight async jobs, which may be cancelled.

## Production readiness

- [x] Migrate from APScheduler 4 alpha to stable 3.x, preserving existing SQLite data.
- [ ] Verify HTTPS/WSS deployment.
- [ ] Run failure and load tests covering disconnects, crashes, slow handlers, and sustained traffic.
- [ ] Add optional PostgreSQL support in a later release, keeping SQLite as the default.

## Current limits

Run one scheduler process and one scheduler replica with SQLite.
Workers can scale independently.

Signals are broadcast to all connected workers. They are not durable jobs:
there are no acknowledgements or replay.

Each Scheduler instance owns its router and connections. Broadcast sends
run concurrently, with a configurable `send_timeout` of five seconds per
connection. Failed or timed-out connections are removed and closed.

Worker handlers are async and execute sequentially. Fatal worker or handler
errors cancel the task inside `start()` and propagate as an ExceptionGroup.
An embedding application controls its own process shutdown and health policy.
