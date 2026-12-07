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

The count records connections when dispatch began. The request and per-worker
execution records are committed before sending. HTTP 202 does not guarantee
completion or a report from every worker. Inspect execution status separately.

### Inspect collection executions

Use the collection ID returned by POST /scheduler/collections:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  http://localhost:8000/scheduler/collections/f0efc040-6d69-4f57-8655-e3d75625e639/executions
```

The authenticated response includes the saved request and its worker outcomes:

```json
{
  "message_id": "f0efc040-6d69-4f57-8655-e3d75625e639",
  "payload": {
    "event": "snapshot.requested",
    "collection_id": "f0efc040-6d69-4f57-8655-e3d75625e639",
    "requested_at": "2026-12-07T12:00:00Z",
    "connected_workers": 1
  },
  "created_at": "2026-12-07T12:00:00Z",
  "executions": [
    {
      "worker_id": "worker-1",
      "status": "completed",
      "attempts": 1,
      "result": {"report_path": "/reports/example-worker-1.json"},
      "error": null,
      "updated_at": "2026-12-07T12:00:01Z"
    }
  ]
}
```

Missing or incorrect credentials return 401. An unknown collection UUID
returns 404; an invalid UUID returns 422. Reports created before execution
tracking was introduced have no execution record and also return 404 here.
Their original files remain accessible through /scheduler/reports.
Use the corresponding HTTPS URL when running the TLS examples.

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

## HTTPS/WSS Docker demonstration

This optional overlay publishes HTTPS on localhost:8443 and connects workers
through WSS. The gateway forwards requests to the scheduler over Docker's
private network using HTTP.

Generate local demonstration certificates from the project directory.
These commands require OpenSSL. Run them once before starting the TLS demo:

```sh
(
umask 077
mkdir -p demo/tls

openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 30 \
  -keyout demo/tls/ca.key -out demo/tls/ca.crt \
  -subj "/CN=AP Maestro Demo CA" -extensions ca \
  -config /dev/stdin <<'EOF'
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:TRUE,pathlen:0
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
EOF

openssl req -new -newkey rsa:2048 -nodes -sha256 \
  -keyout demo/tls/server.key -out demo/tls/server.csr \
  -subj "/CN=localhost"

openssl x509 -req -sha256 -days 30 \
  -in demo/tls/server.csr \
  -CA demo/tls/ca.crt -CAkey demo/tls/ca.key -CAcreateserial \
  -out demo/tls/server.crt -extensions server \
  -extfile /dev/stdin <<'EOF'
[server]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,DNS:gateway,IP:127.0.0.1
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF
)
```

Set AP_MAESTRO_API_TOKEN as described under API authentication.

Start the TLS demo:

```sh
docker compose -p multi-scheduler-tls-demo \
  -f docker-compose.yml -f docker-compose.tls.yml up --build -d
```

Check readiness:

```sh
curl --cacert demo/tls/ca.crt \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  https://localhost:8443/scheduler/health
```

Request a collection:

```sh
curl --cacert demo/tls/ca.crt \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  -X POST https://localhost:8443/scheduler/collections
```

Use the same HTTPS address and --cacert option for the report and schedule
requests shown above. Set HTTPS_PORT before starting to change port 8443.

Workers trust only the mounted public demo CA certificate through
SSL_CERT_FILE. Certificate and hostname verification remain enabled.
Private keys are excluded from Git and the Docker build context.
The CA private key is not mounted into any container.

These certificates expire after 30 days. They are for local demonstration.
Production needs certificates for its actual hostname and a renewal process.
No certificates are installed into the host trust store.

Stop the TLS demo, preserving its database and report volumes:

```sh
docker compose -p multi-scheduler-tls-demo \
  -f docker-compose.yml -f docker-compose.tls.yml stop
```

Always include both Compose files when managing this deployment.

## Kubernetes snapshot demonstration

The reusable examples run one scheduler and three snapshot workers in the
ap-maestro namespace. SQLite remains the default datastore.

Before deploying:

- Replace both image references in k8s/base/demo.yaml with an image your cluster
  can pull. Build it from this project's Dockerfile for your nodes' architecture.
- Replace replace-with-rwx-storage-class with a storage class supporting
  ReadWriteMany across nodes.
- Provide a default storage class suitable for SQLite's filesystem locking.
  Alternatively, set storageClassName on the scheduler-data claim.
  Keep SQLite separate from the shared report filesystem.
- Configure registry credentials in your cluster if the image is private.

Build and publish your image using your own registry address:

```sh
docker build -t registry.example.com/ap-maestro:0.1.0 .
docker push registry.example.com/ap-maestro:0.1.0
```

Generate AP_MAESTRO_API_TOKEN as described under API authentication.
Create the namespace and supply the token without writing it into a manifest:

```sh
kubectl create namespace ap-maestro

printf %s "${AP_MAESTRO_API_TOKEN:?Set AP_MAESTRO_API_TOKEN}" |
  kubectl -n ap-maestro create secret generic ap-maestro-auth \
    --from-file=api-token=/dev/stdin
```

Preview and deploy the HTTP/WS example:

```sh
kubectl kustomize k8s
kubectl apply -k k8s
kubectl -n ap-maestro rollout status deployment/scheduler
kubectl -n ap-maestro rollout status deployment/worker
```

The scheduler Service provides stable DNS and port 8000 within the namespace.
Workers need no listening ports or Services.

A running worker Pod does not prove that it has registered.
Check connected_workers through the scheduler health endpoint.

To use the manual collection and report commands from your machine,
forward the scheduler port in another terminal:

```sh
kubectl -n ap-maestro port-forward service/scheduler 8000:8000
```

Use the authenticated http://localhost:8000/scheduler/health,
POST /scheduler/collections, and GET /scheduler/reports requests shown above.
Wait for three registered workers before requesting a collection.

The base example uses HTTP/WS inside the cluster. It does not encrypt
cluster traffic.

### Optional HTTPS/WSS

The TLS example requires an existing ingress controller.
Configure that controller for WebSocket forwarding, suitable idle timeouts,
and HTTPS-only access according to its documentation.

Replace the ingress class in k8s/tls/ingress.yaml.
Replace maestro.example.com in both files under k8s/tls with your hostname.
That hostname must resolve and be reachable from clients and worker Pods.

Provide a certificate for that hostname, trusted by the worker image's
system CA store. Create its TLS Secret:

```sh
kubectl -n ap-maestro create secret tls ap-maestro-tls \
  --cert=/path/to/fullchain.pem \
  --key=/path/to/private-key.pem
```

An existing certificate manager can manage this Secret instead.
The localhost certificates from the Compose demo do not cover this hostname.
Private CAs require their public CA certificate to be mounted into workers
and selected through SSL_CERT_FILE.

Preview and deploy the TLS example instead of the base example:

```sh
kubectl kustomize k8s/tls
kubectl apply -k k8s/tls
```

This enables HTTPS at the ingress and changes workers to WSS.
Certificate verification remains enabled.
Ingress-to-scheduler traffic remains HTTP within the cluster.

Check readiness and request a collection:

```sh
curl -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  https://maestro.example.com/scheduler/health

curl -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  -X POST https://maestro.example.com/scheduler/collections
```

Continue managing this deployment with -k k8s/tls.
Applying the base example switches workers back to WS.

### Scaling and stopping

Keep the scheduler at one replica. Recreate updates stop the old scheduler
before starting its replacement during normal deployment updates.
This is not a highly available scheduler deployment.

Scale workers independently:

```sh
kubectl -n ap-maestro scale deployment/worker --replicas=5
```

Reapplying the example restores its declared count of three workers.

Stop the application while retaining its volumes and Secrets:

```sh
kubectl -n ap-maestro scale deployment/worker --replicas=0
kubectl -n ap-maestro scale deployment/scheduler --replicas=0
```

Do not delete the namespace or persistent volume claims to stop the demo.
Storage and ingress behavior must be verified on the target cluster.

## Unit tests

After installing the package, run:

```sh
python -B -m unittest discover -s tests -v
```

The tests use test doubles for network and lifecycle checks, plus real SQLite
checks for schedule persistence and execution. They cover configuration,
lifecycle cleanup, broadcasts, connection cleanup, authentication, demo reports,
and the worker registration and receive loop.

## Durable dispatch and acknowledgements

Use dispatch() inside a running scheduler's start() context when you need
saved requests and per-worker execution outcomes:

```python
receipt = await scheduler.dispatch(
    {"event": "reports.requested", "report_id": 42},
    message_id="report-request-42",
)
record = await scheduler.get_dispatch(receipt.message_id)
```

message_id is generated when omitted. Reusing an existing dispatch ID raises
ValueError before any new send. Payloads and handler results must be JSON
serializable. get_dispatch() returns None for an unknown ID. Both methods
require a running scheduler.

The scheduler uses its configured datastore, SQLite by default. It adds
ap_maestro_dispatches and ap_maestro_executions without altering existing
APScheduler or legacy tables. The saved payload and all target-worker records
are committed in one transaction before sending. A database write failure
prevents dispatch. Workers never access the database directly.

Dispatch targets only workers connected at the call. An empty target set is
saved with an empty executions list; it does not queue work for future workers.
The returned BroadcastResult describes socket-send outcomes, not completion.
An error in failed_for may correspond to an unknown execution outcome if the
message might have reached the worker.

Workers receive the original payload through handle_message(). After the
handler returns, the worker acknowledges completion with its return value.
The snapshot demo returns its report path after the file is written. Report
contents remain in the shared filesystem; the database stores execution
metadata and any JSON result returned by a handler.

If the handler or result serialization raises, the worker attempts to report
the failure and re-raises the original exception. Error text is saved when the
acknowledgement reaches the scheduler. Acknowledgement sends use send_timeout.
If the acknowledgement cannot reach the scheduler, the outcome may be unknown.

| Status | Meaning |
| --- | --- |
| pending | The request is saved; no final acknowledgement has been recorded. |
| completed | The assigned worker acknowledged successful handler completion. |
| failed | The worker reported an exception, or does not support durable dispatch. |
| unknown | Dispatch was interrupted, the connection was lost, or the scheduler stopped/restarted without a final acknowledgement. |

Acknowledgements are bound to the assigned worker and connection. Duplicate
acknowledgements cannot overwrite completed or failed outcomes. A valid late
acknowledgement on the original connection can resolve an unknown outcome.
A new connection cannot acknowledge an old connection's execution.

attempts is 1 in this version. There are no automatic retries, execution
deadlines, or record cleanup. A connected worker can leave a request pending
indefinitely. Records accumulate until explicitly managed outside this API.
This is execution tracking, not exactly-once execution or durable result replay.
Keep one scheduler process and replica with SQLite. Database operations follow
the existing synchronous SQLAlchemy backend; durable throughput has not been
established by the earlier broadcast load test.

### Compatibility and rollout

broadcast() keeps its existing payload and transient-send behavior. Upgraded
workers advertise dispatch.v1 and still process ordinary broadcasts from older
schedulers. The ap_maestro.* event names are reserved for protocol messages.

Upgrade workers before switching callers to dispatch(). Older workers remain
connected, but durable dispatch records them as failed with an unsupported
protocol error and does not send them the new envelope.

The demo now uses dispatch() for snapshot collections without changing the
POST response. Restart the single scheduler on its existing database volume
to create the additional tables. No backfill or automatic replay is performed.
Rolling back the application leaves the new tables intact; older application
code ignores them, and existing report files remain unchanged.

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

For `broadcast()`, `message_id` is generated when omitted. It is local
reporting metadata and does not modify the message payload.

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

## Verification results

See [TESTS.md](TESTS.md) for scenarios, observed results, and limitations.
These are local test results, not a production-readiness certification.
Except for the current package suite and durable-dispatch row, the runtime
results below predate durable dispatch and do not benchmark its throughput.

| Check | Result |
| --- | --- |
| Current package suite | 80 tests passed. |
| Durable dispatch | Real containers verified success, saved write errors, legacy-worker handling, interruption outcomes, and history across scheduler restart. |
| Worker and scheduler crashes | Workers reconnected; report collection recovered. |
| Async and blocking handlers | Other workers remained responsive; blocking caused a detectable disconnect and recovery. |
| Network interruption | Worker reconnected without a process restart. |
| Read-only and full report storage | Write errors were logged; replacing the failed worker with writable storage restored collection. |
| Sustained traffic and backlog | 180 signals at 6/second produced all 540 reports; HTTP p95 was 5 ms. |
| Custom persisted job | Survived scheduler SIGKILL and executed after restart without being recreated. |
| Compose HTTPS/WSS | Certificate validation, authentication, and gateway reconnection passed. |
| Kubernetes | Manifests render; runtime checks unavailable because no cluster context is configured. |

A failed report write terminates the worker. HTTP 202 does not acknowledge
completion, and failed reports are not replayed. Restarts alone do not recover
lost signals. Blocking handlers can continue running after their connection
has been removed; use nonblocking async work or offload blocking work.

The approximately 30-second load run exercised a growing backlog and its drain.
It does not establish a memory bound, a safe long-term arrival rate, or behavior
when socket buffers saturate. These checks do not prove exactly-once execution.

## Production readiness

- [x] Migrate from APScheduler 4 alpha to stable 3.x, preserving existing SQLite data.
- [x] Verify local Compose HTTPS/WSS, authentication, and gateway reconnection.
- [x] Run local crash, slow/blocking handler, network-loss, report-storage failure, and finite-load checks.
- [x] Verify a custom persisted job survives a scheduler crash before its due time.
- [ ] Verify Kubernetes runtime storage, ingress/TLS, and Pod replacement on a target cluster.
- [x] Verify durable-dispatch acknowledgements, saved failures, and interrupted executions across restart.
- [ ] Run extended soak and socket-buffer saturation tests for the target workload, including durable dispatch.
- [ ] Add bounded retries for durable executions as a separate change.
- [ ] Add optional PostgreSQL support as a `[postgres]` extra, keeping SQLite as the default.
- [ ] Add a `[dev]` extra for test/development dependencies and document installation with uv.
  Keep `TESTS.md` and test files out of the installed distribution.

The extras and uv installation workflow above are planned, not implemented.

## Current limits

Run one scheduler process and one scheduler replica with SQLite.
Workers can scale independently.

broadcast() sends transient signals to connected workers without completion
acknowledgements or replay. dispatch() saves requests and worker acknowledgements,
but does not retry or replay work automatically. A saved failure or unknown
outcome does not guarantee recovery of a missing report.

Each Scheduler instance owns its router and connections. Broadcast sends
run concurrently, with a configurable `send_timeout` of five seconds per
connection. Failed or timed-out connections are removed and closed.

Worker handlers are async and execute sequentially. Fatal worker or handler
errors cancel the task inside `start()` and propagate as an ExceptionGroup.
An embedding application controls its own process shutdown and health policy.
