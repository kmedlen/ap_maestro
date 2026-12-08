# AP Maestro

A Python package for a scheduler and connected workers.
Built with APScheduler 3.11.3, FastAPI, and WebSockets.

## Install

From this directory, using Python 3.11 or newer:

```sh
uv sync
```

For development and release building:

```sh
uv sync --extra dev
uv run --extra dev python -B -m unittest discover -s tests -v
uv run --extra dev python -m build --installer uv
```

The `[dev]` extra adds the build tool. Tests use Python's standard-library
unittest runner and remain in the repository. Extras select dependencies;
they do not install test files. Tests and TESTS.md are excluded from the wheel
and source distribution. SQLite remains the default, with no optional database
driver installed by the base or dev installation.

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

Use `datastore_url` to choose the SQLite file or an optional PostgreSQL database.
Workers use the scheduler's storage indirectly and do not open a database.

### Optional PostgreSQL storage

Install the optional driver in the scheduler environment:

```sh
uv sync --extra postgres
# For development with PostgreSQL:
uv sync --extra dev --extra postgres
```

For a separate application using a local checkout, use
`uv add '/path/to/ap-maestro[postgres]'`. Once published, the dependency will be
`ap-maestro[postgres]`. The extra includes SQLAlchemy 2.x and Psycopg 3 with its
binary client libraries; it does not install or start a PostgreSQL server.
Provide an existing database and credentials through deployment configuration:

```python
import os
from ap_maestro import Scheduler

scheduler = Scheduler(
    role="scheduler",
    datastore_url=os.environ["DATASTORE_URL"],
)
```

Use a URL of the form
`postgresql+psycopg://USER:PASSWORD@HOST:5432/DATABASE`, with URL-encoded credential
components. For production TLS, configure PostgreSQL certificate verification
through the driver's connection options, such as `sslmode=verify-full` and the
appropriate CA certificate. Keep real URLs and credentials outside source control.
Use the explicit `postgresql+psycopg` driver; plain `postgresql://` can select a
different driver. A missing Psycopg driver produces an installation message.

The database must exist and the scheduler account needs permission to create
its tables and indexes. Use a dedicated database or schema. SQLite remains the
default; workers do not need the postgres extra. Run one scheduler process per
datastore with either backend. PostgreSQL does not add scheduler leader election
or make multiple scheduler replicas safe.

Changing datastore_url selects that database; it does not migrate SQLite jobs
or history. Existing SQLite files are left untouched. Switching back reconnects
to the previous SQLite data, while PostgreSQL-only records remain in PostgreSQL.
Use PostgreSQL's own backup/restore tools for that backend; the SQLite procedure
below applies only to SQLite. Existing Compose and Kubernetes demos still use
SQLite. PostgreSQL verification targets version 17 with Python 3.12; other server
versions and database failover are not established by these checks.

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

The default demo runs one standalone scheduler and three workers that upgrade
Samus Aran's equipment. It uses the installed package's `serve=True` mode and
subclass handler API. The workflow controller is demo application code;
AP Maestro provides targeted dispatch, acknowledgements, retries, and history.

```mermaid
flowchart LR
    S[Scheduler] --> A[Worker 1: apply random upgrade]
    A --> D[(Private Samus SQLite database)]
    A -->|saved result| S
    S --> B[Worker 2: explain change]
    B -->|explanation| S
    S --> C[Worker 3: confirm completion]
    C -->|confirmation| S
    S --> O[Optional observers: inventory and lore]
```

Each stage starts after the preceding stage acknowledges success. The scheduler
passes the returned result to the next worker. Random choices include unique
abilities, suit upgrades, and repeatable energy or missile capacity increases.
Gravity Suit requires Varia Suit in this demo's progression rules.

Start everything:

```sh
docker compose -p multi-scheduler-demo up --build -d
docker compose -p multi-scheduler-demo ps
docker compose -p multi-scheduler-demo logs -f
```

The scheduler queues an upgrade every 30 seconds when all three required workers
are connected and no workflow is active. `UPGRADE_INTERVAL_SECONDS` controls the
interval. Watch `worker-upgrade`, `worker-explain`, and `worker-complete` logs;
each line includes the workflow ID so the whole run can be followed.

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

### Follow an upgrade workflow

Queue a run, inspect recent runs, and view Samus's latest acknowledged profile:

```sh
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" -X POST http://localhost:8000/scheduler/upgrades
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" http://localhost:8000/scheduler/upgrades
curl -s -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" http://localhost:8000/scheduler/samus
```

POST returns HTTP 202 and a `workflow_id`. Use that returned UUID in
`GET /scheduler/upgrades/{workflow_id}` to see status, intermediate results,
per-stage execution attempts, and observer outcomes. The list defaults to 20
runs; `?limit=100` is the maximum. An unknown UUID returns 404, an invalid UUID
returns 422, and requests before startup finishes return 503. All routes require
the same API token. HTTP 202 means queued; completion is asynchronous.

Workflows execute in request order. A missing required worker leaves a run
`waiting`, with `waiting_for` naming the worker. Persisted progress resumes after
a scheduler restart. Each stage allows three attempts with a one-second retry
delay and a 30-second execution deadline. Exhausted failures stop the chain;
Worker 3 never announces success for a failed earlier stage.

Worker 1 commits the profile change and its workflow ID in one SQLite
transaction. Retrying the same workflow returns its original random upgrade.
This prevents a lost acknowledgement from applying a second upgrade. Logs may
repeat on retries. This demonstration does not provide a general exactly-once
execution guarantee for arbitrary handlers.

Extra workers are observers: they print lore at startup and receive inventory
summaries after future completed runs. Their failures remain visible in execution
history without changing the completed core workflow. `notification_status=sent`
means the observer dispatch was saved, not that every observer finished. An
observer joining after a notification is sent waits for a future run.

| Data | Owner | Default Docker location |
| --- | --- | --- |
| Jobs and execution attempts | Scheduler / AP Maestro | `scheduler-data:/data/scheduler.db` |
| Workflow progress and returned results | Scheduler demo | `scheduler-data:/data/workflows.db` |
| Samus profile and applied upgrade IDs | Worker 1 | `samus-data:/samus/samus.db` |

The scheduler never opens Worker 1's database. `/scheduler/samus` returns its
latest acknowledged profile, which can lag during a lost acknowledgement; it
returns `profile: null` before the first saved application result. `WORKFLOW_DB`
and `SAMUS_DB` configure the two demo databases. Demo workflow and business
records have no automatic retention; the package's seven-day retention applies
to its execution ledger. Back up all three databases with the demo stopped to
preserve a consistent complete demo. The package backup commands below cover
only its configured scheduler datastore.

Descriptions use original paraphrases of Nintendo's
[Metroid Dread abilities](https://metroid.nintendo.com/dread/samus/) and
[Samus background](https://metroid.nintendo.com/dread/news/metroid-dread-report-vol-5/).
Upgrade order and capacity values are dummy demo rules. No Nintendo artwork is
included, and no Internet connection is required for lore at runtime.

### Manual snapshot collection

The original snapshot request and report inspection remain available. All demo
roles also handle snapshot requests; snapshots are now requested manually.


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

Add two observer workers alongside the three required roles:

```sh
docker compose -p multi-scheduler-demo up -d --scale worker=2
```

Stop the demo:

```sh
docker compose -p multi-scheduler-demo stop
```

The `scheduler-data` volume retains scheduler and workflow SQLite data.
`samus-data` retains Samus's profile and applied upgrade IDs. `demo-reports`
retains manually requested snapshot reports across container replacements.
Reports accumulate without automatic cleanup.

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

## Kubernetes upgrade demonstration

The reusable examples run one scheduler and three required upgrade workers in
the ap-maestro namespace. The observer deployment starts at zero replicas.
SQLite remains the default datastore. Each required role has one replica;
keep its stable worker ID unique.

Before deploying:

- Replace all image references in k8s/base/demo.yaml with an image your cluster
  can pull. Build it from this project's Dockerfile for your nodes' architecture.
- Replace replace-with-rwx-storage-class with a storage class supporting
  ReadWriteMany across nodes.
- Provide a default storage class suitable for SQLite's filesystem locking.
  Alternatively, set storageClassName on the scheduler-data and samus-data claims.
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
kubectl -n ap-maestro rollout status deployment/worker-upgrade
kubectl -n ap-maestro rollout status deployment/worker-explain
kubectl -n ap-maestro rollout status deployment/worker-complete
```

The scheduler Service provides stable DNS and port 8000 within the namespace.
Workers need no listening ports or Services.

A running worker Pod does not prove that it has registered.
Check connected_workers through the scheduler health endpoint.

To use the upgrade and report commands from your machine,
forward the scheduler port in another terminal:

```sh
kubectl -n ap-maestro port-forward service/scheduler 8000:8000
```

Use the authenticated http://localhost:8000/scheduler/health,
POST /scheduler/upgrades, GET /scheduler/upgrades, and GET /scheduler/samus
requests shown above. Wait for three registered workers for automatic runs.
Manual runs can queue while a required worker is offline.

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

Check readiness and request an upgrade:

```sh
curl -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  https://maestro.example.com/scheduler/health

curl -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  -X POST https://maestro.example.com/scheduler/upgrades
```

Continue managing this deployment with -k k8s/tls.
Applying the base example switches workers back to WS.

### Scaling and stopping

Keep the scheduler at one replica. Recreate updates stop the old scheduler
before starting its replacement during normal deployment updates.
This is not a highly available scheduler deployment.

Scale observer workers independently (five observers plus the three required roles):

```sh
kubectl -n ap-maestro scale deployment/worker --replicas=5
```

Reapplying the example restores zero observers and one replica per required role.

Stop the application while retaining its volumes and Secrets:

```sh
kubectl -n ap-maestro scale deployment/worker deployment/worker-upgrade deployment/worker-explain deployment/worker-complete --replicas=0
kubectl -n ap-maestro scale deployment/scheduler --replicas=0
```

Do not delete the namespace or persistent volume claims to stop the demo.
Storage and ingress behavior must be verified on the target cluster.

## Tests

With uv, Docker, and Docker Compose available, run the package and container
integration suites from the repository root:

```sh
uv run --no-project --isolated --python 3.12 python -B tests/run_all.py
```

uv provisions Python 3.12 for the standard-library test runner. The runner builds
an installed-package image using the existing Dockerfile, runs the package suite
with networking disabled and a read-only filesystem, then runs eleven container
integration scenarios. Docker Compose must support `!reset` overrides.

Each scenario starts one scheduler and three workers with disposable SQLite and
report volumes. No host ports are published. The runner generates a temporary
API token and removes its own containers, networks, volumes, and image on success
or failure. It prints container logs and saved execution records when a scenario
fails. Existing demo resources are not used.

The integration suite covers worker and scheduler crashes, saved execution
history, transient and permanent failures, retry exhaustion, unknown-outcome
opt-in, report reuse, deadline expiry, late/stale acknowledgements, and restart
recovery. TLS, network partitions, long-duration load, and Kubernetes runtime
remain separate checks documented in [TESTS.md](TESTS.md). The backup/restore
scenario also verifies recovery into a separate Compose project.

The pull-request workflow in `.github/workflows/tests.yml` runs the same command
on Ubuntu 24.04 with Python 3.12. This does not test every supported Python version.
Test fixtures remain outside the installed package. The container recovery runner
uses the default SQLite installation.

To run only the package suite after installing the package:

```sh
python -B -m unittest discover -s tests -v
```

The tests use test doubles for network and lifecycle checks, plus real SQLite
checks for schedule persistence and execution. They cover configuration,
lifecycle cleanup, broadcasts, connection cleanup, authentication, demo reports,
and the worker registration and receive loop.

## Release verification

From a repository checkout, verify the distribution artifacts with:

```sh
uv run --no-project --isolated --python 3.12 python -B tests/verify_distribution.py
```

The verifier copies build inputs into a temporary directory, builds a source
archive and a wheel from that archive, and checks that tests and TESTS.md are
absent. It installs each artifact into its own clean Python 3.12 environment,
checks optional-dependency metadata and a minimal SQLite scheduler lifecycle,
and runs the package suite against each installed artifact from outside the
checkout. Build environments, generated metadata, and artifacts are temporary;
the checkout's existing environment and package metadata are not rewritten.
The repository's uv.lock must match pyproject.toml. Package downloads require
network access or a populated uv cache.

This verifies local artifacts without publishing to PyPI. The container recovery
suite remains a separate check run with tests/run_all.py.

To also verify the optional PostgreSQL backend, with Docker available:

```sh
uv run --no-project --isolated --python 3.12 python -B tests/verify_distribution.py --postgres
```

This starts a disposable PostgreSQL 17 container with a generated password and
an automatically assigned loopback port. For each artifact it first verifies
the default SQLite installation, then installs the postgres extra and runs the
real PostgreSQL storage suite in isolated test schemas. It checks persistence,
transaction rollback, retries, deadlines, retention, and a terminated database
connection. The test container and its data are removed afterward. It does not
connect to a user-supplied database or change the existing demo deployment.

## SQLite backup and restore

For the default Compose deployment, the scheduler database is
/data/scheduler.db. Use SQLite's [online backup API](https://docs.python.org/3.12/library/sqlite3.html#sqlite3.Connection.backup)
to create a consistent backup while the scheduler is running. These commands
require the same Compose files, project name, and environment used to start the
deployment, including AP_MAESTRO_API_TOKEN. Adjust paths for a custom datastore.
The example backup filename is overwritten if reused; use distinct filenames
when keeping multiple recovery points.

```sh
mkdir -p backups
docker compose exec -T scheduler python -B - <<'PY'
from contextlib import closing
import sqlite3

with closing(sqlite3.connect('file:/data/scheduler.db?mode=ro', uri=True)) as src, closing(sqlite3.connect('/data/scheduler-backup.db')) as dst:
    src.backup(dst)
    assert dst.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert dst.execute('PRAGMA foreign_key_check').fetchall() == []
PY
docker compose cp scheduler:/data/scheduler-backup.db ./backups/scheduler.db
```

Copy backups to storage independent of the scheduler's host and volume. The
/data copy alone does not protect against losing that volume. Report files are
stored separately and need their own backup if they must survive a disaster.

Restore replaces the target database with the saved recovery point. Save any
current database you may need, and stop all services before restoring. For a
new deployment, create the service containers and volumes first with
`docker compose create`. Use a trusted backup with matching application code,
dependencies, and importable scheduled-job functions.

```sh
docker compose stop
docker compose cp ./backups/scheduler.db scheduler:/data/restore.sqlite
docker compose run --rm --no-deps -T --entrypoint python scheduler -B - <<'PY'
from contextlib import closing
import sqlite3

with closing(sqlite3.connect('file:/data/restore.sqlite?mode=ro', uri=True)) as src, closing(sqlite3.connect('/data/scheduler.db')) as dst:
    assert src.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert src.execute('PRAGMA foreign_key_check').fetchall() == []
    src.backup(dst)
    assert dst.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert dst.execute('PRAGMA foreign_key_check').fetchall() == []
PY
docker compose up -d
```

Continue with `up` only if restoration succeeds. Verify authenticated health,
saved execution history, expected schedules, and a fresh collection afterward.
The existing uv test command exercises this procedure in isolated projects,
including a custom persisted job, retry/deadline metadata, and expired pending
work. Backups do not include requests created afterward or undo external side
effects. Restart recovery can mark interrupted work unknown; retrying it can
repeat effects. Scheduled-job misfire behavior depends on that job's settings.
Normal retention cleanup also applies to restored history.

These are manual operator commands; the package does not schedule backups or
manage backup rotation. Keep the original backup until recovery is verified.

## Execution record retention

Execution history is kept for seven days by default. Configure it on the scheduler:

```python
scheduler = Scheduler(role="scheduler", record_retention_days=30)
# Use record_retention_days=None to disable automatic cleanup.
```

record_retention_days accepts positive whole days or None. Cleanup runs on the
scheduler's first background-loop pass and hourly afterward. It removes a whole
dispatch only when its creation and every execution's last update are older than
the cutoff, no execution is pending, and no worker's latest attempt is waiting
or scheduled for retry. Active work and retries waiting for offline workers can
therefore remain beyond the retention period. Unknown outcomes without a retry
are eligible for expiry, along with completed and failed outcomes.

Deletion includes payloads, results, errors, attempts, retry policies, and deadline
metadata in one transaction. Cleanup errors are logged; retry processing continues
and cleanup is attempted again the next hour. Workers do not perform cleanup.
Scheduled jobs, legacy tables, and report files are untouched. Deleting rows makes
SQLite space reusable; it does not automatically shrink the database file.

Once history expires, get_dispatch() returns None, the demo execution endpoint
returns 404, and that message ID can be used again. Late acknowledgements for
deleted history are ignored. Export records before expiry if you need longer
incident or audit history. No new tables or dependencies are required.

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

To target particular connected workers, pass their registered IDs:

```python
receipt = await scheduler.dispatch(
    {"event": "upgrade.requested"},
    worker_ids=["worker-upgrade"],
)
```

Omitting `worker_ids` keeps broadcast behavior. An explicit list or tuple must
contain unique, nonempty strings and at least one ID. Unknown or disconnected
IDs raise `ValueError` before saving or sending the dispatch.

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
the failure. Untimed, single-attempt messages preserve the original exception
propagation. Messages with retries or a deadline use v2 tracking; a successfully
reported handler failure keeps the worker connected. Error text is saved when the acknowledgement
reaches the scheduler. Acknowledgement sends use send_timeout. If an
acknowledgement cannot reach the scheduler, the outcome may be unknown.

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

Dispatch defaults to one attempt with no execution timeout. Without an explicit
timeout, a connected worker can leave a request pending indefinitely. There is
no record cleanup; records accumulate until explicitly managed outside this API. Keep one scheduler
process and replica with SQLite. Database operations follow the existing
synchronous SQLAlchemy backend; durable throughput has not been established
by the earlier broadcast load test.

### Bounded retries

A failed retry claim is logged and skipped without consuming another attempt.
Other successfully committed attempts in the batch are still sent. The failed
claim remains eligible for a later pass. See TESTS.md for verification results.

The implemented opt-in API is:

```python
receipt = await scheduler.dispatch(
    {"event": "reports.requested", "report_id": 42},
    message_id="report-request-42",
    max_attempts=3,
    retry_delay=5,
    idempotent=True,
    retry_unknown=False,
)
```

max_attempts includes the initial attempt and must be a positive integer.
retry_delay must be positive and finite. More than one attempt requires
idempotent=True; this is the caller's assertion that repeated execution is safe,
not something the framework can prove. Include a stable idempotency key in the
payload if the handler needs one; envelope IDs are not passed to the handler.

Reported failures are eligible for retries under the saved policy. Unknown
outcomes require retry_unknown=True. Such work might already have completed,
and retrying can overlap earlier work. Unsupported workers are not retried.
Each retry has a unique attempt ID, echoed in its acknowledgement. Stale or
missing attempt IDs cannot complete a newer retry attempt.

The scheduler checks due retries once per second. Each attempt is committed
before sending. Retries target the originally assigned worker ID; configure
stable worker IDs across restarts. An unavailable worker does not consume
another attempt, but can leave a retry waiting indefinitely. The limit bounds
attempts, not total waiting time. Workers with different IDs are not substitutes.

Retry-enabled inspection responses add retry_policy, retry_state, next_retry_at,
and attempt_history. Existing single-attempt responses keep their original
shape. Execution status retains pending/completed/failed/unknown; retry state
separately shows waiting/scheduled/completed/exhausted/not_retryable. A failed
execution can be scheduled for another attempt; check retry_state to determine
whether retries are exhausted. Unknown remains an uncertain outcome even when
its retry budget is exhausted.

Policies and histories are saved in ap_maestro_retry_policies and
ap_maestro_execution_attempts. Existing table schemas and records are preserved.
Saved scheduled retries resume after restart; interrupted attempts follow their
saved unknown-outcome policy. No retries are enabled for older records lacking
a policy. Retention cleanup and exactly-once execution are not provided.

Manual snapshot collections keep their one-attempt default. Its worker recognizes an
existing report for the same collection/worker ID and returns its path without
rewriting it. This helps repeated completed snapshots; it does not provide a
general distributed lock or prevent every concurrent duplicate effect.

### Execution deadlines

Optionally bound how long each attempt waits for an acknowledgement:

```python
receipt = await scheduler.dispatch(
    {"event": "reports.requested", "report_id": 42},
    execution_timeout=30,
)
```

execution_timeout defaults to None. A configured value must be a positive,
finite number of seconds that can be represented as a UTC deadline. It is set
per dispatch and applied independently to each attempt. The budget starts when
the attempt is recorded, before sending, and includes network and worker queueing.
Each retry gets a fresh deadline; the original deadline is retained in history.

| Setting | Scope |
| --- | --- |
| Scheduler(send_timeout=5) | Bounds socket sends and connection-close operations. |
| dispatch(execution_timeout=30) | Bounds the pending acknowledgement period for each recorded attempt. |

The scheduler checks expiry once per second, subject to event-loop and database
delays. This is not a hard real-time guarantee. dispatch() still returns a send
receipt; expiry does not raise a timeout exception in its caller.

Expiry transactionally records unknown with error "Execution deadline exceeded"
and a timed_out_at timestamp. It does not disconnect the worker, cancel its
handler, or remove messages already queued for processing. The original work
may still finish or overlap later attempts.

A valid late acknowledgement can resolve the current attempt to completed or
failed. The deadline and timed_out_at remain in both the latest execution and
attempt history. A completed record with timed_out_at means its outcome became
known after exceeding the deadline. Stale attempt IDs cannot settle a newer
attempt or cause its deadline to be recorded through an invalid acknowledgement.
Completed and failed outcomes are not overwritten by expiry polling.

To retry an uncertain timed-out attempt, explicitly enable both retries and
unknown-outcome retries for a handler whose repeated execution is safe:

```python
receipt = await scheduler.dispatch(
    {"event": "reports.requested", "report_id": 42},
    execution_timeout=30,
    max_attempts=3,
    retry_delay=5,
    idempotent=True,
    retry_unknown=True,
)
```

Leaving retry_unknown=False prevents automatic retries of timeout uncertainty,
even when the attempt budget has room. A later failure acknowledgement is a
known failure and follows the existing failure-retry policy. Waiting for a
missing worker before claiming a retry can still be indefinite: this setting
is a per-attempt deadline, not an overall request deadline.

Deadline-enabled inspection responses include execution_timeout plus deadline_at
and timed_out_at on the latest execution and each timed attempt. They use v2
attempt tracking even when max_attempts=1, so inspection also includes the saved
one-attempt policy and history. Existing v2 workers need no code changes.
Older v1 workers are recorded as unsupported without receiving a timed envelope.
Without a timeout, existing single-attempt and retry response shapes stay unchanged.
Manual snapshot collections have no execution timeout. Upgrade stages use 30 seconds.

The scheduler adds ap_maestro_deadline_policies and ap_maestro_attempt_deadlines.
Existing schemas and rows are preserved; untimed requests are not given deadlines.
Initial policy, attempt, and deadline writes commit before sending. Expiry commits
before retry claims; a database failure during expiry prevents retry claims in
that pass. It cannot falsely record a timeout without its timestamp.

On startup, an already-expired pending deadline is recorded before generic
restart interruption. Explicitly timed attempts missing deadline metadata are
reconstructed from their saved start time and timeout policy, including attempts
written by an older retry version. Other interrupted attempts retain the existing
unknown-outcome behavior. Original deadlines are not extended by restart.

Rolling back to an older application keeps the added tables but stops enforcing
deadlines. Older callers also cannot pass the new parameter. Preserve the database
for a later upgrade; the stored timeout policies and attempt start times allow
reconstruction. Retention cleanup and exactly-once execution remain separate work.

### Compatibility and rollout

broadcast() keeps its existing payload and transient-send behavior. Upgraded
workers advertise dispatch.v1 and dispatch.v2 and still process ordinary
broadcasts from older schedulers. The ap_maestro.* event names are reserved for protocol messages.

Upgrade workers before switching callers to dispatch(). Older workers remain
connected, but durable dispatch records them as failed with an unsupported
protocol error and does not send them the new envelope.

The demo now uses dispatch() for snapshot collections without changing the
POST response. Restart the single scheduler on its existing database volume
to create the additional tables. No backfill or automatic replay is performed.
Rolling back the application leaves the new tables intact; older application
code ignores them, and existing report files remain unchanged. Retry-enabled
dispatches require dispatch.v2-capable workers. Upgrade workers first; v1
workers still handle ordinary broadcasts and single-attempt dispatches.
Rolling back to the pre-retry version disables retry processing while retaining
its metadata. A later upgrade reconciles the current attempt with the saved
execution status before resuming eligible retries.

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
Except for the current package suite and durable-dispatch/retry/deadline rows,
the runtime results below predate durable dispatch and do not benchmark its throughput.

| Check | Result |
| --- | --- |
| Current package suite | 136 tests passed, including missing-driver, retention, deadline, and partial-batch claim-failure regressions. |
| Repeatable container suite | Eleven integration tests passed through the uv runner, including SQLite backup/restore into a separate deployment; run-owned resources were removed. GitHub execution awaits a pushed pull request. |
| Execution deadlines | Six container checks passed: live-worker expiry, late results, retry opt-in, fresh deadlines, startup recovery, and database integrity. |
| Bounded retries | Six container scenarios passed; the corrected partial-batch fault check also passed. |
| Durable dispatch | Real containers verified success, saved write errors, legacy-worker handling, interruption outcomes, and history across scheduler restart. |
| Worker and scheduler crashes | Workers reconnected; report collection recovered. |
| Async and blocking handlers | Other workers remained responsive; blocking caused a detectable disconnect and recovery. |
| Network interruption | Worker reconnected without a process restart. |
| Read-only and full report storage | Write errors were logged; replacing the failed worker with writable storage restored collection. |
| Sustained traffic and backlog | 180 signals at 6/second produced all 540 reports; HTTP p95 was 5 ms. |
| Custom persisted job | Survived scheduler SIGKILL and executed after restart without being recreated. |
| Compose HTTPS/WSS | Certificate validation, authentication, and gateway reconnection passed. |
| Kubernetes | Manifests render; runtime checks unavailable because no cluster context is configured. |

A failed report write terminates a worker processing an untimed, single-attempt
message. With retries or a deadline configured, reporting a handler failure keeps
the worker connected.
HTTP 202 does not acknowledge completion. Repetition requires an explicit retry
policy; it does not guarantee recovery of a missing report. Blocking handlers can continue running after their connection
has been removed; use nonblocking async work or offload blocking work.

The approximately 30-second load run exercised a growing backlog and its drain.
It does not establish a memory bound, a safe long-term arrival rate, or behavior
when socket buffers saturate. These checks do not prove exactly-once execution.

## Production readiness

- [x] Migrate from APScheduler 4 alpha to stable 3.x, preserving existing SQLite data.
- [x] Verify local Compose HTTPS/WSS, authentication, and gateway reconnection.
- [x] Run local crash, slow/blocking handler, network-loss, report-storage failure, and finite-load checks.
- [x] Verify a custom persisted job survives a scheduler crash before its due time.
- [x] Verify SQLite backup and restore in a separate deployment, including persisted jobs and execution history.
- [ ] Verify Kubernetes runtime storage, ingress/TLS, and Pod replacement on a target cluster.
- [x] Verify durable-dispatch acknowledgements, saved failures, and interrupted executions across restart.
- [ ] Run extended soak and socket-buffer saturation tests for the target workload, including durable dispatch.
- [x] Verify bounded retries and recovery from partial-batch claim failures.
- [x] Verify opt-in execution deadlines, late acknowledgements, and expiry across restart.
- [x] Add optional PostgreSQL support as a `[postgres]` extra, keeping SQLite as the default.
- [x] Verify the `[dev]` extra, uv development commands, and exclusion of tests from distributions.
- [x] Verify clean wheel/source installations and the minimal scheduler example.

Development packaging, release verification, and optional datastore verification
results are recorded in TESTS.md.

## Current limits

Run one scheduler process and one scheduler replica per datastore with SQLite
or PostgreSQL. Workers can scale independently.

broadcast() sends transient signals to connected workers without completion
acknowledgements or replay. dispatch() defaults to one attempt. Automatic
retries require an explicit saved policy and the caller's idempotence assertion.
A saved failure or unknown outcome does not guarantee recovery of a missing report.

Each Scheduler instance owns its router and connections. Broadcast sends
run concurrently, with a configurable `send_timeout` of five seconds per
connection. Failed or timed-out connections are removed and closed.

Worker handlers are async and execute sequentially. Fatal worker or handler
errors cancel the task inside `start()` and propagate as an ExceptionGroup.
An embedding application controls its own process shutdown and health policy.
