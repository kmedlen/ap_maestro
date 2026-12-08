# AP Maestro quick start

Run the included local demo: one scheduler, three upgrade workers, and SQLite storage.
You need uv, Python 3.11 or newer, Docker with Compose, and curl.
Run the commands below from the repository root in the same terminal.

## 1. Install and configure

```sh
uv sync
export AP_MAESTRO_API_TOKEN="$(uv run python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export SCHEDULER_PORT=8000
```

If port 8000 is already used, change SCHEDULER_PORT before starting the demo.
Keep this token for the running demo; the commands below reuse it.

## 2. Start the scheduler and workers

```sh
docker compose up --build -d --wait
```

Check health:

```sh
curl --fail --silent --show-error \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  "http://localhost:${SCHEDULER_PORT}/scheduler/health"
```

Wait until connected_workers is 3 for automatic upgrade runs.
The scheduler listens on the configured port. Workers connect outward and
need no listening ports. Installation alone starts no services.

## 3. Upgrade Samus and follow the workflow

```sh
curl --fail --silent --show-error -X POST \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  "http://localhost:${SCHEDULER_PORT}/scheduler/upgrades"
```

Worker 1 applies a random upgrade to Samus in SQLite. Worker 2 explains it in
logs, then Worker 3 confirms completion. The response includes a workflow_id;
wait briefly, then list recent runs:

```sh
curl --fail --silent --show-error \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  "http://localhost:${SCHEDULER_PORT}/scheduler/upgrades"
```

Inspect `GET /scheduler/upgrades/{workflow_id}` with the returned UUID for
intermediate results and execution attempts. `GET /scheduler/samus` shows the
latest acknowledged profile. Use the same authorization header for each request.

Follow the three worker logs:

```sh
docker compose logs -f worker-upgrade worker-explain worker-complete
```

Add two observers to print inventory totals and lore after future upgrades:

```sh
docker compose up -d --scale worker=2
```

There are now five workers. Upgrades also run automatically every 30 seconds.
A missing required worker pauses the workflow; reconnecting it resumes progress.
The original manual snapshot routes remain available in [README.md](README.md).

## 4. Stop

```sh
docker compose stop
```

Scheduler history, workflow progress, Samus data, and reports remain in Docker volumes. To start the same demo again,
keep the same token and run `docker compose up -d --wait`.

The default package execution-history retention is seven days; demo workflow
and Samus records persist until their volumes are removed. This local demo uses
HTTP; see [README.md](README.md) for HTTPS, PostgreSQL, Kubernetes, writing your
own Scheduler subclasses, and attaching to an existing FastAPI application.
