# AP Maestro quick start

Run the included local demo: one scheduler, three workers, and SQLite storage.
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

Wait until connected_workers is 3 before requesting a collection.
The scheduler listens on the configured port. Workers connect outward and
need no listening ports. Installation alone starts no services.

## 3. Request work and see reports

```sh
curl --fail --silent --show-error -X POST \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  "http://localhost:${SCHEDULER_PORT}/scheduler/collections"
```

The response includes a collection_id. Workers create reports asynchronously;
wait briefly, then list them:

```sh
curl --fail --silent --show-error \
  -H "Authorization: Bearer $AP_MAESTRO_API_TOKEN" \
  "http://localhost:${SCHEDULER_PORT}/scheduler/reports"
```

The demo also requests snapshots automatically every 30 seconds.

## 4. Stop

```sh
docker compose stop
```

SQLite data and reports remain in Docker volumes. To start the same demo again,
keep the same token and run `docker compose up -d --wait`.

The default execution-history retention is seven days. This local demo uses
HTTP; see [README.md](README.md) for HTTPS, PostgreSQL, Kubernetes, writing your
own Scheduler subclasses, and attaching to an existing FastAPI application.
