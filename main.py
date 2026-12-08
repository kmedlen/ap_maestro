import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
from typing import Any, Literal
from uuid import UUID, uuid4

from apscheduler.triggers.interval import IntervalTrigger
from fastapi import HTTPException
from pydantic import BaseModel

from ap_maestro import Scheduler


REPORTS_DIR = Path(os.environ.get("REPORTS_DIR", "reports"))

node = Scheduler(
    role="scheduler",
    datastore_url=os.environ.get(
        "DATASTORE_URL", "sqlite:///scheduler.db"
    ),
    serve=True,
    host="0.0.0.0",
)
ready = False


class Collection(BaseModel):
    collection_id: UUID
    requested_at: datetime
    connected_workers: int


class Report(BaseModel):
    collection_id: UUID
    worker_id: str
    requested_at: datetime
    collected_at: datetime
    python_version: str
    platform: str
    cpu_count: int | None


class RetryPolicy(BaseModel):
    max_attempts: int
    retry_delay: float
    idempotent: bool
    retry_unknown: bool


class ExecutionAttempt(BaseModel):
    attempt_number: int
    attempt_id: str
    status: Literal["pending", "completed", "failed", "unknown"]
    result: Any
    error: str | None
    started_at: datetime
    finished_at: datetime | None
    deadline_at: datetime | None = None
    timed_out_at: datetime | None = None


class ExecutionRecord(BaseModel):
    worker_id: str
    status: Literal["pending", "completed", "failed", "unknown"]
    attempts: int
    result: Any
    error: str | None
    updated_at: datetime
    retry_state: Literal["waiting", "scheduled", "completed", "exhausted", "not_retryable"] | None = None
    next_retry_at: datetime | None = None
    attempt_history: list[ExecutionAttempt] | None = None
    deadline_at: datetime | None = None
    timed_out_at: datetime | None = None


class DispatchRecord(BaseModel):
    message_id: str
    payload: Any
    created_at: datetime
    executions: list[ExecutionRecord]
    retry_policy: RetryPolicy | None = None
    execution_timeout: float | None = None


@node.router.get("/health")
async def health():
    if not ready:
        raise HTTPException(status_code=503, detail="Scheduler starting")
    return {
        "status": "ready",
        "connected_workers": len(node.connections),
    }


@node.router.post(
    "/collections",
    status_code=202,
    response_model=Collection,
    responses={503: {"description": "No workers connected"}},
)
async def collect_snapshots():
    if not node.connections:
        raise HTTPException(
            status_code=503, detail="No workers connected"
        )

    collection = Collection(
        collection_id=uuid4(),
        requested_at=datetime.now(timezone.utc),
        connected_workers=len(node.connections),
    )
    await node.dispatch({
        "event": "snapshot.requested",
        **collection.model_dump(mode="json"),
    }, message_id=str(collection.collection_id))
    print(
        f"Requested collection {collection.collection_id} "
        f"from {collection.connected_workers} connected workers",
        flush=True,
    )
    return collection


@node.router.get(
    "/collections/{collection_id}/executions",
    response_model=DispatchRecord,
    response_model_exclude_unset=True,
    responses={404: {"description": "Unknown collection"}},
)
async def collection_executions(collection_id: UUID):
    record = await node.get_dispatch(str(collection_id))
    if record is None:
        raise HTTPException(status_code=404, detail="Unknown collection")
    return record


@node.router.get("/reports", response_model=list[Report])
def list_reports(collection_id: UUID | None = None):
    pattern = (
        f"{collection_id}-*.json"
        if collection_id is not None
        else "*.json"
    )
    return [
        json.loads(path.read_text())
        for path in sorted(REPORTS_DIR.glob(pattern))
    ]


@node.router.get("/schedules")
async def list_schedules():
    schedules = node.scheduler.get_jobs()
    return [
        {
            "id": schedule.id,
            "next_fire_time": schedule.next_run_time,
        }
        for schedule in schedules
    ]


async def heartbeat():
    if node.connections:
        await collect_snapshots()


async def run():
    global ready

    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, stopped.set)

    async with node.start():
        node.scheduler.add_job(
            heartbeat,
            IntervalTrigger(
                seconds=int(os.environ.get(
                    "COLLECTION_INTERVAL_SECONDS", "30"
                ))
            ),
            id="heartbeat",
            replace_existing=True,
            next_run_time=datetime.now(timezone.utc),
        )
        ready = True
        try:
            await stopped.wait()
        finally:
            ready = False


if __name__ == "__main__":
    asyncio.run(run())
