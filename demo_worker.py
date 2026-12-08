import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import signal
import socket
from uuid import UUID

from ap_maestro import Scheduler


class SnapshotWorker(Scheduler):
    def __init__(self):
        super().__init__(
            role="worker",
            scheduler_url=os.environ.get(
                "SCHEDULER_URL",
                "ws://localhost:8000/scheduler/signals",
            ),
        )
        self.worker_id = socket.gethostname()
        self.reports_dir = Path(
            os.environ.get("REPORTS_DIR", "reports")
        )

    async def handle_message(self, message):
        if message["event"] != "snapshot.requested":
            return

        collection_id = str(UUID(message["collection_id"]))
        destination = self.reports_dir / (
            f"{collection_id}-{self.worker_id}.json"
        )
        if destination.exists():
            return {"report_path": str(destination)}
        report = {
            "collection_id": collection_id,
            "worker_id": self.worker_id,
            "requested_at": message["requested_at"],
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
        }

        self.reports_dir.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(json.dumps(report, indent=2) + "\n")
        temporary.replace(destination)
        print(f"Saved report {destination.name}", flush=True)
        return {"report_path": str(destination)}


async def run():
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, stopped.set)

    worker = SnapshotWorker()
    async with worker.start():
        print(f"Worker {worker.worker_id} running", flush=True)
        await stopped.wait()


if __name__ == "__main__":
    asyncio.run(run())
