import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import random
import signal
import socket
from uuid import UUID

from ap_maestro import Scheduler
from demo_metroid import LORE, LORE_SOURCE, STEPS, SamusStore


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


class UpgradeWorker(SnapshotWorker):
    def __init__(self, assignment):
        super().__init__()
        self.assignment = assignment
        if assignment == "observer":
            self.worker_id = "observer-" + socket.gethostname()
        else:
            self.worker_id = next(worker_id for step, worker_id, event in STEPS if step == assignment)
        self.samus = SamusStore(os.environ.get("SAMUS_DB", "samus.db")) if assignment == "apply" else None

    async def handle_message(self, message):
        if not message.get("event", "").startswith("samus."):
            return await super().handle_message(message)
        workflow_id = str(UUID(message["workflow_id"]))
        expected = "samus.upgrade.observed" if self.assignment == "observer" else next(
            event for step, worker_id, event in STEPS if step == self.assignment
        )
        if message["event"] != expected:
            raise ValueError(f"{self.worker_id} cannot handle {message['event']}")
        if self.assignment == "apply":
            result = self.samus.apply(workflow_id)
            print(f"[apply {workflow_id}] Samus acquired {result['upgrade']['name']}; total upgrades={result['after']['total_upgrades']}", flush=True)
            return result
        applied = message["applied"]
        if applied["workflow_id"] != workflow_id:
            raise ValueError("Upgrade result belongs to a different workflow")
        total = applied["after"]["total_upgrades"]
        if self.assignment == "explain":
            explanation = (
                f"{applied['upgrade']['name']}: {applied['upgrade']['description']} "
                f"Energy {applied['before']['energy_capacity']} -> {applied['after']['energy_capacity']}; "
                f"missiles {applied['before']['missile_capacity']} -> {applied['after']['missile_capacity']}."
            )
            print(f"[explain {workflow_id}] {explanation}", flush=True)
            return {"workflow_id": workflow_id, "explanation": explanation}
        if self.assignment == "complete":
            if message["explanation"]["workflow_id"] != workflow_id:
                raise ValueError("Explanation belongs to a different workflow")
            print(f"[complete {workflow_id}] Power Suit upgrade complete: {applied['upgrade']['name']}; total upgrades={total}", flush=True)
            return {"workflow_id": workflow_id, "status": "complete", "total_upgrades": total}
        lore = random.choice(LORE)
        print(f"[observer {workflow_id}] total upgrades={total}; inventory={applied['after']['inventory']}; lore: {lore}", flush=True)
        return {"workflow_id": workflow_id, "total_upgrades": total, "lore": lore, "source": LORE_SOURCE}


async def run():
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, stopped.set)

    assignment = os.environ.get("WORKER_ROLE", "snapshot")
    if assignment not in ("snapshot", "apply", "explain", "complete", "observer"):
        raise ValueError("Unknown WORKER_ROLE")
    worker = SnapshotWorker() if assignment == "snapshot" else UpgradeWorker(assignment)
    if assignment == "apply":
        worker.samus.initialize()
    if assignment == "observer":
        print(f"[observer online] lore: {random.choice(LORE)}", flush=True)
    async with worker.start():
        print(f"Worker {worker.worker_id} running", flush=True)
        await stopped.wait()


if __name__ == "__main__":
    asyncio.run(run())
