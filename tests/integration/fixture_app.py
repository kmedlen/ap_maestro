"""Container-only fixtures for recovery, retry, and deadline scenarios."""

import asyncio
import json
import os
from pathlib import Path
import sys


async def no_auto():
    pass


def record_restored_job():
    with Path("/data/restored-job.audit").open("a") as marker:
        marker.write("executed\n")


def run_scheduler():
    import main

    original = main.node.dispatch
    policy = json.loads(os.environ["AP_MAESTRO_TEST_POLICY"])

    async def dispatch(message, **kwargs):
        kwargs.update(policy)
        return await original(message, **kwargs)

    main.node.dispatch = dispatch
    main.heartbeat = no_auto
    asyncio.run(main.run())


def run_worker():
    import demo_worker

    class FixtureWorker(demo_worker.SnapshotWorker):
        def __init__(self):
            super().__init__()
            self.worker_id = "ci-special"
            self.calls = {}

        async def handle_message(self, message):
            collection_id = message["collection_id"]
            count = self.calls.get(collection_id, 0) + 1
            self.calls[collection_id] = count
            mode = os.environ["AP_MAESTRO_TEST_MODE"]
            print(f"HANDLER_ENTER {collection_id} {count}", flush=True)
            if (mode == "fail_twice" and count < 3) or (mode == "fail_once" and count == 1):
                raise OSError("temporary fixture failure")
            if mode == "slow" or (mode == "first_slow" and count == 1):
                await asyncio.sleep(float(os.environ["AP_MAESTRO_TEST_DELAY"]))
            if mode == "first_slow" and count > 1:
                print(f"SECOND_ACTIVE {collection_id}", flush=True)
                while not Path(f"/reports/{collection_id}.release.audit").exists():
                    await asyncio.sleep(.05)
            result = await super().handle_message(message)
            if mode == "first_slow" and count == 1:
                report = Path(result["report_path"])
                Path(f"/reports/{collection_id}.first.audit").write_text(json.dumps({
                    "contents": report.read_text(), "mtime_ns": report.stat().st_mtime_ns,
                }))
            if mode == "hold_ack":
                print(f"HOLD_ACK {collection_id}", flush=True)
                await asyncio.Event().wait()
            return result

    demo_worker.SnapshotWorker = FixtureWorker
    asyncio.run(demo_worker.run())


def run_upgrade_worker():
    import demo_worker

    class HeldUpgradeWorker(demo_worker.UpgradeWorker):
        async def handle_message(self, message):
            result = await super().handle_message(message)
            print("HOLD_UPGRADE_ACK " + message["workflow_id"], flush=True)
            await asyncio.Event().wait()
            return result

    demo_worker.UpgradeWorker = HeldUpgradeWorker
    asyncio.run(demo_worker.run())


if __name__ == "__main__":
    if sys.argv[1] == "scheduler":
        run_scheduler()
    elif sys.argv[1] == "upgrade-worker":
        run_upgrade_worker()
    elif sys.argv[1] == "worker":
        run_worker()
    else:
        raise SystemExit("Expected scheduler or worker fixture role")
