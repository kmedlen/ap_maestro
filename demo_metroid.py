"""Persistent orchestration and dummy Samus data for the container demo."""

import asyncio
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import random
import sqlite3
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5


logger = logging.getLogger(__name__)
STEPS = (
    ("apply", "worker-upgrade", "samus.upgrade.requested"),
    ("explain", "worker-explain", "samus.upgrade.explain"),
    ("complete", "worker-complete", "samus.upgrade.complete"),
)
UPGRADES = (
    {"code": "morph_ball", "name": "Morph Ball", "description": "Samus can curl into a ball to pass through narrow tunnels."},
    {"code": "grapple_beam", "name": "Grapple Beam", "description": "Samus can attach her Arm Cannon to grapple points and swing across gaps."},
    {"code": "speed_booster", "name": "Speed Booster", "description": "With enough runway, Samus can build speed to break through obstacles."},
    {"code": "varia_suit", "name": "Varia Suit", "description": "Samus gains a protective suit with improved resistance to heat."},
    {"code": "gravity_suit", "name": "Gravity Suit", "description": "Samus gains a suit that allows unrestricted movement underwater.", "requires": "varia_suit"},
    {"code": "energy_tank", "name": "Energy Tank", "description": "Samus gains another 100 units of energy capacity.", "field": "energy_capacity", "amount": 100},
    {"code": "missile_tank", "name": "Missile Tank", "description": "Samus gains more missile capacity in this dummy simulation.", "field": "missile_capacity", "amount": 5},
)
LORE = (
    "The Chozo raised Samus on planet Zebes.",
    "Samus's Power Suit uses Chozo technology and was made specifically for her.",
    "Samus's Arm Cannon can fire both beam attacks and missiles.",
)
LORE_SOURCE = "https://metroid.nintendo.com/dread/news/metroid-dread-report-vol-5/"


@contextmanager
def _connect(database):
    with closing(sqlite3.connect(database)) as connection:
        connection.row_factory = sqlite3.Row
        with connection:
            yield connection


class SamusStore:
    def __init__(self, database):
        self.database = Path(database)

    def initialize(self):
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with _connect(self.database) as connection:
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS characters (
                    character_id TEXT PRIMARY KEY,
                    profile_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS applied_upgrades (
                    workflow_id TEXT PRIMARY KEY,
                    result_json TEXT NOT NULL
                );
            """)
            connection.execute(
                "INSERT OR IGNORE INTO characters VALUES (?, ?)",
                ("samus", json.dumps({
                    "character_id": "samus", "name": "Samus Aran",
                    "suit": "Power Suit", "energy_capacity": 99,
                    "missile_capacity": 5, "total_upgrades": 0,
                    "unlocks": [], "inventory": {},
                })),
            )

    def profile(self):
        with _connect(self.database) as connection:
            return json.loads(connection.execute(
                "SELECT profile_json FROM characters WHERE character_id = 'samus'"
            ).fetchone()[0])

    def apply(self, workflow_id):
        workflow_id = str(UUID(workflow_id))
        with _connect(self.database) as connection:
            connection.execute("BEGIN IMMEDIATE")
            previous = connection.execute(
                "SELECT result_json FROM applied_upgrades WHERE workflow_id = ?",
                (workflow_id,),
            ).fetchone()
            if previous is not None:
                return json.loads(previous[0])
            before = json.loads(connection.execute(
                "SELECT profile_json FROM characters WHERE character_id = 'samus'"
            ).fetchone()[0])
            after = json.loads(json.dumps(before))
            available = [item for item in UPGRADES if (
                ("field" in item or item["code"] not in after["unlocks"])
                and ("requires" not in item or item["requires"] in after["unlocks"])
            )]
            upgrade = random.choice(available)
            if "field" in upgrade:
                after[upgrade["field"]] += upgrade["amount"]
            else:
                after["unlocks"].append(upgrade["code"])
                if upgrade["code"] in ("varia_suit", "gravity_suit"):
                    after["suit"] = upgrade["name"]
            after["inventory"][upgrade["code"]] = after["inventory"].get(upgrade["code"], 0) + 1
            after["total_upgrades"] += 1
            result = {
                "workflow_id": workflow_id,
                "upgrade": {key: upgrade[key] for key in ("code", "name", "description")},
                "before": before, "after": after,
                "applied_at": datetime.now(timezone.utc).isoformat(),
            }
            connection.execute(
                "UPDATE characters SET profile_json = ? WHERE character_id = 'samus'",
                (json.dumps(after),),
            )
            connection.execute(
                "INSERT INTO applied_upgrades VALUES (?, ?)",
                (workflow_id, json.dumps(result)),
            )
            return result


class UpgradeWorkflow:
    def __init__(self, scheduler, database):
        self.scheduler = scheduler
        self.database = Path(database)

    def initialize(self):
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with _connect(self.database) as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS upgrade_workflows (
                    workflow_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    stage INTEGER NOT NULL,
                    results_json TEXT NOT NULL,
                    error TEXT,
                    notification_status TEXT NOT NULL,
                    observer_dispatch_id TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

    def active(self):
        with _connect(self.database) as connection:
            return connection.execute(
                "SELECT 1 FROM upgrade_workflows WHERE status IN ('queued', 'running', 'waiting') LIMIT 1"
            ).fetchone() is not None

    def create(self):
        workflow_id = str(uuid4())
        now = datetime.now(timezone.utc).isoformat()
        with _connect(self.database) as connection:
            connection.execute(
                "INSERT INTO upgrade_workflows VALUES (?, 'queued', 0, '{}', NULL, 'pending', NULL, ?, ?)",
                (workflow_id, now, now),
            )
        return self.read(workflow_id)

    def _decode(self, row):
        if row is None:
            return None
        run = dict(row)
        run["results"] = json.loads(run.pop("results_json"))
        run["current_step"] = STEPS[run["stage"]][0] if run["stage"] < len(STEPS) else None
        run["waiting_for"] = STEPS[run["stage"]][1] if run["status"] == "waiting" else None
        return run

    def read(self, workflow_id):
        with _connect(self.database) as connection:
            return self._decode(connection.execute(
                "SELECT * FROM upgrade_workflows WHERE workflow_id = ?", (str(workflow_id),)
            ).fetchone())

    def list(self, limit=20):
        with _connect(self.database) as connection:
            return [self._decode(row) for row in connection.execute(
                "SELECT * FROM upgrade_workflows ORDER BY rowid DESC LIMIT ?", (limit,)
            ).fetchall()]

    def profile(self):
        with _connect(self.database) as connection:
            row = connection.execute(
                "SELECT * FROM upgrade_workflows WHERE stage > 0 ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        run = self._decode(row)
        if run is None:
            return {"profile": None, "workflow_id": None, "applied_at": None}
        applied = run["results"]["apply"]
        return {
            "profile": applied["after"], "workflow_id": run["workflow_id"],
            "applied_at": applied["applied_at"],
        }

    def _save(self, run):
        with _connect(self.database) as connection:
            connection.execute("""
                UPDATE upgrade_workflows SET status = ?, stage = ?, results_json = ?,
                    error = ?, notification_status = ?, observer_dispatch_id = ?, updated_at = ?
                WHERE workflow_id = ?
            """, (
                run["status"], run["stage"], json.dumps(run["results"]), run["error"],
                run["notification_status"], run["observer_dispatch_id"],
                datetime.now(timezone.utc).isoformat(), run["workflow_id"],
            ))

    def dispatch_id(self, workflow_id, step):
        return str(uuid5(NAMESPACE_URL, f"ap-maestro/samus/{workflow_id}/{step}"))

    async def inspect(self, workflow_id):
        run = self.read(workflow_id)
        if run is not None:
            run["dispatches"] = {
                step: await self.scheduler.get_dispatch(self.dispatch_id(workflow_id, step))
                for step, worker_id, event in STEPS
            }
            run["observer_dispatch"] = (
                await self.scheduler.get_dispatch(run["observer_dispatch_id"])
                if run["observer_dispatch_id"] is not None else None
            )
        return run

    async def _notify_observers(self, run):
        message_id = self.dispatch_id(run["workflow_id"], "observers")
        record = await self.scheduler.get_dispatch(message_id)
        if record is None:
            observers = [worker_id for worker_id in self.scheduler.workers if worker_id.startswith("observer-")]
            if not observers:
                run["notification_status"] = "skipped"
                self._save(run)
                return
            await self.scheduler.dispatch({
                "event": "samus.upgrade.observed", "workflow_id": run["workflow_id"],
                "applied": run["results"]["apply"],
                "explanation": run["results"]["explain"],
                "completion": run["results"]["complete"],
            }, worker_ids=observers, message_id=message_id, max_attempts=3,
                retry_delay=1, idempotent=True, retry_unknown=True, execution_timeout=30)
        run["notification_status"] = "sent"
        run["observer_dispatch_id"] = message_id
        self._save(run)

    async def advance(self):
        with _connect(self.database) as connection:
            notification = self._decode(connection.execute(
                "SELECT * FROM upgrade_workflows WHERE status = 'completed' AND notification_status = 'pending' ORDER BY rowid LIMIT 1"
            ).fetchone())
            run = self._decode(connection.execute(
                "SELECT * FROM upgrade_workflows WHERE status IN ('queued', 'running', 'waiting') ORDER BY rowid LIMIT 1"
            ).fetchone())
        if notification is not None:
            try:
                await self._notify_observers(notification)
            except Exception:
                logger.exception("Observer notification failed for workflow %s", notification["workflow_id"])
        if run is None:
            return
        step, worker_id, event = STEPS[run["stage"]]
        message_id = self.dispatch_id(run["workflow_id"], step)
        record = await self.scheduler.get_dispatch(message_id)
        if record is None:
            if worker_id not in self.scheduler.workers:
                if run["status"] != "waiting":
                    run["status"] = "waiting"
                    self._save(run)
                    print(f"[workflow {run['workflow_id']}] waiting for {worker_id} at {step}", flush=True)
                return
            payload = {"event": event, "workflow_id": run["workflow_id"]}
            if run["stage"] >= 1:
                payload["applied"] = run["results"]["apply"]
            if run["stage"] >= 2:
                payload["explanation"] = run["results"]["explain"]
            await self.scheduler.dispatch(
                payload, worker_ids=[worker_id], message_id=message_id,
                max_attempts=3, retry_delay=1, idempotent=True,
                retry_unknown=True, execution_timeout=30,
            )
            run["status"] = "running"
            self._save(run)
            print(f"[workflow {run['workflow_id']}] sent {step} to {worker_id}", flush=True)
            return
        execution = record["executions"][0]
        if execution["status"] == "completed":
            result = execution["result"]
            if not isinstance(result, dict) or result.get("workflow_id") != run["workflow_id"]:
                run["status"] = "failed"
                run["error"] = f"Invalid result from {worker_id}"
                run["notification_status"] = "skipped"
            else:
                run["results"][step] = result
                run["stage"] += 1
                run["status"] = "completed" if run["stage"] == len(STEPS) else "running"
            self._save(run)
            print(f"[workflow {run['workflow_id']}] {step} acknowledged; status={run['status']}", flush=True)
        elif execution["status"] in ("failed", "unknown") and execution.get("retry_state") in ("exhausted", "not_retryable"):
            run["status"] = "failed"
            run["error"] = execution["error"] or execution["status"]
            run["notification_status"] = "skipped"
            self._save(run)
            print(f"[workflow {run['workflow_id']}] stopped at {step}: {run['error']}", flush=True)
        else:
            status = "running" if worker_id in self.scheduler.workers else "waiting"
            if run["status"] != status:
                run["status"] = status
                self._save(run)

    async def run(self):
        while True:
            try:
                await self.advance()
            except Exception:
                logger.exception("Upgrade workflow processing failed")
            await asyncio.sleep(.25)
