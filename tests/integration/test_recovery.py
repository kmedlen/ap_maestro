"""Docker integration tests; invoke through tests/run_all.py."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]


def wait_for(callback, seconds=60):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = callback()
        if result:
            return result
        time.sleep(.15)
    raise AssertionError("Timed out waiting for integration-test state")


class DockerDemo:
    def __init__(self, policy=None, mode="normal", delay=0, metroid=False):
        self.env = os.environ.copy()
        run_id = self.env["AP_MAESTRO_TEST_RUN_ID"]
        self.project = "ap-maestro-it-" + run_id[:12] + "-" + uuid4().hex[:8]
        self.overlay = Path(self.env["AP_MAESTRO_TEST_DIRECTORY"]) / (self.project + ".yml")
        self.command = [
            "docker", "compose", "-p", self.project,
            "-f", str(ROOT / "docker-compose.yml"), "-f", str(self.overlay),
        ]
        self.policy = policy or {}
        self.mode = mode
        self.metroid = metroid
        self.delay = delay
        self.collections = []
        self.closed = False
        self.write_overlay()
        with Path(self.env["AP_MAESTRO_TEST_REGISTRY"]).open("a") as registry:
            registry.write(json.dumps({"project": self.project, "overlay": str(self.overlay)}) + "\n")

    def write_overlay(self):
        image = self.env["AP_MAESTRO_TEST_IMAGE"]
        labels = {"ap-maestro.test-run": self.env["AP_MAESTRO_TEST_RUN_ID"]}
        fixtures = str(ROOT / "tests/integration") + ":/fixtures:ro"
        server_env = {
            "PYTHONPATH": "/app", "COLLECTION_INTERVAL_SECONDS": "3600",
            "AP_MAESTRO_TEST_POLICY": json.dumps(self.policy),
        }
        special = {
            "image": image, "init": True, "restart": "no", "labels": labels,
            "stop_grace_period": "5s",
            "command": ["python", "-B", "-u", "/fixtures/fixture_app.py", "worker"],
            "environment": {
                "AP_MAESTRO_API_TOKEN": "${AP_MAESTRO_API_TOKEN:?Set token}",
                "PYTHONPATH": "/app", "SCHEDULER_URL": "ws://scheduler:8000/scheduler/signals",
                "REPORTS_DIR": "/reports", "AP_MAESTRO_TEST_MODE": self.mode,
                "AP_MAESTRO_TEST_DELAY": str(self.delay),
            },
            "volumes": [
                "demo-reports:/reports" + (":ro" if self.mode == "readonly" else ""),
                fixtures,
            ],
            "depends_on": {"scheduler": {"condition": "service_healthy"}},
        }
        if self.metroid:
            special["deploy"] = {"replicas": 0}
        lines = [
            "services:", "  scheduler:", "    ports: !reset []",
            "    image: " + image, '    restart: "no"',
            "    command: " + json.dumps(["python", "-B", "-u", "/fixtures/fixture_app.py", "scheduler"]),
            "    environment: " + json.dumps(server_env),
            "    volumes: " + json.dumps([fixtures]),
            "    labels: " + json.dumps(labels),
            "  worker:", "    image: " + image, '    restart: "no"',
            "    deploy: " + json.dumps({"replicas": 0 if self.metroid else 2}),
            "    environment: " + json.dumps({"WORKER_ROLE": "observer" if self.metroid else "snapshot"}),
            "    labels: " + json.dumps(labels),
            "  special-worker: " + json.dumps(special),
            "volumes: " + json.dumps({"scheduler-data": {"labels": labels}, "demo-reports": {"labels": labels}, "samus-data": {"labels": labels}}),
            "networks: " + json.dumps({"default": {"labels": labels}}),
        ]
        for worker_id in ("worker-upgrade", "worker-explain", "worker-complete"):
            core = {
                "image": image, "restart": "no", "labels": labels,
                "deploy": {"replicas": 1 if self.metroid else 0},
            }
            if self.metroid and worker_id == "worker-upgrade" and self.mode == "hold_apply_ack":
                core["environment"] = {"PYTHONPATH": "/app"}
                core["command"] = ["python", "-B", "-u", "/fixtures/fixture_app.py", "upgrade-worker"]
                core["volumes"] = [fixtures]
            lines.insert(-2, "  " + worker_id + ": " + json.dumps(core))
        self.overlay.write_text("\n".join(lines) + "\n")

    def run(self, command, source=None, timeout=180):
        result = subprocess.run(
            command, cwd=ROOT, env=self.env, input=source, timeout=timeout,
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        output = result.stdout.replace(self.env["AP_MAESTRO_API_TOKEN"], "[REDACTED]")
        if result.returncode:
            raise AssertionError(f"Command failed ({result.returncode}): {command!r}\n{output}")
        return output

    def dc(self, *args):
        return self.run(self.command + list(args))

    def start(self):
        print("Starting " + self.project, flush=True)
        self.dc("up", "--no-build", "-d", "--wait", "--wait-timeout", "120")
        self.scheduler = self.dc("ps", "-q", "scheduler").strip()
        self.special = self.dc("ps", "-q", "special-worker").strip()
        self.wait_count(3)

    def close(self):
        if not self.closed:
            self.dc("down", "--volumes", "--remove-orphans")
            self.closed = True

    def diagnostics(self):
        try:
            print(self.dc("logs", "--no-color"), flush=True)
            for collection_id in self.collections[-3:]:
                print(json.dumps(self.record(collection_id), indent=2), flush=True)
        except Exception as exc:
            print(f"Additional diagnostics unavailable: {exc}", flush=True)

    def execute(self, container, source):
        return self.run(["docker", "exec", "-i", container, "python", "-B", "-"], source, 25)

    def api(self, path, method="GET"):
        source = """import json, os, urllib.error, urllib.request
request = urllib.request.Request(
    'http://127.0.0.1:8000/scheduler/' + %r, method=%r,
    headers={'Authorization': 'Bearer ' + os.environ['AP_MAESTRO_API_TOKEN']},
)
try:
    with urllib.request.urlopen(request, timeout=5) as response:
        print(json.dumps({'status': response.status, 'data': json.load(response)}))
except urllib.error.HTTPError as error:
    print(json.dumps({'status': error.code, 'data': json.load(error)}))
""" % (path, method)
        return json.loads(self.execute(self.scheduler, source))

    def wait_count(self, expected):
        return wait_for(lambda: self.api("health")["data"].get("connected_workers") == expected)

    def post(self, expected=3):
        response = self.api("collections", "POST")
        assert response["status"] == 202, response
        assert response["data"]["connected_workers"] == expected, response
        collection_id = response["data"]["collection_id"]
        self.collections.append(collection_id)
        return collection_id

    def record(self, collection_id):
        response = self.api("collections/" + collection_id + "/executions")
        assert response["status"] == 200, response
        return response["data"]

    def special_record(self, collection_id):
        return next(row for row in self.record(collection_id)["executions"] if row["worker_id"] == "ci-special")

    def completed(self, collection_id, expected=3):
        def check():
            record = self.record(collection_id)
            rows = record["executions"]
            return record if len(rows) == expected and all(row["status"] == "completed" for row in rows) else None
        return wait_for(check)

    def reports(self, collection_id):
        response = self.api("reports?collection_id=" + collection_id)
        assert response["status"] == 200, response
        return response["data"]

    def state(self, container):
        return json.loads(self.run(["docker", "inspect", "--format", "{{json .State}}", container]))

    def ready(self):
        self.execute(self.scheduler, """import os, time, urllib.request
for _ in range(100):
    try:
        request = urllib.request.Request('http://127.0.0.1:8000/scheduler/health', headers={'Authorization': 'Bearer ' + os.environ['AP_MAESTRO_API_TOKEN']})
        urllib.request.urlopen(request, timeout=2).close()
        break
    except OSError:
        time.sleep(.1)
else:
    raise AssertionError('Scheduler did not become ready')
""")

    def replace_special(self, mode="normal", delay=0):
        self.mode, self.delay = mode, delay
        self.write_overlay()
        self.dc("up", "--no-build", "-d", "--no-deps", "--force-recreate", "special-worker")
        self.special = self.dc("ps", "-q", "special-worker").strip()
        self.wait_count(3)

    def artifact(self, collection_id, first=False):
        source = """import json
from pathlib import Path
collection_id = %r
if %r:
    print(Path('/reports/' + collection_id + '.first.audit').read_text())
else:
    path = Path('/reports/' + collection_id + '-ci-special.json')
    print(json.dumps({'contents': path.read_text(), 'mtime_ns': path.stat().st_mtime_ns}))
""" % (collection_id, first)
        return json.loads(self.execute(self.scheduler, source))

    def integrity(self):
        return self.execute(self.scheduler, """import sqlite3
with sqlite3.connect('file:/data/scheduler.db?mode=ro', uri=True) as connection:
    print(connection.execute('PRAGMA integrity_check').fetchone()[0])
""").strip()


class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        required = (
            "AP_MAESTRO_TEST_RUN_ID", "AP_MAESTRO_TEST_IMAGE",
            "AP_MAESTRO_TEST_DIRECTORY", "AP_MAESTRO_TEST_REGISTRY",
            "AP_MAESTRO_API_TOKEN",
        )
        if not all(os.environ.get(name) for name in required):
            raise RuntimeError("Run integration tests with tests/run_all.py")

    def demo(self, **kwargs):
        self.instance = DockerDemo(**kwargs)
        self.addCleanup(self.instance.close)
        self.instance.start()
        return self.instance

    def tearDown(self):
        result = self._outcome.result
        failed = any(test is self for test, traceback in result.failures + result.errors)
        if failed and hasattr(self, "instance"):
            self.instance.diagnostics()

    def test_sqlite_backup_restores_history_deadlines_and_persisted_job(self):
        policy = {
            "max_attempts": 3, "retry_delay": .25,
            "idempotent": True, "execution_timeout": 20,
        }
        source = self.demo(policy=policy, mode="fail_once")
        completed_id = source.post()
        completed = source.completed(completed_id)
        self.assertEqual(source.special_record(completed_id)["attempts"], 2)
        source.execute(source.scheduler, """import sys
from datetime import datetime, timedelta, timezone
sys.path.insert(0, '/fixtures')
from fixture_app import record_restored_job
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
from apscheduler.schedulers.background import BackgroundScheduler
scheduler = BackgroundScheduler(jobstores={'default': SQLAlchemyJobStore(url='sqlite:////data/scheduler.db')})
scheduler.start(paused=True)
try:
    scheduler.add_job(record_restored_job, 'date', id='restore-once',
                      run_date=datetime.now(timezone.utc) + timedelta(seconds=45),
                      misfire_grace_time=None)
finally:
    scheduler.shutdown()
""")
        self.assertIn("restore-once", [job["id"] for job in source.api("schedules")["data"]])
        source.replace_special("hold_ack")
        interrupted_id = source.post()
        wait_for(lambda: len(source.reports(interrupted_id)) == 3)
        wait_for(lambda: all(
            row["worker_id"] == "ci-special" or row["status"] == "completed"
            for row in source.record(interrupted_id)["executions"]
        ))
        pending = source.special_record(interrupted_id)
        self.assertEqual(pending["status"], "pending")
        result = source.execute(source.scheduler, """from contextlib import closing
import json, sqlite3
with closing(sqlite3.connect('file:/data/scheduler.db?mode=ro', uri=True)) as src, closing(sqlite3.connect('/data/scheduler-backup.db')) as dst:
    src.backup(dst)
    assert dst.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert dst.execute('PRAGMA foreign_key_check').fetchall() == []
    status = dst.execute('SELECT status FROM ap_maestro_executions WHERE message_id = ? AND worker_id = ?', (%r, 'ci-special')).fetchone()[0]
    print(json.dumps({'status': status}))
""" % interrupted_id)
        self.assertEqual(json.loads(result)["status"], "pending")
        after_backup_id = source.post()
        self.assertEqual(source.api("collections/" + after_backup_id + "/executions")["status"], 200)
        backup = Path(source.env["AP_MAESTRO_TEST_DIRECTORY"]) / "scheduler-backup.db"
        source.run(["docker", "cp", source.scheduler + ":/data/scheduler-backup.db", str(backup)])
        source.dc("stop")

        restored = self.demo(policy=policy)
        self.assertEqual(restored.api("collections/" + completed_id + "/executions")["status"], 404)
        restored.dc("stop")
        restored.run(["docker", "cp", str(backup), restored.scheduler + ":/data/restore.sqlite"])
        restored.dc("run", "--rm", "--no-deps", "-T", "--entrypoint", "python", "scheduler", "-B", "-c", """from contextlib import closing
import sqlite3
with closing(sqlite3.connect('file:/data/restore.sqlite?mode=ro', uri=True)) as src, closing(sqlite3.connect('/data/scheduler.db')) as dst:
    assert src.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert src.execute('PRAGMA foreign_key_check').fetchall() == []
    src.backup(dst)
    assert dst.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    assert dst.execute('PRAGMA foreign_key_check').fetchall() == []
""")
        deadline = datetime.fromisoformat(pending["deadline_at"])
        time.sleep(max(0, (deadline - datetime.now(timezone.utc)).total_seconds()) + 1)
        restored.dc("start", "scheduler")
        restored.ready()
        restored.wait_count(0)
        self.assertEqual(restored.record(completed_id), completed)
        self.assertEqual(restored.api("collections/" + after_backup_id + "/executions")["status"], 404)
        recovered = restored.special_record(interrupted_id)
        self.assertEqual(recovered["status"], "unknown")
        self.assertEqual(recovered["error"], "Execution deadline exceeded")
        self.assertEqual(recovered["retry_state"], "not_retryable")
        self.assertEqual(recovered["deadline_at"], pending["deadline_at"])
        self.assertEqual(recovered["attempt_history"][0]["attempt_id"], pending["attempt_history"][0]["attempt_id"])
        self.assertIsNotNone(recovered["timed_out_at"])
        self.assertEqual(restored.record(interrupted_id)["retry_policy"], completed["retry_policy"])
        self.assertEqual(restored.record(interrupted_id)["execution_timeout"], 20)
        self.assertEqual(restored.reports(completed_id), [])
        restored.dc("start", "worker", "special-worker")
        restored.wait_count(3)
        fresh_id = restored.post()
        restored.completed(fresh_id)
        self.assertEqual(len(restored.reports(fresh_id)), 3)
        wait_for(lambda: restored.execute(restored.scheduler, "from pathlib import Path\nprint(Path('/data/restored-job.audit').exists())").strip() == "True", seconds=90)
        self.assertEqual(restored.execute(restored.scheduler, "from pathlib import Path\nprint(Path('/data/restored-job.audit').read_text().count('executed'))").strip(), "1")
        self.assertNotIn("restore-once", [job["id"] for job in restored.api("schedules")["data"]])
        self.assertEqual(restored.integrity(), "ok")

    def test_worker_crash_recovery(self):
        demo = self.demo()
        baseline = demo.completed(demo.post())
        identities = {row["worker_id"] for row in baseline["executions"]}
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.special])
        demo.wait_count(2)
        self.assertEqual(demo.state(demo.special)["ExitCode"], 137)
        self.assertIn("Worker ci-special disconnected:", demo.run(["docker", "logs", demo.scheduler]))
        outage = demo.post(expected=2)
        demo.completed(outage, expected=2)
        self.assertEqual(len(demo.reports(outage)), 2)
        demo.run(["docker", "start", demo.special])
        demo.wait_count(3)
        recovered_id = demo.post()
        recovered = demo.completed(recovered_id)
        self.assertEqual({row["worker_id"] for row in recovered["executions"]}, identities)
        self.assertEqual(len(demo.reports(recovered_id)), 3)

    def test_scheduler_crash_preserves_execution_history(self):
        demo = self.demo()
        baseline_id = demo.post()
        baseline = demo.completed(baseline_id)
        demo.replace_special("hold_ack")
        interrupted_id = demo.post()
        wait_for(lambda: len(demo.reports(interrupted_id)) == 3)
        self.assertEqual(demo.special_record(interrupted_id)["status"], "pending")
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.scheduler])
        demo.dc("stop", "special-worker")
        demo.run(["docker", "start", demo.scheduler])
        demo.ready()
        self.assertEqual(demo.special_record(interrupted_id)["status"], "unknown")
        self.assertEqual(demo.record(baseline_id), baseline)
        demo.replace_special()
        demo.completed(demo.post())
        self.assertEqual(demo.integrity(), "ok")

    def test_transient_handler_failure_retries_then_succeeds(self):
        demo = self.demo(policy={"max_attempts": 3, "retry_delay": .25, "idempotent": True}, mode="fail_twice")
        collection_id = demo.post()
        record = demo.completed(collection_id)
        special = demo.special_record(collection_id)
        self.assertEqual(special["attempts"], 3)
        self.assertEqual(special["retry_state"], "completed")
        history = special["attempt_history"]
        self.assertEqual([row["status"] for row in history], ["failed", "failed", "completed"])
        self.assertEqual(len({row["attempt_id"] for row in history}), 3)
        for previous, current in zip(history, history[1:]):
            self.assertGreaterEqual((datetime.fromisoformat(current["started_at"]) - datetime.fromisoformat(previous["finished_at"])).total_seconds(), .25)
        self.assertTrue(all(row["attempts"] == 1 for row in record["executions"] if row["worker_id"] != "ci-special"))
        self.assertEqual(len(demo.reports(collection_id)), 3)

    def test_permanent_report_write_failure_exhausts_retries(self):
        demo = self.demo(policy={"max_attempts": 3, "retry_delay": .25, "idempotent": True}, mode="readonly")
        started = demo.state(demo.special)["StartedAt"]
        collection_id = demo.post()
        row = wait_for(lambda: (lambda row: row if row.get("retry_state") == "exhausted" else None)(demo.special_record(collection_id)))
        self.assertEqual(row["attempts"], 3)
        self.assertIn("Read-only file system", row["error"])
        self.assertEqual([attempt["status"] for attempt in row["attempt_history"]], ["failed"] * 3)
        time.sleep(1.4)
        self.assertEqual(demo.special_record(collection_id), row)
        self.assertEqual(demo.state(demo.special)["StartedAt"], started)
        self.assertTrue(demo.state(demo.special)["Running"])
        self.assertEqual(len(demo.reports(collection_id)), 2)

    def test_unknown_outcome_is_not_retried_by_default(self):
        demo = self.demo(policy={"max_attempts": 3, "retry_delay": .25, "idempotent": True}, mode="hold_ack")
        collection_id = demo.post()
        wait_for(lambda: len(demo.reports(collection_id)) == 3)
        before = demo.artifact(collection_id)
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.special])
        demo.wait_count(2)
        row = demo.special_record(collection_id)
        self.assertEqual(row["status"], "unknown")
        self.assertEqual(row["retry_state"], "not_retryable")
        demo.replace_special()
        time.sleep(1.4)
        self.assertEqual(demo.special_record(collection_id), row)
        self.assertEqual(demo.artifact(collection_id), before)

    def test_unknown_retry_reuses_report_after_reconnect(self):
        demo = self.demo(policy={"max_attempts": 3, "retry_delay": .25, "idempotent": True, "retry_unknown": True}, mode="hold_ack")
        collection_id = demo.post()
        wait_for(lambda: len(demo.reports(collection_id)) == 3)
        before = demo.artifact(collection_id)
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.special])
        demo.wait_count(2)
        time.sleep(1.4)
        self.assertEqual(demo.special_record(collection_id)["attempts"], 1)
        demo.replace_special()
        demo.completed(collection_id)
        row = demo.special_record(collection_id)
        self.assertEqual(row["attempts"], 2)
        self.assertEqual([attempt["status"] for attempt in row["attempt_history"]], ["unknown", "completed"])
        self.assertEqual(demo.artifact(collection_id), before)

    def test_deadline_expires_connected_worker_and_accepts_late_ack(self):
        demo = self.demo(policy={"execution_timeout": 1}, mode="slow", delay=4.5)
        started = demo.state(demo.special)["StartedAt"]
        collection_id = demo.post()
        expired = wait_for(lambda: (lambda row: row if row["status"] == "unknown" else None)(demo.special_record(collection_id)))
        self.assertEqual(expired["error"], "Execution deadline exceeded")
        self.assertEqual(expired["retry_state"], "not_retryable")
        self.assertEqual(demo.api("health")["data"]["connected_workers"], 3)
        demo.completed(collection_id)
        completed = demo.special_record(collection_id)
        self.assertEqual(completed["attempts"], 1)
        self.assertEqual(completed["timed_out_at"], expired["timed_out_at"])
        self.assertEqual(completed["attempt_history"][0]["timed_out_at"], expired["timed_out_at"])
        self.assertEqual(demo.state(demo.special)["StartedAt"], started)

    def test_timed_retry_has_fresh_deadline_and_rejects_stale_ack(self):
        demo = self.demo(policy={"execution_timeout": 3, "max_attempts": 2, "retry_delay": .25, "idempotent": True, "retry_unknown": True}, mode="first_slow", delay=5.5)
        collection_id = demo.post()
        wait_for(lambda: "SECOND_ACTIVE " + collection_id in demo.run(["docker", "logs", demo.special]))
        waiting = demo.special_record(collection_id)
        self.assertEqual(waiting["attempts"], 2)
        self.assertNotEqual(waiting["status"], "completed")
        demo.execute(demo.special, "from pathlib import Path\nPath('/reports/' + %r + '.release.audit').touch()" % collection_id)
        demo.completed(collection_id)
        row = demo.special_record(collection_id)
        first, second = row["attempt_history"]
        self.assertEqual([first["status"], second["status"]], ["unknown", "completed"])
        self.assertIsNotNone(first["timed_out_at"])
        self.assertNotEqual(first["attempt_id"], second["attempt_id"])
        self.assertGreater(datetime.fromisoformat(second["deadline_at"]), datetime.fromisoformat(first["deadline_at"]))
        self.assertAlmostEqual((datetime.fromisoformat(second["deadline_at"]) - datetime.fromisoformat(second["started_at"])).total_seconds(), 3)
        self.assertEqual(demo.artifact(collection_id), demo.artifact(collection_id, first=True))

    def test_scheduled_retry_survives_scheduler_restart(self):
        demo = self.demo(policy={"max_attempts": 3, "retry_delay": 3, "idempotent": True}, mode="fail_once")
        collection_id = demo.post()
        row = wait_for(lambda: (lambda row: row if row.get("retry_state") == "scheduled" else None)(demo.special_record(collection_id)))
        self.assertEqual(row["attempts"], 1)
        first = row["attempt_history"][0]
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.scheduler])
        demo.run(["docker", "start", demo.scheduler])
        demo.ready()
        demo.completed(collection_id)
        restored = demo.special_record(collection_id)
        self.assertEqual(restored["attempts"], 2)
        self.assertEqual(restored["attempt_history"][0], first)
        self.assertEqual(demo.integrity(), "ok")

    def test_expired_deadline_is_recovered_after_scheduler_downtime(self):
        demo = self.demo(policy={"execution_timeout": 2}, mode="slow", delay=30)
        collection_id = demo.post()
        row = demo.special_record(collection_id)
        self.assertEqual(row["status"], "pending")
        demo.run(["docker", "kill", "--signal", "SIGKILL", demo.scheduler])
        time.sleep(3)
        demo.run(["docker", "start", demo.scheduler])
        demo.ready()
        restored = demo.special_record(collection_id)
        self.assertEqual(restored["status"], "unknown")
        self.assertEqual(restored["error"], "Execution deadline exceeded")
        self.assertEqual(restored["deadline_at"], row["deadline_at"])
        self.assertIsNotNone(restored["timed_out_at"])
        demo.replace_special()
        demo.completed(demo.post())
        self.assertEqual(demo.integrity(), "ok")
