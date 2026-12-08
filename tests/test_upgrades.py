import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

from sqlalchemy import create_engine

from ap_maestro import Scheduler
from ap_maestro.executions import ExecutionStore
from demo_metroid import LORE, STEPS, UPGRADES, SamusStore, UpgradeWorkflow
from demo_worker import UpgradeWorker
import main as demo


class SamusStoreTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database = Path(self.directory.name) / 'samus.db'
        self.store = SamusStore(self.database)
        self.store.initialize()

    def test_repeat_delivery_returns_original_result_without_another_upgrade(self):
        first_id, second_id = str(uuid4()), str(uuid4())
        tank = next(item for item in UPGRADES if item['code'] == 'energy_tank')
        with patch('demo_metroid.random.choice', return_value=tank):
            first = self.store.apply(first_id)
            second = self.store.apply(second_id)
        with patch('demo_metroid.random.choice', side_effect=AssertionError('upgrade chosen twice')):
            repeated = self.store.apply(first_id)
        self.assertEqual(repeated, first)
        self.assertEqual(first['after']['energy_capacity'], 199)
        self.assertEqual(second['after']['energy_capacity'], 299)
        self.assertEqual(self.store.profile()['total_upgrades'], 2)
        self.store.initialize()
        self.assertEqual(self.store.profile()['total_upgrades'], 2)

    def test_suit_prerequisite_and_repeatable_upgrades(self):
        choices = []
        def choose(items):
            choices.append([item['code'] for item in items])
            return next(item for item in items if item['code'] == ('varia_suit' if len(choices) == 1 else 'gravity_suit'))
        with patch('demo_metroid.random.choice', side_effect=choose):
            self.store.apply(str(uuid4()))
            self.store.apply(str(uuid4()))
        self.assertNotIn('gravity_suit', choices[0])
        self.assertIn('gravity_suit', choices[1])
        self.assertEqual(self.store.profile()['suit'], 'Gravity Suit')
        self.assertEqual(self.store.profile()['total_upgrades'], 2)

    def test_upgrade_and_idempotence_record_roll_back_together(self):
        with sqlite3.connect(self.database) as connection:
            connection.execute("CREATE TRIGGER reject_upgrade BEFORE INSERT ON applied_upgrades BEGIN SELECT RAISE(ABORT, 'upgrade failure'); END")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'upgrade failure'):
            self.store.apply(str(uuid4()))
        self.assertEqual(self.store.profile()['total_upgrades'], 0)
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM applied_upgrades').fetchone()[0], 0)


class UpgradeWorkflowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)
        self.engine = create_engine('sqlite:///' + str(self.path / 'scheduler.db'))
        self.addCleanup(self.engine.dispose)
        self.store = ExecutionStore(self.engine)
        self.store.initialize()
        self.node = Scheduler(role='scheduler', api_token='upgrade-test-only-token')
        self.node.scheduler = MagicMock(running=True)
        self.node._execution_store = self.store
        self.workflows = UpgradeWorkflow(self.node, self.path / 'workflows.db')
        self.workflows.initialize()
        self.deliveries = []
        self.workers = {}
        self.sessions = {}
        for step, worker_id, event in STEPS:
            self.connect(step)

    def connect(self, assignment, worker_id=None, handler=None, acknowledge=True):
        with patch.dict('os.environ', {'SAMUS_DB': str(self.path / 'samus.db')}):
            worker = UpgradeWorker(assignment)
        if worker_id is not None:
            worker.worker_id = worker_id
        if worker.samus is not None:
            worker.samus.initialize()
        if handler is not None:
            worker.handle_message = handler
        websocket = AsyncMock()
        session = str(uuid4())
        self.node.workers[worker.worker_id] = websocket
        self.node.connections.add(websocket)
        self.node._worker_sessions[worker.worker_id] = session
        self.node._dispatch_workers.add(worker.worker_id)
        self.node._retry_workers.add(worker.worker_id)
        self.workers[worker.worker_id] = worker
        self.sessions[worker.worker_id] = websocket
        async def send(envelope):
            self.deliveries.append((assignment, envelope['payload']['workflow_id']))
            try:
                with patch('builtins.print'):
                    result = await worker.handle_message(envelope['payload'])
            except Exception as exc:
                if acknowledge:
                    self.store.acknowledge(envelope['message_id'], worker.worker_id, session, 'failed', error=str(exc), attempt_id=envelope.get('attempt_id'))
            else:
                if acknowledge:
                    self.store.acknowledge(envelope['message_id'], worker.worker_id, session, 'completed', result=result, attempt_id=envelope.get('attempt_id'))
        websocket.send_json.side_effect = send
        return worker

    async def finish(self, workflow_id):
        with patch('builtins.print'):
            for _ in range(20):
                await self.workflows.advance()
                if self.workflows.read(workflow_id)['status'] in ('completed', 'failed'):
                    await self.workflows.advance()
                    return await self.workflows.inspect(workflow_id)
        self.fail('Workflow did not finish')

    async def test_stages_pass_results_in_order_and_keep_durable_evidence(self):
        workflow_id = self.workflows.create()['workflow_id']
        result = await self.finish(workflow_id)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual([step for step, run_id in self.deliveries], ['apply', 'explain', 'complete'])
        self.assertEqual(result['results']['apply']['after']['total_upgrades'], 1)
        self.assertIn(result['results']['apply']['upgrade']['name'], result['results']['explain']['explanation'])
        self.assertEqual(result['results']['complete']['total_upgrades'], 1)
        self.assertEqual(result['notification_status'], 'skipped')
        for step, worker_id, event in STEPS:
            self.assertEqual([row['worker_id'] for row in result['dispatches'][step]['executions']], [worker_id])
            self.assertEqual(result['dispatches'][step]['executions'][0]['status'], 'completed')
        before = list(self.deliveries)
        await self.workflows.advance()
        self.assertEqual(self.deliveries, before)
        self.assertEqual(self.workflows.profile()['profile']['total_upgrades'], 1)

    async def test_missing_worker_pauses_and_controller_restart_resumes(self):
        await self.node._disconnect('worker-explain', self.sessions['worker-explain'], 'test pause')
        workflow_id = self.workflows.create()['workflow_id']
        with patch('builtins.print'):
            for _ in range(3):
                await self.workflows.advance()
        run = self.workflows.read(workflow_id)
        self.assertEqual(run['status'], 'waiting')
        self.assertEqual(run['waiting_for'], 'worker-explain')
        self.assertEqual([step for step, run_id in self.deliveries], ['apply'])
        self.workflows = UpgradeWorkflow(self.node, self.path / 'workflows.db')
        self.workflows.initialize()
        self.connect('explain')
        run = await self.finish(workflow_id)
        self.assertEqual(run['status'], 'completed')
        self.assertEqual(self.workers['worker-upgrade'].samus.profile()['total_upgrades'], 1)
        self.assertEqual([step for step, run_id in self.deliveries], ['apply', 'explain', 'complete'])

    async def test_unknown_apply_retry_does_not_apply_another_random_upgrade(self):
        self.connect('apply', acknowledge=False)
        workflow_id = self.workflows.create()['workflow_id']
        with patch('builtins.print'):
            await self.workflows.advance()
        await self.node._disconnect('worker-upgrade', self.sessions['worker-upgrade'], 'lost acknowledgement')
        self.connect('apply')
        with patch('ap_maestro.executions.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime.now(timezone.utc) + timedelta(seconds=2)
            await self.node._retry_due()
        result = await self.finish(workflow_id)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['dispatches']['apply']['executions'][0]['attempts'], 2)
        self.assertEqual(self.workers['worker-upgrade'].samus.profile()['total_upgrades'], 1)

    async def test_terminal_failure_prevents_completion_and_observer_notification(self):
        self.connect('explain', handler=AsyncMock(side_effect=OSError('explanation unavailable')))
        self.connect('observer', worker_id='observer-test')
        workflow_id = self.workflows.create()['workflow_id']
        with patch('builtins.print'):
            for _ in range(3):
                await self.workflows.advance()
        for seconds in (2, 4):
            with patch('ap_maestro.executions.datetime', wraps=datetime) as clock:
                clock.now.return_value = datetime.now(timezone.utc) + timedelta(seconds=seconds)
                await self.node._retry_due()
        with patch('builtins.print'):
            await self.workflows.advance()
        run = await self.workflows.inspect(workflow_id)
        self.assertEqual(run['status'], 'failed')
        self.assertEqual(run['error'], 'explanation unavailable')
        self.assertEqual(run['notification_status'], 'skipped')
        self.assertIsNone(run['dispatches']['complete'])
        self.assertFalse(any(step in ('complete', 'observer') for step, run_id in self.deliveries))

    async def test_extra_observers_receive_inventory_after_required_stages(self):
        self.connect('observer', worker_id='observer-one')
        self.connect('observer', worker_id='observer-two')
        workflow_id = self.workflows.create()['workflow_id']
        result = await self.finish(workflow_id)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual([step for step, run_id in self.deliveries][:3], ['apply', 'explain', 'complete'])
        self.assertEqual([step for step, run_id in self.deliveries][3:], ['observer', 'observer'])
        executions = result['observer_dispatch']['executions']
        self.assertEqual({row['worker_id'] for row in executions}, {'observer-one', 'observer-two'})
        for row in executions:
            self.assertEqual(row['status'], 'completed')
            self.assertEqual(row['result']['total_upgrades'], 1)
            self.assertIn(row['result']['lore'], LORE)

    async def test_observer_failure_does_not_change_completed_core_workflow(self):
        self.connect('observer', worker_id='observer-failing', handler=AsyncMock(side_effect=OSError('observer unavailable')))
        workflow_id = self.workflows.create()['workflow_id']
        result = await self.finish(workflow_id)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['observer_dispatch']['executions'][0]['status'], 'failed')
        self.assertEqual(result['results']['complete']['status'], 'complete')

    async def test_multiple_requests_run_in_order_with_a_shared_profile(self):
        first = self.workflows.create()['workflow_id']
        second = self.workflows.create()['workflow_id']
        await self.finish(first)
        self.assertIn(self.workflows.read(second)['status'], ('queued', 'running'))
        result = await self.finish(second)
        self.assertEqual(result['results']['apply']['after']['total_upgrades'], 2)
        self.assertEqual([run_id for step, run_id in self.deliveries if step == 'apply'], [first, second])
        self.assertLess(self.deliveries.index(('complete', first)), self.deliveries.index(('apply', second)))

    async def test_wrong_role_rejects_an_upgrade_event(self):
        with self.assertRaisesRegex(ValueError, 'cannot handle'):
            await self.workers['worker-explain'].handle_message({'event': 'samus.upgrade.requested', 'workflow_id': str(uuid4())})

    async def test_heartbeat_skips_active_or_missing_workers(self):
        with patch.object(demo, 'workflows', self.workflows), patch.object(demo, 'node', self.node), patch('builtins.print'):
            await demo.heartbeat()
            await demo.heartbeat()
            self.assertEqual(len(self.workflows.list()), 1)
            await self.node._disconnect('worker-complete', self.sessions['worker-complete'], 'offline')
            await demo.heartbeat()
            self.assertEqual(len(self.workflows.list()), 1)
