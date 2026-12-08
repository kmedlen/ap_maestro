from datetime import datetime
import json
import unittest

import test_recovery


class MetroidWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_recovery.RecoveryTests.setUpClass()

    def start(self, **kwargs):
        self.demo = test_recovery.DockerDemo(metroid=True, **kwargs)
        self.addCleanup(self.demo.close)
        self.demo.start()
        return self.demo

    def tearDown(self):
        result = self._outcome.result
        if hasattr(self, 'demo') and any(test is self for test, traceback in result.failures + result.errors):
            self.demo.diagnostics()

    def request(self):
        response = self.demo.api('upgrades', 'POST')
        self.assertEqual(response['status'], 202)
        return response['data']['workflow_id']

    def record(self, workflow_id):
        response = self.demo.api('upgrades/' + workflow_id)
        self.assertEqual(response['status'], 200)
        return response['data']

    def completed(self, workflow_id):
        return test_recovery.wait_for(lambda: (lambda run: run if run['status'] == 'completed' else None)(self.record(workflow_id)))

    def stored_upgrades(self):
        worker = self.demo.dc('ps', '-q', 'worker-upgrade').strip()
        output = self.demo.execute(worker, """import json, sqlite3
with sqlite3.connect('file:/samus/samus.db?mode=ro', uri=True) as db:
    print(json.dumps({'profile': json.loads(db.execute("SELECT profile_json FROM characters WHERE character_id = 'samus'").fetchone()[0]), 'count': db.execute('SELECT COUNT(*) FROM applied_upgrades').fetchone()[0]}))
""")
        return json.loads(output)

    def test_upgrade_chain_targets_roles_and_commits_business_data(self):
        demo = self.start()
        workflow_id = self.request()
        run = self.completed(workflow_id)
        previous = None
        for step, worker_id in (('apply', 'worker-upgrade'), ('explain', 'worker-explain'), ('complete', 'worker-complete')):
            dispatch = run['dispatches'][step]
            self.assertEqual([row['worker_id'] for row in dispatch['executions']], [worker_id])
            row = dispatch['executions'][0]
            self.assertEqual(row['status'], 'completed')
            if previous is not None:
                self.assertGreaterEqual(datetime.fromisoformat(dispatch['created_at']), previous)
            previous = datetime.fromisoformat(row['attempt_history'][-1]['finished_at'])
            self.assertIn(workflow_id, demo.dc('logs', '--no-color', worker_id))
        state = self.stored_upgrades()
        self.assertEqual(state['count'], 1)
        self.assertEqual(state['profile']['total_upgrades'], 1)
        self.assertEqual(run['results']['apply']['after'], state['profile'])
        self.assertEqual(demo.api('samus')['data']['profile'], state['profile'])

    def test_missing_worker_and_scheduler_restart_preserve_progress(self):
        demo = self.start()
        demo.dc('stop', 'worker-explain')
        demo.wait_count(2)
        workflow_id = self.request()
        before = test_recovery.wait_for(lambda: (lambda run: run if run['status'] == 'waiting' and run['waiting_for'] == 'worker-explain' else None)(self.record(workflow_id)))
        self.assertIsNone(before['dispatches']['complete'])
        demo.run(['docker', 'kill', '--signal', 'SIGKILL', demo.scheduler])
        demo.run(['docker', 'start', demo.scheduler])
        demo.ready()
        demo.wait_count(2)
        self.assertEqual(self.record(workflow_id)['results']['apply'], before['results']['apply'])
        demo.dc('start', 'worker-explain')
        demo.wait_count(3)
        run = self.completed(workflow_id)
        self.assertEqual(run['results']['apply'], before['results']['apply'])
        self.assertEqual(self.stored_upgrades()['count'], 1)

    def test_new_observers_receive_inventory_and_lore(self):
        demo = self.start()
        self.completed(self.request())
        demo.dc('up', '--no-build', '-d', '--no-deps', '--scale', 'worker=2', 'worker')
        demo.wait_count(5)
        workflow_id = self.request()
        self.completed(workflow_id)
        def observed():
            run = self.record(workflow_id)
            dispatch = run['observer_dispatch']
            if dispatch and len(dispatch['executions']) == 2 and all(row['status'] == 'completed' for row in dispatch['executions']):
                return run
        run = test_recovery.wait_for(observed)
        for row in run['observer_dispatch']['executions']:
            self.assertTrue(row['worker_id'].startswith('observer-'))
            self.assertEqual(row['result']['total_upgrades'], 2)
            self.assertIsInstance(row['result']['lore'], str)
        self.assertIn('[observer online] lore:', demo.dc('logs', '--no-color', 'worker'))
        self.assertEqual(self.stored_upgrades()['count'], 2)

    def test_lost_apply_ack_retries_without_a_second_random_upgrade(self):
        demo = self.start(mode='hold_apply_ack')
        workflow_id = self.request()
        test_recovery.wait_for(lambda: 'HOLD_UPGRADE_ACK ' + workflow_id in demo.dc('logs', '--no-color', 'worker-upgrade'))
        worker = demo.dc('ps', '-q', 'worker-upgrade').strip()
        demo.run(['docker', 'kill', '--signal', 'SIGKILL', worker])
        demo.wait_count(2)
        demo.mode = 'normal'
        demo.write_overlay()
        demo.dc('up', '--no-build', '-d', '--no-deps', '--force-recreate', 'worker-upgrade')
        demo.wait_count(3)
        run = self.completed(workflow_id)
        row = run['dispatches']['apply']['executions'][0]
        self.assertEqual(row['attempts'], 2)
        self.assertEqual([attempt['status'] for attempt in row['attempt_history']], ['unknown', 'completed'])
        self.assertEqual(self.stored_upgrades()['count'], 1)
        self.assertEqual(run['results']['apply']['after']['total_upgrades'], 1)
