"""Focused rebuild-helper checks; Docker commands are mocked."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('rebuild_runner', ROOT / 'scripts/rebuild-publication-runner.py')
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)
OLD = 'sha256:' + 'a' * 64
NEW = 'sha256:' + 'b' * 64
COMPOSE = ('services:\n  airflow-scheduler:\n    environment:\n'
           '      PUBLICATION_RUNNER_IMAGE: ' + OLD + ' # retain comment\n'
           '      UNRELATED: keep\n  minio:\n    image: untouched\n')


class RebuildRunnerTests(unittest.TestCase):
    def test_scoped_pin_edit_preserves_other_configuration_and_is_repeatable(self):
        expected = COMPOSE.replace(OLD, NEW)
        self.assertEqual(helper.replace_pin(COMPOSE, NEW), expected)
        self.assertEqual(helper.replace_pin(expected, NEW), expected)
        with self.assertRaises(RuntimeError):
            helper.replace_pin(COMPOSE, 'latest')
        with self.assertRaises(RuntimeError):
            helper.replace_pin(COMPOSE.replace(OLD, 'latest'), NEW)

    def test_refuses_unpaused_queued_running_or_active_tasks(self):
        for fields in [dict(paused=False), dict(active_runs=1), dict(active_tasks=1)]:
            state = dict(paused=True, active_runs=0, active_tasks=0, image=OLD)
            state.update(fields)
            with self.subTest(fields=fields), patch.object(helper, 'capture', return_value=json.dumps(state)):
                with self.assertRaises(RuntimeError):
                    helper.require_idle(['docker', 'compose'])

    def test_refuses_orphan_runner(self):
        state = json.dumps(dict(paused=True, active_runs=0, active_tasks=0, image=OLD))
        with patch.object(helper, 'capture', side_effect=[state, 'container-id']):
            with self.assertRaisesRegex(RuntimeError, 'container is active'):
                helper.require_idle(['docker', 'compose'])

    def exercise(self, *, already_current=False, becomes_busy=False, concurrent_edit=False):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        path = root / 'compose.yaml'
        path.write_text(COMPOSE)
        commands = []
        def capture(args):
            if args[-3:] == ['config', '--format', 'json']:
                return json.dumps({'name':'test-project','services':{'publication-runner':{}}})
            if args[:3] == ['docker', 'image', 'inspect']:
                return NEW
            if helper.VERIFY_IMAGE in args:
                return NEW
            raise AssertionError('Unexpected command')
        def run(args):
            commands.append(args)
            if concurrent_edit and 'build' in args:
                path.write_text(COMPOSE + '# concurrent user change\n')
        states = [dict(paused=True, active_runs=0, active_tasks=0,
                       image=NEW if already_current else OLD)] * 4
        with patch.object(helper, 'capture', side_effect=capture), patch.object(helper, 'run', side_effect=run), \
             patch.object(helper, 'require_idle', side_effect=([states[0], RuntimeError('busy')] if becomes_busy else states)), \
             patch.object(helper.os, 'chdir'), patch.dict(helper.os.environ, {}, clear=False):
            if becomes_busy or concurrent_edit:
                with self.assertRaises(RuntimeError):
                    helper.rebuild(root)
            else:
                self.assertEqual(helper.rebuild(root), NEW)
        return path.read_text(), commands

    def test_rebuild_updates_pin_and_recreates_only_scheduler_without_pull(self):
        text, commands = self.exercise()
        self.assertEqual(text, COMPOSE.replace(OLD, NEW))
        builds = [c for c in commands if 'build' in c]
        self.assertEqual(builds[0][-3:], ['build','--pull=false','publication-runner'])
        up = next(c for c in commands if 'up' in c)
        self.assertEqual(up[-1], 'airflow-scheduler')
        self.assertIn('--no-deps', up)
        self.assertIn('--no-build', up)
        self.assertEqual(up[up.index('--pull') + 1], 'never')

    def test_cached_image_does_not_recreate_scheduler(self):
        _, commands = self.exercise(already_current=True)
        self.assertFalse(any('up' in c for c in commands))

    def test_postbuild_active_run_stops_before_pin_or_scheduler_change(self):
        text, commands = self.exercise(becomes_busy=True)
        self.assertEqual(text, COMPOSE)
        self.assertFalse(any('up' in c for c in commands))

    def test_concurrent_compose_edit_is_preserved(self):
        text, commands = self.exercise(concurrent_edit=True)
        self.assertEqual(text, COMPOSE + '# concurrent user change\n')
        self.assertFalse(any('up' in c for c in commands))

    def test_verifier_uses_local_image_lookup_and_closes_sdk_client(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        client = SimpleNamespace(images=Mock(), close=Mock())
        client.images.get.return_value.id = NEW
        sdk = SimpleNamespace(from_env=lambda: client)
        with patch.dict('sys.modules', {'docker': sdk}), patch.dict(helper.os.environ, {'PUBLICATION_RUNNER_IMAGE':NEW}), patch('sys.argv', ['verify', NEW]):
            exec(helper.VERIFY_IMAGE, {})
        client.images.get.assert_called_once_with(NEW)
        client.close.assert_called_once()
