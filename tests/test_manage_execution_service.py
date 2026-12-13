"""LaunchAgent lifecycle tests with fixture files and an entirely fake launchctl."""
from dataclasses import asdict
import json
import os
from pathlib import Path
import plistlib
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from execution_ledger import ExecutionLedger
from execution_service import Config
from scripts.manage_execution_service import ExecutionServiceManager, LABEL, ManagementError, main


class FakeLaunchctl:
    def __init__(self):
        self.calls = []
        self.loaded = False
        self.argv = []
        self.fail_bootstraps = 0
        self.on_bootout = None

    def __call__(self, command, **kwargs):
        self.calls.append(command)
        operation = command[1]
        if operation == 'print':
            if not self.loaded:
                return subprocess.CompletedProcess(command, 113, '', 'Could not find service')
            lines = '\n'.join('    ' + argument for argument in self.argv)
            text = ('gui/fixture = {\n  state = running\n  pid = 4242\n  last exit code = 0\n'
                    '  arguments = {\n' + lines + '\n  }\n'
                    '  environment = {\n    SECRET_FIXTURE = do-not-output-this\n  }\n}\n')
            return subprocess.CompletedProcess(command, 0, text, '')
        if operation == 'bootout':
            if self.on_bootout:
                self.on_bootout()
            self.loaded = False
        elif operation == 'bootstrap':
            if self.fail_bootstraps:
                self.fail_bootstraps -= 1
                return subprocess.CompletedProcess(command, 5, '', 'fixture bootstrap failed')
            self.argv = plistlib.loads(Path(command[3]).read_bytes())['ProgramArguments']
            self.loaded = True
        elif operation not in ('enable', 'disable'):
            raise AssertionError('unexpected launchctl operation')
        return subprocess.CompletedProcess(command, 0, '', '')


class ExecutionServiceManagerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name).resolve()
        self.root, self.home = self.base / 'project with spaces', self.base / 'home'
        self.root.mkdir(); self.home.mkdir()
        (self.root / 'execution_service.py').write_text('# dummy program, never executed\n')
        (self.root / '.venv' / 'bin').mkdir(parents=True)
        (self.root / '.venv' / 'bin' / 'python').symlink_to(sys.executable)
        self.config = self.root / 'execution_config.local.json'
        self.config.write_text(json.dumps(asdict(Config(mode='paper', enabled=True))))
        self.credentials = self.home / '.config' / 'top50-execution' / 'testnet-credentials.json'
        self.credentials.parent.mkdir(parents=True, mode=0o700)
        self.credentials.write_text(json.dumps({'api_key': 'dummy-key-only', 'api_secret': 'dummy-secret-only'}))
        self.credentials.chmod(0o600)
        self.runtime = self.root / 'data' / 'execution'
        self.fake = FakeLaunchctl()
        self.manager = ExecutionServiceManager(root=self.root, home=self.home, runner=self.fake)
        self.darwin = patch('scripts.manage_execution_service.platform.system', return_value='Darwin')
        self.darwin.start()
        self.addCleanup(self.darwin.stop)

    def installed_fixture(self, *, loaded=True):
        document = self.manager._document(self.config, self.credentials, self.runtime)
        self.manager.plist_path.parent.mkdir(parents=True, mode=0o700)
        self.manager.plist_path.write_bytes(plistlib.dumps(document))
        self.fake.argv, self.fake.loaded = document['ProgramArguments'], loaded
        return document

    def ledger(self, status=None, mode='paper'):
        ledger = ExecutionLedger(self.runtime / 'ledger.sqlite3')
        if status:
            ledger.claim(mode, {'signal_id': 'fixture-signal', 'symbol': 'TESTUSDT'})
            ledger.update(mode, 'fixture-signal', status=status)
        return ledger

    def operations(self):
        return [command[1] for command in self.fake.calls]

    def test_install_dry_run_validates_without_writes_or_launchd_mutations(self):
        result = self.manager.install(dry_run=True)
        self.assertEqual(self.operations(), ['print'])
        self.assertFalse(self.manager.plist_path.exists())
        self.assertFalse(self.runtime.exists())
        self.assertEqual(result['plist']['Label'], LABEL)
        self.assertEqual(result['plist']['ProgramArguments'][0], str(self.root / '.venv/bin/python'))
        self.assertIn(str(self.credentials), result['plist']['ProgramArguments'])
        output = json.dumps(result)
        self.assertNotIn('dummy-key-only', output)
        self.assertNotIn('dummy-secret-only', output)
        self.assertNotIn('EnvironmentVariables', result['plist'])

    def test_status_reads_launchctl_only_and_filters_environment(self):
        self.fake.loaded = True
        with patch('scripts.manage_execution_service.owned_file', side_effect=AssertionError('must not read files')):
            with patch('scripts.manage_execution_service.load_credentials', side_effect=AssertionError('must not read credentials')):
                result = self.manager.status()
        self.assertEqual(result, {'label': LABEL, 'loaded': True, 'state': 'running',
                                  'pid': 4242, 'last_exit_code': 0})
        self.assertEqual(self.operations(), ['print'])
        self.assertNotIn('do-not-output-this', json.dumps(result))

    def test_invalid_config_and_permissive_credentials_fail_before_launchctl(self):
        self.config.write_text('{"mode":"live"}')
        with self.assertRaisesRegex(ManagementError, 'CONFIG_OR_CREDENTIALS_INVALID'):
            self.manager.install(dry_run=True)
        self.config.write_text(json.dumps(asdict(Config())))
        self.credentials.chmod(0o644)
        with self.assertRaisesRegex(ManagementError, 'CREDENTIALS_MUST_BE_0600'):
            self.manager.install(dry_run=True)
        self.assertEqual(self.fake.calls, [])

    def test_other_main_program_plist_is_never_overwritten(self):
        document = self.installed_fixture()
        document['ProgramArguments'][2] = str(self.root / 'other_service.py')
        original = plistlib.dumps(document)
        self.manager.plist_path.write_bytes(original)
        with self.assertRaisesRegex(ManagementError, 'EXISTING_PLIST_IS_DIFFERENT_SERVICE'):
            self.manager.install()
        self.assertEqual(self.manager.plist_path.read_bytes(), original)
        self.assertEqual(self.fake.calls, [])

    def test_loaded_arguments_must_match_verified_local_plist(self):
        self.installed_fixture()
        self.fake.argv = ['python', 'unrelated.py']
        with self.assertRaisesRegex(ManagementError, 'LOADED_SERVICE_DOES_NOT_MATCH_OWN_PLIST'):
            self.manager.install()
        self.assertEqual(self.operations(), ['print'])

    def test_mock_install_writes_private_paths_only_and_bootstraps_fixed_label(self):
        result = self.manager.install()
        self.assertEqual(self.operations(), ['print', 'enable', 'bootstrap', 'print'])
        self.assertEqual(stat.S_IMODE(self.manager.plist_path.stat().st_mode), 0o600)
        document = plistlib.loads(self.manager.plist_path.read_bytes())
        self.assertEqual(document['Umask'], 0o077)
        self.assertEqual(document['Label'], LABEL)
        self.assertTrue((self.runtime / 'logs').is_dir())
        self.assertTrue(result['status']['loaded'])
        for command in self.fake.calls:
            self.assertIn(command[1], ('print', 'enable', 'bootstrap'))
            self.assertNotIn('dummy-secret-only', ' '.join(command))

    def test_restart_stops_and_bootstraps_only_same_service(self):
        self.installed_fixture()
        self.ledger('OPEN')
        result = self.manager.install(restart=True)
        self.assertEqual(result['action'], 'restart')
        self.assertEqual(self.operations(), ['print', 'bootout', 'enable', 'bootstrap', 'print'])
        targets = [command[2] for command in self.fake.calls if command[1] in ('bootout', 'enable')]
        self.assertEqual(targets, [self.manager.target, self.manager.target])

    def test_restart_missing_plist_refuses(self):
        with self.assertRaisesRegex(ManagementError, 'RESTART_REQUIRES_EXISTING_OWN_SERVICE'):
            self.manager.install(restart=True, dry_run=True)
        self.assertEqual(self.fake.calls, [])

    def test_require_flat_restart_rejects_pending_entry_even_for_same_mode(self):
        self.installed_fixture()
        self.ledger('ENTRY_UNKNOWN')
        with patch('scripts.manage_execution_service.ExecutionServiceManager', return_value=self.manager):
            for options in (['--dry-run'], []):
                with self.subTest(options=options), patch('builtins.print') as output:
                    self.assertEqual(main(['restart', '--require-flat', *options]), 1)
                    self.assertEqual(json.loads(output.call_args.args[0])['reason'], 'RESTART_REQUIRES_FLAT_LEDGER')
        self.assertTrue(self.fake.loaded)
        self.assertEqual(self.operations(), ['print', 'print'])

    def test_require_flat_cli_keeps_ledger_locked_through_restart(self):
        self.installed_fixture()
        self.ledger('CLOSED')

        def verify_lock():
            database = sqlite3.connect(self.runtime / 'ledger.sqlite3', timeout=0)
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                    database.execute('BEGIN IMMEDIATE')
            finally:
                database.close()
        self.fake.on_bootout = verify_lock
        with patch('scripts.manage_execution_service.ExecutionServiceManager', return_value=self.manager), patch('builtins.print'):
            self.assertEqual(main(['restart', '--require-flat']), 0)
        self.assertEqual(self.operations(), ['print', 'bootout', 'enable', 'bootstrap', 'print'])

    def test_active_ledger_blocks_uninstall_including_dry_run(self):
        self.installed_fixture()
        self.ledger('ENTRY_UNKNOWN')
        for dry_run in (True, False):
            with self.subTest(dry_run=dry_run), self.assertRaisesRegex(ManagementError, 'UNINSTALL_REFUSED_ACTIVE_LEDGER'):
                self.manager.uninstall(dry_run=dry_run)
        self.assertTrue(self.manager.plist_path.exists())
        self.assertEqual(self.operations(), ['print', 'print'])
        self.assertTrue(self.fake.loaded)

    def test_uninstall_holds_claim_lock_until_bootout_completes(self):
        self.installed_fixture()
        self.ledger('CLOSED')
        checked = []
        def verify_claim_lock():
            database = sqlite3.connect(self.runtime / 'ledger.sqlite3', timeout=0.01)
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                    database.execute('BEGIN IMMEDIATE')
                checked.append(True)
            finally:
                database.close()
        self.fake.on_bootout = verify_claim_lock
        result = self.manager.uninstall()
        self.assertEqual(checked, [True])
        self.assertEqual(result['state'], 'uninstalled')
        self.assertEqual(self.operations(), ['print', 'bootout', 'disable'])
        self.assertFalse(self.manager.plist_path.exists())
        self.assertTrue((self.runtime / 'ledger.sqlite3').exists())

    def test_running_service_without_ledger_cannot_be_removed(self):
        self.installed_fixture()
        with self.assertRaisesRegex(ManagementError, 'RUNNING_SERVICE_LEDGER_NOT_READY'):
            self.manager.uninstall()
        self.assertEqual(self.operations(), ['print'])

    def test_active_mode_or_runtime_change_is_refused(self):
        self.installed_fixture()
        self.ledger('OPEN')
        with self.assertRaisesRegex(ManagementError, 'ACTIVE_LEDGER_CANNOT_CHANGE_DIRECTORY_OR_MODE'):
            self.manager.install(runtime=self.root / 'different-runtime', dry_run=True)
        self.config.write_text(json.dumps(asdict(Config(mode='testnet', enabled=True, submit_orders=True))))
        with self.assertRaisesRegex(ManagementError, 'ACTIVE_LEDGER_CANNOT_CHANGE_DIRECTORY_OR_MODE'):
            self.manager.install(dry_run=True)
        self.assertEqual(self.operations(), ['print', 'print'])

    def test_failed_restart_restores_previous_plist_and_service(self):
        self.installed_fixture()
        self.ledger()
        original = self.manager.plist_path.read_bytes()
        replacement = self.root / 'replacement-config.json'
        replacement.write_bytes(self.config.read_bytes())
        self.fake.fail_bootstraps = 1
        with self.assertRaisesRegex(ManagementError, 'INSTALL_FAILED_PREVIOUS_SERVICE_RESTORED'):
            self.manager.install(config=replacement)
        self.assertEqual(self.manager.plist_path.read_bytes(), original)
        self.assertTrue(self.fake.loaded)
        self.assertEqual(self.operations(), ['print', 'bootout', 'enable', 'bootstrap', 'enable', 'bootstrap'])

    def test_symlink_credentials_or_plist_are_rejected(self):
        target = self.credentials.with_name('real.json')
        self.credentials.rename(target)
        self.credentials.symlink_to(target)
        with self.assertRaisesRegex(ManagementError, 'SYMLINK_PATH_REJECTED'):
            self.manager.install(dry_run=True)
        self.credentials.unlink(); target.rename(self.credentials)
        self.installed_fixture(loaded=False)
        original = self.manager.plist_path.with_suffix('.original')
        self.manager.plist_path.rename(original)
        self.manager.plist_path.symlink_to(original)
        with self.assertRaisesRegex(ManagementError, 'SYMLINK_PATH_REJECTED'):
            self.manager.uninstall(dry_run=True)

    def test_corrupt_ledger_never_allows_uninstall(self):
        self.installed_fixture()
        self.runtime.mkdir(parents=True)
        (self.runtime / 'ledger.sqlite3').write_bytes(b'not a SQLite ledger')
        with self.assertRaisesRegex(ManagementError, 'LEDGER_UNREADABLE_OR_BUSY'):
            self.manager.uninstall()
        self.assertEqual(self.operations(), ['print'])


if __name__ == '__main__':
    unittest.main()
