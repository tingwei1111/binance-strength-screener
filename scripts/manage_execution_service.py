#!/usr/bin/env python3
"""Manage only this project's com.ting.top50-execution macOS LaunchAgent.

Configuration and credentials are validated locally; no exchange request is
made. Dry runs never write files or change launchd. Status reads launchctl only.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import plistlib
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from execution_service import ACTIVE, Config, load_credentials


LABEL = 'com.ting.top50-execution'
LAUNCHCTL = '/bin/launchctl'


class ManagementError(ValueError):
    """Fixed diagnostics; raw subprocess errors and credentials stay private."""


def absolute(path):
    return Path(os.path.abspath(Path(path).expanduser()))


def no_symlinks(path):
    path = absolute(path)
    for item in (*reversed(path.parents), path):
        try:
            info = item.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode):
            raise ManagementError('SYMLINK_PATH_REJECTED')
    return path


def owned_file(path, *, private=False):
    path = no_symlinks(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
        raise ManagementError('FILE_OWNER_OR_TYPE_INVALID')
    if private and stat.S_IMODE(info.st_mode) != 0o600:
        raise ManagementError('CREDENTIALS_MUST_BE_0600')
    return path


def directory(path, *, create=False):
    path = no_symlinks(path)
    if path.exists():
        info = path.stat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
            raise ManagementError('DIRECTORY_OWNER_OR_TYPE_INVALID')
    elif create:
        path.mkdir(mode=0o700, parents=True)
    return path


def atomic_plist(path, payload):
    directory(path.parent, create=True)
    no_symlinks(path)
    if path.exists():
        owned_file(path)
    descriptor, temporary = tempfile.mkstemp(prefix='.' + LABEL + '-', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'wb') as target:
            os.fchmod(target.fileno(), 0o600)
            target.write(payload)
            target.flush()
            os.fsync(target.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class ExecutionServiceManager:
    def __init__(self, *, root=ROOT, home=None, runner=None):
        self.root = absolute(root)
        self.home = absolute(home or Path.home())
        self.script = self.root / 'execution_service.py'
        # Preserve the venv executable spelling: resolving this symlink would
        # bypass Python's virtual-environment discovery.
        self.python = self.root / '.venv' / 'bin' / 'python'
        self.plist_path = self.home / 'Library' / 'LaunchAgents' / (LABEL + '.plist')
        self.domain = 'gui/' + str(os.getuid())
        self.target = self.domain + '/' + LABEL
        self.runner = runner or subprocess.run

    def _launchctl(self, *arguments):
        try:
            return self.runner([LAUNCHCTL, *arguments], capture_output=True, text=True,
                               timeout=45, check=False)
        except (OSError, subprocess.TimeoutExpired):
            raise ManagementError('LAUNCHCTL_UNAVAILABLE_OR_TIMED_OUT') from None

    def _change(self, *arguments):
        result = self._launchctl(*arguments)
        if result.returncode:
            raise ManagementError('LAUNCHCTL_' + arguments[0].upper() + '_FAILED')

    def _status(self):
        result = self._launchctl('print', self.target)
        if result.returncode:
            if result.returncode == 113 or 'Could not find service' in (result.stderr or ''):
                return {'label': LABEL, 'loaded': False, 'state': 'not_loaded'}, None
            raise ManagementError('LAUNCHCTL_STATUS_FAILED')
        output = result.stdout or ''
        details = {}
        for name in ('state', 'pid', 'last exit code'):
            match = re.search(r'^\s*' + re.escape(name) + r' = (.+)$', output, re.MULTILINE)
            if match:
                value = match.group(1).strip()
                # Emit only narrowly parsed status fields, never launchd's
                # environment, arguments, or full diagnostic output.
                if name == 'state' and re.fullmatch(r'[a-zA-Z _-]{1,80}', value):
                    details['state'] = value
                elif name != 'state' and re.fullmatch(r'-?\d+', value):
                    details[name.replace(' ', '_')] = int(value)
        arguments = re.search(r'^\s*arguments = \{\s*\n(.*?)^\s*\}', output, re.MULTILINE | re.DOTALL)
        argv = [line.strip() for line in arguments.group(1).splitlines() if line.strip()] if arguments else []
        return {'label': LABEL, 'loaded': True, **details}, argv

    def status(self):
        # Intentionally do not inspect a plist, config, credential, or ledger.
        return self._status()[0]

    def _spec(self, document):
        if not isinstance(document, dict) or document.get('Label') != LABEL:
            raise ManagementError('EXISTING_PLIST_IS_DIFFERENT_SERVICE')
        argv = document.get('ProgramArguments')
        if not isinstance(argv, list) or not all(isinstance(item, str) for item in argv):
            raise ManagementError('EXISTING_PLIST_IS_DIFFERENT_SERVICE')
        offset = 2 if len(argv) > 1 and argv[1] == '-u' else 1
        if (len(argv) < offset + 2 or absolute(argv[offset]) != self.script
                or argv[offset + 1] != 'run' or document.get('Program') is not None):
            raise ManagementError('EXISTING_PLIST_IS_DIFFERENT_SERVICE')
        tail = argv[offset + 2:]
        if len(tail) % 2:
            raise ManagementError('EXISTING_SERVICE_ARGUMENTS_INVALID')
        options = {}
        for flag, value in zip(tail[::2], tail[1::2]):
            if flag not in {'--config', '--directory', '--credentials', '--feed'} or flag in options:
                raise ManagementError('EXISTING_SERVICE_ARGUMENTS_INVALID')
            options[flag] = absolute(value)
        if not {'--config', '--directory', '--credentials'} <= set(options):
            raise ManagementError('EXISTING_SERVICE_ARGUMENTS_INVALID')
        return options

    def _existing(self):
        no_symlinks(self.plist_path)
        if not self.plist_path.exists():
            return None, None
        raw = owned_file(self.plist_path).read_bytes()
        try:
            document = plistlib.loads(raw)
        except (ValueError, plistlib.InvalidFileException):
            raise ManagementError('EXISTING_PLIST_INVALID') from None
        self._spec(document)
        return document, raw

    def _validate_install(self, config, credentials, runtime):
        config, credentials = owned_file(config), owned_file(credentials, private=True)
        runtime = directory(runtime)
        owned_file(self.script)
        if not self.python.is_file() or not os.access(self.python, os.X_OK):
            raise ManagementError('PROJECT_VENV_PYTHON_MISSING')
        try:
            validated = Config.read(config)
            secret_values = load_credentials(credentials)
            del secret_values
        except (ValueError, TypeError, KeyError):
            raise ManagementError('CONFIG_OR_CREDENTIALS_INVALID') from None
        return config, credentials, runtime, validated

    def _document(self, config, credentials, runtime):
        return {'Label': LABEL,
                'ProgramArguments': [str(self.python), '-u', str(self.script), 'run',
                                     '--config', str(config), '--directory', str(runtime),
                                     '--credentials', str(credentials)],
                'WorkingDirectory': str(self.root), 'RunAtLoad': True, 'KeepAlive': True,
                'ThrottleInterval': 30, 'ExitTimeOut': 30, 'ProcessType': 'Background',
                'Umask': 0o077,
                'StandardOutPath': str(runtime / 'logs' / 'service.stdout.log'),
                'StandardErrorPath': str(runtime / 'logs' / 'service.stderr.log')}

    @contextmanager
    def _ledger_guard(self, runtime, *, lock=False, loaded=False):
        path = directory(runtime) / 'ledger.sqlite3'
        no_symlinks(path)
        if not path.exists():
            if lock and loaded:
                raise ManagementError('RUNNING_SERVICE_LEDGER_NOT_READY')
            yield []
            return
        owned_file(path)
        database = None
        try:
            # An IMMEDIATE transaction blocks new durable claims while an
            # empty ledger is checked and the daemon is removed from launchd.
            # It never changes rows, and reads WAL state (immutable=1 would not).
            uri = path.as_uri() + ('?mode=rw' if lock else '?mode=ro')
            database = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
            if lock:
                database.execute('BEGIN IMMEDIATE')
            marks = ','.join('?' for _ in ACTIVE)
            active = [{'mode': mode, 'status': status, 'count': count}
                      for mode, status, count in database.execute(
                          f'SELECT mode,status,COUNT(*) FROM execution_signals WHERE status IN ({marks}) GROUP BY mode,status',
                          ACTIVE)]
            yield active
        except sqlite3.Error:
            raise ManagementError('LEDGER_UNREADABLE_OR_BUSY') from None
        finally:
            if database is not None:
                if database.in_transaction:
                    database.rollback()
                database.close()

    def _verify_loaded(self, status, argv, existing):
        if status['loaded'] and (existing is None or argv != existing['ProgramArguments']):
            raise ManagementError('LOADED_SERVICE_DOES_NOT_MATCH_OWN_PLIST')

    def install(self, *, config=None, credentials=None, runtime=None, dry_run=False, restart=False,
                require_flat=False):
        config, credentials, runtime, validated = self._validate_install(
            config or self.root / 'execution_config.local.json',
            credentials or self.home / '.config' / 'top50-execution' / 'testnet-credentials.json',
            runtime or self.root / 'data' / 'execution')
        document = self._document(config, credentials, runtime)
        existing, original_bytes = self._existing()
        if restart and existing is None:
            raise ManagementError('RESTART_REQUIRES_EXISTING_OWN_SERVICE')
        status, argv = self._status()
        self._verify_loaded(status, argv, existing)
        old_runtime = self._spec(existing)['--directory'] if existing else runtime
        commands = ([['bootout', self.target]] if status['loaded'] else []) + [
            ['enable', self.target], ['bootstrap', self.domain, str(self.plist_path)]]
        result = {'label': LABEL, 'action': 'restart' if status['loaded'] else 'install',
                  'dry_run': dry_run, 'plist_path': str(self.plist_path), 'plist': document,
                  'launchctl_commands': commands}
        if not dry_run and platform.system() != 'Darwin':
            raise ManagementError('MACOS_REQUIRED')
        stopped = False
        with self._ledger_guard(old_runtime, lock=not dry_run, loaded=status['loaded']) as active:
            if require_flat and active:
                raise ManagementError('RESTART_REQUIRES_FLAT_LEDGER')
            if active and (old_runtime != runtime or any(row['mode'] != validated.mode for row in active)):
                raise ManagementError('ACTIVE_LEDGER_CANNOT_CHANGE_DIRECTORY_OR_MODE')
            result['active_ledger_groups'] = active
            if dry_run:
                return result
            if status['loaded']:
                self._change('bootout', self.target)
                stopped = True
        try:
            directory(runtime, create=True)
            directory(runtime / 'logs', create=True)
            atomic_plist(self.plist_path, plistlib.dumps(document))
            self._change('enable', self.target)
            self._change('bootstrap', self.domain, str(self.plist_path))
        except (OSError, ManagementError):
            # Restore only this label and its previous file. Never use killall,
            # unload a domain, or touch an unrelated LaunchAgent.
            restored = False
            try:
                if original_bytes is not None:
                    atomic_plist(self.plist_path, original_bytes)
                    if stopped:
                        self._change('enable', self.target)
                        self._change('bootstrap', self.domain, str(self.plist_path))
                    restored = True
                elif self.plist_path.exists():
                    owned_file(self.plist_path).unlink()
            except (OSError, ManagementError):
                pass
            raise ManagementError('INSTALL_FAILED_PREVIOUS_SERVICE_RESTORED' if restored
                                  else 'INSTALL_FAILED_MANUAL_REVIEW_REQUIRED') from None
        return {**result, 'status': self.status()}

    def uninstall(self, *, dry_run=False):
        existing, _ = self._existing()
        status, argv = self._status()
        self._verify_loaded(status, argv, existing)
        if existing is None:
            return {'label': LABEL, 'action': 'uninstall', 'dry_run': dry_run, 'state': 'already_absent'}
        runtime = self._spec(existing)['--directory']
        commands = ([['bootout', self.target]] if status['loaded'] else []) + [['disable', self.target]]
        result = {'label': LABEL, 'action': 'uninstall', 'dry_run': dry_run,
                  'plist_path': str(self.plist_path), 'launchctl_commands': commands}
        if not dry_run and platform.system() != 'Darwin':
            raise ManagementError('MACOS_REQUIRED')
        with self._ledger_guard(runtime, lock=not dry_run, loaded=status['loaded']) as active:
            if active:
                raise ManagementError('UNINSTALL_REFUSED_ACTIVE_LEDGER_MANAGE_POSITIONS_FIRST')
            if dry_run:
                return result
            if status['loaded']:
                self._change('bootout', self.target)
            self._change('disable', self.target)
            owned_file(self.plist_path).unlink()
        return {**result, 'state': 'uninstalled'}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('install', 'restart', 'status', 'uninstall'))
    parser.add_argument('--config', type=Path)
    parser.add_argument('--credentials', type=Path)
    parser.add_argument('--directory', type=Path)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--require-flat', action='store_true',
                        help='Restart only if the current execution ledger has no active signals.')
    args = parser.parse_args(argv)
    if args.require_flat and args.command != 'restart':
        parser.error('--require-flat applies only to restart')
    manager = ExecutionServiceManager()
    try:
        if args.command == 'status':
            result = manager.status()
        elif args.command == 'uninstall':
            result = manager.uninstall(dry_run=args.dry_run)
        else:
            result = manager.install(config=args.config, credentials=args.credentials,
                                     runtime=args.directory, dry_run=args.dry_run,
                                     restart=args.command == 'restart', require_flat=args.require_flat)
    except (ManagementError, OSError) as exc:
        reason = str(exc) if isinstance(exc, ManagementError) else type(exc).__name__
        print(json.dumps({'label': LABEL, 'state': 'failed', 'reason': reason}))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
