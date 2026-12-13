"""Offline-only credential tests; every value and RSA key is a temporary fixture."""
import base64
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import getpass
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import warnings

import execution_credentials as credentials


DUMMY_VALUES = {'api_key': 'dummy-testnet-key-only', 'api_secret': 'dummy-testnet-secret-only'}
# Docker's Python lives outside os.defpath. Supply only the interpreter
# directory and system utilities, without inheriting the caller's environment.
FIXTURE_PATH = os.pathsep.join((str(Path(sys.executable).parent), os.defpath))


class CredentialSetupTests(unittest.TestCase):
    def test_setup_uses_two_hidden_prompts_and_writes_private_atomic_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary).resolve() / 'private'
            destination = directory / 'testnet-credentials.json'
            with patch.object(getpass, 'getpass', side_effect=list(DUMMY_VALUES.values())) as prompt:
                output = io.StringIO()
                with redirect_stdout(output):
                    self.assertEqual(credentials.main(['setup', '--credentials', str(destination)]), 0)
            self.assertEqual(prompt.call_count, 2)
            self.assertEqual(json.loads(destination.read_text()), DUMMY_VALUES)
            self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o600)
            self.assertEqual(list(directory.iterdir()), [destination])
            for value in DUMMY_VALUES.values():
                self.assertNotIn(value, output.getvalue())

    def test_getpass_cannot_fall_back_to_echoed_input(self):
        def unsafe_prompt(_):
            warnings.warn('cannot hide input', getpass.GetPassWarning)
            self.fail('fallback read must never execute')
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary).resolve() / 'credentials.json'
            with self.assertRaisesRegex(credentials.CredentialError, 'HIDDEN_PROMPT_UNAVAILABLE'):
                credentials.setup(path, prompt=unsafe_prompt)
            self.assertFalse(path.exists())

    def test_empty_whitespace_and_extra_fields_are_rejected(self):
        invalid = [dict(DUMMY_VALUES, extra='unexpected'),
                   dict(DUMMY_VALUES, api_key=''), dict(DUMMY_VALUES, api_secret='  '),
                   dict(DUMMY_VALUES, api_secret=123), dict(DUMMY_VALUES, api_key='prefix suffix')]
        for value in invalid:
            with self.subTest(value=value), self.assertRaises(credentials.CredentialError):
                credentials._credentials(value)

    def test_existing_symlink_is_never_replaced_or_followed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            target = root / 'untouched.json'
            target.write_text('original')
            link = root / 'credentials.json'
            link.symlink_to(target)
            values = iter(DUMMY_VALUES.values())
            with self.assertRaisesRegex(credentials.CredentialError, 'SYMLINK_PATH_REJECTED'):
                credentials.setup(link, prompt=lambda _: next(values))
            self.assertEqual(target.read_text(), 'original')

    def test_wrong_owner_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary).resolve() / 'owned.json'
            path.write_text('{}')
            with patch.object(os, 'getuid', return_value=path.stat().st_uid + 1):
                with self.assertRaisesRegex(credentials.CredentialError, 'FILE_OWNER_OR_TYPE_INVALID'):
                    credentials._read_owned(path)


class CredentialTransferTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template_directory = tempfile.TemporaryDirectory()
        cls.now = datetime(2026, 10, 27, tzinfo=timezone.utc)
        cls.prepared = credentials.prepare_transfer(Path(cls.template_directory.name).resolve(), now=cls.now)

    @classmethod
    def tearDownClass(cls):
        cls.template_directory.cleanup()

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.transfer = self.root / 'transfer'
        shutil.copytree(self.prepared['transfer_directory'], self.transfer)
        self.ciphertext = self.transfer / 'ciphertext.b64'
        self.destination = self.root / 'local' / 'testnet-credentials.json'

    def encrypt(self, value):
        plaintext = json.dumps(value, separators=(',', ':')).encode()
        result = credentials._openssl(['pkeyutl', '-encrypt', '-pubin', '-inkey',
            str(self.transfer / credentials.PUBLIC_NAME), *credentials.OAEP_OPTIONS], payload=plaintext)
        self.ciphertext.write_bytes(base64.b64encode(result))

    def test_prepared_key_is_rsa_4096_and_stdout_material_has_no_private_key(self):
        description = credentials._openssl(['pkey', '-pubin', '-in',
            str(self.transfer / credentials.PUBLIC_NAME), '-text', '-noout']).decode()
        self.assertIn('4096 bit', description)
        self.assertEqual(stat.S_IMODE(self.transfer.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE((self.transfer / credentials.PRIVATE_NAME).stat().st_mode), 0o600)
        public_output = json.dumps(self.prepared)
        self.assertIn('BEGIN PUBLIC KEY', public_output)
        self.assertNotIn('BEGIN PRIVATE KEY', public_output)

    def test_printed_remote_command_encrypts_only_dummy_environment_and_round_trips(self):
        # Deliberately do not inherit the real environment or any credentials.
        environment = {'PATH': FIXTURE_PATH,
                       'BINANCE_TESTNET_API_KEY': DUMMY_VALUES['api_key'],
                       'BINANCE_TESTNET_API_SECRET': DUMMY_VALUES['api_secret']}
        result = subprocess.run(['/bin/sh', '-c', self.prepared['remote_encrypt_command']],
                                env=environment, capture_output=True, timeout=30, check=False)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertEqual(len(base64.b64decode(result.stdout, validate=False)), 512)
        self.assertEqual(result.stderr, b'')
        for value in DUMMY_VALUES.values():
            self.assertNotIn(value.encode(), result.stdout)
        self.ciphertext.write_bytes(result.stdout)
        output = credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
        self.assertEqual(json.loads(self.destination.read_text()), DUMMY_VALUES)
        self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.destination.parent.stat().st_mode), 0o700)
        self.assertTrue(output['private_key_deleted'])
        self.assertFalse((self.transfer / credentials.PRIVATE_NAME).exists())
        self.assertFalse(self.ciphertext.exists())
        self.assertEqual(json.loads((self.transfer / credentials.MANIFEST_NAME).read_text())['status'], 'consumed')
        for value in DUMMY_VALUES.values():
            self.assertNotIn(value, json.dumps(output))

    def test_invalid_plaintext_fields_do_not_write_or_destroy_retry_material(self):
        for value in (dict(DUMMY_VALUES, unexpected='extra'), dict(DUMMY_VALUES, api_key='')):
            with self.subTest(value=value):
                self.encrypt(value)
                with self.assertRaises(credentials.CredentialError):
                    credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
                self.assertFalse(self.destination.exists())
                self.assertTrue((self.transfer / credentials.PRIVATE_NAME).exists())
                self.assertTrue(self.ciphertext.exists())

    def test_invalid_ciphertext_is_rejected_without_destination(self):
        self.ciphertext.write_text('this is not ciphertext')
        with self.assertRaises(credentials.CredentialError):
            credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
        self.assertFalse(self.destination.exists())

    def test_expired_transfer_is_rejected(self):
        self.encrypt(DUMMY_VALUES)
        with self.assertRaisesRegex(credentials.CredentialError, 'TRANSFER_EXPIRED_OR_CONSUMED'):
            credentials.import_transfer(self.transfer, self.ciphertext, self.destination,
                                        now=self.now + timedelta(hours=24))
        self.assertFalse(self.destination.exists())

    def test_private_key_permissions_and_ciphertext_symlink_are_rejected(self):
        self.encrypt(DUMMY_VALUES)
        private_path = self.transfer / credentials.PRIVATE_NAME
        private_path.chmod(0o644)
        with self.assertRaisesRegex(credentials.CredentialError, 'PRIVATE_FILE_MUST_BE_0600'):
            credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
        private_path.chmod(0o600)
        target = self.root / 'cipher-copy.b64'
        self.ciphertext.rename(target)
        self.ciphertext.symlink_to(target)
        with self.assertRaisesRegex(credentials.CredentialError, 'SYMLINK_PATH_REJECTED'):
            credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
        self.assertTrue(target.exists())

    def test_destination_cannot_be_same_file_as_ciphertext(self):
        self.encrypt(DUMMY_VALUES)
        with self.assertRaisesRegex(credentials.CredentialError, 'TRANSFER_PATH_COLLISION'):
            credentials.import_transfer(self.transfer, self.ciphertext, self.ciphertext, now=self.now)

    def test_failed_atomic_write_retains_private_key_and_ciphertext(self):
        self.encrypt(DUMMY_VALUES)
        with patch.object(credentials, '_atomic_private', side_effect=OSError('fixture failure')):
            with self.assertRaises(OSError):
                credentials.import_transfer(self.transfer, self.ciphertext, self.destination, now=self.now)
        self.assertTrue((self.transfer / credentials.PRIVATE_NAME).exists())
        self.assertTrue(self.ciphertext.exists())
        self.assertFalse(self.destination.exists())

    def test_remote_command_missing_environment_fails_without_secret_output(self):
        result = subprocess.run(['/bin/sh', '-c', self.prepared['remote_encrypt_command']],
                                env={'PATH': FIXTURE_PATH}, capture_output=True, timeout=30, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b'')
        self.assertEqual(result.stderr.strip(), b'TESTNET_CREDENTIAL_ENCRYPTION_FAILED')


if __name__ == '__main__':
    unittest.main()
