#!/usr/bin/env python3
"""Local, non-network credential setup and one-time encrypted transfer helper.

No command reads application credentials from this machine's environment. The
printed remote command reads only the two explicitly named testnet variables
on the machine where a human chooses to run it. Plaintext credentials are never
printed or placed in command arguments, intermediate files, or subprocess logs.
"""
from __future__ import annotations

import argparse
import base64
import binascii
from datetime import datetime, timedelta, timezone
import getpass
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import stat
import subprocess
import tempfile
import warnings


DEFAULT_DIRECTORY = Path.home() / '.config' / 'top50-execution'
DEFAULT_CREDENTIALS = DEFAULT_DIRECTORY / 'testnet-credentials.json'
TRANSFER_TTL_HOURS = 24
PRIVATE_NAME = 'private-key.pem'
PUBLIC_NAME = 'public-key.pem'
MANIFEST_NAME = 'transfer.json'
OAEP_OPTIONS = ('-pkeyopt', 'rsa_padding_mode:oaep', '-pkeyopt', 'rsa_oaep_md:sha256',
                '-pkeyopt', 'rsa_mgf1_md:sha256')


class CredentialError(ValueError):
    """Fixed diagnostic labels which never include credential content."""


def _absolute(path):
    return Path(os.path.abspath(Path(path).expanduser()))


def _no_symlinks(path):
    path = _absolute(path)
    for part in (*reversed(path.parents), path):
        try:
            item = part.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(item.st_mode):
            raise CredentialError('SYMLINK_PATH_REJECTED')
    return path


def _secure_directory(path, *, create=False):
    path = _no_symlinks(path)
    if create and not path.exists():
        # Create only missing descendants, each with private permissions.
        missing = []
        current = path
        while not current.exists():
            missing.append(current)
            current = current.parent
        for item in reversed(missing):
            item.mkdir(mode=0o700)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise CredentialError('DIRECTORY_OWNER_OR_TYPE_INVALID')
    if create:
        os.chmod(path, 0o700)
    elif stat.S_IMODE(info.st_mode) != 0o700:
        raise CredentialError('DIRECTORY_MUST_BE_0700')
    return path


def _owned_file(path, *, private=False):
    path = _no_symlinks(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
        raise CredentialError('FILE_OWNER_OR_TYPE_INVALID')
    if private and stat.S_IMODE(info.st_mode) != 0o600:
        raise CredentialError('PRIVATE_FILE_MUST_BE_0600')
    return path


def _read_owned(path, *, private=False, maximum=65536):
    path = _owned_file(path, private=private)
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
    descriptor = os.open(path, flags)
    with os.fdopen(descriptor, 'rb') as source:
        info = os.fstat(source.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or (private and stat.S_IMODE(info.st_mode) != 0o600)):
            raise CredentialError('FILE_CHANGED_OR_UNSAFE')
        result = source.read(maximum + 1)
    if len(result) > maximum:
        raise CredentialError('FILE_TOO_LARGE')
    return result


def _atomic_private(path, payload):
    path = _absolute(path)
    directory = _secure_directory(path.parent, create=True)
    _no_symlinks(path)
    if path.exists():
        _owned_file(path, private=True)
    descriptor, temporary = tempfile.mkstemp(prefix='.' + path.name + '-', dir=directory)
    try:
        with os.fdopen(descriptor, 'wb') as destination:
            os.fchmod(destination.fileno(), 0o600)
            destination.write(payload)
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return path


def _credentials(value):
    if not isinstance(value, dict) or set(value) != {'api_key', 'api_secret'}:
        raise CredentialError('CREDENTIAL_FIELDS_INVALID')
    if any(not isinstance(item, str) or not item or item.strip() != item
           or any(character.isspace() for character in item) for item in value.values()):
        raise CredentialError('CREDENTIAL_VALUES_INVALID')
    encoded = json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    if len(encoded) > 446:  # RSA 4096 OAEP SHA-256 maximum: 512 - 2*32 - 2.
        raise CredentialError('CREDENTIAL_PAYLOAD_TOO_LARGE')
    return encoded


def _openssl(arguments, *, payload=None):
    executable = shutil.which('openssl')
    if executable is None:
        raise CredentialError('OPENSSL_NOT_AVAILABLE')
    try:
        result = subprocess.run([executable, *arguments], input=payload,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                timeout=120, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise CredentialError('OPENSSL_EXECUTION_FAILED') from None
    if result.returncode:
        raise CredentialError('OPENSSL_OPERATION_FAILED')
    return result.stdout


def _utc(now=None):
    now = now or datetime.now(timezone.utc)
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise CredentialError('TIMEZONE_REQUIRED')
    return now.astimezone(timezone.utc)


def _stamp(value):
    return value.isoformat().replace('+00:00', 'Z')


def setup(credentials_path=DEFAULT_CREDENTIALS, *, prompt=None):
    prompt = prompt or getpass.getpass
    try:
        with warnings.catch_warnings():
            # getpass otherwise falls back to echoed stdin when no TTY exists.
            warnings.simplefilter('error', getpass.GetPassWarning)
            values = {'api_key': prompt('Binance USD-M testnet API key (hidden): '),
                      'api_secret': prompt('Binance USD-M testnet API secret (hidden): ')}
    except getpass.GetPassWarning:
        raise CredentialError('HIDDEN_PROMPT_UNAVAILABLE') from None
    path = _atomic_private(credentials_path, _credentials(values))
    return {'credentials_path': str(path), 'permissions': '0600', 'status': 'saved'}


def remote_encrypt_command(public_pem):
    """Public-only instructions: credentials go directly to OpenSSL stdin."""
    # The public key is JSON-encoded as a Python string literal; no shell
    # interpolation, shell environment expansion, or secret-bearing arguments.
    script = '''import base64, json, os, pathlib, subprocess, tempfile
public_pem = PUBLIC_KEY_LITERAL
try:
    values = {"api_key": os.environ["BINANCE_TESTNET_API_KEY"],
              "api_secret": os.environ["BINANCE_TESTNET_API_SECRET"]}
    if any(not value or value.strip() != value or any(c.isspace() for c in value)
           for value in values.values()):
        raise ValueError()
    payload = json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(payload) > 446:
        raise ValueError()
    with tempfile.TemporaryDirectory(prefix="top50-public-") as directory:
        public_path = pathlib.Path(directory) / "public.pem"
        public_path.write_text(public_pem, encoding="ascii")
        result = subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", str(public_path),
            "-pkeyopt", "rsa_padding_mode:oaep", "-pkeyopt", "rsa_oaep_md:sha256",
            "-pkeyopt", "rsa_mgf1_md:sha256"], input=payload, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, timeout=30, check=False)
    if result.returncode != 0 or len(result.stdout) != 512:
        raise ValueError()
except Exception:
    raise SystemExit("TESTNET_CREDENTIAL_ENCRYPTION_FAILED") from None
print(base64.b64encode(result.stdout).decode("ascii"))
'''.replace('PUBLIC_KEY_LITERAL', json.dumps(public_pem))
    return "python3 - <<'TOP50_PUBLIC_TRANSFER_PY'\n" + script + 'TOP50_PUBLIC_TRANSFER_PY'


def prepare_transfer(directory=DEFAULT_DIRECTORY, *, now=None):
    directory = _secure_directory(directory, create=True)
    transfers = _secure_directory(directory / 'transfers', create=True)
    transfer = transfers / ('transfer-' + secrets.token_hex(12))
    transfer.mkdir(mode=0o700)
    private_path, public_path = transfer / PRIVATE_NAME, transfer / PUBLIC_NAME
    try:
        # Pre-create files with mode 0600; OpenSSL preserves these permissions.
        _atomic_private(private_path, b'')
        _openssl(['genpkey', '-algorithm', 'RSA', '-pkeyopt', 'rsa_keygen_bits:4096',
                  '-out', str(private_path)])
        _atomic_private(public_path, _openssl(['pkey', '-in', str(private_path), '-pubout']))
        public_pem = _read_owned(public_path, private=True).decode('ascii')
        when = _utc(now)
        manifest = {'schema_version': 1, 'status': 'prepared', 'created_at': _stamp(when),
                    'expires_at': _stamp(when + timedelta(hours=TRANSFER_TTL_HOURS)),
                    'public_key_sha256': hashlib.sha256(public_pem.encode('ascii')).hexdigest()}
        _atomic_private(transfer / MANIFEST_NAME, json.dumps(manifest).encode('utf-8'))
    except BaseException:
        for path in (private_path, public_path, transfer / MANIFEST_NAME):
            if path.exists() and not path.is_symlink():
                path.unlink()
        transfer.rmdir()
        raise
    return {'transfer_directory': str(transfer), 'public_key_path': str(public_path),
            'ciphertext_path': str(transfer / 'ciphertext.b64'),
            'expires_at': manifest['expires_at'], 'public_key_pem': public_pem,
            'remote_encrypt_command': remote_encrypt_command(public_pem)}


def import_transfer(transfer_directory, ciphertext_path, credentials_path=DEFAULT_CREDENTIALS, *, now=None):
    transfer = _secure_directory(transfer_directory)
    private_path, public_path = transfer / PRIVATE_NAME, transfer / PUBLIC_NAME
    ciphertext_path, credentials_path = _absolute(ciphertext_path), _absolute(credentials_path)
    reserved = {private_path, public_path, transfer / MANIFEST_NAME}
    if (ciphertext_path in reserved or credentials_path in reserved
            or ciphertext_path == credentials_path or transfer in credentials_path.parents):
        raise CredentialError('TRANSFER_PATH_COLLISION')
    _no_symlinks(credentials_path)
    if credentials_path.exists():
        _owned_file(credentials_path, private=True)
        if ciphertext_path.exists() and credentials_path.samefile(ciphertext_path):
            raise CredentialError('TRANSFER_PATH_COLLISION')
    try:
        manifest = json.loads(_read_owned(transfer / MANIFEST_NAME, private=True))
        if not isinstance(manifest, dict) or not isinstance(manifest.get('expires_at'), str):
            raise CredentialError('TRANSFER_DATA_INVALID')
        expiry = datetime.fromisoformat(manifest['expires_at'].replace('Z', '+00:00'))
        if (manifest.get('schema_version') != 1 or manifest.get('status') != 'prepared'
                or expiry.tzinfo is None or _utc(now) >= expiry):
            raise CredentialError('TRANSFER_EXPIRED_OR_CONSUMED')
        public = _read_owned(public_path, private=True)
        if hashlib.sha256(public).hexdigest() != manifest.get('public_key_sha256'):
            raise CredentialError('PUBLIC_KEY_CHANGED')
        _owned_file(private_path, private=True)
        ciphertext = base64.b64decode(b''.join(_read_owned(ciphertext_path).split()), validate=True)
        if len(ciphertext) != 512:
            raise CredentialError('CIPHERTEXT_SIZE_INVALID')
        plaintext = _openssl(['pkeyutl', '-decrypt', '-inkey', str(private_path), *OAEP_OPTIONS],
                             payload=ciphertext)
        values = json.loads(plaintext)
    except CredentialError:
        raise
    except (ValueError, TypeError, KeyError, binascii.Error):
        raise CredentialError('TRANSFER_DATA_INVALID') from None
    encoded = _credentials(values)
    output = _atomic_private(credentials_path, encoded)
    # Delete only after validation and durable atomic persistence succeeded.
    try:
        _owned_file(private_path, private=True).unlink()
        _owned_file(ciphertext_path).unlink()
        manifest.update(status='consumed', imported_at=_stamp(_utc(now)))
        _atomic_private(transfer / MANIFEST_NAME, json.dumps(manifest).encode('utf-8'))
    except (OSError, CredentialError):
        raise CredentialError('CREDENTIALS_SAVED_BUT_TRANSFER_CLEANUP_FAILED') from None
    return {'status': 'imported', 'credentials_path': str(output), 'permissions': '0600',
            'private_key_deleted': True, 'ciphertext_deleted': True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    interactive = commands.add_parser('setup', help='Enter both testnet values with hidden prompts')
    interactive.add_argument('--credentials', type=Path, default=DEFAULT_CREDENTIALS)
    prepare = commands.add_parser('prepare-transfer', help='Create a 24-hour local RSA transfer key')
    prepare.add_argument('--directory', type=Path, default=DEFAULT_DIRECTORY)
    receive = commands.add_parser('import-transfer', help='Decrypt one explicitly named ciphertext file')
    receive.add_argument('--transfer-dir', type=Path, required=True)
    receive.add_argument('--ciphertext', type=Path, required=True)
    receive.add_argument('--credentials', type=Path, default=DEFAULT_CREDENTIALS)
    args = parser.parse_args(argv)
    try:
        if args.command == 'setup':
            result = setup(args.credentials)
        elif args.command == 'prepare-transfer':
            result = prepare_transfer(args.directory)
        else:
            result = import_transfer(args.transfer_dir, args.ciphertext, args.credentials)
    except (CredentialError, OSError, EOFError, KeyboardInterrupt) as exc:
        reason = str(exc) if isinstance(exc, CredentialError) else type(exc).__name__
        print(json.dumps({'status': 'failed', 'reason': reason}))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
