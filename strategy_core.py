"""Checked local Rust binding; Python reference mode is explicit, never automatic."""
from __future__ import annotations

from functools import lru_cache
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import importlib.util
import json
import math
import os
import sys
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = 'strategy-core-v1'
ENGINE_VERSION = 'rust-core-0.1.0'
ROOT = Path(__file__).resolve().parent
_backend_override: ContextVar[str | None] = ContextVar('strategy_core_backend', default=None)


def backend() -> str:
    value = _backend_override.get() or os.environ.get('STRATEGY_CORE_BACKEND', 'rust')
    if value not in {'rust', 'python'}:
        raise RuntimeError('INVALID_STRATEGY_CORE_BACKEND')
    return value


def source_fingerprint(root: Path = ROOT) -> str:
    folder = root / 'rust' / 'strategy_core'
    paths = [folder / 'Cargo.toml', folder / 'Cargo.lock', folder / 'build.rs', *sorted((folder / 'src').glob('*.rs'))]
    digest = hashlib.sha256()
    for path in paths:
        digest.update(str(path.relative_to(root)).encode('utf-8'))
        digest.update(b'\0')
        digest.update(path.read_bytes())
        digest.update(b'\0')
    return digest.hexdigest()


@lru_cache(maxsize=1)
def _load():
    if sys.version_info < (3, 12):
        raise RuntimeError('RUST_CORE_REQUIRES_PYTHON_312')
    manifest_path = ROOT / 'native' / 'strategy_core_build.json'
    try:
        manifest = json.loads(manifest_path.read_text())
        filename = manifest['library']
        if Path(filename).name != filename or not filename.startswith('_strategy_core.'):
            raise ValueError('invalid library name')
        path = manifest_path.parent / filename
        if (manifest.get('protocol') != PROTOCOL_VERSION or manifest.get('engine_version') != ENGINE_VERSION
                or manifest.get('source_sha256') != source_fingerprint()
                or manifest.get('binary_sha256') != hashlib.sha256(path.read_bytes()).hexdigest()):
            raise ValueError('native source or artifact mismatch')
        spec = importlib.util.spec_from_file_location('_strategy_core', path)
        if spec is None or spec.loader is None:
            raise ValueError('native loader missing')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        if module.PROTOCOL_VERSION != PROTOCOL_VERSION or module.ENGINE_VERSION != ENGINE_VERSION:
            raise ValueError('native protocol mismatch')
        return module
    except (OSError, ValueError, KeyError, TypeError, ImportError) as error:
        raise RuntimeError('RUST_CORE_UNAVAILABLE_OR_MISMATCHED') from error


def _json_values(value: Any) -> Any:
    # JSON has no NaN/Infinity; string tokens let each domain parser reject them
    # with its established error/reason rather than quietly convert them to 0.
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: _json_values(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_values(item) for item in value]
    return value


def call(operation: str, **payload: Any) -> Any:
    """Call the required native kernel. Any native failure propagates fail-closed."""
    request = json.dumps({'op': operation, 'payload': _json_values(payload)}, allow_nan=False,
                         ensure_ascii=False, separators=(',', ':'))
    response = json.loads(_load().evaluate_json(request))
    if response.get('protocol') != PROTOCOL_VERSION or 'result' not in response:
        raise RuntimeError('INVALID_RUST_CORE_RESPONSE')
    return response['result']


def implementation_metadata() -> dict[str, str]:
    if backend() == 'rust':
        _load()
    return {'backend': backend(), 'engine_version': ENGINE_VERSION,
            'protocol': PROTOCOL_VERSION, 'source_sha256': source_fingerprint()}


def validate_runtime() -> dict[str, str]:
    """Check the selected backend before scheduling work; missing native is fatal."""
    return implementation_metadata()


def native_decimal_context() -> bool:
    """The native Decimal contract is the pipeline's standard Python context."""
    from decimal import DefaultContext, getcontext
    context = getcontext()
    return all(getattr(context, key) == getattr(DefaultContext, key)
               for key in ('prec', 'rounding', 'Emin', 'Emax', 'clamp', 'traps'))


@contextmanager
def using_saved_implementation(versions: dict):
    """Keep an in-flight publication on its recorded engine; never relabel it."""
    saved = versions.get('implementation')
    if saved is None:
        selected = 'python'
        evidence = {'backend': 'python', 'engine_version': 'legacy-python-reference',
                    'published_code_version': versions.get('code_version')}
    else:
        if not isinstance(saved, dict) or saved.get('backend') not in {'rust', 'python'}:
            raise RuntimeError('SAVED_IMPLEMENTATION_INVALID')
        selected = saved['backend']
        expected = {'backend': selected, 'engine_version': ENGINE_VERSION,
                    'protocol': PROTOCOL_VERSION, 'source_sha256': source_fingerprint()}
        if saved != expected:
            raise RuntimeError('SAVED_IMPLEMENTATION_MISMATCH')
        if selected == 'rust':
            _load()
        evidence = dict(saved)
    token = _backend_override.set(selected)
    try:
        yield evidence
    finally:
        _backend_override.reset(token)

