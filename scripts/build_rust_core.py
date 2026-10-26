#!/usr/bin/env python3
"""Build and atomically install the local native module without pip or live jobs."""
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from strategy_core import ENGINE_VERSION, PROTOCOL_VERSION, source_fingerprint, validate_runtime


def main() -> None:
    crate = ROOT / 'rust' / 'strategy_core'
    env = dict(os.environ, PYO3_PYTHON=sys.executable)
    subprocess.run(['cargo', 'build', '--locked', '--release', '--features', 'extension-module'],
                   cwd=crate, env=env, check=True)
    source = crate / 'target' / 'release' / ('lib_strategy_core.dylib' if sys.platform == 'darwin' else
                                           '_strategy_core.dll' if sys.platform == 'win32' else 'lib_strategy_core.so')
    folder = ROOT / 'native'
    folder.mkdir(exist_ok=True)
    name = '_strategy_core.pyd' if sys.platform == 'win32' else '_strategy_core.abi3.so'
    descriptor, temporary = tempfile.mkstemp(prefix='.strategy-core-', dir=folder)
    os.close(descriptor)
    try:
        shutil.copy2(source, temporary)
        os.replace(temporary, folder / name)
    finally:
        Path(temporary).unlink(missing_ok=True)
    manifest = {'engine_version': ENGINE_VERSION, 'protocol': PROTOCOL_VERSION, 'library': name,
                'source_sha256': source_fingerprint(),
                'binary_sha256': hashlib.sha256((folder / name).read_bytes()).hexdigest(),
                'python':sys.version.split()[0],
                'rustc':subprocess.check_output(['rustc','--version'],text=True).strip()}
    from pipeline_utils import atomic_write_json
    atomic_write_json(folder / 'strategy_core_build.json', manifest)
    validate_runtime()
    print(json.dumps(manifest))


if __name__ == '__main__':
    main()
