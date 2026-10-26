"""Native integrity, publication identities, and in-flight backend isolation."""
from concurrent.futures import ThreadPoolExecutor
from decimal import localcontext
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

import pending_execution
import pipeline_utils
import strategy_core
import signal_lifecycle


class RustCoreIntegrationTests(unittest.TestCase):
    def setUp(self):
        context = patch.dict(os.environ, STRATEGY_CORE_BACKEND='rust')
        context.start()
        self.addCleanup(context.stop)

    def test_missing_stale_and_corrupt_native_artifacts_never_fallback(self):
        for fault in ('missing', 'source', 'binary', 'traversal'):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                native = root / 'native'
                native.mkdir()
                name = '_strategy_core.abi3.so'
                content = b'not executable; verification must reject before import'
                manifest = dict(engine_version=strategy_core.ENGINE_VERSION, protocol=strategy_core.PROTOCOL_VERSION,
                                library=name, source_sha256='source', binary_sha256=hashlib.sha256(content).hexdigest())
                if fault != 'missing':
                    (native / name).write_bytes(content)
                if fault == 'source':
                    manifest['source_sha256'] = 'stale'
                if fault == 'binary':
                    manifest['binary_sha256'] = 'corrupted'
                if fault == 'traversal':
                    manifest['library'] = '../_strategy_core.abi3.so'
                (native / 'strategy_core_build.json').write_text(json.dumps(manifest))
                strategy_core._load.cache_clear()
                try:
                    with patch.object(strategy_core, 'ROOT', root), patch.object(strategy_core, 'source_fingerprint', return_value='source'):
                        with self.assertRaisesRegex(RuntimeError, 'RUST_CORE_UNAVAILABLE_OR_MISMATCHED'):
                            strategy_core.validate_runtime()
                finally:
                    strategy_core._load.cache_clear()

    def test_metadata_requires_native_even_without_candidate_calculation(self):
        with patch.object(strategy_core, '_load', side_effect=RuntimeError('RUST_CORE_UNAVAILABLE_OR_MISMATCHED')):
            with self.assertRaisesRegex(RuntimeError, 'RUST_CORE_UNAVAILABLE'):
                pipeline_utils.version_metadata({})
            with tempfile.TemporaryDirectory() as folder:
                output = Path(folder) / 'ready.json'
                with self.assertRaisesRegex(RuntimeError, 'RUST_CORE_UNAVAILABLE'):
                    pending_execution.watch_pending(Path(folder) / 'absent.json', output)
                self.assertFalse(output.exists())

    def test_backend_selection_changes_experiment_config_without_rule_version(self):
        native = pipeline_utils.version_metadata({'weight': .5})
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            reference = pipeline_utils.version_metadata({'weight': .5})
        self.assertEqual(native['strategy_version'], reference['strategy_version'])
        self.assertEqual(native['code_version'], reference['code_version'])
        self.assertNotEqual(native['strategy_config_hash'], reference['strategy_config_hash'])
        self.assertEqual(native['implementation']['backend'], 'rust')

    def test_legacy_backend_scope_restores_after_error_and_does_not_leak_to_threads(self):
        with self.assertRaisesRegex(ValueError, 'fixture'):
            with strategy_core.using_saved_implementation({'code_version': 'old'}) as evidence:
                self.assertEqual(strategy_core.backend(), 'python')
                self.assertEqual(evidence['engine_version'], 'legacy-python-reference')
                with ThreadPoolExecutor(1) as pool:
                    self.assertEqual(pool.submit(strategy_core.backend).result(), 'rust')
                raise ValueError('fixture')
        self.assertEqual(strategy_core.backend(), 'rust')

    def test_watcher_retains_legacy_version_and_records_selected_backend(self):
        with tempfile.TemporaryDirectory() as folder:
            path, output = Path(folder) / 'pending.json', Path(folder) / 'ready.json'
            versions = {'strategy_version': '2.11.0', 'code_version': 'legacy', 'strategy_config_hash': 'legacy'}
            path.write_text(json.dumps({'strategy_versions': versions, 'candidates': []}))
            with patch.object(pending_execution, '_watch_pending', wraps=pending_execution._watch_pending) as watcher:
                result = pending_execution.watch_pending(path, output)
            self.assertEqual(watcher.call_args.kwargs['implementation']['backend'], 'python')
            self.assertEqual(result['strategy_versions'], versions)
            self.assertEqual(result['implementation_used']['backend'], 'python')
            self.assertEqual(json.loads(output.read_text())['implementation_used']['backend'], 'python')

    def test_native_publication_uses_rust_and_wrong_identity_stops_before_writes_or_fetch(self):
        versions = pipeline_utils.version_metadata({})
        with tempfile.TemporaryDirectory() as folder:
            path, output = Path(folder) / 'pending.json', Path(folder) / 'ready.json'
            path.write_text(json.dumps({'strategy_versions': versions, 'candidates': []}))
            result = pending_execution.watch_pending(path, output)
            self.assertEqual(result['implementation_used'], versions['implementation'])
            output.unlink()
            versions['implementation']['source_sha256'] = 'wrong-source'
            path.write_text(json.dumps({'strategy_versions': versions, 'candidates': []}))
            before = path.read_bytes()
            with patch.object(pending_execution, 'fetch_json') as fetch:
                with self.assertRaisesRegex(RuntimeError, 'SAVED_IMPLEMENTATION_MISMATCH'):
                    pending_execution.watch_pending(path, output, fetcher=fetch)
                fetch.assert_not_called()
            self.assertEqual(path.read_bytes(), before)
            self.assertFalse(output.exists())

    def test_nondefault_decimal_context_uses_exact_python_compatibility(self):
        with localcontext() as context:
            context.prec = 5
            with patch.object(strategy_core, 'call', side_effect=AssertionError('native context differs')):
                self.assertEqual(pending_execution.round_quantity(1.23456789, .00001),
                                 pending_execution._round_quantity_python(1.23456789, .00001))

    def test_lifecycle_rejects_ambiguous_naive_observation_time(self):
        with self.assertRaisesRegex(TypeError, 'timezone-aware'):
            signal_lifecycle._native_decision('lifecycle_expire', None, datetime(2026, 10, 26))

    def test_cli_final_ready_rewrite_keeps_implementation_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            args = SimpleNamespace(state=root/'pending.json', output=root/'ready.json', commit=root/'commit.json',
                                   lock=root/'lock', monitor_execution_id='fixture', monitor_result=root/'monitor.json')
            evidence = {'backend': 'python', 'engine_version': 'legacy-python-reference'}
            result = {'candidates': [], 'checked_utc': '2026-10-26T10:00:20Z', 'implementation_used': evidence,
                      'monitoring': {'failed_count': 0}}
            with patch.object(pending_execution, 'parse_args', return_value=args), \
                    patch.object(pending_execution, 'watch_pending', return_value=result), \
                    patch('entry_research.record_observations'), patch('entry_research.build_report'), \
                    patch.object(pending_execution, 'refresh_commit_marker'), patch('entry_timing.notify_changes'):
                self.assertEqual(pending_execution.main(), 0)
            self.assertEqual(json.loads(args.output.read_text())['implementation_used'], evidence)


if __name__ == '__main__':
    unittest.main()
