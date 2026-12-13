import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from derivatives_enrichment import FOUR_HOURS_MS, oi_diagnostics_from_history, utc_from_ms
from pipeline_postprocess import SnapshotError
from top50_strategy_diagnostics import (DERIVATIVES, HISTORY, PENDING, RANKING, REPORT, refresh_strategy_diagnostics,
                                        replay_publication)


class PublishedDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.archive = self.root / 'history' / 'test'
        self.archive.mkdir(parents=True)
        self.boundary = 100 * FOUR_HOURS_MS
        self.bar = utc_from_ms(self.boundary - 1)
        self.signal = {'execution_id': 'test', 'signal_bar_close_utc': self.bar}
        self.meta = {**self.signal, 'generated_utc': utc_from_ms(self.boundary + 100),
                     'versions': {'strategy_version': '2.12.0', 'strategy_config_hash': 'fixture'}}
        self.row = {'symbol': 'ABCUSDT', 'strength_rank': 1, 'long_candidate': False, 'daily_uptrend': False,
                    'four_hour_uptrend': True, 'quality_contract_risk_pass': True, 'market_regime_not_crash': False,
                    'execution_state': 'not_eligible', 'healthy_pullback': False}
        dm = {'execution_id': 'test', 'source_signal_bar_close_utc': self.bar}
        deriv = {'symbol': 'ABCUSDT', 'data_complete': True, 'target_depth_sufficient': True,
                 'oi_trade_allowed': False, 'crowding_state': 'blocked', 'crowding_multiplier': 0,
                 'crowding_reasons': ['OI_C_SHORT_BUILDUP_BLOCK']}
        cells = [self.boundary - i * FOUR_HOURS_MS for i in range(6, -1, -1)]
        history = {'symbol': 'ABCUSDT', 'open_interest_history': [
            {'timestamp_utc': utc_from_ms(at), 'sum_open_interest': 100+i, 'sum_open_interest_value_usdt': 200-i}
            for i, at in enumerate(cells)], 'futures_price_history': [
            {'open_time': at-FOUR_HOURS_MS, 'close_time': at-1, 'open': 100-i, 'close': 100-i,
             'high': 101-i, 'low': 99-i} for i, at in enumerate(cells)]}
        self.payloads = {
            RANKING: {'metadata': self.meta, 'ranking': [self.row]}, DERIVATIVES: {'metadata': dm, 'symbols': [deriv]},
            HISTORY: {'metadata': dm, 'symbols': [history]}, 'binance_strength_ranking.csv': 'rank,symbol\n1,ABCUSDT',
            PENDING: {**self.signal, 'candidates': [], 'armed_utc': utc_from_ms(self.boundary+100)},
        }

    def publish(self):
        artifacts = {}
        for name, obj in self.payloads.items():
            raw = (obj if isinstance(obj, str) else json.dumps(obj)).encode()
            (self.archive / name).write_bytes(raw)
            artifacts[name] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
        (self.archive / 'manifest.json').write_text(json.dumps({**self.meta, 'artifacts': artifacts}))
        commit = {**self.signal, 'status': 'committed', 'artifacts': artifacts,
                  'committed_utc': self.meta['generated_utc']}
        job = {**self.meta, 'data_commit': commit, 'commit_status': 'committed', 'archive_dir': str(self.archive)}
        path = self.root / 'pipeline_postprocess/test/job.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(job))
        (self.root / 'data_commit.json').write_text(json.dumps(commit))
        (self.root / PENDING).write_bytes((self.archive / PENDING).read_bytes())

    def result(self):
        self.assertEqual(refresh_strategy_diagnostics(self.root)['status'], 'complete')
        return json.loads((self.root / (REPORT+'.json')).read_text())

    def test_oi_schema_is_independent_of_versioned_ranking_and_pending(self):
        versions = self.meta["versions"]
        versions["strategy_version"] = "2.16.0"
        self.payloads[PENDING]["strategy_versions"] = dict(versions)
        self.publish()
        report = self.result()
        self.assertEqual(report["strategy_version"], "2.16.0")
        self.assertEqual(report["diagnostics_version"], "2.13.0")
        for other in (dict(versions, strategy_version="2.12.0"), dict(versions, strategy_config_hash="different")):
            self.payloads[PENDING]["strategy_versions"] = other
            self.publish()
            with self.assertRaises(SnapshotError):
                refresh_strategy_diagnostics(self.root)

    def test_reconstruct_and_published_oi_preserve_source_and_official_gate(self):
        self.publish()
        original = {p.name: p.read_bytes() for p in self.archive.iterdir()}
        result = self.result()
        self.assertEqual(result['strategy_config_hash'], 'fixture')
        self.assertFalse(result['can_authorize_execution'])
        self.assertEqual(result['oi']['summary']['sources'], {'reconstructed': 1})
        self.assertEqual(result['gates']['summary']['base_pass_count'], 0)
        self.assertEqual(result['gates']['summary']['derivative_blocked_after_base_count'], 0)
        self.assertEqual(result['gates']['summary']['oi_block_count'], 1)
        self.assertEqual(result['oi']['summary']['windows']['24h'], {'paired': 1, 'quadrant_differs': 1})
        self.assertIn('ABCUSDT', (self.root / (REPORT+'.md')).read_text())
        self.assertEqual(original, {p.name: p.read_bytes() for p in self.archive.iterdir()})
        self.payloads[DERIVATIVES]['symbols'][0]['oi_diagnostics'] = oi_diagnostics_from_history(
            self.payloads[HISTORY]['symbols'][0], signal_bar_close_utc=self.bar, healthy_pullback=False)
        self.publish()
        with patch('top50_strategy_diagnostics.closed_candle_cache', side_effect=AssertionError('unexpected cache read')):
            saved = self.result()
        self.assertEqual(saved['oi']['summary']['sources'], {'published': 1})
        self.assertEqual(result['oi']['rows'][0]['windows'], saved['oi']['rows'][0]['windows'])

    def test_mutable_pending_or_archived_input_tampering_preserves_last_verified_report(self):
        self.publish()
        self.result()
        last = (self.root / (REPORT+'.json')).read_bytes()
        (self.root / PENDING).write_text('{}')
        with self.assertRaises(SnapshotError):
            refresh_strategy_diagnostics(self.root)
        self.publish()
        (self.archive / HISTORY).write_text('{}')
        with self.assertRaises(SnapshotError):
            refresh_strategy_diagnostics(self.root)
        self.assertEqual(last, (self.root / (REPORT+'.json')).read_bytes())

    def test_historical_replay_never_joins_current_monitor_or_replaces_current_report(self):
        self.publish()
        (self.root / PENDING).write_text('{}')
        destination = self.root / 'replay'
        replay_publication(self.root, 'test', destination)
        saved = json.loads((destination / 'test' / (REPORT+'.json')).read_text())
        self.assertIsNone(saved['sources']['current_pending_sha256'])
        self.assertEqual(saved['sizing']['status_15m'], 'unavailable')
        self.assertFalse((self.root / (REPORT+'.json')).exists())

    def test_missing_derivative_record_remains_in_top50_denominator(self):
        self.payloads[DERIVATIVES]['symbols'] = []
        self.payloads[HISTORY]['symbols'] = []
        self.publish()
        saved = self.result()
        self.assertEqual(saved['oi']['summary']['incomplete_symbols'], ['ABCUSDT'])
        self.assertEqual(saved['oi']['summary']['total'], 1)
        self.assertEqual(saved['oi']['summary']['gate_compared'], 0)

    def test_publication_change_before_report_write_cannot_publish_stale_results(self):
        self.publish()
        from top50_strategy_diagnostics import render_diagnostics
        def switch(report):
            (self.root / 'data_commit.json').write_text(json.dumps({'status': 'preparing'}))
            return render_diagnostics(report)
        with patch('top50_strategy_diagnostics.render_diagnostics', side_effect=switch):
            self.assertEqual(refresh_strategy_diagnostics(self.root)['status'], 'awaiting_publication')
        self.assertFalse((self.root / (REPORT+'.json')).exists())
