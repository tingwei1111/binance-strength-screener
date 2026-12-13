"""Offline transition from the final 2.12 board to 2.16 timing research."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import waiting_comparison as timing
from research_experiment import make_experiment


class TimingTransitionTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = self.root / 'waiting_comparison.sqlite3'
        self.origin = datetime(2026, 12, 12, 12, tzinfo=timezone.utc)
        self.clock = self.enterContext(patch.object(timing, 'datetime', wraps=datetime))
        self.clock.now.return_value = self.origin
        self.fetch = self.enterContext(patch('market_snapshot.fetch_json', side_effect=self.quotes))
        self.bars = self.enterContext(patch('research_store.fetch_futures_klines', side_effect=self.history))
        self.funding = self.enterContext(patch('derivatives_enrichment.fetch_funding_history', return_value=[]))
        self.publish('2.12.0')

    def publish(self, version):
        self.symbol = 'OLDUSDT' if version == '2.12.0' else 'NEWUSDT'
        metadata = dict(signal_bar_close_utc=self.clock.now.return_value.isoformat(),
                        versions=dict(strategy_version=version, strategy_config_hash='a'*64))
        row = dict(symbol=self.symbol, strength_rank=1, initial_stop=90, ema20_slope_atr=1)
        (self.root / 'binance_strength_ranking.json').write_text(json.dumps(dict(metadata=metadata, ranking=[row])))

    def quotes(self, url):
        return [dict(symbol=self.symbol, time=int(self.clock.now.return_value.timestamp()*1000),
                     askPrice=100)] if 'bookTicker' in url else []

    @staticmethod
    def history(symbol, *, start_ms, end_ms, server_ms):
        return [dict(open_time=t, close_time=t+timing.BAR_MS-1, open=100, high=101, low=99, close=100)
                for t in range(start_ms, end_ms, timing.BAR_MS)]

    def test_frozen_old_cohort_deduplicates_and_expires(self):
        self.assertEqual(timing._observe_timing(self.root, {})['new_entries'], 1)
        self.clock.now.return_value += timedelta(minutes=15)
        self.assertEqual(timing._observe_timing(self.root, {})['new_entries'], 0)
        expected = make_experiment(family='timing', strategy_version='2.12.0', config_hash='a'*64,
                                   timing_version='timing-v1', execution_model='observed-ask-impact15-v1+forward-replay-3-1r')
        with closing(timing.connect(self.database)) as db:
            [(key, payload)] = db.execute('SELECT id,payload FROM entries')
            row = json.loads(payload)
            self.assertEqual(row['experiment'], expected)
            self.assertTrue(timing._prior_entry(key, row))
            self.assertFalse(timing._prior_entry(key, dict(row, strategy_config_hash='b'*64)))
            self.assertFalse(timing._prior_entry(key, dict(row, entry_slippage_assumption_bps=10)))
        self.clock.now.return_value = self.origin + timedelta(hours=4)
        self.fetch.reset_mock()
        self.assertEqual(timing._observe_timing(self.root, {})['status'], 'expired_cohort')
        self.publish('2.17.0')
        self.assertEqual(timing._observe_timing(self.root, {})['status'], 'waiting_for_experiment_identity')
        self.fetch.assert_not_called()

    def test_shared_budget_preserves_old_labels_outside_current_results(self):
        timing._observe_timing(self.root, {})
        self.clock.now.return_value += timedelta(hours=4)
        self.publish(timing.STRATEGY_VERSION)
        timing._observe_timing(self.root, {})
        self.assertEqual(timing.report(self.root)['prior_settlement']['attempted'], 0)
        self.clock.now.return_value += timedelta(hours=30)
        timing.report(self.root, offline=True)
        self.bars.assert_not_called()
        with patch.object(timing, 'MAX_FETCH_ITEMS', 1):
            first = timing.report(self.root)
            self.assertEqual(self.bars.call_count, 1)
            self.assertEqual(self.bars.call_args.args[0], 'NEWUSDT')
            self.assertEqual(first['prior_settlement']['attempted'], 0)
            second = timing.report(self.root)
            self.assertEqual(self.bars.call_args.args[0], 'OLDUSDT')
            self.assertEqual(second['prior_settlement']['completed'], 1)
            self.assertEqual(second['progress']['attempted_this_run'], 0)
            self.assertEqual(second['variants'], first['variants'])
            self.assertEqual((second['completed_outcomes'], second['entries'], second['cohorts']), (1, 1, 1))
            self.assertEqual(timing.report(self.root)['prior_settlement']['attempted'], 0)
        self.assertEqual(self.funding.call_count, 2)
        with closing(timing.connect(self.database)) as db:
            by_symbol = {r['symbol']: r for (payload,) in db.execute('SELECT payload FROM outcomes')
                         for r in [json.loads(payload)]}
        self.assertEqual(by_symbol['OLDUSDT']['model_version'], 'forward-replay-3-1r')
        self.assertEqual(by_symbol['OLDUSDT']['experiment']['strategy_version'], '2.12.0')
        self.assertNotEqual(by_symbol['OLDUSDT']['experiment_id'], second['experiment_id'])
        self.assertEqual(by_symbol['NEWUSDT']['experiment_id'], second['experiment_id'])
