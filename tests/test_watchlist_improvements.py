"""Coverage for setup gates, notification/plan consistency and shadow features."""
import copy
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from entry_research import build_report, record_observations
from pending_execution import (arm_candidates, breakout_quality_diagnostics,
                               evaluate_pending_candidate, merge_pre_breakout)
from pipeline_utils import STRATEGY_VERSION
from pre_breakout import build_watchlist
from telegram_delivery import build_watch_message
from tests import test_execution_watcher as watcher_fixture
from tests.test_pre_breakout import row


class WatchlistImprovementsTests(unittest.TestCase):
    now = datetime(2026, 9, 7, 12, 15, 20, tzinfo=timezone.utc)

    def metadata(self):
        return {'execution_id': 'new-run', 'signal_bar_close_utc': '2026-09-07T11:59:59Z',
                'generated_utc': '2026-09-07T12:00:05Z',
                'market_regime': {'state': 'risk_on', 'multiplier': 1},
                'versions': {'strategy_version': STRATEGY_VERSION}}

    def payloads(self, *, strength=False):
        source = row('ZENUSDT')
        source['futures_tick_size'] = .01
        source.update(entry_status='waiting_pullback', recommended_notional_usdt=1000,
                      risk_budget_usdt=50,
                      entry_zone_low=96, entry_zone_high=98, initial_stop=94,
                      trade_setup='healthy_pullback')
        meta = self.metadata()
        watch_meta, watch = build_watchlist({'metadata': meta, 'ranking': [source]})
        pending = arm_candidates(meta, [source] if strength else [], armed_at=self.now)
        pending = merge_pre_breakout(meta, [source], watch, pending)
        return {'metadata': watch_meta, 'watchlist': watch}, pending

    def test_noncontracting_metrics_cannot_be_offset_by_other_scores(self):
        for key in ('vcp_contraction_ratio', 'volume_dryup_ratio'):
            for value in (1, 1.01, 0, -1, float('nan')):
                candidate = row('A')
                candidate.update(alpha_raw_pct=50, ma_spread_pct=0, pivot_distance_atr=0)
                candidate[key] = value
                with self.subTest(key=key, value=value):
                    _, chosen = build_watchlist({'ranking': [candidate]})
                    self.assertEqual(chosen, [])

    def test_loose_averages_need_actual_healthy_pullback(self):
        candidate = row('A')
        candidate.update(ma_spread_pct=11.36, vcp_contraction_ratio=.62,
                         volume_dryup_ratio=.43, alpha_raw_pct=24, execution_state='caution')
        self.assertEqual(build_watchlist({'ranking': [candidate]})[1], [])
        candidate['healthy_pullback'] = True
        chosen = build_watchlist({'ranking': [candidate]})[1][0]
        self.assertEqual(chosen['setup_category'], 'strong_pullback')
        self.assertIn('均線仍分散', chosen['weaknesses'])
        self.assertIn('合約狀態謹慎', chosen['weaknesses'])
        self.assertEqual(build_watchlist({'ranking': [row('B')]})[1][0]['setup_category'], 'consolidation')

    def test_notification_uses_tick_rounded_breakout_zone_not_watch_band(self):
        watch, pending = self.payloads()
        message = build_watch_message(watch, pending, observed_at=self.now)
        plan = pending['candidates'][0]
        self.assertGreaterEqual(plan['entry_zone_low'], watch['watchlist'][0]['entry_trigger'])
        self.assertIn(f"{plan['entry_zone_low']:.8g}–{plan['entry_zone_high']:.8g}", message)
        self.assertIn('等待突破', message)
        self.assertNotIn('99–100.2', message)
        self.assertNotIn('分數', message)

    def test_linked_plan_displays_existing_strength_prices_and_mode(self):
        watch, pending = self.payloads(strength=True)
        message = build_watch_message(watch, pending, observed_at=self.now)
        self.assertIn('已併入強勢計畫；等待回踩', message)
        self.assertIn('96–98', message)
        self.assertIn('計畫停損：<code>94</code>', message)
        self.assertNotIn('100.2', message)
        self.assertEqual(len(pending['candidates']), 1)

    def test_missing_mismatched_expired_and_entered_plans_do_not_show_entry_zone(self):
        watch, original = self.payloads()
        for case in ('missing', 'wrong_run', 'wrong_bar', 'expired', 'entered', 'invalidated'):
            pending = copy.deepcopy(original)
            if case == 'missing':
                pending = {}
            elif case == 'wrong_run':
                pending['execution_id'] = 'old-run'
            elif case == 'wrong_bar':
                pending['signal_bar_close_utc'] = 'old-bar'
            elif case == 'expired':
                pending['candidates'][0]['expires_utc'] = '2026-09-07T12:00:00Z'
            elif case == 'entered':
                pending['candidates'][0]['status'] = 'ENTERED'
            else:
                pending['candidates'][0]['lifecycle']['signal_state'] = 'INVALIDATED'
            with self.subTest(case=case):
                message = build_watch_message(watch, pending, observed_at=self.now)
                self.assertNotIn('實際監控區間', message)

    def quality_candles(self):
        last_ms = int(self.now.timestamp() * 1000) - 20_001
        bars = [[last_ms - (21 - i) * 900_000 + 1, 99, 102, 98, 101, 10,
                 last_ms - (20 - i) * 900_000, 100] for i in range(21)]
        bars[-1][7] = 200
        return bars

    def test_shadow_features_exclude_forming_bar_and_require_continuity(self):
        bars = self.quality_candles()
        forming = bars[-1].copy()
        forming[6] += 900_000
        forming[7] = 999999
        result = breakout_quality_diagnostics(bars + [forming], observed_at=self.now)
        self.assertEqual(result['quote_volume_ratio_20'], 2)
        self.assertEqual(result['close_location'], .75)
        self.assertTrue(result['volume_expanded'])
        self.assertTrue(result['close_near_high'])
        bars[10][6] -= 1
        self.assertEqual(breakout_quality_diagnostics(bars, observed_at=self.now)['status'], 'stale_or_gapped')

    def test_shadow_missing_zero_and_invalid_data_stay_null(self):
        variants = [[], self.quality_candles()[:5]]
        for value in (0, float('nan'), -1):
            bars = self.quality_candles()
            for bar in bars:
                bar[7] = value
            variants.append(bars)
        for bars in variants:
            result = breakout_quality_diagnostics(bars, observed_at=self.now)
            self.assertIsNone(result['quote_volume_ratio_20'])
            self.assertIsNone(result['volume_expanded'])

    def test_weak_shadow_volume_does_not_block_existing_ready_decision(self):
        fixture = watcher_fixture.ExecutionWatcherTests()
        bars = self.quality_candles()
        # Preserve the existing higher-low / close-above-prior-high trigger.
        bars[-2][2:5] = [100, 98, 99]
        bars[-1][2:5] = [105, 99, 101]
        bars[-1][7] = 20
        candidate = fixture.candidate(expires_utc='2026-09-07T16:00:00Z')
        result = evaluate_pending_candidate(candidate, quote={'askPrice':100, 'bidPrice':99.9},
                                            depth=fixture.depth(), candles=iter(bars), observed_at=self.now)
        self.assertEqual(result['status'], 'READY')
        self.assertFalse(result['breakout_quality']['volume_expanded'])
        self.assertFalse(result['breakout_quality']['close_near_high'])

    def test_shadow_features_are_persisted_and_reported_without_win_claims(self):
        quality = breakout_quality_diagnostics(self.quality_candles(), observed_at=self.now)
        with tempfile.TemporaryDirectory() as tmp:
            db, output = Path(tmp)/'research.sqlite3', Path(tmp)/'report.json'
            record_observations(db, {'checked_utc':self.now.isoformat(), 'candidates':[
                {'candidate_id':'A', 'status':'PENDING', 'breakout_quality':quality}]})
            build_report(db, output)
            report = json.loads(output.read_text())['breakout_quality_observations']
            self.assertEqual(report['available_signals'], 1)
            self.assertEqual(report['both'], 1)
            self.assertNotIn('win_rate', report)


if __name__ == '__main__':
    unittest.main()
