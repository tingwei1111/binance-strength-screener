"""Regression cases for outage expiry, observation ordering and replay risk."""
import json
import tempfile
import unittest
from dataclasses import asdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

from pending_execution import evaluate_pending_candidate, watch_pending, closed_15m_confirmation, reconcile_ready_positions
from signal_lifecycle import Signal, EntryState, expire
from tests import test_execution_watcher as fixtures


class StatefulEngineTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ExecutionWatcherTests()
        self.now = self.fixture.observed

    def signal(self, symbol='AAAUSDT'):
        return Signal(symbol, '2.5.0', symbol, '2026-09-06T11:00:00Z',
                      '2026-09-06T11:00:00Z', '2026-09-06T12:30:00Z',
                      100, 99, 2, 99, 101, 90)

    def evaluate(self, candidate):
        return evaluate_pending_candidate(candidate, quote={'askPrice':100, 'bidPrice':99.9},
                                          depth=self.fixture.depth(), candles=self.fixture.candles(), observed_at=self.now)

    def test_gap_cannot_confirm(self):
        bars = self.fixture.candles()
        bars[0][6] -= 900000
        self.assertFalse(closed_15m_confirmation(bars, observed_at=self.now))

    def test_regime_blocks_unknown_and_crash(self):
        for regime in ('unknown', 'crash'):
            result = self.evaluate(self.fixture.candidate(market_regime_state=regime))
            self.assertFalse(result['execution_ready'])
            self.assertIn('REGIME_BLOCKED_OR_UNKNOWN', result['why_not'])

    def test_confirmation_must_follow_signal_bar(self):
        result = self.evaluate(self.fixture.candidate(signal_bar_close_utc='2026-09-06T11:59:59Z'))
        self.assertFalse(result['execution_ready'])
        self.assertFalse(result['entry_15m_confirmed'])

    def test_risk_recheck_does_not_shrink_cap_on_every_tick(self):
        candidate = self.fixture.candidate()
        first = self.evaluate(candidate)
        second = self.evaluate(first)
        self.assertEqual(first['recommended_quantity'], second['recommended_quantity'])
        self.assertEqual(second['base_notional_cap_usdt'], 1000)

    def test_expiry_during_outage_does_not_fetch(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'pending.json'
            candidate = self.fixture.candidate(lifecycle=asdict(self.signal()))
            path.write_text(json.dumps({'candidates':[candidate]}))
            def forbidden(url):
                self.fail('expired candidate must not fetch market data')
            result = watch_pending(path, Path(folder)/'ready.json', observed_at=self.now + timedelta(hours=1), fetcher=forbidden)
            row = result['candidates'][0]
            self.assertEqual(row['status'], 'EXPIRED')
            self.assertEqual(row['lifecycle']['entry_state'], 'MISSED')

    def test_two_ready_candidates_get_separate_receipts(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            ready = []
            for symbol in ('AAAUSDT', 'BBBUSDT'):
                row = self.fixture.candidate(symbol=symbol, candidate_id=symbol, lifecycle=asdict(self.signal(symbol)))
                ready.append(self.evaluate(row))
            ranking = root/'ranking.json'
            ranking.write_text(json.dumps({'metadata':{'market_regime':{'state':'risk_on'}}, 'ranking':[
                dict(row, strength_score=2, close=100, ema20=95, atr14=2, alpha_raw_pct=3)
                for row in ready]}))
            derivatives = root/'derivatives.json'
            derivatives.write_text(json.dumps({'symbols':[]}))
            payload = {'checked_utc':self.now.isoformat(), 'candidates':ready}
            result = reconcile_ready_positions(payload, strict=False, ranking_path=ranking, derivatives_path=derivatives,
                                               database_path=root/'research.sqlite3', output_path=root/'positions.json')
            self.assertEqual(result['counts']['open'], 2)
            self.assertEqual([r['lifecycle']['order_state'] for r in ready], ['FILLED','FILLED'])
            self.assertEqual([r['status'] for r in ready], ['ENTERED','ENTERED'])
            self.assertIsNone(reconcile_ready_positions(payload, strict=False, ranking_path=ranking, derivatives_path=derivatives,
                                                       database_path=root/'research.sqlite3', output_path=root/'positions.json'))

    def test_entered_does_not_expire(self):
        from dataclasses import replace
        s = replace(self.signal(), entry_state=EntryState.ENTERED)
        self.assertEqual(expire(s, at=self.now + timedelta(days=1)), s)


class ScheduleTests(unittest.TestCase):
    def test_exact_taipei_boundaries(self):
        from apscheduler.triggers.cron import CronTrigger
        from zoneinfo import ZoneInfo
        tz = ZoneInfo('Asia/Taipei')
        at = datetime(2026,9,7,15,59,59,tzinfo=tz)
        self.assertEqual(CronTrigger(hour='0,4,8,12,16,20', minute=0, second=5, timezone=tz)
                         .get_next_fire_time(None, at).isoformat(), '2026-09-07T16:00:05+08:00')
        self.assertEqual(CronTrigger(minute='0,15,30,45', second=20, timezone=tz)
                         .get_next_fire_time(None, at).isoformat(), '2026-09-07T16:00:20+08:00')
