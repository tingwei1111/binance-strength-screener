"""Early alerts cannot borrow future bars, fabricate coverage or grant entry."""
import copy
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

import early_warning as ew
from pipeline_utils import atomic_write_json
from strategy_diagnostics import build_entry_screening
from telegram_delivery import build_messages


def bars(now, interval, count, *, hourly=False):
    end = int(now.timestamp()*1000) // interval * interval
    result = []
    for i in range(count):
        start = end - (count-i)*interval
        o, h, low, c, v = 99.9, 100, 99.8, 99.9, 100
        if hourly:
            o, h, low, c, v = 98, 100, 97, 99, 100
            if i >= count-5:
                j = i-(count-5)
                c = [99.6, 99.8, 100, 100.1, 100.2][j]
                h = [100, 100.1, 100.2, 100.3, 100.4][j]
                low = [99.2, 99.5, 99.8, 99.9, 100][j]
                o, v = low, 20
        result.append([start, o, h, low, c, v, start+interval-1, v*100, 10, v*.6, v*60, 0])
    return result


class EarlyWarningTests(unittest.TestCase):
    prepared = datetime(2026, 9, 11, 12, 0, 40, tzinfo=timezone.utc)
    now = datetime(2026, 9, 11, 12, 15, 40, tzinfo=timezone.utc)

    def setUp(self):
        self.raw_hour = bars(self.prepared, ew.HOUR, 61, hourly=True)
        self.btc = bars(self.prepared, ew.HOUR, 61)
        self.plan = ew.hourly_setup('TESTUSDT', self.raw_hour, self.btc, self.prepared)
        self.raw_five = bars(self.now, ew.FIVE, 25)
        self.raw_five[-1][1:6] = [100.1, 100.55, 100, 100.5, 250]
        self.raw_five[-1][7] = 25_000
        self.row = ew.check_activation(self.plan, self.raw_five, self.now)

    def payload(self):
        return dict(version=ew.VERSION, status='complete', generated_utc=self.now.isoformat(),
                    candidates=[self.row], coverage={'liquid_symbols': 1, 'scanned_1h': 1, 'pending_1h': 0})

    def test_hourly_compression_and_activation_are_separate(self):
        self.assertEqual(self.plan['status'], 'watching')
        self.assertEqual(self.row['status'], 'alerted')
        self.assertEqual(self.row['volume_ratio_5m'], 2.5)
        self.assertFalse(self.row['execution_ready'])
        for field in ('initial_stop', 'entry_zone_low', 'recommended_quantity', 'entry_15m_confirmed'):
            self.assertNotIn(field, self.row)

    def test_unclosed_bars_do_not_change_hourly_or_five_minute_decision(self):
        for raw, interval, now in ((self.raw_hour, ew.HOUR, self.prepared), (self.raw_five, ew.FIVE, self.now)):
            future = copy.deepcopy(raw[-1])
            future[0] += interval
            future[6] += interval
            future[1:6] = [100, 1000, 1, 900, 1_000_000]
            valid = ew.closed_bars(raw, interval, int(now.timestamp()*1000), len(raw))
            self.assertEqual(valid, ew.closed_bars(raw+[future], interval, int(now.timestamp()*1000), len(raw)))

    def test_gap_duplicate_stale_and_invalid_volume_cannot_alert(self):
        variants = []
        gap = copy.deepcopy(self.raw_five)
        gap[3][0] -= ew.FIVE
        gap[3][6] -= ew.FIVE
        variants.append(gap)
        variants.append(self.raw_five[:-1])
        negative = copy.deepcopy(self.raw_five)
        negative[-1][7] = -1
        variants.append(negative)
        nan = copy.deepcopy(self.raw_five)
        nan[-1][4] = float('nan')
        variants.append(nan)
        for raw in variants:
            self.assertEqual(ew.check_activation(self.plan, raw, self.now)['status'], 'data_pending')

    def test_signal_cannot_use_bar_started_before_actual_preparation(self):
        plan = dict(self.plan, prepared_at_utc=self.now.isoformat())
        self.assertEqual(ew.check_activation(plan, self.raw_five, self.now)['status'], 'watching')

    def test_structure_breach_overrides_later_activation(self):
        raw = copy.deepcopy(self.raw_five)
        raw[-2][3] = self.plan['structure_floor']
        invalid = ew.check_activation(self.plan, raw, self.now)
        self.assertEqual(invalid['status'], 'invalidated')
        self.assertEqual(ew.check_activation(invalid, self.raw_five, self.now)['status'], 'invalidated')

    def test_expired_and_stale_alerts_are_reclassified_at_display_time(self):
        payload = self.payload()
        before = copy.deepcopy(payload)
        self.assertEqual(ew.screening(payload, self.now)['counts']['alerted'], 1)
        self.assertEqual(ew.screening(payload, self.now+timedelta(minutes=5))['counts']['alerted'], 0)
        later = ew.screening(payload, parse_datetime(self.plan['expires_utc']))
        self.assertEqual(later['counts']['expired'], 1)
        self.assertEqual(payload, before)

    def test_display_uses_bar_freshness_not_only_snapshot_timestamp(self):
        payload = self.payload()
        payload['candidates'][0]['five_close_utc'] = (self.now-timedelta(minutes=6)).isoformat()
        self.assertEqual(ew.screening(payload, self.now)['counts']['data_pending'], 1)

    def test_large_extension_or_low_volume_stays_observation(self):
        raw = copy.deepcopy(self.raw_five)
        raw[-1][7] = 10_000
        self.assertEqual(ew.check_activation(self.plan, raw, self.now)['status'], 'watching')
        raw = copy.deepcopy(self.raw_five)
        raw[-1][2] = raw[-1][4] = 110
        self.assertEqual(ew.check_activation(self.plan, raw, self.now)['status'], 'watching')

    def test_early_section_never_populates_formal_candidates_or_counts(self):
        early = self.payload()
        original = build_entry_screening({}, {}, observed_at=self.now)
        report = build_entry_screening({}, {}, observed_at=self.now, early_warning=early)
        self.assertEqual(report['candidates'], original['candidates'])
        self.assertEqual(report['counts'], original['counts'])
        self.assertEqual(report['early_warning']['counts']['alerted'], 1)
        rendered = '\n'.join(build_messages({}, [], observed_at=self.now, early_warning=early))
        self.assertIn('5m 啟動預警 1', rendered)
        self.assertIn('15m 符合進場條件：<b>0</b>', rendered)

    def test_rendering_splits_escapes_and_never_calls_reference_entry_price(self):
        payload = self.payload()
        payload['candidates'] = [dict(self.row, symbol=f'X<{i}>USDT') for i in range(70)]
        text = ew.messages(payload, self.now)
        self.assertTrue(all(len(m) <= 3500 for m in text))
        combined = '\n'.join(text)
        self.assertIn('X&lt;0&gt;USDT', combined)
        self.assertIn('觀察參考', combined)
        self.assertNotIn('進場區', combined)

    def test_malformed_optional_early_data_does_not_break_formal_report(self):
        payload = self.payload()
        payload['candidates'] = 'broken'
        report = build_entry_screening({}, {}, observed_at=self.now, early_warning=payload)
        self.assertEqual(report['counts']['ready'], 0)
        self.assertFalse(report['early_warning']['fresh'])
        self.assertIn('不能判定為沒有機會', '\n'.join(ew.messages(payload, self.now)))
        payload = self.payload()
        del payload['candidates'][0]['box_top']
        self.assertEqual(ew.screening(payload, self.now)['counts']['data_pending'], 1)
        self.assertIn('資料待更新', '\n'.join(ew.messages(payload, self.now)))

    def universe(self, directory):
        atomic_write_json(directory / 'binance_universe.json', {
            'metadata': {'snapshot_utc': self.prepared.isoformat()},
            'symbols': [dict(symbol=s, strength_rank=200, passes_min_history=True,
                             spot_status='TRADING', futures_status='TRADING', contract_type='PERPETUAL')
                        for s in ('TESTUSDT', 'OTHERUSDT')]})

    def fetcher(self, url):
        if 'ticker/24hr' in url:
            return [{'symbol': s, 'quoteVolume': '10000000'} for s in ('TESTUSDT', 'OTHERUSDT')]
        q = parse_qs(urlparse(url).query)
        if q['interval'] == ['5m']:
            return self.raw_five
        return self.btc if q['symbol'] == ['BTCUSDT'] else self.raw_hour

    def test_scan_expands_beyond_top50_and_caches_same_hour_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self.universe(directory)
            fetcher = Mock(side_effect=self.fetcher)
            report = ew.scan(directory, fetcher=fetcher, clock=lambda: self.now)
            self.assertEqual(report['coverage']['scanned_1h'], 2)
            self.assertEqual(len(report['candidates']), 2)
            fetcher.reset_mock()
            ew.scan(directory, fetcher=fetcher, clock=lambda: self.now)
            self.assertEqual(fetcher.call_count, 2)
            self.assertTrue(all('interval=5m' in c.args[0] for c in fetcher.call_args_list))
            with sqlite3.connect(directory / 'early_warning.sqlite3') as db:
                self.assertEqual(db.execute('SELECT count(*) FROM observations').fetchone()[0], 2)

    def test_rate_limit_preserves_partial_coverage_and_defers_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self.universe(directory)
            def fetch(url):
                if 'symbol=TESTUSDT' in url:
                    raise ew.MarketUnavailable('HTTP_429', 120)
                return self.fetcher(url)
            report = ew.scan(directory, fetcher=fetch, clock=lambda: self.now)
            self.assertEqual(report['status'], 'partial')
            self.assertEqual(report['coverage']['scanned_1h'], 1)
            self.assertEqual(report['coverage']['pending_1h'], 1)
            retry = Mock(side_effect=AssertionError('must respect cooldown'))
            ew.scan(directory, fetcher=retry, clock=lambda: self.now+timedelta(seconds=30))
            retry.assert_not_called()
            self.assertIn('部分資料待補', '\n'.join(ew.messages(report, self.now)))

    def test_missing_universe_or_ticker_is_not_complete_empty_scan(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            fetcher = Mock()
            report = ew.scan(directory, fetcher=fetcher, clock=lambda: self.now)
            self.assertEqual(report['status'], 'unavailable')
            fetcher.assert_not_called()
            self.universe(directory)
            report = ew.scan(directory, fetcher=lambda url: [], clock=lambda: self.now)
            self.assertEqual(report['status'], 'unavailable')
            self.assertNotIn('沒有符合', '\n'.join(ew.messages(report, self.now)))

    def test_notify_only_fresh_activation_once_per_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            payload = self.payload()
            with patch.object(ew, 'utc_now', return_value=self.now), \
                 patch('telegram_delivery.read_config', return_value={'bot_token': 'test', 'chat_id': 'test'}), \
                 patch('telegram_delivery.TelegramClient') as client:
                ew.notify_activations(directory, payload)
                payload['candidates'][0]['five_close_utc'] = (self.now-timedelta(seconds=10)).isoformat()
                ew.notify_activations(directory, payload)
                client.return_value.send_html.assert_called_once()
                payload['candidates'][0]['plan_id'] = 'another'
                payload['generated_utc'] = (self.now-timedelta(minutes=8)).isoformat()
                ew.notify_activations(directory, payload)
                client.return_value.send_html.assert_called_once()


def parse_datetime(value):
    return datetime.fromisoformat(value)


if __name__ == '__main__':
    unittest.main()
