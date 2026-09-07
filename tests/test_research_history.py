"""Whole-history attribution, calibration isolation and bounded fair retries."""
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from entry_research import record_observations
from pipeline_utils import STRATEGY_VERSION, canonical_sha256
from position_manager import ensure_position_schema
from strategy_research import BAR_MS, MODEL_VERSION, init_db, run

START = 1788739200000
NOW = datetime.fromtimestamp((START + 20 * 86400000) / 1000, timezone.utc)


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


def position(index):
    start = START + index * 3600000
    return {
        'position_id': str(index), 'symbol': f'S{index}USDT', 'entry_run_id': f'pending:{index}',
        'entry_time_utc': iso(start), 'entry_price': 100., 'original_size_notional': 1000.,
        'size_notional': 0., 'initial_stop': 90., 'trailing_stop': None, 'bars_held': 1,
        'peak_pnl_r': 0., 'status': 'CLOSED', 'last_price': 101., 'last_run_id': f'close:{index}',
        'closed_time_utc': iso(start + BAR_MS), 'exit_price': 101., 'exit_reason': 'TIME',
        'created_utc': iso(start), 'updated_utc': iso(start + BAR_MS), 'schema_version': 4,
    }


def observation(index):
    return {
        'candidate_id': str(index), 'symbol': f'S{index}USDT',
        'quote_observed_utc': iso(START + index * 3600000), 'initial_stop': 90.,
        'simulated_entry_price': 100., 'entry_quality_score': 85.,
        'entry_quality_version': 'diagnostic-v1', 'research_execution_eligible': True,
        'signal_bar_close_utc': iso(START + index * 3600000),
        'lifecycle': {'signal_id': str(index), 'strategy_version': STRATEGY_VERSION},
    }


def save_observation(root, row):
    record_observations(root / 'signal_lifecycle.sqlite3', {
        'checked_utc': row['quote_observed_utc'], 'candidates': [row]})


def seed_positions(root, count, *, cached):
    with closing(sqlite3.connect(root / 'binance_research.sqlite3')) as source, source:
        ensure_position_schema(source)
        for index in range(count):
            item = position(index)
            source.execute(f"INSERT INTO positions ({','.join(item)}) VALUES ({','.join('?' for _ in item)})",
                           list(item.values()))
    with closing(sqlite3.connect(root / 'strategy_research.sqlite3')) as db, db:
        init_db(db)
        if cached:
            for index in range(count):
                item = position(index)
                save_attribution(db, item)


def save_attribution(db, item, *, net_r=1, model=MODEL_VERSION):
    key = canonical_sha256([model, item, []])
    result = {'position_id': item['position_id'], 'status': item['status'],
              'entry_ms': int(datetime.fromisoformat(item['entry_time_utc']).timestamp() * 1000),
              'net_realized_r': net_r, 'model_version': model}
    db.execute('INSERT INTO position_attributions VALUES(?,?,?)',
               (key, item['position_id'], json.dumps(result)))


class ResearchHistoryTests(unittest.TestCase):
    def test_full_history_is_deduplicated_and_calibration_is_isolated(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            seed_positions(root, 125, cached=True)
            for index in range(125):
                row = observation(index)
                if index == 120:
                    row['lifecycle']['strategy_version'] = 'old'
                elif index == 121:
                    row['entry_quality_version'] = 'other-model'
                elif index == 122:
                    row['signal_bar_close_utc'] = None
                elif index == 123:
                    row['quote_observed_utc'] = iso(START + index * 3600000 + 60000)
                elif index == 124:
                    row['entry_quality_score'] = float('nan')
                save_observation(root, row)
            # A later observation of an entered signal must not move its score bin.
            later = observation(0)
            later.update(quote_observed_utc=iso(START + BAR_MS), entry_quality_score=20)
            save_observation(root, later)
            with closing(sqlite3.connect(root / 'strategy_research.sqlite3')) as db, db:
                old = dict(position(0), status='OPEN')
                save_attribution(db, old, net_r=-100)
                save_attribution(db, position(0), net_r=-100, model='old-model')
            with patch('strategy_research.fetch_futures_klines') as fetch:
                report = run(root, fetch_market=False, now=NOW)
                again = run(root, fetch_market=False, now=NOW)
                fetch.assert_not_called()
            self.assertEqual(report['position_count'], 125)
            self.assertEqual(len(report['position_attributions']), 125)
            self.assertEqual(report['position_attributions'], again['position_attributions'])
            calibration = json.loads((root / 'entry_quality_calibration.json').read_text())
            bucket = next(b for b in calibration['bins'] if b['score_low'] == 80)
            self.assertEqual(bucket['n'], 120)
            self.assertEqual(bucket['expected_net_r'], 1)
            self.assertTrue(bucket['calibrated'])
            self.assertEqual(sum(b['n'] for b in calibration['bins']), 120)

    def test_stale_snapshot_is_not_used_when_current_attribution_is_missing(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            seed_positions(root, 1, cached=False)
            with closing(sqlite3.connect(root / 'strategy_research.sqlite3')) as db, db:
                save_attribution(db, dict(position(0), last_price=99.))
            report = run(root, fetch_market=False, now=NOW)
            self.assertEqual(report['position_attributions'], [])
            self.assertEqual(report['failures_or_pending']['POSITION_FETCH_DEFERRED'], 1)

    def test_replay_failures_do_not_starve_positions_and_total_budget_is_50(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            seed_positions(root, 1, cached=False)
            # Older replay failures would previously consume every round's budget.
            for index in range(50):
                row = observation(index)
                row['quote_observed_utc'] = iso(START - (index + 1) * 3600000)
                row['symbol'] = f'FAIL{index}'
                save_observation(root, row)
            calls = []
            def fetch(symbol, *, start_ms, end_ms, server_ms):
                calls.append(symbol)
                if symbol.startswith('FAIL'):
                    raise ValueError('INCOMPLETE_PRICE_PATH')
                return [{'open_time': start_ms, 'close_time': end_ms - 1,
                         'open': 100., 'high': 101., 'low': 99., 'close': 100.}]
            with patch('strategy_research.fetch_futures_klines', side_effect=fetch), \
                    patch('strategy_research.fetch_funding_history', return_value=[]):
                first = run(root, now=NOW)
                self.assertEqual(len(calls), 50)
                self.assertNotIn('S0USDT', calls)
                second = run(root, now=NOW)
            self.assertEqual(first['market_items_attempted'], 50)
            self.assertEqual(second['market_items_attempted'], 50)
            self.assertEqual(calls[50], 'S0USDT')
            self.assertEqual(len(second['position_attributions']), 1)
            self.assertEqual(len(calls), 100)

    def test_oldest_uncached_positions_are_processed_first_then_resume(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            seed_positions(root, 105, cached=False)
            calls = []
            def fetch(symbol, *, start_ms, end_ms, server_ms):
                calls.append(symbol)
                return [{'open_time': start_ms, 'close_time': end_ms - 1,
                         'open': 100., 'high': 101., 'low': 99., 'close': 100.}]
            with patch('strategy_research.fetch_futures_klines', side_effect=fetch), \
                    patch('strategy_research.fetch_funding_history', return_value=[]):
                reports = [run(root, now=NOW) for _ in range(3)]
            self.assertEqual(calls, [f'S{i}USDT' for i in range(105)])
            self.assertEqual([r['market_items_attempted'] for r in reports], [50, 50, 5])
            self.assertEqual([len(r['position_attributions']) for r in reports], [50, 100, 105])

    def test_connections_close_on_processing_error(self):
        connections = []
        class Connection(sqlite3.Connection):
            def close(self):
                super().close()
                connections.append(self)
        connect = sqlite3.connect
        def tracked(*args, **kwargs):
            return connect(*args, factory=Connection, **kwargs)
        with tempfile.TemporaryDirectory() as folder, \
                patch('strategy_research.sqlite3.connect', side_effect=tracked), \
                patch('strategy_research.eligible_observations', side_effect=ValueError('bad input')):
            with self.assertRaisesRegex(ValueError, 'bad input'):
                run(Path(folder), fetch_market=False, now=NOW)
        self.assertEqual(len(connections), 2)
        for connection in connections:
            with self.assertRaises(sqlite3.ProgrammingError):
                connection.execute('SELECT 1')
