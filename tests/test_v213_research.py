"""Offline regression coverage for ranked portfolios and intrabar range bounds."""
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from pipeline_utils import STRATEGY_VERSION
from research_nav import identity, portfolio_nav
from strategy_research import BAR_MS, HORIZON_MS, independently_select, replay
from waiting_comparison import comparable_cohorts, connect, observe


class RankedPortfolioTests(unittest.TestCase):
    start = 1788912000000 // BAR_MS * BAR_MS
    end = start + HORIZON_MS + BAR_MS
    # Pin the first ranked contract and also exercise the active release.
    versions = tuple(dict.fromkeys(('2.13.0', STRATEGY_VERSION)))

    def setUp(self):
        self.bars = [dict(open_time=t, close_time=t+BAR_MS-1,
                          open=100., high=101., low=99., close=100.)
                     for t in range(self.start, self.end, BAR_MS)]

    def row(self, symbol='ZZZ', rank=1, version='2.13.0', *, timing=False, offset=0):
        row = dict(candidate_id='cohort:'+symbol, symbol=symbol, strength_rank=rank,
                   simulated_entry_price=100., initial_stop=90., entry_quality_score=80,
                   quote_observed_utc=datetime.fromtimestamp((self.start+offset)/1000, timezone.utc).isoformat(),
                   lifecycle={'strategy_version': version})
        if timing:
            row.update(strategy_version=version, signal_origin='waiting_comparison', mode='IMMEDIATE')
        else:
            row['lifecycle']['signal_id'] = 'signal:'+symbol
        return row

    def portfolios(self, rows):
        results = [replay(r, self.bars, [], self.end) for r in rows]
        selected = independently_select(results, 0)
        data = dict(bars=self.bars, marks=self.bars, funding=[], funding_checked=True, through_ms=self.end)
        nav = portfolio_nav(rows, {identity(r): data for r in rows}, self.end)
        self.assertEqual(nav['status'], 'complete_through_as_of')
        self.assertEqual([(r['symbol'], r.get('strength_rank'), r.get('candidate_id')) for r in selected],
                         [(r['symbol'], r.get('strength_rank'), r.get('candidate_id')) for r in nav['hypotheses']])
        self.assertAlmostEqual(nav['nav_usdt'] - 10000, sum(r['risk_usdt']*r['net_r'] for r in selected))
        return selected

    def test_four_simultaneous_entries_rank_before_symbol_in_both_families(self):
        for version in self.versions:
            for timing in (False, True):
                with self.subTest(version=version, timing=timing):
                    rows = [self.row(s, i, version, timing=timing)
                            for i, s in enumerate(('ZZZ', 'CCC', 'BBB', 'AAA'), 1)]
                    for order in (rows, rows[::-1]):
                        selected = self.portfolios(order)
                        self.assertEqual([(r['symbol'], r['strength_rank']) for r in selected],
                                         [('ZZZ', 1), ('CCC', 2), ('BBB', 3)])

    def test_unknown_ranks_are_last_and_equal_ranks_use_symbol_then_candidate(self):
        for unknown in (None, 0, -1, True, 'N/A', 1.75, float('nan')):
            with self.subTest(rank=unknown):
                rows = [self.row('AAA', unknown), self.row('ZZZ', 3), self.row('YYY', '3'),
                        self.row('XXX', 1)]
                self.assertEqual([r['symbol'] for r in self.portfolios(rows)], ['XXX', 'YYY', 'ZZZ'])
        first, second = self.row(), self.row()
        first.update(candidate_id='B', lifecycle=dict(first['lifecycle'], signal_id='A'))
        second.update(candidate_id='A', lifecycle=dict(second['lifecycle'], signal_id='B'))
        self.assertEqual(self.portfolios([first, second])[0]['candidate_id'], 'A')

    def test_rank_never_displaces_earlier_entry(self):
        rows = [self.row('AAA', 1, offset=1), self.row('BBB', 2), self.row('CCC', 3), self.row('DDD', None)]
        self.assertEqual([r['symbol'] for r in self.portfolios(rows)], ['BBB', 'CCC', 'DDD'])

    def test_legacy_order_and_excursion_values_are_reproducible(self):
        for version in ('2.11.0', '2.12.0'):
            rows = [self.row(s, i, version) for i, s in enumerate(('ZZZ', 'CCC', 'BBB', 'AAA'), 1)]
            self.assertEqual([r['symbol'] for r in self.portfolios(rows)], ['AAA', 'BBB', 'CCC'])
        self.bars[1].update(high=125, low=97, close=124)
        old = replay(self.row(version='2.12.0'), self.bars, [], self.end)
        self.assertTrue(old['excursions_exact'])
        self.assertEqual(old['mfe_r_lower'], 2.5)
        self.assertNotIn('strength_rank', old)

    def test_target_extrema_after_fill_are_not_guaranteed(self):
        self.bars[1].update(high=125, low=97, close=124)
        for version in self.versions:
            trade = self.portfolios([self.row(version=version)])[0]
            self.assertEqual((trade['exit_reason'], trade['gross_r']), ('TARGET_1R', 1.))
            self.assertEqual((trade['mfe_r_lower'], trade['mfe_r_upper']), (1., 2.5))
            self.assertEqual((trade['mae_r_lower'], trade['mae_r_upper']), (.1, .3))
            self.assertFalse(trade['excursions_exact'])
            self.assertFalse(trade['execution_ambiguous'])

    def test_stop_and_ambiguous_exit_exclude_unverified_highs_and_lows(self):
        for high in (105, 125):
            self.bars[1].update(high=high, low=80)
            trade = self.portfolios([self.row()])[0]
            self.assertEqual((trade['exit_reason'], trade['gross_r']), ('STOP', -1.))
            self.assertEqual((trade['mae_r_lower'], trade['mae_r_upper']), (1., 2.))
            self.assertEqual((trade['mfe_r_lower'], trade['mfe_r_upper']), (.1, (high-100)/10))
            self.assertEqual(trade['execution_ambiguous'], high == 125)
            self.assertFalse(trade['excursions_exact'])

    def test_partial_entry_and_exit_in_same_candle(self):
        self.bars[0].update(high=120, low=95)
        trade = self.portfolios([self.row(offset=1000)])[0]
        self.assertTrue(trade['execution_ambiguous'])
        self.assertEqual((trade['mfe_r_lower'], trade['mfe_r_upper']), (1., 2.))
        self.assertEqual((trade['mae_r_lower'], trade['mae_r_upper']), (0., .5))

    def test_time_exit_includes_full_last_candle(self):
        self.bars[-2].update(high=109, low=92)
        trade = self.portfolios([self.row()])[0]
        self.assertEqual(trade['exit_reason'], 'TIME_24H')
        self.assertTrue(trade['excursions_exact'])
        self.assertEqual((trade['mfe_r_lower'], trade['mae_r_lower']), (.9, .8))

    def test_timing_cohort_freezes_rank_before_first_quote(self):
        now = datetime.now(timezone.utc)
        metadata = dict(signal_bar_close_utc=now.isoformat(),
                        versions=dict(strategy_version=STRATEGY_VERSION, strategy_config_hash='a'*64))
        symbol = 'ZZZUSDT'
        row = dict(symbol=symbol, strength_rank=1, initial_stop=90, ema20_slope_atr=1)
        quotes = []
        with tempfile.TemporaryDirectory() as folder, patch('market_snapshot.fetch_json',
                side_effect=lambda url: list(quotes) if 'bookTicker' in url else []):
            root = Path(folder)
            path = root/'binance_strength_ranking.json'
            path.write_text(json.dumps(dict(metadata=metadata, ranking=[row])))
            self.assertEqual(observe(root)['new_entries'], 0)
            quotes.append(dict(symbol=symbol, time=int(now.timestamp()*1000), askPrice=100))
            row['strength_rank'] = 49
            path.write_text(json.dumps(dict(metadata=metadata, ranking=[row])))
            self.assertEqual(observe(root)['new_entries'], 1)
            with closing(connect(root/'waiting_comparison.sqlite3')) as db:
                entry = json.loads(db.execute('SELECT payload FROM entries').fetchone()[0])
            self.assertEqual(entry['strength_rank'], 1)

    def test_wait_for_complete_scan_before_allocating_slots(self):
        for version in self.versions + ('2.12.0',):
            cohorts = {key: dict(available_ms=10, expires_ms=20, strategy_version=version)
                       for key in ('AAA', 'ZZZ')}
            cohorts['prior'] = dict(available_ms=0, expires_ms=10, strategy_version=version)
            entries = {'AAA:IMMEDIATE': {}, 'ZZZ:BREAKOUT': {}}
            mature, blocker = comparable_cohorts(cohorts, entries, {'AAA:IMMEDIATE': {}}, self.end)
            self.assertEqual(blocker['reason'], 'MATURE_LABEL_DATA_MISSING')
            self.assertEqual(mature, {'prior', 'AAA'} if version == '2.12.0' else {'prior'})
            self.assertEqual(comparable_cohorts(cohorts, entries, entries, self.end), (set(cohorts), None))
