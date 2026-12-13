import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import top50_walk_forward as wf
from research_accounting import BAR_MS as BAR, DAY_MS as DAY


class ArchivedValidation(unittest.TestCase):
    def setUp(self):
        self.row = dict(experiment=dict(strategy_version='2.16.0', config_hash='a'),
                        symbol='TESTUSDT', signal_bar_close_utc='1970-01-02T00:00:00Z',
                        simulated_entry_price=100, initial_stop=90, reference_ask=99.9, strength_rank=1)
        bars = [dict(open_time=t, close_time=t+BAR-1, open=100, high=101, low=99, close=100)
                for t in range(DAY+BAR, 2*DAY+2*BAR, BAR)]
        bars[2]['high'] = 121
        self.data = dict(bars=bars, funding=[], input_digest='abc')
        self.at = DAY+BAR

    def test_no_source_has_no_decisions(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            result = wf.refresh_validation(path)
            self.assertFalse(result['can_authorize_execution'])
            self.assertFalse(result['promotion_allowed'])
            self.assertEqual(result['status'], 'collecting')
            self.assertEqual(json.loads((path/'top50_walk_forward.json').read_text())['experiments'], {})
            self.assertFalse(list(path.glob('*.sqlite3')))

    def test_regime_requires_two_known_marks_in_the_same_experiment(self):
        marks = {('2.16.0','a',0): [(100,100)], ('2.16.0','a',DAY): [(self.at+1,102)],
                 ('2.16.0','b',DAY): [(self.at-1,98)]}
        self.assertEqual(wf.regime_at(marks, self.row, self.at), 'unknown')
        self.assertEqual(wf.regime_at(marks, self.row, self.at+1), 'bull')
        for price, expected in ((98, 'bear'), (99, 'sideways')):
            marks['2.16.0','a',DAY] = [(self.at,price)]
            self.assertEqual(wf.regime_at(marks, self.row, self.at), expected)

    def test_paired_same_time_rank_stress_and_maturity(self):
        entries = [(self.at, 'aaa', dict(self.row, strength_rank=4)), (self.at, 'zzz', self.row),
                   (self.at+1, 'not_due', self.row)]
        with patch.object(wf, 'captured_sample', return_value=self.data) as read:
            group = wf.evaluate_group(entries, None, self.at+DAY, {})
        self.assertEqual(read.call_count, 2)
        self.assertEqual(group['counts'], dict(total=3, matched=2, pending=1))
        self.assertEqual([r['signal_id'] for r in group['pairs']], ['zzz','aaa'])
        self.assertEqual(group['validation']['eligible_n'], 1)
        r = group['pairs'][0]
        self.assertAlmostEqual(r['added_entry_slip_r'], .01)
        self.assertAlmostEqual(r['net_1r'], .973)
        self.assertAlmostEqual(r['stress_1r'], .936)
        self.assertGreater(r['net_2r'], r['net_1r'])

    def test_incomplete_data_withholds_metrics_and_ambiguous_pair_dropped(self):
        entries = [(self.at, s, self.row) for s in 'abcd']
        ambiguous = dict(self.data, bars=[dict(self.data['bars'][0], low=89, high=111),
                                         *self.data['bars'][1:]])
        with patch.object(wf, 'captured_sample', side_effect=[self.data, None, ambiguous, ValueError()]):
            group = wf.evaluate_group(entries, None, self.at+DAY, {})
        self.assertEqual(group['counts'], dict(total=4, matched=1, missing=1, ambiguous=1, invalid=1))
        self.assertEqual(group['state'], 'incomplete')
        self.assertIsNone(group['validation'])
        self.assertFalse(group['paired_mean_r'])
