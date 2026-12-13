"""Deterministic, synthetic tests. No customer archives are required."""
import unittest
from scripts import verify_exits as v


class TestExits(unittest.TestCase):
    def test_resample_uses_whole_weeks(self):
        rows = []
        for week, gain in [('a', 1), ('a', 1), ('b', -1)]:
            rows.append(dict(week=week, **{
                '1R': dict(net_r=0, fees_r=0, exit_slippage_r=0),
                '2R': dict(net_r=gain, fees_r=0, exit_slippage_r=0),
            }))
        intervals, count = v.resample(rows, ['1R', '2R'])
        self.assertEqual(count, 4)
        self.assertEqual(intervals['2R'], [-1, 1])
        self.assertEqual(v.resample(rows[:2], ['1R', '2R']), (None, 0))

    def test_higher_costs_preserve_funding(self):
        row = {'1R': dict(net_r=0.80, fees_r=0.05, exit_slippage_r=0.10)}
        self.assertAlmostEqual(v.return_at(row, '1R', 2), 0.65)

    def test_partial_trail_and_funding_timing(self):
        # The first high tightens the trail to 110 only from the second bar.
        # A gap down to 107 is a worse exit. Funding at t0 is excluded,
        # at t1 is paid on the full size, and at t2 on half the size.
        bars = [dict(open_time=0,open=100,high=120,low=99),
                dict(open_time=v.BAR,open=107,high=111,low=104)]
        events=[dict(fundingTime=t,markPrice=100,fundingRate='0.001') for t in (0,v.BAR,2*v.BAR)]
        truth=dict(gross_r=.85,fees_r=.010425,exit_slippage_r=.016275,funding_r=.015,net_r=.8083,
                   execution_ambiguous=False,legs=[
                        dict(exit_ms=v.BAR,price=110,fraction=.5),
                        dict(exit_ms=2*v.BAR,price=107,fraction=.5)])
        trade=dict(entry_ms=0,entry_price=100,initial_stop=90,policies={'half_trail':truth})
        r=v.replay(trade,bars,events,'half_trail')
        self.assertAlmostEqual(r['net_r'],.8083)
        self.assertAlmostEqual(r['funding_r'],.015)


if __name__ == '__main__':
    unittest.main()
