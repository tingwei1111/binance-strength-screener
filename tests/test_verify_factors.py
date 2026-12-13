"""Offline determinism and direction tests with synthetic data."""
import unittest
from scripts import verify_factors as vf

class Checks(unittest.TestCase):
    def test_delayed_funding_and_fee(self):
        def fill(at,close,funding):
            return dict(entry_price=100, exit_price=close, bid=100, ask=100, entry_slippage_bps=0,
                 exit_slippage_bps=100, symbol='BTC',run_id='run',fee_bps=10,
                 exit_time_utc=at,entry_time_utc='2026-10-26T00:00:00Z',
                 gross_return_pct=close-100, net_return_pct=close-100-funding-0.1,
                 funding_cost_pct=funding, execution_model_version='x',cost_model='y')
        a=fill('2026-10-26T04:00:00Z',99,0.15)
        b=fill('2026-10-27T00:00:00Z',108.9,0.20)
        self.assertAlmostEqual(vf.delayed(a,b,vf.fr._time('2026-10-26T00:05:00Z')),8.75)
        with self.assertRaises(ValueError):
            vf.delayed(a,b,vf.fr._time(a['exit_time_utc']))
        with self.assertRaises(ValueError):
            vf.check_cost(dict(b,net_return_pct=9))
    def test_oi_exclusion_with_tie(self):
        rows=[dict(symbol=str(i),net_return_pct=i) for i in range(21)]
        snaps={str(i):{'oi':min(i,11)} for i in range(21)}
        deltas=vf.excluding_one(rows,snaps,'oi')
        self.assertAlmostEqual(deltas['20'],-1.0)
        self.assertEqual(len(deltas),10)
        snaps['10']['oi']=11
        self.assertAlmostEqual(vf.excluding_one(rows,snaps,'oi')['20'],-.5)
    def test_cutoff_purges_not_yet_resolved(self):
        one=vf.timedelta(days=1)
        self.assertEqual(vf.split(vf.CUT-one,vf.CUT),'purged')
        self.assertEqual(vf.split(vf.CUT-one-one,vf.CUT-one),'before')
        self.assertEqual(vf.split(vf.CUT,vf.CUT+one),'after')

if __name__=='__main__':
    unittest.main()
