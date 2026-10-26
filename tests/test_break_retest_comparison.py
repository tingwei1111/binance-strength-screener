import unittest
from scripts.compare_break_retest import signals, scenario_entry, outcome, BAR


def bar(i, high=101, low=99, close=100):
    return [i*900000,100,high,low,close,10,(i+1)*900000-1]


class PairedTimingTests(unittest.TestCase):
    def plan(self):
        return dict(timing_version='timing-v2',entry_mode='PULLBACK',prepared_pullback=True,
                    timing_start_ms=0,initial_stop=90,atr14=20,entry_zone_low=98,
                    entry_zone_high=101,futures_tick_size=.01)

    def test_only_the_wait_changes_and_forming_bars_do_not_count(self):
        bars=[bar(0),bar(1,high=103),bar(2,high=102),bar(3,high=105,low=102,close=104)]
        flags,decision=signals(self.plan(),bars,4*900000)
        self.assertEqual(flags,{'break_now':True,'wait_retest':False})
        self.assertEqual(decision['trigger_price'],103)
        bars.append(bar(4,high=104,low=103,close=103.5))
        self.assertEqual(signals(self.plan(),bars,5*900000)[0],{'break_now':False,'wait_retest':True})
        self.assertFalse(signals(self.plan(),bars,4*900000+100)[0]['wait_retest'])

    def test_zone_risk_cap_and_costs_are_common(self):
        row=dict(timing_plan=self.plan(),initial_stop=90,risk_budget_usdt=25,
                 base_notional_cap_usdt=1000,futures_step_size=.01)
        timing=dict(trigger_price=103,breakout_bar_close_ms=3599999)
        entry,error=scenario_entry(row,timing,3600000,104)
        self.assertIsNone(error)
        self.assertLessEqual(entry['estimated_stop_loss'],25)
        self.assertLessEqual(entry['notional'],1000)
        self.assertEqual(entry['stop'],90)
        self.assertEqual(scenario_entry(row,timing,3600000,110)[1],'outside_common_zone')

    def test_pending_missing_and_ambiguous_are_not_zero_returns(self):
        entry=dict(entry_ms=0,fill=100,stop=99,quantity=1,risk_budget=1)
        self.assertEqual(outcome(entry,[],[],1,1)['status'],'pending_horizon')
        self.assertEqual(outcome(entry,[],[],1,3600000)['status'],'missing_data')
        bars=[dict(open_time=i*BAR,close_time=(i+1)*BAR-1,open=100,high=103,low=98,close=100) for i in range(12)]
        self.assertEqual(outcome(entry,bars,[],1,3600000)['status'],'ambiguous')

    def test_cost_arithmetic_and_stop_gap(self):
        entry=dict(entry_ms=0,fill=100,stop=90,quantity=1,risk_budget=10)
        bars=[dict(open_time=i*BAR,close_time=(i+1)*BAR-1,open=100,high=101,low=99,close=100) for i in range(12)]
        label=outcome(entry,bars,[],1,3600000)
        self.assertAlmostEqual(label['net_pnl_usdt'],-.15-(100+99.85)*.0005)
        bars[1].update(open=80,high=85,low=75,close=81)
        label=outcome(entry,bars,[],1,3600000)
        self.assertEqual(label['exit_reason'],'stop')
        self.assertAlmostEqual(label['exit_fill'],80*.9985)
