"""Regression coverage for mode selection, price alignment and unchanged gates."""
import copy
from datetime import datetime, timedelta, timezone
import unittest

from entry_timing import ENTRY_PLAN_VERSION, format_timing_notification, trigger
from pending_execution import arm_candidates, evaluate_pending_candidate
from strategy_diagnostics import build_entry_screening
from telegram_delivery import build_monitor_summary_messages


class TimingV210Tests(unittest.TestCase):
    origin = datetime(2026, 9, 11, tzinfo=timezone.utc)

    def arm(self, **overrides):
        source = dict(symbol='TESTUSDT', strength_rank=1, long_candidate=True,
            quality_contract_risk_pass=True, execution_state='normal', execution_ready=False,
            entry_status='waiting_15m_confirmation', recommended_notional_usdt=1000.,
            entry_zone_low=99., entry_zone_high=101., initial_stop=90.,
            close=100., ema20=98., atr14=4., ema20_slope_atr=.1, four_hour_uptrend=True,
            trade_setup='volume_breakout', prior_high_20=99., vcp_contraction_ratio=2.,
            volume_dryup_ratio=3., futures_tick_size=.01, futures_step_size=.1, risk_budget_usdt=50.)
        source.update(overrides)
        self.metadata = dict(execution_id='v210-test', market_regime={'state':'risk_on'},
            signal_bar_close_utc=(self.origin-timedelta(milliseconds=1)).isoformat(),
            versions={'strategy_version':'2.10.0', 'strategy_config_hash':'new-config'})
        pending = arm_candidates(self.metadata, [source], armed_at=self.origin+timedelta(seconds=1))
        return pending['candidates'][0]

    def candles(self):
        def bar(i, high=101., low=99., close=100.):
            start = int(self.origin.timestamp()*1000)+i*900000
            return [start, 100., high, low, close, 10., start+899999]
        return [bar(i) for i in range(-20,2)] + [bar(2,103.),bar(3,102.),
            bar(4,105.,102.,104.),bar(5,104.,103.,103.2)]

    def evaluate(self, row, minutes=90, price=103.2, depth=None):
        self.now = self.origin+timedelta(minutes=minutes,seconds=20)
        return evaluate_pending_candidate(row, quote={'askPrice':price,'bidPrice':price-.01},
            depth=depth or {'asks':[[price,10000]],'bids':[[price-.01,10000]]},
            candles=self.candles(), observed_at=self.now)

    def verified_report(self, row):
        row.update(market_event_time=self.now.isoformat(), received_at=self.now.isoformat(),
                   decision_at=self.now.isoformat(), execution_quote_valid=True)
        payload = dict(self.metadata, candidates=[row], checked_utc=self.now.isoformat())
        return build_entry_screening(self.metadata, payload, observed_at=self.now)

    def test_publication_accepts_new_armed_states_and_rejects_ready(self):
        from run_daily_pipeline import valid_initial_pending_candidate
        for row in (self.arm(), self.arm(four_hour_uptrend=False),
                    self.arm(signal_origin='pre_breakout', vcp_contraction_ratio=.8, volume_dryup_ratio=.7)):
            self.assertTrue(valid_initial_pending_candidate(row))
            self.assertFalse(valid_initial_pending_candidate(dict(row, execution_ready=True)))
            self.assertFalse(valid_initial_pending_candidate(dict(row, status='READY')))
            self.assertFalse(valid_initial_pending_candidate(dict(row, strength_rank=51)))
        row = self.arm()
        row['timing_plan']['prepared_pullback'] = False
        self.assertFalse(valid_initial_pending_candidate(row))
        legacy = dict(status='PENDING', entry_status='waiting_entry_zone', strength_rank=1)
        self.assertTrue(valid_initial_pending_candidate(legacy))
        self.assertFalse(valid_initial_pending_candidate(dict(legacy, entry_status='waiting_timing_trigger')))

    def test_already_broken_strength_uses_prepared_pullback(self):
        row = self.arm()
        self.assertEqual(row['timing_plan']['timing_version'], ENTRY_PLAN_VERSION)
        self.assertFalse(row['timing_plan']['prepared_breakout'])
        self.assertEqual(row['timing_plan']['entry_mode'], 'PULLBACK')
        self.assertEqual(row['lifecycle']['entry_mode'], 'PULLBACK')
        self.assertEqual(row['timing_plan']['setup_route'], 'post_breakout_pullback')

    def test_pre_breakout_keeps_compression_mode_and_fixed_zone(self):
        row = self.arm(signal_origin='pre_breakout', vcp_contraction_ratio=.8, volume_dryup_ratio=.7)
        self.assertEqual(row['timing_plan']['entry_mode'], 'BREAKOUT')
        self.assertEqual(row['timing_plan']['zone_policy'], 'fixed_breakout_zone')

    def test_unprepared_is_only_observing_and_expiry_still_applies(self):
        row = self.arm(four_hour_uptrend=False)
        self.assertEqual(row['status'], 'OBSERVING')
        result = self.evaluate(row)
        report = self.verified_report(result)
        self.assertEqual(report['counts']['observing'], 1)
        text = '\n'.join(build_monitor_summary_messages(report, self.metadata, [], {}))
        self.assertIn('僅觀察 1',text)
        self.assertNotIn('尚未完成首次',text)
        self.assertFalse(result['execution_ready'])
        self.assertEqual(self.evaluate(row,minutes=241)['status'],'EXPIRED')

    def test_closed_breakout_locks_zone_before_retest_with_original_stop(self):
        source = self.arm()
        before = self.evaluate(source, minutes=60)
        self.assertNotIn('entry_zone_revision',before)
        broken = self.evaluate(source,minutes=75,price=104.)
        self.assertFalse(broken['execution_ready'])
        self.assertEqual((broken['entry_zone_low'],broken['entry_zone_high']),(103.,103.6))
        self.assertEqual(broken['initial_stop'],90.)
        result = self.evaluate(broken)
        self.assertEqual(result['entry_zone_revision'],broken['entry_zone_revision'])
        self.assertEqual(result['status'],'READY')
        self.assertLessEqual(result['estimated_loss_at_stop_usdt'],50.)
        self.assertEqual(self.verified_report(result)['counts']['ready'],1)
        self.assertEqual(source['entry_zone_high'],101.)
        self.assertEqual(source['timing_plan']['entry_zone_high'],101.)
        rendered = format_timing_notification(result,observed_at=self.now,source_matches=True)
        self.assertIn('回測進場區間',rendered)
        self.assertIn('價位已鎖定',rendered)

    def test_current_price_cannot_move_zone_to_chase(self):
        broken = self.evaluate(self.arm(),minutes=75,price=104.)
        result = self.evaluate(broken,price=105.)
        self.assertEqual(result['entry_zone_revision'],broken['entry_zone_revision'])
        self.assertFalse(result['execution_ready'])
        self.assertEqual(result['entry_zone_high'],103.6)

    def test_corrupted_zone_receipt_is_blocked(self):
        row = self.evaluate(self.arm())
        report = self.verified_report(row)
        self.assertEqual(report['counts']['ready'],1)
        row['entry_zone_revision']['entry_zone_high'] = 110.
        report = self.verified_report(row)
        self.assertEqual(report['counts']['ready'],0)
        self.assertEqual(report['candidates'][0]['reason_code'],'TIMING_ZONE_UNVERIFIED')

    def test_mode_and_stop_cannot_be_switched_after_creation(self):
        row = self.arm()
        row['lifecycle']['entry_mode']='BREAKOUT'
        self.assertFalse(self.evaluate(row)['execution_ready'])
        row = self.arm(); row['initial_stop']=95.
        with self.assertRaisesRegex(ValueError,'ORIGINAL_STOP_CHANGED'):
            self.evaluate(row)

    def test_old_version_keeps_original_rules(self):
        row = self.arm()
        plan = row['timing_plan']
        plan['timing_version']='timing-v1'
        row['lifecycle']['entry_mode']='PULLBACK'
        result = self.evaluate(row)
        self.assertTrue(result['timing_trigger']['ready'])
        self.assertFalse(result['execution_ready'])
        self.assertEqual(result['entry_zone_high'],101.)
        self.assertNotIn('entry_zone_revision',result)

    def test_unclosed_retest_cannot_grant_entry(self):
        row = self.arm()
        bars = self.candles()
        before_close = int(self.origin.timestamp()*1000)+90*60000-2
        self.assertFalse(trigger(row['timing_plan'],bars,before_close,'PULLBACK')['ready'])

    def test_zone_rounding_does_not_widen_retest_tolerance(self):
        row = self.arm(futures_tick_size=.25,atr14=4.2)
        result = self.evaluate(row)
        self.assertEqual(result['entry_zone_low'],103.)
        self.assertEqual(result['entry_zone_high'],103.5)
        self.assertLessEqual(result['entry_zone_high'],103.+.15*4.2)

    def test_slippage_and_margin_remain_required_after_zone_alignment(self):
        row = self.arm()
        depth={'asks':[[103.2,.01],[103.5,10000]],'bids':[[103.19,10000]]}
        self.assertFalse(self.evaluate(row,depth=depth)['execution_ready'])
        row=self.arm(assumed_leverage=20.)
        self.assertFalse(self.evaluate(row)['execution_ready'])

    def test_sma3_research_uses_closed_bars_and_is_not_a_production_plan(self):
        from scripts.compare_entry_variants import sma3_candidate
        row=self.arm(); at=self.origin+timedelta(minutes=75,seconds=20)
        kwargs=dict(quote={'askPrice':100.,'bidPrice':99.99},
                    depth={'asks':[[100.,10000]],'bids':[[99.99,10000]]},observed_at=at)
        bars=self.candles()
        result=sma3_candidate(row,candles=bars,**kwargs)
        self.assertTrue(result['execution_ready'])
        self.assertNotIn('timing_plan',result)
        self.assertTrue(result['sma3_hypothesis']['research_only'])
        self.assertEqual(result['initial_stop'],row['initial_stop'])
        bars[-1][4]=1_000_000  # This candle has not closed at 75 minutes.
        changed=sma3_candidate(row,candles=bars,**kwargs)
        self.assertEqual(result['sma3_hypothesis'],changed['sma3_hypothesis'])

    def test_sma3_below_does_not_prove_price_has_reversed(self):
        from scripts.compare_entry_variants import sma3_candidate
        row=self.arm(); bars=self.candles(); at=self.origin+timedelta(minutes=90,seconds=20)
        for bar,close in zip(bars[-3:],[102.,101.,100.]):
            bar[2],bar[3],bar[4]=103.,99.,close
        result=sma3_candidate(row,quote={'askPrice':100.,'bidPrice':99.99},
            depth={'asks':[[100.,10000]],'bids':[[99.99,10000]]},candles=bars,observed_at=at)
        self.assertTrue(result['execution_ready'])
        self.assertEqual(result['sma3_hypothesis']['value'],101.)

    def test_sma3_research_preserves_structure_invalidation(self):
        from scripts.compare_entry_variants import sma3_candidate
        row=self.arm(); bars=self.candles();bars[-1][3]=89.
        result=sma3_candidate(row,quote={'askPrice':100.,'bidPrice':99.99},
            depth={'asks':[[100.,10000]],'bids':[[99.99,10000]]},candles=bars,
            observed_at=self.origin+timedelta(minutes=90,seconds=20))
        self.assertEqual(result['status'],'REJECTED')


if __name__ == '__main__':
    unittest.main()
