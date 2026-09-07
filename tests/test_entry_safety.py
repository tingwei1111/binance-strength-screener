import unittest
from datetime import datetime, timezone
from finalize_quality_picks import validate_final_entry, build_execution_plan


class EntrySafetyTests(unittest.TestCase):
    def sample(self):
        now = datetime.now(timezone.utc).isoformat()
        return (dict(simulated_entry_price=100., initial_stop=90., entry_zone_low=99.,
                     entry_zone_high=101., entry_slippage_bps=2., risk_budget_usdt=50.,
                     recommended_notional_usdt=10000., futures_step_size=.1,
                     execution_quote_time_utc=now),
                dict(depth_observed_utc=now, entry_15m_confirmed=True))

    def test_fill_based_budget_includes_costs(self):
        row, derivative = self.sample()
        validate_final_entry(row, derivative)
        self.assertTrue(row['execution_ready'])
        self.assertLessEqual(row['estimated_loss_at_stop_usdt'], 50.)
        self.assertAlmostEqual(row['recommended_notional_usdt'], row['recommended_quantity'] * 100.)

    def test_zone_confirmation_slippage_and_timestamp_gates(self):
        for field, value in [('simulated_entry_price', 110.), ('entry_slippage_bps', 21.),
                             ('execution_quote_time_utc', '2000-01-01T00:00:00Z')]:
            row, derivative = self.sample()
            row[field] = value
            validate_final_entry(row, derivative)
            self.assertFalse(row['execution_ready'])
        row, derivative = self.sample()
        derivative['entry_15m_confirmed'] = False
        validate_final_entry(row, derivative)
        self.assertEqual(row['entry_status'], 'waiting_15m_confirmation')

    def test_multiplier_scales_budget(self):
        row = dict(close=100., ema20=95., ema50=90., atr14=5., regime_multiplier=.5)
        plan = build_execution_plan(row, crowding_multiplier=.5, risk_budget_usdt=100., target_notional_usdt=10000.)
        self.assertEqual(plan['risk_budget_usdt'], 25.)
