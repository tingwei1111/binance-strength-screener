import unittest
from execution_service import Config
from execution_risk import RiskPolicy, stop_compatibility


class MarginModeConfigTests(unittest.TestCase):
    def test_testnet_allows_20x_cross(self):
        c = Config(mode='testnet', leverage=20, margin_type='CROSSED', max_notional_usdt='2000').validate()
        self.assertEqual((c.leverage, c.margin_type), (20, 'CROSSED'))

    def test_testnet_rejects_above_20x(self):
        with self.assertRaises(ValueError):
            Config(mode='testnet', leverage=21).validate()

    def test_paper_stays_capped_at_10x(self):
        with self.assertRaises(ValueError):
            Config(mode='paper', leverage=20).validate()

    def test_live_mode_still_rejected(self):
        with self.assertRaises(ValueError):
            Config(mode='live', leverage=20).validate()

    def test_invalid_margin_type_rejected(self):
        with self.assertRaises(ValueError):
            Config(mode='testnet', margin_type='cross').validate()

    def test_default_margin_type_is_isolated(self):
        self.assertEqual(Config().margin_type, 'ISOLATED')

    def test_stop_rule_at_20x_is_2_5_percent(self):
        self.assertTrue(stop_compatibility('100', '97.5', 20)['stop_rule_pass'])
        self.assertFalse(stop_compatibility('100', '97.4', 20)['stop_rule_pass'])

    def test_risk_policy_accepts_20x(self):
        RiskPolicy(leverage=20, max_notional_usdt='2000').validate()


if __name__ == '__main__':
    unittest.main()
