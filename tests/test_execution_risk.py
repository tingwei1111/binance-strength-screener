from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from execution_risk import (RiskPolicy, load_active_risk_policy, preview_candidate,
                            rounded, size_limits, stop_compatibility)


class SharedRiskTests(unittest.TestCase):
    def candidate(self):
        return dict(execution_ready=True, simulated_entry_price='.01441', initial_stop='.01339',
                    entry_zone_low='.01434', entry_zone_high='.01445', futures_tick_size='.00001',
                    futures_step_size='1', max_entry_slippage_bps='20', recommended_quantity='23673',
                    risk_budget_usdt='25', base_notional_cap_usdt='1000')

    def test_exact_guard_boundary_and_maximum_leverage(self):
        self.assertTrue(stop_compatibility('100','95',10)['stop_rule_pass'])
        blocked = stop_compatibility('100','94.999999',10)
        self.assertFalse(blocked['stop_rule_pass'])
        self.assertEqual(blocked['maximum_leverage_by_stop_rule'],9)
        self.assertEqual(stop_compatibility('100','1',1)['maximum_leverage_by_stop_rule'],0)
        self.assertEqual(stop_compatibility('6','5',3)['maximum_leverage_by_stop_rule'],3)
        self.assertEqual(stop_compatibility('18','17',9)['maximum_leverage_by_stop_rule'],9)

    def test_wide_stop_at_lower_leverage_keeps_fee_inclusive_five_dollar_budget(self):
        for leverage in (3,5,10):
            policy = replace(RiskPolicy(),leverage=leverage)
            s = size_limits('100','85',policy=policy,signal_quantity='100',
                            signal_risk_usdt='25',signal_notional_usdt='1000')
            q=rounded(s['quantity_unrounded'],'.001')
            self.assertLessEqual(q*s['risk_unit'],Decimal('5'))
            self.assertLessEqual(q*100/leverage,Decimal('100'))
        self.assertTrue(stop_compatibility('100','85',3)['stop_rule_pass'])
        self.assertFalse(stop_compatibility('100','85',5)['stop_rule_pass'])

    def test_size_math_matches_original_executor_across_caps(self):
        for leverage in (1,3,5,10):
            for limit,stop,qty,budget,cap in [('100','99','100','25','1000'),
                                            ('.005237','.004446','31227','25','163'),
                                            ('300','299','100','.2','12')]:
                policy=replace(RiskPolicy(),leverage=leverage)
                result=size_limits(limit,stop,policy=policy,signal_quantity=qty,
                                   signal_risk_usdt=budget,signal_notional_usdt=cap)
                p,s=Decimal(limit),Decimal(stop)
                unit=p-s+(p+s)*Decimal('5')/10000
                expected=min(Decimal(qty),min(Decimal('5'),Decimal(budget))/unit,
                             min(Decimal('1000'),Decimal(cap),Decimal('100')*leverage)/p)
                self.assertEqual(result['quantity_unrounded'],expected)

    def test_preview_preserves_research_and_never_authorizes(self):
        candidate=self.candidate(); before=deepcopy(candidate)
        preview=preview_candidate(candidate,policy=RiskPolicy(),quote={'askPrice':'.01441'})
        self.assertEqual(candidate,before)
        self.assertEqual(preview['reason'],'STOP_TOO_FAR_FOR_LEVERAGE')
        self.assertTrue(preview['research_ready'])
        self.assertEqual(preview['risk_cap_usdt'],'5')
        self.assertFalse(preview['can_authorize_execution'])
        self.assertTrue(preview['scenarios'][0]['stop_rule_pass'])
        self.assertFalse(preview['scenarios'][0]['can_authorize_execution'])
        self.assertLessEqual(Decimal(preview['estimated_loss_with_fees_usdt']),5)

    def test_outside_zone_is_reported_not_hidden_as_missing_inputs(self):
        result=preview_candidate(self.candidate(),policy=RiskPolicy(),quote={'askPrice':'.02'})
        self.assertEqual(result['status'],'blocked')
        self.assertIn('PRICE_OUTSIDE_ENTRY_ZONE',result['reasons'])

    def test_invalid_inputs_never_pass(self):
        for value in ('NaN','Infinity',True,None):
            result=preview_candidate({**self.candidate(),'initial_stop':value},policy=RiskPolicy())
            self.assertEqual(result['status'],'unavailable')
            self.assertFalse(result['can_authorize_execution'])
        result=preview_candidate(self.candidate(),policy=None)
        self.assertEqual(result['reason'],'ACTIVE_EXECUTOR_POLICY_UNAVAILABLE')

    def test_missing_and_stale_active_policy_are_unavailable(self):
        now=datetime(2026,10,28,tzinfo=timezone.utc)
        with TemporaryDirectory() as tmp:
            self.assertIsNone(load_active_risk_policy(tmp,now=now)[0])
            path=Path(tmp)/'execution/status.json';path.parent.mkdir()
            value={'as_of':now.isoformat(),'mode':'testnet','config':asdict(RiskPolicy())}
            path.write_text(json.dumps(value))
            self.assertEqual(load_active_risk_policy(tmp,now=now)[0],RiskPolicy())
            self.assertIsNone(load_active_risk_policy(tmp,now=now+timedelta(seconds=121))[0])
            value['config']['max_risk_usdt']='25';path.write_text(json.dumps(value))
            self.assertIsNone(load_active_risk_policy(tmp,now=now)[0])
            for invalid in (None, 123, [], {}):
                value['as_of']=invalid;path.write_text(json.dumps(value))
                self.assertIsNone(load_active_risk_policy(tmp,now=now)[0])

    def test_active_testnet_preview_uses_session_equity_and_stop_slippage(self):
        now = datetime.now(timezone.utc)
        config = {**asdict(RiskPolicy()), 'mode': 'testnet', 'leverage': 4, 'max_risk_usdt': '1',
                  'simulated_capital_usdt': '100', 'session_started_at': now.isoformat()}
        state = {'as_of': now.isoformat(), 'mode': 'testnet', 'config': config,
                 'session_pnl': {'realized_balance_usdt': '88'}}
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'execution/status.json'
            path.parent.mkdir()
            path.write_text(json.dumps(state))
            policy, source = load_active_risk_policy(directory, now=now)
            self.assertEqual(Decimal(policy.max_margin_usdt), 80)
            self.assertEqual(Decimal(policy.stop_slippage_bps), 15)
            self.assertEqual(RiskPolicy.from_mapping(source['config']), policy)
            state['session_pnl']['realized_balance_usdt'] = None
            path.write_text(json.dumps(state))
            self.assertIsNone(load_active_risk_policy(directory, now=now)[0])


if __name__ == '__main__':
    unittest.main()
