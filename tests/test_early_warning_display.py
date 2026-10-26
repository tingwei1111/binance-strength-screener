"""Display regressions: ticks, priority, freshness and notification pagination."""
import copy
import unittest
from datetime import timedelta
from decimal import Decimal

import early_warning as ew
import early_warning_display as display
from tests import test_early_warning as fixtures


class CompactDisplayTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.EarlyWarningTests()
        self.f.setUp()
        self.now = self.f.now
        self.payload = self.f.payload()
        self.row = self.payload['candidates'][0]
        self.row.update(status='watching', box_top=.10826, structure_floor=.10656,
                        display_price=dict(tick_size=.00001, market='usd_m_futures',
                                           snapshot_utc=self.now.isoformat()))
        self.row['guidance'].update(reference_close=.10824, box_extension_atr=-.02,
                                    preparation_band_low=.10781179,
                                    preparation_band_high=.10826, state='near_box')
        self.row['evidence'] = dict(status='caution',
            obv=dict(status='improving', label='OBV 近 3H 偏多改善', supported=True),
            flow=dict(status='pending', available_bars=1, supported=None),
            room=dict(status='limited', supported=False, resistance=.10868,
                      net_upside_before_funding_pct=.001,
                      rr_to_structure_before_funding=.0005))
        self.formal = dict(source_matches=True, candidates=[])

    def text(self, **kwargs):
        return '\n'.join(ew.messages(self.payload, self.now, formal_report=self.formal, **kwargs))

    def test_five_fields_single_status_and_shared_footer_do_not_mutate_evidence(self):
        before = copy.deepcopy(self.payload)
        text = self.text()
        self.assertEqual(text.count('• '), 5)
        self.assertEqual(text.count('等待啟用後 3 根完整 5m 棒'), 1)
        self.assertEqual(text.count('無 4H 正式計畫'), 1)
        self.assertEqual(text.count('結構低點非正式停損'), 1)
        self.assertIn('0.10781 ～ 0.10826', text)
        self.assertNotIn('0.10781179', text)
        self.assertIn('5m 收盤 0.10824', text)
        self.assertNotIn('現價', text)
        self.assertEqual(before, self.payload)

    def test_badge_uses_unrounded_space_and_negative_zero_stays_explicit(self):
        self.assertIn('⚠️ 空間不足（觀察）</b>', self.text())
        self.assertIn('+0.00%（微正）', self.text())
        self.row['evidence']['room']['net_upside_before_funding_pct'] = -.001
        self.assertIn('❌ 空間無效（研究不符）</b>', self.text())
        self.assertIn('-0.00%（微負）', self.text())

    def test_tick_rounds_to_multiple_and_preserves_symbol_precision(self):
        self.assertEqual(display.price(.10781179, Decimal('.00001')), '0.10781')
        self.assertEqual(display.price(.00764225, Decimal('.000001')), '0.007642')
        self.assertEqual(display.price(.107829, Decimal('.00005')), '0.10785')
        self.assertEqual(display.price(1.25, Decimal('.1')), '1.3')
        self.assertEqual(display.price(12.6, Decimal('5')), '15')

    def test_missing_stale_future_invalid_ticks_are_not_claimed_verified(self):
        for tick in (None, 0, -1, 'nan'):
            self.row['display_price']['tick_size'] = tick
            self.assertIn('合約 Tick 未核對', self.text())
            self.assertIn('5m 收盤 約 ', self.text())
        self.row['display_price']['tick_size'] = .00001
        for age in (-1, display.TICK_MAX_AGE+1):
            self.row['display_price']['snapshot_utc'] = (self.now-timedelta(seconds=age)).isoformat()
            self.assertIn('合約 Tick 未核對', self.text())

    def test_collected_tick_uses_futures_price_filter_and_snapshot(self):
        universe = dict(metadata=dict(snapshot_utc=self.now.isoformat()), symbols=[dict(
            symbol='TESTUSDT', futures_tick_size=.00001, spot_tick_size=.000001,
            futures_status='TRADING', contract_type='PERPETUAL')])
        meta = display.price_metadata(universe, self.now)
        self.assertEqual(meta['TESTUSDT']['tick_size'], .00001)
        self.row['display_price'] = None
        self.assertIn('5m 收盤 0.10824', self.text(price_metadata=meta))
        self.assertNotIn('合約 Tick 未核對', self.text(price_metadata=meta))
        self.assertEqual(display.price_metadata(universe, self.now+timedelta(hours=6)), {})

    def test_stale_and_expired_rows_hide_price_and_old_assessment(self):
        for elapsed, label in ((6, '資料待更新'), (60, '觀察已到期')):
            text = '\n'.join(ew.messages(self.payload, self.now+timedelta(minutes=elapsed)))
            self.assertIn(label, text)
            self.assertNotIn('• 價位', text)
            self.assertNotIn('空間不足（觀察）', text)

    def test_unknown_room_and_extended_location_remain_visible(self):
        self.row['evidence']['room'] = dict(status='unknown', label='上方阻力未知')
        self.assertIn('研究資料待補', self.text())
        self.assertIn('阻力與空間：上方阻力未知', self.text())
        self.row['guidance']['state'] = 'extended'
        self.assertIn('已延伸（暫不追價）', self.text())
        self.row['evidence']['room'] = dict(status='limited', net_upside_before_funding_pct=-1)
        self.assertIn('空間無效', self.text())
        self.assertIn('已超上緣 0.5 ATR，暫不追價', self.text())

    def test_ready_flow_keeps_buying_structure_and_close_direction(self):
        self.row['evidence']['flow'] = dict(status='mixed', weighted_buy_ratio=.61,
            positive_bars=3, higher_low_steps=2, price_up=False)
        text = self.text()
        self.assertNotIn('等待啟用後', text)
        self.assertIn('買量', text)
        self.assertIn('61.00%／偏買 3/3／低點墊高 2/2／收盤未上移', text)
        self.assertEqual(text.count('• '), 5)

    def test_selected_rows_preserve_global_counts_and_split_keeps_each_symbol(self):
        self.payload['candidates'] = [dict(copy.deepcopy(self.row), symbol=f'X<{i}>USDT',
                                           plan_id=f'plan-{i}') for i in range(70)]
        text = self.text(selected_plan_ids={'plan-1'})
        self.assertIn('1H 蓄勢 70', text)
        self.assertIn('X&lt;1&gt;USDT', text)
        self.assertNotIn('X&lt;2&gt;USDT', text)
        messages = ew.messages(self.payload, self.now, formal_report=self.formal)
        self.assertGreater(len(messages), 1)
        for message in messages:
            self.assertLessEqual(len(message), 3500)
            self.assertEqual(message.count('📌'), 1)
        for i in range(70):
            self.assertEqual('\n'.join(messages).count(f'X&lt;{i}&gt;USDT'), 1)

    def test_formal_confirmation_is_not_inferred_from_early_alignment(self):
        self.row['evidence'].update(status='aligned', room=dict(status='supporting', supported=True))
        self.assertIn('三項線索一致（觀察）', self.text())
        self.assertIn('無 4H 正式計畫', self.text())
        self.assertFalse(self.row['execution_ready'])
        self.formal['candidates'] = [dict(symbol=self.row['symbol'], status='waiting',
                                          reason_code='WAIT_RETEST_AFTER_PIVOT_BREAK')]
        self.assertIn('有 4H 計畫，待突破後 15m 回測', self.text())
        self.formal['source_matches'] = False
        self.assertIn('4H 來源待核對', self.text())


if __name__ == '__main__':
    unittest.main()
