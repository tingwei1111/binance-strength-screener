import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from entry_timing import (
    CURRENT_ENTRY_PLAN_VERSION, _notify_changes, format_timing_notification,
    notification_verdict, zone_revision,
)

class NotificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.state_path = self.directory / 'timing_notification_state.json'
        config = patch('telegram_delivery.read_config', return_value={'bot_token': 'test', 'chat_id': 1})
        client = patch('telegram_delivery.TelegramClient')
        config.start()
        self.addCleanup(config.stop)
        self.send = client.start().return_value.send_html
        self.addCleanup(client.stop)
        self.row = dict(symbol='NEARUSDT', plan_id='plan', timing_plan={'version':1},
                        status='PENDING', entry_status='waiting_timing_trigger',
                        last_checked_utc=datetime.now(timezone.utc).isoformat(),
                        timing_trigger={'reason':'WAIT_RETEST_AFTER_PIVOT_BREAK','trigger_price':2.5},
                        reference_ask=2.52, entry_zone_low=2.4, entry_zone_high=2.55,
                        initial_stop=2.2, expires_utc='2026-09-10T03:59:59Z')

    def check(self):
        _notify_changes(self.directory, {
            'execution_id': 'test-run',
            'signal_bar_close_utc': self.row.get('signal_bar_close_utc'),
            'candidates': [self.row],
        })

    def unlocked_pullback(self):
        now = datetime.now(timezone.utc)
        self.row.update(
            signal_bar_close_utc=(now - timedelta(hours=1)).isoformat(),
            armed_utc=(now - timedelta(minutes=55)).isoformat(),
            expires_utc=(now + timedelta(hours=3)).isoformat(),
            market_regime_state='risk_on',
            timing_plan=dict(timing_version=CURRENT_ENTRY_PLAN_VERSION,
                             zone_policy='confirmed_pivot_retest', entry_mode='PULLBACK'),
            timing_trigger={'reason': 'WAIT_PULLBACK_PIVOT_BREAK', 'trigger_price': None},
        )

    def test_first_check_and_cancellation_without_hourly_resends(self):
        self.unlocked_pullback()
        self.check()
        self.check()
        self.send.assert_called_once()
        state = json.loads(self.state_path.read_text())
        state['plan']['sent_at'] = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        self.state_path.write_text(json.dumps(state))
        self.check()
        self.send.assert_called_once()

        self.row.update(status='REJECTED')
        self.row['timing_trigger']['reason'] = 'STRUCTURE_INVALIDATED'
        self.check()
        self.check()
        self.assertEqual(self.send.call_count, 2)
        self.assertIn('最低價曾觸及', self.send.call_args.args[1])

    def test_price_facts_and_specific_waiting_stage(self):
        text=format_timing_notification(self.row)
        for value in ('已突破，等待回測確認','2.52','2.4–2.55','2.2','2.5','接下來','快照'):
            self.assertIn(value,text)
        self.assertNotIn('符合觀察條件',text)

    def test_failed_send_is_retried(self):
        self.send.side_effect = [RuntimeError('offline'), None]
        with self.assertRaises(RuntimeError):
            self.check()
        self.assertFalse(self.state_path.exists())
        self.check()
        self.assertEqual(self.send.call_count, 2)

    def test_confirmed_pattern_above_original_zone_is_explicitly_blocked(self):
        row = dict(self.row, reference_ask=0.09217, entry_zone_high=0.0893,
                   entry_zone_low=0.08774, entry_status='wait_entry_zone',
                   timing_trigger={'reason':'PULLBACK_RETEST_CONFIRMED', 'ready':True,
                                   'trigger_price':0.0913})
        text = format_timing_notification(row)
        for expected in ('回測成立，但超出計畫價位', '3.21%', '高於原進場上限', '原計畫不接受目前價位'):
            self.assertIn(expected, text)
        self.assertNotIn('尚待其他條件', text)
        row['status'] = 'EXPIRED'
        self.assertIn('本輪計畫已到期', format_timing_notification(row))
        self.assertNotIn('回測成立，但超出計畫價位', format_timing_notification(row))

    def test_unknown_pivot_explains_missing_evidence_without_inventing_price(self):
        row = dict(self.row, symbol='DOTUSDT', reference_ask=1.1164,
                   entry_zone_low=1.1032, entry_zone_high=1.1226, initial_stop=1.0647,
                   timing_plan={'atr14':0.0385714286},
                   timing_trigger={'reason':'WAIT_PULLBACK_PIVOT_BREAK','trigger_price':None})
        text = format_timing_notification(row)
        for expected in ('等待局部高點形成', '突破價尚未確認', '連續 3 根已收盤',
                         '最高價須高於左右兩根', '1.1032–1.1226', '1.0647'):
            self.assertIn(expected, text)
        self.assertNotIn('突破已確認局部高點', text)
        self.assertNotIn('觸發／回測參考：', text)
        self.assertNotIn('或收斂箱頂', text)
        self.assertLessEqual(len(text), 4096)

    def test_known_pivot_lists_exact_retest_rules_without_moving_entry_zone(self):
        row = dict(self.row, timing_plan={'atr14':2},
                   timing_trigger={'reason':'WAIT_RETEST_AFTER_PIVOT_BREAK','trigger_price':103})
        text = format_timing_notification(row)
        self.assertIn('最低價須 ≤ 103.3', text)
        self.assertIn('收盤價須 ≥ 103', text)
        self.assertIn('實際成交估價仍須在 2.4–2.55', text)
        self.assertIn('尚未收盤不算確認', text)

    def test_new_and_changed_pivot_notify_even_without_an_entry_zone(self):
        self.unlocked_pullback()
        self.check()
        self.assertIn('等待局部高點形成', self.send.call_args.args[1].splitlines()[0])
        for expected_count, pivot in ((2, 2.5), (3, 2.6)):
            self.row['timing_trigger']['trigger_price'] = pivot
            self.check()
            self.check()
            self.assertEqual(self.send.call_count, expected_count)
            self.assertIn(f'等待收盤突破局部高點 {pivot}', self.send.call_args.args[1].splitlines()[0])
            self.assertIn(f'收盤價高於局部高點 {pivot}', self.send.call_args.args[1])

    def test_unlocked_pullback_suppresses_only_equivalent_waits(self):
        self.unlocked_pullback()
        self.check()
        for status in ('wait_entry_zone', 'waiting_timing_trigger', 'wait_entry_zone'):
            self.row['entry_status'] = status
            self.check()
        self.send.assert_called_once()

        for expected_count, status in enumerate(
            ('waiting_liquidity', 'wait_entry_zone', 'waiting_data', 'waiting_timing_trigger'), 2
        ):
            self.row['entry_status'] = status
            self.check()
            self.check()
            self.assertEqual(self.send.call_count, expected_count, status)

    def test_locked_retest_zone_and_subsequent_price_block_each_notify(self):
        self.unlocked_pullback()
        self.row['timing_trigger'] = {
            'reason': 'WAIT_RETEST_AFTER_PIVOT_BREAK', 'trigger_price': 2.5,
        }
        self.check()
        self.row['entry_zone_revision'] = zone_revision('plan', {
            'version': 'pivot-retest-zone-v1',
            'breakout_bar_close_ms': 1_790_000_000_000, 'trigger_price': 2.5,
            'entry_zone_low': 2.5, 'entry_zone_high': 2.55, 'initial_stop': 2.2,
        })
        self.row['entry_zone_low'] = 2.5
        self.check()
        self.check()
        self.assertEqual(self.send.call_count, 2)
        self.assertIn('回測進場區間', self.send.call_args.args[1])
        self.row.update(reference_ask=2.6, entry_status='wait_entry_zone')
        self.check()
        self.assertEqual(self.send.call_count, 3)
        self.assertIn('高於進場上限', self.send.call_args.args[1])

    def test_fixed_breakout_plan_preserves_price_status_changes(self):
        self.unlocked_pullback()
        self.row['timing_plan'].update(zone_policy='fixed_breakout_zone', entry_mode='BREAKOUT')
        self.row['timing_trigger'] = {'reason': 'WAIT_BOX_BREAKOUT', 'trigger_price': 2.5}
        self.check()
        self.row.update(reference_ask=2.6, entry_status='wait_entry_zone')
        self.check()
        self.assertEqual(self.send.call_count, 2)
        self.assertIn('高於進場上限', self.send.call_args.args[1])

    def test_declining_ready_to_pending_notifies_once(self):
        self.unlocked_pullback()
        self.row['timing_plan'].update(zone_policy='fixed_breakout_zone', entry_mode='BREAKOUT')
        self.row.update(timing_trigger={'reason': 'BOX_BREAKOUT_VOLUME_CONFIRMED', 'trigger_price': 2.5,
                                        'ready': True}, reference_ask=2.6, entry_status='wait_entry_zone')
        self.state_path.write_text(json.dumps({'plan': {
            'state': ['READY', 'BOX_BREAKOUT_VOLUME_CONFIRMED', 'ready', 2.5, None],
            'sent_at': self.row['last_checked_utc'],
        }}))
        self.check()
        self.check()
        self.send.assert_called_once()
        self.assertIn('目前價位不符合', self.send.call_args.args[1].splitlines()[0])

    def test_older_notification_states_migrate_without_resending(self):
        self.unlocked_pullback()
        sent_at = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        previous = ['PENDING', 'WAIT_PULLBACK_PIVOT_BREAK', 'wait_entry_zone', None, None]
        for length in (2, 3, 4, 5):
            with self.subTest(length=length):
                # The earliest format stored just the list, before sent_at was saved.
                record = previous[:length] if length == 2 else {'state': previous[:length], 'sent_at': sent_at}
                self.state_path.write_text(json.dumps({'plan': record}))
                self.check()
                self.check()
                self.send.assert_not_called()
                if length > 2:
                    self.assertEqual(json.loads(self.state_path.read_text())['plan']['sent_at'], sent_at)

    def test_verdict_is_first_and_pattern_confirmation_alone_is_not_positive(self):
        row = dict(self.row, timing_trigger={'reason':'PULLBACK_RETEST_CONFIRMED','ready':True})
        message = format_timing_notification(row)
        self.assertIn('結論：等待，尚未符合進場條件', message.splitlines()[0])
        self.assertNotIn('✅ 結論', message)

    def test_positive_verdict_requires_valid_ready_evidence_and_freshness(self):
        import copy
        from tests import test_entry_screening as fixtures
        fixture = fixtures.EntryScreeningTests()
        fixture.setUp()
        ready = fixture.pending['candidates'][0]
        verdict, _ = notification_verdict(ready, observed_at=fixture.now, source_matches=True)
        self.assertTrue(verdict.startswith('✅'), verdict)
        for changes in ({'execution_ready':False}, {'execution_quote_valid':False},
                        {'recommended_quantity':0}, {'simulated_entry_price':1e9},
                        {'timing_plan':{'version':1}, 'timing_trigger':{'ready':False}}):
            with self.subTest(changes=changes):
                row = copy.deepcopy(ready)
                row.update(changes)
                verdict, _ = notification_verdict(row, observed_at=fixture.now, source_matches=True)
                self.assertFalse(verdict.startswith('✅'))
        verdict, _ = notification_verdict(ready, observed_at=fixture.now+timedelta(seconds=16), source_matches=True)
        self.assertFalse(verdict.startswith('✅'))
        verdict, _ = notification_verdict(ready, observed_at=fixture.now, source_matches=False)
        self.assertFalse(verdict.startswith('✅'))

    def test_expired_and_rejected_are_cancellation_not_positive_verdicts(self):
        for state in ('EXPIRED','REJECTED'):
            message = format_timing_notification(dict(self.row, status=state))
            self.assertIn('本輪計畫取消', message.splitlines()[0])

    def test_ready_then_outside_zone_describes_entry_not_exit(self):
        import copy
        from tests.test_entry_screening import EntryScreeningTests
        fixture = EntryScreeningTests()
        fixture.setUp()
        row = copy.deepcopy(fixture.pending['candidates'][0])
        ready = format_timing_notification(row, observed_at=fixture.now, source_matches=True)
        self.assertIn('✅ 結論', ready.splitlines()[0])
        self.assertIn('本次進場檢查通過', ready)
        self.assertNotIn('符合觀察條件', ready)
        row.update(status='PENDING', execution_ready=False,
                   entry_status='waiting_timing_trigger',
                   timing_trigger={'reason':'PULLBACK_RETEST_CONFIRMED','ready':True},
                   reference_ask=0.2461, simulated_entry_price=0.2461190527,
                   entry_zone_low=0.2445, entry_zone_high=0.2459, initial_stop=0.2288)
        pending = format_timing_notification(row, observed_at=fixture.now, source_matches=True)
        self.assertIn('🟠 結論：目前價位不符合', pending.splitlines()[0])
        self.assertIn('原因：Ask 0.2461 高於進場上限 0.2459', pending)
        self.assertNotIn('原因：回踩突破後回測已確認', pending)
        self.assertIn('同一計畫最新檢查為準', pending)
        self.assertIn('不是平倉或加碼指令', pending)
        self.assertNotIn('本輪計畫取消', pending)
        self.assertLessEqual(len(pending), 4096)
        # A fill outside the zone still blocks when Ask itself is in range.
        row['reference_ask'] = 0.245
        self.assertIn('成交估價', notification_verdict(
            row, observed_at=fixture.now, source_matches=True)[1])
        # Price detail must not hide failed source/data/risk checks.
        row['execution_quote_valid'] = False
        self.assertIn('執行行情無效', notification_verdict(
            row, observed_at=fixture.now, source_matches=True)[1])
        self.assertIn('不一致', notification_verdict(
            row, observed_at=fixture.now, source_matches=False)[1])
