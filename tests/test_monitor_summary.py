"""Merged Telegram cards preserve screening safety and avoid duplicate symbols."""
import copy
import unittest
from telegram_delivery import build_messages, build_monitor_summary_messages, SAFE_MESSAGE_SIZE
from tests.test_entry_screening import EntryScreeningTests


class MonitorSummaryTests(unittest.TestCase):
    def setUp(self):
        fixture = EntryScreeningTests()
        fixture.setUp()
        self.metadata, self.pending, self.now = fixture.metadata, fixture.pending, fixture.now
        self.report = fixture.report()
        self.symbol = self.report['candidates'][0]['symbol']
        self.watch = {'metadata': self.metadata, 'watchlist': [
            {'symbol': self.symbol, 'setup_label': '強勢回踩',
             'reasons': '收縮 < 放量', 'weaknesses': '合約謹慎'}]}

    def render(self, report=None, watch=None):
        return build_monitor_summary_messages(
            self.report if report is None else report, self.metadata,
            [{'symbol': self.symbol, 'quality_long_pick': 'True'}],
            self.watch if watch is None else watch,
        )

    def test_three_sources_become_one_card_with_escaped_context(self):
        messages = self.render()
        self.assertEqual(len(messages), 1)
        text = messages[0]
        self.assertEqual(text.count(self.symbol), 1)
        for expected in ('符合條件 1', '強勢回踩', '收縮 &lt; 放量', '合約謹慎', '停損', '確認棒', '有效至'):
            self.assertIn(expected, text)

    def test_conflicting_duplicate_prefers_blocked_and_hides_prices(self):
        report = copy.deepcopy(self.report)
        blocked = dict(report['candidates'][0], status='blocked', label='暫不進場', reason='資料已過時')
        report['candidates'].append(blocked)
        text = '\n'.join(self.render(report))
        self.assertEqual(text.count(self.symbol), 1)
        self.assertIn('符合條件 0', text)
        self.assertIn('資料已過時', text)
        self.assertNotIn('停損', text)

    def test_mismatched_watch_is_not_merged(self):
        watch = copy.deepcopy(self.watch)
        watch['metadata']['execution_id'] = 'old'
        text = '\n'.join(self.render(watch=watch))
        self.assertIn('型態觀察資料與本輪不一致', text)
        self.assertNotIn('強勢回踩', text)

    def test_watch_only_has_no_execution_prices(self):
        report = dict(self.report, candidates=[])
        text = '\n'.join(self.render(report))
        self.assertIn('僅觀察 1', text)
        self.assertIn('尚無本輪有效監控計畫', text)
        self.assertNotIn('停損', text)

    def test_many_candidates_split_at_card_boundaries(self):
        report = copy.deepcopy(self.report)
        report['candidates'] = [dict(report['candidates'][0], symbol=f'COIN{i:03d}USDT') for i in range(60)]
        messages = build_monitor_summary_messages(report, self.metadata, [], {})
        self.assertGreater(len(messages), 1)
        for message in messages:
            self.assertLessEqual(len(message), SAFE_MESSAGE_SIZE)
            self.assertEqual(message.count('<b>'), message.count('</b>'))
        joined = '\n'.join(messages)
        for row in report['candidates']:
            self.assertEqual(joined.count(row['symbol']), 1)

    def test_delivery_uses_only_merged_report(self):
        messages = build_messages(self.metadata, [], pending_execution=self.pending,
                                  pre_breakout=self.watch, observed_at=self.now)
        self.assertEqual(len(messages), 2)  # Ranking plus merged monitor report.
        text = '\n'.join(messages)
        for old in ('4 小時多單候選與風控', '4H＋15m 進場篩選清單', '蓄勢與回踩觀察'):
            self.assertNotIn(old, text)
        self.assertIn('4H 候選與進場監控', text)


if __name__ == '__main__':
    unittest.main()
