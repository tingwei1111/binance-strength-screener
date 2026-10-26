"""Offline checks that screening labels cannot broaden execution eligibility."""
import copy
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pending_execution import arm_candidates, evaluate_pending_candidate, watch_pending
from pipeline_utils import STRATEGY_VERSION
from strategy_diagnostics import build_entry_screening
from telegram_delivery import build_entry_screening_messages, MAX_TELEGRAM_TEXT
from tests import test_execution_watcher as watcher_fixture


class EntryScreeningTests(unittest.TestCase):
    now = datetime(2026, 9, 7, 12, 15, 20, tzinfo=timezone.utc)

    def setUp(self):
        self.metadata = {
            'execution_id': 'screening-run',
            'signal_bar_close_utc': '2026-09-07T11:59:59Z',
            'market_regime': {'state': 'risk_on'},
            'versions': {'strategy_version': STRATEGY_VERSION},
        }
        source = watcher_fixture.ExecutionWatcherTests.candidate(
            close=100, atr14=5, long_candidate=True,
            quality_contract_risk_pass=True, execution_state='normal',
        )
        self.pending = arm_candidates(
            self.metadata, [source],
            armed_at=datetime(2026, 9, 7, 12, 0, 5, tzinfo=timezone.utc),
        )
        closed_ms = int((self.now - timedelta(seconds=21)).timestamp() * 1000)
        candles = [
            [0, 99, 100, 98, 99, 10, closed_ms - 900_000],
            [0, 100, 102, 99, 101, 10, closed_ms],
        ]
        candidate = evaluate_pending_candidate(
            self.pending['candidates'][0],
            quote={'askPrice': 100, 'bidPrice': 99.9},
            depth=watcher_fixture.ExecutionWatcherTests().depth(), candles=candles,
            observed_at=self.now,
        )
        candidate.update(
            execution_quote_valid=True, market_event_time=self.now.isoformat(),
            received_at=self.now.isoformat(), decision_at=self.now.isoformat(),
            confirmation_bar_close_utc=(self.now - timedelta(seconds=21)).isoformat(),
        )
        self.pending['candidates'] = [candidate]

    def report(self, pending=None, *, observed_at=None):
        return build_entry_screening(
            self.metadata, self.pending if pending is None else pending,
            observed_at=self.now if observed_at is None else observed_at,
        )

    def test_verified_ready_expires_when_its_quote_expires(self):
        report = self.report()
        self.assertEqual(report['counts'], {'ready': 1, 'waiting': 0, 'blocked': 0, 'observing': 0})
        self.assertEqual(report['candidates'][0]['label'], '符合進場條件')
        self.assertEqual(
            self.report(observed_at=self.now + timedelta(seconds=15))['counts']['ready'], 1,
        )
        later = self.report(observed_at=self.now + timedelta(seconds=15, milliseconds=1))
        self.assertEqual(later['counts']['ready'], 0)
        self.assertEqual(later['candidates'][0]['reason_code'], 'READY_EVIDENCE_STALE')

    def test_ready_needs_confirmation_and_complete_execution_evidence(self):
        for field, value in (
            ('entry_15m_confirmed', False), ('execution_ready', False),
            ('execution_quote_valid', None), ('entry_policy_allowed', None),
            ('liquidation_safe', None), ('recommended_quantity', 0),
            ('lifecycle', {}),
            ('confirmation_bar_close_utc', self.metadata['signal_bar_close_utc']),
        ):
            with self.subTest(field=field):
                pending = copy.deepcopy(self.pending)
                pending['candidates'][0][field] = value
                self.assertEqual(self.report(pending)['candidates'][0]['status'], 'blocked')

    def test_terminal_and_expired_plans_override_leftover_ready_flags(self):
        variants = []
        for status in ('ENTERED', 'EXPIRED', 'REJECTED'):
            pending = copy.deepcopy(self.pending)
            pending['candidates'][0]['status'] = status
            variants.append(pending)
        for state in ('INVALIDATED', 'CLOSED'):
            pending = copy.deepcopy(self.pending)
            pending['candidates'][0]['lifecycle']['signal_state'] = state
            variants.append(pending)
        entered = copy.deepcopy(self.pending)
        entered['candidates'][0]['lifecycle']['entry_state'] = 'ENTERED'
        variants.append(entered)
        expired = copy.deepcopy(self.pending)
        expired['candidates'][0]['expires_utc'] = self.now.isoformat()
        variants.append(expired)
        for pending in variants:
            with self.subTest(candidate=pending['candidates'][0]):
                self.assertTrue(pending['candidates'][0]['execution_ready'])
                self.assertEqual(self.report(pending)['candidates'][0]['status'], 'blocked')

    def test_risk_blockers_and_extension_take_precedence_over_waiting(self):
        for changes in (
            {'entry_status': 'rejected_risk'},
            {'entry_status': 'waiting_liquidity'},
            {'entry_status': 'waiting_portfolio'},
            {'entry_status': 'waiting_policy_data'},
            {'entry_policy_allowed': False},
            {'liquidation_safe': False},
            {'market_regime_state': 'unknown'},
            {'execution_quote_valid': False},
            {'lifecycle': {'price_condition': 'EXTENDED'}},
            {'lifecycle': {'extension_in_atr': 1.51}},
        ):
            with self.subTest(changes=changes):
                pending = copy.deepcopy(self.pending)
                pending['candidates'][0].update(
                    status='PENDING', execution_ready=False,
                    entry_status='waiting_pullback',
                )
                pending['candidates'][0].update(changes)
                self.assertEqual(self.report(pending)['candidates'][0]['status'], 'blocked')

    def test_ordinary_waiting_errors_remain_waiting(self):
        for entry_status, error in (
            ('waiting_15m_confirmation', 'closed 15m confirmation not present'),
            ('waiting_pullback', 'fill above entry zone'),
            ('wait_entry_zone', 'fill below entry zone'),
        ):
            with self.subTest(entry_status=entry_status):
                pending = copy.deepcopy(self.pending)
                pending['candidates'][0].update(
                    status='PENDING', execution_ready=False, entry_15m_confirmed=False,
                    entry_status=entry_status, last_error=error, why_not=[error],
                )
                pending['candidates'][0]['lifecycle']['entry_state'] = 'WAIT'
                row = self.report(pending)['candidates'][0]
                self.assertEqual(row['status'], 'waiting')
                self.assertEqual(row['label'], '等待觸發')

    def test_plan_must_match_the_current_scan_and_have_valid_times(self):
        for location, field, value in (
            ('pending', 'execution_id', 'previous-run'),
            ('pending', 'signal_bar_close_utc', '2026-09-07T07:59:59Z'),
            ('candidate', 'signal_bar_close_utc', '2026-09-07T07:59:59Z'),
            ('candidate', 'armed_utc', None),
            ('candidate', 'expires_utc', None),
            ('candidate', 'armed_utc', (self.now + timedelta(seconds=1)).isoformat()),
        ):
            with self.subTest(location=location, field=field):
                pending = copy.deepcopy(self.pending)
                target = pending if location == 'pending' else pending['candidates'][0]
                target[field] = value
                self.assertEqual(self.report(pending)['candidates'][0]['status'], 'blocked')

    def test_rendering_does_not_mutate_decisions_or_claim_comparative_returns(self):
        before = copy.deepcopy((self.metadata, self.pending))
        self.report()
        report = self.report(observed_at=self.now + timedelta(minutes=1))
        self.assertEqual((self.metadata, self.pending), before)
        self.assertEqual(report['scope'], 'entry_candidate_checklist')
        self.assertEqual(report['performance_validation'], '4h_vs_4h_15m_not_validated')

    def test_unchanged_retry_keeps_message_digest_but_expiry_changes_label(self):
        self.pending['checked_utc'] = self.now.isoformat()
        original = build_entry_screening_messages(self.report())
        retry = build_entry_screening_messages(self.report(observed_at=self.now + timedelta(seconds=1)))
        self.assertEqual(original, retry)
        expired = build_entry_screening_messages(self.report(observed_at=self.now + timedelta(seconds=16)))
        self.assertNotEqual(original, expired)
        self.assertIn('符合進場條件 0', expired[0])
        self.assertIn('暫不進場</b>', expired[0])

    def test_long_list_splits_and_escapes_symbols(self):
        report = self.report()
        report['candidates'] = [dict(report['candidates'][0], symbol=f'A<{i}>USDT') for i in range(50)]
        report['counts']['ready'] = 50
        messages = build_entry_screening_messages(report)
        self.assertGreater(len(messages), 1)
        self.assertTrue(all(len(message) <= MAX_TELEGRAM_TEXT for message in messages))
        combined = '\n'.join(messages)
        for i in range(50):
            self.assertEqual(combined.count(f'<code>A&lt;{i}&gt;USDT</code>'), 1)

    def test_watcher_persists_the_checklist_alongside_its_decision(self):
        at = self.now + timedelta(seconds=1)
        close_ms = int((self.now - timedelta(seconds=21)).timestamp() * 1000)
        candles = [[0, 99, 100, 98, 99, 10, close_ms - 900_000],
                   [0, 100, 102, 99, 101, 10, close_ms]]
        depth = dict(watcher_fixture.ExecutionWatcherTests().depth(), T=int(at.timestamp() * 1000))
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            state = root / 'pending.json'
            state.write_text(json.dumps(self.pending))
            result = watch_pending(state, root / 'ready.json', observed_at=at,
                                   fetcher=lambda url: candles if '/klines' in url else depth)
            saved = json.loads(state.read_text())
        self.assertEqual(saved['entry_screening'], result['entry_screening'])
        self.assertEqual(saved['entry_screening']['counts']['ready'], 1)
        self.assertEqual(saved['entry_screening']['source_observed_utc'], result['checked_utc'])


if __name__ == '__main__':
    unittest.main()
