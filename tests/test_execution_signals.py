"""Synthetic real-schema tests for the screener/execution handoff."""
from copy import deepcopy
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import execution_signals as bridge
from pipeline_utils import atomic_write_json, canonical_sha256
from strategy_policy import apply_exit_plan
from tests import test_strategy_v212_integration as strategy_fixtures


class ExecutionSignalsTests(unittest.TestCase):
    def setUp(self):
        self.fixture = strategy_fixtures.StrategyV212IntegrationTests()
        self.now = self.fixture.origin + timedelta(minutes=105, seconds=20)
        self.prepare('2.16.0')

    def prepare(self, version):
        self.pending = self.fixture.arm(version)
        row = self.fixture.evaluate(self.pending['candidates'][0])
        row['execution_quote_valid'] = True
        self.pending.update(status='ready', checked_utc=self.now.isoformat(),
                            candidates=[row], ready_count=1)
        # Match the CLI's existing schema, which intentionally lacks a parent
        # bar/version; candidate rows and the committed pending supply these.
        self.ready = dict(schema_version=1, status='ready', execution_id='integration',
                          checked_utc=self.now.isoformat(), ready_count=1,
                          candidates=[deepcopy(row)])

    def publish(self, directory):
        directory = Path(directory)
        state, ready, commit = (directory / name for name in
                               ('pending_execution.json', 'execution_ready.json', 'data_commit.json'))
        atomic_write_json(state, self.pending)
        atomic_write_json(ready, self.ready)
        raw = state.read_bytes()
        atomic_write_json(commit, dict(status='committed', execution_id='integration',
            signal_bar_close_utc=self.pending['signal_bar_close_utc'],
            versions=self.pending['strategy_versions'],
            artifacts={state.name: {'bytes':len(raw), 'sha256':hashlib.sha256(raw).hexdigest()}}))
        artifact = bridge.publish_trade_signals(state, ready, commit, now=self.now)
        return directory / 'trade_signals.json', artifact

    def test_real_schema_normalizes_decimals_and_original_policy(self):
        signals = bridge.normalize_ready(self.ready, self.now)
        self.assertEqual(len(signals), 1)
        signal = signals[0]
        self.assertEqual(signal['strategy_version'], '2.16.0')
        self.assertEqual(signal['side'], 'BUY')
        self.assertEqual(signal['stop_price'], '90.0')
        self.assertEqual(signal['reference_price'], '103.4')
        self.assertEqual(signal['max_hold_hours'], 24)
        self.assertFalse(signal['test_only'])
        self.assertEqual(signal['expires_at'], self.pending['candidates'][0]['expires_utc'])
        self.assertEqual(signal['source_quote_market'], 'binance_usdm_mainnet')
        self.assertEqual(self.ready['candidates'][0]['status'], 'READY')

    def test_legacy_and_current_publications_keep_their_own_identity(self):
        identities = set()
        for version in ('2.12.0', '2.16.0'):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                self.prepare(version)
                path, publication = self.publish(directory)
                self.assertEqual(publication['rejected'], [])
                signal, = bridge.load_verified_signals(path, self.now)
                self.assertEqual(signal['strategy_version'], version)
                self.assertEqual(signal['exit_policy']['target_r'], 1.0)
                identities.add(signal['signal_id'])
        self.assertEqual(len(identities), 2)

    def test_research_only_or_mixed_version_is_never_authorized(self):
        for version in ('2.13.0', '2.14.0', '2.15.0'):
            self.prepare(version)
            self.assertEqual(bridge.normalize_ready(self.ready, self.now), [])
        self.prepare('2.16.0')
        self.ready['strategy_versions'] = {'strategy_version':'2.12.0'}
        self.assertEqual(bridge.normalize_ready(self.ready, self.now), [])

    def test_identity_does_not_change_with_quote_or_envelope_check(self):
        initial = bridge.normalize_ready(self.ready, self.now)[0]
        later = deepcopy(self.ready)
        timestamp = self.now + timedelta(seconds=10)
        later['checked_utc'] = timestamp.isoformat()
        later['execution_id'] = 'repeat-monitor-generation'
        later['candidates'][0]['quote_observed_utc'] = timestamp.isoformat()
        apply_exit_plan(later['candidates'][0])
        refreshed = bridge.normalize_ready(later, timestamp)[0]
        self.assertEqual(initial['signal_id'], refreshed['signal_id'])
        later['candidates'][0]['plan_id'] = 'another-real-plan'
        # Retest evidence correctly blocks arbitrary plan identity changes.
        self.assertEqual(bridge.normalize_ready(later, timestamp), [])

    def test_missing_gates_and_nonfinite_values_never_become_orders(self):
        changes = [('execution_quote_valid', None), ('liquidation_safe', False),
                   ('entry_15m_confirmed', False), ('entry_policy_allowed', False),
                   ('recommended_quantity', float('nan')), ('initial_stop', -1),
                   ('plan_id', ''), ('strategy_version', '2.11.0'),
                   ('market_regime_state', 'unknown'), ('status', 'PENDING'),
                   ('risk_budget_usdt', True), ('recommended_quantity', 1e8)]
        for field, value in changes:
            with self.subTest(field=field, value=value):
                payload = deepcopy(self.ready)
                payload['candidates'][0][field] = value
                self.assertEqual(bridge.normalize_ready(payload, self.now), [])

    def test_stale_future_expired_and_naive_times_fail_closed(self):
        self.assertEqual(bridge.normalize_ready(self.ready, self.now+timedelta(seconds=91)), [])
        future = deepcopy(self.ready)
        future['candidates'][0]['quote_observed_utc'] = (self.now+timedelta(seconds=1)).isoformat()
        self.assertEqual(bridge.normalize_ready(future, self.now), [])
        naive = deepcopy(self.ready)
        naive['candidates'][0]['confirmation_bar_close_utc'] = '2026-09-11T01:44:59.999'
        self.assertEqual(bridge.normalize_ready(naive, self.now), [])
        with self.assertRaisesRegex(bridge.SignalValidationError, 'STALE_OR_FUTURE_PUBLICATION'):
            bridge.normalize_ready(self.ready, self.now+timedelta(hours=4))

    def test_direction_watches_and_sell_side_cannot_turn_into_buy_orders(self):
        for changes in ({'direction': 'SHORT_WATCH'}, {'direction': 'LONG_WATCH'},
                        {'can_authorize_execution': False}, {'side': 'SELL'}):
            with self.subTest(changes=changes):
                payload = deepcopy(self.ready)
                payload['candidates'][0].update(changes)
                self.assertEqual(bridge.normalize_ready(payload, self.now), [])

    def test_mismatched_exit_policy_target_and_timing_evidence_rejected(self):
        for location, key, value in [('exit_policy','target_r',2),
                                     ('trade_exit_plan','target_price',130),
                                     ('timing_trigger','confirmation_id','tampered'),
                                     ('lifecycle','entry_state','ENTERED')]:
            payload = deepcopy(self.ready)
            payload['candidates'][0][location][key] = value
            self.assertEqual(bridge.normalize_ready(payload,self.now),[])

    def test_duplicate_rows_do_not_duplicate_signal(self):
        payload=deepcopy(self.ready)
        payload['candidates'] *= 2
        payload['ready_count']=2
        self.assertEqual(len(bridge.normalize_ready(payload,self.now)),1)

    def test_conflicting_quantities_for_one_identity_are_all_rejected(self):
        payload = deepcopy(self.ready)
        duplicate = deepcopy(payload['candidates'][0])
        duplicate['recommended_quantity'] /= 2
        payload['candidates'].append(duplicate)
        payload['ready_count'] = 2
        self.assertEqual(bridge.normalize_ready(payload, self.now), [])

    def test_exchange_symbol_can_contain_chinese_letters(self):
        payload = deepcopy(self.ready)
        row = payload['candidates'][0]
        row['symbol'] = row['lifecycle']['symbol'] = '測試USDT'
        self.assertEqual(bridge.normalize_ready(payload, self.now)[0]['symbol'], '測試USDT')

    def test_malformed_nested_evidence_is_rejected(self):
        for field in ('lifecycle', 'exit_policy', 'timing_plan', 'timing_trigger', 'trade_exit_plan'):
            with self.subTest(field=field):
                payload = deepcopy(self.ready)
                payload['candidates'][0][field] = ['invalid mapping']
                self.assertEqual(bridge.normalize_ready(payload, self.now), [])

    def test_publish_and_load_cross_checks_same_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            path, artifact = self.publish(directory)
            self.assertEqual(artifact['status'],'published')
            self.assertEqual(len(artifact['signals']),1)
            self.assertEqual(bridge.load_verified_signals(path,self.now),artifact['signals'])
            self.assertEqual(set(artifact['sources']),{'pending','ready','commit'})
            self.assertEqual(len(artifact['publication_id']),64)

    def test_changed_source_or_new_scan_invalidates_old_publication(self):
        for name in ('pending_execution.json','execution_ready.json','data_commit.json'):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                path,_=self.publish(directory)
                source=Path(directory)/name
                document=json.loads(source.read_text())
                document['execution_id']='next-scan'
                atomic_write_json(source,document)
                with self.assertRaisesRegex(bridge.SignalValidationError,'SOURCE_HASH_MISMATCH'):
                    bridge.load_verified_signals(path,self.now)

    def test_partial_source_generation_publishes_blocked_and_overwrites_old_signal(self):
        with tempfile.TemporaryDirectory() as directory:
            path,_=self.publish(directory)
            ready_path=Path(directory)/'execution_ready.json'
            payload=deepcopy(self.ready); payload['execution_id']='wrong-scan'
            atomic_write_json(ready_path,payload)
            artifact=bridge.publish_trade_signals(Path(directory)/'pending_execution.json',ready_path,
                Path(directory)/'data_commit.json',now=self.now)
            self.assertEqual(artifact['status'],'blocked')
            self.assertEqual(artifact['signals'],[])
            with self.assertRaisesRegex(bridge.SignalValidationError,'PUBLICATION_NOT_READY'):
                bridge.load_verified_signals(path,self.now)

    def test_tampered_pending_with_rehashed_publication_still_needs_commit_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            path,artifact=self.publish(directory)
            pending_path=Path(directory)/'pending_execution.json'
            payload=json.loads(pending_path.read_text());payload['extra']='uncommitted'
            atomic_write_json(pending_path,payload)
            raw=pending_path.read_bytes()
            artifact['sources']['pending'].update(bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
            artifact['publication_id']=canonical_sha256({k:v for k,v in artifact.items() if k!='publication_id'})
            atomic_write_json(path,artifact)
            with self.assertRaisesRegex(bridge.SignalValidationError,'PENDING_COMMIT_HASH_MISMATCH'):
                bridge.load_verified_signals(path,self.now)

    def test_altered_normalized_payload_is_recomputed_from_source(self):
        with tempfile.TemporaryDirectory() as directory:
            path,artifact=self.publish(directory)
            artifact['signals'][0]['quantity']='999999'
            artifact['publication_id']=canonical_sha256({k:v for k,v in artifact.items() if k!='publication_id'})
            atomic_write_json(path,artifact)
            with self.assertRaisesRegex(bridge.SignalValidationError,'SIGNALS_CHANGED_OR_EXPIRED'):
                bridge.load_verified_signals(path,self.now)

    def test_manifest_cannot_escape_publication_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            path,artifact=self.publish(directory)
            artifact['sources']['pending']['name']='../sensitive.json'
            artifact['publication_id']=canonical_sha256({k:v for k,v in artifact.items() if k!='publication_id'})
            atomic_write_json(path,artifact)
            with self.assertRaisesRegex(bridge.SignalValidationError,'INVALID_SOURCE_PATH'):
                bridge.load_verified_signals(path,self.now)

    def test_source_symlink_is_rejected_before_reading_target(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as external:
            path, _ = self.publish(directory)
            source = Path(directory) / 'pending_execution.json'
            target = Path(external) / 'copy.json'
            target.write_bytes(source.read_bytes())
            source.unlink()
            source.symlink_to(target)
            with self.assertRaisesRegex(bridge.SignalValidationError, 'INVALID_SOURCE_PATH'):
                bridge.load_verified_signals(path, self.now)

    def test_valid_zero_ready_generation_publishes_no_orders(self):
        self.pending['candidates'][0].update(status='PENDING',execution_ready=False)
        self.pending['ready_count']=0
        self.ready.update(status='pending',candidates=[],ready_count=0)
        with tempfile.TemporaryDirectory() as directory:
            path,artifact=self.publish(directory)
            self.assertEqual(artifact['status'],'published')
            self.assertEqual(bridge.load_verified_signals(path,self.now),[])

    def test_expired_quote_invalidates_previously_valid_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            path,_=self.publish(directory)
            with self.assertRaisesRegex(bridge.SignalValidationError,'SIGNALS_CHANGED_OR_EXPIRED'):
                bridge.load_verified_signals(path,self.now+timedelta(seconds=91))


if __name__=='__main__':
    unittest.main()
