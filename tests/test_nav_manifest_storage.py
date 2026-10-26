"""Historical NAV reference manifests stay auditable without repeated full maps."""
import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from pipeline_utils import canonical_sha256
from research_nav import (INPUT_REF_SCHEMA, connect, persist_report, read_report,
                          resolve_report_input_refs, run, Populations, BAR_MS)
from research_experiment import current_experiment


class NavManifestStorageTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = Path(self.folder.name) / 'nav.sqlite3'
        self.db = connect(self.path)

    def tearDown(self):
        self.db.close()
        self.folder.cleanup()

    def payload(self, refs, *, family='quality', experiment='experiment-a', tick=1):
        return {'family': family, 'experiment_id': experiment,
                'generated_at': str(tick), 'as_of_ms': tick, 'input_refs': dict(refs),
                'portfolios': {family + '_baseline': {
                    'series_id': f'{family}:{experiment}', 'nav_usdt': 10000.,
                    'curve': [{'at_ms': 1, 'nav_usdt': 10000.}],
                    'event_ledger': [], 'hypotheses': []}}}

    def save(self, payload):
        persist_report(self.db, payload)
        return self.db.execute('SELECT id,payload FROM reports ORDER BY rowid DESC LIMIT 1').fetchone()

    def count(self, table):
        return self.db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]

    def test_identical_replay_and_new_clock_reuse_refs_and_curve(self):
        payload = self.payload({'first': 'input-1', 'second': 'input-2'})
        original = copy.deepcopy(payload)
        report_id, raw = self.save(payload)
        self.save(payload)
        self.assertEqual(payload, original)  # latest JSON's self-contained input is untouched
        self.assertEqual(self.count('reports'), 1)
        self.assertEqual(self.count('nav_records'), 1)
        self.assertEqual(self.count('nav_input_ref_sets'), 1)
        self.assertEqual(self.count('nav_input_ref_changes'), 2)
        next_id, next_raw = self.save(self.payload(payload['input_refs'], tick=2))
        self.assertNotEqual(report_id, next_id)
        self.assertEqual(json.loads(raw)['input_ref_set'], json.loads(next_raw)['input_ref_set'])
        self.assertNotIn('input_refs', json.loads(next_raw))
        self.assertEqual(read_report(self.db, report_id)['input_refs'], payload['input_refs'])
        self.assertEqual(self.count('nav_input_ref_changes'), 2)
        self.assertEqual(self.count('nav_records'), 1)

    def test_changed_removed_and_restored_refs_reconstruct_every_snapshot(self):
        snapshots = [
            {'a': 'input-old', 'b': 'input-b'},
            {'a': 'input-new', 'c': 'input-c'},
            {},
            {'a': 'input-old', 'b': 'input-b'},
            {'a': 'input-last', 'b': 'input-b'},
        ]
        reports = [self.save(self.payload(refs, tick=i))[0] for i, refs in enumerate(snapshots)]
        self.assertEqual(self.count('nav_input_ref_sets'), 4)  # old map is reused, not cycled
        self.assertEqual(self.count('nav_input_ref_changes'), 8)
        for report_id, expected in zip(reports, snapshots):
            self.assertEqual(read_report(self.db, report_id)['input_refs'], expected)

    def test_family_and_experiment_reference_chains_are_separate(self):
        configurations = [('quality', 'one'), ('timing', 'one'), ('quality', 'two')]
        snapshots = []
        for family, experiment in configurations:
            report_id, raw = self.save(self.payload({'a': 'initial'}, family=family, experiment=experiment))
            snapshots.append((report_id, json.loads(raw)['input_ref_set']))
        self.assertEqual(len({item['scope'] for _, item in snapshots}), 3)
        self.assertEqual(len({item['set_id'] for _, item in snapshots}), 3)
        new_id, _ = self.save(self.payload({'a': 'changed'}, family='quality', experiment='one', tick=2))
        for report_id, descriptor in snapshots:
            self.assertEqual(read_report(self.db, report_id)['input_refs'], {'a': 'initial'})
            parent = self.db.execute('SELECT parent_id FROM nav_input_ref_sets WHERE id=?',
                                     (descriptor['set_id'],)).fetchone()[0]
            self.assertIsNone(parent)
        self.assertEqual(read_report(self.db, new_id)['input_refs'], {'a': 'changed'})

    def test_old_inline_report_roundtrip_and_bytes_survive_reconnection(self):
        old = self.payload({'legacy': 'full-payload-input'})
        old['record_watermark'] = 7
        raw = json.dumps(old, ensure_ascii=False)
        report_id = canonical_sha256(old)
        self.db.execute('INSERT INTO reports VALUES(?,?)', (report_id, raw))
        self.db.commit()
        self.db.close()
        self.db = connect(self.path)
        self.save(self.payload({'legacy': 'full-payload-input', 'new': 'shared-input'}, tick=2))
        self.assertEqual(read_report(self.db, report_id), old)
        self.assertEqual(self.db.execute('SELECT payload FROM reports WHERE id=?',
                                         (report_id,)).fetchone()[0], raw)
        self.assertEqual(resolve_report_input_refs(self.db, old), old['input_refs'])

    def test_missing_sets_changes_and_conflicting_inline_refs_fail_closed(self):
        _, raw = self.save(self.payload({'a': 'input-a'}))
        report = json.loads(raw)
        missing = copy.deepcopy(report)
        missing['input_ref_set']['set_id'] = 'missing'
        with self.assertRaisesRegex(ValueError, 'MISSING_OR_INVALID_NAV_INPUT_REF_SET'):
            resolve_report_input_refs(self.db, missing)
        conflicting = dict(report, input_refs={'a': 'different-input'})
        with self.assertRaisesRegex(ValueError, 'CONFLICTING_NAV_INPUT_REFS'):
            resolve_report_input_refs(self.db, conflicting)
        descriptor = dict(report['input_ref_set'], set_id='incomplete')
        self.db.execute('INSERT INTO nav_input_ref_sets VALUES(?,?,?,?)',
                        ('incomplete', descriptor['scope'], None, 1))
        self.db.commit()
        with self.assertRaisesRegex(ValueError, 'INCOMPLETE_NAV_INPUT_REF_SET'):
            resolve_report_input_refs(self.db, {'input_ref_set': descriptor})

    def test_cross_scope_parent_and_cycles_are_rejected(self):
        descriptor = {'schema': INPUT_REF_SCHEMA, 'set_id': 'child', 'scope': 'scope-one', 'count': 0}
        self.db.executemany('INSERT INTO nav_input_ref_sets VALUES(?,?,?,?)', [
            ('child', 'scope-one', 'foreign', 0),
            ('foreign', 'scope-two', None, 0),
            ('cycle-a', 'scope-one', 'cycle-b', 0),
            ('cycle-b', 'scope-one', 'cycle-a', 0),
        ])
        self.db.commit()
        with self.assertRaisesRegex(ValueError, 'MISSING_OR_INVALID_NAV_INPUT_REF_SET'):
            resolve_report_input_refs(self.db, {'input_ref_set': descriptor})
        with self.assertRaisesRegex(ValueError, 'CYCLIC_NAV_INPUT_REF_SET'):
            resolve_report_input_refs(self.db, {'input_ref_set': dict(descriptor, set_id='cycle-a')})

    def test_append_only_evidence_and_disposable_current_index(self):
        first_id, raw = self.save(self.payload({'a': 'input-a', 'b': 'input-b'}))
        for table in ('nav_input_ref_sets', 'nav_input_ref_changes'):
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.execute(f'DELETE FROM {table}')
            self.db.rollback()
            with self.assertRaises(sqlite3.IntegrityError):
                column = 'scope' if table.endswith('sets') else 'input_id'
                self.db.execute(f'UPDATE {table} SET {column}=?', ('changed',))
            self.db.rollback()
        self.db.execute('DELETE FROM nav_input_ref_current')
        self.db.commit()
        second_id, _ = self.save(self.payload({'a': 'new', 'b': 'input-b'}, tick=2))
        self.assertEqual(read_report(self.db, first_id)['input_refs'], {'a': 'input-a', 'b': 'input-b'})
        self.assertEqual(read_report(self.db, second_id)['input_refs'], {'a': 'new', 'b': 'input-b'})
        self.assertEqual(self.count('nav_input_ref_changes'), 3)
        self.assertEqual(self.count('nav_input_ref_current'), 2)

    def test_report_failure_rolls_back_refs_head_and_curve_atomically(self):
        first_id, _ = self.save(self.payload({'a': 'original'}))
        malformed = self.payload({'a': 'new', 'b': 'additional'}, tick=2)
        malformed['portfolios']['quality_baseline']['curve'][0]['nav_usdt'] = float('nan')
        with self.assertRaises(ValueError):
            self.save(malformed)
        self.assertEqual(self.count('reports'), 1)
        self.assertEqual(self.count('nav_input_ref_sets'), 1)
        self.assertEqual(self.count('nav_input_ref_changes'), 1)
        self.assertEqual(self.count('nav_records'), 1)
        self.assertEqual(dict(self.db.execute('SELECT observation_id,input_id FROM nav_input_ref_current')),
                         {'a': 'original'})
        self.assertEqual(read_report(self.db, first_id)['input_refs'], {'a': 'original'})

    def test_growth_tracks_new_or_changed_refs_instead_of_repeated_history(self):
        refs = {f'observation-{i}': 'input-' + str(i) + '-' + 'f' * 64 for i in range(1000)}
        first_id, _ = self.save(self.payload(refs))
        first_refs = dict(refs)
        for tick in range(2, 22):
            refs[f'new-{tick}'] = 'new-input-' + str(tick)
            refs['observation-0'] = 'updated-input-' + str(tick)
            last_id, _ = self.save(self.payload(refs, tick=tick))
        self.assertEqual(self.count('nav_input_ref_sets'), 21)
        self.assertEqual(self.count('nav_input_ref_changes'), 1040)
        self.assertEqual(self.count('nav_input_ref_current'), 1020)
        self.assertEqual(self.count('nav_records'), 1)
        self.assertEqual(read_report(self.db, first_id)['input_refs'], first_refs)
        self.assertEqual(read_report(self.db, last_id)['input_refs'], refs)
        max_report, total_reports = self.db.execute('SELECT MAX(length(payload)),SUM(length(payload)) FROM reports').fetchone()
        self.assertLess(max_report, 2000)
        self.assertLess(total_reports, len(json.dumps(first_refs)))

    def test_latest_family_and_aggregate_json_keep_full_refs(self):
        start = 1788912000000 // BAR_MS * BAR_MS
        end = start + BAR_MS
        row = {'candidate_id': 'candidate-a', 'symbol': 'TESTUSDT', 'entry_quality_score': 80,
               'simulated_entry_price': 100., 'initial_stop': 90.,
               'quote_observed_utc': datetime.fromtimestamp(start / 1000, timezone.utc).isoformat()}
        populations = Populations({'quality_baseline': [row]})
        populations.experiments = {'quality': current_experiment(config_hash='test-config')}
        populations.selection = {}
        bar = {'open_time': start, 'close_time': end - 1,
               'open': 100., 'high': 101., 'low': 99., 'close': 100.}
        market = {'bars': [bar], 'marks': [bar], 'funding': [],
                  'funding_checked': True, 'through_ms': end}
        root = Path(self.folder.name) / 'published'
        with patch('research_nav.load_populations', return_value=populations), \
                patch('research_nav.fetch_inputs', return_value=market):
            result = run(root, family='quality', now=datetime.fromtimestamp((end + 5001) / 1000, timezone.utc))
        self.assertEqual(len(result['input_refs']), 1)
        for name in ('research_nav_report.json', 'research_nav_quality_report.json'):
            latest = json.loads((root / name).read_text())
            self.assertEqual(latest['input_refs'], result['input_refs'])
            self.assertNotIn('input_ref_set', latest)
        with sqlite3.connect(root / 'research_nav.sqlite3') as db:
            for report_id, raw in db.execute('SELECT id,payload FROM reports'):
                self.assertNotIn('input_refs', json.loads(raw))
                self.assertEqual(read_report(db, report_id)['input_refs'], result['input_refs'])


if __name__ == '__main__':
    unittest.main()
