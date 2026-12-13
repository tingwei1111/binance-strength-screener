import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from monitor_recovery import candidate_gap_report, coverage_summary, format_candidate_gap_report


class CandidateMonitorGapTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.start = datetime(2026, 12, 2, tzinfo=timezone.utc)
        self.now = self.at(4525)
        rows = [{'checked_slot': int(self.at(s).timestamp()), 'completed_epoch': self.at(s+5).timestamp()}
                for s in (0, 2700, 4500)]
        (self.root/'execution_monitor_coverage.jsonl').write_text(
            '\n'.join(json.dumps(row) for row in rows))

    def at(self, seconds):
        return self.start + timedelta(seconds=seconds)

    def snapshot(self, run, commit_seconds, symbols, *, committed=True, valid_hash=True):
        bar = self.at(-0.001)
        archive = self.root / 'history' / bar.strftime('%Y/%m/%d/%Y%m%dT%H%M%S%fZ') / run
        archive.mkdir(parents=True)
        jobdir = self.root / 'pipeline_postprocess' / run
        jobdir.mkdir(parents=True)
        candidates = [{'status': 'PENDING', 'symbol': symbol, 'armed_utc': self.at(0).isoformat(),
                       'expires_utc': self.at(7000).isoformat()} for symbol in symbols]
        raw = json.dumps({'candidate_count': len(candidates), 'candidates': candidates, 'execution_id': run,
                          'strategy_versions': {'strategy_version': '2.12.0'},
                          'signal_bar_close_utc': bar.isoformat()}).encode()
        (archive / 'pending_execution.json').write_bytes(raw)
        job = {'commit_status': 'committed' if committed else 'awaiting_commit',
               'data_commit': {'execution_id': run, 'committed_utc': self.at(commit_seconds).isoformat(),
                               'status': 'committed', 'signal_bar_close_utc': bar.isoformat()},
               'published_artifacts': {'pending_execution.json': {
                   'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest() if valid_hash else 'invalid'}}}
        (jobdir/'job.json').write_text(json.dumps(job))

    def report(self, observations):
        return candidate_gap_report(self.root, start=self.start, now=self.now, observations=observations)

    def test_commit_window_and_ready_observations_use_distinct_slots(self):
        self.snapshot('armed', 900, ['幣安USDT', 'TESTUSDT'])
        self.snapshot('superseding-empty', 2700, [])
        self.snapshot('future', 4700, ['FUTUREUSDT'])
        self.snapshot('uncommitted', 1800, ['OTHERUSDT'], committed=False)
        obs = [(self.at(30), 'plan1', 'TESTUSDT', True),
               (self.at(1800), 'plan2', '幣安USDT', True), (self.at(1810), 'plan2', '幣安USDT', True),
               (self.at(4700), 'future', 'TESTUSDT', True)]
        report = self.report(obs)
        self.assertEqual(report['expected_slots'], 5)
        self.assertEqual(report['missing_slots'], 3)
        self.assertEqual(report['candidate_evidence_slots'], 3)
        self.assertEqual(report['missing_with_candidate_evidence'], 2)
        self.assertEqual(report['observed_candidate_slots'], 2)
        self.assertEqual(report['missing_with_ready_observation'], 1)
        self.assertEqual(report['missing_without_candidate_evidence'], 1)
        self.assertEqual(report['verified_archives'], 2)
        self.assertEqual(report['gaps'][0]['ready_symbols'], [])
        self.assertEqual(report['gaps'][1]['ready_symbols'], ['幣安USDT'])
        self.assertEqual(report['gaps'][2]['planned_symbols'], [])
        self.assertIn('幣安USDT', '\n'.join(format_candidate_gap_report(report)))

    def test_missing_or_corrupt_evidence_does_not_label_gaps_as_empty(self):
        self.snapshot('bad', 900, ['FALSEUSDT'], valid_hash=False)
        report = self.report(None)
        self.assertIsNone(report['candidate_evidence_slots'])
        self.assertIsNone(report['missing_with_candidate_evidence'])
        self.assertIsNone(report['gaps'][0]['ready_symbols'])
        self.assertEqual(report['missing_without_candidate_evidence'], 3)
        self.assertEqual(report['invalid_archives'], 1)
        self.assertIn('是否有候選仍待確認', '\n'.join(format_candidate_gap_report(report)))
        (self.root/'execution_monitor_coverage.jsonl').unlink()
        self.assertIsNone(self.report([])['missing_slots'])

    def test_missing_history_retains_archive_evidence_without_assuming_ready(self):
        self.snapshot('armed', 900, ['TESTUSDT'])
        report = self.report(None)
        self.assertEqual(report['missing_with_candidate_evidence'], 3)
        self.assertIsNone(report['missing_with_ready_observation'])
        self.assertEqual(report['gaps'][0]['planned_symbols'], ['TESTUSDT'])
        self.assertIsNone(report['gaps'][0]['observed_symbols'])

    def test_current_callback_is_provisional_even_after_grace_until_slot_closes(self):
        self.now = self.at(4500 + 180)
        path = self.root/'execution_monitor_coverage.jsonl'
        rows = path.read_text().splitlines()
        path.write_text('\n'.join(rows[:2]))  # Current callback has not appended its receipt yet.
        obs = [(self.at(4510), 'plan', 'TESTUSDT', True)]
        pending_receipt = self.report(obs)
        self.assertEqual(pending_receipt['expected_slots'], 5)
        self.assertEqual(pending_receipt['missing_slots'], 3)
        self.assertEqual(pending_receipt['observed_ready_slots'], 0)
        self.assertEqual(pending_receipt['window_end_epoch'], int(self.at(3600).timestamp()))
        legacy = coverage_summary(self.root, 'execution_monitor', 900, now=self.now.timestamp())
        self.assertEqual(legacy['expected_slots'], 6)
        self.assertEqual(legacy['missing_slots'], 4)

        path.write_text('\n'.join(rows))
        self.assertEqual(self.report(obs), pending_receipt)
        # At the next boundary that slot is closed and both sources count.
        self.now = self.at(5400)
        closed = self.report(obs)
        self.assertEqual(closed['expected_slots'], 6)
        self.assertEqual(closed['successful_slots'], 3)
        self.assertEqual(closed['observed_ready_slots'], 1)
        # A lookback starting inside the first slot must exclude that slot too.
        clipped = candidate_gap_report(self.root, start=self.at(10), now=self.now, observations=obs)
        self.assertEqual(clipped['expected_slots'], 5)
        self.assertEqual(clipped['window_start_epoch'], int(self.at(900).timestamp()))
