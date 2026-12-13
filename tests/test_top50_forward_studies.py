import json
import runpy
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import top50_forward_studies as studies
from pipeline_utils import exclusive_lock, PipelineBusyError


class ForwardStudyIntegration(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_source_failure_still_settles_and_writes_completeness(self):
        with ExitStack() as stack:
            top = {'plans': [], 'counts': {'LONG_WATCH': 0, 'SHORT_WATCH': 0}}
            diagnostics = stack.enter_context(patch('top50_strategy_diagnostics.refresh_strategy_diagnostics',
                                                    return_value={'status': 'complete', 'execution_id': 'verified'}))
            stack.enter_context(patch.object(studies, 'current_top50', return_value=top))
            stack.enter_context(patch('top50_weak_study.refresh_weak_study', side_effect=ValueError('bad snapshot')))
            stack.enter_context(patch('top50_leverage_study.refresh_leverage_study', return_value={'status': 'busy'}))
            settle = stack.enter_context(patch('top50_paired_exits.refresh_paired_exits',
                                               return_value={'status': 'collecting'}))
            stack.enter_context(patch('top50_quality_shadow.refresh_quality_shadow', side_effect=ValueError()))
            validate = stack.enter_context(patch('top50_walk_forward.refresh_validation',
                                                 return_value={'status': 'collecting'}))
            dynamic = stack.enter_context(patch('top50_dynamic_study.refresh_dynamic_study',
                                                return_value={'status': 'research_only', 'forward_n': 0}))
            with self.assertLogs(level='ERROR'):
                summary = studies.run_studies(self.root, origin='scheduled_15m')
        settle.assert_called_once_with(self.root, {'top50': top})
        self.assertEqual(summary['weak25']['status'], 'error')
        saved = json.loads((self.root / 'top50_forward_studies.json').read_text())
        self.assertEqual(summary, saved)
        diagnostics.assert_called_once_with(self.root)
        validate.assert_called_once_with(self.root)
        dynamic.assert_called_once_with(self.root, fetch_market=True)
        self.assertEqual(saved['dynamic_exits']['status'], 'research_only')
        self.assertIn('top50_dynamic_study.md', (self.root / 'top50_forward_studies.md').read_text())
        self.assertEqual(saved['quality_shadow']['status'], 'error')
        self.assertEqual(saved['walk_forward']['status'], 'collecting')
        self.assertEqual(saved['diagnostics']['execution_id'], 'verified')
        self.assertFalse(saved['can_authorize_execution'])
        self.assertIn('弱勢 25 本輪資料狀態 error', (self.root / 'top50_forward_studies.md').read_text())

    def test_duplicate_workers_do_not_run_a_second_observation(self):
        with exclusive_lock(self.root / '.top50_forward_studies.lock'):
            with self.assertRaises(PipelineBusyError):
                studies.run_studies(self.root)

    def test_rollover_does_not_compare_different_publications(self):
        top = {'execution_id': 'old', 'plans': []}
        valid = {'execution_id': 'new', 'plans': []}
        with ExitStack() as stack:
            stack.enter_context(patch('top50_strategy_diagnostics.refresh_strategy_diagnostics',
                                      return_value={'status': 'publication_changed'}))
            scan = stack.enter_context(patch.object(studies, 'current_top50', side_effect=[top, valid]))
            stack.enter_context(patch('top50_weak_study.refresh_weak_study', return_value=valid))
            stack.enter_context(patch('top50_leverage_study.refresh_leverage_study', return_value={'status': 'busy'}))
            settle = stack.enter_context(patch('top50_paired_exits.refresh_paired_exits', return_value={'status':'busy'}))
            stack.enter_context(patch('top50_dynamic_study.refresh_dynamic_study', side_effect=ValueError()))
            with self.assertLogs(level='ERROR'):
                result = studies.run_studies(self.root)
            self.assertEqual(result['dynamic_exits']['status'], 'error')
            self.assertFalse(result['can_authorize_execution'])
        self.assertEqual(scan.call_count, 2)
        self.assertEqual(result['top50']['execution_id'], result['weak25']['execution_id'])
        settle.assert_called_once_with(self.root, {'top50': valid, 'weak25': valid})

    def test_observer_launches_lower_priority_from_either_trigger(self):
        for origin in ['scheduled_15m', 'published_4h']:
            with self.subTest(origin=origin), patch('top50_forward_studies.subprocess.Popen') as start:
                studies.launch_studies(self.root, origin)
                self.assertEqual(start.call_args.args[0][-2:], ['--origin', origin])
                self.assertEqual(start.call_args.kwargs['env']['BINANCE_REQUEST_PRIORITY'], 'research')
                self.assertTrue(start.call_args.kwargs['start_new_session'])

    def test_scheduled_observer_dispatches_despite_busy_timing_research(self):
        script = Path(studies.__file__).with_name('waiting_comparison.py')
        with exclusive_lock(self.root / '.waiting_comparison.lock'), \
             patch('sys.argv', [str(script), '--directory', str(self.root), '--observe']), \
             patch('top50_direction_monitor.refresh_direction_monitor') as monitor, \
             patch.object(studies, 'launch_studies') as launch, patch('builtins.print'):
            runpy.run_path(str(script), run_name='__main__')
        monitor.assert_called_once_with(self.root)
        launch.assert_called_once_with(self.root, 'scheduled_15m')
