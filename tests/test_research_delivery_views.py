import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import scheduler
from telegram_delivery import build_research_summary


class ResearchDeliveryViews(unittest.TestCase):
    def test_independent_nav_times_and_incomplete_comparison_remain_explicit(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            (directory/'research_nav_report.json').write_text(json.dumps({
                'schema_version': 2, 'as_of_ms': 1790164800000,
                'family_as_of_ms': {'quality': 1790166000000, 'timing': 1790164800000},
                'portfolios': {
                    'quality_baseline': {'status': 'complete_through_as_of', 'nav_usdt': 10077.45,
                        'unrealized_pnl_usdt': 18.18, 'as_of_ms': 1790166000000},
                    'timing_IMMEDIATE': {'status': 'incomplete_data', 'nav_usdt': None},
                }}))
            text = build_research_summary(directory)
            self.assertIn('目前規則標準化帳本：NAV 10077.45', text)
            self.assertIn('目前規則評價時間：2026-09-23 20:20:00', text)
            self.assertIn('比較實驗 NAV 評價時間：2026-09-23 20:00:00', text)
            self.assertIn('timing-v1 比較實驗', text)
            self.assertIn('NAV 資料未齊', text)
            self.assertNotIn('NAV None', text)

    def test_scheduler_selects_quality_and_timing_in_separate_commands(self):
        with patch.object(scheduler.subprocess, 'run', return_value=Mock(returncode=0)) as run:
            scheduler.run_nav_research()
            scheduler.run_nav_research('timing')
        for call, family in zip(run.call_args_list, ['quality', 'timing']):
            command = call.args[0]
            self.assertEqual(command[command.index('--family')+1], family)
            self.assertEqual(call.kwargs['env']['BINANCE_REQUEST_PRIORITY'], 'research')

    def test_normal_bounded_queue_progress_does_not_trigger_failure_notice(self):
        with patch('pipeline_postprocess.recover_postprocess', return_value=[{
                'status': 'retry_pending', 'error_type': 'ResearchWorkPending',
                'phase': 'research', 'execution_id': 'fixture'}]), patch.object(scheduler, 'queue_alert') as alert:
            scheduler.recover_postprocess('research')
        alert.assert_not_called()
