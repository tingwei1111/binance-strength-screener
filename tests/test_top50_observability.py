from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import contextlib
import io
import json
import runpy
import unittest

from execution_risk import RiskPolicy
from top50_observability import annotate_observation, write_observation_reports
from tests.test_entry_timing_shadow import fixture


class ObservabilityIntegrationTests(unittest.TestCase):
    def test_standalone_export_rebuilds_shadow_from_sources(self):
        from entry_timing_shadow import record_shadow_observation
        from tests.test_entry_timing_shadow import observe

        script = Path(__file__).resolve().parents[1] / 'scripts/report_top50_execution.py'
        with TemporaryDirectory() as directory:
            source = Path(directory) / 'data'
            output = Path(directory) / 'export' / 'report.json'
            record_shadow_observation(source / 'entry_timing_shadow.sqlite3', observe(*fixture()))
            with patch('sys.argv', [str(script), '--data', str(source), '--output', str(output)]), \
                    contextlib.redirect_stdout(io.StringIO()):
                runpy.run_path(str(script), run_name='__main__')
            report = json.loads(output.read_text())
            self.assertEqual(report['shadow_summary']['plans'], 1)
            self.assertFalse(report['can_authorize_execution'])
            self.assertIn('進場時機影子比較', output.with_suffix('.md').read_text())
            self.assertFalse((source / 'trade_signals.json').exists())
            self.assertFalse((source / 'entry_timing_shadow_report.json').exists())

    def test_reports_use_settled_cache_without_fetching(self):
        with TemporaryDirectory() as directory, \
                patch('entry_timing_shadow_settlement.load_shadow_market_inputs',return_value={'sample':{'bars':[]}}) as load, \
                patch('entry_timing_shadow.shadow_report',return_value={'shadow_only':True}) as report, \
                patch('entry_timing_shadow_settlement.settle_shadow_entries',side_effect=AssertionError('network worker not allowed')), \
                patch('top50_execution_report.write_execution_report'):
            health=write_observation_reports(directory)
            load.assert_called_once_with(Path(directory))
            self.assertEqual(report.call_args.kwargs['market_inputs'],{'sample':{'bars':[]}})
            self.assertEqual(health['shadow_report'],'written')

    def test_research_cli_preserves_offline_and_isolates_settlement_failure(self):
        import strategy_research
        with TemporaryDirectory() as directory:
            for offline in (False,True):
                args=['strategy_research.py','--directory',directory]+(['--offline'] if offline else [])
                with patch('sys.argv',args), patch('strategy_research.run',return_value={'status':'ok'}) as baseline, \
                        patch('entry_timing_shadow_settlement.settle_shadow_entries',side_effect=RuntimeError('fixture')) as settle, \
                        contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(strategy_research.main(),0)
                baseline.assert_called_once_with(Path(directory),fetch_market=not offline)
                settle.assert_called_once_with(Path(directory),fetch_market=not offline,max_requests=8)
                summary=json.loads(output.getvalue())
                self.assertEqual(summary['status'],'ok')
                self.assertEqual(summary['timing_shadow_settlement']['status'],'unavailable')
                self.assertFalse(summary['timing_shadow_settlement']['can_authorize_execution'])

    def test_shadow_and_preview_do_not_change_formal_candidate_or_authorize(self):
        source,candles,depth,quote,now=fixture()
        candidate=deepcopy(source)
        candidate.update(futures_tick_size=.01,max_entry_slippage_bps=20,recommended_quantity=10)
        before=deepcopy(candidate)
        with TemporaryDirectory() as directory:
            annotate_observation(candidate,source_candidate=source,quote=quote,depth=depth,
                                 candles=candles,observed_at=datetime.fromtimestamp(now/1000,timezone.utc),
                                 data_directory=directory,risk_policy=RiskPolicy(),policy_source={})
            self.assertEqual({k:v for k,v in candidate.items() if k not in
                              {'execution_compatibility','timing_shadow'}},before)
            self.assertFalse(candidate['execution_ready'])
            self.assertFalse(candidate['timing_shadow']['can_authorize_execution'])
            self.assertTrue(candidate['timing_shadow']['branches']['pivot_breakout']['eligible'])
            self.assertTrue((Path(directory)/'entry_timing_shadow.sqlite3').exists())

    def test_shadow_storage_failure_does_not_block_formal_ready(self):
        source,candles,depth,quote,now=fixture()
        candidate={**deepcopy(source),'execution_ready':True,'status':'READY'}
        before=deepcopy(candidate)
        with TemporaryDirectory() as directory, patch('entry_timing_shadow.record_shadow_observation',side_effect=OSError('fixture')):
            annotate_observation(candidate,source_candidate=source,quote=quote,depth=depth,candles=candles,
                                 observed_at=datetime.fromtimestamp(now/1000,timezone.utc),data_directory=directory,
                                 risk_policy=None,policy_source={})
            self.assertEqual({k:v for k,v in candidate.items() if k not in
                              {'execution_compatibility','timing_shadow'}},before)
            self.assertEqual(candidate['timing_shadow']['status'],'unavailable')

    def test_reporting_failure_cannot_rewrite_official_feed(self):
        with TemporaryDirectory() as directory:
            feed=Path(directory)/'trade_signals.json';feed.write_text('unchanged fixture')
            with patch('top50_execution_report.write_execution_report',side_effect=ValueError('fixture')):
                health=write_observation_reports(directory)
            self.assertEqual(feed.read_text(),'unchanged fixture')
            self.assertEqual(health['execution_report'],'unavailable')
            self.assertTrue((Path(directory)/'top50_observability_health.json').exists())

    def test_risk_preview_unexpected_failure_preserves_formal_decision(self):
        source,candles,depth,quote,now=fixture()
        candidate={**deepcopy(source),'execution_ready':True,'status':'READY'}
        before=deepcopy(candidate)
        with TemporaryDirectory() as directory, patch('top50_observability.preview_candidate',side_effect=RuntimeError('fixture')):
            annotate_observation(candidate,source_candidate=source,quote=quote,depth=depth,candles=candles,
                                 observed_at=datetime.fromtimestamp(now/1000,timezone.utc),data_directory=directory,
                                 risk_policy=None,policy_source={})
            self.assertEqual({k:v for k,v in candidate.items() if k not in
                              {'execution_compatibility','timing_shadow'}},before)
            self.assertEqual(candidate['execution_compatibility']['reason'],'RISK_DIAGNOSTIC_FAILED')


if __name__=='__main__':
    unittest.main()
