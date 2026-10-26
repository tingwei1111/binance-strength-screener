"""Family clocks stay independent while prices and append-only history are shared."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from pipeline_utils import exclusive_lock, PipelineBusyError, STRATEGY_VERSION, canonical_sha256
from research_nav import BAR_MS, NAV_VERSION, run, connect, identity, Populations
from research_experiment import current_experiment


class FamilyBatchTests(unittest.TestCase):
    start = 1788912000000 // BAR_MS * BAR_MS

    def populations(self, values):
        result=Populations(values)
        result.experiments={family:current_experiment(family=family,config_hash='a'*64)
                            for family in ('quality','timing')}
        result.selection={}
        return result

    def row(self, symbol):
        return {'candidate_id':symbol,'symbol':symbol,'entry_quality_score':80,
                'simulated_entry_price':100.,'initial_stop':90.,
                'quote_observed_utc':datetime.fromtimestamp(self.start/1000,timezone.utc).isoformat()}

    def clock(self, bars):
        return datetime.fromtimestamp((self.start+bars*BAR_MS+5001)/1000,timezone.utc)

    def fetch(self, proxy, end):
        start = int(datetime.fromisoformat(proxy['quote_observed_utc']).timestamp()*1000)
        bars = [{'open_time':at,'close_time':at+BAR_MS-1,
                 'open':100.,'high':101.,'low':99.,'close':100.}
                for at in range(start,end,BAR_MS)]
        return {'bars':bars,'marks':bars,'funding':[],
                'funding_checked':True,'through_ms':end}

    def test_unfinished_timing_cannot_hold_quality_clock_or_membership(self):
        q,t = self.row('Q'),self.row('T')
        pops = self.populations({'quality_baseline':[q],'quality_quality_70':[q], 'timing_IMMEDIATE':[t]})
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',side_effect=lambda _:pops), \
                patch('research_nav.fetch_inputs',side_effect=self.fetch):
            root = Path(folder)
            timing = run(root,family='timing',offline=True,now=self.clock(3))
            frozen = timing['families']['timing']['batch']['id']
            first = run(root,family='quality',now=self.clock(5))
            pops['quality_baseline'].append(self.row('R'))
            later = run(root,family='quality',now=self.clock(7))
            self.assertEqual(later['family_as_of_ms']['timing'],self.start+3*BAR_MS)
            self.assertEqual(later['family_as_of_ms']['quality'],self.start+7*BAR_MS)
            self.assertEqual(later['families']['timing']['batch']['id'],frozen)
            self.assertEqual(later['portfolios']['quality_baseline']['accepted_hypotheses'],2)
            self.assertEqual(later['portfolios']['quality_quality_70']['as_of_ms'],self.start+7*BAR_MS)
            self.assertEqual(later['as_of_ms'],self.start+3*BAR_MS)
            self.assertEqual(later['batch']['status'],'collecting')
            self.assertIsNone(later['portfolios']['timing_IMMEDIATE']['nav_usdt'])
            self.assertEqual(first['portfolios']['quality_baseline']['nav_usdt'],9999.75)

    def test_family_lock_does_not_block_sibling_but_prevents_duplicate_run(self):
        pops = self.populations({'quality_baseline':[], 'timing_IMMEDIATE':[]})
        with tempfile.TemporaryDirectory() as folder, patch('research_nav.load_populations',return_value=pops):
            root=Path(folder)
            with exclusive_lock(root/'.research_nav_timing.lock'):
                result=run(root,family='quality',offline=True,now=self.clock(3))
                self.assertEqual(result['families']['quality']['batch']['status'],'complete')
                with self.assertRaises(PipelineBusyError):
                    run(root,family='timing',offline=True,now=self.clock(3))

    def test_concurrent_family_publication_keeps_both_updates(self):
        pops=self.populations({'quality_baseline':[self.row('Q')],'timing_IMMEDIATE':[self.row('T')]})
        barrier=threading.Barrier(2)
        def fetch(proxy,end):
            barrier.wait(timeout=10)
            return self.fetch(proxy,end)
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=pops), \
                patch('research_nav.fetch_inputs',side_effect=fetch):
            root=Path(folder)
            db=connect(root/'research_nav.sqlite3');db.close()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs=[pool.submit(run,root,family=family,now=self.clock(3)) for family in ('quality','timing')]
                for job in jobs: job.result(timeout=30)
            merged=json.loads((root/'research_nav_report.json').read_text())
            self.assertEqual(set(merged['families']),{'quality','timing'})
            self.assertEqual(set(merged['portfolios']),{'quality_baseline','timing_IMMEDIATE'})
            self.assertTrue(all(p['status']=='complete_through_as_of' for p in merged['portfolios'].values()))
            with sqlite3.connect(root/'research_nav.sqlite3') as db:
                series={json.loads(row[0])['series'] for row in db.execute('SELECT payload FROM nav_records')}
                self.assertEqual(len(series),2)
                self.assertGreater(db.execute('SELECT COUNT(*) FROM reports').fetchone()[0],2)

    def test_all_family_fetch_cap_is_shared_not_doubled(self):
        pops=self.populations({'quality_baseline':[self.row('Q')],'timing_IMMEDIATE':[self.row('T'),self.row('U')]})
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=pops), \
                patch('research_nav.fetch_inputs',side_effect=self.fetch) as fetch:
            result=run(Path(folder),max_fetch=2,now=self.clock(3))
            self.assertEqual(fetch.call_count,2)
            self.assertEqual(result['portfolios']['quality_baseline']['status'],'complete_through_as_of')
            self.assertEqual(result['portfolios']['timing_IMMEDIATE']['status'],'incomplete_data')

    def tagged_populations(self, config='a'*64):
        rows = Populations({'quality_baseline':[self.row('Q')]})
        rows.experiments = {'quality':current_experiment(family='quality',config_hash=config)}
        rows.selection = {'quality':{'accepted':1,'quarantined':{}}}
        return rows

    def test_legacy_batch_migration_is_bounded_and_leaves_old_state_unchanged(self):
        pops=self.tagged_populations()
        legacy_id=f'{NAV_VERSION}:{STRATEGY_VERSION}'
        membership={'quality_baseline':[identity(pops['quality_baseline'][0])],
                    'timing_IMMEDIATE':['missing-timing-input']}
        original=json.dumps({'id':'legacy-batch','as_of_ms':self.start+3*BAR_MS,
            'started_at':self.clock(3).isoformat(),'status':'collecting',
            'population_digest':canonical_sha256(membership),'membership':membership})
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=pops), \
                patch('research_nav.fetch_inputs',side_effect=self.fetch):
            root=Path(folder)
            db=connect(root/'research_nav.sqlite3')
            db.execute('INSERT INTO nav_batch_state VALUES(?,?)',(legacy_id,original));db.commit();db.close()
            first=run(root,family='quality',now=self.clock(5))
            self.assertEqual(first['as_of_ms'],self.start+3*BAR_MS)
            self.assertEqual(first['families']['quality']['batch']['status'],'complete')
            with sqlite3.connect(root/'research_nav.sqlite3') as db:
                self.assertEqual(db.execute('SELECT payload FROM nav_batch_state WHERE id=?',(legacy_id,)).fetchone()[0],original)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM nav_batch_state').fetchone()[0],2)
            second=run(root,family='quality',now=self.clock(7))
            self.assertEqual(second['as_of_ms'],self.start+7*BAR_MS)

    def test_config_change_gets_new_frozen_batch_and_series_without_overwriting_old(self):
        populations=self.tagged_populations()
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',side_effect=lambda _:populations), \
                patch('research_nav.fetch_inputs',side_effect=self.fetch):
            root=Path(folder)
            old=run(root,family='quality',offline=True,now=self.clock(3))
            old_experiment=old['families']['quality']['experiment_id']
            populations=self.tagged_populations('b'*64)
            new=run(root,family='quality',now=self.clock(5))
            self.assertNotEqual(old_experiment,new['families']['quality']['experiment_id'])
            self.assertNotEqual(old['families']['quality']['batch']['id'],new['families']['quality']['batch']['id'])
            self.assertEqual(new['family_as_of_ms']['quality'],self.start+5*BAR_MS)
            with sqlite3.connect(root/'research_nav.sqlite3') as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM nav_batch_state').fetchone()[0],2)
                reports=[json.loads(row[0]) for row in db.execute('SELECT payload FROM reports')]
                self.assertTrue(any(row.get('experiment_id')==old_experiment for row in reports))
                self.assertTrue(all(new['families']['quality']['experiment_id'] in json.loads(row[0])['series']
                                    for row in db.execute('SELECT payload FROM nav_records')))

    def test_missing_current_identity_is_incomplete_not_flat_profit_or_complete(self):
        with tempfile.TemporaryDirectory() as folder, patch('research_nav.fetch_inputs') as fetch:
            root=Path(folder)
            result=run(root,family='quality',now=self.clock(3))
            fetch.assert_not_called()
            quality=result['families']['quality']
            self.assertEqual(quality['identity_status'],'unavailable')
            self.assertEqual(quality['batch']['status'],'collecting')
            for account in result['portfolios'].values():
                self.assertEqual(account['status'],'incomplete_data')
                self.assertIsNone(account['nav_usdt'])
                self.assertEqual(account['curve'],[])
                self.assertEqual(account['input_errors'][0]['reason'],'CURRENT_EXPERIMENT_IDENTITY_UNAVAILABLE')
            # A known configuration with genuinely no entries remains distinct.
            (root/'binance_strength_ranking.json').write_text(json.dumps({'metadata':{'versions':{
                'strategy_version':STRATEGY_VERSION,'strategy_config_hash':'a'*64}}}))
            known=run(root,family='quality',offline=True,now=self.clock(5))
            self.assertEqual(known['families']['quality']['identity_status'],'verified')
            self.assertEqual(known['families']['quality']['batch']['status'],'complete')
            self.assertEqual(known['portfolios']['quality_baseline']['status'],'no_entries')


if __name__=='__main__':
    unittest.main()
