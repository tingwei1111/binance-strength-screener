"""Partial research must remain retryable without redoing scans or Telegram."""
from datetime import timedelta
import unittest
from unittest.mock import Mock, patch

import pipeline_postprocess as post
from pipeline_utils import atomic_write_json
from tests import test_pipeline_postprocess as fixtures


class ResearchCoverageTests(unittest.TestCase):
    setUp = fixtures.PostprocessTests.setUp
    job = fixtures.PostprocessTests.job
    state = fixtures.PostprocessTests.state

    def test_partial_coverage_survives_restart_and_resumes_only_research(self):
        _, _, _, commit = self.job()
        send = Mock(return_value={"sent_messages": 1})
        partial = {"status": "deferred", "record": {"run_id": "first"},
                   "outcomes": {"coverage_complete": False, "pending_mature_jobs": 2,
                                "deferred_next_retry_utc": (self.now + timedelta(minutes=8)).isoformat()}}
        research = Mock(side_effect=[partial, {"status": "success", "record": {"run_id": "first"},
                            "outcomes": {"coverage_complete": True, "pending_mature_jobs": 0}}])
        callbacks = {"telegram": send, "research": research}
        first = post.recover_postprocess(self.directory, now=self.now, callbacks=callbacks)
        self.assertEqual([r["status"] for r in first], ["success", "retry_pending"])
        self.assertNotIn("completed_utc", self.state("research"))
        status = post.read_json(self.directory / "daily_pipeline_status.json")
        self.assertEqual(status["status"], "success")
        self.assertEqual(status["research_postprocess_status"], "retry_pending")
        self.assertEqual(post.read_json(self.directory / "research_update_status.json"), partial)
        self.assertEqual(post.recover_postprocess(self.directory, now=self.now + timedelta(minutes=6),
                                                 callbacks=callbacks), [])
        resumed = post.recover_postprocess(self.directory, now=self.now + timedelta(minutes=9), callbacks=callbacks)
        self.assertEqual([(r["phase"], r["status"]) for r in resumed], [("research", "success")])
        self.assertEqual(send.call_count, 1)
        self.assertEqual(post.read_json(self.directory / "data_commit.json"), commit)

    def test_only_current_legacy_partial_success_is_reopened_with_audit(self):
        path, _, _, _ = self.job()
        legacy = {"status": "success", "attempts": 2, "completed_utc": self.now.isoformat(),
                  "result": {"status": "success_with_warnings", "outcomes": {
                      "errors": {"AAAUSDT": "BINANCE_BUDGET_WAIT"}}}}
        atomic_write_json(path.with_name("research.json"), legacy)
        research = Mock(return_value={"status": "success", "outcomes": {"coverage_complete": True}})
        result = post.recover_postprocess(self.directory, phase="research", now=self.now,
                                         callbacks={"research": research})
        self.assertEqual(result[0]["attempts"], 3)
        self.assertEqual(self.state("research")["completion_repair"]["previous_status"], "success")
        atomic_write_json(path.with_name("research.json"), legacy)
        self.job("newer", now=self.now + timedelta(minutes=1))
        self.assertEqual(post.recover_postprocess(self.directory, phase="research", execution_id="first",
                         now=self.now + timedelta(minutes=2), callbacks={"research": research}), [])

    def test_ingested_retry_uses_outcomes_only_and_frozen_cutoff(self):
        path, archive, _, _ = self.job()
        job = post.read_json(path)
        atomic_write_json(path.with_name("research_update_status.json"), {
            "status": "deferred", "record": {"run_id": "first"},
            "outcomes": {"coverage_complete": False}})
        with patch.object(post, "_run_command") as command:
            post.run_research(self.directory, job, archive)
        first = command.call_args_list[0].args[0]
        self.assertIn("--outcomes-only", first)
        self.assertEqual(first[first.index("--source-run-id") + 1], "first")
        self.assertEqual(first[first.index("--outcomes-cutoff-utc") + 1], job["generated_utc"])

    def test_future_unmatured_horizons_do_not_keep_phase_open(self):
        self.job()
        research = Mock(return_value={"status": "success", "outcomes": {
            "coverage_complete": True, "pending_mature_jobs": 0, "pending_unmatured_jobs": 30}})
        result = post.recover_postprocess(self.directory, phase="research", now=self.now,
                                         callbacks={"research": research})
        self.assertEqual(result[0]["status"], "success")

    def test_ingestion_only_retry_does_not_conflict_with_outcomes_only(self):
        path, archive, _, _ = self.job()
        job = post.read_json(path)
        job["research_options"]["skip_outcomes"] = True
        atomic_write_json(path.with_name("research_update_status.json"), {
            "status": "success", "record": {"run_id": "first"}})
        with patch.object(post, "_run_command") as command:
            post.run_research(self.directory, job, archive)
        first = command.call_args_list[0].args[0]
        self.assertIn("--skip-outcomes", first)
        self.assertNotIn("--outcomes-only", first)
