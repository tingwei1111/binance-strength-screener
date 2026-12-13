"""Post-commit work must survive restarts without rescanning or mixed lineage."""
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import pipeline_postprocess as post
import run_daily_pipeline as pipeline
from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock


def make_staging(path, execution_id, now):
    path.mkdir(parents=True, exist_ok=True)
    metadata = {
        "execution_id": execution_id,
        "generated_utc": now.isoformat(),
        "signal_bar_close_utc": (now - timedelta(minutes=1)).isoformat(),
        "schedule": {"expected_taipei": now.astimezone(timezone(timedelta(hours=8))).isoformat()},
        "versions": {"strategy_version": "fixture"},
    }
    for name in pipeline.PUBLISHED_FILES:
        (path / name).write_text(name)
    atomic_write_json(path / "binance_strength_ranking.json", {"metadata": metadata, "ranking": []})
    atomic_write_json(path / "pending_execution.json", {
        "execution_id": execution_id, "signal_bar_close_utc": metadata["signal_bar_close_utc"],
        "candidates": [],
    })
    for name in ("binance_derivatives_top50.json", pipeline.DERIVATIVE_HISTORY_FILE):
        atomic_write_json(path / name, {"metadata": {
            "execution_id": execution_id, "source_signal_bar_close_utc": metadata["signal_bar_close_utc"],
        }, "symbols": []})
    return metadata


class PostprocessTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.directory = self.root / "data"
        self.directory.mkdir()
        self.config = self.root / "config.json"
        self.config.write_text("{}")
        self.now = datetime.now(timezone.utc).replace(microsecond=0)

    def job(self, execution_id="first", *, published=True, activated=True, now=None, **options):
        staging = self.root / (execution_id + "-staging")
        metadata = make_staging(staging, execution_id, now or self.now)
        archive = pipeline.archive_outputs(
            staging, self.directory, metadata=metadata,
            extra_files={pipeline.DERIVATIVE_HISTORY_FILE: staging / pipeline.DERIVATIVE_HISTORY_FILE})
        job_path = post.prepare_job(self.directory, archive, metadata=metadata, config_path=self.config,
                                   pipeline_summary=metadata, **options)
        commit = None
        if published:
            commit = pipeline.publish_outputs(staging, self.directory, metadata=metadata)
            if activated:
                post.activate_job(self.directory, execution_id, commit)
        return job_path, archive, metadata, commit

    def state(self, phase, execution_id="first"):
        return post.read_json(post.job_directory(self.directory, execution_id) / (phase + ".json"))

    def test_uncommitted_archive_is_never_processed(self):
        self.job(published=False)
        callback = Mock()
        self.assertEqual(post.recover_postprocess(self.directory, callbacks={"telegram": callback, "research": callback}), [])
        callback.assert_not_called()
        self.assertFalse((self.directory / "daily_pipeline_status.json").exists())

    def test_explicit_skip_flags_persist_across_recovery(self):
        self.job(skip_telegram=True, skip_research=True)
        callback = Mock()
        self.assertEqual(post.recover_postprocess(self.directory,
                                                 callbacks={"telegram": callback, "research": callback}), [])
        callback.assert_not_called()
        status = post.read_json(self.directory / "daily_pipeline_status.json")
        self.assertEqual(status["telegram"], "skipped")
        self.assertEqual(status["research"]["status"], "skipped")

    def test_publish_before_activate_crash_recovers_and_releases_shared_lock(self):
        path, archive, metadata, _ = self.job(activated=False)
        calls = []
        def callback(directory, job, source):
            with exclusive_lock(directory / ".daily_pipeline.lock"):
                self.assertEqual(source, archive)
                self.assertTrue((source / pipeline.DERIVATIVE_HISTORY_FILE).is_file())
            calls.append(job["execution_id"])
            return {"status": "success"}
        result = post.recover_postprocess(self.directory, now=self.now,
                                         callbacks={"telegram": callback, "research": callback})
        self.assertEqual([r["phase"] for r in result], ["telegram", "research"])
        self.assertEqual(calls, ["first", "first"])
        self.assertEqual(post.read_json(path)["commit_status"], "committed")
        status = post.read_json(self.directory / "daily_pipeline_status.json")
        self.assertEqual(status["execution_id"], "first")
        self.assertEqual(status["schedule"], metadata["schedule"])
        self.assertEqual(status["telegram"], "delivered_or_already_complete")

    def test_reconcile_activated_job_repairs_status_without_network(self):
        self.job()
        with patch.object(post, "deliver_telegram") as send, patch.object(post, "run_research") as research:
            self.assertEqual(post.reconcile_current_commit(self.directory)["execution_id"], "first")
        send.assert_not_called()
        research.assert_not_called()
        self.assertEqual(post.read_json(self.directory / "daily_pipeline_status.json")["telegram"], "pending")

    def test_reconcile_old_commit_preserves_newer_prepublication_failure(self):
        self.job()
        status_path = self.directory / "daily_pipeline_status.json"
        failed = {"status": "failed", "execution_id": "newer-failed",
                  "data_commit_status": "not_committed", "error": "upstream failed",
                  "started_utc": (self.now + timedelta(hours=4)).isoformat()}
        atomic_write_json(status_path, failed)
        post.reconcile_current_commit(self.directory)
        self.assertEqual(post.read_json(status_path), failed)

    def test_watcher_can_update_pending_before_crashed_publication_is_reconciled(self):
        path, archive, metadata, original_commit = self.job(activated=False)
        from pending_execution import refresh_commit_marker
        with exclusive_lock(self.directory / ".daily_pipeline.lock"):
            pending_path = self.directory / "pending_execution.json"
            pending = post.read_json(pending_path)
            pending["checked_utc"] = (self.now + timedelta(minutes=1)).isoformat()
            atomic_write_json(pending_path, pending)
            refresh_commit_marker(self.directory / "data_commit.json", pending_path)
        current = post.read_json(self.directory / "data_commit.json")
        self.assertNotEqual(current["artifacts"]["pending_execution.json"], original_commit["artifacts"]["pending_execution.json"])
        post.reconcile_current_commit(self.directory)
        self.assertEqual(post.read_json(path)["commit_status"], "committed")
        self.assertNotIn("checked_utc", post.read_json(archive / "pending_execution.json"))
        self.assertEqual(post.read_json(self.directory / "daily_pipeline_status.json")["execution_id"], metadata["execution_id"])

    def test_changed_pending_from_another_run_cannot_activate_job(self):
        self.job(activated=False)
        from pending_execution import refresh_commit_marker
        pending_path = self.directory / "pending_execution.json"
        pending = post.read_json(pending_path)
        pending["execution_id"] = "different-run"
        atomic_write_json(pending_path, pending)
        refresh_commit_marker(self.directory / "data_commit.json", pending_path)
        with self.assertRaises(post.SnapshotError):
            post.reconcile_current_commit(self.directory)

    def test_notification_failure_does_not_prevent_research_or_duplicate_commits(self):
        _, _, _, commit = self.job()
        send = Mock(side_effect=[OSError("private token must not enter journal"), {"sent_messages": 1}])
        research = Mock(return_value={"status": "success"})
        callbacks = {"telegram": send, "research": research}
        first = post.recover_postprocess(self.directory, now=self.now, callbacks=callbacks)
        self.assertEqual([r["status"] for r in first], ["retry_pending", "success"])
        self.assertNotIn("private token", json.dumps(self.state("telegram")))
        self.assertEqual(post.recover_postprocess(self.directory, now=self.now + timedelta(seconds=30), callbacks=callbacks), [])
        second = post.recover_postprocess(self.directory, now=self.now + timedelta(seconds=61), callbacks=callbacks)
        self.assertEqual([r["status"] for r in second], ["success"])
        self.assertEqual(research.call_count, 1)
        self.assertEqual(post.read_json(self.directory / "data_commit.json"), commit)
        self.assertEqual(len(list((self.directory / "history").glob("*/*/*/*/*/manifest.json"))), 1)

    def test_stale_notification_is_expired_but_research_still_runs(self):
        self.job(now=self.now - timedelta(minutes=31))
        send = Mock()
        research = Mock(return_value={"status": "success"})
        results = post.recover_postprocess(self.directory, now=self.now,
                                          callbacks={"telegram": send, "research": research})
        self.assertEqual([r["status"] for r in results], ["expired", "success"])
        self.assertEqual(post.read_json(self.directory / "daily_pipeline_status.json")["telegram"], "expired")
        send.assert_not_called()
        self.assertEqual(self.state("telegram")["error_type"], "RankingFreshnessExpired")

    def test_old_research_uses_archive_and_never_replaces_newer_status(self):
        _, archive, _, _ = self.job()
        self.job("newer", now=self.now + timedelta(minutes=1))
        post.reconcile_current_commit(self.directory)
        send = Mock()
        def research(directory, job, source):
            self.assertEqual(source, archive)
            self.assertEqual(post.read_json(source / "pending_execution.json")["execution_id"], "first")
            return {"status": "success", "run": "first"}
        results = post.recover_postprocess(self.directory, execution_id="first", now=self.now,
                                          callbacks={"telegram": send, "research": research})
        self.assertEqual([r["status"] for r in results], ["superseded", "success"])
        send.assert_not_called()
        self.assertEqual(post.read_json(self.directory / "daily_pipeline_status.json")["execution_id"], "newer")
        self.assertFalse((self.directory / "research_update_status.json").exists())

    def test_tampered_archive_is_rejected_before_any_callback(self):
        _, archive, _, _ = self.job()
        source = archive / pipeline.DERIVATIVE_HISTORY_FILE
        source.chmod(0o644)
        source.write_text('{"tampered":true}')
        callback = Mock()
        with self.assertRaises(post.SnapshotError):
            post.recover_postprocess(self.directory, callbacks={"telegram": callback, "research": callback})
        callback.assert_not_called()

    def test_research_lock_does_not_block_notification_recovery(self):
        self.job()
        send = Mock(return_value={})
        research = Mock()
        with exclusive_lock(self.directory / ".pipeline_postprocess_research.lock"):
            result = post.recover_postprocess(self.directory, now=self.now,
                                             callbacks={"telegram": send, "research": research})
        self.assertEqual([r["phase"] for r in result], ["telegram"])
        research.assert_not_called()

    def test_running_phase_after_crash_retries_after_cooldown(self):
        path, _, _, _ = self.job()
        atomic_write_json(path.with_name("research.json"), {
            "status": "running", "attempts": 1,
            "next_retry_utc": (self.now + timedelta(minutes=5)).isoformat(),
        })
        research = Mock(return_value={"status": "success"})
        self.assertEqual(post.recover_postprocess(self.directory, phase="research", now=self.now,
                                                 callbacks={"research": research}), [])
        result = post.recover_postprocess(self.directory, phase="research", now=self.now + timedelta(minutes=6),
                                         callbacks={"research": research})
        self.assertEqual(result[0]["attempts"], 2)
        self.assertEqual(result[0]["status"], "success")

    def test_failing_old_research_yields_to_new_run_on_next_recovery(self):
        self.job()
        self.job("newer", now=self.now + timedelta(minutes=1))
        attempted = []
        def research(directory, job, archive):
            attempted.append(job["execution_id"])
            if job["execution_id"] == "first":
                raise OSError("offline")
            return {"status": "success"}
        post.recover_postprocess(self.directory, phase="research", now=self.now,
                                 callbacks={"research": research}, limit=1)
        post.recover_postprocess(self.directory, phase="research", now=self.now + timedelta(minutes=15),
                                 callbacks={"research": research}, limit=1)
        self.assertEqual(attempted, ["first", "newer"])

    def test_latest_fresh_notification_precedes_superseded_backlog(self):
        self.job(now=self.now - timedelta(hours=4))
        self.job("newer")
        send = Mock(return_value={})
        result = post.recover_postprocess(self.directory, phase="telegram", now=self.now,
                                         callbacks={"telegram": send}, limit=1)
        self.assertEqual(result[0]["execution_id"], "newer")
        self.assertEqual(result[0]["status"], "success")
        self.assertEqual(self.state("telegram")["status"], "pending")

    def test_partial_notification_retry_keeps_payload_and_existing_dedupe(self):
        _, archive, metadata, _ = self.job()
        attempts = []
        failed = [False]
        class Client:
            def send_html(self, chat, message):
                attempts.append(message)
                if message == "second" and not failed[0]:
                    failed[0] = True
                    raise OSError("offline")
                return {"message_id": len(attempts)}
            def send_document(self, *args, **kwargs):
                return {"message_id": 100}
        with patch("telegram_delivery.load_ranking", return_value=(metadata, [])), \
             patch("telegram_delivery.load_derivative_enrichment", return_value=({}, {})), \
             patch("telegram_delivery.load_pre_breakout", return_value={}), \
             patch("telegram_delivery.build_messages", side_effect=[["first", "second"], ["clock changed"]]) as build, \
             patch("telegram_delivery.read_config", return_value={"bot_token": "fake", "chat_id": "123"}), \
             patch("telegram_delivery.TelegramClient", return_value=Client()):
            first = post.recover_postprocess(self.directory, phase="telegram", now=self.now)
            self.assertEqual(first[0]["status"], "retry_pending")
            second = post.recover_postprocess(self.directory, phase="telegram", now=self.now + timedelta(seconds=61))
        self.assertEqual(second[0]["status"], "success")
        self.assertEqual(attempts, ["first", "second", "second"])
        self.assertEqual(build.call_count, 1)
        self.assertTrue((self.directory / "telegram_delivery_state.json").exists())

    def test_research_commands_read_only_archived_inputs_after_staging_deleted(self):
        path, archive, _, _ = self.job()
        import shutil
        shutil.rmtree(self.root / "first-staging")
        calls = []
        def command(args):
            calls.append(args)
            with exclusive_lock(self.directory / ".daily_pipeline.lock"):
                pass
            if "--status-file" in args:
                atomic_write_json(Path(args[args.index("--status-file") + 1]), {"status": "success"})
            elif "--output" in args:
                atomic_write_json(Path(args[args.index("--output") + 1]), {"status": "success"})
                atomic_write_json(Path(args[args.index("--net-output") + 1]), {"status": "no_data"})
        with patch.object(post, "_run_command", side_effect=command):
            result = post.recover_postprocess(self.directory, phase="research", now=self.now)
        self.assertEqual(result[0]["status"], "success")
        first = calls[0]
        for flag in ("--ranking", "--enrichment", "--history", "--ranking-source"):
            self.assertEqual(Path(first[first.index(flag) + 1]).parent, archive)
        self.assertEqual(post.read_json(self.directory / "research_update_status.json")["status"], "success")
        self.assertEqual(post.read_json(self.directory / "net_factor_report.json")["status"], "no_data")


class PipelineBoundaryTests(unittest.TestCase):
    def test_pipeline_commits_then_notifies_unlocked_and_defers_research(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "data"
            config = root / "config.json"
            config.write_text("{}")
            now = datetime.now(timezone.utc)
            summary = {}
            commands = []
            def generate(command):
                commands.append(Path(command[1]).name)
                with self.assertRaises(PipelineBusyError):
                    with exclusive_lock(output / ".daily_pipeline.lock"):
                        pass
                if "--execution-id" in command and "--output" in command:
                    execution_id = command[command.index("--execution-id") + 1]
                    staging = Path(command[command.index("--output") + 1]).parent
                    summary.update(make_staging(staging, execution_id, now))
                return ""
            def notify(directory, job, archive):
                with exclusive_lock(output / ".daily_pipeline.lock"):
                    self.assertEqual(post.read_json(directory / "data_commit.json")["execution_id"], job["execution_id"])
                raise OSError("offline")
            args = ["run_daily_pipeline.py", "--output-dir", str(output), "--config", str(config), "--disable-healthcheck"]
            with patch("sys.argv", args), patch.object(pipeline, "run_command", side_effect=generate), \
                 patch.object(pipeline, "validate_pipeline_outputs", side_effect=lambda *a, **k: dict(summary)), \
                 patch.object(post, "deliver_telegram", side_effect=notify) as send, \
                 patch("top50_forward_studies.launch_studies") as forward, \
                 patch.object(post, "run_research") as research:
                self.assertEqual(pipeline.main(), 0)
            forward.assert_called_once_with(output.resolve(), 'published_4h')
            send.assert_called_once()
            research.assert_not_called()
            self.assertNotIn("research_store.py", commands)
            status = post.read_json(output / "daily_pipeline_status.json")
            self.assertEqual(status["data_commit_status"], "committed")
            self.assertEqual(status["telegram"], "retry_pending")
            self.assertEqual(status["research"]["status"], "pending")
            self.assertEqual(status["success_scope"], "data_commit")
            job = post.read_json(post.job_directory(output, status["execution_id"]) / "job.json")
            self.assertTrue((Path(job["archive_dir"]) / pipeline.DERIVATIVE_HISTORY_FILE).is_file())


if __name__ == "__main__":
    unittest.main()
