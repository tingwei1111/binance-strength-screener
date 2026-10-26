"""Real local processes: timeout cleanup must reach pipeline grandchildren."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from process_control import run_process_tree


@unittest.skipUnless(os.name == 'posix', 'the pipeline uses POSIX advisory locks')
class ProcessTreeTests(unittest.TestCase):
    def test_completion_retains_output_environment_and_return_code(self):
        with tempfile.TemporaryDirectory() as folder:
            result = run_process_tree(
                [sys.executable, '-c',
                 'import os,sys; print(os.getcwd()); print(os.environ["PIPELINE_TEST_VALUE"]); '
                 'print("diagnostic",file=sys.stderr); sys.exit(7)'],
                timeout=5, cwd=folder,
                env=dict(os.environ, PIPELINE_TEST_VALUE='test-value'),
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 7)
            self.assertEqual(Path(result.stdout.splitlines()[0]).resolve(), Path(folder).resolve())
            self.assertIn('test-value', result.stdout)
            self.assertEqual(result.stderr.strip(), 'diagnostic')

    def test_timeout_kills_grandchild_even_when_leader_exits_on_term(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            child_code = (
                'import os,signal,time; from pathlib import Path; '
                'signal.signal(signal.SIGTERM,signal.SIG_IGN); '
                f'Path({str(root / "child-ready")!r}).write_text(str(os.getpid())); '
                'time.sleep(1.5); '
                f'Path({str(root / "orphan-write")!r}).write_text("orphan"); '
                'time.sleep(20)'
            )
            parent_code = (
                'import sys; from run_daily_pipeline import run_command; '
                f'run_command([sys.executable,"-c",{child_code!r}])'
            )
            child_pid = None
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    run_process_tree([sys.executable, '-c', parent_code], timeout=0.6,
                                     cwd=Path(__file__).resolve().parents[1])
                self.assertTrue((root / 'child-ready').exists())
                child_pid = int((root / 'child-ready').read_text())
                time.sleep(1.1)
                self.assertFalse((root / 'orphan-write').exists())
            finally:
                # Keep even a failing regression test from leaving a process.
                if child_pid is None and (root / 'child-ready').exists():
                    child_pid = int((root / 'child-ready').read_text())
                if child_pid is not None:
                    try:
                        os.kill(child_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def test_timeout_releases_inherited_stage_lock_before_return(self):
        import fcntl
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            child_code = (
                'import fcntl,time; from pathlib import Path; '
                f'f=open({str(root / "stage.lock")!r},"w"); '
                'fcntl.flock(f,fcntl.LOCK_EX); '
                f'Path({str(root / "locked")!r}).touch(); '
                'time.sleep(20)'
            )
            parent_code = (
                'import subprocess,sys,time; '
                f'subprocess.Popen([sys.executable,"-c",{child_code!r}]); '
                'time.sleep(20)'
            )
            with self.assertRaises(subprocess.TimeoutExpired):
                run_process_tree([sys.executable, '-c', parent_code], timeout=0.6,
                                 capture_output=True, text=True)
            self.assertTrue((root / 'locked').exists())
            with (root / 'stage.lock').open('a') as handle:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(handle, fcntl.LOCK_UN)


if __name__ == '__main__':
    unittest.main()
