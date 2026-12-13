"""Exercise Python imports with only the files staged in the Docker native builder."""
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class NativeBuilderTests(unittest.TestCase):
    def test_builder_imports_without_runtime_sources(self):
        project = Path(__file__).resolve().parents[1]
        stage = (project/'Dockerfile').read_text().split(' AS native-builder', 1)[1]
        stage = stage.split('RUN python scripts/build_rust_core.py', 1)[0]
        with tempfile.TemporaryDirectory() as temp:
            for line in stage.splitlines():
                if not line.startswith('COPY ') or line.startswith('COPY --from='):
                    continue
                _, *sources, target = shlex.split(line)
                for source in sources:
                    if source.endswith('.py'):
                        dest = Path(temp) / target
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(project / source, dest / source if target == './' else dest)
            subprocess.run([sys.executable, '-I', '-B', '-S', '-c',
                            "import runpy; runpy.run_path('scripts/build_rust_core.py'); "
                            "from pipeline_utils import atomic_write_json"],
                           cwd=temp, check=True, timeout=10)
