"""Compare a fixed ranking snapshot without fetching data or changing its input."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from liquidity_ranking import compare_liquidity_ranking
from pipeline_utils import atomic_write_json


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True, help='Fixed ranking JSON; read only.')
    parser.add_argument('--output', type=Path, required=True, help='Separate research comparison JSON.')
    args = parser.parse_args()
    source, destination = args.input.resolve(), args.output.resolve()
    if source == destination or (destination.exists() and source.samefile(destination)):
        parser.error('--output must be a different file from --input')
    original = source.read_bytes()
    payload = json.loads(original)
    if not isinstance(payload, dict) or not isinstance(payload.get('ranking'), list):
        parser.error('--input must contain a ranking array')
    result = compare_liquidity_ranking(payload['ranking'])
    result['metadata']['source'] = {
        'input_path': str(source), 'sha256': hashlib.sha256(original).hexdigest(),
        'generated_utc': (payload.get('metadata') or {}).get('generated_utc'),
        'signal_bar_close_utc': (payload.get('metadata') or {}).get('signal_bar_close_utc'),
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(destination, result)
    print(json.dumps({key: result['metadata'][key] for key in (
        'status', 'input_count', 'liquidity_eligible_count', 'original_top10_count',
        'original_top10_illiquid_count', 'liquid_top10_count',
        'liquid_top10_passing_recorded_gates_count', 'factor_precision')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
