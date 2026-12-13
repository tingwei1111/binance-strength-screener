"""Offline exit benchmark on frozen TradingView v3.2 entries and USDT perpetual 5m bars."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from exit_comparison import MODEL, compare_exits
from pipeline_utils import atomic_write_json, atomic_write_text
from strategy_research import BAR_MS, HORIZON_MS, timestamp, validate_path, replay
from scripts.prepare_exit_benchmark import CHECKSUMS, REVISION

TV = ROOT / 'docs' / 'v32_validation'
FUNDING = ROOT / 'docs' / 'v31_validation'
START = timestamp('2026-02-01T00:00:00Z')
END = timestamp('2026-08-01T00:00:00Z')
TICKS = {'BTCUSDT': .10, 'ETHUSDT': .01}
MODES = {'A': 'A: RSI + BB', 'B': 'B: BB only'}


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat().replace('+00:00', 'Z')


def source(path, hashes, expected=None):
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if expected is not None and digest != expected:
        raise ValueError(f'INPUT_HASH_MISMATCH: {path.name}')
    hashes[path.name] = digest
    return raw.decode('utf-8-sig')


def read_entries(symbol, mode, manifest, hashes):
    name = f'{symbol[:3].lower()}_{mode.lower()}_legacy10.csv'
    run, = [r for r in manifest['runs'] if r['file'] == name]
    rows = csv.DictReader(io.StringIO(source(TV / name, hashes, run['sha256'])))
    entries = {}
    for record in rows:
        trade = json.loads(record['訊息'])
        if trade['kind'] != 'trade':
            continue
        at = trade['entry_time']
        if (trade['symbol'] != 'BINANCE:' + symbol + '.P' or trade['mode'] != MODES[mode]
                or trade['model_ticks'] != 10 or type(at) is not int or at % BAR_MS
                or trade['signal_time'] + 900000 != at or at in entries):
            raise ValueError(f'INVALID_OR_DUPLICATE_ENTRY: {name} {at}')
        # Project out every field derived from the old exit, including P&L.
        entries[at] = (trade['entry'], trade['distance'])
    if len(entries) != run['closed']:
        raise ValueError(f'INCOMPLETE_TV_ENTRIES: {name}')
    return entries


def read_funding(symbol, hashes):
    data = json.loads(source(FUNDING / (symbol + '_funding.json'), hashes))
    through = END + HORIZON_MS
    if data['start'] > START or data['end'] < through:
        raise ValueError('INCOMPLETE_FUNDING_WINDOW')
    events = [e for e in data['records'] if START <= e['fundingTime'] < through]
    # Both contracts settled every eight hours in this archived sample.
    # Validate each slot, but use exact settlement milliseconds for charges.
    slots = range(START, through, 8 * 3600000)
    if len(events) != len(slots):
        raise ValueError('INCOMPLETE_FUNDING_SLOTS')
    for event, slot in zip(events, slots):
        mark, rate = float(event['markPrice']), float(event['fundingRate'])
        if (event['symbol'] != symbol or not 0 <= event['fundingTime'] - slot < 1000
                or not math.isfinite(mark) or mark <= 0 or not math.isfinite(rate)):
            raise ValueError('INVALID_FUNDING_EVENT')
    return events


def read_market(path, hashes):
    # Reserve an extra day after the end of the entry window. No late entry
    # is dropped or closed at a month boundary.
    data = {}
    for row in csv.DictReader(io.StringIO(source(path, hashes))):
        at = int(row['open_time'])
        if not START <= at < END + HORIZON_MS:
            continue
        if at in data or at % BAR_MS or int(row['close_time']) != at + BAR_MS - 1:
            raise ValueError(f'INVALID_OR_DUPLICATE_BAR: {path.name} {at}')
        data[at] = dict(open_time=at, close_time=at + BAR_MS - 1,
                        **{k: float(row[k]) for k in ('open', 'high', 'low', 'close')})
    validate_path(list(data.values()), START, END + HORIZON_MS)
    return data


def sample(symbol, mode, at, entry, distance, bars, events):
    if not START <= at < END or at % BAR_MS or not 0 < distance < entry:
        raise ValueError('INVALID_ENTRY')
    path = [bars[t] for t in range(at, at + HORIZON_MS, BAR_MS)]
    # The archived fills already include TradingView's ten ticks. This check
    # catches wrong symbols, shifted clocks and accidental spot substitutions.
    if not math.isclose(entry, path[0]['open'] + 10 * TICKS[symbol], rel_tol=0, abs_tol=1e-7):
        raise ValueError(f'ENTRY_OPEN_MISMATCH: {symbol} {at}')
    return {'row': {'symbol': symbol, 'mode': mode, 'candidate_id': f'tv32:{mode}:{symbol}:{at}',
                    'simulated_entry_price': entry, 'initial_stop': entry - distance,
                    'quote_observed_utc': utc(at)},
            'bars': path, 'funding_checked': True, 'through_ms': at + HORIZON_MS,
            'funding': [e for e in events if at < e['fundingTime'] <= at + HORIZON_MS]}


def benchmark(market_dir, *, include_trades=False):
    hashes = {}
    manifest = json.loads(source(TV / 'run_manifest.json', hashes))
    groups = {mode: [] for mode in MODES}
    per_symbol = {mode: {} for mode in MODES}
    for symbol in TICKS:
        bars = read_market(market_dir / (symbol + '.csv'), hashes)
        if hashes[symbol + '.csv'] != CHECKSUMS[symbol]:
            raise ValueError('MIRROR_DATA_MISMATCH: ' + symbol)
        events = read_funding(symbol, hashes)
        for mode in MODES:
            entries = read_entries(symbol, mode, manifest, hashes)
            selected = [sample(symbol, mode, at, entry, distance, bars, events)
                        for at, (entry, distance) in entries.items() if START <= at < END]
            groups[mode].extend(selected)
            report = compare_exits(selected)
            report.pop('trades')
            report.update(source_n=len(entries), excluded_by_time=len(entries) - len(selected))
            per_symbol[mode][symbol] = report
    modes = {}
    for mode, samples in groups.items():
        report = compare_exits(samples)
        # Independently cross-check that the original 1R exit policy still
        # gives the same economics on every captured path, including funding.
        one_r = {t['candidate_id']: t['policies']['1R'] for t in report['trades']}
        for item in samples:
            row = item['row']
            old = replay(dict(row, strategy_version='2.12.0'), item['bars'],
                         item['funding'], item['through_ms'])
            new = one_r[row['candidate_id']]
            if (any(old[k] != new[k] for k in ('exit_reason', 'exit_ms', 'execution_ambiguous'))
                    or not math.isclose(old['net_r'], new['net_r'], abs_tol=1e-12, rel_tol=0)):
                raise ValueError('BASELINE_1R_MISMATCH')
        report['one_r_crosschecked'] = len(one_r)
        if not include_trades:
            report.pop('trades')
        total = sum(r['source_n'] for r in per_symbol[mode].values())
        report.update(by_symbol=per_symbol[mode], source_n=total,
                      excluded_by_time=total - len(samples))
        modes[mode] = report
    keys_a, keys_b = [
        {(s['row']['symbol'], s['row']['quote_observed_utc']) for s in groups[mode]}
        for mode in ('A', 'B')
    ]
    return {'benchmark': 'tv32-usdt-perp-v1', 'model': MODEL, 'promotion_allowed': False,
            'market_data_revision': REVISION,
            'entry_start_utc': utc(START), 'entry_end_exclusive_utc': utc(END),
            'shared_symbol_entry_times': len(keys_a & keys_b),
            'distinct_symbol_entry_times': len(keys_a | keys_b),
            'input_sha256': hashes, 'mode_labels': MODES, 'modes': modes,
            'limits': [
                'Frozen TradingView v3.2 BTC/ETH long entries only. No screener READY or live performance.',
                'Entries are conditional on original strategy exits and cooldown. Overlapping signals remain.',
                'A and B overlap. Each mode pools equal price-risk observations, never portfolio returns.',
                'Recorded entry includes 10 ticks. Original stop distance, 5m USDT perpetual path, '
                'published funding over (entry, exit], 5 bps fees per side, 15 bps exit impact.',
                'OHLC timing approximates fills at bar boundaries. Common excludes ambiguity across '
                'all policies. Sensitivity uses stop first. No threshold tuning or promotion.',
            ]}


def trade_export(report, path):
    rows = []
    for mode, summary in report['modes'].items():
        for entry in summary['trades']:
            row = dict(mode=mode, symbol=entry['symbol'], entry_utc=utc(entry['entry_ms']),
                       entry=round(entry['entry_price'], 8), stop=round(entry['initial_stop'], 8),
                       estimated_cost_r=round(entry['estimated_cost_r'], 8), ambiguous=entry['ambiguous'])
            for key, value in entry['policies'].items():
                row[key + '_net_r'] = round(value['net_r'], 10)
                row[key + '_reason'] = value['exit_reason']
            rows.append(row)
    if not rows:
        raise ValueError('EMPTY_TRADINGVIEW_EXPORT')
    buffer = io.StringIO(newline='')
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_text(path, buffer.getvalue(), encoding='utf-8-sig')


def stress_export(report, path):
    """One row per scenario, preserving the common denominator for each test."""
    buffer = io.StringIO(newline='')
    writer = csv.writer(buffer, lineterminator='\n')
    writer.writerow(['mode', 'scenario', 'slice', 'cost_multiplier', 'exit', 'eligible',
                     'retained', 'mean_net_r', 'win_rate', 'net_r_per_opportunity',
                     'mean_delta_vs_retained_1r'])

    def emit(mode, scenario, label, denominator, grid):
        for multiplier, results in grid.items():
            for policy, item in results.items():
                values = [item[k] for k in ('mean_net_r', 'win_rate', 'net_r_per_opportunity',
                                           'mean_delta_vs_1r')]
                writer.writerow([mode, scenario, label, multiplier, policy, denominator,
                                 item['n'], *(None if x is None else round(x, 10) for x in values)])

    for mode, group in report['modes'].items():
        test = group['stress']
        emit(mode, 'baseline', '', test['common_n'], test['costs'])
        emit(mode, 'targets', '', test['targets']['common_n'], test['targets']['costs'])
        for cap, band in test['cost_caps'].items():
            emit(mode, 'cost_cap_r', cap, test['common_n'], band['costs'])
        for field in ('by_month', 'by_symbol'):
            for label, sides in test[field].items():
                for side, items in sides.items():
                    emit(mode, field + '_' + side, label, items['1R']['n'], {'1x': items})
    atomic_write_text(path, buffer.getvalue(), encoding='utf-8-sig')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market-dir', type=Path, required=True,
                        help='BTCUSDT.csv and ETHUSDT.csv, UTC open_time/close_time in ms plus open,high,low,close')
    parser.add_argument('--output', type=Path, default=Path('output/tv_perp_benchmark.json'))
    parser.add_argument('--include-trades', action='store_true',
                        help='Include all exit legs in the JSON and export a companion CSV')
    args = parser.parse_args()
    if args.output.suffix.lower() != '.json' or args.output.resolve().is_relative_to((ROOT/'docs').resolve()):
        parser.error('Use a JSON output outside the archived documentation.')
    result = benchmark(args.market_dir, include_trades=args.include_trades)
    if args.include_trades:
        trade_export(result, args.output.with_suffix('.csv'))
        stress_export(result, args.output.with_suffix('.stress.csv'))
    atomic_write_json(args.output, result)
    print(json.dumps({mode: {key: result['modes'][mode][key] for key in
                             ('n', 'common_n', 'ambiguous_n', 'excluded_by_time')} for mode in MODES}))


if __name__ == '__main__':
    main()
