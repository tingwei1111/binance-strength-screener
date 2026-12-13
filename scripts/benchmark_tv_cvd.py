#!/usr/bin/env python3
"""Offline spot CVD sign split on fixed TradingView v3.2 perpetual entries.

Use the original monthly ZIPs from https://data.binance.vision/data/spot/monthly/klines/
{symbol}/5m/{symbol}-5m-2026-{month}.zip. No downloads, ranking or policy changes.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import io
import math
from pathlib import Path
import sys
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pipeline_utils import atomic_write_json, atomic_write_text
from rank_binance_strength import INTERVAL_MS, calculate_shadow_cvd_metrics

ENTRIES = ROOT / 'docs' / 'tv32_exit_comparison.csv'
ENTRIES_SHA = 'a9f4519618a157d1bb5595019ad83d145af00181d3c456e0f211a9036c310c42'
FIVE_MIN_US = 300_000_000
# Original ZIP bytes in calendar order, January through July 2026.
SPOT_SHA = {
    'BTCUSDT': (
        '0b95c0dd7a22e374604527581a896930058e6d5426e55d34c9ec3e118a6b979e',
        '329314be85423f40b4ddcc77bde1c78c71bd8a7ff5915f342bf972b949e71e34',
        'e4a615e1558cd80acff53593a4659d3addc933bdbed1149ed252b8588aaccb3c',
        '396a694802d5ce56b78e770d534182ba2b0931932fdd0ced5d5ebbf18fa6398a',
        '06525e8a806eb976d9a9e1e71ccd324033e7cb95f69c8c9b8adf8265ac1e0194',
        '963dd95de6dc9c49727d1c3fb8c4746a22709b2f2abc014f088cdf4571be3b3b',
        '425f6e1a0de85dc99d8a7f17924bcb210c8f92100fb71e5993e1d197577b7053',
    ),
    'ETHUSDT': (
        'f2d482d2611be21f38d0d835b0a5628bc3d5787a10876dd36908529ed19fdb41',
        '1f583084182d61558324da9e1fc9ee86ab3d76038391197ddc3d7a05bcdae96e',
        'e6576396f0d01b93142b60cd0a2eecc226c78af0ab8cdadaa322b0653354dd13',
        '0f46e600fe25093063277f570bce8839eaf8fb0adbc0c852aaa90b8b523e7cbc',
        'd736dcbba5693765ab28580eb29f534206c74a59e13d1dfdb8235827bc8ba924',
        'a1ab99b4c178c3a86d4c6dbd234fb52e0ad6f7082440b3ef3223073de9f9b689',
        'b451892abab0f301b31e7c9288bf2c03d7c25cff5e887258e7a721596ed5c0d8',
    ),
}


def verified(path, expected):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f'INPUT_HASH_MISMATCH: {path.name}')
    return data


def aggregate(rows, start_us, end_us):
    """Validate each full UTC month before exposing any of its 4h observations."""
    bars = {}
    expected = start_us
    for row in rows:
        if (len(row) != 12 or expected >= end_us or int(row[0]) != expected
                or int(row[6]) != expected + FIVE_MIN_US - 1):
            raise ValueError(f'INVALID_SPOT_INTERVAL: expected {expected}')
        total, buy = float(row[5]), float(row[9])
        if not math.isfinite(total) or not 0 <= buy <= total:
            raise ValueError(f'INVALID_SPOT_VOLUME: {expected}')
        end_ms = (expected // 1000 // INTERVAL_MS + 1) * INTERVAL_MS
        bar = bars.setdefault(end_ms, dict(base_volume=0., taker_buy_base_volume=0.))
        bar['base_volume'] += total
        bar['taker_buy_base_volume'] += buy
        expected += FIVE_MIN_US
    if expected != end_us:
        raise ValueError('INCOMPLETE_SPOT_MONTH')
    return bars


def read_spot(folder, symbol):
    bars = {}
    for month, expected_hash in enumerate(SPOT_SHA[symbol], 1):
        path = folder / f'{symbol}-5m-2026-{month:02d}.zip'
        start, end = (int(datetime(2026, m, 1, tzinfo=timezone.utc).timestamp()) * 1_000_000
                      for m in (month, month + 1))
        with ZipFile(io.BytesIO(verified(path, expected_hash))) as archive:
            with archive.open(path.stem + '.csv') as stream:
                bars.update(aggregate(csv.reader(io.TextIOWrapper(stream, encoding='ascii')), start, end))
    return bars


def prior_cvd(bars, entry_ms):
    # Keys denote exclusive close boundaries. At a boundary wait one millisecond
    # before using that candle, even if its last trade is already in the archive.
    through = (entry_ms - 1) // INTERVAL_MS * INTERVAL_MS
    prior = [bars[through - i * INTERVAL_MS] for i in range(5, -1, -1)]
    return through, calculate_shadow_cvd_metrics(prior)['shadow_cvd_raw']


def summarize(rows):
    def group(retained):
        values = [float(r['1R_net_r']) for r in retained]
        total = math.fsum(values)
        return {'n': len(values), 'wins': sum(v > 0 for v in values),
                'retained_pct': 100 * len(values) / len(rows),
                'mean_net_r': total / len(values) if values else None,
                'net_r_per_original': total / len(rows)}
    return {'all': group(rows), 'positive': group([r for r in rows if r['positive']]),
            'nonpositive': group([r for r in rows if not r['positive']])}


def benchmark(spot_dir):
    source = verified(ENTRIES, ENTRIES_SHA).decode('utf-8-sig')
    spots = {s: read_spot(spot_dir, s) for s in SPOT_SHA}
    rows = []
    for entry in csv.DictReader(io.StringIO(source)):
        at = int(datetime.fromisoformat(entry['entry_utc']).timestamp() * 1000)
        through, value = prior_cvd(spots[entry['symbol']], at)
        when = datetime.fromtimestamp(through / 1000, timezone.utc)
        rows.append(dict(mode=entry['mode'], symbol=entry['symbol'], entry_utc=entry['entry_utc'],
                         cvd_through_utc=when.isoformat().replace('+00:00', 'Z'),
                         cvd_raw=f'{value:.12f}', positive=value > 0, **{'1R_net_r': entry['1R_net_r']}))
    modes = {}
    for mode in ('A', 'B'):
        selected = [r for r in rows if r['mode'] == mode]
        modes[mode] = {**summarize(selected), 'by_symbol': {
            s: summarize([r for r in selected if r['symbol'] == s]) for s in SPOT_SHA}}
    return rows, {
        'benchmark': 'tv32-spot-cvd-v1', 'promotion_allowed': False,
        'scope': 'Overlapping frozen BTC/ETH entry groups, no Top 50 or READY replay. '
                 'Fixed 1R net returns from the exit benchmark. Skips contribute zero per original entry.',
        'factor': 'Normalized spot taker CVD over six 4h bars ending strictly before entry. '
                  'cvd_through_utc is the exclusive end. No cross-sectional ranks.',
        'entries_sha256': ENTRIES_SHA, 'spot_zip_sha256_jan_to_jul': SPOT_SHA, 'modes': modes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--spot-dir', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, default=Path('output'))
    args = parser.parse_args()
    out = args.output_dir.resolve()
    if out.is_relative_to(args.spot_dir.resolve()) or out.is_relative_to(ENTRIES.parent.resolve()):
        parser.error('Use an output directory outside the spot and docs input folders.')
    rows, report = benchmark(args.spot_dir)
    buf = io.StringIO(newline='')
    writer = csv.DictWriter(buf, fieldnames=list(rows[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_text(out / 'tv32_cvd_comparison.csv', buf.getvalue(), encoding='utf-8-sig')
    atomic_write_json(out / 'tv32_cvd_comparison.json', report)
    print(f'{len(rows)} historical entries. Spot CVD comparison written to {out}')


if __name__ == '__main__':
    main()
