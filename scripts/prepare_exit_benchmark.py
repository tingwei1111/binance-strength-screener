#!/usr/bin/env python3
"""Reproduce the BTC/ETH 5m USDT-M price inputs from a pinned public mirror.

Pass a folder containing BTCUSDT-5m.csv and ETHUSDT-5m.csv downloaded from
https://github.com/kipopopo/autonomous-futures-bot/tree/fd082dcfd1cf1d2057e5ccac1a20e146987b8edc/research/data
This offline converter neither contacts an exchange nor overwrites existing files.
"""
import argparse
import csv
import hashlib
import io
import math
from pathlib import Path

REVISION = 'fd082dcfd1cf1d2057e5ccac1a20e146987b8edc'
# SHA-256 of normalized slices. HTTPS mirror data is never executed.
CHECKSUMS = {
    'BTCUSDT': 'ca5275959efc2c595d8f119193d79e184f26d43ce29aaadf0d83eea65f1a16a3',
    'ETHUSDT': '0c3e24816890f02b2ebe68d819ac5fc25238218341ac9d6fe036b97577e4176e',
}
START = 1767225600000  # 2026-01-01 00:00 UTC
END = 1785994500000    # 2026-08-06 05:35 UTC, exclusive
BAR = 300000
FIELDS = ('open_time', 'close_time', 'open', 'high', 'low', 'close', 'volume')


def normalized(source: Path, symbol: str) -> bytes:
    output = io.StringIO(newline='')
    writer = csv.writer(output, lineterminator='\n')
    writer.writerow(FIELDS)
    expected = START
    with source.open(encoding='utf-8-sig', newline='') as raw:
        for row in csv.DictReader(raw):
            ts = int(row['open_time'])
            if not START <= ts < END:
                continue
            if ts != expected or int(row['close_time']) != ts + BAR - 1:
                raise ValueError(f'{symbol}: unexpected 5m interval at {ts}, expected {expected}')
            values = [float(row[f]) for f in FIELDS[2:]]
            o, h, l, c, v = values
            if not (all(map(math.isfinite, values)) and v >= 0 and
                    0 < l <= min(o, c) <= max(o, c) <= h):
                raise ValueError(f'{symbol}: invalid candle at {ts}')
            writer.writerow(row[f] for f in FIELDS)
            expected += BAR
    data = output.getvalue().encode('ascii')
    if expected != END or hashlib.sha256(data).hexdigest() != CHECKSUMS[symbol]:
        raise ValueError(f'{symbol}: source mismatch, use mirror revision {REVISION}')
    return data


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path, help='folder containing the two original *-5m.csv files')
    parser.add_argument('destination', type=Path, help='folder for normalized input files')
    args = parser.parse_args()
    prepared = {}
    for sym in CHECKSUMS:
        data = normalized(args.source / f'{sym}-5m.csv', sym)
        dest = args.destination / f'{sym}.csv'
        if dest.exists() and dest.read_bytes() != data:
            raise FileExistsError(f'Will not overwrite a different file at {dest}')
        prepared[dest] = data
    args.destination.mkdir(parents=True, exist_ok=True)
    for dest, data in prepared.items():
        if not dest.exists():
            with dest.open('xb') as target:
                target.write(data)
        print(f'{dest}: {(END-START)//BAR} rows, sha256={hashlib.sha256(data).hexdigest()}')


if __name__ == '__main__':
    main()
