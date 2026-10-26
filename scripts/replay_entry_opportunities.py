"""Replay saved timing-v1 candidates without orders or production-state writes.

Two separate measurements: full eligibility from saved execution evidence, and
closed-15m pattern/price scenarios where historical order-book evidence is absent.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from entry_timing import notification_verdict, trigger
from pending_execution import evaluate_pending_candidate
from pipeline_utils import parse_utc
from rank_binance_strength import fetch_json

STEP = 900_000
TZ = ZoneInfo('Asia/Taipei')
QUERY = 'SELECT observation_id, signal_id, at, payload FROM entry_observations ORDER BY at, observation_id'


def ms(value):
    return int(parse_utc(value).timestamp() * 1000)


def local(value):
    return parse_utc(value).astimezone(TZ).strftime('%Y-%m-%d %H:%M:%S')


def utc(value):
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    out = args.output_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    snap = out / 'observations.sqlite3'
    if not snap.exists():
        with sqlite3.connect(f'file:{ROOT / "data/signal_lifecycle.sqlite3"}?mode=ro', uri=True) as source:
            with sqlite3.connect(snap) as dest:
                source.backup(dest)
    with sqlite3.connect(f'file:{snap}?mode=ro', uri=True) as db:
        assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
        raw = db.execute(QUERY).fetchall()
    observations = [{'observation_id': oid, 'signal_id': sid, 'at': at, 'row': json.loads(payload)}
                    for oid, sid, at, payload in raw
                    if (json.loads(payload).get('timing_plan') or {}).get('timing_version') == 'timing-v1']
    cutoff = max(ms(o['at']) for o in observations)

    archive_file = out / 'archived_plans.json'
    if archive_file.exists():
        archives = json.loads(archive_file.read_text())
    else:
        archives = []
        for path in sorted((ROOT / 'data/history').rglob('pending_execution.json')):
            payload = json.loads(path.read_text())
            if ms(payload['armed_utc']) > cutoff:
                continue
            manifest = json.loads((path.parent / 'manifest.json').read_text())
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            assert digest == manifest['artifacts']['pending_execution.json']['sha256'], path
            assert payload['execution_id'] == manifest['execution_id']
            assert payload['signal_bar_close_utc'] == manifest['signal_bar_close_utc']
            archives.append({'path': str(path.relative_to(ROOT)), 'sha256': digest, 'payload': payload})
        save(archive_file, archives)
    archives.sort(key=lambda x: ms(x['payload']['armed_utc']))
    plans = {}
    for i, archive in enumerate(archives):
        p = archive['payload']
        next_arm = ms(archives[i+1]['payload']['armed_utc']) if i+1 < len(archives) else cutoff+1
        for row in p['candidates']:
            if (row.get('timing_plan') or {}).get('timing_version') != 'timing-v1':
                continue
            assert row['plan_id'] not in plans
            assert row['signal_bar_close_utc'] == p['signal_bar_close_utc']
            plans[row['plan_id']] = {
                'row': row, 'execution_id': p['execution_id'], 'archive': archive['path'],
                'end_ms': min(ms(row['expires_utc']), next_arm, cutoff+1),
            }

    # One signal = symbol + 4H close + origin + strategy config. Re-armed versions
    # remain separate for replay but do not inflate the opportunity denominator.
    unique = {}
    for o in observations:
        key = (o['row']['plan_id'], o['at'])
        if key not in unique or o['row'].get('observation_phase') == 'decision':
            unique[key] = o
    observations = sorted(unique.values(), key=lambda o: o['at'])
    for o in observations:
        row = o['row']
        saved = plans.get(row['plan_id'])
        o['source_matches'] = bool(saved and all(row.get(k) == saved['row'].get(k) for k in (
            'symbol', 'candidate_id', 'signal_bar_close_utc', 'armed_utc', 'expires_utc',
            'entry_zone_low', 'entry_zone_high', 'initial_stop', 'timing_plan')))
        o['verdict'], o['verdict_reason'] = notification_verdict(
            row, observed_at=parse_utc(o['at']), source_matches=o['source_matches'])
        o['full_ready'] = o['verdict'].startswith('✅')
        # Failed refreshes can retain the previous timing_trigger. Do not count
        # those stale copied fields as new confirmations.
        o['fresh_evidence'] = bool(row.get('execution_quote_valid') is True and
                                   row.get('quote_observed_utc') == row.get('last_checked_utc'))
        o['pattern_ready'] = o['fresh_evidence'] and (row.get('timing_trigger') or {}).get('ready') is True
    assert all(o['source_matches'] for o in observations), 'unmatched archived source'
    save(out / 'observation_verdicts.json', observations)

    grouped = defaultdict(list)
    for o in observations:
        grouped[o['signal_id']].append(o)
    archive_signals = {v['row']['lifecycle']['signal_id'] for v in plans.values()}
    assert set(grouped) <= archive_signals
    observed_full = {sid for sid, obs in grouped.items() if any(o['full_ready'] for o in obs)}
    observed_pattern = {sid for sid, obs in grouped.items() if any(o['pattern_ready'] for o in obs)}
    full_events = [o for o in observations if o['full_ready']]

    # Cache public contract candles. Never use these as historical ask/depth.
    cache = out / 'candles'
    cache.mkdir(exist_ok=True)
    by_symbol = defaultdict(list)
    for plan in plans.values():
        by_symbol[plan['row']['symbol']].append(plan)
    candles, failures = {}, {}
    for symbol, symbol_plans in sorted(by_symbol.items()):
        start = min(ms(p['row']['armed_utc']) // STEP * STEP for p in symbol_plans) - 22*STEP
        end = max(p['end_ms'] for p in symbol_plans)
        params = dict(symbol=symbol, interval='15m', startTime=start, endTime=end, limit=499)
        path = cache / f'{symbol}.json'
        try:
            if path.exists():
                response = json.loads(path.read_text())
                assert response['params'] == params
            else:
                url = 'https://fapi.binance.com/fapi/v1/klines?' + urlencode(params)
                bars = fetch_json(url, attempts=1)
                response = {'url': url, 'params': params, 'retrieved_utc': datetime.now(timezone.utc).isoformat(), 'bars': bars}
                save(path, response)
                time.sleep(.15)
            bars = response['bars']
            assert isinstance(bars, list) and 0 < len(bars) < 499
            assert len({int(b[0]) for b in bars}) == len(bars)
            assert all(int(b[0])-int(a[0]) == STEP for a,b in zip(bars, bars[1:]))
            assert int(bars[0][0]) <= start
            assert int(bars[-1][0]) >= (end-1)//STEP*STEP
            candles[symbol] = bars
            print(f'{symbol}: {len(bars)} bars', flush=True)
        except Exception as exc:
            failures[symbol] = str(exc)
            print(f'{symbol}: unavailable: {exc}', flush=True)

    def window(symbol, at_ms):
        # Live limit=22 generally contains one unclosed candle and 21 closed ones.
        return [b for b in candles[symbol] if int(b[6]) < at_ms][-21:]

    replay, comparisons, ready_recheck = [], [], []
    for plan_id, plan in plans.items():
        row = plan['row']
        if row['symbol'] not in candles:
            continue
        at_ms = ms(row['armed_utc']) // STEP * STEP + 20_000
        while at_ms <= ms(row['armed_utc']):
            at_ms += STEP
        while at_ms < plan['end_ms']:
            bars = window(row['symbol'], at_ms)
            result = trigger(row['timing_plan'], bars, at_ms, row['lifecycle']['entry_mode'])
            close = float(bars[-1][4])
            replay.append({'plan_id': plan_id, 'signal_id': row['lifecycle']['signal_id'],
                'symbol': row['symbol'], 'at': utc(at_ms), 'closed_bar': utc(int(bars[-1][6])),
                'close': close, 'zone_low': row['entry_zone_low'], 'zone_high': row['entry_zone_high'],
                'trigger': result, 'close_in_zone': row['entry_zone_low'] <= close <= row['entry_zone_high'],
                'historical_full_eligibility': None})
            if result['reason'] == 'STRUCTURE_INVALIDATED':
                break
            at_ms += STEP

    for o in observations:
        row = o['row']
        if not o['fresh_evidence'] or row['symbol'] not in candles:
            continue
        at_ms = ms(o['at'])
        bars = window(row['symbol'], at_ms)
        if not bars:
            continue
        actual = trigger(row['timing_plan'], bars, at_ms, row['lifecycle']['entry_mode'])
        recorded = row.get('timing_trigger') or {}
        comparable = ('ready', 'reason', 'trigger_price')
        comparisons.append({'observation_id': o['observation_id'], 'symbol': row['symbol'], 'at': o['at'],
                            'matches': all(actual.get(k) == recorded.get(k) for k in comparable),
                            'actual': actual, 'recorded': recorded})
        if o['full_ready']:
            original = plans[row['plan_id']]['row']
            recalculated = evaluate_pending_candidate(original,
                quote={'askPrice': row['reference_ask'], 'bidPrice': row['reference_bid']},
                depth=row['execution_depth'], candles=bars, observed_at=parse_utc(o['at']))
            for key in ('market_event_time', 'received_at', 'decision_at', 'confirmation_bar_close_utc', 'execution_quote_valid'):
                recalculated[key] = row[key]
            verdict = notification_verdict(recalculated, observed_at=parse_utc(o['at']), source_matches=True)
            ready_recheck.append({'at': o['at'], 'symbol': row['symbol'], 'verdict': verdict,
                                  'row': recalculated})
    save(out / 'candle_replay.json', replay)
    save(out / 'trigger_comparison.json', comparisons)
    save(out / 'ready_recheck.json', ready_recheck)
    candle_patterns = {r['signal_id'] for r in replay if r['trigger']['ready']}
    candle_price = {r['signal_id'] for r in replay if r['trigger']['ready'] and r['close_in_zone']}
    slots = {(o['row']['plan_id'], ms(o['at']) // STEP) for o in observations}
    missing_slots = [r for r in replay if (r['plan_id'], ms(r['at']) // STEP) not in slots]
    prepared = defaultdict(list)
    for plan in plans.values():
        row = plan['row']
        prepared[row['lifecycle']['signal_id']].append(bool(
            row['timing_plan'].get('prepared_' + row['lifecycle']['entry_mode'].lower())))
    rows = []
    for sid in sorted(archive_signals):
        obs = grouped.get(sid, [])
        ready = [o for o in obs if o['full_ready']]
        patterns = [o for o in obs if o['pattern_ready']]
        rs = [r for r in replay if r['signal_id'] == sid]
        last = obs[-1]['row'] if obs else next(p['row'] for p in plans.values() if p['row']['lifecycle']['signal_id'] == sid)
        row = {'signal_id': sid, 'symbol': last['symbol'], 'signal_utc': last['signal_bar_close_utc'],
               'observations': len(obs), 'full_ready': bool(ready), 'observed_pattern_ready': bool(patterns),
               'first_ready_at': ready[0]['at'] if ready else None,
               'candle_pattern_ready': any(r['trigger']['ready'] for r in rs) if last['symbol'] in candles else None,
               'candle_pattern_and_close_in_zone': any(r['trigger']['ready'] and r['close_in_zone'] for r in rs) if last['symbol'] in candles else None,
               'mode_prepared': any(prepared[sid]),
               'last_entry_status': last.get('entry_status'), 'last_timing_reason': (last.get('timing_trigger') or {}).get('reason'),
               'period_complete': ms(last['expires_utc']) <= cutoff,
               'data_error_observations': sum(not o['fresh_evidence'] for o in obs),
               'pattern_blockers': dict(Counter(o['row'].get('last_error') or 'passed' for o in patterns)),
               'replay_input_available': last['symbol'] in candles}
        rows.append(row)
    save(out / 'signals.json', rows)
    stats = {
        'snapshot_utc': datetime.now(timezone.utc).isoformat(), 'data_cutoff_utc': utc(cutoff),
        'first_observation_utc': min(o['at'] for o in observations), 'strategy': '2.9.0 / timing-v1',
        'observations': len(observations), 'archived_plan_revisions': len(plans),
        'unique_signals': len(archive_signals), 'observed_unique_signals': len(grouped),
        'observed_pattern_signals': len(observed_pattern), 'observed_full_ready_signals': len(observed_full),
        'observed_full_ready_rate': len(observed_full)/len(grouped),
        'full_ready_events': len(full_events), 'completed_signal_windows': sum(r['period_complete'] for r in rows),
        'open_signal_windows': sum(not r['period_complete'] for r in rows),
        'candle_replay_checks': len(replay), 'candle_pattern_signals': len(candle_patterns),
        'candle_pattern_and_close_in_zone_signals': len(candle_price),
        'additional_candle_price_signals': sorted(candle_price-observed_full),
        'candle_failures': failures, 'trigger_comparisons': len(comparisons),
        'trigger_mismatches': sum(not c['matches'] for c in comparisons),
        'trigger_ready_boolean_mismatches': sum(c['actual'].get('ready') != c['recorded'].get('ready') for c in comparisons),
        'ready_recheck_count': len(ready_recheck),
        'ready_recheck_passed': sum(r['verdict'][0].startswith('✅') for r in ready_recheck),
        'observed_pattern_but_not_full': sorted(observed_pattern-observed_full),
        'mode_prepared_signals': sum(any(v) for v in prepared.values()),
        'mode_unprepared_signals': sum(not any(v) for v in prepared.values()),
        'slots_without_observation': len(missing_slots),
        'pattern_ready_slots_without_observation': sum(r['trigger']['ready'] for r in missing_slots),
        'observations_without_fresh_evidence': sum(not o['fresh_evidence'] for o in observations),
        'sql': QUERY,
        'method_limits': [
            'Counts are unique saved candidate signals, not Telegram messages, orders, or win rate.',
            'Observed full eligibility is replayed at each original timestamp with saved execution evidence.',
            '15m candle replay uses archived fixed plans, original arming/replacement/expiry, and closed bars only.',
            'Candle close is a scenario price, not executable ask or quantity-weighted fill; full eligibility is unknown without depth.',
            'No reconstruction of unsaved 4H candidate scans; current open signal windows remain censored.',
        ],
        'code_sha256': {name: hashlib.sha256((ROOT/name).read_bytes()).hexdigest()
                        for name in ('entry_timing.py','pending_execution.py','strategy_diagnostics.py', 'scripts/replay_entry_opportunities.py')},
    }
    save(out / 'summary.json', stats)
    import csv
    with (out / 'signals.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    passed = full_events[0]['row'] if full_events else None
    report = [
        '# 進場機會回放結果', '',
        f'資料期間：{local(stats["first_observation_utc"])} 至 {local(stats["data_cutoff_utc"])} 台北。',
        '採用目前 2.9.0 / timing-v1 規則；同一幣、同一 4H 訊號重複通知或重建計畫只算一次。', '',
        '| 篩選層級 | 獨立訊號數 |', '|---|---:|',
        f'| 已保存且有監控紀錄的候選 | {len(grouped)} |',
        f'| 所選進場模式的準備條件通過 | {stats["mode_prepared_signals"]} |',
        f'| 曾完成有效 15m 型態確認 | {len(observed_pattern)} |',
        f'| 完整進場條件通過 | {len(observed_full)} |', '',
        f'截至資料截止時間的觀察通過比例：{len(observed_full)}/{len(grouped)} = {stats["observed_full_ready_rate"]:.2%}。',
        f'{stats["completed_signal_windows"]} 個計畫有效期已結束，{stats["open_signal_windows"]} 個尚未結束；已結束計畫的觀察比例為 '
        f'{sum(r["full_ready"] and r["period_complete"] for r in rows)}/{stats["completed_signal_windows"]}。這些是條件通過比例，不是勝率。', '',
    ]
    if passed:
        report += [
            f'確認通過：**{passed["symbol"]}，{local(passed["last_checked_utc"])} 台北**。',
            f'- 當時 Ask：{passed["reference_ask"]}；依保存委託簿估計成交價：{passed["simulated_entry_price"]:.8f} USDT。',
            f'- 原進場區間：{passed["entry_zone_low"]}–{passed["entry_zone_high"]}；原計畫停損：{passed["initial_stop"]}。',
            '- 這是歷史條件通過紀錄，不代表當時已下單，也不是現在的進場訊號。', '',
        ]
    report += ['| 已確認型態 | 完整條件 | 阻擋原因 |', '|---|---|---|']
    for row in rows:
        if row['observed_pattern_ready']:
            report.append(f'| {row["symbol"]} | {"通過" if row["full_ready"] else "未通過"} | '
                          f'{"曾回到區間並通過檢查" if row["full_ready"] else "有效確認時的成交估價高於原區間上限"} |')
    report += ['', '## 歷史 K 棒回放與品質檢查', '',
        f'- 取得 {len(candles)} 個幣的 Binance 合約 15m K 棒；下載失敗 {len(failures)} 個。',
        f'- 回放 {len(replay)} 個候選／15m 檢查點；型態確認涉及 {len(candle_patterns)} 個獨立訊號，'
        f'型態確認且收盤價位於原區間涉及 {len(candle_price)} 個。',
        f'- {len(missing_slots)} 個候選／15m 時段没有保存監控觀察；其 K 棒回放的型態通過次數為 '
        f'{stats["pattern_ready_slots_without_observation"]}。這只涵蓋已保存計畫，不補建缺失的 4H 掃描。',
        f'- {stats["observations_without_fresh_evidence"]} 筆沒有新鮮執行證據；未把沿用的型態欄位計為新的確認。',
        f'- 對照 {len(comparisons)} 筆有效歷史觀察，ready 布林值差異 '
        f'{stats["trigger_ready_boolean_mismatches"]} 筆；狀態細節差異 {stats["trigger_mismatches"]} 筆，詳見 trigger_comparison.json。',
        f'- 通過紀錄另用原計畫、歷史 K 棒及當時保存的委託簿重新計算：'
        f'{stats["ready_recheck_passed"]}/{len(ready_recheck)} 再次通過。',
        '- 每個檢查點只用當時已收盤 K 棒，保留原進場模式、區間、啟用、替換及失效時間；沒有事後移動價位。',
        '- K 棒收盤價不是可成交 Ask；沒有委託簿的時段，完整進場資格保持未知，未當成可成交或確定不可成交。',
        '- 此樣本僅約兩天，不能推論長期機會頻率、勝率或盈利能力。通知文字變清楚不會改變策略條件。', '',
        '## 可重現來源', '',
        '- observations.sqlite3：本次只讀監控資料庫快照。',
        '- archived_plans.json：原始計畫與已驗證的封存 SHA-256。',
        '- candles/：公共 K 棒輸入、請求參數與抓取時間。',
        '- observation_verdicts.json、signals.csv：逐筆結論與去重後訊號明細。',
        '- candle_replay.json、ready_recheck.json：逐根回放與完整通過重新計算。',
        '- scripts/replay_entry_opportunities.py：可重跑腳本；不改正式資料、不發通知、不下單。',
        '- [Binance 官方合約 K 線介面](https://github.com/binance/binance-futures-connector-python/blob/main/binance/um_futures/market.py)。',
    ]
    (out / '回放結果.md').write_text('\n'.join(report) + '\n')
    print(json.dumps(stats, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
