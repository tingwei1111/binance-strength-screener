"""Read-only daily evidence review; live checks write only to an isolated output."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import statistics
import sys
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from early_warning import fetch_public, screening as early_screening
from entry_timing import trigger
from pending_execution import watch_pending
from pipeline_utils import atomic_write_json, atomic_write_text, parse_utc
from strategy_diagnostics import _entry_screening_status, build_entry_screening

TZ = ZoneInfo('Asia/Taipei')
STEP = 900_000
QUERY = '''SELECT r.run_id,r.generated_utc,r.signal_bar_close_utc,s.symbol,s.strength_rank,
 o.horizon,o.entry_time_utc,o.exit_time_utc,o.entry_price,o.exit_price,o.gross_return_pct,
 o.funding_cost_pct,o.fee_bps,o.slippage_bps,o.net_return_pct,o.cost_model,o.resolved_utc
 FROM signal_runs r JOIN signals s ON s.run_id=r.run_id
 LEFT JOIN signal_outcomes o ON o.run_id=s.run_id AND o.symbol=s.symbol AND o.horizon='4h'
 WHERE r.generated_utc>=? AND r.generated_utc<? AND s.strength_rank<=50
 ORDER BY r.generated_utc,s.strength_rank'''


def ms(value):
    return int(parse_utc(value).timestamp()*1000)


def local(value):
    return parse_utc(value).astimezone(TZ).strftime('%m/%d %H:%M:%S') if value else '尚無'


def read(path):
    return json.loads(path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    if out == ROOT/'data' or ROOT/'data' in out.parents:
        raise ValueError('Review output must be isolated from live data')
    out.mkdir(parents=True, exist_ok=True)
    snapshot = out/'sources'
    snapshot.mkdir(exist_ok=True)
    cutoff = datetime.now(timezone.utc)
    start = datetime.fromisoformat(args.day).replace(tzinfo=TZ).astimezone(timezone.utc)
    end = min(start+timedelta(days=1), cutoff)
    assert start < end
    start_text, end_text = start.isoformat(), end.isoformat()
    cutoff_ms = int(end.timestamp()*1000)
    # SQLite date comparisons use Julian days, avoiding mixed Z/+00:00 boundary strings.
    with sqlite3.connect(f'file:{ROOT}/data/signal_lifecycle.sqlite3?mode=ro', uri=True) as db:
        observations = [dict(observation_id=a,signal_id=b,at=c,row=json.loads(d)) for a,b,c,d in db.execute(
            'SELECT observation_id,signal_id,at,payload FROM entry_observations WHERE julianday(at)>=julianday(?) AND julianday(at)<julianday(?) ORDER BY at',
            (start_text,end_text))]
    with sqlite3.connect(f'file:{ROOT}/data/binance_research.sqlite3?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        ranks = [dict(r) for r in db.execute(QUERY, (start.strftime('%Y-%m-%dT%H:%M:%S'),end.strftime('%Y-%m-%dT%H:%M:%S')))]
    with sqlite3.connect(f'file:{ROOT}/data/early_warning.sqlite3?mode=ro', uri=True) as db:
        early = [json.loads(p) for p, in db.execute('SELECT payload FROM observations')]
        early = [r for r in early if start <= parse_utc(r.get('checked_at_utc') if r.get('event_kind')=='alerted' else r['prepared_at_utc']) < end]
    atomic_write_json(snapshot/'entry_observations.json', observations)
    atomic_write_json(snapshot/'top50_4h_outcomes.json', ranks)
    atomic_write_json(snapshot/'early_events.json', early)
    atomic_write_text(snapshot/'top50_query.sql', QUERY+'\n')
    archives = {}
    for folder in sorted({(start-timedelta(days=1)).strftime('%Y/%m/%d'),start.strftime('%Y/%m/%d'),end.strftime('%Y/%m/%d')}):
        for path in (ROOT/'data/history'/folder).rglob('pending_execution.json'):
            p = read(path)
            if not start <= parse_utc(p['armed_utc']) < end:
                continue
            manifest = read(path.parent/'manifest.json')
            assert hashlib.sha256(path.read_bytes()).hexdigest() == manifest['artifacts']['pending_execution.json']['sha256']
            assert p['execution_id'] == manifest['execution_id']
            for row in p['candidates']:
                archives[row['plan_id']] = dict(row=row,archive=str(path.relative_to(ROOT)))
    atomic_write_json(snapshot/'archived_plans.json', archives)
    valid, mismatches = [], []
    for obs in observations:
        r = obs['row']; source = archives.get(r.get('plan_id'),{}).get('row')
        matches = bool(source and all(r.get(k)==source.get(k) for k in
            ('symbol','signal_bar_close_utc','armed_utc','expires_utc','initial_stop','timing_plan')))
        verdict = _entry_screening_status(r,same_run=matches,now=parse_utc(obs['at']))
        obs.update(source_matches=matches,verdict=list(verdict))
        if not matches:mismatches.append(obs['observation_id'])
        if verdict[0]=='ready':valid.append(obs)
    atomic_write_json(out/'historical_verdicts.json',observations)
    first_ready = {}
    for o in valid:first_ready.setdefault(o['signal_id'],o)
    # Recompute recorded 15m conditions from closed public bars, without inventing depth in monitoring gaps.
    market = out/'market'; market.mkdir(exist_ok=True)
    candles, errors, comparison = {}, {}, []
    for symbol in sorted({o['row']['symbol'] for o in observations}):
        url='https://fapi.binance.com/fapi/v1/klines?'+urlencode(dict(symbol=symbol,interval='15m',
            startTime=int(start.timestamp()*1000)-22*STEP,endTime=cutoff_ms,limit=499))
        try:
            raw=fetch_public(url)
            closed=[b for b in raw if int(b[6])<cutoff_ms]
            assert closed and len(raw)<499
            assert all(int(b[0])-int(a[0])==STEP for a,b in zip(closed,closed[1:]))
            assert int(closed[0][0])<=int(start.timestamp()*1000)-22*STEP
            assert int(closed[-1][6])==cutoff_ms//STEP*STEP-1
            candles[symbol]=closed
            atomic_write_json(market/(symbol+'_15m.json'),dict(url=url,retrieved_at=datetime.now(timezone.utc).isoformat(),bars=raw))
        except Exception as exc:errors[symbol]=str(exc)
    for o in observations:
        r=o['row']
        if not o['source_matches'] or not r.get('timing_plan') or r['symbol'] not in candles:
            continue
        if r.get('execution_quote_valid') is not True or r.get('quote_observed_utc')!=r.get('last_checked_utc'):
            continue
        b=[b for b in candles[r['symbol']] if int(b[6])<ms(o['at'])][-21:]
        result=trigger(r['timing_plan'],b,ms(o['at']),r['timing_plan']['entry_mode'])
        recorded=r.get('timing_trigger') or {}
        comparison.append(dict(symbol=r['symbol'],at=o['at'],recomputed=result,recorded=recorded,
            matches=all(result.get(k)==recorded.get(k) for k in ('ready','reason','trigger_price'))))
    atomic_write_json(out/'trigger_replay.json',comparison)
    groups=defaultdict(list)
    for r in ranks:groups[r['run_id']].append(r)
    ranking_summary=[]
    for run,rows in groups.items():
        labels=[r for r in rows if r['net_return_pct'] is not None]
        mature=ms(rows[0]['signal_bar_close_utc'])+4*3600_000<=cutoff_ms
        for r in labels:
            # Prices already incorporate the recorded slippage assumption.
            assert abs((r['exit_price']/r['entry_price']-1)*100-r['gross_return_pct'])<1e-7
            assert abs(r['gross_return_pct']-r['funding_cost_pct']-r['fee_bps']/100-r['net_return_pct'])<1e-7
        ranking_summary.append(dict(run_id=run,generated_utc=rows[0]['generated_utc'],opportunities=len(rows),
            mature_opportunities=len(rows) if mature else 0,labels=len(labels),
            pending_horizon=0 if mature else len(rows),missing_mature=len(rows)-len(labels) if mature else 0,
            mean_net_pct=statistics.mean(r['net_return_pct'] for r in labels) if labels else None,
            positive=sum(r['net_return_pct']>0 for r in labels)))
    early_returns=[]
    for symbol in sorted({r['symbol'] for r in early}):
        url='https://api.binance.com/api/v3/klines?'+urlencode(dict(symbol=symbol,interval='5m',
            startTime=int(start.timestamp()*1000),endTime=cutoff_ms,limit=1000))
        try:
            raw=fetch_public(url)
            raw=[b for b in raw if int(b[6])<cutoff_ms]
            assert raw and len(raw)<1000
            assert all(int(b[0])-int(a[0])==300_000 for a,b in zip(raw,raw[1:]))
            atomic_write_json(market/(symbol+'_spot5m.json'),dict(url=url,bars=raw))
            for event in [e for e in early if e['symbol']==symbol and e['event_kind']=='prepared']:
                t=((ms(event['prepared_at_utc'])+299_999)//300_000)*300_000
                entry=next((b for b in raw if int(b[0])==t),None)
                row=dict(symbol=symbol,prepared_at=event['prepared_at_utc'],reference_time=iso(t),reference_price=float(entry[1]) if entry else None)
                for h in (1,4):
                    ending=next((b for b in raw if int(b[6])==t+h*3600_000-1),None)
                    row[f'return_{h}h_pct']=(float(ending[4])/float(entry[1])-1)*100 if ending and entry else None
                    row[f'status_{h}h']='complete' if ending and entry else 'pending_horizon' if t+h*3600_000>cutoff_ms else 'missing_data'
                early_returns.append(row)
        except Exception as exc:errors[symbol+'_spot']=str(exc)
    atomic_write_json(out/'early_watch_returns.json',early_returns)
    daily=dict(day=args.day,start_utc=start_text,cutoff_utc=end_text,top50=ranking_summary,
        archived_plans=len(archives),observations=len(observations),unique_signals=len({o['signal_id'] for o in observations}),
        unique_symbols=len({o['row']['symbol'] for o in observations}),verified_ready_records=len(valid),
        verified_ready_signals=len(first_ready),first_ready=list(first_ready.values()),source_mismatches=mismatches,
        replay_checked=len(comparison),replay_mismatches=sum(not r['matches'] for r in comparison),
        early_prepared=sum(r['event_kind']=='prepared' for r in early),early_alerted=sum(r['event_kind']=='alerted' for r in early),
        early_returns=early_returns,market_errors=errors,
        formal_24h_mature=sum(ms(o['at'])+24*3600_000<=cutoff_ms for o in first_ready.values()))
    # Source reports are context snapshots, never used to populate missing results.
    for name in ('research_nav_report.json','waiting_comparison_report.json','strategy_research_report.json'):
        p=ROOT/'data'/name
        if p.exists():atomic_write_json(snapshot/name,read(p))
    # Fresh recheck in isolation: no Telegram, no production state, no orders.
    live=out/'current'; live.mkdir(exist_ok=True)
    for name in ('pending_execution.json','early_warning.json','active_entry_policy.json','binance_strength_ranking.json'):
        atomic_write_json(live/name,read(ROOT/'data'/name))
    current=watch_pending(live/'pending_execution.json',live/'execution_ready.json')
    metadata=read(live/'binance_strength_ranking.json')['metadata']
    now=datetime.now(timezone.utc)
    report=build_entry_screening(metadata,current,observed_at=now,early_warning=read(live/'early_warning.json'))
    atomic_write_json(out/'current_screening.json',report)
    daily['current_checked_utc']=now.isoformat()
    daily['current_counts']=report['counts']
    atomic_write_json(out/'summary.json',daily)
    lines=[f'# {args.day} 本日清單回放與目前開倉檢查','',
        f"本日範圍：{local(start_text)} 至 {local(end_text)} 台北；當下檢查：{local(now.isoformat())}。",
        f"目前符合既有進場條件：**{report['counts']['ready']} 檔**。",'',
        '| 標的 | 當下判定 | 目前 Ask | 首次回踩觀察區（不是下單區） | 等待事項 |',
        '|---|---|---:|---|---|']
    actual={r['symbol']:r for r in current['candidates']}
    for r in report['candidates']:
        a=actual[r['symbol']]
        lines.append(f"| {r['symbol']} | {r['label']} | {a.get('reference_ask','待補')} | {r['entry_zone_low']:.8g}–{r['entry_zone_high']:.8g} | {r['reason']} |")
    lines += ['', f"需依原計畫完成回踩、局部高點突破及後續回測，再通過新鮮報價、滑價與原有風控。本輪期限：{local(current.get('expires_utc'))}；舊 READY 不能沿用。", '',
        '當下早期觀察（不能直接開倉）：', '', '| 標的 | 早期狀態 | 5m 量比 | 說明 |', '|---|---|---:|---|']
    for r in report['early_warning']['candidates']:
        ratio=f"{r['volume_ratio_5m']:.2f}x" if r.get('volume_ratio_5m') is not None else '尚無'
        lines.append(f"| {r['symbol']} | {r['label']} | {ratio} | {r['reason']} |")
    lines += [
        '', '## 今天正式候選的回放', '',
        f"已封存 {len(archives)} 個計畫、{daily['unique_symbols']} 個不同標的，取得 {len(observations)} 筆監控觀察。",
        f"重算 {len(comparison)} 筆可核對的 15m 型態，差異 {daily['replay_mismatches']} 筆；來源不符 {len(mismatches)} 筆。",
        f"完整確認紀錄 {len(valid)} 次，按訊號去重後 {len(first_ready)} 個。", '']
    for o in valid:
        r=o['row']; lines.append(f"- {r['symbol']}：{local(o['at'])}，當時成交估價 {r['simulated_entry_price']:.8g}，原計畫到期 {local(r['expires_utc'])}。")
    lines += [f"24H 完整出場觀察目前成熟 {daily['formal_24h_mature']} 個；其餘尚未成熟，不能計為 0% 報酬或給出完整策略勝率。",
        '監控紀錄並非每個 15m 都有資料；以上是已記錄觀察的核對，不代表缺口期間沒有訊號，也不以現在深度補造歷史成交。',
        '', '## 本日 Top 50 的 4H 持有觀察', '',
        '| 清單建立時間 | 機會數 | 完成標籤 | 未成熟 | 成熟待補 | 平均淨報酬 | 正報酬筆數 |',
        '|---|---:|---:|---:|---:|---:|---:|']
    for r in ranking_summary:
        ret=f"{r['mean_net_pct']:+.2f}%" if r['mean_net_pct'] is not None else '尚未成熟'
        lines.append(f"| {local(r['generated_utc'])} | {r['opportunities']} | {r['labels']} | {r['pending_horizon']} | {r['missing_mature']} | {ret} | {r['positive'] if r['labels'] else '—'} |")
    lines += ['', '此為全部 Top 50 假設持有四小時的觀察，不是通過 15m 的交易策略績效；重複幣種／不同輪次分別計數。淨報酬依原保存的成交估價、滑價模型、實際 funding 與雙邊 10bps 費用；不代表每檔當時都能成交。',
        '', '## 早期預警與後續價格', '',
        f"今天記錄 {daily['early_prepared']} 次 1H 蓄勢、{daily['early_alerted']} 次 5m 啟動預警。",
        '以下從實際記錄後第一根完整 5m 的開盤起算現貨毛報酬，只衡量觀察後行情，未扣成本、不是成交或 NAV。','',
        '| 標的 | 蓄勢記錄 | 後續 1H 毛報酬 | 後續 4H 毛報酬 |','|---|---|---:|---:|']
    for r in early_returns:
        values=[f"{r[f'return_{h}h_pct']:+.2f}%" if r[f'return_{h}h_pct'] is not None else ('未成熟' if r[f'status_{h}h']=='pending_horizon' else '缺資料') for h in (1,4)]
        lines.append(f"| {r['symbol']} | {local(r['prepared_at'])} | {values[0]} | {values[1]} |")
    lines += ['', '## 資料限制與來源', '',
        '- 正式訊號與早期預警是兩個獨立層級，不因回測漲幅高而放寬當下進場規則。',
        '- NAV 有多組尚待補齊輸入，無法用不完整 NAV 宣稱本日整體收益；無進場組別也不是經驗證的 0% 績效。',
        '- 所有來源摘錄、封存計畫、即時重評及公開 K 棒均保存在本目錄，計算查詢亦保存。',
        '- [Binance 官方市場資料規格](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)。',
        f'- 本輪行情取得錯誤：{json.dumps(errors,ensure_ascii=False)}。']
    atomic_write_text(out/'本日清單與開倉檢查.md','\n'.join(lines)+'\n')
    print(json.dumps({k:v for k,v in daily.items() if k not in ('first_ready','early_returns')},ensure_ascii=False,indent=2))


def iso(t):
    return datetime.fromtimestamp(t/1000,timezone.utc).isoformat()


if __name__=='__main__':
    main()
