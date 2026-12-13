#!/usr/bin/env python3
"""Read-only, no-network Top 50 cross-section review. Historical V2.12 baseline and forward V2.16 comparison."""
from __future__ import annotations
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json, math, sqlite3, sys
from pathlib import Path
from statistics import fmean, median
from unittest.mock import patch
from zoneinfo import ZoneInfo
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import factor_research as fr

TZ = ZoneInfo('Asia/Taipei')
CUT = datetime(2026, 12, 1, tzinfo=TZ)
PRIMARY, EARLIER, NEW = '2.12.0', '2.10.0', '2.16.0'
FACTORS = ('strength', 'strength_cvd', 'old_volume', *fr.CORE_FACTORS)
NAMES = dict(zip(FACTORS, ('正式綜合分數', '改用 15% CVD', '原量價分數', '相對動能', '現貨 CVD',
    '前期 OI 變化', '前期資金費', '量能變化', 'ATR 收縮', '突破幅度', '波動相對成本'), strict=True))
SECTION = fr._section
def require(ok, what):
    if not ok:
        raise ValueError(what)

def mean(xs):
    values = [x for x in xs if x is not None]
    return fmean(values) if values else None

def check_cost(x):
    require(x['entry_price'] > 0 and x['exit_price'] > 0, 'Invalid prices')
    gross = (x['exit_price']/x['entry_price']-1)*100
    net = gross - x['funding_cost_pct'] - x['fee_bps']/100
    require(abs(x['gross_return_pct']-gross) < 1e-9 and abs(x['net_return_pct']-net) < 1e-9, 'Cost mismatch')

def delayed(x4, x24, recorded):
    """Buy at original +4h reference close plus the same observed half-spread and modeled buy impact.
    Retain +24h simulated exit and only funding incurred between the two closes.
    """
    check_cost(x4)
    check_cost(x24)
    require(all(x4[k] == x24[k] for k in ('symbol','run_id','entry_time_utc','entry_price','execution_model_version','cost_model','fee_bps')), 'Unpaired horizons')
    require(fr._time(x24['exit_time_utc'])-fr._time(x4['exit_time_utc']) == timedelta(hours=20), 'Exit spacing')
    require(fr._time(x4['exit_time_utc']) > recorded, 'Late run')
    require(0 < x4['bid'] <= x4['ask'] and 0 <= x4['exit_slippage_bps'] < 10000 and x4['entry_slippage_bps'] >= 0, 'Invalid spread')
    reference = x4['exit_price']/(1-x4['exit_slippage_bps']/10000)
    ask = reference*(2*x4['ask']/(x4['ask']+x4['bid']))
    entry = ask*(1+x4['entry_slippage_bps']/10000)
    return (x24['exit_price']/entry-1)*100-(x24['funding_cost_pct']-x4['funding_cost_pct'])-x24['fee_bps']/100

def split(start, resolved):
    if resolved < CUT:
        return 'before'
    return 'after' if start >= CUT else 'purged'

def excluding_one(rows, snaps, name):
    samples=[(x['symbol'],snaps[x['symbol']][name],x['net_return_pct']) for x in rows if fr._number(snaps.get(x['symbol'],{}).get(name))]
    if len(samples)<21:
        return None
    def avg(data):
        return fr._tail([x[1] for x in data],[x[2] for x in data],10,top=True)
    full=avg(samples)
    cutoff=sorted(x[1] for x in samples)[-10]
    return {sym:avg([x for x in samples if x[0]!=sym])-full for sym,val,_ in samples if val>=cutoff}

def concentration(rows):
    chosen=[x for x in rows if x['split']=='after' and x.get('oi_exclusion_effect') is not None]
    if not chosen:
        return {}
    oi=fr.LAGGED[0]
    def avg(xs):
        return mean(x['factors'][oi]['top_net_pct'] for x in xs)
    total=avg(chosen)
    effects=Counter()
    for x in chosen:
        effects.update(x['oi_exclusion_effect'])
    ex={s:total+delta/len(chosen) for s,delta in effects.items()}
    dates={x['taipei_slot'][:10] for x in chosen}
    exdate={d:avg([x for x in chosen if x['taipei_slot'][:10]!=d]) for d in sorted(dates)} if len(dates)>1 else {}
    return dict(runs=len(chosen),mean_top=total,omit_symbol=ex,omit_date=exdate)

def verify_aggregates(records, canonical):
    groups = defaultdict(list)
    for item in records:
        key = tuple(item[k] for k in fr.COHORT)
        groups[key].append(item)
    compared = 0
    for cohort in canonical['cohorts']:
        items = groups.pop(tuple(cohort[k] for k in fr.COHORT))
        require(len(items) == cohort['runs'], 'Run count differs from official report')
        for name in FACTORS:
            s = cohort['factors'][name]
            for f in ('ic','top_net_pct','spread_pct','names'):
                values = [item['factors'].get(name,{}).get(f) for item in items]
                require(mean(values)==s['mean_'+f] and sum(v is not None for v in values)==s[f+'_runs'], 'Aggregate mismatch')
                compared += 1
    require(not groups, 'Unknown cohort')
    return compared

def capture(db, now):
    records = []
    seen = set()
    checked = 0
    def collect(rows, snaps):
        nonlocal checked
        factors, paired = SECTION(rows, snaps)
        r = rows[0]
        item = {k:r[k] for k in (*fr.COHORT,'run_id','recorded_utc')}
        start = min(fr._time(x['entry_time_utc']) for x in rows)
        end = max(fr._time(x['exit_time_utc']) for x in rows)
        resolved = max(fr._time(x['resolved_utc']) for x in rows)
        slot = fr._time(r['signal_bar_close_utc']) + timedelta(milliseconds=1)
        key = (item['strategy_version'], item['strategy_config_hash'], slot, item['horizon'])
        require(key not in seen and end <= resolved <= now, 'Duplicate or future')
        seen.add(key)
        item.update(start=start.isoformat(), end=end.isoformat(), resolved=resolved.isoformat(),
                    split=split(start, resolved), taipei_slot=slot.astimezone(TZ).isoformat(),
                    factors=factors, paired=paired)
        if r['horizon']=='24h' and r['strategy_version'] in (PRIMARY, EARLIER, NEW):
            item['oi_exclusion_effect']=excluding_one(rows,snaps,fr.LAGGED[0])
            item['quotes_early']=sum(fr._time(x['open_quote_time_utc']) < fr._time(r['generated_utc']) for x in rows)
            item['lag_seconds']=fmean((fr._time(r['generated_utc'])-fr._time(x['open_quote_time_utc'])).total_seconds() for x in rows)
            item['names']=len(rows)
            labels = {(x['symbol'],x['horizon']): x for x in db.execute(
              """SELECT o.*,s.open_futures_bid AS bid,s.open_futures_ask AS ask FROM signal_outcomes o
                 JOIN signals s USING(run_id,symbol) WHERE o.run_id=? AND o.horizon IN ('4h','24h')""", (r['run_id'],))}
            full = {(x['symbol'],h) for x in rows for h in ('4h','24h')}
            valid4 = (*key[:-1],'4h') in seen
            require(fr.HORIZONS['4h']==48 and list(fr.HORIZONS).index('4h') < list(fr.HORIZONS).index('24h'), 'Unexpected horizon order')
            item['mean_roundtrip_slip_bps'] = mean(labels[(x['symbol'],'24h')]['slippage_bps'] for x in rows)
            if valid4 and full <= set(labels):
                later, neutral = [], []
                for x in rows:
                    a,b = (labels[(x['symbol'],h)] for h in ('4h','24h'))
                    value = delayed(a,b,fr._time(r['recorded_utc']))
                    checked += 2
                    later.append(dict(x, net_return_pct=value))
                    neutral.append(dict(x, net_return_pct=x['net_return_pct']+b['funding_cost_pct']))
                item['delay_20h'], item['delay_paired'] = SECTION(later,snaps)
                item['no_funding'], _ = SECTION(neutral,snaps)
        records.append(item)
        return factors, paired
    with patch.object(fr,'_section',collect):
        canonical = fr.build_factor_report(db, now=now)
    return records, canonical, dict(checked_cost_labels=checked,checked_cohort_metrics=verify_aggregates(records, canonical))

def summarize(rows, section='factors'):
    ans = dict(runs=len(rows), regimes=dict(Counter(x['regime'] for x in rows)),
               factors={}, top_delta_pct=mean(x.get('delay_paired' if section=='delay_20h' else 'paired',{}).get('top_delta_pct') for x in rows) if section!='no_funding' else None)
    for k in FACTORS:
        fs=[x.get(section,{}).get(k,{}) for x in rows]
        ics=[v['ic'] for v in fs if v.get('ic') is not None]
        top=[v['top_net_pct'] for v in fs if v.get('top_net_pct') is not None]
        ans['factors'][k]=dict(ic_runs=len(ics), top_runs=len(top), mean_ic=mean(ics), mean_top_net_pct=mean(top),
             median_top_net_pct=median(top) if top else None, positive_top_ratio=mean(t>0 for t in top),
             mean_spread_pct=mean(v.get('spread_pct') for v in fs),mean_names=mean(v.get('names') for v in fs))
    return ans

def groups(records, v):
    group=[x for x in records if x['strategy_version']==v]
    identities={tuple(x[k] for k in ('strategy_config_hash','execution_model_version','cost_model','fee_bps')) for x in group}
    require(len(identities)<=1,'New model/config detected. Review cohorts individually before comparison.')
    central=[x for x in group if x['horizon']=='24h']
    phases=defaultdict(list)
    for item in central:
        phase=phases[datetime.fromisoformat(item['taipei_slot']).hour]
        if not phase or fr._time(phase[-1]['end']) < fr._time(item['start']):
            phase.append(item)
    for phase in phases.values():
        require(all(fr._time(a['end']) < fr._time(b['start']) for a,b in zip(phase,phase[1:])), 'Overlapping within-phase returns')
    return dict(identity=next(iter(identities),None),oi_after=concentration(central), horizons={h:summarize([x for x in group if x['horizon']==h]) for h in fr.HORIZONS},
        regimes={reg:summarize([x for x in central if x['regime']==reg]) for reg in sorted({x['regime'] for x in central})},
        time={key:summarize([x for x in central if x['split']==key]) for key in ('before','after','purged')},
        phases={str(k):summarize(xs) for k,xs in sorted(phases.items())},
        delay=summarize([x for x in central if 'delay_20h' in x],'delay_20h'),
        delay_after=summarize([x for x in central if 'delay_20h' in x and x['split']=='after'],'delay_20h'),
        neutral=summarize([x for x in central if 'no_funding' in x],'no_funding'),
        first=min((x['taipei_slot'] for x in central),default=None),last=max((x['taipei_slot'] for x in central),default=None),
        early=sum(x['quotes_early'] for x in central), names=sum(x['names'] for x in central),
        slip=mean(x['mean_roundtrip_slip_bps'] for x in central),lead=mean(x['lag_seconds'] for x in central))

def render(a):
    fmt=lambda x,unit='': '—' if x is None else f'{x:+.3f}{unit}'
    net=lambda v:fmt(v,'%')
    d=a['versions'][PRIMARY]
    b=d['horizons']['24h']
    after=d['time']['after']
    before=d['time']['before']
    fresh=a['versions'][NEW]['horizons']['24h']
    cov=a['coverage']
    ft=lambda group,k,field='mean_top_net_pct':group['factors'][k][field]
    ic=lambda group,k:fmt(ft(group,k,'mean_ic'))
    oi,fund=fr.LAGGED
    lines=[]
    put=lines.append
    put('# Top 50 選幣因子驗證')
    put('')
    put(f"台灣時間 {fr._time(a['as_of']).astimezone(TZ):%Y-%m-%d %H:%M}。主樣本為 V2.12 的原始 Top 50，從 {d['first'][:16].replace('T',' ')} 到 {d['last'][:16].replace('T',' ')}，共有 {b['runs']} 輪完整的 24 小時觀測。")
    put('')
    put('## 判讀')
    put('')
    put(f"- **替換 CVD 的效果**　將原量價的 15% 權重全換成 CVD，前十名平均 24 小時淨報酬由 {net(ft(b,'strength'))} 變為 {net(ft(b,'strength_cvd'))}，同輪差 {fmt(b['top_delta_pct'])} 個百分點。第一段 4 小時排除後，差距為 {fmt(d['delay']['top_delta_pct'])} 個百分點。")
    put(f"- **前期資金費**　12/1 切分前後的平均排名相關係數（IC）由 {ic(before,fund)} 變為 {ic(after,fund)}。較後區間的前十平均為 {net(ft(after,fund))}。")
    put(f"- **前期未平倉量（OI）變化**　後段前十籃子的平均為 {net(ft(after,oi))}，中位數為 {net(ft(after,oi,'median_top_net_pct'))}，正報酬占 {ft(after,oi,'positive_top_ratio'):.1%}。")
    if d['oi_after']:
        conc=d['oi_after']
        pairs=sorted(conc['omit_symbol'].items(),key=lambda x:(x[1],x[0]))[:2]
        results='、'.join(f'只排除 {sym} 得 {net(val)}' for sym,val in pairs)
        put(f"  每次移除單一幣種後從同輪候選遞補至十名，共用 {conc['runs']} 輪，原均值 {net(conc['mean_top'])}。影響最大的兩個下修情境為{results}。這是事後集中度檢查，不建議把這兩個幣加入排除名單。")
    put(f"- **新版檢驗**　目前 V2.16 有 {fresh['runs']} 輪完整 24 小時結果。四項新增因子只採用當時實際寫入的值。原榜內重排與固定持有結果不能證明有停損及停利的 READY 策略可獲利，沒有據此變更權重或下單規則。")
    put('')
    put('## V2.12 固定持有 24 小時')
    put('')
    put('每輪在同一批幣內排序，再對各輪等權平均。正 IC 代表分數較高的幣傾向有較高淨報酬，仍須檢查絕對績效。差距為同輪前十減後十，單位為百分點。分界同分按比例納入。破折號代表缺資料。')
    put('')
    put('| 分數或因子 | IC 輪數 | 平均幣數 | IC | 前十淨均值 | 前十淨中位數 | 前後十差距 | 延後 4h 進場淨均值 |')
    put('|---|---:|---:|---:|---:|---:|---:|---:|')
    for name in FACTORS:
        f=b['factors'][name]
        size='—' if f['mean_names'] is None else f"{f['mean_names']:.1f}"
        put(f"| {NAMES[name]} | {f['ic_runs']} | {size} | {ic(b,name)} | {net(f['mean_top_net_pct'])} | {net(f['median_top_net_pct'])} | {fmt(f['mean_spread_pct'])} | {net(ft(d['delay'],name))} |")
    put('')
    put('## 時間與市場狀態的敏感度')
    put('')
    put(f"以台灣時間 2026/12/01 00:00 為界，前段要求整輪標籤當時已結算，後段要求所有報價都在切點之後或當下。切點附近另有 {d['time']['purged']['runs']} 輪僅納入全期。這是回顧性切分，尚未取得事先封存的獨立驗證集。版本及市場狀態拆開列示，全期僅供描述。")
    put('')
    put('| 區間或狀態 | 完整輪數 | 正式前十淨均值 | CVD 替換差（百分點） | 動能 IC | 現貨 CVD IC | 前期 OI IC | 前期資金費 IC |')
    put('|---|---:|---:|---:|---:|---:|---:|---:|')
    for name,g in [('V2.10 早期對照',a['versions'][EARLIER]['horizons']['24h']),('V2.12 切分前',before),('V2.12 切分後',after),*d['regimes'].items(),('V2.16',fresh)]:
        put(f"| {name} | {g['runs']} | {net(ft(g,'strength'))} | {fmt(g['top_delta_pct'])} | {ic(g,'alpha_raw_pct')} | {ic(g,'shadow_cvd')} | {ic(g,oi)} | {ic(g,fund)} |")
    put('')
    put('| 持有期間 | 輪數 | 正式前十淨均值 | 15% CVD 前十 | 前期 OI 前十 | 前期資金費前十 |')
    put('|---|---:|---:|---:|---:|---:|')
    for h,g in d['horizons'].items():
        put(f"| {h} | {g['runs']} | {net(ft(g,'strength'))} | {net(ft(g,'strength_cvd'))} | {net(ft(g,oi))} | {net(ft(g,fund))} |")
    put('')
    sizes=[q['runs'] for q in d['phases'].values()]
    means=[ft(q,'strength') for q in d['phases'].values()]
    put(f"完整 24 小時報酬每隔 4 小時起算，相鄰輪次大量重疊。另依台灣時間每日六個固定時段分組，組內依時序略過仍重疊的輪次，各組保留 {min(sizes)} 至 {max(sizes)} 輪。正式前十各時段均值介於 {net(min(means))} 和 {net(max(means))}。各組彼此仍相關，沒有把所有輪次視為獨立試驗。")
    put('')
    put('## 交易成本、時間偏誤與覆蓋')
    put('')
    put(f"- **原始成本**　依專案的 {d['identity'][1]} 模型，開倉採賣一與委託簿深度或備援成交估價，平倉採收盤價扣滑價。由進出價格計算後再扣雙邊共 {d['identity'][3]:g} 基點費用及記錄的持有期資金費。V2.12 這批標籤的平均雙邊記錄滑價為 {d['slip']:.2f} 基點，已反映在價格，沒有二次扣減。")
    put(f"- **時間偏誤**　V2.12 共 {d['names']:,} 筆 24h 報價，其中 {d['early']:,} 筆早於排名生成，平均早 {d['lead']:.0f} 秒。深度快照可能較晚，原結果無法直接交易。敏感度檢查要求首個 4h 結束時排名已寫入，從原 4h 平倉價反推收盤價，加上起始半價差比例與進場滑價後作為買價，沿用原 24h 平倉價且僅扣中間 20 小時的資金費及一次雙邊手續費。共 {d['delay']['runs']} 輪。延遲時點僅有估計成本，持有時間也較短。")
    put('- **選樣限制**　先依相同版本與設定選每根收盤的最早排程。只分析完整原榜，並未納入改變權重可能進榜的其他幣。前期 OI 和資金費限同版本、同設定、收盤前已存檔、距今輪收盤 8 小時內的上榜重疊幣，故無法直接與全部 50 幣等量比較。')
    put(f"- **全庫覆蓋**　共 {cov['runs']} 輪，{cov['quoted']:,} / {cov['original_top50']:,} 筆有效報價。4h、24h、3d、7d 完整輪數分別為 {'、'.join(str(cov['complete_runs'][h]) for h in fr.HORIZONS)}，未到期為 {'、'.join(str(cov['pending_runs'][h]) for h in fr.HORIZONS)}。因缺排名或報價排除 {cov['excluded_run_horizons'].get('missing_rank_or_quote',0)} 個輪次與期間組合。")
    put('')
    put('## V2.16 後續樣本')
    put('')
    put('新版與舊版分開統計，重跑時只納入已完成觀測的輪次。空白項目不填入舊資料，也不當成零報酬。')
    put('')
    put('| 因子 | 4h IC 輪數 | 4h IC | 24h IC 輪數 | 24h IC | 24h 前十淨均值 | 延後 4h 進場淨均值 |')
    put('|---|---:|---:|---:|---:|---:|---:|')
    short=a['versions'][NEW]['horizons']['4h']
    for k in ('strength', *fr.CORE_FACTORS):
        put(f"| {NAMES[k]} | {ft(short,k,'ic_runs')} | {ic(short,k)} | {ft(fresh,k,'ic_runs')} | {ic(fresh,k)} | {net(ft(fresh,k))} | {net(ft(a['versions'][NEW]['delay'],k))} |")
    put('')
    put('## 重跑與查核')
    put('')
    put(f"從專案目錄執行 `python scripts/verify_factors.py` 會以唯讀連線重新分析最新資料並更新本報告。採用專案分組邏輯，核對了 {a['checks']['checked_cost_labels']:,} 筆成本公式及 {a['checks']['checked_cohort_metrics']:,} 項分組指標。另可執行 `python -m unittest discover -s tests -p test_verify_factors.py` 檢查合成資料。")
    put('')
    put('[分組及敏感度明細](factor_windows.json) · [逐輪指標](run_metrics.json)')
    return '\n'.join(lines)+'\n'

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database',type=Path,default=ROOT/'data/binance_research.sqlite3')
    parser.add_argument('--as-of',type=datetime.fromisoformat)
    parser.add_argument('--output-dir',type=Path,default=ROOT/'output/factor-check')
    args=parser.parse_args()
    db=sqlite3.connect(args.database.resolve().as_uri()+'?mode=ro', uri=True)
    try:
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        db.execute('SELECT COUNT(*) FROM signal_runs').fetchone()
        now=args.as_of or datetime.now(timezone.utc)
        require(now.tzinfo is not None and now<=datetime.now(timezone.utc), 'Require non-future time with UTC offset')
        records,canonical,checks=capture(db, now)
        require(db.total_changes == 0 and db.execute('PRAGMA query_only').fetchone()[0]==1, 'Read-only invariant')
    finally:
        db.close()
    analysis=dict(as_of=canonical['as_of'],model=canonical['model'],coverage=canonical['coverage'],checks=checks,
        versions={v:groups(records,v) for v in (PRIMARY,EARLIER,NEW)},cutoff=CUT.isoformat(),
        source_sha256={p.name:sha256(p.read_bytes()).hexdigest() for p in [Path(fr.__file__),Path(__file__)]})
    require(analysis['versions'][PRIMARY]['time']['after']['factors'][fr.LAGGED[0]]['top_runs']>0, 'Report needs V2.12 observations after 2026-12-01')
    report=render(analysis)
    args.output_dir.mkdir(parents=True,exist_ok=True)
    for name,payload in [('factor_windows.json',analysis),('run_metrics.json',records)]:
        (args.output_dir/name).write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False,indent=2 if name=='factor_windows.json' else None)+'\n',encoding='utf8')
    print(analysis['checks'],analysis['coverage'])
    (args.output_dir/'因子驗證.md').write_text(report,encoding='utf8')
if __name__=='__main__':
    main()
