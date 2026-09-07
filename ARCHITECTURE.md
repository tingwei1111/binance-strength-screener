# 系統架構與 Schema v4

## 4H 資料流

```text
00:00:05 / 04:00:05 / 08:00:05 / 12:00:05 / 16:00:05 / 20:00:05 Asia/Taipei
  ├─ market_snapshot.py       全市場 Spot/Futures Bid1、Ask1 快照
  ├─ build_binance_universe.py 現貨與 USDT 永續交集
  ├─ rank_binance_strength.py  正式強勢分數 + Shadow CVD
  ├─ derivatives_enrichment.py OI/價格四象限、Funding、Basis、Depth
  ├─ finalize_quality_picks.py 合約過濾、ATR 定倉、組合風控、模擬 Fill
  ├─ pre_breakout.py          Top 50 蓄勢／爆發前潛伏觀察
  ├─ pending_execution.py     建立 PENDING 候選；每 15 分鐘更新 READY 狀態
  ├─ research_store.py         Schema 遷移、訊號、5m 路徑與前瞻報酬
  ├─ position_manager.py       先退出/降倉，再回收額度及換倉
  ├─ evaluate_shadow_cvd.py    Spearman IC 研究報告
  └─ telegram_delivery.py      Top 50、精選、TradingView 附件與撮合／OI 風險摘要
```

所有正式檔案仍先在暫存目錄建立並驗證，再以可回復的原子發布流程更新；
`data/data_commit.json` 只在全部檔案校驗成功後寫入。`market_snapshot.py`
是每次 4H 鎖定後的第一個網路工作，避免後續數百檔 K 線抓取污染開盤報價時間。

## 新增與修改檔案

- `execution_model.py`：Ask1/Bid1、前五檔深度 VWAP 與保守回退滑價。
- `market_snapshot.py`：平行抓取 Spot/Futures 全市場 `bookTicker`。
- `oi_price_analyzer.py`：4H、24H 同期 OI × 合約價格四象限。
- `position_manager.py`：持倉狀態、退出優先級、降倉與強勢差換倉。
- `evaluate_shadow_cvd.py`：無 SciPy 依賴的 Spearman IC 評估。
- `healthcheck.py`：開始、成功、失敗 Ping；永不輸出 Webhook URL。
- `scheduler.py`：APScheduler 每四小時執行主流程，並每 15 分鐘執行待確認候選監控。
- `Dockerfile`、`docker-compose.yml`：固定 `Asia/Taipei` 並持久化 `data/`。
- `rank_binance_strength.py`：解析 Base Volume 與 Taker Buy Base Volume。
- `derivatives_enrichment.py`：加入同期合約價格、四象限及開盤撮合欄位。
- `research_store.py`：Schema v4、新撮合結果與 Shadow Factor 研究表。
- `finalize_quality_picks.py`：OI 乘數、B 象限緊縮停損及實際名目重算 Fill。
- `pre_breakout.py`：VCP、量能枯竭、均線糾結、相對強度與突破區間觀察清單。
- `pending_execution.py`：4H 候選 TTL、15m 收盤確認、即時深度重算與模擬持倉觸發。
- `margin_risk.py`：逐倉槓桿清算價保守估算與停損距離安全閘門。
- `run_daily_pipeline.py`：整合新模組與健康檢查生命週期。

## SQLite Schema v4

Schema 升級只做 `CREATE TABLE IF NOT EXISTS` 與 `ALTER TABLE ADD COLUMN`，不刪除
舊欄位或歷史列。

### `signals` 新增欄位

```text
old_vol_score, shadow_cvd_score, shadow_cvd_raw,
net_cvd_24h_base, taker_ratio_24h,
open_quote_time_utc, open_futures_ask, open_futures_bid,
simulated_entry_price, entry_slippage_bps, exit_slippage_bps,
entry_slippage_source, execution_model_version
```

### `derivative_snapshots` 新增欄位

```text
price_change_4h_pct, price_change_24h_pct,
oi_quadrant_4h, oi_quadrant_24h, oi_multiplier,
oi_stop_distance_multiplier, oi_trade_allowed,
open_quote_time_utc, open_spot_bid, open_spot_ask,
open_futures_bid, open_futures_ask, simulated_entry_price,
entry_slippage_bps, exit_slippage_bps,
entry_slippage_source, execution_model_version
```

### `signal_outcomes` 新增欄位

```text
decision_time_utc, quote_time_utc, reference_ask,
entry_slippage_bps, exit_slippage_bps, execution_model_version
```

`horizon_bars` 自 Schema v4 起代表 5 分鐘 K 棒數：4H=48、24H=288、
3D=864、7D=2016。舊版列由 `strategy_version` 與 `execution_model_version`
區分，不覆寫。

### 新增資料表

- `shadow_factor_observations`：每日標的的舊成交量分數、Shadow CVD 分數與
  4H／24H 前瞻毛報酬。
- `positions`：每次模擬持倉的完整生命週期；同一 symbol 同時只能有一筆
  `OPEN` 或 `REDUCE`。
- `position_events`：不可覆寫的 OPEN、REDUCE、STOP_MOVED、CLOSE 事件。
- `processed_position_runs`：確保同一 `execution_id` 重跑不會重複換倉。

## 持倉事件優先級

```text
Hard/Trailing Stop
→ Market Crash
→ Contract/OI Block
→ Time Stop
→ Alpha 衰竭（兩項失效平倉；一項失效降至 50%）
→ 2R 後 BE + 1.5 ATR Trailing
→ 強勢分數差至少 0.5 才強制換倉
```

此狀態機是研究模擬，不會送出真實交易所訂單。

## 4H 與 15m 執行邊界

4H 流程只負責產生候選與風險計畫。未通過即時價格區間或 15m 收盤確認的標的會
寫入 `pending_execution.json`，預設 TTL 為一個 4H 週期。排程器每 15 分鐘重新抓取
Futures bookTicker、前五檔深度與 15m K 棒；通過後寫入 `execution_ready.json`，並以
`pending:<candidate_id>` 的冪等 run id 交給 PositionManager。這個階段仍是模擬狀態，
不會直接送出 Binance 訂單。

## 槓桿與清算安全

`margin_risk.py` 不把槓桿當作風險縮放器，而是獨立檢查：以假設槓桿、維持保證金率
與手續費估算逐倉多單清算價，若清算價未低於初始停損及最低緩衝，候選會被
`rejected_margin` 阻擋。這是研究用保守近似，正式下單前必須以帳戶實際
`leverageBracket` 回傳值重算。
