# V2.5 狀態式進場引擎

本文件描述 V2.5；潛伏清單生命週期、歸因、影子回測與自動升級的最新功能，請以 [V2.6 研究引擎](RESEARCH_V26.md) 為準。

## 已部署的路徑

本機 launchd → 常駐 APScheduler → 4H 掃描 → 計畫及 WATCH →
15m 重評 → 區間／延伸／到期／確認／保證金檢查 →
組合剩餘額度 → 模擬成交回報 → Telegram 更新及不可變事件。

4H：台北時間 00、04、08、12、16、20 點後 5 秒。
15m：每小時 00、15、30、45 分後 20 秒。掃描完成亦立即重評一次；
須使用訊號棒之後的已收盤 15m 確認，切棒前的確認不能沿用。
遇到主流程鎖定，watcher 每 5 秒重試，最多 12 次。

Mac 使用 LaunchAgent `com.ting.binance-strength.scheduler`，登入後啟動並在
程式退出時重啟。程式位於專案 `.venv`，使用 `caffeinate -i` 阻止閒置休眠。
闔蓋、關機、登出仍可能停止工作。這是秒級目標排程，不是即時作業系統保證；
API 處理時間與報告完成時間另計。舊 Codex `top-50` 執行型排程已暫停以免重複。

## 資料及相容性

| 位置 | 內容 |
|---|---|
| pending_execution.json | 既有 schema 1，新增 base_notional_cap_usdt、market_regime_state、槓桿與保證金參數 |
| lifecycle | Signal schema 2，BREAKOUT／PULLBACK 按原計畫對應；RECLAIM 尚未啟用 |
| signal_lifecycle.sqlite3 | lifecycle_signals、不可變 lifecycle_events、不可變 entry_observations |
| entry_research_report.json | 唯一訊號數、拒絕原因、狀態數、影子進場分數 |
| scheduler_status.json | PID、時區、每 30 秒更新的時間、下次任務時間 |
| telegram_entry_delivery_state.json | 15m 通知的獨立去重與重試紀錄 |

不更改既有歷史檔案。舊候選缺少市場狀態時只觀察，等待新 4H 計畫才允許進場。
正式策略版本由 2.4.0 升為 2.5.0；新舊策略績效仍分開計算。

## 決策規則

- 超過 reference 1.5 ATR：WAIT，等待回到區間。
- 訊號 TTL 為訊號棒時間後 4 小時；斷網時也能到期，不能無限延長。
- 15m 確認必須相鄰、已收盤、最新一棒不超過 15 分鐘。
- 使用同一深度快照的 Ask/Bid 及 VWAP。深度缺失／過時或取數失敗時 WAIT。
- 每次依固定原始名目上限重新計算數量，包含費用、停損滑價和清算距離。
- Risk-on 與 Caution 可進入重評；Caution 沿用有效損失預算減半。
  Crash 或未知 regime 禁止新增。此版本 regime 來源仍是最近 4H 掃描。
- 新進前檢查總名目、單幣、群組及 BTC beta 額度；最多 3 檔在倉，容量不足等待。
  既有多於 3 檔時不強制平倉。15m 不使用舊 4H 報價重算退出。
- READY 只表示通過進場條件。只有模擬 PositionManager 的对应成交回報
  才設為 ENTERED；每個 signal 對應自己的 entry_run_id。

## Entry Quality 與研究邊界

分數為觀察用：區間 30、確認 30、滑價 20、訊號年齡 20，輸出 0–100。
它不更改 strength_score，不作勝率、正期望值或已驗證因子解讀。
Entry Plan 內 2R 目標是示例；不是經阻力位估算的真實出場指令。

P2 尚未完成：完整持倉路徑的 MFE/MAE/R 歸因、影子策略的獨立成交回測、
walk-forward 驗證及 Promote 審核。現有 PositionManager 仍管理 4H 模擬退出，
既有 CVD 研究照常；自動進場研究報告只彙整觀察，promotion_allowed 固定 false。
潛伏清單尚未接入同一 pending 成交管道。

## 驗證與維運

```bash
.venv/bin/python -m unittest discover -s tests -q
.venv/bin/python run_daily_pipeline.py --dry-run --enrichment-workers 2 --skip-outcomes
launchctl print gui/$(id -u)/com.ting.binance-strength.scheduler
```

查閱 data/scheduler.stdout.log、data/scheduler.stderr.log 及 scheduler_status.json。
若服務因隱私權限制無法讀取 Documents，需由 macOS 設定允許執行環境存取。
請勿同時啟動 Docker scheduler 或舊 Codex 執行排程；.scheduler.lock 僅能保護
同一主機、同一資料目錄中的 scheduler。
