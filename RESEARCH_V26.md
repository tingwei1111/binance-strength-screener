# V2.6 潛伏訊號、歸因、獨立回測與自動升級

## 本次加入的五個功能

| 功能 | 實作與限制 |
|---|---|
| 潛伏清單共用生命週期 | 新增 pre_breakout 來源，建立 trigger 到 trigger+0.25ATR 的突破區間，依 tick 對齊；共用 15m、TTL、margin、portfolio、模擬成交及 Telegram。已有同幣強勢計畫則連結觀察資料並去重。 |
| MFE／MAE／R | 讀取模擬 PositionManager 的入場、減倉、平倉事件；抓完整連續 5m 永續價格及 funding，拆分毛損益、費用、退出滑價、資金費率及淨 R。 |
| 獨立影子回測 | baseline、Entry Quality≥70、≥80 三套獨立資金與持倉帳本，各 10,000 USDT、每筆最多 50 USDT 初始價格風險、最多 3 檔、同幣不重疊。 |
| Entry Quality 校準 | 實際觀察到的已平倉「模擬部位」與假設 2R 回測分開統計；按分數區間輸出勝率、淨 R 期望值、樣本量及分組信賴區間。 |
| 自動 Promote | 只升級模擬進場品質門檻（70 或 80），有固定時間保留測試、升級事件紀錄與負績效回退；不更改強勢分數、槓桿、實盤開關。 |

## 價格與歸因精度

回測從已保存、通過原始執行條件的模擬報價開始，不用下一根 K 棒開盤價代替。
影子出場規則固定：初始停損、2R 目標、24 小時後首個 5m 收盤時間退出。
這是獨立實驗，並不假裝複製正式 PositionManager 的全部退出規則。
成本為單邊 5 bps 費用、退出 15 bps 滑價及已公布 funding 的 mark×rate；
入場 VWAP 已含當時估計滑價，不重複扣款。

5m OHLC 無法得知棒內先後順序。部分入場／退出棒的 MFE、MAE 輸出上下界；
不能確認的部分不報成 tick 級精確值。同棒停損與目標同觸及時先算停損，
並標記 execution_ambiguous；有此類標籤的驗證區段不允許自動升級。
缺 K 棒、未收盤、funding mark 缺失或歷史截斷會保持未完成，不補零。

模擬持倉 R 的分母是原始數量×（入場價−原始停損）。減倉後 funding 使用剩餘
數量；出場費用依每筆減倉／平倉數量計算。沒有真實幣安帳戶成交資料，因此
「觀察勝率」是模擬系統的觀察勝率，不是實盤勝率。

## 樣本與自動升級規則

每個版本從最早具備結果的觀察開始，固定前 30 天開發、接著 30 天驗證、
再 30 天保留測試。跨越分段邊界的報酬先經持倉重播，再排除於該段統計；
不以事後結果決定入場。候選門檻只在驗證段選擇，不能依保留測試挑贏家。

驗證段及保留段都須同時符合：

- 候選與 baseline 各至少 100 筆，候選至少 30 個獨立訊號棒及 25 天跨度。
- 完整保留測試窗口已結束；無模糊成交標籤及未完成的回測資料。
- 以訊號棒分組的平均淨 R，其近似 95% 信賴下界大於 0。
- 候選平均淨 R 至少高於 baseline 0.10R，累計淨 USDT 也較高。
- 已平倉資金曲線最大回撤不得比 baseline 大。此值不代表盤中最大回撤。

通過才寫入 active_entry_policy.json 並由 watcher 自動讀取。同一版本升級一次，
保留測試之後不再反覆搜尋。升級後至少 30 筆結果且平均 R 的近似 95% 信賴
上界仍小於 0 時，回退 baseline；同版本不再自動重新升級。
固定門檻和信賴區間仍是研究政策，並非獲利保證。

Entry Quality 的觀察校準每個分數區間至少需要 100 筆及 30 個訊號棒，才會把
勝率與期望 R 帶回 watcher；不足時保持 null。舊版本、不同模型與缺分數資料
不混入本版校準。舊 4H 研究成熟度計數保持原定義，本版的樣本看新報告。

## 新增資料及排程

- data/strategy_research.sqlite3：不可變原始輸入、replay_outcomes、position_attributions、promotion_events。
- data/strategy_research_report.json：歸因、驗證、缺資料、升級狀態。
- data/shadow_baseline.json、shadow_quality_70.json、shadow_quality_80.json：獨立帳本及統計。
- data/entry_quality_calibration.json：觀察校準及影子保留測試分數桶。
- data/active_entry_policy.json：目前模擬進場政策。

原有 entry_observations 會在組合分配與 Promote 門檻之前保存條件通過的觀察，
確保升級後仍有 baseline 反事實樣本。研究輸入各有 SHA-256 指紋。
研究排程為台北 00:20:05、04:20:05、08:20:05、12:20:05、16:20:05、20:20:05，
獨立於掃描與 watcher。每輪最多抓 50 個尚未完成的資料項目，其餘待下輪。

### 2026-09-07 研究樣本與排隊修正

持倉歸因改讀完整歷史，不再只取最近 100 筆。報告僅採用符合目前持倉與事件
指紋的歸因，每個持倉一筆；舊快照仍保存在資料庫，但不重複計入校準。
校準另須對上實際進場報價時間、當前策略版本與 diagnostic-v1 分數，避免使用
同訊號較晚的觀察分數。無法精確配對的資料不納入校準。

影子回測與持倉歸因共用每輪 50 個資料項目的上限。`research_work_queue` 保存
待處理項目的最近嘗試序號：尚未嘗試者依開始時間處理，已嘗試者依序輪替；
單一失敗項目不會每輪都排在其他待處理資料之前。成功項目移出工作佇列，
不可變原始資料與研究結果保持不變。離線執行不消耗嘗試次數。
報告新增 position_count、market_items_attempted、market_items_limit 與
pending_work_items；最後一項只計入已到可研究時間、仍待完成的工作。

```bash
.venv/bin/python strategy_research.py --directory data
.venv/bin/python strategy_research.py --directory data --offline
.venv/bin/python -m unittest discover -s tests -q
```

offline 只使用已保存的研究結果建立報告及評估政策，不取市場新資料。
手動完整掃描加 watcher 可用 `from scheduler import run_pipeline; run_pipeline(scheduled=False)`，
避免把手動測試標成排程延遲。
