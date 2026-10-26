# 篩選器監控與研究資料改善

本次維持 4H 排名、15m 確認、進場區間、4h 計畫期限、停損、深度與風險門檻，沒有啟用交易下單。

## 掃描、通知、研究分開恢復

- `run_daily_pipeline.py` 的共用鎖涵蓋建立、驗證、歸檔、發布及提交狀態。發布後解除鎖，再嘗試通知。研究補算改由獨立工作處理。
- `data/pipeline_postprocess/<execution_id>/` 保存固定歸檔來源，以及 Telegram、研究各自的進度。研究重試讀原歸檔，不重新選幣；通知保留第一次產生的內容與既有去重 journal。
- 掃描成功以同排程時段、同 `execution_id`、同 4H 收盤的有效 `data_commit` 為準。`scheduler_runs.json` 新紀錄的 `completion_scope=data_committed`；不可再把這個 success 當成 Telegram 已送達。
- 通知狀態仍獨立記錄 pending/retry_pending/success/expired/superseded/blocked。保留原 30 分鐘時效，不傳過期報告冒充新資料。研究失敗與通知失敗都不重跑已提交的掃描。
- 新增 `notification-recovery`（每分鐘）與 `pipeline-research-recovery`（每小時 10/25/40/55 分）。監控、研究、通知使用不同的 scheduler executor。
- 斷電或程序退出若發生在 publish 與 job activation/status 之間，先核對歸檔與目前 commit 再修補本機狀態，不提前處理未提交的歸檔。

## NAV 共用市場資料與固定批次

- 同幣的合約/mark 5m K 棒與 funding 區間共用，不再因每個觀察或每次新的估值時間重抓重疊路徑。
- 同一批固定估值截止時間與母體，尚未完整時下一輪繼續補原批；完成後才開新批。新觀察保留在來源 ledger，於下批納入。
- 每輪最多 60 個共用區間、4 個並行；quality 有保留配額，其他工作仍按最近嘗試順序輪替。缺值繼續 `incomplete_data`/`null`。
- 舊 inputs/reports 原樣保留，新輸入使用可解析的 shared manifest；NAV 公式、策略版本、费用、funding、2R/stop/24h 與容量假設維持現有規則。
- `research_nav_report.json.batch` 提供批次狀態、原截止時間、目標截止時間、估值落後秒數、缺資料觀察數及共用區間數。完整但落後的 NAV 仍按實際 `as_of_ms` 標示，不能當最新行情。

## 狀態與監控品質

- `entry_research_report.json` schema 2 保留歷史欄位以相容舊 consumer，並加上明確的 historical scope。
- `current_lifecycle` 依 ledger 與報表時間計算是否過期；`ever_ready` 是歷史曾 READY 訊號數，皆不是成交數。
- 歷史或 ledger 的 READY 以 `REQUIRES_RECHECK` 呈現。即使儲存報價仍新鮮，研究報表也不授權進場。
- `scheduler_status.json.execution_monitor` 顯示上次成功的年齡、是否過時，以及最近七天去重的成功時槽比例和完成延遲。當前尚未超過 120 秒寬限的時槽不計入分母；沒有紀錄是未知，不是零。

## API 限流與主機限制

- 正式 pipeline、watcher、research、early warning 共用 `data/binance_api_cooldown.json`。任一模組遇到 HTTP 429/418，其他相同 host 客戶端也尊重同一退避期限；不再各自立即重試。
- 這是跨程序的限流退避，沒有宣稱已精確模擬交易所所有 request-weight 配額。沒有降低 freshness 或資料完整率門檻。
- Mac 的 LaunchAgent 已於 2026-09-22 23:05（Asia/Taipei）啟用 `caffeinate -is`，並確認兩項 sleep assertion 生效：保留防閒置睡眠，插電時追加 system-sleep assertion。這不能保證闔蓋、手動睡眠、關機或斷網時仍能監控；本機持續監控仍需開蓋、插電、連網。
- 沒有新增外部監控服務或雲端部署；尚未設定的外部 healthcheck 仍是未設定。

## 驗證與保留資料

新增測試覆蓋共享鎖釋放、通知失敗不重掃、歸檔 lineage/完整性、部分交付去重、崩潰恢復、NAV 增量補齊與固定母體、缺棒/funding 邊界、過期狀態與跨程序 API 退避。

可執行 `.venv/bin/python -m unittest discover -s tests -q` 做離線回歸測試。

`output/screener-improvements-20260922/baseline/` 保存本次修改前的範圍內檔案、LaunchAgent 與 SQLite 一致備份；`verification-data/` 為獨立 NAV 驗證副本。沒有清除舊研究紀錄。若要回退 NAV 程式，須保留 shared manifest 讀取相容性；不可直接用舊 reader 處理新 manifest，也不可用舊備份覆蓋後續新增的正式資料。

實際啟用時間、回歸結果與線上研究驗證記錄於 `output/screener-improvements-20260922/README.md` 與 `verification.json`。287 項離線回歸測試通過；正式 NAV 同一批 3,404 筆觀察已完成，缺資料觀察由 324 降至 0，六個組合完整到 2026-09-22 23:00（Asia/Taipei）。此次完成報表的最新目標時間為 23:05，估值落後 300 秒；不代表即時行情或已證明策略有效。

新版 scheduler 已重新載入並驗證 12 個排程工作與健康狀態。新的完整 4H 發布流程仍待下一個既定時槽實跑；七日覆蓋率仍含升級前的紀錄，不能據此宣稱覆蓋率已提升。
