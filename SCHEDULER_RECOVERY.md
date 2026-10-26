# 排程補跑與 Telegram 告警

2026-10-26 更新：15m 監控已區分鎖忙與行情不完整，同時槽可續跑且不誤計成功；4H 逾時會終止整組程序。早期預警分段回執由既有每分鐘通知工作恢復。詳細格式、驗證及回復邊界見 [儲存與監控可靠性修正](docs/RELIABILITY_20261026.md)。以下為歷次修正紀錄。

2026-09-23 更新：HTTP 冷卻等待已與一般失敗分開計數，新增共用 API 預算、歷史快取及實際交付恢復通知。
最新規則及驗收見 [通知恢復說明](docs/NOTIFICATION_RECOVERY_20260923.md)；以下早期紀錄中的「每輪三次」只適用一般執行失敗。

修復 2026-09-08 凌晨睡眠喚醒後，4H 掃描與 15m watcher 同時競爭資料鎖而漏寄的問題。

- 主掃描碰到退出碼 2（資料鎖忙碌）時，每 5 秒重試，最多重試 12 次。
- 每 60 秒，以及排程啟動後，檢查最新一輪 4H 報告；沒有成功紀錄就補跑。
- 每輪最多 3 次完整嘗試，間隔至少 5 分鐘。下一輪重新計數。
- 4H cron 不再因晚於 5 分鐘而直接丟棄；喚醒後只處理最新已收盤時段。
- 跨多個時段不補造舊行情或回填舊成交。補跑仍取得現在的報價及最新收盤訊號。
- cron、喚醒檢查與啟動補跑共用跨程序鎖，成功紀錄跨重啟保留。
- 主流程成功且確認 Telegram 已送達或先前已送達，才標記該輪完成。
- 主掃描設有 15 分鐘 subprocess 等待上限；重評、研究與部位保護也有等待上限。

Telegram 通知包括補跑、執行失敗、重試耗盡與恢復成功。其他排程例外／錯過時間也會
通知，每任務每小時去重。網路中斷時通知保留在本機，恢復後重試；不輸出 token。
每次補跑檢查最多發一則待發通知，通知失敗間隔至少 5 分鐘再試。

紀錄位置：

- `data/scheduler_runs.json`：每個時段嘗試次數、成功／失敗／執行中。
- `data/scheduler_alerts.json`：待發與已發通知、Telegram message_id。
- `data/scheduler.stderr.log`：實際錯誤與鎖重試。
- `data/scheduler_status.json`：排程心跳與下一次執行時間。

Mac 闔蓋睡眠期間，程序與 Telegram 通知均無法保證運行。既有 `caffeinate -i`
只防閒置睡眠。這次新增的是喚醒後恢復能力；日常準時執行仍需要開蓋、插電及連網。

測試：`.venv/bin/python -m unittest discover -s tests -q`

## 2026-09-10：研究標籤漏跑與告警競爭

04:07:05 的 `waiting-labels-hourly` 在 Mac 睡眠後，於 04:18:32 才被排程器處理，
遲到 11 分 27 秒，超過原本 300 秒容許時間，因此跳過。macOS 電源紀錄顯示
04:18:27 DarkWake；原通知使用發現時間，並非原定時間。05:09 與 07:07 已正常執行。

- 每小時研究標籤改為 `misfire_grace_time=None`，保留 `coalesce=True`、`max_instances=1`。
  喚醒後只執行合併後的一次更新，以目前資料處理成熟標籤，不回造漏掉的即時觀察。
- 其他即時監控排程的過期門檻保持原設定。
- 告警列出原定時間、發現時間及任務實際影響，不再統一套用 4H 報告說明。
- 告警鎖忙碌時，先以唯一檔名寫入 `data/scheduler_alert_spool/`；下一次 flush
  合併至告警紀錄並以原 key 去重，避免同時多任務漏跑時遺失告警。
- 心跳紀錄包含各任務的 misfire、coalesce 與 max_instances 設定，可核對生效狀態。

此修正改善喚醒後的恢復能力，不代表電腦睡眠期間仍能即時監控。

## 2026-09-11：1H／5m 早期預警

新增 `early-warning-5m`，每 5 分鐘第 40 秒執行；`max_instances=1`、
`coalesce=True`、`misfire_grace_time=120`。工作使用獨立鎖，單輪公開行情
請求時間最多 180 秒，其中預留三分之一給 5m 觀察；每根新 1H 棒建立一次蓄勢池。
未完成的同小時掃描在下一輪續查，HTTP 限流則依 Retry-After 冷卻。
喚醒只判斷最新收盤資料，不補發過時的啟動預警；早期結果不會修改原 15m 進場規則。
詳細規劃、清單及通知行為見 [早期預警 V1](docs/EARLY_WARNING_V1.md)。

## 2026-09-12：15m 喚醒恢復及監控缺口紀錄

凌晨電源紀錄顯示多次 Maintenance Sleep / DarkWake，08:16:45 才因 lid/UserActivity
完整喚醒。15m 工作原有 120 秒遲到門檻，日誌有 23 次跳過紀錄（截至 08:43）。

- 15m 監控與 5m 預警改為合併執行最新一次，不因超過兩分鐘就捨棄；仍只取得最新行情，
  不將錯過時段補成 READY、成交或過時通知。此行為使用 APScheduler 3.x 的
  [misfire/coalescing 設定](https://apscheduler.readthedocs.io/en/3.x/userguide.html#missed-job-executions-and-coalescing)。
- 15m 另設啟動及每 60 秒恢復檢查。跨程序專用鎖避免與 cron／4H 發布後檢查重疊；
  失敗保留 retry_pending，至少間隔 60 秒重試。成功只歸屬工作開始時的最新時段，
  執行跨過下一根 K 棒不會把那一根誤記為已檢查。
- 原有 4H 資料鎖、每次鎖忙重試及行情有效性門檻保留。
- Top50 等待研究觀察拆成每 15 分鐘第 50 秒的獨立工作，不再阻塞 15m 監控的完成紀錄。
- `data/execution_monitor_health.json` 保存工作健康狀態；
  `data/execution_monitor_coverage.jsonl` 追加成功检查和兩次檢查間漏掉的時段數。
  這是工作執行覆蓋率；逐標的深度／行情是否有效仍以 entry_observations 為準。
  首次啟用以前的覆蓋率標記未知，不回造成功紀錄。

使用者選擇先在這台 Mac 保持開蓋、插電、連網運行；既有 caffeinate -i 防閒置睡眠。
本次未變更全機電源設定，闔蓋、斷電或網路故障仍可能中斷服務。

驗證：test_monitor_recovery.py、test_scheduler*.py、test_entry_timing*.py。
