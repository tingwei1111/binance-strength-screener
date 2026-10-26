# 通知中斷恢復與共用 API 配額

## 本次問題

2026-09-23 16:00 的 4H 掃描遇到 Binance 429/418，三次嘗試於冷卻結束前用完。
冷卻紀錄到 17:05:50，但舊排程必須等到下一個 4H 時段才再掃描。
12:00 的母體資料隨後過期，15m 計畫到期，5m 預警無法再產生新訊號。
Telegram 傳輸當時仍有成功紀錄；程序心跳正常不代表資料與通知正常。

## 恢復規則

- 共用 HTTP 冷卻期間不啟動 4H 採集、不增加一般失敗次數。到期加 15 秒餘裕後，由每分鐘恢復工作重試。
- 子程序把實際限流或本機額度不足轉為結構化 `retry_error`。父排程核對本次 `execution_id`、開始時間與未提交狀態，避免將其他錯誤誤判為限流。
- 一般失敗保留三次上限；實際執行中遭限流或額度不足另計，每時段最多六次。單純等待不計次，避免無限完整重跑。
- 重新啟動保留等待期限；跨越新 4H 時段後，舊待處理工作標記 `superseded`，只採集最新時段。
- 已提交資料不因通知或研究失敗重掃。原 90% 衍生資料完整率、報告時效、進場計畫期限與行情新鮮度檢查維持。
- 舊三次耗盡紀錄只有在日誌證據、原冷卻期限及最新時段吻合時，才能給一次有稽核紀錄的額外一般嘗試；保留原失敗次數。

## 請求配額

`binance_rate_limit.py` 對正式 curl 客戶端與早期預警的 urllib 客戶端共用跨程序計數與並行租約。
各 host 獨立記錄，funding 與統計端點另有共用五分鐘額度。

| 本機上限 | 預設 |
|---|---:|
| Futures request weight／分鐘 | 1,200 |
| Spot request weight／分鐘 | 3,000 |
| 每個 host 的請求次數／分鐘 | 240 |
| Funding 端點合計／五分鐘 | 400 |
| Futures statistics 端點合計／五分鐘 | 800 |
| 每個 host 的同時請求 | 4 |

這些是保守的本機預算，不等於交易所的所有限制。依端點與 `limit` 計算權重，未知路徑保守計費；可信的 IP 使用量回應只用來收緊額度。官方標示不準確的 ticker 使用量不作為放寬依據。

`critical` 工作可用全部本機額度，`normal` 使用 80%，`research` 使用 50%；並行上限分別為 4、3、1。
4H 掃描與 15m 監控屬 critical，早期預警屬 normal，研究／NAV／等待觀察屬 research。
這是容量保留與退讓，不保證嚴格 FIFO 排序。同 IP 上不使用此模組的外部程式仍可能觸發交易所限流。

請求狀態預設儲存在 `data/binance_api_cooldown.budget.json`，可用 `budget_snapshot()` 查看最近五分鐘按工作及端點彙總的請求量。
採集等待與網路傳輸不持有配額檔案鎖；並行租約在正常返回、例外與失效程序回收時釋放。

## 歷史快取

`data/binance_history_cache.sqlite3` 共用已收盤的合約 4H K 棒與已公布 funding。
K 棒僅補缺少區間；funding 較舊區間共用，最近 24 小時重新核對，避免鎖死晚公布資料。
缺棒不算完整、格式錯誤不算有效覆蓋；不同回應的衝突會明確失敗。
funding 快取可縮短資料範圍，但需要新鮮核對的請求不保證減少次數。
即時 order book、深度、報價以及 OI／basis 不套用此快取。
既有 NAV 的研究資料與 immutable manifests 保留。

## 狀態與驗收

`data/notification_health.json` 及 scheduler 心跳內的同名欄位分別顯示來源時間、資料新鮮度、掃描狀態、Telegram 交付狀態與預定恢復時間。
資料過期會通知；只有最新時段資料已提交且該報告 Telegram journal 為 success，才發「報告已恢復」。
恢復通知保留去重 key；報告本身沿用既有逐則交付去重紀錄。

離線驗收涵蓋冷卻零採集、到期恢復、跨程序錯誤傳遞、重啟及跨時段、配額競爭、優先容量、租約釋放、歷史快取缺口與通知去重。
實際測試與本機排程恢復結果見 `output/notification-recovery-20260923/README.md`。

官方依據：[Futures 限流](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info)、[市場端點限制](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)。
