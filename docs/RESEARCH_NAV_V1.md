# 研究 NAV、證據門檻與成熟度追蹤

2026-09-09 新增，2026-09-22 改善資料快取與分批取得。正式強勢排名及進場規則未變；
本次保留目前策略版本與 NAV 計算版本，不重設研究樣本。
此升級只擴充研究計算，**不送出幣安訂單、不恢復持倉管理或自動平倉**。

## 模組與資料結構

| 檔案 | 用途 |
| --- | --- |
| `research_nav.py` | 合約成交路徑、mark 評價、現金與未實現損益、完整日報酬、夏普值 |
| `research_nav_cache.py` | 共用 immutable 5m 行情、funding 覆蓋、區間合併與公平工作預算 |
| `research_evidence.py` | 勝率區間、樣本缺口、NAV 覆蓋與研究升級門檻 |
| `waiting_comparison.py` | 三策略成熟標籤、公平重試、等待時間與缺行情分開統計 |
| `strategy_research.py` | 原固定開發／驗證／保留窗口，加上新證據門檻 |
| `telegram_delivery.py` | 4H 報告附研究進度與有時間戳的 NAV 摘要 |
| `scheduler.py` | 保留 4H 報告、15m 觸發；新增 15m NAV、每小時標籤補齊 |
| `tests/test_research_nav.py` | 未實現損益、費用／funding、缺資料、樣本限制及公平佇列測試 |

新增 `data/research_nav.sqlite3`：

- `inputs(id TEXT PRIMARY KEY, payload TEXT)`：每個觀察／評價截止時間的不可變輸入。舊紀錄保留完整合約與 mark 路徑；新紀錄使用 `input_schema=shared-market-v1` 小型 manifest，引用共用棒的 symbol/time 範圍，並固定該次 funding 事件。
- `nav_records(id INTEGER PRIMARY KEY, digest TEXT UNIQUE, payload TEXT)`：去重的 NAV 點、研究事件與假設紀錄；變更只追加，不覆寫。
- `reports(id TEXT PRIMARY KEY, payload TEXT)`：SHA-256 定址的摘要、輸入引用與紀錄 watermark；依 watermark 可重建當時曲線，不每 15 分鐘重複存整份歷史。
- `work_queue(id TEXT PRIMARY KEY, last_attempt INTEGER)`：可變的重試進度；先保存嘗試序號再發請求。
- `inputs`、`reports`、`nav_records` 由 SQLite trigger 禁止 UPDATE／DELETE。每次重算新增快照，不增加交易樣本數。

2026-09-22 新增的表不覆寫舊紀錄：

- `market_bars(symbol,kind,open_ms,payload)`：每個幣、合約或 mark、5m 開棒時間一筆，只存計算需要的 OHLC 與收棒時間。
- `market_funding(symbol,at_ms,payload)`：不可變結算事件。
- `market_funding_coverage(id,symbol,start_ms,end_ms)`：已成功驗證的 `(start_ms,end_ms]` funding 覆蓋。成功但空的回應也保存覆蓋；抓取失敗不建立覆蓋。
- 以上三表由 trigger 禁止 UPDATE／DELETE。重疊資料不一致會停止本輪，不能偷偷覆寫舊價格或結算。
- `nav_batch_state(id,payload)`：可變工作進度，保存固定估值截止點及各母體的 observation identity；策略／NAV 版本分開存放。

三策略 SQLite 額外加入 `work_queue` 與不可变 `reports`；舊表及舊紀錄不改寫。
三策略報告 schema 升為 2，明確區分目前策略版本與所有歷史紀錄數。
NAV 報告 schema 1、計算版本 `mark-nav-1`；不同策略版本不混用績效。

最新輸出（可覆蓋的檢視檔，歷史在 SQLite）：

- `data/research_nav_report.json`
- `data/research_evidence_report.json`
- `data/waiting_comparison_report.json`
- `data/strategy_research_report.json`
- `data/entry_quality_calibration.json`

## NAV 計算契約

三種 timing 策略、三種 Entry Quality 門檻，各自使用獨立研究帳本。
同一家族共用觀察起點，未進場日保留平坦現金曲線；沒有進場的分支標記 `no_entries`，不稱為成功避險或零風險策略。

初始 10000 USDT、最多同時 3 幣、每筆最多 50 USDT **初始價格風險**。
保留完整名目金額與進場費用，不使用槓桿。50 USDT 並非含所有成本的最大損失保證。
以實際保存的模擬進場報價開始；不能回填成 4H 收盤价。
費用每邊 5bps、退出衝擊 15bps；進場衝擊已在保存的 fill 中。

`NAV = 初始現金 + 已實現毛損益 − 已支付費用 − funding − 退出滑價 + 未實現損益`

未實現損益使用 **已收盤 5m mark price**；假設退出由合約成交 K 棒決定，
沿用原始停損、2R 目標及 24h 時間退出。不同時間事件按時序處理；同時刻先結 funding，
再退出、再考慮新觀察。不以後來的勝負決定當時的組合名額。
同棒碰停損和目標採停損優先，部分入場棒觸價也標記模糊；這些觀察不從 NAV 消失，
卻會阻止研究升級。成交模型與舊 forward replay 有交叉核對測試。

任一需要的合約棒、mark 棒或 funding 抓取不完整，該組合標記 `incomplete_data`、NAV 為 null。
不把抓不到資料的時段補成零報酬，也不跳過未知標的來改選其他贏家。
成功但空的 funding 端點回應視為期間無結算，仍是資料供應端假設。

## 夏普值與回撤

- 從完整、連續 UTC 日界線 NAV 計算日報酬，包含沒有退出／沒有進場的日子。
- 排除第一個不完整日和當日未完成部分；不將多日缺口假裝成一天。
- 至少 30 筆完整日報酬、標準差大於零才顯示夏普值；其餘回傳 null 及原因。
- 以零無風險利率作參考，日超額報酬平均／日標準差乘 `sqrt(365)`。
- 這是描述性估計，30 天不是有效性證明；加密市場相關性與非平穩性仍會影響估計。
- 回撤包含持有期間的 mark 浮虧，但 5m 收盤評價看不到棒內最深浮虧；不包含槓桿清算模型。

## 校準與研究政策升級

原 30 天開發、30 天驗證、30 天保留資料窗口不縮短。
原每必要窗口至少 100 筆、30 個獨立訊號棒、25 天進場跨度、正的群組報酬下界及勝過基準等條件保留。
新增：同版本、新鮮 NAV（30 分鐘內）、至少 30 個完整日報酬、驗證／保留窗口 NAV 完整、
沒有模糊成交，且兩窗口 mark 回撤均不差於基準。
NAV 使用連續研究帳本的窗口回撤；原標籤比較仍為各窗口独立分配、退出時間 purge。
不拿兩者的絕對損益當成相同資金曲線。

每個勝率分箱新增 Wilson 95% 區間、缺幾筆／幾個獨立訊號棒；
此二項區間是描述性資訊，不能取代相關訊號的群組報酬檢驗。
分箱還要有 25 天跨度且無模糊標籤才標記可校準。
`promotion_ready=false` 時不放寬門檻；目前尚未證明有效，三策略 timing 比較仍不自動 Promote。

## 成熟度與排程

將假設觀察分成「24h 尚未到」「已到期待補資料」「本輪抓取失敗」「已完成標籤」，
並列最早可以補報酬的時間。它不是保證完成時間。
三策略共同機會比較另等機會池到期 + 24h + 5m；更早機會缺資料時顯示阻塞原因，
不跳過缺資料直接比較後來完成的贏家。
缺監控／不明拒絕不再直接計入「避開虧損」；已知最後 WAIT 狀態的比較仍不代表全程監控無缺口。

- 原 4H 報告：台北 00／04／08／12／16／20:00:05，不變。
- 原 15m 監控：每刻鐘 :20 秒，不變。
- 新 NAV：每小時 02／17／32／47 分 :05 秒。每輪最多抓 60 個「共用幣別行情區間」，4 個並行；每個區間共抓合約、mark、funding，不再為重疊 candidate 各抓一次。
- 三策略標籤：每小時 07:05 補齊，另保留 4H 研究工作。每輪最多 30 筆、持久化輪替重試。
- 原校準研究：每 4 小時 :20:05，不變。
- Telegram 下次 4H 報告會帶研究摘要，不額外每 15m 推播。

## 驗證及操作

```bash
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python research_nav.py --directory data
.venv/bin/python waiting_comparison.py --directory data
.venv/bin/python strategy_research.py --directory data
```

加 `--offline` 不抓行情；可讀舊 snapshot 或組合已完整覆蓋的共用快取，缺資料仍顯示 `incomplete_data`。離線也遵守已開始批次的固定截止時間，不拿舊估值充當現在。

## 2026-09-22 分批與快取改善

舊流程將當輪 `as_of` 放入每個觀察的快取鍵；在近期 323 個未滿 24h 的觀察、每輪 60 個抓取上限下，每輪截止點往前移，前輪補到的輸入又不足以支持新截止點。新流程採以下規則：

1. 開始一批時固定 `as_of_ms` 及各母體 observation identity；未完成就沿用同批。其後的新訊號或補入舊 receipt 留到下一批，避免母體持續增長。
2. 合併同幣重疊的合約／mark／funding 缺少區間，只取得新增或缺漏的 5m 棒。單區間最多 1440 棒，低於端點截斷上限。
3. 每輪至少為一般工作保留一個 slot，其餘預算最多四分之一優先留給 quality；同類工作依持久化 last-attempt 排序。預算只有一項時使用整體公平輪替，失敗的 quality 不會永遠佔住唯一名額。
4. 所有母體輸入驗證與 NAV 完整後才結束批次，下一輪向目前時間前進。缺行情不能跳過該機會，公式、2R/原始停損/24h 出場、容量及成本均未更改。
5. `generated_at` 是產生時間，`as_of_ms` 才是估值時間；批次補齊可能產生較舊但完整的 NAV。原 30 分鐘新鮮度門檻仍使用估值時間，不會因剛寫報告就通過升級。

報告維持 schema 1，新增 `batch` 診斷：`status`、`started_at`、`target_as_of_ms`、`valuation_lag_seconds`、`observations`、`pending_observations`、`shared_range_jobs`、`deferred_range_jobs`、`legacy_inputs_reused`、`legacy_ranges_seeded`。`market_items_attempted` 現為本輪嘗試的共用行情區間數；`deferred_inputs` 為剩餘未完整覆蓋的不同觀察數，包含本輪失敗的項目。

既有 exact-cutoff 全量 inputs 直接重用。只對尚缺資料的觀察，向前探查最近的舊 input key 並按需匯入共用表；不掃描或改寫整個歷史資料庫。舊 `inputs`、`reports` 和 `nav_records` 原樣保留。新 manifest 的 funding 列表固定，後來增補的事件不會回頭改變舊 input 的 funding 視圖。

`run()` Python 入口與 CLI 使用同一 `.research_nav.lock`，同一目錄不能並行建立批次。快取遷移及網路工作都在鎖內；不需要刪除舊鎖檔或清空資料庫。

本次測試使用臨時 SQLite 與假行情：重疊幣別共用一次抓取、下一輪只抓新增區間、跨輪固定 cutoff/母體、舊 input 遷移、funding 覆蓋邊界與 manifest 固定事件、缺棒不補零、衝突不覆寫、quality 保留配額、失敗輪替、Python 入口互斥及 offline 不連網；保留原 NAV 成本與 forward replay 勾稽測試。測試與真實上線取得分開紀錄，不將測試通過當作已線上運行。

## 2026-09-09 原始部署紀錄

以下為原始版本當時的紀錄，並非 2026-09-22 改善後的線上驗證。

- [x] 單元測試通過：144 項，包含浮虧、負 funding、同棒歧義、去重與缺資料。
- [x] 兩輪真實 NAV 抓取零錯誤，費用與浮盈虧能勾稽。
- [x] `scheduler_status.json` 已出現 NAV／每小時標籤工作；21:07 首次每小時工作成功。
- [x] Telegram 摘要格式驗證有觀察與評價時間、研究標示且在長度上限內；此輪未額外寄送。
- [x] 升級仍被样本／NAV 證據不足阻止，夏普為 null。

首輪驗證紀錄（2026-09-09 21:05 台北評價）：
目前 50 檔機會、49 筆假設進場（入榜 47、收斂突破 2），成熟標籤 0。
入榜研究帳本納入 3 筆、NAV 9995.15 USDT、未實現 -3.56 USDT、費用 1.29 USDT；
收斂突破獨立帳本納入 2 筆、NAV 9997.41 USDT。各組初始現金皆 10000 USDT，
尚無完整日報酬，不計算夏普。這些數字只是短暫研究快照，不是策略有效性或實盤績效。
最早標籤於 9/10 20:45 具備成熟條件；預定 21:07 研究檢查可嘗試補齊，仍依行情完整性而定。

Mac 仍須開機、連網、不要闔蓋；排程與防閒置睡眠不能保證關機／闔蓋時運作。
