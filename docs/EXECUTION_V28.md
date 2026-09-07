# V2.8 執行可信度與策略診斷

本版實作 V2.8A 的核心執行修正與 V2.8B 的診斷基礎。不調整強勢權重、
型態定義、進場分數門檻或候選池；也不把新增診斷解讀為策略有效的證明。
所有成交仍是模擬，不會發送交易所訂單。

## 已完成

### 確認後取價，實際數量成交

15m watcher 先讀已收盤 K 棒，再抓永續深度；深度交易時間必須晚於確認棒。
驗證必須有 T／E 時間、資料年齡不超過 15 秒（允許最多 2 秒時鐘誤差）、
價量為正、價位排序正確、買賣盤不交叉。

初步按風險預算計算數量，再以實際數量掃描五檔，迭代縮小部位直到 VWAP
與風險預算一致。組合配置再次縮小數量時，重新計算該數量的 VWAP。
深度不足不再以固定滑價假定可成交。舊 4H 開盤參考研究的 fallback 模型
仍保留，並不代表 watcher 能據此模擬成交。

每筆紀錄含確認棒時間、market_event_time、received_at、decision_at、fill_at、
原始深度與成交模型版本。原始 signal_id、計畫內容指紋 plan_id、position_id、
position_events.event_id 各有用途。TTL 仍以訊號棒計算，不因 watcher 重跑延長。

### 獨立持倉保護

新增每 15 秒執行的 `position_guard.py`，只查已有持倉，不受 4H 掃描檔案鎖阻擋。
每個 HTTP 請求最多 3 秒、單次嘗試；資料失敗回報 degraded，下一輪重試。
它不是 WebSocket，也不是 tick 級或交易所託管停損；網路、排程、SQLite 鎖
競爭及電腦休眠仍會造成延遲。

- 停損觸發來源固定 MARK_PRICE，退出以當時永續買盤、剩餘實際數量計算 VWAP。
- 保存 stop_trigger_source/time/price 與 exit_fill_time/price，兩者不混用。
- 停損觸發先寫入持久化表，再嘗試取得可成交深度。深度不足、程式重啟或價格
  回升都不會抹掉已觸發的退出；既有觸發只需新深度，不依賴標記價再度成功。
- 以已收盤 1m 標記價 K 棒補查檢查間隔。歷史棒低點觸及停損時只記錄可能
  觸發的時間區間與 path_ambiguous，精確觸發時間和價格保持 null。
  退出使用現在的新報價，絕不回填成過去的停損價。
- 不以入場或移動停損之前的棒觸發新停損。入場／修改所在的部分分鐘與尚未
  收盤分鐘仍有無法完整重建的區間；快速觸價不能宣稱完全捕捉。
- 缺少歷史棒、待補資料、標記價或深度過期均留下錯誤。資料失效不會清空持倉。
- 4H 的慢速退出／減倉也需新鮮標記價與可成交深度，不再以現貨收盤價平倉。
  原單元測試的理想化舊模型僅透過顯式 legacy_simulation=True 保留相容性。

狀態：`data/position_guard_status.json`。排程是否運行由 scheduler_status 表示；
允不允許新增倉位還要檢查 protection 狀態 healthy 且不超過 60 秒。

### 原子額度與復原

組合額度讀取、實際數量調整、positions／position_events／processed_position_runs
寫入在同一個 BEGIN IMMEDIATE 寫入交易內完成。模擬成交是同步的，因此使用
交易鎖預留容量，沒有額外「已批准但未記帳」的資金狀態；若未來增加非同步
交易所訂單，仍需要獨立的持久化訂單／預留額度表。

程序在 commit 前中斷會回滾；commit 後 JSON 尚未更新時，從資料庫找回
原持倉回報。即使該持倉已平倉，也不把同一計畫當成新單重新開倉。
Telegram 改讀已落地的新版 OPEN 事件，依 event_id 重試通知，並記錄成功送達。
舊模型事件不會因此全數重送。外部網路回覆不確定時仍無法保證 Telegram
絕對一次送達，但通知重試不會呼叫開倉。

### 未交易原因與成本 R

- 4H ranking metadata 的 selection_diagnostics 保存 Top 50 各條已觀察的
  篩選結果與所有失敗項目。null 表示尚未評估或缺資料，不當成失敗。
- 15m entry_research_report 的 candidate_paths 區分 cannot_buy（不能買）、
  waiting（仍等待）、unallocated（尚未配置）、ready、entered。
- 同一時間的 decision／allocation 觀察分開保存，避免組合拒絕被先前 READY
  觀察遮住；研究回放使用配置前觀察，已成交校準可用配置後回報。
- entry_costs 報告初始價格風險、費用、退出價差／衝擊與成本 R。
  Funding 使用當時已知的 24h 正向成本情境；未知時完整 cost_in_r 為 null，
  另列不含 funding 的成本 R。不是預知未來費率，也尚未逐一預測未來結算時點。
- 深度退出已在價格中反映滑價，持倉損益歸因不再額外扣一次 15 bps；舊模型
  事件仍按原假設處理。
- 影子研究增加按型態的筆數、入場日數及每日已實現資金曲線。
  該曲線不是含未平倉損益的每日 NAV，closed-equity 最大回撤不是盤中最大回撤。

## 仍需研究，未直接上線的項目

以下不因本次版本升級就宣称完成或有效：

- 移除單一篩選條件的反事實交易、假突破率與扣成本績效比較。
- 蓄勢獨立大母體入口、歷史強勢回踩池、新期限與機會去重定義。
- 依型態改出場、換倉額外成本比較、相關性壓力測試。
- 完整逐日 mark-to-market 組合 NAV、跨市場階段驗證及機會層級獨立樣本。
- WebSocket 逐事件保護、本地委託簿重同步、帳戶實際清算價格。

目前先保留證據，現有模擬自動升級仍受原驗證規則限制。樣本不足不提高門檻、
不放寬條件湊交易。策略版本 2.8.0、研究模型 forward-replay-2 使新舊校準隔離。

## 驗證

114 項測試通過，含 15 項 V2.8 測試：
過期／缺時間／交叉／乱序／不足深度、确认後請求、同訊號十次重播、三個配置
程序競爭、寫入中斷回滾、已平倉回報復原、通知失敗重送、標記價與成交價分離、
觸發持久化、歷史棒模糊時序、成本 R、觀察階段分離與滑價不重複扣除。

以正式三個 SQLite 的 backup 臨時副本執行 offline，Top 50／候選診斷與研究
報告正常產生；新版合格觀察為 0、自動升級不允許。測試未對正式資料庫寫入。

2026-09-07 已重啟既有 launchd 排程，確認 `position-protection-15s` 工作存在。
21:31 台北時間，既有 PORTALUSDT 持倉的已收盤分鐘補查完成，保護狀態 healthy、
無錯誤；當次未觸發平倉。此為啟用檢查紀錄，後續狀態以心跳檔為準。

```bash
.venv/bin/python -m unittest discover -s tests -q
```

## API 依據

Binance 的 USDⓈ-M 深度回傳包含 T（交易時間）、E（輸出時間）及買賣盤價量；
本版使用這些欄位驗證快照，不自行维护增量委託簿。
[官方 Order Book 文件](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Order-Book)

標記價來自 premiumIndex 的 markPrice／time；間隔補查使用 markPriceKlines 的
1m OHLC，不把標記價當成可成交的 bid。
[官方 Mark Price 文件](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Mark-Price)
