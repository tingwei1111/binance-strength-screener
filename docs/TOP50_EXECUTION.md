# Top50 紙上／Binance Futures 測試網執行服務

此服務把既有 V2.12.0 的 Top50 → 4H 計畫 → 15m 確認接到持久帳本及 Binance USD-M Demo。
只有 `paper` 與 `testnet`，交易 adapter 固定 `https://demo-fapi.binance.com`，沒有實盤切換。
程式安裝、程序運作、簽名連線、測試成交、真實 READY 成交是不同證據，請分別核對。

## 流程與唯一權威

1. 原 `scheduler.py` 保持 4H 篩選、15m `pending_execution.py` 監控。
2. 監控完成後 `execution_signals.py` 核對 pending、READY、commit 的同輪 ID 與雜湊，發布 `data/trade_signals.json`。
3. `execution_service.py` 每 5 秒讀檔。訊號最多 90 秒、確認最多 15 分鐘；過期不追單。
4. 服務重新抓測試網深度、檢查價區／價差／滑價／最小數量、帳戶模式與容量，再以 SQLite 原子 claim 去重。
5. 測試網用 LIMIT IOC 入場。只有確認終止的入場結果才能完成全套停損／目標；部分成交等待撤單時先保護已成交部位。
6. 交易所端 MARK_PRICE STOP_MARKET 與 TAKE_PROFIT_MARKET 使用 closePosition；24h 到期由服務 reduceOnly 平倉。
7. 查持倉、撤殘留保護單、按本策略 orderId 收集成交／費用／資金費，確認完整才標 CLOSED。

監控端負責讀檔、解釋、監督及通報。自然語言不直接觸發訂單；不要另外啟動第二套執行器，
也不要把 Bot 的口頭回覆當成成交。唯一成交證據是交易所 orderId、fills 與此 SQLite 帳本。

2026-10-28 起，候選新增 `execution_compatibility`，與服務共用 `execution_risk.py` 的停損距離及含費用倉位計算。
研究 READY 與執行相容性分開；`risk_only_pass` 不是下單授權，主網參考資料仍須通過 Demo 報價、帳戶與保護單檢查。
監控程式可讀取 `data/top50_execution_report.json`／`.md`，保留歷史拒絕、按訊號與原因去重，
分開報告研究 READY、入場意圖、交易所接受及正成交量。影子時機比較另存，不能送入交易 feed。


### 核對訊號阻擋、監控缺格與影子回撤

在 `data/top50_execution_report.md` 依訊號核對當次判斷、實測價差與風控門檻。價差單位為 bps（1 bps = 0.01%），停損距離單位為百分比。歷史紀錄若缺少當時數值，報告會標示未確認。以下指令會在暫存目錄離線產生同樣的 JSON 與 Markdown 報告。

```bash
.venv/bin/python scripts/report_top50_execution.py --output /tmp/top50_execution_report.json
```

15 分鐘監控以時段為分母。報告比對已發布的候選計畫窗、當格實際候選觀測與完整回呼。一個候選缺少可成交深度時，其他候選仍可能在同一格留下 READY 紀錄。查缺格時，先看表裡的實際觀測欄。

影子比較以兩條路線都能判定結果的計畫為共同分母，完整觀察且沒有進場的計畫計為 0R。每條路線各用 10,000 USDT 模擬起始資金，按原始研究數量、同時持倉、費用與資金費，在每根 5 分鐘 K 棒收盤時用標記價格計算投組回撤。百分比以各時點先前的淨值高峰為分母，盤中更深的回撤可能落在兩次取樣之間。

## 憑證

本機讀取 `BINANCE_TESTNET_API_KEY` / `BINANCE_TESTNET_API_SECRET` 環境變數，或顯式指定 owner-only 0600 JSON 檔。
不要在聊天、程式碼、plist、命令列參數或 Git 儲存明文金鑰。

```bash
.venv/bin/python execution_credentials.py setup
```

兩次隱藏輸入，預設儲存在 `~/.config/top50-execution/testnet-credentials.json`。

## 手動檢查與執行

```bash
# 僅公開連線與已配置時的簽名帳戶檢查，不送單
.venv/bin/python execution_service.py check --credentials ~/.config/top50-execution/testnet-credentials.json

# 明確配置 mode=testnet, enabled=true, submit_orders=true 後
.venv/bin/python execution_service.py smoke --config execution_config.local.json --credentials ~/.config/top50-execution/testnet-credentials.json

# 啟動唯一執行程序；paper 模式不需 --credentials
.venv/bin/python execution_service.py run --config execution_config.local.json --credentials ~/.config/top50-execution/testnet-credentials.json

# 讀取最近 heartbeat，不修改 daemon 報告
.venv/bin/python execution_service.py status
```

`smoke` 會建立標記 `test_only=true, source=smoke` 的 BTCUSDT 虛擬測試，名目上限 200 USDT，
確認交易所停損／目標後立即平倉並對帳。它只驗證接線，不是 Top50 READY 訊號或策略績效。
正常 `run` 永遠拒收 smoke 訊號；不會為湊成交而改動 READY 條件。

macOS 常駐安裝見 `scripts/manage_execution_service.py`。LaunchAgent 只保存命令與憑證檔路徑，
單一 writer lock 防止並行執行。程序 crash 可重啟，帳本不清空；Mac 睡眠期間本機 24h 平倉及對帳會延遲，
已確認的交易所停損／目標仍由交易所管理。重新喚醒只管理舊部位，不補單過期訊號。

## 帳本、故障與查核

- `data/execution/ledger.sqlite3`：不可覆寫的 signal、order intent，以及 append-only events。paper/testnet 按 mode 隔離。
- `data/execution/status.json`：heartbeat、模式、輸入有效性、風控、決策與去敏帳本快照。
- `data/execution/halt.json`：故障後擋新倉；刪除此檔不能解決未清的 UNKNOWN/HALTED 持倉。
- `data/execution/testnet_cooldown.json`：交易所 429/418 冷卻，不繞過封鎖。
- `ENTRY_UNKNOWN`：先用原 clientOrderId 查單，不補送；即使查不到也保留不確定性與容量。
- `CLOSE_UNKNOWN`：先查原平倉單與實際持倉；已歸零但 fills 延遲時只重試對帳，不再送平倉。
- 保護單無法確認會阻擋新單並嘗試 reduceOnly 平倉；仍有不確定性便保留，不能回報成功。
- paper 的缺棒／過期行情為 UNKNOWN；同根 K 棒雙觸為 AMBIGUOUS，不填 0 損益。紙上 funding 未模型化。

停新倉時將配置 `enabled=false` 並重啟；現有部位仍繼續管理。不要刪除帳本或在持倉時停掉全部管理程序。
只有完成查單、零持倉、沒有孤立 algo 與對帳後才能解除 halt；不得盲目重設去重 ID。

### 測試網新保護單查核

停損與停利各送一次。收到身分與保護條件吻合的受理回執，或交易介面標記送單結果不明時，才進入新單查核。受理回執不代表已完成保護，仍須以同一個 `clientAlgoId` 查回有效單，並核對幣別、方向、類別、平倉方式、觸發依據及觸發價。已記錄的交易所 `algoId` 必須一致。

只有新單查詢的 HTTP 400、`-2013` 且沒有 Retry-After 時，會分別等 120、250 毫秒再查。每張最多三次 GET，合計使用 1.5 秒確認預算。傳輸逾時設為剩餘秒數，逾期回應不採信。此預算不涵蓋送單、平倉與清理。帳本記錄 `PROTECTION_LOOKUP_RETRY`，狀態檔的 `new_protection_lookup` 可核對執行中的設定。已確認的舊單不適用新單寬限。

拒單、限流、回執錯誤或用完預算仍查不到會啟動原保護失敗流程，禁止開新倉並嘗試只減倉平倉。已歸零後若一張保護單未能確認結束，仍會檢查另一張。除已有明確終態或確認因會立即觸發而拒單外，查無訂單會留下 `PROTECTION_CLEANUP_PENDING` 與 `CLOSE_UNKNOWN`，由後續對帳收尾。完成對帳不會自動解除暫停。此調整只適用測試網。

## 離線驗證

```bash
.venv/bin/python -m unittest discover -s tests
```

離線 fake exchange 測試涵蓋重複訊號、重啟未知單、部分成交、撤單延遲、實際保護單欄位、保護失敗平倉、
24h 出場、成交延遲與費用、外部持倉、資料失效與零成交。測試通過不等於已通過交易所真實測試網。

官方 API 依據：[USD-M General Info](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info)，
[Trade API](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade)。
