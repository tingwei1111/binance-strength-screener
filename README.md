# 幣安現貨／永續合約標的母體

本專案會建立一份時間點一致的標的清單，僅納入同時符合下列條件的交易對：

- 幣安現貨市場中，以 USDT 計價且可交易的交易對；以及
- 幣安 USDⓈ-M 市場中，以 USDT 作為保證金且可交易的永續合約。

系統會將機械式交易資格與衍生品風險觀察分開處理。資金費率、標記價格／指數價格溢價、買賣價差與 ADL 風險只會作為後續過濾或部位配置使用的快照欄位，不會混入幣種強勢分數。

## 建立標的清單

```bash
python3 build_binance_universe.py
```

預設要求至少具有 90 天歷史資料，可使用以下參數調整：

```bash
python3 build_binance_universe.py --min-history-days 120
```

輸出檔案：

- `data/binance_universe.csv` — 適合分析使用的 UTF-8 CSV，含 Excel 相容的 BOM
- `data/binance_universe.json` — 中繼資料、完整篩選條件、API 端點來源及資料列
- `data/binance_watchlist.txt` — 通過設定歷史天數門檻的標的
- `data/tradingview_binance_spot.txt` — 可匯入 TradingView 的幣安現貨觀察清單
- `data/tradingview_binance_perpetual.txt` — 可匯入 TradingView 的幣安永續合約觀察清單

## 匯入 TradingView

開啟 TradingView 的觀察清單選單，選擇「匯入清單」，再選取其中一個 `tradingview_*.txt` 檔案。檔案採用 TradingView 要求的逗號分隔格式，並包含明確的交易所前綴。永續合約標的會加上 `.P` 後綴，避免被解析成代碼相同的現貨交易對。

## 依現貨市場強度排名

重新建立標的母體後，使用已收盤的現貨 4 小時 K 棒，對所有符合資格的標的進行排名：

```bash
python3 rank_binance_strength.py
```

系統會先分別計算三個組成因子的橫截面 Robust Z-score，再依下列權重合成強勢分數：

- 50%：1、3、7、30 日的 BTC Beta 殘差動能
- 35%：EMA20／EMA50 結構與 20 根 K 棒趨勢擬合所衡量的趨勢品質
- 15%：具有方向性的現貨成交量確認

`data/binance_strength_ranking.csv` 包含完整排名與絕對條件，包括 `alpha_raw > 0`、趨勢為正及收盤價高於 EMA20。衍生品風險欄位仍然只是獨立的背景資料，不會納入強勢分數。系統也會同步產生可直接匯入 TradingView 的前 10、前 20、前 50 名清單，以及通過多單門檻的候選清單。

BTC 市場狀態採用三種模式，而不是只使用單一 EMA 開關：

- `risk_on` — 允許新增多單候選，風險乘數為 `1.0`
- `caution` — 仍顯示候選標的，但部位風險乘以 `0.5`
- `crash` — 停止新增多單，風險乘數為 `0.0`

市場狀態也會檢查全市場廣度。若狀態從 `crash` 直接恢復，系統會先經過一次 `caution`，之後才可回到 `risk_on`。

每日流程會先從前 50 名找出初步的優質多單型態，再於 OI、Basis、實際資金費率及目標名目委託簿補充完成後，執行第二階段最終篩選；這個步驟不會改變原本的強勢分數。候選標的必須同時符合日線與 4 小時上升趨勢，並排除正資金費率高於 0.1%、疑似軋空、價差過寬、正溢價極端、ADL 高風險、合約資料不完整及 `blocked` 狀態。流動性門檻為現貨 24 小時 USDT 成交額至少 100 萬，以及合約 24 小時 USDT 成交額至少 500 萬。

第二階段會先排列 `normal`，再排列可縮小部位的 `caution`；同一狀態內才按照放量突破、健康回踩、趨勢延續及現貨強勢排名決定最多五檔。合約風險只負責過濾與調整風險乘數，不會加入 `strength_score`。輸出檔案如下：

- `data/binance_quality_long_picks.csv`
- `data/binance_quality_long_picks.json`
- `data/tradingview_quality_long_picks.txt`

## 保存合約資料與後續績效

正式執行流程會針對目前前 50 名標的進行第二階段 USDⓈ-M 資料補充，包括官方提供的 4 小時 OI 與基差歷史、實際資金費率事件，以及 100 檔委託簿快照。輸出檔案如下：

- `data/binance_derivatives_top50.csv` — 精簡的目前指標
- `data/binance_derivatives_top50.json` — 僅包含目前合約風險快照，不重複嵌入時間序列
- `data/binance_research.sqlite3` — 僅附加寫入且可重複安全執行的研究資料庫
- `data/research_update_status.json` — 最近一次資料庫與績效更新狀態

第一次執行時，每個標的最多會回補 180 筆 4 小時 OI 與基差資料。原始時間序列會在暫存區交給研究資料庫後移除，不會再重複保存在 Top 50 JSON。後續執行會使用主鍵，只保留新增的觀察值。資料庫會保存每次完整的 351 檔排名訊號，而委託簿與合約風險快照仍只保存前 50 名；只有 3 至 5 個優質多單標的，才會在 4 小時、24 小時、3 天及 7 天週期完整結束後加入後續績效標籤。

所有 JSON 的價格、報酬率、分數、比率與部位欄位都使用真正的 JSON 數字，缺值使用 `null`，不再以數字字串或空字串表示。CSV 與 Telegram 顯示時才會套用小數位格式。

每次執行都具有唯一 `execution_id`，並在中繼資料保存：

- `data_schema_version` — 資料結構版本
- `strategy_version` — 策略邏輯版本
- `code_version` — 目前管線程式碼指紋
- `strategy_config_hash` — 選幣參數的固定雜湊

因此同一根 4 小時 K 棒重新計算時，也能保留不同版本的研究結果，不會因訊號時間相同而被忽略。

Basis、OI 與資金費率端點都會驗證 JSON 回應型別；若幣安暫時回傳錯誤物件或非物件資料列，程式會自動重試。Basis 合約價格使用官方目前的 `futuresPrice` 欄位，並保留舊 `contractPrice` 欄位作為歷史資料相容備援。第二階段完整率預設至少須達 90%，且每個最終精選標的都必須具有完整資料，否則流程會停止發布與傳送。

績效計算的進場價為訊號後下一根 USDⓈ-M 永續合約 4 小時 K 棒的開盤價。淨報酬會扣除實際公布的資金費率事件、可設定的來回吃單手續費，以及依設定名目金額計算的委託簿滑價；若無法取得委託簿資料，則使用明確標示的備用滑價。預設值為來回手續費 10 個基點、備用來回滑價 10 個基點，以及目標名目金額 10,000 USDT。可使用以下方式調整完整流程參數：

```bash
python3 run_daily_pipeline.py \
  --target-notional-usdt 50000 \
  --risk-budget-usdt 100 \
  --min-derivative-coverage 0.90 \
  --round-trip-fee-bps 10 \
  --default-round-trip-slippage-bps 15
```

每個最終精選標的都會產生 ATR14 參考進場區間、初始停損、EMA50 趨勢失效點、建議名目部位及依 `stepSize` 修正的數量。參考部位計算方式如下：

```text
建議名目 = min(
  容許損失 ÷ 停損距離百分比,
  目標名目上限 × 市場狀態乘數 × 擁擠乘數
)
```

預設每筆容許損失為 100 USDT、目標名目上限為 10,000 USDT。這只是可調整的研究假設，不代表帳戶應使用相同金額。槓桿與清算價不會被系統自行假設；真實下單前仍必須確認清算價遠於策略停損。

`crowding_multiplier` 仍然獨立於強勢分數之外。研究狀態會要求 4H、24H、3D、7D 每個週期至少累積 100 筆結果，才會標記為可開始校準；達到門檻仍不代表策略有效，之後仍需 walk-forward 驗證。

## 將前 50 名發送到 Telegram

先透過 Telegram 的 `@BotFather` 建立機器人，再於本機完成設定。請勿將 Bot Token 貼到聊天內容中，也不要提交至 Git。

```bash
python3 setup_telegram.py
```

設定程式會驗證 Bot Token。當你向機器人傳送 `/start` 後，程式會自動找出對話、以 `600` 檔案權限儲存 `.telegram_config.json`，並發送一則測試訊息。此機密設定檔已由 `.gitignore` 排除。

不連線至 Telegram，僅預覽排名訊息：

```bash
python3 telegram_delivery.py --dry-run
```

發送目前的前 50 名清單：

```bash
python3 telegram_delivery.py
```

Telegram 會收到前 50 名清單，以及另一則包含最多五個標的的「今日最終可執行多單精選」訊息。若通過條件的標的少於三個，報告只會列出真正合格的標的，不會為湊足數量而放寬風險規則。每個標的會顯示 OI 24 小時變化、實際 24 小時資金費率、Basis、目標名目進出場滑價、擁擠狀態、ATR 進場區間、初始停損、趨勢失效點、參考風險預算、建議名目與下單數量。研究樣本尚未達標時，訊息也會明確提示不得提前調整策略門檻。

發送程式會將訊息切分至 Telegram 的 4,096 字元限制以下，且絕不會在日誌中記錄 Bot Token。每個成功送出的訊息分段，都會依訊號 K 棒執行編號留下紀錄。若後續某一分段傳送失敗，重新執行時只會補送遺漏或內容已改變的分段，不會重複發送整份報告。

## 執行完整每日流程

排程或手動正式執行時，請使用整合流程：

```bash
python3 run_daily_pipeline.py
```

程式會取得單一程序鎖定，在暫存目錄中建立全部檔案，要求排名資料覆蓋率至少達 98%、第二階段合約資料完整率至少達 90%，並驗證訊號時間、執行編號、資料版本與 JSON 數值型別一致，最終精選也不得包含 `blocked`／不完整資料。確認全部通過後，會先建立不可覆寫的歷史封存，再更新目前最新版檔案，最後發送 Telegram。若報告已過期，程式會拒絕發送。

每次成功執行的完整輸出會保存在：

```text
data/history/YYYY/MM/DD/訊號K棒時間/execution_id/
```

每個歷史目錄都包含 `manifest.json`、檔案大小及 SHA-256 校驗值，建立完成後會改為唯讀。`data/` 根目錄仍保留目前最新版，確保 Telegram 與 TradingView 原有流程不需更改。

每日 08:05 排程應使用：

```bash
python3 run_daily_pipeline.py --expected-local-time 08:05
```

若實際開始時間比 08:05 晚超過五分鐘，狀態檔及 Telegram 報告會顯示排程延遲警告。這只負責偵測延遲；若 Mac 闔蓋、關機或未保持可執行狀態，本機排程仍無法運作。

若要預覽完整流程，但不發布檔案也不發送訊息，可執行：

```bash
python3 run_daily_pipeline.py --dry-run
```

執行本機迴歸測試：

```bash
python3 -m unittest discover -s tests -v
```

## 重要解讀說明

- `spot_first_daily_kline_utc` 是使用 `startTime=0` 所取得的最早日線 K 棒時間。由於幣安現貨 `exchangeInfo` 不提供官方上市時間，因此此欄位刻意標示為替代估計值。
- `futures_onboard_utc` 是幣安提供的合約 `onboardDate`。
- `joint_history_days` 從上述兩個日期中較晚者開始計算。
- `tickSize` 與 `stepSize` 取自交易所過濾條件。建立程式絕不會以 `pricePrecision` 或 `quantityPrecision` 代替。
- `exchange_default_8h` 表示該標的未出現在資金費率週期調整回應中；系統會明確記錄標準週期，而不是默認所有標的都採用相同週期。
- 這是一份特定時間點的標的母體。每次研究或交易執行前都應重新建立；若需要避免存活者偏差的歷史回測，請保存每次的母體快照。
