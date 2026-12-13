# 幣安現貨／永續合約標的母體

## V2.16.0 整合版

[測試網執行服務](docs/TOP50_EXECUTION.md)預設停用。這次修正測試網新保護單第一次查詢回傳 `-2013` 時的處理方式。程式只會重查原訂單，無法確認保護時仍會暫停新倉。平倉時逐一確認保護單已結束，狀態不明時保留待對帳紀錄。

[離線驗證方法](docs/REPLAY_CHECKS_V216.md)說明如何使用自己的研究資料，檢查報價時間、因子穩定性和配對出場結果。

新掃描採用 V2.16.0，沿用 4H 不展延、做多、1R 與最長持倉 24 小時的規則。既有計畫與研究按原始版本處理。紙上與測試網執行器僅接受通過完整檢查的 V2.12.0 或 V2.16.0 訊號。此分支不包含主網交易執行器。研究報告不會下單，也不會解除 `data/execution/halt.json` 的開倉限制。

2026-12-13 **V2.16.0** 新增 [八項選幣因子驗證與 CVD 歷史比較](docs/FACTORS_V216.md)。
研究更新後自動輸出 `data/net_factor_report.json`，比較原 Top 50 扣費後的排名表現。
原始選幣權重與 1R 通知維持不變。

2026-12-13 **V2.15.0** 在 4H 研究工作後自動執行 [出場與成本壓力測試](docs/STRESS_V215.md)。
可在 `data/exit_stress_report.json` 檢查成本加倍、七個目標與移除單月或單一幣種的結果。
原有通知、停損和風險上限維持不變。

2026-12-13 更新 **V2.14.0**。新增同一批進場的 1R、1.5R、2R、半倉移動停利對照及成本分組。
V2.13 修正 Telegram 去重、同時進場排序、出場棒波動範圍與 Docker 建置。正式通知仍採用
原 4H 到期、不展延及 1R。新研究工具僅讀取已保存的行情和觀察，不連接交易帳戶。

- [版本差異、比較結果與重現步驟](docs/EXIT_COMPARISON_V214.md)
- [TradingView 歷史進場逐筆結果](docs/tv32_exit_comparison.csv)
- 本機 READY 研究可執行 `python scripts/compare_exits.py --directory data`。結果寫入
  `output/matched_exit_comparison.json`，每種版本與設定分別比較。

### V2.13.0 策略診斷

每次 4H 發布及 15 分鐘觀測後，前瞻研究程序會更新雙口徑 OI、逐幣篩選原因，以及建議倉位的限制與風險預算使用率。診斷格式版本獨立於每輪保存的策略版本。可用 `python3 top50_strategy_diagnostics.py --directory data` 從本機封存和已核對的監控紀錄重建。本輪診斷（`data/top50_strategy_diagnostics.md`） · 完整逐幣資料（`data/top50_strategy_diagnostics.json`）

如要查過去某輪，加上 `--execution-id <發布批次>`，該輪 4H 診斷會另存於 `data/top50_diagnostics_replays/<發布批次>/`。舊輪的 15 分鐘報價和 READY 計畫可依計畫識別碼查詢歷史監控紀錄。

### Top50 多空方向觀察

每輪 4H 收盤後，排名和精選 JSON 的 `metadata.direction_report` 會列出 50 檔的偏多、偏空或中性判斷。判斷使用已收盤 USDT 永續合約的 4H／24H 報酬、相對 BTC 現貨的 24H 表現，以及同一時點的未平倉**合約數**變化。現貨趨勢、價差、深度、資金費率、基差及 ADL 也參與篩選。資料不足時可在每檔的 `reasons` 查明原因。原排名中的 `oi_change_*_pct` 則以 USDT 名目衡量。

偏多觀察使用該根 4H 合約高點，偏空使用低點。發布後先等完整 15 分鐘 K 線收盤穿越，再等另一根回測觸發價且守住方向。觸及 4H 區間另一端會使計畫失效，期限為原訊號收盤起四小時。`crash` 期間仍可列出偏多觀察，市場狀態會阻擋多方確認。這套研究判斷只產生觀察報告；測試網開倉仍由原有 READY 流程決定。

4H 報告列出符合觀察條件的參考點位。預案以突破或跌破價假設進場，使用該根 4H 區間另一端作為停損。15 分鐘回測確認後，以該根收盤價取代預估進場價，多方停損取該根最低價、空方取最高價，並按價差計算 1R、2R 停利。這些價格未計成交滑價、手續費與資金費。後續完整 K 線觸及停損或第一個目標，報告便撤下該組進場參考。同根同時碰觸兩端會註明先後未知。

既有 15 分鐘研究排程更新 `data/top50_direction_monitor.md` 和 `data/top50_direction_monitor.json`。報告會用執行器近期回報的槓桿來比對停損距離。例如 20 倍時，策略的停損距離上限是進場價的 2.5%。要在本機手動更新，可執行 `python3 top50_direction_monitor.py --directory data`。

前瞻研究追蹤表（`data/top50_forward_studies.md`）列出弱勢 25 檔空方候選、三組單倉多單模擬，以及強弱兩榜的 1R 和 2R 配對出場。每次正式 4H 發布和 15 分鐘觀測後都會啟動獨立研究程序，正式 READY 發布時另保存當刻委託簿。手動更新可執行 `python3 top50_forward_studies.py --directory data`。

2026-10-27 新增獨立的 **Top50 紙上／測試網執行服務**：驗證同輪 READY、SQLite 訊號去重、
紙上帳本、Binance USD-M Demo 下單、交易所停損／1R 目標、24h 出場與成交費用對帳。
設定預設停用，只有 `paper` / `testnet` 兩種模式；沒有實盤端點。
啟動、風控、憑證接入與驗證方式見 [Top50 執行服務](docs/TOP50_EXECUTION.md)。

2026-10-26 策略更新為 **V2.12.0：不展延＋1R**。新計畫在原 4H 期限到期，
READY 通知依成交估價與原停損顯示 1R，研究以原停損／1R／24h 先到者退出。
保留 timing-v3 進場與即時風控；新 pending 風險預算最高 50 USDT。
舊計畫按自身版本完成，舊 2R 與新 1R 研究分開計帳。Telegram 是訊號通知，
策略本身不提交訂單；新執行服務可另外接入測試網。詳見 [V2.12 說明](docs/ENTRY_TIMING_V212.md)。

2026-10-26 高優先度計算核心新增 **Rust 0.1.0**：進場確認、生命週期、承接資格、
成交／部位與保證金計算使用本機 native 模組；V2.12 政策層沿用此核心。首次執行前請使用
`.venv/bin/python scripts/build_rust_core.py` 建置；舊計畫沿用 Python，新計畫記錄實作版本。
建置、相容邊界、回退與驗證限制見 [Rust 核心說明](docs/RUST_CORE.md)。

先前的 **V2.11**：型態確認在守住原價位且資料新鮮時最多保留 60 分鐘；
已形成局部高點的回踩計畫可經下一輪風控承接一次，總期限不超過原訊號後 8 小時。
另記錄流動性合格母體的排名對照，正式排名暫不切換。舊計畫沿用原版本，
新版研究結果分開計帳；規則、限制與驗證見 [V2.11 說明](docs/ENTRY_TIMING_V211.md)。

追加 **1H 蓄勢＋5m 啟動預警**：從完整流動性合格幣池找早期觀察，不限 Top 50，
並在篩選報告獨立顯示「1H 蓄勢／5m 啟動預警／資料待更新」。
原 4H 排名與 15m 進場規則保留；早期預警不建立進場計畫。
目前規劃、條件、清單及驗證事項見 [早期預警 V1](docs/EARLY_WARNING_V1.md)。
2026-09-12 已補上 **1H 蓄勢提前通知、距箱頂／延伸提示、突破後回踩研究提醒**，
並在早期通知顯示正式 4H＋15m 的缺口；單幣提醒使用全清單計數。
已加入 [OBV、連續買盤及成本後空間診斷](docs/EARLY_EVIDENCE_V1.md)，隨清單與既有通知更新；
OI 背景仍列入後續研究。初步分組回放未證實勝率提高，不改正式開倉門檻。

研究層新增含未實現損益的 mark NAV、完整日報酬夏普值、校準信賴區間與
證據缺口、三策略成熟標籤公平補齊。只做假設研究、不建立交易持倉；詳見
[研究 NAV 與成熟度追蹤](docs/RESEARCH_NAV_V1.md)。

V2.10 修正候選模式分流，依已確認局部高點鎖定回測進場區；原停損及執行風控保留。
既有計畫按原版本結束，SMA3 僅列入離線研究。見[進場時機 V2.10](docs/ENTRY_TIMING_V210.md)。

V2.9 新增排名跨期觀察、EMA20／ATR 乖離、歷史壓力與淨 RR，並區分回踩回測及
收斂放量突破。三種進場方式另以共同 Top50 機會池做前向研究；詳見
[進場時機 V2.9](docs/ENTRY_TIMING_V29.md)。

排程已加入鎖衝突重試、喚醒後補跑及 Telegram 失敗／恢復通知。
行為與紀錄位置見 [排程恢復說明](SCHEDULER_RECOVERY.md)。

V2.8 保留確認後取價、實際數量深度估算、未交易原因與成本研究。系統只產生
進場觀察與研究資料，不建立模擬持倉，也不執行自動平倉或持倉保護。

V2.7 蓄勢清單已要求波動與量能實際收縮，區分盤整蓄勢／強勢回踩；Telegram
使用同輪有效監控計畫的區間與停損。15m 突破量能與收盤位置只記錄作研究，
不作進場門檻。規則與版本影響見 [蓄勢清單 V2.7](docs/WATCHLIST_V27.md)。

V2.6 已加入潛伏訊號共用生命週期、MFE／MAE／R 研究歸因、獨立影子回測、
Entry Quality 校準與研究政策升級。規則、資料精度、樣本門檻及排程見
[RESEARCH_V26.md](RESEARCH_V26.md)。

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

系統另外從現貨 4H K 線的 `volume` 與 `taker buy base asset volume`
計算 24H Net CVD、Taker Ratio 與橫截面 Robust Z-score。這些欄位目前只寫入
研究快照，**不會加入或改變正式 `strength_score`**。累積前瞻結果後，可執行：

```bash
python3 evaluate_shadow_cvd.py
```

輸出的 `data/shadow_cvd_ic_report.json` 會比較舊成交量分數與 Shadow CVD 對
4H／24H 前瞻毛報酬的逐輪 Spearman IC。另看 `data/net_factor_report.json`
取得 4H、24H、3D、7D 淨報酬與 15% 量價因子替換比較。

主要分數仍將 Robust Z-score 限制在 `[-4, 4]`，避免極端值支配整體排名；若多個標的同分，系統會以相同權重的未截斷 Robust Z-score 作為細排分數 `strength_tiebreak_score`。因此頂端同為 `4.0` 時，不再以幣種代碼的字母順序決定先後。

`data/binance_strength_ranking.csv` 包含完整排名與絕對條件，包括 `alpha_raw > 0`、趨勢為正及收盤價高於 EMA20。衍生品風險欄位仍然只是獨立的背景資料，不會納入強勢分數。系統也會同步產生可直接匯入 TradingView 的前 10、前 20、前 50 名清單，以及通過多單門檻的候選清單。

## 從 Top 50 找蓄勢與強勢回踩標的

`pre_breakout.py` 會在最終合約風險資料完成後，從 Top 50 獨立篩選最多五檔蓄勢標的。它不會改變正式 `strength_score`，也不會把 `WATCH` 當成可下單訊號。分數由波動收縮（VCP）、量能枯竭、均線糾結、相對 BTC 強度及距離前高的接近程度組成；所有視窗只使用最新已收盤 4H K 棒。只有通過 15m 收盤突破／回踩確認後，才可能進入 `execution_ready`。

波動與量能比都須介於 0 和 1 之間。均線收斂分數至少 0.5 分類為「盤整蓄勢」；
其餘須符合既有 `healthy_pullback` 才分類為「強勢回踩」。高分不能抵銷收縮或
型態條件不成立。通知會列出優點、弱點與目前有效的監控方式；同幣已有強勢
計畫時，以既有計畫為準，不把蓄勢研究的回踩區間當成監控區間。

輸出檔案如下：

- `data/binance_pre_breakout_watchlist.json` — 含分數、狀態、觸發價、回踩區間及停損
- `data/binance_pre_breakout_watchlist.csv` — 研究與試算表格式
- `data/tradingview_pre_breakout_top5.txt` — 可匯入 TradingView 的潛伏觀察清單

狀態 `WATCH` 代表等待突破，`TRIGGERED_4H` 代表 4H 已越過前高但仍須 15m 確認。系統不會為了湊足五檔而放寬門檻，候選可以少於五檔或為零。

BTC 市場狀態採用三種模式，而不是只使用單一 EMA 開關：

- `risk_on` — 允許新增多單候選，風險乘數為 `1.0`
- `caution` — 仍顯示候選標的，但部位風險乘以 `0.5`
- `crash` — 停止新增多單，風險乘數為 `0.0`

市場狀態也會檢查全市場廣度。若狀態從 `crash` 直接恢復，系統會先經過一次 `caution`，之後才可回到 `risk_on`。

每次 4H 流程會先從前 50 名找出初步的優質多單型態，再於 OI、Basis、實際資金費率及目標名目委託簿補充完成後，執行第二階段最終篩選；這個步驟不會改變原本的強勢分數。候選標的必須同時符合日線與 4 小時上升趨勢，並排除正資金費率高於 0.1%、疑似軋空、價差過寬、正溢價極端、ADL 高風險、合約資料不完整及 `blocked` 狀態。流動性門檻為現貨 24 小時 USDT 成交額至少 100 萬，以及合約 24 小時 USDT 成交額至少 500 萬。

OI 會和同一批 4H 合約價格時間戳對齊後分為 A／B／C／D 四象限：A 為價格與
OI 同升（`1.0`）、B 為價格升但 OI 降（`0.5` 並將停損距離乘 `0.75`）、
C 為價格跌而 OI 升（`0.0` 阻擋）、D 為價格與 OI 同跌（只有健康 EMA20
縮量回踩可用 `0.5`，否則阻擋）。4H 與 24H 取較保守結果，最終合約乘數為
`min(原合約風險乘數, oi_multiplier)`。

第二階段會先排列 `normal`，再排列可縮小部位的 `caution`；同一狀態內才按照放量突破、健康回踩、趨勢延續及現貨強勢排名決定最多五檔。合約風險只負責過濾與調整風險乘數，不會加入 `strength_score`。輸出檔案如下：

- `data/binance_quality_long_picks.csv`
- `data/binance_quality_long_picks.json`
- `data/tradingview_quality_long_picks.txt`

4H 訊號不會直接等同於成交。若價格尚未回到 ATR 進場區間，或尚未出現已收盤的
15 分鐘確認 K 棒，系統會把候選寫入 `data/pending_execution.json`，狀態為
`PENDING`。排程器每 15 分鐘執行 `pending_execution.py`，只有同時滿足價格區間、
15 分鐘型態、最新五檔深度與滑價門檻，才會變成 `READY`，並寫入
`data/execution_ready.json`。這個狀態本身只供進場篩選與研究；執行服務另從驗證後的
`data/trade_signals.json` 讀取尚未過期的 READY，通過測試網風控才可建立持倉。

## 4H＋15m 進場篩選清單

保留原 4 小時強勢排名與候選條件，清單追加 15 分鐘監控的三種狀態：
**符合進場條件／等待觸發／暫不進場**，每檔附判斷原因、監控及確認時間。
Telegram 報告會附上此清單；`data/pending_execution.json` 的 `entry_screening`
由 4H 流程建立，15m 監控更新；不會產生成交或持倉配置。
此欄位是附時間的快照；顯示時重新核對來源、期限和報價時效，不能直接當作下單指令。

沿用已收盤 15m 型態、區間、停損、深度與風險檢查。整段回踩局部高點、實際目標
剩餘空間，以及純 4H 對照 4H＋15m 的扣成本績效比較，已記入待驗證清單。
完整條件與待驗證項目見 [4H＋15m 篩選清單](docs/ENTRY_SCREENING.md)。

篩選清單另附 [1H＋5m 早期預警](docs/EARLY_WARNING_V1.md) 區，與上述進場狀態
分開計數；最新本機清單為 `data/early_warning_checklist.md`。

## 保存合約資料與後續績效

### V2 訊號生命週期（第一階段）

新 4H 待確認候選附帶 `lifecycle`（schema_version=2），固定保存 reference、
ATR、突破位、區間、失效價與期限。`signal_lifecycle.py` 集中處理
WATCH/ACTIVE/EXPIRED/INVALIDATED/CLOSED 與 WAIT/READY/ENTERED/MISSED。
價格超出 reference 1.5 ATR 時記為 EXTENDED 並等待；回到區間仍須確認與
執行檢查。V2.5 按原計畫對應 BREAKOUT／PULLBACK，RECLAIM 尚未啟用。

15m 監控寫入 `data/signal_lifecycle.sqlite3`，保存最新快照與拒絕 UPDATE/DELETE
的事件表。碰到區間只記錄觀察，不產生成交或持倉事件。舊 JSON 缺少 lifecycle 時保留相容行為。
潛伏清單已接入共用生命週期，同幣計畫去重。Entry Quality 勝率與淨 R 需通過
樣本門檻才顯示；完整規則以 V2.6 文件為準。

正式執行流程會針對目前前 50 名標的進行第二階段 USDⓈ-M 資料補充，包括官方提供的 4 小時 OI 與基差歷史、實際資金費率事件，以及 100 檔委託簿快照。輸出檔案如下：

- `data/binance_derivatives_top50.csv` — 精簡的目前指標
- `data/binance_derivatives_top50.json` — 僅包含目前合約風險快照，不重複嵌入時間序列
- `data/binance_research.sqlite3` — 僅附加寫入且可重複安全執行的研究資料庫
- `data/research_update_status.json` — 最近一次資料庫與績效更新狀態

第一次執行時，每個標的最多會回補 180 筆 4 小時 OI 與基差資料。原始時間序列會在暫存區交給研究資料庫後移除，不會再重複保存在 Top 50 JSON。後續執行會使用主鍵，只保留新增的觀察值。資料庫保存每次完整排名，委託簿與合約風險快照涵蓋原前 50 名。排程中有開場報價與模擬成交估價的前 50 名標的，會在 4 小時、24 小時、3 天及 7 天各自到期後依序補上績效標籤。

所有 JSON 的價格、報酬率、分數、比率與部位欄位都使用真正的 JSON 數字，缺值使用 `null`，不再以數字字串或空字串表示。CSV 與 Telegram 顯示時才會套用小數位格式。

每次執行都具有唯一 `execution_id`，並在中繼資料保存：

- `data_schema_version` — 資料結構版本
- `strategy_version` — 策略邏輯版本
- `code_version` — 目前管線程式碼指紋
- `strategy_config_hash` — 選幣參數的固定雜湊

因此同一根 4 小時 K 棒重新計算時，也能保留不同版本的研究結果，不會因訊號時間相同而被忽略。

Basis、OI 與資金費率端點都會驗證 JSON 回應型別；若幣安暫時回傳錯誤物件或非物件資料列，程式會自動重試。Basis 合約價格使用官方目前的 `futuresPrice` 欄位，並保留舊 `contractPrice` 欄位作為歷史資料相容備援。第二階段完整率預設至少須達 90%，且每個最終精選標的都必須具有完整資料，否則流程會停止發布與傳送。

績效計算已廢除理想化 Next Bar Open。每次 4H 流程的第一個動作會平行保存開盤時
Spot/Futures `bookTicker`；多單進場以 Futures Ask1 為基準，依最終分配的
委託名目掃描前五檔賣盤，計算額外深度衝擊。五檔無法完全成交時，前 35 名使用
0.05% 保守滑價，Top 50 尾端使用 0.15%。後續價格路徑使用已收盤 5 分鐘
USDⓈ-M K 線，並扣除實際 funding 事件與設定的來回吃單手續費。可使用以下方式
調整完整流程參數：

```bash
python3 run_daily_pipeline.py \
  --target-notional-usdt 10000 \
  --risk-budget-usdt 100 \
  --portfolio-notional-cap-usdt 10000 \
  --btc-beta-notional-cap-usdt 10000 \
  --single-symbol-weight-cap 0.30 \
  --correlation-cluster-weight-cap 0.50 \
  --min-derivative-coverage 0.90 \
  --round-trip-fee-bps 10 \
  --default-round-trip-slippage-bps 15 \
  --assumed-leverage 1 \
  --minimum-liquidation-buffer-pct 0.5
```

每個最終精選標的都會產生 ATR14 參考進場區間、初始停損、EMA50 趨勢失效點、建議名目部位及依 `stepSize` 修正的數量。參考部位計算方式如下：

```text
建議名目 = min(
  容許損失 ÷ 停損距離百分比,
  目標名目上限 × 市場狀態乘數 × 擁擠乘數
)

最終部位 = 再取以下剩餘額度的最小值：
  單幣上限、組合總名目上限、4H 高相關群組上限、BTC beta 名目上限
```

預設每筆容許損失為 100 USDT、單筆目標名目上限為 10,000 USDT、全組合總名目上限為 10,000 USDT、單幣最多占組合 30%、同一高相關群組最多占 50%，且 `sum(abs(beta) × 名目部位)` 不得超過 10,000 USDT。相關群組以強勢前 50 名最近 42 根已收盤 4H 報酬計算，群組內任兩檔相關係數都必須至少為 0.80。這些只是可調整的研究假設，不代表帳戶應使用相同金額。槓桿與清算價不會被系統自行假設；真實下單前仍必須確認清算價遠於策略停損。

若研究設定使用 20 倍逐倉，請傳入 `--assumed-leverage 20`。系統會用保守的
維持保證金近似值估算清算價，要求清算價低於初始停損至少設定的緩衝（預設
0.5%）；不符合時直接拒絕該候選。這不是交易所最終清算價，真實下單前仍必須
用帳戶實際 `leverageBracket`、持倉模式與保證金餘額重新確認。

若由 `scheduler.py` 自動執行，可在本機環境或 `.env` 設定
`ASSUMED_LEVERAGE=20`；未設定時維持 `1` 倍研究假設。

`crowding_multiplier` 仍然獨立於強勢分數之外。研究成熟度只計入相同策略版本、相同參數雜湊的 `scheduled` 正式排程，並以「訊號 K 棒時間＋標的」去重；手動測試與同一根 K 棒重跑仍留在資料庫供稽核，但不會灌大樣本數。4H、24H、3D、7D 每個週期都至少累積 100 筆去重結果後，才會標記為可開始校準；達到門檻仍不代表策略有效，之後仍需 walk-forward 驗證。

目前不建立模擬持倉，也不執行減倉、停損、移動停損或平倉狀態機；相關條件只會
作為候選研究與進場篩選資料。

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

Telegram 會收到前 50 名清單、最多五個標的的「今日最終可執行多單精選」、爆發前潛伏觀察訊息，並附上同一次 4H 執行產生的 `tradingview_strength_top50.txt` 與非空的 `tradingview_pre_breakout_top5.txt`。前 50 名會同時顯示主要分數與細排分數。若通過條件的標的少於三個，報告只會列出真正合格的標的，不會為湊足數量而放寬風險規則。每個標的會顯示 OI 24 小時變化、實際 24 小時資金費率、Basis、目標名目進出場滑價、擁擠狀態、ATR 進場區間、初始停損、趨勢失效點、相關群組、組合縮放、估計停損損失、建議名目與下單數量；潛伏標的另外顯示突破觸發、回踩區間與失效價。研究樣本尚未達標時，訊息也會明確提示不得提前調整策略門檻。

發送程式會將訊息切分至 Telegram 的 4,096 字元限制以下，且絕不會在日誌中記錄 Bot Token。每個成功送出的訊息分段與附件，都會依訊號 K 棒執行編號留下 SHA-256 紀錄。若後續某一分段或附件傳送失敗，重新執行時只會補送遺漏或內容已改變的項目，不會重複發送整份報告。

## 執行完整每日流程

排程或手動正式執行時，請使用整合流程：

```bash
python3 run_daily_pipeline.py
```

程式會取得單一程序鎖定，在暫存目錄中建立全部檔案，要求排名資料覆蓋率至少達 98%、第二階段合約資料完整率至少達 90%，並驗證訊號時間、執行編號、資料版本與 JSON 數值型別一致，最終精選也不得包含 `blocked`／不完整資料。確認全部通過後，會先建立不可覆寫的歷史封存，再以暫存、校驗、原子發布更新目前最新版檔案，最後發送 Telegram。若報告已過期，程式會拒絕發送。

目前最新版檔案完成校驗後才會更新 `data/data_commit.json`。若發布中途失敗，會回復上一個完整版本。Telegram 是獨立的可重試邊界：資料已提交但 Telegram 失敗時，狀態會標記為 `degraded`，不會把已驗證的新資料誤標成不存在。

每次成功執行的完整輸出會保存在：

```text
data/history/YYYY/MM/DD/訊號K棒時間/execution_id/
```

每個歷史目錄都包含 `manifest.json`、檔案大小及 SHA-256 校驗值，建立完成後會改為唯讀。`data/` 根目錄仍保留目前最新版，確保 Telegram 與 TradingView 原有流程不需更改。

4H 排程使用台北時間每日 6 個時段（08:00 為其中一個起始時段）：

```bash
python3 run_daily_pipeline.py --expected-local-time 08:00:05
```

正式排程時段為 `00:00:05`、`04:00:05`、`08:00:05`、`12:00:05`、`16:00:05`、`20:00:05`（Asia/Taipei）。若實際開始時間比對應時段晚超過五分鐘，狀態檔及 Telegram 報告會顯示排程延遲警告。這只負責偵測延遲；若 Mac 闔蓋、關機或未保持可執行狀態，本機排程仍無法運作。

如需用容器固定環境，可使用 Docker；若 Docker 跑在這台 Mac 上，Mac 關機或
休眠時排程仍不會執行。真正不依賴 Mac，必須把同一容器部署到 24 小時運行的
雲端主機、NAS 或伺服器：

```bash
cp .env.example .env
docker compose build
docker compose up -d
```

容器時區固定為 `Asia/Taipei`，APScheduler 會每四小時於上述 6 個時段觸發且禁止重疊執行，並在每 15 分鐘執行一次待確認候選監控。設定 `HEALTHCHECK_PING_URL` 後，主流程會送出 start、success、fail Ping；
外部服務應對每個時段設定成功 Ping 預期時間約 1 分鐘後，Grace Time 設為 5 分鐘，
並把 Telegram 設為通知渠道。完整架構與
部署檢查請見 `ARCHITECTURE.md`、`DEPLOYMENT_CHECKLIST.md`。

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
# 2.3.0 進場安全更新

最終多單必須同時通過進場區間、已收盤 15 分鐘較高低點且收盤突破前棒高點、20 bps 進場滑價上限，以及深度新鮮度檢查。報價與 VWAP 使用同一深度快照；深度超過 60 秒或缺少確認時保持等待。V2.5 已部署 Mac 常駐 15 分鐘重評，4H 掃描只建立計畫。部署、資料欄位與尚未完成的 P2 研究項目詳見 [STATEFUL_ENGINE_V25.md](STATEFUL_ENGINE_V25.md)。

有效損失預算為研究用估計值，依市場及合約乘數、進場價格、停損與成本假設計算；
不會建立持倉，也不代表實際成交或最大損失保證。

Healthcheck 狀態區分 disabled、not_configured、success、failed。策略版本升為 2.3.0，以隔離舊成交模型研究結果。未通過最終檢查的候選仍保留於完整 JSON，可能造成最終名單少於五檔。
