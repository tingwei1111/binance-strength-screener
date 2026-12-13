# V2.16 選幣因子驗證

正式排名保留 50% BTC 殘差動能、35% 趨勢及 15% 現貨量價。新報告在每一輪原 Top 50 的相同幣種上，把量價權重換成現貨 CVD，檢查排名和後續淨報酬的關係。研究結果不調整正式分數、發送條件或風險預算。本版沿用 [V2.15 壓力測試](STRESS_V215.md) 及原本 1R 通知。

## 如何使用

4H 研究資料寫入後會自動更新 `data/net_factor_report.json`。也可以用下列指令在專案根目錄分析現有資料庫。輸入以唯讀方式開啟，不會連上交易所或建立缺少的資料庫。

```bash
python evaluate_shadow_cvd.py --database data/binance_research.sqlite3 \
  --output output/shadow_cvd_ic_report.json --net-output output/net_factor_report.json
```

- `net_factor_report.json` 使用已計算的 `signal_outcomes.net_return_pct`，含模擬進出滑價、雙邊費用及持有期間的資金費。限各版本、設定、行情狀態、成交模型、成本模型、費率及持有期間相同的組別。
- `shadow_cvd_ic_report.json` 保留舊介面，使用已含滑價但未扣手續費和資金費的報酬。歷史報表仍能重現。
- 系統將資料結構升級為第 5 版。正常寫入時增加四個允許空值的研究欄位。既有紀錄保持原狀，唯讀分析可直接讀取前一版資料庫。請用同一版本執行整輪掃描。策略升版後新舊實驗各自計算。

## 報告判讀

1. 先看 `coverage.complete_runs`。4h、24h、3d、7d 各自評估。首輪未成熟會顯示 `pending`，各期間尚未到期的輪數在 `pending_runs`。無排程資料會顯示 `no_data`。成熟但缺漏或無效的輪次會標示 `incomplete_data`，其餘資料完整的期間仍會產出結果。
2. 每根 4H 收盤、每個版本及設定只取最早排程。原 Top 50 報價及該期間的績效標籤需整輪齊備，缺標籤不以後來重跑的好結果補入。計算使用報價所在的 5 分鐘 K 棒起算，持有時間可能比名目期間短不到 5 分鐘。
3. `cohorts[].factors` 以每輪等權平均 Spearman 排名相關性（IC）。高分與較高後續淨報酬同向時 IC 為正。至少 3 個幣才計算 IC，至少 20 個幣才比較前十與後十名。分界處同分按比例分配，分數無變化或樣本不足留空。查看 `ic_runs` 與 `mean_names` 核對樣本量。
4. `paired.mean_ic_delta` 和 `paired.mean_top_delta_pct` 是同輪改用 15% CVD 後的 IC 差及前十名平均淨報酬差（百分點）。以已保存的四捨五入分數計算。後者高於零仍須檢查絕對淨報酬。這項比較只在原榜內重排。若要驗證換榜，需要同步保存新舊榜聯集的報價及後續行情。
5. `factor_correlations` 比較下表八個因子的同輪排名。每一對都列出有效輪數、共同幣種數、平均相關性和平均絕對相關性。可用來查重，避免把高度重疊的訊號多次加權。

| 研究因子 | 欄位 | 當時可取得的資訊 |
|---|---|---|
| 相對動能 | alpha_raw_pct | 1、3、7、30 日扣除 BTC β 影響後的加權動能 |
| 主動買賣量差 | shadow_cvd | 最近六根已收盤 4H 現貨 K 棒的淨主動買量占比，使用原母體標準化分數 |
| 未平倉量變化 | lagged_oi_change_24h_pct | 先前快照的 24 小時 OI 變化 |
| 資金費 | lagged_funding_24h_bps | 先前快照的 24 小時資金費，單位為基點 |
| 量能變化 | volume_acceleration | 最近 24 小時 USDT 成交額除以前一個 24 小時成交額再減 1 |
| ATR 收縮 | atr_compression | 1 減去最新 ATR14 與前 14 根 ATR14 的比值，兩個區間互不重疊 |
| 突破幅度 | breakout_quality | 最新收盤價減前 20 根的最高收盤價，再除以 ATR14 |
| 波動相對成本 | cost_efficiency | 現貨 ATR14 換算為基點，除以 25 基點加期貨開場半價差。這是固定成本假設下的比較尺度 |

合約資料通常晚於開場報價。因此延遲版本僅用當輪收盤前已寫入、同版同設定且前 8 小時內的先前輪次，採有資料的重疊幣種。另列同輪 OI 及資金費，僅納入收盤後至報價時已觀測到的完整快照。無證據時留空。

**解讀限制**　報價可能早於整輪排名產生，報告列出 `quotes_before_generation`。原資料庫的模擬成交價還可能用到開場後取得的委託簿深度，時間欄位仍為開場報價時間。本表用於研究排名，不能視為可即時執行的成交報酬。實際 READY 研究要用另外兩份資料庫，依 [READY 重播方法](EXIT_COMPARISON_V214.md) 驗證。多個持有期間可能重疊，研究結果不得直接當成獨立樣本的統計顯著性。

## BTC 和 ETH 的歷史檢查

以 2026 年 2 至 7 月 TradingView v3.2 的固定進場與 1R 淨結果，對照同幣現貨主動買賣量。每筆只用在進場前已完整結束的六根 4H 棒。若正好在 4H 交界進場，排除當下剛結束的棒。A 為 RSI 加布林通道，B 僅用布林通道。兩組有 53 筆同幣同時進場，分開計算。[逐筆核對表](tv32_cvd_comparison.csv) 可查進場時間、最後使用的資料邊界及每筆淨 R。

| 組別 | 全部平均淨 R | CVD 正值筆數 | 保留率 | 正值平均淨 R | 非正值平均淨 R | 跳過計零後每個原始機會淨 R |
|---|---:|---:|---:|---:|---:|---:|
| A | −0.349 | 12 / 87 | 13.8% | −0.091 | −0.390 | −0.013 |
| B | −0.414 | 30 / 204 | 14.7% | −0.151 | −0.459 | −0.022 |

A 組正 CVD 的 BTC 和 ETH 各只有六筆，平均淨 R 分別為 +0.344 和 −0.527。樣本很少，且分幣結果方向不同。暫不增加 CVD 硬門檻。這個檢查只比較 CVD 的正負，無法驗證 50 個幣的相對排名或正式策略的獲利能力。

### 重現歷史檢查

使用 Binance 公開現貨月檔，腳本核對 14 份 ZIP 和固定進場表的 SHA-256、時間單位、5 分鐘連續性及成交量。重新下載的檔案若與固定版本不同，程式停止比較。

```bash
mkdir -p output/spot
for sym in BTCUSDT ETHUSDT; do
  for m in 01 02 03 04 05 06 07; do
    name="$sym-5m-2026-$m.zip"
    curl -fL "https://data.binance.vision/data/spot/monthly/klines/$sym/5m/$name" -o "output/spot/$name" || exit 1
  done
done
python scripts/benchmark_tv_cvd.py --spot-dir output/spot --output-dir output
cmp docs/tv32_cvd_comparison.csv output/tv32_cvd_comparison.csv
```
