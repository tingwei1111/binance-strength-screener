# V2.16 離線驗證

這兩個工具只讀取本機研究資料，不需要交易所帳號。執行結果預設放在 Git 忽略的 `output/`，請保留資料庫和逐筆明細於本機。測試網的驗收回合不納入策略報酬。

## 因子與時間偏誤

```bash
python scripts/verify_factors.py --database data/binance_research.sqlite3
```

這個歷史比較使用 V2.12 作為基準，按台灣時間 2026 年 12 月 1 日切分，另列 V2.16 已成熟的樣本。需要保留切分後的 V2.12 未平倉量觀察，只有新版資料的使用者可改用[八因子研究](FACTORS_V216.md)。請檢查排名完成前的報價比例，以及延後四小時進場後的變化。固定期間的原榜重排無法取代 READY 策略績效。

輸出位於 `output/factor-check/`，包括因子驗證報告、逐輪指標及分組結果。

## 配對出場與成本

先用一致、已完成寫入的 SQLite 備份建立離線目錄，包含 `signal_lifecycle.sqlite3` 和 `strategy_research.sqlite3`。不要直接複製仍有未寫回交易的資料庫。以下假設備份位於 `output/snapshot/`。

```bash
python scripts/compare_exits.py --directory output/snapshot --output-dir output
python scripts/verify_exits.py --archive output/snapshot --report output/matched_exit_comparison.json
```

若有多個實驗，以 `--experiment` 指定報告中 `experiments` 內的一個 ID。驗證需要完整非精簡報告及同一批輸入。工具會檢查訊號、價格、行情雜湊與成本，再依 UTC 週次重抽，逐一移除月份、幣種與個別訊號。輸出位於 `output/exit-check/` 下的 `robustness.json` 和 `paired.csv`。

同一個樣本內選出的最佳目標仍須使用之後累積的訊號驗證。工具不會變更排名、交易參數或開倉權限。
