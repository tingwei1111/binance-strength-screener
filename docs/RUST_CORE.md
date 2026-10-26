# Rust 策略核心 0.1.0

策略規則維持 V2.11.0，新增 `rust-core-0.1.0` 實作版本。預設由 Python 透過
PyO3 呼叫本機 `_strategy_core`。本次移植以相同輸入的決策、價格、數量、拒絕原因
與證據雜湊一致為驗收條件，不代表已改善策略績效或整體執行速度。

## 已移植範圍

| Rust 模組 | 負責計算 | Python 保留部分 |
|---|---|---|
| `timing.rs` | timing-v3 突破／回踩完整歷史重播、確認事件、60 分鐘有效期、停損與資料檢查 | v1/v2 規則、canonical JSON 雜湊、資料取得 |
| `lifecycle.rs` | expire／decide／execution_receipt 狀態轉移、拒絕優先順序 | Signal 公開介面、SQLite 寫入與不可變事件紀錄 |
| `rollover.rs` | 下一輪承接資格、版本／時間／原價位／新風控檢查 | receipt 與 plan ID 組裝、雜湊／lineage 完整性驗證 |
| `execution.rs` | 前五檔 VWAP、可成交數量、風險預算／部位計算、向內取整進場區、保證金距離 | 既有小數輸出 round、交易所快照驗證 |

API 抓取、排程、Telegram、研究／回放、NAV、排名仍使用 Python。沒有新增交易所下單。

## 數值與時間相容

- 維持原本 4H ATR、0.15 ATR 回測區、量能條件、費用、滑價與風險門檻。
- 生命週期以整數微秒比較；15m K 線與既有計畫維持毫秒。拒絕沒有時區的觀測時間。
- `timing-v3` 的量能平均配合 Python 3.12 的補償加總；native 模式要求 Python 3.12 以上。
- 正常 Decimal 運算交由 Rust。超出 `rust_decimal` 範圍時只對
  `DECIMAL_RANGE_UNSUPPORTED` 使用原 Python Decimal；非標準 Decimal context 亦沿用 Python。
  不因其他錯誤改用 Python，也不透過 float 捨入放大部位。
- 非有限計算結果與超出 Python datetime 範圍的時鐘會明確拒絕，不讓 JSON 把無限值變成 null。
- 原 Python 純函式以 `_..._python` 名稱保留，供離線對照與明確選擇的參考後端使用。

## 建置與驗證

使用專案 Python 3.12 環境、Rust/Cargo 工具鏈與 C linker：

```bash
.venv/bin/python scripts/build_rust_core.py
.venv/bin/python -c 'import strategy_core; print(strategy_core.validate_runtime())'
.venv/bin/python -m unittest discover -s tests -q
STRATEGY_CORE_BACKEND=python .venv/bin/python -m unittest discover -s tests -q
cargo fmt --manifest-path rust/strategy_core/Cargo.toml --check
cargo clippy --manifest-path rust/strategy_core/Cargo.toml --locked --all-targets --all-features -- -D warnings
cargo test --manifest-path rust/strategy_core/Cargo.toml --locked
cargo doc --manifest-path rust/strategy_core/Cargo.toml --locked --no-deps
```

建置使用 Cargo.lock，產生 `native/_strategy_core.abi3.so` 與
`native/strategy_core_build.json`。manifest 記錄來源與 binary SHA-256、Python／Rust 版本。
不要把 macOS binary 複製到 Linux；Dockerfile 會在 Linux builder 階段重新編譯。
首次建置需要下載 Cargo 依賴。PyO3 的 macOS linker 設定依
[官方建置文件](https://pyo3.rs/v0.30.1/building-and-distribution) 放在 `build.rs`。

變更 Rust 原始碼後必須重建。native loader 會拒絕缺檔、來源／binary 雜湊不符、
協定不符；排程啟動、版本 metadata 建立及 watcher 即使沒有候選也會先驗證。
不要直接在執行中的服務覆寫來源與 native；應先在隔離目錄建置、驗證，再停服務切換完整檔案組。

## 在途計畫與回退

新版 `strategy_versions.implementation` 記錄 backend、engine、protocol、source hash，並納入
`strategy_config_hash`。Rust 檔案與橋接檔案亦納入 `code_version`。舊／新研究配置不共用實驗身分；
原本跨版本不能承接的規則仍保留。

Watcher 依出版時保存的 implementation 執行：

- 舊計畫沒有 implementation 欄位：明確使用原 Python 參考實作，保留舊版本資料。
- 新計畫：來源與實作身分必須吻合，才能使用保存的後端。錯配停止監控輪次，不發布新的 READY。
- 結果另記 `implementation_used`。後端選擇使用 ContextVar，不改全域環境或其他工作執行緒。

`STRATEGY_CORE_BACKEND=python` 可明確選擇 Python，供測試、診斷及後續新出版使用。
它不會把已出版的 Rust 計畫重新標記成 Python。完全回退需停止排程，恢復已驗證的整組來源
與原 native／manifest（如原本存在），再啟動；不要還原舊資料庫或通知去重檔案。

## 驗證證據與限制

本次本機證據放在 `output/rust-core-20261026/verification/`；
`change-manifest.json`、`activation.json` 記錄實際切換的檔案與服務狀態。
對照測試包含確認事件雜湊、重置／逾期、完整歷史、承接、生命週期排列、微秒時間、VWAP、
Decimal、部位上限，以及 native 缺失／版本錯配拒絕。使用固定種子及合成資料，沒有發送測試通知。

在這台 Mac 的暖機微測中，單次生命週期判斷中位數約為 Python 8.6 µs、
Rust 公開橋接 34.8 µs；JSON／FFI 成本使這個小函式變慢，絕對差約 26 µs。
完整數值與重現腳本見 `lifecycle_boundary_benchmark.json` 和
`benchmark_lifecycle_boundary.py`。這不是整個 pipeline 的速度比較。
若後續以吞吐量為目標，應先量測批次呼叫與資料轉換；不宜只因改用 Rust 就宣稱更快。

本機 macOS arm64 已建置與驗證。Docker 建置設定已補齊，但本環境沒有 Docker CLI，
尚未實際建置或執行容器。完整新 4H 出版與實際行情下的後續表現以自然排程記錄為準。
