# 研究增量補齊、獨立 NAV 與實驗隔離

2026-09-23 21:03 台北時間已完成第一輪部署。

1. `research_store.py` 只補缺少且成熟的 horizon；持久化 queue 支援限額／中斷後續跑，合併同幣區間並共用封閉 5m K 線 cache。每輪預設上限 8 個 symbol、16 個區間、64 個 horizon。研究部分完成仍為 retry_pending，不重跑掃描或 Telegram；固定該次 commit 的成熟截止時間。
2. `research_nav.py --family quality|timing|all` 以獨立批次、鎖、queue、估值截止時間和報告處理目前策略／比較實驗。Quality 每小時 02/17/32/47 分更新、timing 每小時 09/24/39/54 分更新；quality 有獨立 executor。Aggregate 的 as_of_ms 是兩組較早時間，個別時間讀 family_as_of_ms 或 portfolio.as_of_ms。
3. `research_experiment.py` 以 family、strategy_version、config_hash、timing_version、execution_model、sizing_model、cost_model 產生完整 experiment ID。校準、policy、promotion、rollback、evidence 與 NAV series 都依此隔離。舊資料只有明確來源證據才建立衍生識別，原紀錄不改寫；未知身分或缺行情保持 incomplete_data / NAV=null。

396 項離線測試通過，歷史凍結回測的三個 quality variant 全部逐值一致。正式實跑補齊 9 個成熟缺口，Quality NAV 完整到 21:00，timing 完整到 20:45；兩組報告合併後仍保留 quality 的較新進度。新版 scheduler 已載入 13 個工作。4H／15m 條件及 NAV 計算公式未改動；下一個完整 4H 時槽尚未驗證。

完整範圍、驗證與回復注意事項見 `output/research-optimization-20260923/README.md`；實際啟用證據在 `activation-verification.json`，本輪差異在 `changes.patch`，原始程式備份在 `baseline/`。驗證用 SQLite 副本未覆蓋正式資料，不可使用舊備份覆蓋後續新增觀測。
