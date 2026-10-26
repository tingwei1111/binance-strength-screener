# 部署與驗證清單

## 上線前

- [ ] `.telegram_config.json` 存在、權限為 `600`，且未被 Git 追蹤。
- [ ] 複製 `.env.example` 為 `.env`，填入外部監控 Ping URL。
- [ ] Healthchecks.io 對每四小時各時段設定成功 Ping 預期時間約 1 分鐘後
  （Asia/Taipei），Grace Time 設為 5 分鐘；通知渠道選 Telegram。
- [ ] `python3 -m unittest discover -s tests -v` 全部通過。
- [ ] `python3 run_daily_pipeline.py --dry-run --expected-local-time 08:00:05`
  能完成且不發布資料、不發 Telegram、不送健康 Ping。
- [ ] 檢查 `data/binance_open_book_snapshot.json` 的 `execution_id` 與排名一致。
- [ ] 檢查精選標的均有進場價格估計、OI 四象限與乘數。
- [ ] 若使用 20 倍逐倉，設定 `ASSUMED_LEVERAGE=20`，並確認每檔
  `liquidation_safe == true`、清算價低於停損且保留緩衝。
- [ ] 確認 `pending_execution.py` 的 15 分鐘 watcher 可以讀取最新
  `bookTicker`、Top-5 depth 與已收盤 15m K 棒。
- [ ] 備份既有 `data/binance_research.sqlite3` 後，再執行第一次 Schema v4 正式流程。

## Docker

```bash
docker compose build
docker compose up -d
docker compose logs -f --tail=100
```

- [ ] 容器內 `TZ=Asia/Taipei`。
- [ ] 排程器顯示 6 個四小時時段（含 `08:00:05`）。
- [ ] 排程器同時顯示 15 分鐘 execution watcher。
- [ ] `data/` 掛載為持久化目錄。
- [ ] 重新啟動容器後 SQLite 與 Telegram 去重紀錄仍存在。
- [ ] 測試一次排程失敗，確認 `/fail` Ping 會觸發外部 Telegram 警報。
- [ ] 若容器跑在 Mac，確認 Mac 不會休眠；若要求 Mac 關機後仍執行，改部署到
  24 小時運行的雲端主機、NAS 或伺服器。

## 每次 4H 驗收

- [ ] `daily_pipeline_status.json.status == success`；若資料已提交但 Telegram
  失敗，狀態應為 `degraded` 且 `data_commit_status == committed`。
- [ ] `data/data_commit.json` 存在，且其中每個 artifact 的 SHA-256 與目前檔案一致。
- [ ] `pending_execution.json` 的候選狀態只可為 `PENDING`；通過 15m 監控後才寫入
  `execution_ready.json`。
- [ ] 開始與成功 Ping 都顯示送達。
- [ ] 排名覆蓋率至少 98%，第二階段完整率至少 90%。
- [ ] `pending_execution.json` 與 `execution_ready.json` 的候選狀態可追溯。
- [ ] `shadow_cvd_ic_report.json` 僅供研究，未影響 `strength_score`。
