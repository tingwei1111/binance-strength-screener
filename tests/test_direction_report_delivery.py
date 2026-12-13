import unittest
from datetime import datetime, timezone

from telegram_delivery import SAFE_MESSAGE_SIZE, build_messages


class DirectionReportDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.meta = {
            "execution_id": "scan-id",
            "signal_bar_close_utc": "2026-12-04T23:59:59.999000Z",
            "generated_utc": "2026-12-05T00:02:00Z",
        }
        self.rows = [{"strength_rank": i, "symbol": f"ASSET{i:02}USDT"} for i in range(1, 51)]
        self.now = datetime(2026, 12, 5, 0, 3, tzinfo=timezone.utc)
        self.rows[-1]["symbol"] = "A&BUSDT"
        self.plans = []
        for index, row in enumerate(self.rows):
            direction = ("LONG_WATCH", "SHORT_WATCH", "NEUTRAL")[index % 3]
            self.plans.append({"rank": row["strength_rank"], "symbol": row["symbol"],
                               "direction": direction, "confirmation_allowed": direction != "LONG_WATCH",
                               "regime": "crash", "trigger_price": 12.25,
                               "invalidation_price": 14.30 if direction == "SHORT_WATCH" else 10.20})
        self.report = dict(self.meta, schema_version=1, plans=self.plans,
                           expires_utc="2026-12-05T03:59:59.999000Z",
                           counts={"LONG_WATCH": 17, "SHORT_WATCH": 17, "NEUTRAL": 16})

    def test_full_watchlist_fits_and_keeps_direction_out_of_execution_summary(self):
        messages = build_messages(dict(self.meta, direction_report=self.report), self.rows, observed_at=self.now)
        self.assertTrue(all(len(message) <= SAFE_MESSAGE_SIZE for message in messages))
        ranking = "\n".join(messages[:-1])
        self.assertIn("偏多 17、偏空 17、中性 16", ranking)
        self.assertEqual(ranking.count("偏多觀察｜觸發"), 17)
        self.assertEqual(ranking.count("偏空觀察｜觸發"), 17)
        self.assertEqual(ranking.count("市場環境暫停確認"), 17)
        self.assertIn("<code>A&amp;BUSDT</code>", ranking)
        self.assertIn("失效 <code>10.2</code>", ranking)
        self.assertEqual(ranking.count("4H 情境進場"), 17)
        self.assertEqual(ranking.count("停損 <code>14.3</code>（距 16.73%）"), 17)
        self.assertEqual(ranking.count("停利 1R <code>10.2</code>／2R <code>8.15</code>"), 17)
        self.assertIn("以 20 倍設定比較，策略停損距離上限為 2.5%", ranking)
        self.assertIn("15m 回測確認後，依確認 K 棒重算", ranking)
        self.assertIn("15m 符合進場條件：<b>0</b>", ranking)
        self.assertNotIn("偏空觀察", messages[-1])
        self.assertNotIn("4H 情境進場", messages[-1])
        for row in self.rows[:-1]:
            self.assertEqual(ranking.count(row["symbol"]), 1)

    def test_fifty_eligible_watches_fit_and_include_both_sides(self):
        for index, plan in enumerate(self.plans):
            short = index % 2 == 1
            plan.update(direction="SHORT_WATCH" if short else "LONG_WATCH",
                        confirmation_allowed=True, regime="risk_on", reasons=["ADL_HIGH"],
                        trigger_price=100, invalidation_price=102.5 if short else 97.5)
        self.report["counts"] = {"LONG_WATCH": 25, "SHORT_WATCH": 25, "NEUTRAL": 0}
        messages = build_messages(dict(self.meta, direction_report=self.report), self.rows, observed_at=self.now)
        self.assertTrue(all(len(message) <= SAFE_MESSAGE_SIZE for message in messages))
        ranking = "\n".join(messages[:-1])
        self.assertEqual(ranking.count("4H 情境進場 <code>100</code>"), 50)
        self.assertEqual(ranking.count("停利 1R <code>102.5</code>／2R <code>105</code>"), 25)
        self.assertEqual(ranking.count("停利 1R <code>97.5</code>／2R <code>95</code>"), 25)

    def test_missing_range_and_expired_report_hide_reference_levels(self):
        expired = datetime(2026, 12, 5, 4, tzinfo=timezone.utc)
        for active, observed_at in ((False, expired), (True, self.now)):
            if active:
                for plan in self.plans:
                    plan.pop("invalidation_price")
            output = "\n".join(build_messages(dict(self.meta, direction_report=self.report), self.rows,
                                              observed_at=observed_at))
            self.assertNotIn("4H 情境進場", output)
            self.assertIn("偏空觀察", output)
            if not active:
                self.assertIn("目前不在這輪 4H 計畫有效期間", output)

    def test_old_snapshot_and_conflicting_identity(self):
        self.assertNotIn("雙向研究", "\n".join(build_messages(self.meta, self.rows)))
        for field in ("execution_id", "signal_bar_close_utc"):
            with self.subTest(field=field):
                meta = dict(self.meta, direction_report=dict(self.report, **{field: "older"}))
                output = "\n".join(build_messages(meta, self.rows))
                self.assertIn("與本輪不一致", output)
                self.assertNotIn("失效 <code>", output)
        meta = dict(self.meta, direction_report=dict(self.report, counts={}))
        self.assertIn("數量與明細不一致", "\n".join(build_messages(meta, self.rows)))


if __name__ == "__main__":
    unittest.main()
