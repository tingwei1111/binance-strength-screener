import copy
import unittest

from top50_direction import BAR_MS, build_direction_report, directional_levels, evaluate_direction


BAR_CLOSE = "2026-12-04T23:59:59.999000Z"
BOUNDARY = 1796428800000
META = {"signal_bar_close_utc": BAR_CLOSE, "generated_utc": "2026-12-05T00:00:00Z",
        "execution_id": "screen-1", "market_regime": {"state": "caution", "btc_return_24h_pct": -3}}


def inputs(short=False):
    rank = {"symbol": "OTHERUSDT", "strength_rank": 50, "return_24h_pct": -6 if short else 4,
            "liquidity_pass": True, "four_hour_uptrend": not short, "above_ema20": not short,
            "short_squeeze_risk": False}
    der = {"symbol": rank["symbol"], "signal_bar_close_utc": BAR_CLOSE, "data_complete": True,
           "spread_bps": 3, "funding_24h_bps": -7, "basis_rate_bps": -4, "last_funding_rate_bps": -1,
           "target_depth_sufficient": True, "adl_risk": "LOW",
           "direction_inputs": {"as_of_bar_close_utc": BAR_CLOSE, "price_change_4h_pct": -3 if short else 2,
                                "price_change_24h_pct": -6 if short else 4, "oi_contract_change_4h_pct": 1,
                                "oi_contract_change_24h_pct": 4, "high_4h": 110, "low_4h": 90}}
    return rank, der


def plan(short=False, metadata=None):
    rank, der = inputs(short)
    return build_direction_report(metadata or META, [rank], [der])["plans"][0]


def candle(n, o, h, l, c):
    start = BOUNDARY + n * BAR_MS
    return [start, str(o), str(h), str(l), str(c), "100", start + BAR_MS - 1]


LONG = [candle(0, 108, 115, 100, 112), candle(1, 112, 114, 109, 111)]
SHORT = [candle(0, 98, 102, 86, 89), candle(1, 89, 91, 87, 89)]


def at(p, bars, slot):
    return evaluate_direction(p, bars, BOUNDARY + slot * BAR_MS)


class DirectionReportTests(unittest.TestCase):
    def test_dynamic_membership_direction_and_no_mutation(self):
        a, ad = inputs()
        b, bd = inputs(short=True)
        b.update(symbol="NEWUSDT", strength_rank=1)
        bd.update(symbol="NEWUSDT", adl_risk="HIGH", oi_trade_allowed=False, crowding_state="blocked")
        ranks, d = [a, b, dict(a, symbol="OLDUSDT", strength_rank=51)], [ad, bd]
        original = copy.deepcopy([ranks, d])
        result = build_direction_report(META, ranks, d)
        self.assertEqual([ranks, d], original)
        self.assertEqual(result["counts"], {"SHORT_WATCH": 1, "LONG_WATCH": 1, "NEUTRAL": 0})
        first, second = result["plans"]
        self.assertEqual((first["symbol"], first["trigger_price"], first["invalidation_price"]), ("NEWUSDT", 90, 110))
        self.assertEqual((second["trigger_price"], second["invalidation_price"]), (110, 90))
        self.assertIn("ADL_HIGH", first["reasons"])
        self.assertTrue(first["confirmation_allowed"])
        self.assertFalse(any(p["can_authorize_execution"] for p in [result, *result["plans"]]))

    def test_missing_same_bar_native_oi_and_risk_limits(self):
        for target, changes in [
            ("inputs", {"as_of_bar_close_utc": "2026-12-04T19:59:59.999Z"}),
            ("inputs", {"oi_contract_change_24h_pct": None}), ("inputs", {"high_4h": float("nan")}),
            ("inputs", {"oi_contract_change_4h_pct": -1}), ("inputs", {"high_4h": 90}),
            ("inputs", {"price_change_24h_pct": -1}), ("inputs", {"oi_contract_change_4h_pct": True}),
            ("der", {"funding_24h_bps": -25}), ("der", {"spread_bps": 21}),
            ("der", {"last_funding_rate_bps": 11}), ("der", {"basis_rate_bps": -51}),
            ("der", {"data_complete": False}), ("der", {"target_depth_sufficient": False}),
            ("der", {"adl_risk": "EXTREMELY_HIGH"}), ("der", {"adl_risk": None}),
            ("rank", {"liquidity_pass": False}), ("rank", {"short_squeeze_risk": True}),
        ]:
            with self.subTest(target=target, changes=changes):
                rank, der = inputs()
                der["oi_change_24h_pct"] = 80  # notional OI must not replace missing contract counts
                {"inputs": der["direction_inputs"], "rank": rank, "der": der}[target].update(changes)
                result = build_direction_report(META, [rank], [der])["plans"][0]
                self.assertEqual(result["direction"], "NEUTRAL")
                self.assertIsNone(result["trigger_price"])
        rank, _ = inputs()
        self.assertEqual(build_direction_report(META, [rank], [])["counts"]["NEUTRAL"], 1)

    def test_conflicting_rows_and_run_ids_cannot_produce_a_list(self):
        rank, der = inputs()
        for ranks, ders in [([rank, rank], [der]), ([rank], [der, der]),
                            ([rank], [dict(der, execution_id="different")])]:
            with self.assertRaises(ValueError):
                build_direction_report(META, ranks, ders)

    def test_regime_and_btc_relative_filter(self):
        for regime, short, expected in [("crash", False, "REGIME_BLOCKED"), ("crash", True, "SHORT_CONFIRMED"),
                                         ("unknown", False, "REGIME_BLOCKED"), ("unknown", True, "REGIME_BLOCKED")]:
            metadata = dict(META, market_regime={"state": regime, "btc_return_24h_pct": -3})
            p = plan(short, metadata)
            self.assertNotEqual(p["direction"], "NEUTRAL")
            self.assertEqual(at(p, SHORT if short else LONG, 2)["status"], expected)
        metadata = dict(META, market_regime={"state": "crash", "btc_return_24h_pct": -9})
        self.assertEqual(plan(True, metadata)["direction"], "NEUTRAL")


class DirectionConfirmationTests(unittest.TestCase):
    def test_distinct_breakout_and_retest_and_stable_event_clock(self):
        for short, bars in ((False, LONG), (True, SHORT)):
            p = plan(short)
            a = at(p, bars, 1)
            self.assertEqual(a["status"], "WAIT_RETEST")
            self.assertIsNone(a["confirmation_close_ms"])
            active = at(p, bars, 2)
            self.assertEqual(active["status"], "SHORT_CONFIRMED" if short else "LONG_CONFIRMED")
            self.assertEqual(active["breakout_close_ms"], bars[0][6])
            self.assertEqual(active["confirmation_close_ms"], bars[1][6])
            self.assertFalse(active["can_authorize_execution"])
            next_bar = candle(2, 89, 90, 88, 88) if short else candle(2, 111, 112, 110, 112)
            self.assertEqual(at(p, [*bars, next_bar], 3), active)

    def test_invalidation_has_priority_and_is_terminal(self):
        self.assertEqual(at(plan(), [LONG[0], candle(1, 112, 115, 90, 112)], 2)["status"], "INVALIDATED")
        self.assertEqual(at(plan(True), [SHORT[0], candle(1, 89, 110, 85, 87)], 2)["status"], "INVALIDATED")
        bars = [LONG[0], candle(1, 112, 114, 108, 109), candle(2, 109, 114, 108, 111)]
        self.assertEqual(at(plan(), bars, 3)["status"], "INVALIDATED")

    def test_late_publication_does_not_backfill_or_infer_an_old_cross(self):
        p = plan(metadata=dict(META, direction_available_utc="2026-12-05T00:15:00.000001Z"))
        self.assertEqual(at(p, LONG, 1)["status"], "NOT_AVAILABLE")
        self.assertEqual(at(p, LONG, 2)["status"], "WAIT_BREAKOUT")
        bars = [*LONG, candle(2, 111, 115, 110, 112), candle(3, 112, 113, 109, 111)]
        self.assertEqual(at(p, bars, 4)["status"], "WAIT_BREAKOUT")
        bars.extend([candle(4, 111, 112, 107, 109), candle(5, 109, 114, 106, 111),
                     candle(6, 111, 113, 110, 112)])
        self.assertEqual(at(p, bars, 7)["confirmation_close_ms"], bars[-1][6])

    def test_gaps_including_missing_latest_candle_and_ambiguous_duplicates(self):
        p = plan()
        for bars, slot in [([LONG[1]], 2), (LONG, 3), ([*LONG, candle(1, 112, 114, 109, 112)], 2),
                           ([LONG[0], candle(1, 111, 108, 105, 107)], 2),
                           ([LONG[0], [LONG[1][0], 1]], 2)]:
            self.assertEqual(at(p, bars, slot)["status"], "DATA_GAP")
        self.assertEqual(at(p, [LONG[1], LONG[0], LONG[0]], 2), at(p, LONG, 2))
        self.assertEqual(evaluate_direction(p, LONG, LONG[1][6])["status"], "WAIT_RETEST")

    def test_dict_candles_and_window_expiry(self):
        rows = [dict(open_time=b[0], open=b[1], high=b[2], low=b[3], close=b[4], close_time=b[6])
                for b in LONG]
        p = plan()
        self.assertEqual(at(p, rows, 2), at(p, LONG, 2))
        self.assertEqual(at(p, LONG, 16)["status"], "EXPIRED")
        self.assertEqual(evaluate_direction(p, [], BOUNDARY - 2)["status"], "NOT_AVAILABLE")


class DirectionLevelTests(unittest.TestCase):
    def test_plan_levels_change_only_at_retest_close(self):
        for short, bars, four_hour, fifteen_minute in (
            (False, LONG, (110, 90, 130, 150), (111, 109, 113, 115)),
            (True, SHORT, (90, 110, 70, 50), (89, 91, 87, 85)),
        ):
            with self.subTest(short=short):
                p = plan(short)
                for slot in (0, 1, 2):
                    result = at(p, bars, slot)
                    levels = result["reference_levels"]
                    entry, stop, tp1, tp2 = fifteen_minute if slot == 2 else four_hour
                    self.assertEqual((levels["entry_price"], levels["stop_price"], levels["tp1_price"],
                                      levels["tp2_price"]), (entry, stop, tp1, tp2))
                    self.assertAlmostEqual(levels["stop_distance_pct"], abs(entry - stop) / entry * 100)
                    self.assertEqual(levels["basis"], "15m_retest" if slot == 2 else "4h_scenario")
                    self.assertEqual(result["levels_status"], "CONFIRMED_REFERENCE" if slot == 2 else "WAIT_CONFIRMATION")
                    self.assertIsNone(result["levels_closed_ms"])
                    self.assertFalse(result["can_authorize_execution"])
                    if slot < 2:
                        self.assertEqual(levels, p["reference_levels"])

    def test_first_post_confirmation_touch_retires_quoted_entry(self):
        for short, bar, expected in (
            (False, candle(2, 111, 112, 109, 111), "STOP_TOUCHED"),
            (False, candle(2, 111, 113, 110, 112), "TP1_TOUCHED"),
            (False, candle(2, 111, 115, 110, 114), "TP2_TOUCHED"),
            (False, candle(2, 111, 115, 109, 111), "STOP_AND_TARGET_SAME_BAR"),
            (True, candle(2, 89, 91, 88, 89), "STOP_TOUCHED"),
            (True, candle(2, 89, 90, 87, 89), "TP1_TOUCHED"),
            (True, candle(2, 89, 90, 85, 88), "TP2_TOUCHED"),
            (True, candle(2, 89, 92, 86, 89), "STOP_AND_TARGET_SAME_BAR"),
        ):
            with self.subTest(short=short, expected=expected):
                p = plan(short)
                candles = [*(SHORT if short else LONG), bar]
                result = at(p, candles, 3)
                self.assertIsNone(result["reference_levels"])
                self.assertEqual(result["levels_status"], expected)
                self.assertEqual(result["levels_closed_ms"], bar[6])
                self.assertEqual(result["confirmation_close_ms"], candles[1][6])
                self.assertNotEqual(result["status"], "INVALIDATED")
                following = candle(3, 89, 90, 87, 88) if short else candle(3, 111, 113, 110, 112)
                self.assertEqual(result, at(p, [*candles, following], 4))

    def test_no_levels_for_non_actionable_or_degenerate_cases(self):
        p = plan()
        for status, result in (
            ("REGIME_BLOCKED", at(dict(p, regime="crash"), [], 0)),
            ("REGIME_BLOCKED", at(dict(p, regime="unknown"), [], 0)),
            ("NEUTRAL", at(dict(p, direction="NEUTRAL"), [], 0)),
            ("INVALIDATED", at(p, [LONG[0], candle(1, 112, 114, 108, 109)], 2)),
            ("DATA_GAP", at(p, LONG, 3)), ("EXPIRED", at(p, [], 16)),
            ("NOT_AVAILABLE", evaluate_direction(p, [], BOUNDARY - 2)),
        ):
            self.assertEqual(result["status"], status)
            self.assertIsNone(result["reference_levels"])
            self.assertIsNone(result["levels_status"])
        # A valid retest can close at the low/high on the trigger. Risk would be zero.
        result = at(p, [LONG[0], candle(1, 112, 114, 110, 110)], 2)
        self.assertEqual(result["status"], "LONG_CONFIRMED")
        self.assertEqual(result["levels_status"], "NO_VALID_LEVELS")
        self.assertIsNone(result["reference_levels"])
        for entry, stop in ((100, 100), (100, 101), (0, 1), (True, 3),
                            (10, None), (None, 9), (float("inf"), 3)):
            self.assertIsNone(directional_levels(p, entry=entry, stop=stop))
        for disabled in (dict(p, confirmation_allowed=False), dict(p, regime="crash"), dict(p, direction="NEUTRAL")):
            self.assertIsNone(directional_levels(disabled))
        self.assertIsNone(directional_levels(plan(True), entry=1, stop=2))
        self.assertIsNone(directional_levels(plan(True), entry=1, stop=1.5)["tp2_price"])

    def test_larger_pattern_invalidates_without_discarding_settled_levels(self):
        for short, crosses_both in ((False, candle(2, 111, 115, 89, 108)),
                                    (True, candle(2, 89, 110, 85, 92))):
            bars = SHORT if short else LONG
            result = at(plan(short), [*bars, crosses_both], 3)
            self.assertEqual(result["status"], "INVALIDATED")
            self.assertEqual(result["levels_status"], "STOP_AND_TARGET_SAME_BAR")
            self.assertEqual(result["levels_closed_ms"], crosses_both[6])
            self.assertIsNone(result["reference_levels"])
        target = candle(2, 111, 113, 110, 112)
        recross = candle(3, 112, 112, 105, 108)
        result = at(plan(), [*LONG, target, recross], 4)
        self.assertEqual(result["status"], "INVALIDATED")
        self.assertEqual(result["levels_status"], "TP1_TOUCHED")
        self.assertEqual(result["levels_closed_ms"], target[6])
        self.assertIsNone(result["reference_levels"])

    def test_exact_decimal_boundary_and_partial_bar(self):
        p = dict(plan(), trigger_price=0.33, invalidation_price=0.29)
        bars = [candle(0, 0.33, 0.35, 0.31, 0.34), candle(1, 0.34, 0.36, 0.33, 0.34),
                candle(2, 0.34, 0.35, 0.34, 0.35)]
        # Binary floating-point 0.34 + (0.34 - 0.33) would exceed 0.35.
        confirmed = evaluate_direction(p, bars, bars[2][6])
        self.assertEqual(confirmed["reference_levels"]["tp1_price"], 0.35)
        self.assertEqual(at(p, bars, 3)["levels_status"], "TP1_TOUCHED")
