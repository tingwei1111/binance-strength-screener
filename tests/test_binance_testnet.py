"""Offline contract and safety tests. All credentials and responses are fixtures."""

import hashlib
import hmac
import io
import json
import ssl
import traceback
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import binance_testnet
from binance_testnet import BinanceTestnet, ExchangeError


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append((method, url, headers, body, timeout))
        response = self.responses.pop(0) if self.responses else (200, {}, {})
        if isinstance(response, Exception):
            raise response
        return response


def parameters(call):
    return parse_qs(call[3].decode() if call[3] is not None else urlsplit(call[1]).query)


class TestBinanceTestnet(unittest.TestCase):
    def client(self, transport=None, clock=None):
        return BinanceTestnet("fixture-key", "fixture-secret",
                              transport=transport or FakeTransport(),
                              clock=clock or (lambda: 1700000000.125))

    def test_constructor_does_not_connect_and_uses_only_testnet_environment(self):
        fake = FakeTransport()
        with patch.dict("os.environ", {
            "BINANCE_API_KEY": "mainnet-fixture-must-not-be-used",
            "BINANCE_API_SECRET": "mainnet-fixture-must-not-be-used",
        }, clear=True):
            client = BinanceTestnet(transport=fake)
        self.assertFalse(client.credentials_configured)
        self.assertEqual(fake.calls, [])
        client.exchange_info()
        with self.assertRaises(ExchangeError) as caught:
            client.account()
        self.assertEqual(caught.exception.code, "CREDENTIALS_MISSING")
        self.assertEqual(len(fake.calls), 1)
        with patch.dict("os.environ", {
            "BINANCE_TESTNET_API_KEY": "testnet-fixture-key",
            "BINANCE_TESTNET_API_SECRET": "testnet-fixture-secret",
        }, clear=True):
            configured = BinanceTestnet(transport=fake)
        self.assertTrue(configured.credentials_configured)
        configured.account()
        self.assertEqual(fake.calls[-1][2]["X-MBX-APIKEY"], "testnet-fixture-key")

    def test_public_market_endpoints_are_unsigned_and_keep_official_fields(self):
        ticker = {"symbol": "BTCUSDT", "bidPrice": "100.01", "bidQty": "5.1",
                  "askPrice": "100.02", "askQty": "4.9", "time": 1700000000125}
        fake = FakeTransport((200, {}, ticker))
        client = self.client(fake)
        self.assertEqual(client.ticker("BTCUSDT"), ticker)
        client.depth("BTCUSDT")
        client.mark_price("BTCUSDT")
        client.exchange_info()
        client.ping()
        client.server_time()
        self.assertEqual([urlsplit(c[1]).path for c in fake.calls], [
            "/fapi/v1/ticker/bookTicker", "/fapi/v1/depth", "/fapi/v1/premiumIndex",
            "/fapi/v1/exchangeInfo", "/fapi/v1/ping", "/fapi/v1/time",
        ])
        for call in fake.calls:
            self.assertEqual(call[0], "GET")
            self.assertEqual(urlsplit(call[1]).netloc, "demo-fapi.binance.com")
            self.assertNotIn("X-MBX-APIKEY", call[2])
            self.assertNotIn("signature", parameters(call))

    def test_ping_can_return_an_empty_body_without_faking_other_responses(self):
        fake = FakeTransport((200, {}, b""), (200, {}, b""))
        client = self.client(fake)
        self.assertEqual(client.ping(), {})
        with self.assertRaises(ExchangeError):
            client.account()

    def test_post_hmac_signs_exact_body_and_preserves_decimal_and_boolean(self):
        fake = FakeTransport()
        client = self.client(fake)
        original = dict(symbol="BTCUSDT", side="SELL", type="MARKET",
                        quantity=Decimal("0.00100000"), reduceOnly=True,
                        newClientOrderId="top50:entry_001", unused=None)
        client.new_order(**original)
        method, url, headers, body, timeout = fake.calls[0]
        self.assertEqual(method, "POST")
        self.assertEqual(url, "https://demo-fapi.binance.com/fapi/v1/order")
        self.assertEqual(headers["Content-Type"], "application/x-www-form-urlencoded")
        self.assertEqual(headers["X-MBX-APIKEY"], "fixture-key")
        self.assertGreater(timeout, 0)
        unsigned, signature = body.rsplit(b"&signature=", 1)
        self.assertEqual(signature.decode(), hmac.new(
            b"fixture-secret", unsigned, hashlib.sha256).hexdigest())
        data = parameters(fake.calls[0])
        self.assertEqual(data["quantity"], ["0.00100000"])
        self.assertEqual(data["reduceOnly"], ["true"])
        self.assertEqual(data["timestamp"], ["1700000000125"])
        self.assertEqual(data["recvWindow"], ["5000"])
        self.assertNotIn("unused", data)
        self.assertNotIn("signature", original)

    def test_signed_get_and_delete_order_use_correct_identifiers(self):
        fake = FakeTransport()
        client = self.client(fake)
        client.query_order("BTCUSDT", "entry-123")
        client.cancel_order("BTCUSDT", "entry-123")
        client.query_order("BTCUSDT", order_id="12345678")
        for call in fake.calls:
            self.assertIsNone(call[3])
            self.assertEqual(call[2]["X-MBX-APIKEY"], "fixture-key")
            encoded, signature = urlsplit(call[1]).query.rsplit("&signature=", 1)
            self.assertEqual(signature, hmac.new(
                b"fixture-secret", encoded.encode(), hashlib.sha256).hexdigest())
        self.assertEqual([c[0] for c in fake.calls], ["GET", "DELETE", "GET"])
        self.assertEqual(parameters(fake.calls[0])["origClientOrderId"], ["entry-123"])
        self.assertEqual(parameters(fake.calls[1])["origClientOrderId"], ["entry-123"])
        self.assertEqual(parameters(fake.calls[2])["orderId"], ["12345678"])
        self.assertNotIn("origClientOrderId", parameters(fake.calls[2]))

    def test_account_positions_and_open_orders_are_signed_read_only(self):
        fake = FakeTransport()
        client = self.client(fake)
        client.account()
        client.positions()
        client.positions("BTCUSDT")
        client.position_mode()
        client.open_orders("BTCUSDT")
        client.open_algo_orders()
        self.assertEqual([urlsplit(c[1]).path for c in fake.calls], [
            "/fapi/v3/account", "/fapi/v3/positionRisk", "/fapi/v3/positionRisk",
            "/fapi/v1/positionSide/dual", "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders",
        ])
        for call in fake.calls:
            self.assertEqual(call[0], "GET")
            self.assertIn("signature", parameters(call))
        self.assertNotIn("symbol", parameters(fake.calls[1]))
        self.assertEqual(parameters(fake.calls[2])["symbol"], ["BTCUSDT"])

    def test_account_configuration_is_a_distinct_signed_readonly_endpoint(self):
        expected = {"feeTier": 0, "canTrade": True, "canDeposit": True,
                    "canWithdraw": True, "dualSidePosition": False,
                    "updateTime": 0, "multiAssetsMargin": False, "tradeGroupId": -1}
        fake = FakeTransport((200, {}, expected))
        client = self.client(fake)
        self.assertEqual(client.account_config(), expected)
        call = fake.calls[0]
        self.assertEqual(call[0], "GET")
        self.assertEqual(urlsplit(call[1]).path, "/fapi/v1/accountConfig")
        self.assertEqual(urlsplit(call[1]).netloc, "demo-fapi.binance.com")
        self.assertEqual(call[2]["X-MBX-APIKEY"], "fixture-key")
        self.assertIn("signature", parameters(call))
        self.assertIsNone(call[3])
        with self.assertRaises(ValueError):
            client.request("GET", "/fapi/v1/accountConfig", signed=False)
        with self.assertRaises(ValueError):
            client.request("POST", "/fapi/v1/accountConfig", signed=True)
        self.assertEqual(len(fake.calls), 1)

    def test_algo_contract_preserves_status_and_actual_order_id(self):
        result = {"algoId": 999, "clientAlgoId": "stop-001", "algoStatus": "TRIGGERED",
                  "actualOrderId": "12345", "triggerPrice": "99.00"}
        fake = FakeTransport((200, {}, json.dumps(result).encode()))
        client = self.client(fake)
        self.assertEqual(client.new_algo_order(
            symbol="BTCUSDT", side="SELL", type="STOP_MARKET", clientAlgoId="stop-001",
            triggerPrice=Decimal("99.00"), closePosition=True, workingType="MARK_PRICE"), result)
        client.query_algo_order("stop-001")
        client.cancel_algo_order("stop-001")
        self.assertEqual([c[0] for c in fake.calls], ["POST", "GET", "DELETE"])
        for call in fake.calls:
            self.assertEqual(urlsplit(call[1]).path, "/fapi/v1/algoOrder")
            self.assertEqual(parameters(call)["clientAlgoId"], ["stop-001"])
            self.assertNotIn("origClientOrderId", parameters(call))
        self.assertEqual(parameters(fake.calls[0])["algoType"], ["CONDITIONAL"])
        self.assertEqual(parameters(fake.calls[0])["triggerPrice"], ["99.00"])
        self.assertEqual(parameters(fake.calls[0])["closePosition"], ["true"])
        self.assertNotIn("quantity", parameters(fake.calls[0]))

    def test_trade_and_income_history_parameters(self):
        fake = FakeTransport()
        client = self.client(fake)
        client.user_trades("BTCUSDT", start_time=1700000000000)
        client.user_trades("BTCUSDT", from_id=123)
        client.income("BTCUSDT", start_time=1700000000000)
        self.assertEqual([urlsplit(c[1]).path for c in fake.calls], [
            "/fapi/v1/userTrades", "/fapi/v1/userTrades", "/fapi/v1/income"])
        self.assertEqual(parameters(fake.calls[0])["startTime"], ["1700000000000"])
        self.assertNotIn("fromId", parameters(fake.calls[0]))
        self.assertEqual(parameters(fake.calls[1])["fromId"], ["123"])
        self.assertNotIn("startTime", parameters(fake.calls[1]))
        self.assertEqual(parameters(fake.calls[2])["incomeType"], ["FUNDING_FEE"])
        for call in fake.calls:
            self.assertEqual(call[0], "GET")
            self.assertIn("signature", parameters(call))
            self.assertEqual(parameters(call)["limit"], ["1000"])

    def test_klines_and_margin_settings(self):
        fake = FakeTransport()
        client = self.client(fake)
        client.klines("BTCUSDT", start_time=1000, end_time=5000)
        client.set_margin_type("BTCUSDT")
        client.set_leverage("BTCUSDT", 2)
        self.assertEqual(parameters(fake.calls[0]), {
            "symbol": ["BTCUSDT"], "interval": ["1m"], "limit": ["1000"],
            "startTime": ["1000"], "endTime": ["5000"],
        })
        self.assertEqual(urlsplit(fake.calls[1][1]).path, "/fapi/v1/marginType")
        self.assertEqual(parameters(fake.calls[1])["marginType"], ["ISOLATED"])
        self.assertEqual(urlsplit(fake.calls[2][1]).path, "/fapi/v1/leverage")
        self.assertEqual(parameters(fake.calls[2])["leverage"], ["2"])

    def test_clock_sync_accounts_for_round_trip_without_write_or_retry(self):
        fake = FakeTransport((200, {}, {"serverTime": 1200}))
        times = iter([1.0, 1.2, 1.3])
        client = self.client(fake, lambda: next(times))
        self.assertEqual(client.sync_time(), 100)
        client.account()
        self.assertEqual(parameters(fake.calls[-1])["timestamp"], ["1400"])
        self.assertEqual([c[0] for c in fake.calls], ["GET", "GET"])

    def test_clock_sync_rejects_missing_or_malformed_time(self):
        for response in ({}, {"serverTime": "1000"}, {"serverTime": True}, []):
            with self.subTest(response=response), self.assertRaises(ExchangeError):
                self.client(FakeTransport((200, {}, response))).sync_time()

    def test_endpoint_and_auth_allowlist_precedes_transport(self):
        fake = FakeTransport()
        client = self.client(fake)
        invalid = [
            ("POST", "/fapi/v1/order", False),
            ("GET", "/fapi/v3/account", False),
            ("GET", "/fapi/v1/time", True),
            ("GET", "/fapi/v1/time?x=1", False),
            ("GET", "https://fapi.binance.com/fapi/v1/time", False),
            ("GET", "//fapi.binance.com/fapi/v1/time", False),
            ("POST", "/fapi/v1/batchOrders", True),
            ("GET", "/sapi/v1/asset/transfer", True),
            ("PUT", "/fapi/v1/order", True),
        ]
        for method, path, signed in invalid:
            with self.subTest(path=path), self.assertRaises(ValueError):
                client.request(method, path, signed=signed)
        self.assertEqual(fake.calls, [])

    def test_origin_cannot_be_changed_even_for_injected_transport(self):
        fake = FakeTransport()
        for origin in ("https://fapi.binance.com", "http://demo-fapi.binance.com",
                       "https://demo-fapi.binance.com:443", "https://demo-fapi.binance.com@evil.invalid"):
            with self.subTest(origin=origin), patch.object(binance_testnet, "TESTNET_BASE_URL", origin):
                with self.assertRaises(ValueError):
                    self.client(fake).account()
        self.assertEqual(fake.calls, [])

    def test_reserved_credentials_and_nonscalar_values_fail_before_transport(self):
        fake = FakeTransport()
        client = self.client(fake)
        for key in ("signature", "timestamp", "api_key", "ApiKey", "secret", "API_SECRET"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                client.request("GET", "/fapi/v3/account", {key: "must-not-be-transmitted"}, signed=True)
        for value in (Decimal("NaN"), Decimal("Infinity"), float("nan"), float("inf"), [], {}):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                client.request("GET", "/fapi/v3/account", {"custom": value}, signed=True)
        self.assertEqual(fake.calls, [])

    def test_recv_window_is_narrow_and_caller_cannot_override_timestamp(self):
        fake = FakeTransport()
        client = self.client(fake)
        for window in (0, 5001, "1.5", True):
            with self.subTest(window=window), self.assertRaises(ValueError):
                client.request("GET", "/fapi/v3/account", {"recvWindow": window}, signed=True)
        client.request("GET", "/fapi/v3/account", {"recvWindow": 1000}, signed=True)
        self.assertEqual(parameters(fake.calls[0])["recvWindow"], ["1000"])

    def test_invalid_order_identity_or_type_is_rejected_locally(self):
        fake = FakeTransport()
        client = self.client(fake)
        for client_id in (None, "", "x" * 37, "bad id", "bad?secret=1"):
            with self.subTest(client_id=client_id), self.assertRaises(ValueError):
                client.new_order(symbol="BTCUSDT", type="MARKET", newClientOrderId=client_id)
        with self.assertRaises(ValueError):
            client.new_order(symbol="BTCUSDT", type="STOP_MARKET", newClientOrderId="s-1")
        for args in ({}, {"client_id": "x", "order_id": 1}, {"order_id": 0},
                     {"order_id": "abc"}, {"order_id": True}, {"order_id": 1.1}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                client.query_order("BTCUSDT", **args)
        self.assertEqual(fake.calls, [])

    def test_close_all_algo_rejects_incompatible_fields_and_old_stop_price(self):
        fake = FakeTransport()
        client = self.client(fake)
        base = dict(symbol="BTCUSDT", type="STOP_MARKET", clientAlgoId="s-1", closePosition=True)
        for extra in ({"quantity": "0.1"}, {"reduceOnly": False}, {"stopPrice": "100"},
                      {"algoType": "OTHER"}, {"type": "LIMIT"}):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                client.new_algo_order(**{**base, **extra})
        self.assertEqual(fake.calls, [])

    def test_algo_confirmation_timeout_stays_local_and_cannot_extend_default(self):
        transport = FakeTransport()
        client = self.client(transport)
        client.query_algo_order("stop-001", timeout=0.45)
        self.assertEqual(transport.calls[0][4], 0.45)
        self.assertNotIn("timeout", parameters(transport.calls[0]))
        for invalid in (0, -1, float("nan"), float("inf"), True, 30):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                client.query_algo_order("stop-001", timeout=invalid)
        self.assertEqual(len(transport.calls), 1)

    def test_input_limits_fail_locally(self):
        fake = FakeTransport()
        client = self.client(fake)
        callbacks = [
            lambda: client.depth("BTCUSDT", 20.0),
            lambda: client.depth("BTCUSDT", 6),
            lambda: client.set_leverage("BTCUSDT", 0),
            lambda: client.set_leverage("BTCUSDT", True),
            lambda: client.set_leverage("BTCUSDT", 126),
            lambda: client.set_margin_type("BTCUSDT", "cross"),
            lambda: client.klines("BTCUSDT", limit=1501),
            lambda: client.klines("BTCUSDT", interval="2m"),
            lambda: client.klines("BTCUSDT", start_time=5, end_time=1),
            lambda: client.user_trades("BTCUSDT", start_time=1, from_id=1),
            lambda: client.user_trades("BTCUSDT", limit=1001),
            lambda: client.income("BTCUSDT", start_time=-1),
            lambda: client.income("BTCUSDT", limit=0),
            lambda: client.ticker(" BTCUSDT"),
        ]
        for callback in callbacks:
            with self.assertRaises(ValueError):
                callback()
        self.assertEqual(fake.calls, [])

    def test_write_timeouts_and_exchange_uncertainty_are_not_retried(self):
        failures = [
            TimeoutError("fixture-secret leaked https://example.invalid?signature=secret"),
            URLError("fixture-key"),
            (500, {}, {"code": -1000, "msg": "fixture-secret"}),
            (503, {}, b"unavailable"),
            (408, {}, {}),
            (400, {}, {"code": -1006}),
            (200, {}, {"code": -1007}),
        ]
        for failure in failures:
            with self.subTest(failure=type(failure).__name__):
                fake = FakeTransport(failure)
                with self.assertRaises(ExchangeError) as caught:
                    self.client(fake).new_order(symbol="BTCUSDT", side="BUY", type="MARKET",
                                                quantity="0.1", newClientOrderId="e-1")
                self.assertTrue(caught.exception.ambiguous)
                self.assertEqual(len(fake.calls), 1)
                self.assertNotIn("fixture-secret", str(caught.exception))
                self.assertNotIn("fixture-key", str(caught.exception))
                self.assertNotIn("signature=", str(caught.exception))

    def test_read_failure_is_not_ambiguous_or_retried(self):
        for response in (TimeoutError("secret"), (503, {}, {}), (400, {}, {"code": -1007})):
            fake = FakeTransport(response)
            with self.assertRaises(ExchangeError) as caught:
                self.client(fake).account()
            self.assertFalse(caught.exception.ambiguous)
            self.assertEqual(len(fake.calls), 1)

    def test_definite_exchange_rejection_has_safe_structured_error(self):
        fake = FakeTransport((400, {}, {"code": -2010, "msg": "fixture-secret fixture-key"}))
        with self.assertRaises(ExchangeError) as caught:
            self.client(fake).cancel_order("BTCUSDT", "entry-1")
        error = caught.exception
        self.assertEqual(error.code, -2010)
        self.assertEqual(error.status, 400)
        self.assertFalse(error.ambiguous)
        self.assertIsNone(error.retry_after)
        self.assertEqual(error.sanitized_message, "Testnet request rejected")
        self.assertNotIn("fixture-", repr(error))

    def test_authentication_error_does_not_echo_remote_message(self):
        for status, code in ((401, None), (403, -2015), (400, -1022)):
            fake = FakeTransport((status, {}, {"code": code, "msg": "fixture-secret"}))
            with self.assertRaises(ExchangeError) as caught:
                self.client(fake).account()
            self.assertIn("authentication", caught.exception.sanitized_message)
            self.assertNotIn("fixture-secret", repr(caught.exception))

    def test_rate_limits_fail_closed_and_parse_retry_after(self):
        cases = [(429, {"Retry-After": "15"}, 15),
                 (418, {"retry-after": "Tue, 14 Nov 2023 22:13:30 GMT"}, 10),
                 (429, {"Retry-After": "NaN"}, 60),
                 (418, {"Retry-After": "invalid"}, 120)]
        for status, headers, delay in cases:
            with self.subTest(status=status, headers=headers):
                fake = FakeTransport((status, headers, {"code": -1003, "msg": "secret"}))
                with self.assertRaises(ExchangeError) as caught:
                    self.client(fake, lambda: 1700000000).set_leverage("BTCUSDT", 2)
                self.assertEqual(caught.exception.retry_after, delay)
                self.assertFalse(caught.exception.ambiguous)
                self.assertEqual(len(fake.calls), 1)

    def test_oversized_rate_limit_body_preserves_retry_after(self):
        fake = FakeTransport((429, {"Retry-After": "60"}, b"oversized"))
        with patch.object(binance_testnet, "MAX_RESPONSE_BYTES", 4):
            with self.assertRaises(ExchangeError) as caught:
                self.client(fake).set_leverage("BTCUSDT", 2)
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(caught.exception.retry_after, 60)
        self.assertFalse(caught.exception.ambiguous)

    def test_rate_limit_blocks_every_endpoint_in_memory_until_deadline(self):
        now = [1700000000.0]
        fake = FakeTransport((429, {"Retry-After": "10"}, {"code": -1003}), (200, {}, {}))
        client = self.client(fake, lambda: now[0])
        with self.assertRaises(ExchangeError):
            client.set_leverage("BTCUSDT", 2)
        now[0] += 4
        for call in (client.ping, client.account, lambda: client.set_leverage("BTCUSDT", 2)):
            with self.assertRaises(ExchangeError) as caught:
                call()
            self.assertEqual(caught.exception.code, "RATE_LIMIT_COOLDOWN")
            self.assertEqual(caught.exception.status, 429)
            self.assertEqual(caught.exception.retry_after, 6)
            self.assertFalse(caught.exception.ambiguous)
        self.assertEqual(len(fake.calls), 1)
        now[0] += 6
        self.assertEqual(client.ping(), {})
        self.assertEqual(len(fake.calls), 2)

    def test_missing_retry_after_uses_conservative_per_status_defaults(self):
        for status, expected in ((429, 60), (418, 120)):
            fake = FakeTransport((status, {}, {"code": -1003}))
            client = self.client(fake)
            with self.assertRaises(ExchangeError) as caught:
                client.ping()
            self.assertEqual(caught.exception.retry_after, expected)
            with self.assertRaises(ExchangeError) as caught:
                client.account()
            self.assertEqual(caught.exception.retry_after, expected)
            self.assertEqual(len(fake.calls), 1)

    def test_persistent_cooldown_survives_restart_without_secrets(self):
        with TemporaryDirectory() as directory:
            state_path = Path(directory)/"nested"/"testnet_cooldown.json"
            now = [1700000000.0]
            first = FakeTransport((418, {"Retry-After": "30"}, {"code": -1003}))
            client = BinanceTestnet("fixture-key", "fixture-secret", first,
                                    lambda: now[0], cooldown_path=state_path)
            with self.assertRaises(ExchangeError):
                client.account()
            state = json.loads(state_path.read_text())
            self.assertEqual(state, {"host": "demo-fapi.binance.com", "status": 418,
                                     "retry_at": 1700000030.0})
            self.assertEqual(state_path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn("fixture", state_path.read_text())
            self.assertNotIn("signature", state_path.read_text())
            now[0] += 5
            second = FakeTransport()
            restarted = BinanceTestnet("fixture-key", "fixture-secret", second,
                                       lambda: now[0], cooldown_path=state_path)
            with self.assertRaises(ExchangeError) as caught:
                restarted.ping()
            self.assertEqual(caught.exception.retry_after, 25)
            self.assertEqual(second.calls, [])
            now[0] += 25
            restarted.ping()
            self.assertEqual(len(second.calls), 1)

    def test_existing_instance_reads_another_instances_cooldown(self):
        with TemporaryDirectory() as directory:
            state_path = Path(directory)/"cooldown.json"
            fake = FakeTransport()
            client = BinanceTestnet("fixture-key", "fixture-secret", fake,
                                    lambda: 1000, cooldown_path=state_path)
            state_path.write_text(json.dumps({"host": "demo-fapi.binance.com",
                                              "status": 429, "retry_at": 1050}))
            with self.assertRaises(ExchangeError) as caught:
                client.account()
            self.assertEqual(caught.exception.retry_after, 50)
            self.assertEqual(fake.calls, [])

    def test_bad_cooldown_state_fails_closed_without_transport(self):
        invalid = ["not-json", json.dumps({"host": "fapi.binance.com", "status": 429, "retry_at": 1}),
                   json.dumps({"host": "demo-fapi.binance.com", "status": 500, "retry_at": 1}),
                   json.dumps({"host": "demo-fapi.binance.com", "status": 429, "retry_at": "10"}),
                   json.dumps({"host": "demo-fapi.binance.com", "status": 429, "retry_at": float("inf")})]
        with TemporaryDirectory() as directory:
            state_path = Path(directory)/"cooldown.json"
            fake = FakeTransport()
            for data in invalid:
                state_path.write_text(data)
                with self.subTest(data=data), self.assertRaises(ExchangeError) as caught:
                    BinanceTestnet("fixture-key", "fixture-secret", fake, cooldown_path=state_path)
                self.assertEqual(caught.exception.code, "COOLDOWN_STATE_INVALID")
            self.assertEqual(fake.calls, [])

    def test_persistence_failure_still_blocks_instance_in_memory(self):
        with TemporaryDirectory() as directory:
            fake = FakeTransport((429, {}, {"code": -1003}))
            client = BinanceTestnet("fixture-key", "fixture-secret", fake, lambda: 1000,
                                    cooldown_path=Path(directory)/"cooldown.json")
            with patch.object(binance_testnet.os, "replace", side_effect=OSError("fixture-secret")):
                with self.assertRaises(ExchangeError) as caught:
                    client.ping()
            self.assertEqual(caught.exception.code, "COOLDOWN_PERSIST_FAILED")
            self.assertNotIn("fixture-secret", str(caught.exception))
            with self.assertRaises(ExchangeError) as caught:
                client.ping()
            self.assertEqual(caught.exception.retry_after, 60)
            self.assertEqual(len(fake.calls), 1)
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_refused_redirect_never_reaches_second_request(self):
        for status in (301, 302, 303, 307, 308):
            fake = FakeTransport((status, {"Location": "https://fapi.binance.com"}, b""))
            with self.assertRaises(ExchangeError) as caught:
                self.client(fake).set_leverage("BTCUSDT", 2)
            self.assertEqual(caught.exception.code, "REDIRECT_REFUSED")
            self.assertTrue(caught.exception.ambiguous)
            self.assertEqual(len(fake.calls), 1)

    def test_bad_success_response_is_unknown_for_write(self):
        for payload in (b"not-json fixture-secret", b"\xff", "null", "[] extra", b"true", None):
            fake = FakeTransport((200, {}, payload))
            with self.assertRaises(ExchangeError) as caught:
                self.client(fake).set_leverage("BTCUSDT", 2)
            self.assertEqual(caught.exception.code, "INVALID_RESPONSE")
            self.assertTrue(caught.exception.ambiguous)
            self.assertNotIn("fixture-secret", str(caught.exception))
        with patch.object(binance_testnet, "MAX_RESPONSE_BYTES", 4):
            with self.assertRaises(ExchangeError) as caught:
                self.client(FakeTransport((200, {}, b"12345"))).set_leverage("BTCUSDT", 2)
        self.assertTrue(caught.exception.ambiguous)

    def test_traceback_does_not_include_transport_exception_contents(self):
        fake = FakeTransport(URLError("private-key https://host.invalid?signature=private-secret"))
        try:
            self.client(fake).account()
        except ExchangeError:
            output = traceback.format_exc()
        else:
            self.fail("Expected error")
        self.assertNotIn("private-secret", output)
        self.assertNotIn("private-key", output)
        self.assertNotIn("host.invalid", output)

    def test_native_transport_verifies_tls_bounds_reads_and_refuses_redirect(self):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.status = 200
        response.headers = {"Content-Type": "application/json"}
        response.read.return_value = b"{}"
        opener = Mock()
        opener.open.return_value = response
        with patch.object(binance_testnet, "build_opener", return_value=opener) as build:
            result = binance_testnet._http_transport(
                "GET", "https://demo-fapi.binance.com/fapi/v1/time", {}, None, 15)
        self.assertEqual(result[0], 200)
        handlers = build.call_args.args
        redirect = next(h for h in handlers if isinstance(h, binance_testnet._NoRedirect))
        self.assertIsNone(redirect.redirect_request(None, None, 302, "moved", {}, "https://fapi.binance.com"))
        https = next(h for h in handlers if isinstance(h, binance_testnet.HTTPSHandler))
        self.assertEqual(https._context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(https._context.check_hostname)
        response.read.assert_called_once_with(binance_testnet.MAX_RESPONSE_BYTES + 1)
        opener.open.assert_called_once()
        self.assertEqual(opener.open.call_args.kwargs["timeout"], 15)

    def test_native_transport_never_opens_disallowed_origin(self):
        with patch.object(binance_testnet, "build_opener") as build:
            for url in ("https://fapi.binance.com/fapi/v1/order", "http://demo-fapi.binance.com",
                        "https://demo-fapi.binance.com:443", "https://key@demo-fapi.binance.com"):
                with self.subTest(url=url), self.assertRaises(ValueError):
                    binance_testnet._http_transport("POST", url, {}, b"", 15)
        build.assert_not_called()

    def test_native_transport_returns_http_error_without_raising_sensitive_url(self):
        error = HTTPError("https://demo-fapi.binance.com/fapi/v1/order?signature=private",
                          302, "private", {"Location": "https://fapi.binance.com"}, io.BytesIO(b"{}"))
        opener = Mock()
        opener.open.side_effect = error
        with patch.object(binance_testnet, "build_opener", return_value=opener):
            result = binance_testnet._http_transport(
                "GET", "https://demo-fapi.binance.com/fapi/v1/order", {}, None, 15)
        self.assertEqual(result, (302, {"Location": "https://fapi.binance.com"}, b"{}"))
        opener.open.assert_called_once()


if __name__ == "__main__":
    unittest.main()
