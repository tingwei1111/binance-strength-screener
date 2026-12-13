"""Small, testnet-only Binance USD-M adapter with no automatic write retries.

The transport seam is ``transport(method, url, headers, body, timeout)`` and
returns ``(http_status, response_headers, bytes_or_json)``.  It exists for offline
tests; normal callers use the TLS-validating, redirect-refusing urllib transport.
``clock`` returns Unix seconds.  All exchange responses retain their official
field names (in particular ``algoStatus`` and ``actualOrderId``).

Official references checked 2026-10-27:
https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import re
import ssl
import tempfile
import time
from datetime import timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener


TESTNET_BASE_URL = "https://demo-fapi.binance.com"
TIMEOUT_SECONDS = 15.0
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
CLIENT_ID_PATTERN = re.compile(r"^[.A-Z:/a-z0-9_-]{1,36}$")

# The bool states whether HMAC authentication is mandatory. No generic path,
# custom base URL, mainnet switch, redirects, batch orders or transfers exist.
_ENDPOINTS = {
    ("GET", "/fapi/v1/ping"): False,
    ("GET", "/fapi/v1/time"): False,
    ("GET", "/fapi/v1/exchangeInfo"): False,
    ("GET", "/fapi/v1/ticker/bookTicker"): False,
    ("GET", "/fapi/v1/depth"): False,
    ("GET", "/fapi/v1/premiumIndex"): False,
    ("GET", "/fapi/v1/klines"): False,
    ("GET", "/fapi/v3/account"): True,
    ("GET", "/fapi/v1/accountConfig"): True,
    ("GET", "/fapi/v3/positionRisk"): True,
    ("GET", "/fapi/v1/positionSide/dual"): True,
    ("GET", "/fapi/v1/openOrders"): True,
    ("GET", "/fapi/v1/openAlgoOrders"): True,
    ("GET", "/fapi/v1/userTrades"): True,
    ("GET", "/fapi/v1/income"): True,
    ("POST", "/fapi/v1/leverage"): True,
    ("POST", "/fapi/v1/marginType"): True,
    ("POST", "/fapi/v1/order"): True,
    ("GET", "/fapi/v1/order"): True,
    ("DELETE", "/fapi/v1/order"): True,
    ("POST", "/fapi/v1/algoOrder"): True,
    ("GET", "/fapi/v1/algoOrder"): True,
    ("DELETE", "/fapi/v1/algoOrder"): True,
}


class ExchangeError(RuntimeError):
    """Safe-to-log exchange failure; no response body, URL, or credentials."""

    def __init__(self, sanitized_message: str, *, code: int | str | None = None,
                 status: int | None = None, ambiguous: bool = False,
                 retry_after: float | None = None) -> None:
        self.code = code
        self.status = status
        self.ambiguous = ambiguous
        self.retry_after = retry_after
        self.sanitized_message = sanitized_message
        suffix = f" (status={status}, code={code}, ambiguous={ambiguous})"
        super().__init__(sanitized_message + suffix)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _http_transport(method: str, url: str, headers: dict[str, str],
                    body: bytes | None, timeout: float) -> tuple[int, dict, bytes]:
    # Verify before constructing a request so credentials cannot be redirected.
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname != "demo-fapi.binance.com"
            or parsed.port is not None or parsed.username or parsed.password):
        raise ValueError("Only the Binance USD-M testnet origin is allowed")
    try:
        import certifi
    except ImportError:
        context = ssl.create_default_context()
    else:
        context = ssl.create_default_context(cafile=certifi.where())
    opener = build_opener(_NoRedirect(), HTTPSHandler(context=context))
    request = Request(url, data=body, headers=headers, method=method)
    try:
        response = opener.open(request, timeout=timeout)
    except HTTPError as error:
        # HTTP errors, including refused redirects, have a response body. Never
        # expose HTTPError itself, since its repr contains the signed URL.
        with error:
            payload = error.read(MAX_RESPONSE_BYTES + 1)
            return error.code, dict(error.headers or {}), payload
    with response:
        payload = response.read(MAX_RESPONSE_BYTES + 1)
        return response.status, dict(response.headers), payload


def _scalar(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Request numbers must be finite")
        return format(value, "f")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Request numbers must be finite")
    if not isinstance(value, (str, int, float)):
        raise ValueError("Request parameters must be scalar")
    return str(value)


def _client_id(value: Any) -> str:
    if not isinstance(value, str) or not CLIENT_ID_PATTERN.fullmatch(value):
        raise ValueError("An explicit valid client order ID is required")
    return value


def _symbol(value: Any) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError("A nonempty symbol is required")
    return value


def _integer(value: Any, minimum: int = 0, maximum: int | None = None) -> int:
    if (isinstance(value, bool) or not isinstance(value, int)
            or value < minimum or (maximum is not None and value > maximum)):
        raise ValueError("Request integer is outside its allowed range")
    return value


class BinanceTestnet:
    """Adapter for virtual-fund USD-M testnet accounts only.

    Merely constructing the adapter makes no network request. Callers persist
    order intent and client IDs before invoking any write, then query ambiguous
    results instead of submitting the same intent again. Rate-limit cooldowns
    apply in memory and can be persisted through the optional ``cooldown_path``;
    that file contains only the fixed host, HTTP status, and retry deadline.
    """

    def __init__(self, api_key: str | None = None, api_secret: str | None = None,
                 transport: Callable | None = None,
                 clock: Callable[[], float] | None = None,
                 cooldown_path: str | Path | None = None) -> None:
        self._api_key = (os.environ.get("BINANCE_TESTNET_API_KEY", "")
                         if api_key is None else api_key)
        self._api_secret = (os.environ.get("BINANCE_TESTNET_API_SECRET", "")
                            if api_secret is None else api_secret)
        self._transport = transport if transport is not None else _http_transport
        self._clock = clock if clock is not None else time.time
        self._offset_ms = 0
        self._cooldown_path = Path(cooldown_path) if cooldown_path is not None else None
        self._cooldown_until = 0.0
        self._cooldown_status = None
        self._load_cooldown()

    @property
    def credentials_configured(self) -> bool:
        return bool(self._api_key and self._api_secret)

    def _retry_after(self, headers: Mapping[str, Any]) -> float | None:
        value = next((str(v) for k, v in headers.items()
                      if str(k).lower() == "retry-after"), None)
        if value is None:
            return None
        try:
            seconds = float(value)
            return max(0.0, seconds) if math.isfinite(seconds) else None
        except ValueError:
            try:
                moment = parsedate_to_datetime(value)
                if moment.tzinfo is None:
                    moment = moment.replace(tzinfo=timezone.utc)
                return max(0.0, moment.timestamp() - self._clock())
            except (ValueError, TypeError, OverflowError):
                return None

    def _load_cooldown(self) -> None:
        if self._cooldown_path is None:
            return
        try:
            if self._cooldown_path.is_symlink():
                raise ValueError("invalid state file")
            if not self._cooldown_path.exists():
                return
            with self._cooldown_path.open("rb") as handle:
                raw = handle.read(4097)
            if len(raw) > 4096:
                raise ValueError("invalid state size")
            state = json.loads(raw)
            if (not isinstance(state, dict) or set(state) != {"host", "status", "retry_at"}
                    or state["host"] != "demo-fapi.binance.com"
                    or type(state["status"]) is not int or state["status"] not in {418, 429}
                    or type(state["retry_at"]) not in {int, float}
                    or not math.isfinite(state["retry_at"]) or state["retry_at"] < 0):
                raise ValueError("invalid state fields")
            if state["retry_at"] > self._cooldown_until:
                self._cooldown_until = float(state["retry_at"])
                self._cooldown_status = state["status"]
        except Exception:
            raise ExchangeError("Testnet cooldown state is unreadable or invalid; requests blocked",
                                code="COOLDOWN_STATE_INVALID") from None

    def _check_cooldown(self) -> None:
        # Reload atomically published state so another instance's limit is also
        # respected. Never sleep or retry from inside the adapter.
        self._load_cooldown()
        if self._cooldown_until <= 0:
            return
        remaining = self._cooldown_until - self._clock()
        if remaining > 0:
            raise ExchangeError("Testnet cooldown active; requests blocked until Retry-After",
                                code="RATE_LIMIT_COOLDOWN", status=self._cooldown_status,
                                retry_after=remaining)

    def _start_cooldown(self, status: int, delay: float | None) -> float:
        if delay is None:
            delay = 120.0 if status == 418 else 60.0
        self._load_cooldown()
        now = self._clock()
        retry_at = now + delay
        if retry_at >= self._cooldown_until:
            self._cooldown_until = retry_at
            self._cooldown_status = status
        if self._cooldown_path is not None:
            temporary = None
            try:
                destination = self._cooldown_path
                destination.parent.mkdir(parents=True, exist_ok=True)
                if destination.is_symlink():
                    raise ValueError("invalid state file")
                state = {"host": "demo-fapi.binance.com", "status": self._cooldown_status,
                         "retry_at": self._cooldown_until}
                fd, temporary = tempfile.mkstemp(prefix=".testnet-cooldown-", dir=destination.parent)
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    json.dump(state, handle, separators=(",", ":"), allow_nan=False)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, destination)
                temporary = None
            except Exception:
                raise ExchangeError("Testnet cooldown could not be persisted; requests blocked",
                                    code="COOLDOWN_PERSIST_FAILED", status=status,
                                    retry_after=max(0.0, self._cooldown_until-now)) from None
            finally:
                if temporary is not None:
                    try:
                        os.unlink(temporary)
                    except OSError:
                        pass
        return max(0.0, self._cooldown_until-now)

    def request(self, method: str, path: str, params: Mapping | None = None,
                signed: bool = False, *, timeout: float = TIMEOUT_SECONDS) -> dict | list:
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not 0 < timeout <= TIMEOUT_SECONDS):
            raise ValueError("Invalid testnet request timeout")
        method = method.upper()
        expected_signed = _ENDPOINTS.get((method, path))
        if expected_signed is None:
            raise ValueError("Unsupported testnet endpoint or method")
        if not isinstance(signed, bool) or signed != expected_signed:
            raise ValueError("Authentication mode does not match endpoint")
        self._check_cooldown()
        if params is not None and not isinstance(params, Mapping):
            raise ValueError("Request parameters must be a mapping")
        parameters: dict[str, str] = {}
        for key, value in (params or {}).items():
            if not isinstance(key, str) or key.lower() in {
                "signature", "timestamp", "apikey", "api_key", "secret", "api_secret"
            }:
                raise ValueError("Reserved or invalid request parameter")
            if value is not None:
                parameters[key] = _scalar(value)
        headers = {"Accept": "application/json", "User-Agent": "top50-testnet/1"}
        if signed:
            if not self.credentials_configured:
                raise ExchangeError("Testnet credentials are not configured",
                                    code="CREDENTIALS_MISSING")
            if (not isinstance(self._api_key, str)
                    or not isinstance(self._api_secret, str)
                    or any(c.isspace() for c in self._api_key)):
                raise ExchangeError("Testnet credentials are invalid",
                                    code="CREDENTIALS_INVALID")
            try:
                window = int(parameters.get("recvWindow", "5000"))
            except ValueError:
                raise ValueError("recvWindow must be an integer") from None
            if window < 1 or window > 5000:
                raise ValueError("recvWindow must be between 1 and 5000 ms")
            parameters["recvWindow"] = str(window)
            parameters["timestamp"] = str(int(self._clock() * 1000) + self._offset_ms)
            headers["X-MBX-APIKEY"] = self._api_key
        encoded = urlencode(parameters)
        if signed:
            signature = hmac.new(self._api_secret.encode("utf-8"),
                                 encoded.encode("utf-8"), hashlib.sha256).hexdigest()
            encoded += "&signature=" + signature
        url = TESTNET_BASE_URL + path
        body = None
        if method == "POST":
            body = encoded.encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif encoded:
            url += "?" + encoded
        # Retain the literal check even if an application accidentally mutates
        # TESTNET_BASE_URL. The transport seam cannot turn this into mainnet.
        parsed = urlsplit(url)
        if (parsed.scheme != "https" or parsed.netloc != "demo-fapi.binance.com"):
            raise ValueError("Only the Binance USD-M testnet origin is allowed")
        writes = method != "GET"
        try:
            status, response_headers, payload = self._transport(
                method, url, headers, body, timeout)
        except Exception:
            # Connection errors may carry URLs or echo credentials. Do not keep
            # their text or chain in a printed traceback. Never retry here.
            raise ExchangeError("Testnet transport failed; reconcile before retry",
                                code="TRANSPORT_ERROR", ambiguous=writes) from None
        if not isinstance(status, int) or not isinstance(response_headers, Mapping):
            raise ExchangeError("Invalid testnet transport response",
                                code="INVALID_RESPONSE", ambiguous=writes)
        if 300 <= status < 400:
            raise ExchangeError("Testnet redirect refused", code="REDIRECT_REFUSED",
                                status=status, ambiguous=writes)
        if path == "/fapi/v1/ping" and 200 <= status < 300 and payload in (b"", ""):
            return {}
        if isinstance(payload, bytes):
            if len(payload) > MAX_RESPONSE_BYTES:
                if 200 <= status < 300:
                    raise ExchangeError("Testnet response exceeds size limit",
                                        code="INVALID_RESPONSE", status=status,
                                        ambiguous=writes)
                # Preserve an HTTP rate-limit/5xx classification even when its
                # body is oversized. The body and any remote message are ignored.
                payload = None
            else:
                try:
                    payload = payload.decode("utf-8")
                except UnicodeDecodeError:
                    payload = None
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (ValueError, RecursionError):
                payload = None
        raw_code = payload.get("code") if isinstance(payload, dict) else None
        try:
            code = int(raw_code) if raw_code is not None else None
        except (ValueError, TypeError, OverflowError):
            code = None
        if not 200 <= status < 300 or (code is not None and code < 0):
            # A specific exchange timeout can use HTTP 4xx. All 5xx write
            # failures are conservatively unknown; consumers must query first.
            ambiguous = writes and (status >= 500 or status == 408 or code in {-1006, -1007})
            retry_after = self._retry_after(response_headers)
            if status in {418, 429}:
                message = "Testnet rate limited; stop and respect Retry-After"
                retry_after = self._start_cooldown(status, retry_after)
            elif status in {401, 403} or code in {-2014, -2015, -1022}:
                message = "Testnet authentication or permission rejected"
            else:
                message = "Testnet request rejected"
            raise ExchangeError(message, code=code, status=status,
                                ambiguous=ambiguous,
                                retry_after=retry_after)
        if not isinstance(payload, (dict, list)):
            raise ExchangeError("Invalid testnet JSON response",
                                code="INVALID_RESPONSE", status=status,
                                ambiguous=writes)
        return payload

    def sync_time(self) -> int:
        before = self._clock() * 1000
        result = self.request("GET", "/fapi/v1/time")
        after = self._clock() * 1000
        server_time = result.get("serverTime") if isinstance(result, dict) else None
        if (not isinstance(server_time, int) or isinstance(server_time, bool)
                or server_time <= 0 or after < before):
            raise ExchangeError("Invalid testnet server time", code="INVALID_RESPONSE")
        self._offset_ms = int(server_time - (before + after) / 2)
        return self._offset_ms

    def exchange_info(self) -> dict | list:
        return self.request("GET", "/fapi/v1/exchangeInfo")

    def ping(self) -> dict | list:
        return self.request("GET", "/fapi/v1/ping")

    def server_time(self) -> dict | list:
        return self.request("GET", "/fapi/v1/time")

    def ticker(self, symbol: str) -> dict | list:
        return self.request("GET", "/fapi/v1/ticker/bookTicker", {"symbol": _symbol(symbol)})

    def depth(self, symbol: str, limit: int = 20) -> dict | list:
        if (isinstance(limit, bool) or not isinstance(limit, int)
                or limit not in {5, 10, 20, 50, 100, 500, 1000}):
            raise ValueError("Unsupported depth limit")
        return self.request("GET", "/fapi/v1/depth", {"symbol": _symbol(symbol), "limit": limit})

    def mark_price(self, symbol: str) -> dict | list:
        return self.request("GET", "/fapi/v1/premiumIndex", {"symbol": _symbol(symbol)})

    def klines(self, symbol: str, interval: str = "1m",
               start_time: int | None = None, end_time: int | None = None,
               limit: int = 1000) -> dict | list:
        if interval not in {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h",
                            "6h", "8h", "12h", "1d", "3d", "1w", "1M"}:
            raise ValueError("Unsupported kline interval")
        params = {"symbol": _symbol(symbol), "interval": interval,
                  "limit": _integer(limit, 1, 1500)}
        if start_time is not None:
            params["startTime"] = _integer(start_time)
        if end_time is not None:
            params["endTime"] = _integer(end_time)
        if start_time is not None and end_time is not None and start_time > end_time:
            raise ValueError("Kline start time must not exceed end time")
        return self.request("GET", "/fapi/v1/klines", params)

    def account(self) -> dict | list:
        return self.request("GET", "/fapi/v3/account", signed=True)

    def account_config(self) -> dict | list:
        """Permissions and position/margin modes, absent from account V3."""
        return self.request("GET", "/fapi/v1/accountConfig", signed=True)

    def positions(self, symbol: str | None = None) -> dict | list:
        return self.request("GET", "/fapi/v3/positionRisk",
                            {"symbol": _symbol(symbol)} if symbol is not None else {}, signed=True)

    def position_mode(self) -> dict | list:
        return self.request("GET", "/fapi/v1/positionSide/dual", signed=True)

    def open_orders(self, symbol: str | None = None) -> dict | list:
        return self.request("GET", "/fapi/v1/openOrders",
                            {"symbol": _symbol(symbol)} if symbol is not None else {}, signed=True)

    def open_algo_orders(self, symbol: str | None = None) -> dict | list:
        return self.request("GET", "/fapi/v1/openAlgoOrders",
                            {"symbol": _symbol(symbol)} if symbol is not None else {}, signed=True)

    def user_trades(self, symbol: str, start_time: int | None = None,
                    from_id: int | None = None, limit: int = 1000) -> dict | list:
        if start_time is not None and from_id is not None:
            raise ValueError("from_id cannot be combined with start_time")
        params = {"symbol": _symbol(symbol), "limit": _integer(limit, 1, 1000)}
        if start_time is not None:
            params["startTime"] = _integer(start_time)
        if from_id is not None:
            params["fromId"] = _integer(from_id)
        return self.request("GET", "/fapi/v1/userTrades", params, signed=True)

    def income(self, symbol: str, start_time: int | None = None,
               income_type: str = "FUNDING_FEE", limit: int = 1000) -> dict | list:
        if not isinstance(income_type, str) or not income_type:
            raise ValueError("Income type must be nonempty")
        params = {"symbol": _symbol(symbol), "incomeType": income_type,
                  "limit": _integer(limit, 1, 1000)}
        if start_time is not None:
            params["startTime"] = _integer(start_time)
        return self.request("GET", "/fapi/v1/income", params, signed=True)

    def set_leverage(self, symbol: str, leverage: int) -> dict | list:
        if isinstance(leverage, bool) or not isinstance(leverage, int) or not 1 <= leverage <= 125:
            raise ValueError("Leverage must be an integer from 1 through 125")
        return self.request("POST", "/fapi/v1/leverage",
                            {"symbol": _symbol(symbol), "leverage": leverage}, signed=True)

    def set_margin_type(self, symbol: str, margin_type: str = "ISOLATED") -> dict | list:
        if margin_type not in {"ISOLATED", "CROSSED"}:
            raise ValueError("Unsupported margin type")
        return self.request("POST", "/fapi/v1/marginType",
                            {"symbol": _symbol(symbol), "marginType": margin_type}, signed=True)

    def new_order(self, **params: Any) -> dict | list:
        _client_id(params.get("newClientOrderId"))
        _symbol(params.get("symbol"))
        if params.get("type") not in {"LIMIT", "MARKET"}:
            raise ValueError("Use algoOrder for conditional orders")
        return self.request("POST", "/fapi/v1/order", params, signed=True)

    def query_order(self, symbol: str, client_id: str | None = None,
                    order_id: int | str | None = None) -> dict | list:
        if (client_id is None) == (order_id is None):
            raise ValueError("Specify exactly one client ID or order ID")
        params = {"symbol": _symbol(symbol)}
        if client_id is not None:
            params["origClientOrderId"] = _client_id(client_id)
        else:
            # Algo responses may encode actualOrderId as a decimal string.
            if isinstance(order_id, str) and order_id.isascii() and order_id.isdigit():
                order_id = int(order_id)
            params["orderId"] = _integer(order_id, 1)
        return self.request("GET", "/fapi/v1/order", params, signed=True)

    def cancel_order(self, symbol: str, client_id: str) -> dict | list:
        return self.request("DELETE", "/fapi/v1/order",
                            {"symbol": _symbol(symbol), "origClientOrderId": _client_id(client_id)}, signed=True)

    def new_algo_order(self, **params: Any) -> dict | list:
        _client_id(params.get("clientAlgoId"))
        _symbol(params.get("symbol"))
        if params.get("type") not in {"STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT", "TRAILING_STOP_MARKET"}:
            raise ValueError("Unsupported conditional order type")
        if params.get("algoType", "CONDITIONAL") != "CONDITIONAL":
            raise ValueError("Only CONDITIONAL algo orders are supported")
        if "stopPrice" in params:
            raise ValueError("Use triggerPrice for algo orders")
        if params.get("closePosition") in {True, "true"} and (
                params.get("quantity") is not None or params.get("reduceOnly") is not None):
            raise ValueError("closePosition cannot be combined with quantity or reduceOnly")
        return self.request("POST", "/fapi/v1/algoOrder",
                            {"algoType": "CONDITIONAL", **params}, signed=True)

    def query_algo_order(self, client_algo_id: str, *, timeout: float | None = None) -> dict | list:
        # The mainnet adapter reuses this method with its own request signature.
        options = {} if timeout is None else {"timeout": timeout}
        return self.request("GET", "/fapi/v1/algoOrder",
                            {"clientAlgoId": _client_id(client_algo_id)}, signed=True, **options)

    def cancel_algo_order(self, client_algo_id: str) -> dict | list:
        return self.request("DELETE", "/fapi/v1/algoOrder",
                            {"clientAlgoId": _client_id(client_algo_id)}, signed=True)
