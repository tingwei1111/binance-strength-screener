#!/usr/bin/env python3
"""Send the latest Binance strength Top 50 through Telegram Bot API."""

from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import math
import mimetypes
import ssl
import sys
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import certifi

from pipeline_utils import atomic_write_json, parse_utc


DEFAULT_CONFIG = Path(__file__).with_name(".telegram_config.json")
DEFAULT_RANKING = Path(__file__).with_name("data") / "binance_strength_ranking.csv"
DEFAULT_METADATA = Path(__file__).with_name("data") / "binance_strength_ranking.json"
DEFAULT_DERIVATIVES = Path(__file__).with_name("data") / "binance_derivatives_top50.json"
DEFAULT_RESEARCH_STATUS = Path(__file__).with_name("data") / "research_update_status.json"
DEFAULT_PENDING = Path(__file__).with_name("data") / "pending_execution.json"
DEFAULT_PRE_BREAKOUT = Path(__file__).with_name("data") / "binance_pre_breakout_watchlist.json"
DEFAULT_STATE = Path(__file__).with_name("data") / "telegram_delivery_state.json"
MAX_TELEGRAM_TEXT = 4096
SAFE_MESSAGE_SIZE = 3800
TAIPEI = ZoneInfo("Asia/Taipei")

PORTFOLIO_REASON_LABELS = {
    "PORTFOLIO_SINGLE_SYMBOL_CAP": "單幣上限",
    "PORTFOLIO_GROSS_CAP": "總名目上限",
    "PORTFOLIO_CORRELATION_CAP": "相關群組上限",
    "PORTFOLIO_BTC_BETA_CAP": "BTC beta 上限",
}


class TelegramError(RuntimeError):
    pass


class TelegramClient:
    def __init__(self, token: str) -> None:
        self.token = token.strip()
        if ":" not in self.token or len(self.token) < 20:
            raise TelegramError("Bot Token 格式無效")
        self.context = ssl.create_default_context(cafile=certifi.where())

    def call(self, method: str, payload: dict[str, Any] | None = None) -> Any:
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        body = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "binance-strength-telegram/1.0"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=30, context=self.context) as response:
                result = json.load(response)
        except urllib.error.HTTPError as exc:
            try:
                error = json.loads(exc.read().decode("utf-8"))
                description = error.get("description", "unknown Telegram API error")
            except Exception:
                description = "unknown Telegram API error"
            raise TelegramError(f"Telegram API HTTP {exc.code}: {description}") from None
        except urllib.error.URLError as exc:
            raise TelegramError(f"Telegram 網路連線失敗：{exc.reason}") from None
        if not result.get("ok"):
            raise TelegramError(f"Telegram API 拒絕請求：{result.get('description', 'unknown error')}")
        return result.get("result")

    def get_me(self) -> dict[str, Any]:
        return self.call("getMe")

    def get_updates(self) -> list[dict[str, Any]]:
        return self.call("getUpdates", {"timeout": 0, "allowed_updates": ["message", "channel_post"]})

    def send_html(self, chat_id: str | int, text: str) -> dict[str, Any]:
        if not 1 <= len(text) <= MAX_TELEGRAM_TEXT:
            raise TelegramError(f"訊息長度 {len(text)} 超出 Telegram 限制")
        return self.call(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "HTML",
                "link_preview_options": {"is_disabled": True},
            },
        )

    def send_document(
        self,
        chat_id: str | int,
        document: Path,
        *,
        caption: str | None = None,
    ) -> dict[str, Any]:
        """Upload one local file through Telegram's multipart Bot API."""
        if not document.is_file():
            raise TelegramError(f"找不到要傳送的檔案：{document}")
        payload = document.read_bytes()
        boundary = f"----binance-strength-{uuid.uuid4().hex}"
        chunks: list[bytes] = []

        def add_field(name: str, value: str) -> None:
            chunks.extend([
                f"--{boundary}\r\n".encode(),
                f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode(),
                value.encode("utf-8"),
                b"\r\n",
            ])

        add_field("chat_id", str(chat_id))
        if caption:
            add_field("caption", caption)
        content_type = mimetypes.guess_type(document.name)[0] or "application/octet-stream"
        chunks.extend([
            f"--{boundary}\r\n".encode(),
            (
                f'Content-Disposition: form-data; name="document"; '
                f'filename="{document.name}"\r\n'
            ).encode(),
            f"Content-Type: {content_type}\r\n\r\n".encode(),
            payload,
            b"\r\n",
            f"--{boundary}--\r\n".encode(),
        ])
        body = b"".join(chunks)
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{self.token}/sendDocument",
            data=body,
            headers={
                "Content-Type": f"multipart/form-data; boundary={boundary}",
                "Content-Length": str(len(body)),
                "User-Agent": "binance-strength-telegram/1.0",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=30, context=self.context) as response:
                result = json.load(response)
        except urllib.error.HTTPError as exc:
            try:
                error = json.loads(exc.read().decode("utf-8"))
                description = error.get("description", "unknown Telegram API error")
            except Exception:
                description = "unknown Telegram API error"
            raise TelegramError(f"Telegram API HTTP {exc.code}: {description}") from None
        except urllib.error.URLError as exc:
            raise TelegramError(f"Telegram 網路連線失敗：{exc.reason}") from None
        if not result.get("ok"):
            raise TelegramError(
                f"Telegram API 拒絕請求：{result.get('description', 'unknown error')}"
            )
        return result.get("result") or {}


def read_config(path: Path = DEFAULT_CONFIG) -> dict[str, str]:
    if not path.exists():
        raise TelegramError(f"尚未設定 Telegram：請先執行 python3 setup_telegram.py")
    config = json.loads(path.read_text(encoding="utf-8"))
    token = str(config.get("bot_token", "")).strip()
    chat_id = str(config.get("chat_id", "")).strip()
    if not token or not chat_id:
        raise TelegramError(f"設定檔缺少 bot_token 或 chat_id：{path}")
    return {"bot_token": token, "chat_id": chat_id}


def number(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def signed(value: Any, digits: int = 1, suffix: str = "%") -> str:
    parsed = number(value)
    return "n/a" if parsed is None else f"{parsed:+.{digits}f}{suffix}"


def unsigned(value: Any, digits: int = 1, suffix: str = "") -> str:
    parsed = number(value)
    return "n/a" if parsed is None else f"{parsed:.{digits}f}{suffix}"


def true_value(value: Any) -> bool:
    return value is True or str(value).lower() == "true"


def local_time(value: Any) -> str:
    try:
        return parse_utc(str(value)).astimezone(TAIPEI).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return str(value or "unknown")


def risk_marker(row: dict[str, str]) -> str:
    funding = number(row.get("last_funding_rate_bps")) or 0.0
    premium = number(row.get("mark_index_premium_bps")) or 0.0
    spread = number(row.get("futures_spread_bps")) or 0.0
    adl = row.get("adl_risk", "").upper()
    hard_risk = bool(
        funding > 10.0
        or premium > 100.0
        or spread > 20.0
        or adl == "HIGH"
        or not true_value(row.get("liquidity_pass", "False"))
        or not true_value(row.get("contract_data_complete", "False"))
    )
    caution = bool(abs(funding) >= 5.0 or abs(premium) >= 50.0 or adl == "MIDDLE")
    return "🔴" if hard_risk else "🟡" if caution else ""


def portfolio_reason_text(value: Any) -> str:
    codes = [code for code in str(value or "").split("；") if code]
    return "、".join(PORTFOLIO_REASON_LABELS.get(code, code) for code in codes)


def load_ranking(
    ranking_path: Path,
    metadata_path: Path,
    limit: int,
    *,
    max_age_minutes: float = 30.0,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    if not ranking_path.exists() or not metadata_path.exists():
        raise TelegramError("找不到排名輸出；請先執行 rank_binance_strength.py")
    with ranking_path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))["metadata"]
    if len(rows) < limit:
        raise TelegramError(f"排名只有 {len(rows)} 筆，少於要求的 {limit} 筆")
    expected = list(range(1, len(rows) + 1))
    actual = [int(row["strength_rank"]) for row in rows]
    if actual != expected:
        raise TelegramError("strength_rank 不連續，拒絕發送可能損壞的排名")
    requested = int(metadata.get("requested_symbols") or 0)
    ranked = int(metadata.get("ranked_symbols") or 0)
    coverage = ranked / requested if requested else 0.0
    if ranked != len(rows) or coverage < 0.98:
        raise TelegramError(
            f"排名資料覆蓋率異常：{ranked}/{requested} ({coverage:.1%})，拒絕發送"
        )
    generated = parse_utc(str(metadata.get("generated_utc") or ""))
    age_minutes = (datetime.now(timezone.utc) - generated).total_seconds() / 60.0
    if age_minutes < -5.0 or age_minutes > max_age_minutes:
        raise TelegramError(
            f"排名產生時間距今 {age_minutes:.1f} 分鐘，超過允許的 {max_age_minutes:.0f} 分鐘"
        )
    signal_times = {row.get("signal_bar_close_utc") for row in rows}
    if signal_times != {metadata.get("signal_bar_close_utc")}:
        raise TelegramError("排名中的訊號 K 棒時間不一致，拒絕發送")
    required_contract_fields = {
        "spot_quote_volume_24h_usdt",
        "futures_quote_volume_24h_usdt",
        "futures_spread_bps",
        "mark_index_premium_bps",
        "last_funding_rate_bps",
        "funding_interval_hours",
        "adl_risk",
    }
    incomplete = [
        row["symbol"]
        for row in rows[:limit]
        if any(row.get(field, "") == "" for field in required_contract_fields)
    ]
    if incomplete:
        raise TelegramError(f"Top {limit} 合約風險資料不完整：{', '.join(incomplete[:8])}")
    return metadata, rows[:limit]


def load_derivative_enrichment(
    path: Path, signal_bar_close_utc: str
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    if not path.exists():
        return {}, {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    metadata = payload.get("metadata", {})
    if metadata.get("source_signal_bar_close_utc") != signal_bar_close_utc:
        raise TelegramError("合約 enrichment 與排名訊號時間不一致")
    rows = payload.get("symbols", [])
    return metadata, {str(row["symbol"]): row for row in rows}


def load_research_status(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    return payload if isinstance(payload, dict) else {}


def load_pending_execution(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise TelegramError(f"待確認執行狀態損壞：{path}: {exc}") from exc
    return payload if isinstance(payload, dict) else {}


def load_pre_breakout(path: Path, signal_bar_close_utc: str) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise TelegramError(f"爆發前觀察清單損壞：{path}: {exc}") from exc
    metadata = payload.get("metadata", {})
    if metadata.get("signal_bar_close_utc") != signal_bar_close_utc:
        raise TelegramError("爆發前觀察清單與排名訊號時間不一致")
    return payload if isinstance(payload, dict) else {}


def display_price(value: Any) -> str:
    parsed = number(value)
    return 'n/a' if parsed is None else f'{parsed:.8g}'


def build_watch_message(pre_breakout: dict[str, Any], pending: dict[str, Any],
                        *, observed_at: datetime | None = None) -> str:
    """Show only the matching execution plan; watchlist bands are not orders."""
    now = observed_at or datetime.now(timezone.utc)
    metadata = pre_breakout.get('metadata') or {}
    watchlist = pre_breakout.get('watchlist') or []
    same_run = (bool(metadata.get('execution_id'))
                and metadata.get('execution_id') == pending.get('execution_id')
                and bool(metadata.get('signal_bar_close_utc'))
                and metadata.get('signal_bar_close_utc') == pending.get('signal_bar_close_utc'))
    plans = {row['symbol']: row for row in pending.get('candidates', [])} if same_run else {}
    lines = ['<b>蓄勢與回踩觀察</b>', f'本次 {len(watchlist)} 檔｜條件成立後才會模擬開倉。', '']
    for row in watchlist:
        symbol = str(row.get('symbol') or 'n/a')
        lines.extend([
            f"<b>{html.escape(symbol)}｜{html.escape(str(row.get('setup_label') or '型態待更新'))}</b>",
            '優點：' + html.escape(str(row.get('reasons') or '條件收斂')),
            '留意：' + html.escape(str(row.get('weaknesses') or (
                '合約狀態謹慎' if row.get('execution_state') == 'caution' else '仍需價格與收盤確認'))),
        ])
        pivot, close = number(row.get('prior_high_20')), number(row.get('close'))
        if pivot is not None and close is not None and close > 0:
            gap = (pivot / close - 1.0) * 100
            lines.append(f'距前高收盤價尚差 {gap:.2f}%' if gap > 0 else f'已達／越過前高收盤價 {abs(gap):.2f}%')
        plan = plans.get(symbol)
        if not plan:
            lines.extend(['監控：僅觀察，尚無本輪有效進場計畫。', ''])
            continue
        state = plan.get('lifecycle') or {}
        status = str(plan.get('status') or 'PENDING')
        if status == 'ENTERED' or state.get('entry_state') == 'ENTERED':
            lines.extend(['監控：已模擬開倉，後續由持倉管理追蹤。', ''])
            continue
        if status in {'EXPIRED', 'REJECTED'} or state.get('signal_state') in {'EXPIRED', 'INVALIDATED', 'CLOSED'}:
            lines.extend(['監控：計畫已到期或失效，等待下一輪。', ''])
            continue
        try:
            expires = parse_utc(str(plan['expires_utc']))
        except (KeyError, TypeError, ValueError):
            lines.extend(['監控：計畫期限資料不完整，僅觀察。', ''])
            continue
        if now >= expires:
            lines.extend(['監控：計畫已到期，等待下一輪。', ''])
            continue
        mode = state.get('entry_mode') or ('BREAKOUT' if plan.get('trade_setup') == 'volume_breakout' else 'PULLBACK')
        action = '等待突破' if mode == 'BREAKOUT' else '等待回踩'
        if status == 'READY':
            action = '已通過確認，等待模擬成交回報'
        prefix = '已併入強勢計畫；' if plan.get('signal_origin', 'strength') == 'strength' else ''
        low, high, stop = (number(plan.get(key)) for key in ('entry_zone_low', 'entry_zone_high', 'initial_stop'))
        if low is None or high is None or stop is None or not high >= low > stop > 0:
            lines.extend(['監控：計畫價位資料不完整，僅觀察。', ''])
            continue
        lines.extend([
            f'監控：{prefix}{action}',
            f'實際監控區間：<code>{display_price(low)}–{display_price(high)}</code>',
            f'計畫停損：<code>{display_price(stop)}</code>',
            '有效至：' + html.escape(local_time(plan['expires_utc'])) + ' 台北',
            '',
        ])
    if not watchlist:
        lines.extend(['本次沒有同時符合收縮、型態與合約條件的標的。', ''])
    lines.append('價格進入區間仍須新的 15m 收盤確認及風控；以上為模擬策略觀察。')
    message = '\n'.join(lines)
    if len(message) > MAX_TELEGRAM_TEXT:
        raise TelegramError('蓄勢觀察訊息超過 Telegram 長度限制')
    return message


def build_messages(
    metadata: dict[str, Any],
    rows: list[dict[str, str]],
    *,
    derivative_metadata: dict[str, Any] | None = None,
    derivatives: dict[str, dict[str, Any]] | None = None,
    research_status: dict[str, Any] | None = None,
    pending_execution: dict[str, Any] | None = None,
    pre_breakout: dict[str, Any] | None = None,
) -> list[str]:
    derivative_metadata = derivative_metadata or {}
    derivatives = derivatives or {}
    research_status = research_status or {}
    pending_execution = pending_execution or {}
    pre_breakout = pre_breakout or {}
    regime = metadata.get("market_regime", {})
    regime_state = str(regime.get("state") or ("risk_on" if regime.get("not_crash") else "crash"))
    regime_label = {
        "risk_on": "✅ Risk-on",
        "caution": "🟡 謹慎",
        "crash": "⛔ Crash／停止新多單",
    }.get(regime_state, regime_state)
    regime_multiplier = number(regime.get("multiplier"))
    candidate_count = sum(row.get("long_candidate") == "True" for row in rows)
    execution_ready_count = sum(row.get("execution_ready") == "True" for row in rows)
    pending_count = int(pending_execution.get("candidate_count") or 0)
    signal_time = metadata.get("signal_bar_close_utc") or "unknown"
    generated = metadata.get("generated_utc") or "unknown"
    header = [
        "<b>Binance 當前最強勢 Top 50</b>",
        f"訊號 K 棒：<code>{html.escape(local_time(signal_time))} 台北</code>",
        f"BTC 市場狀態：{regime_label}｜風險乘數 x{(regime_multiplier if regime_multiplier is not None else 0):.1f}",
        f"Top 50 強勢候選（未含合約過濾）：<b>{candidate_count}</b>",
        f"第二階段可執行候選：<b>{execution_ready_count}</b>",
        f"15m 待確認候選：<b>{pending_count}</b>",
        "標記：✅ 強勢候選　🟡 中度擁擠　🔴 流動性／合約高風險",
    ]
    schedule = metadata.get("schedule", {})
    if schedule.get("late_warning") is True:
        header.append(
            f"⚠️ 排程延遲 {unsigned(schedule.get('lateness_minutes'), 1, ' 分鐘')}｜"
            f"目標 {html.escape(str(schedule.get('expected_local_time') or 'n/a'))}"
        )
    header.append("")
    lines = []
    for row in rows:
        candidate = "✅" if row.get("long_candidate") == "True" else "—"
        risk = risk_marker(row)
        symbol = html.escape(row["symbol"])
        score = number(row.get("strength_score")) or 0.0
        tiebreak = number(row.get("strength_tiebreak_score")) or 0.0
        lines.append(
            f"{int(row['strength_rank']):02d}. <code>{symbol}</code> "
            f"S {score:.2f}｜細 {tiebreak:.2f}｜α {signed(row.get('alpha_raw_pct'))}｜"
            f"24H {signed(row.get('return_24h_pct'))}｜7D {signed(row.get('return_7d_pct'))}｜"
            f"30D {signed(row.get('return_30d_pct'))} {candidate}{risk}"
        )

    footer = ["", f"產生時間：<code>{html.escape(local_time(generated))} 台北</code>", "僅供策略研究，不構成投資建議。"]
    messages: list[str] = []
    current = header.copy()
    line_count = 0
    for line in lines:
        candidate_text = "\n".join(current + [line] + footer)
        if (line_count >= 25 or len(candidate_text) > SAFE_MESSAGE_SIZE) and line_count > 0:
            messages.append("\n".join(current))
            current = ["<b>Binance 強勢 Top 50（續）</b>", "", line]
            line_count = 1
        else:
            current.append(line)
            line_count += 1
    current.extend(footer)
    messages.append("\n".join(current))
    if any(len(message) > MAX_TELEGRAM_TEXT for message in messages):
        raise TelegramError("訊息分段後仍超過 Telegram 長度限制")
    quality_picks = sorted(
        (row for row in rows if row.get("quality_long_pick") == "True"),
        key=lambda row: int(row["quality_long_rank"]),
    )
    quality_lines = [
        "<b>今日最終可執行多單精選</b>",
        "流程：現貨強勢＋日線/4H型態 → 合約第二階段 → ATR定倉 → 組合風控",
        "正資金費率 &gt; 0.1% 與 blocked 已排除；合約風險未混入強勢分數。",
        (
            f"合約 enrichment：{int(derivative_metadata.get('complete_symbols') or 0)}/"
            f"{int(derivative_metadata.get('requested_symbols') or 0)} 完整｜"
            f"滑價測試名目 {unsigned(derivative_metadata.get('target_notional_usdt'), 0, ' USDT')}"
            if derivative_metadata
            else "合約 enrichment：本次無可用資料"
        ),
        "",
    ]
    maturity = research_status.get("maturity", {})
    if maturity:
        counts = maturity.get("outcomes_by_horizon", {})
        bars = maturity.get("independent_signal_bars_by_horizon", {})
        minimum = int(maturity.get("minimum_outcomes_per_horizon") or 0)
        quality_lines.extend([
            (
                f"研究成熟度（正式排程去重）：4H {int(counts.get('4h') or 0)}/{minimum}｜"
                f"24H {int(counts.get('24h') or 0)}/{minimum}｜"
                f"3D {int(counts.get('3d') or 0)}/{minimum}｜"
                f"7D {int(counts.get('7d') or 0)}/{minimum}"
            ),
            (
                f"獨立訊號棒：4H {int(bars.get('4h') or 0)}｜"
                f"24H {int(bars.get('24h') or 0)}｜"
                f"3D {int(bars.get('3d') or 0)}｜7D {int(bars.get('7d') or 0)}"
            ),
            (
                "樣本仍在累積，不依目前少量結果調整策略門檻。"
                if maturity.get("calibration_ready") is not True
                else "已達最低校準樣本門檻，但仍需 walk-forward 驗證。"
            ),
            "",
        ])
    portfolio = metadata.get("portfolio_risk", {})
    if portfolio:
        quality_lines.extend([
            (
                f"組合：名目 {unsigned(portfolio.get('allocated_gross_notional_usdt'), 0, ' USDT')}/"
                f"{unsigned(portfolio.get('portfolio_notional_cap_usdt'), 0, ' USDT')}｜"
                f"|BTC beta| {unsigned(portfolio.get('allocated_abs_btc_beta_notional_usdt'), 0, ' USDT')}/"
                f"{unsigned(portfolio.get('btc_beta_notional_cap_usdt'), 0, ' USDT')}"
            ),
            (
                f"上限：單幣 {unsigned((number(portfolio.get('single_symbol_weight_cap')) or 0) * 100, 0, '%')}｜"
                f"高相關群組 {unsigned((number(portfolio.get('correlation_cluster_weight_cap')) or 0) * 100, 0, '%')}"
            ),
            "",
        ])
    if quality_picks:
        for row in quality_picks:
            derivative = derivatives.get(row["symbol"], {})
            crowding_state = str(derivative.get("crowding_state") or "unavailable")
            crowding_label = {
                "normal": "🟢 正常",
                "caution": "🟡 謹慎",
                "blocked": "🔴 阻擋",
            }.get(crowding_state, "⚪ 無資料")
            quality_lines.extend([
                (
                    f"<b>{int(row['quality_long_rank'])}. <code>{html.escape(row['symbol'])}</code></b>｜"
                    f"{html.escape(row['entry_strategy'])}｜"
                    f"{html.escape(str(row.get('execution_state') or 'unknown'))}"
                ),
                html.escape(row["recommendation_reason"]),
                (
                    f"合約：{crowding_label} x{unsigned(derivative.get('crowding_multiplier'), 1)}｜"
                    f"OI 24H {signed(derivative.get('oi_change_24h_pct'))}｜"
                    f"象限 {html.escape(str(derivative.get('oi_quadrant_4h') or 'n/a'))}/"
                    f"{html.escape(str(derivative.get('oi_quadrant_24h') or 'n/a'))} "
                    f"x{unsigned(derivative.get('oi_multiplier'), 1)}｜"
                    f"Funding 24H {signed(derivative.get('funding_24h_bps'), 1, 'bps')}｜"
                    f"Basis {signed(derivative.get('basis_rate_bps'), 1, 'bps')}｜"
                    f"估計進/出滑價 {unsigned(derivative.get('buy_slippage_bps'), 1, 'bps')}/"
                    f"{unsigned(derivative.get('sell_slippage_bps'), 1, 'bps')}"
                ),
                (
                    f"計畫：進場 <code>{html.escape(str(row.get('entry_zone_low') or 'n/a'))}–"
                    f"{html.escape(str(row.get('entry_zone_high') or 'n/a'))}</code>｜"
                    f"初始停損 <code>{html.escape(str(row.get('initial_stop') or 'n/a'))}</code>｜"
                    f"趨勢失效 <code>{html.escape(str(row.get('trend_invalidation') or 'n/a'))}</code>"
                ),
                (
                    f"模擬撮合：Ask1 <code>{html.escape(str(row.get('open_futures_ask') or 'n/a'))}</code>｜"
                    f"Fill <code>{html.escape(str(row.get('simulated_entry_price') or 'n/a'))}</code>｜"
                    f"滑價 {unsigned(row.get('entry_slippage_bps'), 1, 'bps')}｜"
                    f"{html.escape(str(row.get('entry_slippage_source') or 'n/a'))}"
                ),
                (
                    f"槓桿風控：假設 x{unsigned(row.get('assumed_leverage'), 1)}｜"
                    f"估算清算價 <code>{html.escape(str(row.get('estimated_liquidation_price') or 'n/a'))}</code>｜"
                    f"停損距清算 {signed(row.get('stop_to_liquidation_buffer_pct'), 2)}｜"
                    f"{'✅安全' if true_value(row.get('liquidation_safe')) else '⛔不足'}"
                ),
                (
                    f"模擬部位：有效容許損失 {unsigned(row.get('risk_budget_usdt'), 0, ' USDT')}｜"
                    f"建議名目 {unsigned(row.get('recommended_notional_usdt'), 0, ' USDT')}｜"
                    f"數量 <code>{html.escape(str(row.get('recommended_quantity') or 'n/a'))}</code>｜"
                    f"總風險 x{unsigned(row.get('final_risk_multiplier'), 2)}"
                ),
                (
                    f"組合：群組 {html.escape(str(row.get('correlation_cluster') or 'n/a'))}｜"
                    f"分配 x{unsigned(row.get('portfolio_adjustment_multiplier'), 2)}｜"
                    f"停損估損 {unsigned(row.get('estimated_loss_at_stop_usdt'), 0, ' USDT')}"
                    + (
                        f"｜{html.escape(portfolio_reason_text(row.get('portfolio_constraint_reasons')))}"
                        if row.get("portfolio_constraint_reasons")
                        else ""
                    )
                ),
                (
                    f"提醒：{html.escape(str(row.get('execution_reasons')))}"
                    if row.get("execution_reasons")
                    else "提醒：第二階段合約狀態正常"
                ),
                "",
            ])
    else:
        if pending_count:
            pending_symbols = [
                str(row.get("symbol"))
                for row in pending_execution.get("candidates", [])[:10]
            ]
            quality_lines.extend([
                f"目前沒有可立即成交的多單；{pending_count} 檔已進入 15m 觀察，等待價格區間與收盤確認。",
                "觀察標的：" + "、".join(pending_symbols),
                "",
            ])
            for candidate in pending_execution.get('candidates', [])[:10]:
                state = candidate.get('lifecycle') or {}
                quality_lines.append(
                    f"<code>{html.escape(str(candidate.get('symbol')))}</code>｜"
                    f"{'潛伏突破' if candidate.get('signal_origin')=='pre_breakout' else '強勢計畫'}｜"
                    f"{html.escape(str(state.get('signal_state', 'WATCH')))}/"
                    f"{html.escape(str(state.get('entry_state', 'WAIT')))}｜"
                    f"計畫區間 {display_price(candidate.get('entry_zone_low'))}–{display_price(candidate.get('entry_zone_high'))}｜"
                    f"停損 {display_price(candidate.get('initial_stop'))}"
                )
            quality_lines.extend([
                "區間是等待計畫；須有訊號建立後的新 15m 收盤確認。模擬開倉會另發通知。",
                "到期：" + html.escape(local_time(str(pending_execution.get('expires_utc') or ''))),
                "",
            ])
        else:
            quality_lines.extend([
                "今日沒有同時通過市場、趨勢、型態與合約風險的標的，不硬湊多單。",
                "",
            ])
    quality_lines.append("僅供策略研究，不構成投資建議。")
    quality_message = "\n".join(quality_lines)
    if len(quality_message) > MAX_TELEGRAM_TEXT:
        raise TelegramError("優質多單精選訊息超過 Telegram 長度限制")
    messages.append(quality_message)
    messages.append(build_watch_message(pre_breakout, pending_execution))
    return messages


def message_digest(message: str) -> str:
    return hashlib.sha256(message.encode("utf-8")).hexdigest()


def send_messages_idempotently(
    client: TelegramClient,
    chat_id: str,
    messages: list[str],
    *,
    run_id: str,
    state_path: Path,
    force: bool = False,
) -> tuple[int, int]:
    """Send only missing or changed message parts, journaling each success."""
    try:
        state = (
            json.loads(state_path.read_text(encoding="utf-8"))
            if state_path.exists()
            else {"version": 1, "deliveries": {}}
        )
    except (json.JSONDecodeError, OSError) as exc:
        raise TelegramError(f"Telegram 傳送紀錄損壞：{state_path}: {exc}") from exc
    deliveries = state.setdefault("deliveries", {})
    delivery_key = hashlib.sha256(f"{chat_id}|{run_id}".encode("utf-8")).hexdigest()
    delivery = deliveries.setdefault(delivery_key, {"run_id": run_id, "parts": {}})
    parts = delivery.setdefault("parts", {})
    sent_count = 0
    skipped_count = 0

    for index, message in enumerate(messages, start=1):
        part_key = str(index)
        digest = message_digest(message)
        prior = parts.get(part_key, {})
        if not force and prior.get("sha256") == digest and prior.get("message_id") is not None:
            skipped_count += 1
            continue
        result = client.send_html(chat_id, message)
        parts[part_key] = {
            "sha256": digest,
            "message_id": result.get("message_id"),
            "sent_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        delivery["updated_utc"] = parts[part_key]["sent_utc"]
        atomic_write_json(state_path, state)
        sent_count += 1

    # Retain enough history for retries without letting the journal grow forever.
    if len(deliveries) > 100:
        ordered_keys = sorted(
            deliveries,
            key=lambda key: deliveries[key].get("updated_utc", ""),
            reverse=True,
        )
        state["deliveries"] = {key: deliveries[key] for key in ordered_keys[:100]}
        atomic_write_json(state_path, state)
    return sent_count, skipped_count


def send_documents_idempotently(
    client: TelegramClient,
    chat_id: str,
    documents: list[Path],
    *,
    run_id: str,
    state_path: Path,
    force: bool = False,
) -> tuple[int, int]:
    """Upload only new or changed files for the same signal run.

    Attachments are journaled separately from message parts so a failed file
    upload can be retried without duplicating the already-delivered report.
    """
    try:
        state = (
            json.loads(state_path.read_text(encoding="utf-8"))
            if state_path.exists()
            else {"version": 2, "deliveries": {}}
        )
    except (json.JSONDecodeError, OSError) as exc:
        raise TelegramError(f"Telegram 傳送紀錄損壞：{state_path}: {exc}") from exc
    deliveries = state.setdefault("deliveries", {})
    delivery_key = hashlib.sha256(f"{chat_id}|{run_id}".encode("utf-8")).hexdigest()
    delivery = deliveries.setdefault(delivery_key, {"run_id": run_id, "parts": {}})
    attachments = delivery.setdefault("attachments", {})
    sent_count = 0
    skipped_count = 0

    for document in documents:
        if not document.is_file():
            raise TelegramError(f"找不到要傳送的檔案：{document}")
        digest = hashlib.sha256(document.read_bytes()).hexdigest()
        attachment_key = document.name
        prior = attachments.get(attachment_key, {})
        if not force and prior.get("sha256") == digest and prior.get("message_id") is not None:
            skipped_count += 1
            continue
        result = client.send_document(chat_id, document)
        sent_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        attachments[attachment_key] = {
            "sha256": digest,
            "message_id": result.get("message_id"),
            "filename": document.name,
            "sent_utc": sent_utc,
        }
        delivery["updated_utc"] = sent_utc
        state["version"] = max(int(state.get("version") or 1), 2)
        atomic_write_json(state_path, state)
        sent_count += 1

    if len(deliveries) > 100:
        ordered_keys = sorted(
            deliveries,
            key=lambda key: deliveries[key].get("updated_utc", ""),
            reverse=True,
        )
        state["deliveries"] = {key: deliveries[key] for key in ordered_keys[:100]}
        atomic_write_json(state_path, state)
    return sent_count, skipped_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--ranking", type=Path, default=DEFAULT_RANKING)
    parser.add_argument("--metadata", type=Path, default=DEFAULT_METADATA)
    parser.add_argument("--derivatives", type=Path, default=DEFAULT_DERIVATIVES)
    parser.add_argument(
        "--tradingview-file",
        type=Path,
        default=Path(__file__).with_name("data") / "tradingview_strength_top50.txt",
        help="Latest TradingView Top 50 file to attach after the report.",
    )
    parser.add_argument("--research-status", type=Path, default=DEFAULT_RESEARCH_STATUS)
    parser.add_argument("--pending", type=Path, default=DEFAULT_PENDING)
    parser.add_argument(
        "--pre-breakout",
        type=Path,
        default=DEFAULT_PRE_BREAKOUT,
        help="爆發前潛伏觀察清單 JSON；會附加到報告並可上傳 TradingView 檔案。",
    )
    parser.add_argument(
        "--pre-breakout-file",
        type=Path,
        default=Path(__file__).with_name("data") / "tradingview_pre_breakout_top5.txt",
        help="爆發前潛伏觀察 TradingView 檔案。",
    )
    parser.add_argument("--state-file", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--max-age-minutes", type=float, default=30.0)
    parser.add_argument("--force", action="store_true", help="Resend even if this signal run was already delivered.")
    parser.add_argument("--dry-run", action="store_true", help="Print formatted messages without contacting Telegram.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not 1 <= args.limit <= 100:
        raise SystemExit("--limit must be between 1 and 100")
    if args.max_age_minutes <= 0:
        raise SystemExit("--max-age-minutes must be > 0")
    try:
        metadata, rows = load_ranking(
            args.ranking,
            args.metadata,
            args.limit,
            max_age_minutes=args.max_age_minutes,
        )
        derivative_metadata, derivatives = load_derivative_enrichment(
            args.derivatives, str(metadata.get("signal_bar_close_utc") or "")
        )
        research_status = load_research_status(args.research_status)
        pending_execution = load_pending_execution(args.pending)
        pre_breakout = load_pre_breakout(
            args.pre_breakout,
            str(metadata.get("signal_bar_close_utc") or ""),
        )
        messages = build_messages(
            metadata,
            rows,
            derivative_metadata=derivative_metadata,
            derivatives=derivatives,
            research_status=research_status,
            pending_execution=pending_execution,
            pre_breakout=pre_breakout,
        )
        if args.dry_run:
            for index, message in enumerate(messages, start=1):
                print(f"--- message {index}/{len(messages)} ({len(message)} chars) ---")
                print(message)
            if args.tradingview_file.is_file():
                digest = hashlib.sha256(args.tradingview_file.read_bytes()).hexdigest()
                print(
                    f"--- attachment (dry-run) --- {args.tradingview_file.name} "
                    f"sha256={digest}"
                )
            if args.pre_breakout_file.is_file() and args.pre_breakout_file.read_text(encoding="utf-8").strip():
                digest = hashlib.sha256(args.pre_breakout_file.read_bytes()).hexdigest()
                print(
                    f"--- attachment (dry-run) --- {args.pre_breakout_file.name} "
                    f"sha256={digest}"
                )
            return 0
        config = read_config(args.config)
        client = TelegramClient(config["bot_token"])
        run_id = str(metadata.get("signal_bar_close_utc") or metadata.get("generated_utc"))
        sent_count, skipped_count = send_messages_idempotently(
            client,
            config["chat_id"],
            messages,
            run_id=run_id,
            state_path=args.state_file,
            force=args.force,
        )
        documents = [args.tradingview_file]
        if args.pre_breakout_file.is_file() and args.pre_breakout_file.read_text(encoding="utf-8").strip():
            documents.append(args.pre_breakout_file)
        attachment_sent, attachment_skipped = send_documents_idempotently(
            client,
            config["chat_id"],
            documents,
            run_id=run_id,
            state_path=args.state_file,
            force=args.force,
        )
        quality_count = sum(row.get("quality_long_pick") == "True" for row in rows)
        print(
            f"sent {sent_count} messages + {attachment_sent} attachments, "
            f"skipped {skipped_count} messages + {attachment_skipped} attachments; "
            f"already-delivered Telegram content "
            f"for {len(rows)} ranked symbols and {quality_count} quality long picks"
        )
        return 0
    except (TelegramError, json.JSONDecodeError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
