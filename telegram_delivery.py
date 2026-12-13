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

from execution_risk import STOP_MARGIN_FRACTION
from pipeline_utils import atomic_write_json, parse_utc
from strategy_diagnostics import build_entry_screening
from top50_direction import directional_levels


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
    screening_by_symbol = {row['symbol']: row for row in
                           build_entry_screening(metadata, pending, observed_at=now)['candidates']}
    lines = ['<b>蓄勢與回踩觀察</b>', f'本次 {len(watchlist)} 檔｜條件成立後保留研究觀察。', '']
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
            lines.extend(['監控：本輪條件已確認，後續只保留研究觀察。', ''])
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
        screening = screening_by_symbol.get(symbol, {})
        if screening.get('status') == 'ready':
            action = '已通過確認，等待後續研究結果'
        elif screening.get('status') == 'blocked':
            action = '暫不進場；' + screening['reason']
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
    lines.append('價格進入區間仍須新的 15m 收盤確認及風控；以上為研究觀察。')
    message = '\n'.join(lines)
    if len(message) > MAX_TELEGRAM_TEXT:
        raise TelegramError('蓄勢觀察訊息超過 Telegram 長度限制')
    return message


def build_entry_screening_messages(report: dict[str, Any]) -> list[str]:
    """Render the monitored candidate list without treating a snapshot as an order."""
    counts = report['counts']
    header = [
        '<b>4H＋15m 進場篩選清單</b>',
        '4 小時選候選 → 15 分鐘收盤確認 → 進場風控',
        '監控快照：' + html.escape(local_time(report.get('source_observed_utc'))) + ' 台北',
        '4H 訊號：' + html.escape(local_time(report.get('signal_bar_close_utc'))) + ' 台北',
        f"符合進場條件 {counts['ready']}｜等待觸發 {counts['waiting']}｜暫不進場 {counts['blocked']}｜僅觀察 {counts.get('observing', 0)}",
        '',
    ]
    footer = '\n研究監控快照；4H＋15m 的扣成本效益尚待比較驗證。'
    messages, current = [], '\n'.join(header)
    for row in report['candidates']:
        marker = {'ready': '✅', 'waiting': '⏳', 'blocked': '⛔', 'observing': '🔎'}[row['status']]
        lines = [f"{marker} <code>{html.escape(str(row['symbol']))}</code>｜<b>{row['label']}</b>",
                 html.escape(row['reason'])]
        if row['status'] in {'ready', 'waiting'}:
            lines.append(f"計畫區間 {display_price(row['entry_zone_low'])}–{display_price(row['entry_zone_high'])}｜"
                         f"停損 {display_price(row['initial_stop'])}")
        lines.append('最近監控：' + html.escape(local_time(row['last_checked_utc']) if row.get('last_checked_utc') else '尚未檢查')
                     + '｜確認棒：' + html.escape(local_time(row['confirmation_bar_close_utc']) if row.get('confirmation_bar_close_utc') else '尚無資料'))
        context = row.get('timing_context') or {}
        if row.get('entry_mode'):
            lines.append('模式：' + ('回踩續強（突破局部高點後回測）' if row['entry_mode'] == 'PULLBACK' else '收斂放量突破'))
        tracking = row.get('rank_tracking') or {}
        lines.append(f"觸發參考 {display_price(row.get('trigger_price'))}｜失效 {display_price(row.get('initial_stop'))}")
        if context.get('ema_extension_atr') is not None:
            lines.append(f"距 4H EMA20：{context['ema_extension_atr']:.2f} ATR")
        if context.get('resistance_price'):
            rr = context.get('net_rr_to_resistance')
            lines.append(f"上方歷史壓力 {display_price(context['resistance_price'])}｜淨 RR（未含未來 funding）{f'{rr:.2f}' if rr is not None else '待報價'}")
            lines.append(f"空間估算採觀察價 {display_price(context.get('reference_price'))}；非計畫成交價")
        else:
            lines.append('上方壓力：尚未辨識；壓力位與固定 R 出場目標分開判讀')
        if tracking.get('history_bars'):
            lines.append(f"前 {tracking['history_bars']} 個觀察棒 Top50 比例 {tracking['top50_fraction']:.0%}｜名次改善 {tracking['rank_improvement']:+d}")
        block = '\n'.join(lines) + '\n'
        if len(current + '\n' + block + footer) > SAFE_MESSAGE_SIZE:
            messages.append(current + footer)
            current = '<b>4H＋15m 進場篩選清單（續）</b>\n'
        current += '\n' + block
    if not report['candidates']:
        current += '\n目前沒有已建立 15 分鐘監控計畫的候選。\n'
    messages.append(current + footer)
    if any(len(message) > MAX_TELEGRAM_TEXT for message in messages):
        raise TelegramError('進場篩選清單超過 Telegram 長度限制')
    return messages



def build_monitor_summary_messages(
    report: dict[str, Any], metadata: dict[str, Any],
    rows: list[dict[str, Any]], pre_breakout: dict[str, Any],
) -> list[str]:
    """One card per symbol; execution screening alone determines readiness."""
    def text(value: Any) -> str:
        value = str(value or '').strip()
        return html.escape(value if len(value) <= 180 else value[:177] + '…')

    # If duplicate plans disagree, display the more restrictive observation.
    priority = {'blocked': 0, 'observing': 1, 'waiting': 2, 'ready': 3}
    candidates: dict[str, dict[str, Any]] = {}
    for row in report['candidates']:
        symbol = str(row.get('symbol') or '')
        if symbol and (symbol not in candidates or
                       priority[row['status']] < priority[candidates[symbol]['status']]):
            candidates[symbol] = row
    watch_meta = pre_breakout.get('metadata') or {}
    watch_matches = (bool(metadata.get('execution_id'))
                     and watch_meta.get('execution_id') == metadata.get('execution_id')
                     and bool(metadata.get('signal_bar_close_utc'))
                     and watch_meta.get('signal_bar_close_utc') == metadata.get('signal_bar_close_utc'))
    watches = {str(row['symbol']): row for row in pre_breakout.get('watchlist', [])
               if row.get('symbol')} if watch_matches else {}
    picks = {str(row['symbol']): row for row in rows
             if row.get('symbol') and true_value(row.get('quality_long_pick'))}
    symbols = list(dict.fromkeys([*candidates, *watches, *picks]))
    symbols.sort(key=lambda symbol: (
        {'ready': 0, 'waiting': 1, 'blocked': 2}.get(candidates.get(symbol, {}).get('status'), 3),
        number(candidates.get(symbol, {}).get('strength_rank')) or 999999,
        symbol,
    ))
    counts = {status: sum(row['status'] == status for row in candidates.values())
              for status in ('ready', 'waiting', 'blocked')}
    observing = sum(symbol not in candidates or candidates[symbol]['status'] == 'observing' for symbol in symbols)
    header = [
        '<b>📋 4H 候選與進場監控</b>',
        '更新：' + text(local_time(report.get('as_of_utc'))) + ' 台北',
        '4H 訊號：' + text(local_time(report.get('signal_bar_close_utc'))) + ' 台北',
        f"符合條件 {counts['ready']}｜等待觸發 {counts['waiting']}｜暫不進場 {counts['blocked']}｜僅觀察 {observing}",
    ]
    from strategy_policy import policy_notification_lines
    recorded_version = (metadata.get('versions') or {}).get('strategy_version')
    if recorded_version:
        header.append('計畫版本：V' + text(recorded_version))
    header.extend(policy_notification_lines({
        'strategy_version': (metadata.get('versions') or {}).get('strategy_version'),
        'exit_policy': metadata.get('exit_policy'),
    }))
    if candidates and not report.get('source_matches'):
        header.append('⚠️ 監控資料與本輪不一致，舊計畫暫不適用。')
    if pre_breakout.get('watchlist') and not watch_matches:
        header.append('⚠️ 型態觀察資料與本輪不一致，本次未合併。')
    unchecked = sum(not row.get('last_checked_utc') and row['status'] != 'observing' for row in candidates.values())
    if unchecked:
        header.append(f'尚未完成首次 15m 檢查：{unchecked} 檔')
    footer = '\n候選不代表成交；仍須新的 15m 收盤確認及即時風控。僅供研究。'
    messages, current = [], '\n'.join(header)
    for symbol in symbols:
        row, watch, pick = candidates.get(symbol), watches.get(symbol, {}), picks.get(symbol, {})
        status = row['status'] if row else 'watch'
        marker = {'ready': '✅', 'waiting': '⏳', 'blocked': '⛔', 'watch': '🔎', 'observing': '🔎'}[status]
        label = row['label'] if row else '僅觀察'
        lines = [f"{marker} <b>{text(symbol)}｜{text(label)}</b>",
                 text(row['reason']) if row else '尚無本輪有效監控計畫，等待建立與確認。']
        if row and status in {'ready', 'waiting'}:
            zone_label = ('回測進場區' if row.get('entry_zone_revision') else
                          '首次回踩觀察區（待建立進場區）' if (row.get('timing_plan') or {}).get('zone_policy') == 'confirmed_pivot_retest'
                          else '區間')
            lines.extend([
                f"{zone_label} <code>{display_price(row.get('entry_zone_low'))}–{display_price(row.get('entry_zone_high'))}</code>",
                f"停損 <code>{display_price(row.get('initial_stop'))}</code>"
                + (f"｜觸發參考 {display_price(row['trigger_price'])}" if row.get('trigger_price') else ''),
                '有效至：' + text(local_time(row.get('expires_utc'))) + ' 台北',
            ])
            if status == 'ready':
                lines.extend(policy_notification_lines(row, ready=True))
        if watch:
            lines.append('型態：' + text(watch.get('setup_label') or '待更新'))
            if watch.get('reasons'):
                lines.append('優點：' + text(watch['reasons']))
            warning = watch.get('weaknesses') or ('合約狀態謹慎' if watch.get('execution_state') == 'caution' else '')
            if warning:
                lines.append('留意：' + text(warning))
        elif pick.get('recommendation_reason'):
            lines.append('觀察：' + text(pick['recommendation_reason']))
        if pick.get('execution_reasons'):
            lines.append('風控：' + text(pick['execution_reasons']))
        if row and status != 'observing':
            lines.append('最近檢查：' + (text(local_time(row['last_checked_utc'])) + ' 台北'
                                      if row.get('last_checked_utc') else '尚未檢查'))
            if row.get('confirmation_bar_close_utc'):
                lines.append('確認棒：' + text(local_time(row['confirmation_bar_close_utc'])) + ' 台北')
        block = '\n\n' + '\n'.join(lines)
        if len(current + block + footer) > SAFE_MESSAGE_SIZE:
            messages.append(current + footer)
            current = '<b>📋 4H 候選與進場監控（續）</b>'
        current += block
    if not symbols:
        current += '\n\n本輪沒有監控候選或型態觀察標的。'
    messages.append(current + footer)
    if any(len(message) > MAX_TELEGRAM_TEXT for message in messages):
        raise TelegramError('合併監控摘要超過 Telegram 長度限制')
    return messages


def build_research_summary(directory: Path) -> str | None:
    """Optional research status; never label hypothetical entries as positions."""
    reports = {}
    for name in ('research_nav_report','waiting_comparison_report','research_evidence_report'):
        try:
            reports[name]=json.loads((directory/(name+'.json')).read_text())
        except (OSError,ValueError):
            reports[name]={}
    nav, waiting = reports['research_nav_report'], reports['waiting_comparison_report']
    if not nav and not waiting:
        return None
    lines=['<b>📊 研究進度（非真實帳戶／持倉）</b>']
    quality=nav.get('portfolios',{}).get('quality_baseline',{})
    if quality:
        if quality.get('status')=='complete_through_as_of':
            lines.append(f"目前規則標準化帳本：NAV {quality['nav_usdt']:.2f}／初始 10000 USDT｜浮動 {quality['unrealized_pnl_usdt']:+.2f} USDT")
        elif quality.get('status')=='no_entries':
            lines.append('目前規則標準化帳本：尚無符合條件的假設進場，不代表績效為零。')
        else:
            lines.append('目前規則標準化帳本：NAV 資料未齊，暫不顯示績效。')
        quality_at=quality.get('as_of_ms') or nav.get('family_as_of_ms',{}).get('quality')
        if quality_at is not None:
            valuation=datetime.fromtimestamp(quality_at/1000,timezone.utc).isoformat()
            lines.append('目前規則評價時間：'+html.escape(local_time(valuation))+' 台北')
    if any(name.startswith('timing_') for name in nav.get('portfolios',{})):
        lines.append('以下為 Top50 timing-v1 比較實驗，與目前進場規則分開計算。')
    p=waiting.get('progress',{})
    if p:
        lines.append(f"假設進場觀察 {p.get('observed_hypotheses',0)}｜成熟標籤 {p.get('completed_labels',0)}")
        lines.append(f"等待時間到 {p.get('pending_horizon',0)}｜已到期待補資料 {p.get('mature_awaiting_data',0)}")
        if p.get('next_label_eligible_at'):
            lines.append('下一批最早可補報酬：'+html.escape(local_time(p['next_label_eligible_at']))+' 台北')
        lines.append('標籤進度時間：'+html.escape(local_time(waiting.get('generated_at') or 'unknown'))+' 台北')
    for name,label in (('IMMEDIATE','入榜觀察'),('PULLBACK','回踩'),('BREAKOUT','收斂突破')):
        v=nav.get('portfolios',{}).get('timing_'+name,{})
        if v.get('status')=='no_entries':
            lines.append(label+'：尚無符合條件的假設進場，不代表績效為零。')
        elif v.get('status')=='complete_through_as_of':
            lines.append(f"{label}：研究 NAV {v['nav_usdt']:.2f}／初始 10000 USDT｜浮動 {v['unrealized_pnl_usdt']:+.2f} USDT｜納入 {v['accepted_hypotheses']} 筆")
            sharpe=v.get('sharpe_annualized')
            lines.append(f"夏普 {sharpe:.2f}（描述性估計）" if sharpe is not None else
                         f"夏普暫不提供：完整日報酬 {v.get('daily_returns_n',0)}/30；天數足夠後仍須有非零波動。")
        elif v:
            lines.append(label+'：NAV 資料未齊，暫不顯示績效。')
    timing_at=nav.get('family_as_of_ms',{}).get('timing',nav.get('as_of_ms'))
    if timing_at is not None and any(name.startswith('timing_') for name in nav.get('portfolios',{})):
        valuation=datetime.fromtimestamp(timing_at/1000,timezone.utc).isoformat()
        lines.append('比較實驗 NAV 評價時間：'+html.escape(local_time(valuation))+' 台北')
    ready=reports['research_evidence_report'].get('promotion_ready') is True
    lines.append('研究升級證據門檻已通過；不代表未來獲利。' if ready else '研究升級尚未通過證據門檻，不自動放寬策略。')
    lines.append('NAV 含費用、funding 與 5m mark 浮動損益；不是實盤績效。')
    return '\n'.join(lines)


def direction_watch_view(metadata: dict[str, Any], observed_at: datetime | None = None) -> tuple[list[str], dict[str, dict]]:
    report = metadata.get("direction_report")
    if report is None:
        return [], {}
    if (not isinstance(report, dict) or report.get("schema_version") != 1
            or not metadata.get("execution_id") or report.get("execution_id") != metadata["execution_id"]
            or not isinstance(report.get("plans"), list)):
        return ["雙向研究觀察資料與本輪不一致"], {}
    try:
        same_bar = parse_utc(str(report.get("signal_bar_close_utc"))) == parse_utc(str(metadata.get("signal_bar_close_utc")))
    except ValueError:
        same_bar = False
    if not same_bar:
        return ["雙向研究觀察資料與本輪不一致"], {}
    now = observed_at or datetime.now(timezone.utc)
    try:
        start = parse_utc(str(report.get("available_utc") or metadata.get("generated_utc")))
        end = parse_utc(str(report.get("expires_utc")))
        active = start <= now < end
    except (ValueError, TypeError):
        active = False
    plans = {}
    counts = dict.fromkeys(("LONG_WATCH", "SHORT_WATCH", "NEUTRAL"), 0)
    for plan in report["plans"]:
        if (not isinstance(plan, dict) or not isinstance(plan.get("symbol"), str)
                or not plan["symbol"] or plan["symbol"] in plans
                or not isinstance(plan.get("direction"), str) or plan["direction"] not in counts):
            return ["雙向研究觀察資料不完整"], {}
        plans[plan["symbol"]] = dict(plan, reference_levels=directional_levels(plan) if active else None)
        counts[plan["direction"]] += 1
    if counts != report.get("counts"):
        return ["雙向研究觀察數量與明細不一致"], {}
    expiry = html.escape(local_time(report.get("expires_utc")))
    header = [
        f"4H 雙向研究觀察｜偏多 {counts['LONG_WATCH']}、偏空 {counts['SHORT_WATCH']}、中性 {counts['NEUTRAL']}",
        f"觀察至 {expiry} 台北。15m 收盤突破或跌破觸發價後，等後續 K 棒回測確認。",
    ]
    if any(plan["reference_levels"] for plan in plans.values()):
        cap_pct = STOP_MARGIN_FRACTION * 100 / 20
        header.append("4H 情境以觸發價假設進場，以區間另一端作停損。15m 回測確認後，依確認 K 棒重算進場、停損與停利。")
        header.append(f"以 20 倍設定比較，策略停損距離上限為 {cap_pct:g}%。1R 是進場到停損的價差，未計交易成本。")
    elif not active:
        header.append("目前不在這輪 4H 計畫有效期間。")
    return header, plans


def build_messages(
    metadata: dict[str, Any],
    rows: list[dict[str, str]],
    *,
    derivative_metadata: dict[str, Any] | None = None,
    derivatives: dict[str, dict[str, Any]] | None = None,
    research_status: dict[str, Any] | None = None,
    pending_execution: dict[str, Any] | None = None,
    pre_breakout: dict[str, Any] | None = None,
    early_warning: dict[str, Any] | None = None,
    observed_at: datetime | None = None,
) -> list[str]:
    derivative_metadata = derivative_metadata or {}
    derivatives = derivatives or {}
    research_status = research_status or {}
    pending_execution = pending_execution or {}
    pre_breakout = pre_breakout or {}
    entry_screening = build_entry_screening(metadata, pending_execution, observed_at=observed_at,
                                            early_warning=early_warning)
    regime = metadata.get("market_regime", {})
    regime_state = str(regime.get("state") or ("risk_on" if regime.get("not_crash") else "crash"))
    regime_label = {
        "risk_on": "✅ Risk-on",
        "caution": "🟡 謹慎",
        "crash": "⛔ Crash／停止新多單",
    }.get(regime_state, regime_state)
    regime_multiplier = number(regime.get("multiplier"))
    candidate_count = sum(row.get("long_candidate") == "True" for row in rows)
    execution_ready_count = entry_screening['counts']['ready']
    pending_count = entry_screening['counts']['waiting']
    signal_time = metadata.get("signal_bar_close_utc") or "unknown"
    generated = metadata.get("generated_utc") or "unknown"
    header = [
        "<b>Binance 當前最強勢 Top 50</b>",
        f"訊號 K 棒：<code>{html.escape(local_time(signal_time))} 台北</code>",
        f"BTC 市場狀態：{regime_label}｜風險乘數 x{(regime_multiplier if regime_multiplier is not None else 0):.1f}",
        f"Top 50 強勢候選（未含合約過濾）：<b>{candidate_count}</b>",
        f"15m 符合進場條件：<b>{execution_ready_count}</b>",
        f"15m 等待觸發：<b>{pending_count}</b>｜暫不進場：<b>{entry_screening['counts']['blocked']}</b>｜僅觀察：<b>{entry_screening['counts'].get('observing',0)}</b>",
        "標記：✅ 強勢候選　🟡 中度擁擠　🔴 流動性／合約高風險",
    ]
    direction_header, direction_plans = direction_watch_view(metadata, observed_at)
    header.extend(direction_header)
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
        line = (
            f"{int(row['strength_rank']):02d}. <code>{symbol}</code> "
            f"S {score:.2f}｜細 {tiebreak:.2f}｜α {signed(row.get('alpha_raw_pct'))}｜"
            f"24H {signed(row.get('return_24h_pct'))}｜7D {signed(row.get('return_7d_pct'))}｜"
            f"30D {signed(row.get('return_30d_pct'))} {candidate}{risk}"
        )
        plan = direction_plans.get(row["symbol"])
        if plan:
            direction = plan["direction"]
            if direction == "NEUTRAL":
                line += "｜中性"
            else:
                side = "偏多觀察" if direction == "LONG_WATCH" else "偏空觀察"
                line += (f"\n　{side}｜觸發 <code>{display_price(plan.get('trigger_price'))}</code>"
                         f"｜失效 <code>{display_price(plan.get('invalidation_price'))}</code>")
                if plan.get("confirmation_allowed") is False:
                    line += "｜市場環境暫停確認"
                if "ADL_HIGH" in plan.get("reasons", []):
                    line += "｜ADL 高"
                levels = plan["reference_levels"]
                if levels:
                    line += (f"\n　4H 情境進場 <code>{display_price(levels['entry_price'])}</code>"
                             f"｜停損 <code>{display_price(levels['stop_price'])}</code>（距 {levels['stop_distance_pct']:.2f}%）"
                             f"｜停利 1R <code>{display_price(levels['tp1_price'])}</code>"
                             f"／2R <code>{display_price(levels['tp2_price'])}</code>")
        lines.append(line)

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
    messages.extend(build_monitor_summary_messages(
        entry_screening, metadata, rows, pre_breakout,
    ))
    if early_warning is not None:
        from early_warning import messages as early_messages
        messages.extend(early_messages(early_warning, observed_at, formal_report=entry_screening))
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
        from early_warning import read_json as read_early_warning
        messages = build_messages(
            metadata,
            rows,
            derivative_metadata=derivative_metadata,
            derivatives=derivatives,
            research_status=research_status,
            pending_execution=pending_execution,
            pre_breakout=pre_breakout,
            early_warning=read_early_warning(args.ranking.parent / 'early_warning.json'),
        )
        research_message=build_research_summary(args.ranking.parent)
        if research_message:
            messages.append(research_message)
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
