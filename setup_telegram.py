#!/usr/bin/env python3
"""Interactively configure a Telegram bot without exposing its token in chat."""

from __future__ import annotations

import argparse
import getpass
import json
import os
from pathlib import Path
from typing import Any

from telegram_delivery import DEFAULT_CONFIG, TelegramClient, TelegramError


def chat_from_update(update: dict[str, Any]) -> dict[str, Any] | None:
    message = update.get("message") or update.get("channel_post")
    return message.get("chat") if isinstance(message, dict) else None


def chat_label(chat: dict[str, Any]) -> str:
    title = chat.get("title") or " ".join(
        part for part in (chat.get("first_name"), chat.get("last_name")) if part
    ) or chat.get("username") or "unnamed"
    return f"{title} [{chat.get('type', 'unknown')}] id={chat.get('id')}"


def select_chat(updates: list[dict[str, Any]]) -> dict[str, Any]:
    chats: dict[str, dict[str, Any]] = {}
    for update in updates:
        chat = chat_from_update(update)
        if chat and chat.get("id") is not None:
            chats[str(chat["id"])] = chat
    choices = list(chats.values())
    if not choices:
        raise TelegramError("沒有找到對話。請先在 Telegram 對 Bot 傳送 /start，再重新執行設定。")
    if len(choices) == 1:
        print(f"找到對話：{chat_label(choices[0])}")
        return choices[0]
    print("找到多個對話：")
    for index, chat in enumerate(choices, start=1):
        print(f"  {index}. {chat_label(chat)}")
    while True:
        answer = input(f"選擇接收位置 [1-{len(choices)}]: ").strip()
        if answer.isdigit() and 1 <= int(answer) <= len(choices):
            return choices[int(answer) - 1]


def write_config(path: Path, token: str, chat: dict[str, Any], bot: dict[str, Any]) -> None:
    payload = {
        "bot_token": token,
        "chat_id": str(chat["id"]),
        "bot_username": bot.get("username", ""),
        "chat_type": chat.get("type", ""),
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    print("Token 只會寫入本機設定檔，不會顯示在畫面上。")
    token = getpass.getpass("請貼上 BotFather 提供的 Bot Token: ").strip()
    try:
        client = TelegramClient(token)
        bot = client.get_me()
        print(f"Bot 驗證成功：@{bot.get('username', 'unknown')}")
        input("請先在 Telegram 對這個 Bot 傳送 /start，完成後按 Enter 繼續...")
        chat = select_chat(client.get_updates())
        write_config(args.config, token, chat, bot)
        print(f"設定已儲存：{args.config}（權限 600）")
        client.send_html(chat["id"], "✅ <b>Binance 強勢排名 Bot 設定完成</b>\n之後將於每日 08:00:05 啟動 Top 50 流程。")
        print("Telegram 測試訊息已送出。")
        return 0
    except (TelegramError, OSError, json.JSONDecodeError) as exc:
        print(f"設定失敗：{exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
