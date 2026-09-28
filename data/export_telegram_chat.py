"""Export every message from one Telegram dialog.

Required environment variables:
    TELEGRAM_API_ID: integer from https://my.telegram.org
    TELEGRAM_API_HASH: application hash from https://my.telegram.org

Optional environment variables:
    TELEGRAM_PHONE: phone number used for the Telegram account
    TELEGRAM_SESSION: session file path (default: data/telegram_user)

The first run may ask for the Telegram login code and, if enabled, the
two-factor authentication password.  The resulting session is kept locally
so later runs do not need to log in again.

Output:
    trading_room/messages.jsonl
    trading_room/manifest.json

Only message data and media metadata are exported; media files are not
downloaded.  Use --download-media if local media copies are also wanted.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.errors import RPCError


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CHAT_TITLE = "신따 트레이딩룸"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "trading_room"
DEFAULT_OUTPUT = DEFAULT_OUTPUT_DIR / "messages.jsonl"
DEFAULT_MANIFEST = DEFAULT_OUTPUT_DIR / "manifest.json"
DEFAULT_SESSION = Path(__file__).with_name("telegram_user")

# Load the repository-root .env before reading TELEGRAM_* variables. Existing
# process environment variables take precedence by default.
load_dotenv(PROJECT_ROOT / ".env")


def env_required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"환경변수 {name}가 없습니다. Telegram 사용자 API 자격증명을 설정하세요."
        )
    return value


def iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def entity_name(entity: Any) -> str:
    if getattr(entity, "title", None):
        return entity.title
    first = getattr(entity, "first_name", "") or ""
    last = getattr(entity, "last_name", "") or ""
    username = getattr(entity, "username", None)
    return (f"{first} {last}".strip() or (f"@{username}" if username else ""))


def media_metadata(message: Any) -> dict[str, Any] | None:
    media = getattr(message, "media", None)
    if media is None:
        return None

    result: dict[str, Any] = {"type": type(media).__name__}
    document = getattr(media, "document", None)
    photo = getattr(media, "photo", None)
    if document is not None:
        result.update(
            {
                "document_id": getattr(document, "id", None),
                "access_hash": getattr(document, "access_hash", None),
                "mime_type": getattr(document, "mime_type", None),
                "size": getattr(document, "size", None),
                "duration": getattr(document, "duration", None),
                "filename": next(
                    (
                        getattr(attribute, "file_name", None)
                        for attribute in getattr(document, "attributes", [])
                        if getattr(attribute, "file_name", None)
                    ),
                    None,
                ),
            }
        )
    if photo is not None:
        result.update(
            {
                "photo_id": getattr(photo, "id", None),
                "access_hash": getattr(photo, "access_hash", None),
                "width": getattr(photo, "w", None),
                "height": getattr(photo, "h", None),
            }
        )
    return result


def message_record(message: Any, sender: Any | None) -> dict[str, Any]:
    sender_name = entity_name(sender) if sender is not None else None
    return {
        "id": message.id,
        "date": iso(message.date),
        "edit_date": iso(getattr(message, "edit_date", None)),
        "sender_id": message.sender_id,
        "sender_name": sender_name,
        "sender_username": getattr(sender, "username", None),
        "text": message.message or "",
        "reply_to_message_id": getattr(
            getattr(message, "reply_to", None), "reply_to_msg_id", None
        ),
        "reply_to_top_id": getattr(
            getattr(message, "reply_to", None), "reply_to_top_id", None
        ),
        "grouped_id": message.grouped_id,
        "post_author": message.post_author,
        "views": message.views,
        "forwards": message.forwards,
        "reactions": message.reactions.to_dict() if message.reactions else None,
        "media": media_metadata(message),
        "service": bool(getattr(message, "action", None)),
    }


async def run(args: argparse.Namespace) -> int:
    try:
        api_id = int(env_required("TELEGRAM_API_ID"))
        api_hash = env_required("TELEGRAM_API_HASH")
    except (RuntimeError, ValueError) as exc:
        print(f"설정 오류: {exc}", file=sys.stderr)
        print(
            "예: $env:TELEGRAM_API_ID='123456'; "
            "$env:TELEGRAM_API_HASH='...'; "
            "python data/export_telegram_chat.py",
            file=sys.stderr,
        )
        return 2

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    session = os.getenv("TELEGRAM_SESSION", str(DEFAULT_SESSION))
    phone = os.getenv("TELEGRAM_PHONE")

    client = TelegramClient(session, api_id, api_hash)
    try:
        await client.start(phone=phone)
        dialogs = await client.get_dialogs()
        matches = [dialog for dialog in dialogs if dialog.name == args.chat_title]
        if not matches:
            available = sorted(dialog.name for dialog in dialogs if dialog.name)
            print(f'채팅방을 찾지 못했습니다: "{args.chat_title}"', file=sys.stderr)
            print("현재 계정의 채팅방 일부:", file=sys.stderr)
            for name in available[:30]:
                print(f"  - {name}", file=sys.stderr)
            return 3
        if len(matches) > 1:
            print(
                f'동일한 이름의 채팅방이 {len(matches)}개라서 중단합니다: "{args.chat_title}"',
                file=sys.stderr,
            )
            return 4

        dialog = matches[0]
        print(f'수집 시작: "{args.chat_title}" (entity={dialog.id})')
        count = 0
        first_id: int | None = None
        last_id: int | None = None
        media_dir = args.output.with_name(args.output.stem + "_media")

        with args.output.open("w", encoding="utf-8", newline="\n") as output:
            async for message in client.iter_messages(dialog.entity, reverse=True):
                sender = await message.get_sender()
                record = message_record(message, sender)
                if args.download_media and message.media:
                    media_dir.mkdir(parents=True, exist_ok=True)
                    record["downloaded_media"] = await message.download_media(
                        file=str(media_dir)
                    )
                output.write(json.dumps(record, ensure_ascii=False) + "\n")
                count += 1
                first_id = message.id if first_id is None else first_id
                last_id = message.id
                if count % 1000 == 0:
                    output.flush()
                    print(f"  {count:,}개 처리...")

        manifest = {
            "chat_title": args.chat_title,
            "chat_id": dialog.id,
            "chat_name": dialog.name,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "message_count": count,
            "first_message_id": first_id,
            "last_message_id": last_id,
            "messages_file": str(args.output),
            "media_downloaded": bool(args.download_media),
        }
        args.manifest.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"완료: {count:,}개 메시지 -> {args.output}")
        print(f"메타데이터 -> {args.manifest}")
        return 0
    except RPCError as exc:
        print(f"Telegram API 오류: {exc}", file=sys.stderr)
        return 5
    finally:
        await client.disconnect()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export every message from a Telegram dialog")
    parser.add_argument("--chat-title", default=DEFAULT_CHAT_TITLE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument(
        "--download-media",
        action="store_true",
        help="메시지에 첨부된 미디어 파일도 다운로드",
    )
    return parser.parse_args()


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        print("사용자에 의해 중단되었습니다.", file=sys.stderr)
        raise SystemExit(130)
