from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Optional

import yaml
import aiohttp

from plugins.ilink_plugin.client import ILinkClient
from plugins.ilink_plugin.send import ILinkSender

CONFIG_FILE = os.path.join(os.path.dirname(__file__), "config.yaml")


def load_plugin_config(path: str = CONFIG_FILE) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


async def main():
    cfg = load_plugin_config()
    if not cfg.get("enabled", True):
        print("[ilink-connector] Disabled by config")
        return

    bridge_url = cfg["bridge_url"].rstrip("/")
    mode = cfg.get("mode", "upstream")
    ws_url = f"{bridge_url}/ws/{mode}"
    app_id = cfg["app_id"]
    app_secret = cfg["app_secret"]

    print(f"[ilink-connector] Starting (app_id={app_id}, ws={ws_url})")

    token_data = None
    ilink_sender = None
    ilink_client = None
    running = True

    while running:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(ws_url) as ws:
                    print(f"[ilink-connector] Connected to {ws_url}")

                    await ws.send_json({
                        "type": "connect",
                        "app_id": app_id,
                        "app_secret": app_secret,
                    })

                    resp = await ws.receive(timeout=10)
                    if resp.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(resp.data)
                        if data.get("type") == "connect.error":
                            print(f"[ilink-connector] Auth failed: {data}")
                            await asyncio.sleep(10)
                            continue
                        elif data.get("type") == "connect.ok":
                            print(f"[ilink-connector] Authenticated: session={data.get('session_id')}")
                        else:
                            print(f"[ilink-connector] Unexpected response: {data}")
                            continue
                    else:
                        print(f"[ilink-connector] WS error: {resp}")
                        continue

                    auth_dir = os.path.join(
                        os.path.dirname(os.path.abspath(__file__)),
                        "..", "..", ".ilink-bridge", "auth"
                    )
                    from plugins.ilink_plugin.ilink_auth import load_token, TokenData

                    if ilink_sender is None:
                        token_data = load_token(auth_dir)
                        if token_data is None:
                            from plugins.ilink_plugin.ilink_auth import login
                            print("[ilink-connector] No saved token, starting QR login...")
                            bot_type = os.environ.get("ILINK_BOT_TYPE", "3")
                            base_url = os.environ.get("ILINK_BASE_URL", "https://ilinkai.weixin.qq.com")
                            token_data = await login(
                                base_url=base_url,
                                bot_type=bot_type,
                                storage_dir=auth_dir,
                                log_fn=lambda m: print(f"[ilink-auth] {m}"),
                            )

                        cdn_base_url = os.environ.get(
                            "ILINK_CDN_URL",
                            "https://novac2c.cdn.weixin.qq.com/c2c",
                        )
                        ilink_sender = ILinkSender(
                            base_url=token_data.base_url or "https://ilinkai.weixin.qq.com",
                            cdn_base_url=cdn_base_url,
                            token=token_data.token,
                        )

                    if ilink_client is None:
                        ilink_client = ILinkClient(
                            base_url=token_data.base_url or "https://ilinkai.weixin.qq.com",
                            token=token_data.token,
                            poll_timeout=38,
                            log_fn=lambda m: print(f"[ilink-client] {m}"),
                            on_message=lambda msg: _on_ilink_message(ws, msg),
                        )

                    poll_task = asyncio.create_task(ilink_client.start())

                    try:
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                data = json.loads(msg.data)
                                msg_type = data.get("type", "")
                                if msg_type == "ping":
                                    await ws.send_json({"type": "pong", "request_id": data.get("request_id", "")})
                                elif msg_type == "pong":
                                    pass
                                elif msg_type == "message.send":
                                    asyncio.create_task(_handle_send(data, ilink_sender))
                                elif msg_type == "file.send":
                                    asyncio.create_task(_handle_file_send(data, ilink_sender))
                                elif msg_type == "message.typing":
                                    await _handle_typing(data, ilink_sender)
                                else:
                                    print(f"[ilink-connector] Unknown bridge msg: {msg_type}")
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                                break
                    except Exception as e:
                        print(f"[ilink-connector] WS loop error: {e}")
                    finally:
                        poll_task.cancel()
                        try:
                            await poll_task
                        except asyncio.CancelledError:
                            pass

                    if ilink_client:
                        await ilink_client.stop()

        except aiohttp.ClientError as e:
            print(f"[ilink-connector] Connection error: {e}")
        except asyncio.CancelledError:
            running = False
            break
        except Exception as e:
            print(f"[ilink-connector] Unexpected error: {e}")

        if running:
            print(f"[ilink-connector] Reconnecting in 5s...")
            await asyncio.sleep(5)


async def _on_ilink_message(ws: aiohttp.ClientWebSocketResponse, msg) -> None:
    if ws.closed:
        return
    payload = {
        "type": "message.received",
        "request_id": f"ilink_{msg.message_id}",
        "from": msg.from_user_id,
        "sender_name": "",
        "content": msg.text_content,
        "message_type": "text",
        "context_token": msg.context_token,
    }
    if msg.group_id:
        payload["group_id"] = msg.group_id
    try:
        await ws.send_json(payload)
    except Exception as e:
        print(f"[ilink-connector] Send to bridge error: {e}")


async def _handle_send(data: dict, sender: ILinkSender) -> None:
    to_user = data.get("to", "")
    content = data.get("content", "")
    context_token = data.get("context_token", "")
    if to_user and content:
        print(f"[ilink-connector] Sending text to {to_user}: {content[:60]}")
        await sender.send_text(to_user, content, context_token)


async def _handle_file_send(data: dict, sender: ILinkSender) -> None:
    to_user = data.get("to", "")
    file_data_b64 = data.get("file_data", "")
    file_name = data.get("file_name", "file")
    context_token = data.get("context_token", "")
    if to_user and file_data_b64:
        import base64
        file_bytes = base64.b64decode(file_data_b64)
        print(f"[ilink-connector] Sending file to {to_user}: {file_name} ({len(file_bytes)} bytes)")
        await sender.send_file(to_user, file_bytes, file_name, context_token)


async def _handle_typing(data: dict, sender: ILinkSender) -> None:
    to_user = data.get("to", "")
    if to_user:
        await sender.send_typing(to_user)


if __name__ == "__main__":
    asyncio.run(main())
