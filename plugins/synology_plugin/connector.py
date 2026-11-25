from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import logging.handlers
import os
import sys
import time
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs

import yaml
import aiohttp
from aiohttp import web

from synology_client import SynologyClient

_DEFAULT_CONFIG = os.path.join(os.path.dirname(__file__), "config.yaml")
CONFIG_FILE = os.environ.get("SYNOLOGY_CONFIG") or ("/app/synology_config.yaml" if os.path.exists("/app/synology_config.yaml") else None) or _DEFAULT_CONFIG


def load_plugin_config(path: str = CONFIG_FILE) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def setup_logging(cfg: dict, app_id: str) -> logging.Logger:
    log_cfg = cfg.get("log", {})
    log_file = log_cfg.get("file", "synology.log")
    log_level = log_cfg.get("level", "INFO")
    max_size_mb = log_cfg.get("max_size_mb", 10)
    backup_count = log_cfg.get("backup_count", 5)

    storage_dir = cfg.get("storage_dir", ".ilink-bridge")
    log_dir = os.path.join(storage_dir, "logs")
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger(f"synology-{app_id}")
    logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))
    logger.propagate = False

    if not logger.handlers:
        handler = logging.handlers.RotatingFileHandler(
            os.path.join(log_dir, log_file),
            maxBytes=max_size_mb * 1024 * 1024,
            backupCount=backup_count,
            encoding="utf-8",
        )
        fmt = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(fmt)
        logger.addHandler(handler)

        console = logging.StreamHandler()
        console.setFormatter(fmt)
        logger.addHandler(console)

    return logger


class SynologyConnector:
    """Synology Chat upstream connector for bridge-main."""

    def __init__(self, cfg: dict, logger: logging.Logger):
        self.cfg = cfg
        self.logger = logger

        self.bridge_url = cfg["bridge_url"].rstrip("/")
        self.app_id = cfg.get("app_id", "synology_main")
        self.app_secret = cfg.get("app_secret", "")
        self.mode = cfg.get("mode", "upstream")

        synology_cfg = cfg.get("synology", {})
        self.synology_api_endpoint = synology_cfg.get("api_endpoint", "")
        self.webhook_secret = synology_cfg.get("webhook_secret", "")
        self.webhook_port = synology_cfg.get("webhook_port", 8086)
        self.webhook_host = synology_cfg.get("webhook_host", "0.0.0.0")
        self.webhook_path = synology_cfg.get("webhook_path", "/webhook")

        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._synology_client: Optional[SynologyClient] = None
        self._http_runner: Optional[web.AppRunner] = None
        self._running = True
        self._user_map: dict[str, str] = {}  # chat_id -> synology user_id

    async def start(self):
        """Main entry: start HTTP server + WS client."""
        self._synology_client = SynologyClient(
            api_endpoint=self.synology_api_endpoint,
            log_fn=lambda m, *a: self.logger.info("[synology] %s", m % a if a else m),
        )

        http_task = asyncio.create_task(self._start_http_server())

        self.logger.info("Starting connector (app_id=%s)", self.app_id)

        while self._running:
            try:
                await self._connect_to_bridge()
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error("Connection error: %s", e)

            if self._running:
                self.logger.info("Reconnecting in 5s...")
                await asyncio.sleep(5)

        if self._http_runner:
            await self._http_runner.cleanup()

    async def _start_http_server(self):
        """Start HTTP server to receive outgoing webhooks from Synology Chat."""
        app = web.Application()
        app.router.add_post(self.webhook_path, self._handle_webhook)
        app.router.add_get("/health", self._handle_health)

        self._http_runner = web.AppRunner(app)
        await self._http_runner.setup()
        site = web.TCPSite(self._http_runner, self.webhook_host, self.webhook_port)
        await site.start()
        self.logger.info(
            "HTTP server listening on %s:%d%s",
            self.webhook_host, self.webhook_port, self.webhook_path,
        )

    async def _handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _handle_webhook(self, request: web.Request) -> web.Response:
        """Handle outgoing webhook from Synology Chat."""
        try:
            body = await request.text()
            data = parse_qs(body)

            token = data.get("token", [""])[0]
            if self.webhook_secret and token != self.webhook_secret:
                self.logger.warning("Webhook auth failed")
                return web.json_response({"error": "unauthorized"}, status=401)

            user_id = data.get("user_id", [""])[0]
            username = data.get("username", [""])[0]
            text = data.get("text", [""])[0]
            channel_id = data.get("channel_id", [""])[0]
            channel_name = data.get("channel_name", [""])[0]
            post_id = data.get("post_id", [""])[0]
            trigger_word = data.get("trigger_word", [""])[0]

            if not user_id or not text:
                return web.json_response({"error": "missing data"}, status=400)

            content = text
            if trigger_word and content.lower().startswith(trigger_word.lower()):
                content = content[len(trigger_word):].strip()

            chat_id = f"synology_{user_id}"
            if channel_id:
                chat_id = f"synology_ch{channel_id}_{user_id}"

            self._user_map[chat_id] = user_id

            self.logger.info(
                "Webhook: user=%s(%s) channel=%s text=%.60s",
                username, user_id, channel_name, content,
            )

            await self._send_to_bridge(
                user_id=user_id,
                username=username,
                content=content,
                channel_id=channel_id,
                channel_name=channel_name,
                post_id=post_id,
                chat_id=chat_id,
            )

            return web.json_response({"status": "ok"})

        except Exception as e:
            self.logger.error("Webhook error: %s", e)
            return web.json_response({"error": str(e)}, status=500)

    async def _send_to_bridge(
        self,
        user_id: str,
        username: str,
        content: str,
        channel_id: str = "",
        channel_name: str = "",
        post_id: str = "",
        chat_id: str = "",
    ):
        """Forward message from Synology Chat to bridge-main via WS."""
        if not self._ws or self._ws.closed:
            self.logger.warning("WS not connected, dropping message")
            return

        payload = {
            "type": "message.received",
            "request_id": f"syno_{post_id or int(time.time())}",
            "from": chat_id or f"synology_{user_id}",
            "sender_name": username,
            "content": content,
            "message_type": "text",
        }
        if channel_id:
            payload["group_id"] = f"synology_ch{channel_id}"

        try:
            await self._ws.send_json(payload)
            self.logger.info("Sent to bridge: %s -> %.60s", chat_id, content)
        except Exception as e:
            self.logger.error("Send to bridge error: %s", e)

    async def _connect_to_bridge(self):
        """Connect to bridge-main via WebSocket."""
        ws_url = f"{self.bridge_url}/ws/{self.mode}"
        self.logger.info("Connecting to %s", ws_url)

        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(ws_url) as ws:
                self._ws = ws
                self._session = session
                self.logger.info("Connected to %s", ws_url)

                await ws.send_json({
                    "type": "connect",
                    "app_id": self.app_id,
                    "app_secret": self.app_secret,
                })

                resp = await ws.receive(timeout=10)
                if resp.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(resp.data)
                    if data.get("type") == "connect.error":
                        self.logger.warning("Auth failed: %s", data)
                        await asyncio.sleep(10)
                        return
                    elif data.get("type") == "connect.ok":
                        self.logger.info("Authenticated: session=%s", data.get("session_id"))
                    else:
                        self.logger.warning("Unexpected response: %s", data)
                        return
                else:
                    self.logger.warning("WS error: %s", resp)
                    return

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
                                asyncio.create_task(self._handle_bridge_send(data))
                            elif msg_type == "file.send":
                                asyncio.create_task(self._handle_bridge_file_send(data))
                            elif msg_type == "message.typing":
                                pass
                            else:
                                self.logger.info("Unknown bridge msg: %s", msg_type)
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                            break
                except Exception as e:
                    self.logger.error("WS loop error: %s", e)
                finally:
                    self._ws = None
                    self._session = None

    async def _handle_bridge_send(self, data: dict):
        """Handle message.send from bridge-main, forward to Synology Chat."""
        to_user = data.get("to", "")
        content = data.get("content", "")
        if not to_user or not content:
            return

        synology_user_id = self._user_map.get(to_user, to_user)
        if synology_user_id.startswith("synology_"):
            synology_user_id = synology_user_id.replace("synology_ch", "").replace("synology_", "")
            if "_" in synology_user_id:
                synology_user_id = synology_user_id.split("_")[-1]

        self.logger.info("Sending to Synology Chat: %s (user_id=%s) -> %.60s", to_user, synology_user_id, content)

        if self._synology_client:
            ok = await self._synology_client.send_text(synology_user_id, content)
            self.logger.info("Send result: %s", ok)

    async def _handle_bridge_file_send(self, data: dict):
        """Handle file.send from bridge-main, forward to Synology Chat."""
        to_user = data.get("to", "")
        file_data_b64 = data.get("file_data", "")
        file_name = data.get("file_name", "file")
        if not to_user or not file_data_b64:
            return

        synology_user_id = self._user_map.get(to_user, to_user)
        if synology_user_id.startswith("synology_"):
            synology_user_id = synology_user_id.replace("synology_ch", "").replace("synology_", "")
            if "_" in synology_user_id:
                synology_user_id = synology_user_id.split("_")[-1]

        import base64
        file_bytes = base64.b64decode(file_data_b64)
        self.logger.info("Sending file to Synology Chat: %s (user_id=%s) -> %s (%d bytes)", to_user, synology_user_id, file_name, len(file_bytes))

        if self._synology_client:
            ok = await self._synology_client.send_file(synology_user_id, file_bytes, file_name)
            self.logger.info("Send file result: %s", ok)


async def main():
    cfg = load_plugin_config()
    app_id = cfg.get("app_id", "synology_main")

    logger = setup_logging(cfg, app_id)

    if not cfg.get("enabled", True):
        logger.info("Disabled by config")
        return

    connector = SynologyConnector(cfg, logger)
    await connector.start()


if __name__ == "__main__":
    asyncio.run(main())
