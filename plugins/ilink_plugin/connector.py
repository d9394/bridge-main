from __future__ import annotations

import asyncio
import json
import logging
import logging.handlers
import os
import sys
import time
from pathlib import Path
from typing import Any, Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

import yaml
import aiohttp

from plugins.ilink_plugin.client import ILinkClient
from plugins.ilink_plugin.send import ILinkSender
from plugins.ilink_plugin.reminder import WeChatReminderScheduler

_DEFAULT_CONFIG = os.path.join(os.path.dirname(__file__), "config.yaml")
CONFIG_FILE = (
    os.environ.get("ILINK_CONFIG")
    or ("/app/ilink_config.yaml" if os.path.exists("/app/ilink_config.yaml") else None)
    or _DEFAULT_CONFIG
)


def load_plugin_config(path: str = CONFIG_FILE) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def setup_logging(cfg: dict, app_id: str) -> logging.Logger:
    log_cfg = cfg.get("log", {})
    log_file = log_cfg.get("file", "ilink.log")
    log_level = log_cfg.get("level", "INFO")
    max_size_mb = log_cfg.get("max_size_mb", 10)
    backup_count = log_cfg.get("backup_count", 5)

    storage_dir = cfg.get("storage_dir", ".ilink-bridge")
    log_dir = os.path.join(storage_dir, "logs")
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger(f"ilink-{app_id}")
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


class SendRateLimiter:
    """Paces outbound sends so the WeChat iLink server never throttles us.

    Empirically (2026-11-11): 10 messages within ~40s were all delivered, but
    the 11th was rejected with ret=-2 "prepare failed", and during the cooldown
    after a rejection messages were accepted (message_id) yet silently never
    delivered. So every outbound send must await acquire() first. Callers that
    exceed the pace simply wait (in-memory queueing), and once the rolling
    window frees up the queue drains automatically at min_interval pace.
    """

    def __init__(self, min_interval: float = 4.0, max_burst: int = 8,
                 window: float = 60.0, log_fn=None):
        self.min_interval = float(min_interval)
        self.max_burst = int(max_burst)
        self.window = float(window)
        self.log = log_fn or (lambda m: None)
        self._lock = asyncio.Lock()
        self._times: list = []
        self._waiting = 0

    async def acquire(self) -> None:
        self._waiting += 1
        try:
            while True:
                wait = 0.0
                async with self._lock:
                    now = time.time()
                    self._times = [t for t in self._times if now - t < self.window]
                    if self._times:
                        wait = max(self._times[-1] + self.min_interval - now, 0.0)
                        if len(self._times) >= self.max_burst:
                            wait = max(wait, self._times[0] + self.window - now)
                    if wait <= 0:
                        self._times.append(now)
                        return
                self.log("delaying outbound send %.1fs (pending=%d)" % (wait, self._waiting))
                await asyncio.sleep(min(wait, 5.0))
        finally:
            self._waiting -= 1


class ParkQueue:
    """Parked outbound texts: when the WeChat iLink server hard-rejects a send
    (ret=-2 "prepare failed" -- the hourly proactive-message quota wall), the
    message is parked here instead of being dropped. A background flusher
    retries parked messages every flush_interval seconds, and any inbound
    message from a user (which opens a fresh proactive window) triggers an
    immediate flush for that user. Each per-user queue is capped; on overflow
    the OLDEST messages are dropped. Files are not parked (file.send keeps its
    own retry-then-drop behavior) because parked file payloads would be large.
    """

    def __init__(self, sender_getter, rate_limiter, max_per_user: int = 20,
                 flush_interval: float = 60.0, log_fn=None,
                 window: Optional["ProactiveWindow"] = None,
                 reminder_text: str = ""):
        self.get_sender = sender_getter
        self.rate_limiter = rate_limiter
        self.max_per_user = int(max_per_user)
        self.flush_interval = float(flush_interval)
        self.log = log_fn or (lambda m: None)
        self.window = window
        self.reminder_text = reminder_text
        self._q: dict[str, list] = {}
        self._lock = asyncio.Lock()
        self._flushing = asyncio.Lock()

    async def park(self, to_user: str, content: str, context_token: str = "") -> None:
        async with self._lock:
            q = self._q.setdefault(to_user, [])
            q.append((content, context_token))
            dropped = 0
            while len(q) > self.max_per_user:
                q.pop(0)
                dropped += 1
            qlen = len(q)
        self.log("parked text for %s (queue=%d, dropped_oldest=%d)" % (to_user, qlen, dropped))

    def pending(self, to_user: str = "") -> int:
        if to_user:
            return len(self._q.get(to_user) or [])
        return sum(len(v) for v in self._q.values())

    async def flush(self, to_user: str = "") -> None:
        if self.get_sender() is None:
            return
        if self._flushing.locked():
            return  # a flush is already running; it covers this request too
        async with self._flushing:
            sender = self.get_sender()
            targets = [to_user] if to_user else list(self._q.keys())
            for u in targets:
                try:
                    await self._flush_user(u, sender)
                except Exception as e:
                    self.log("flush %s error: %s" % (u, e))

    async def _flush_user(self, to_user: str, sender) -> None:
        sent = 0
        while True:
            # Proactive window exhausted: stop draining (no wasted API calls),
            # remind once, wait for the user's inbound to re-open the window.
            if self.window is not None and not await self.window.allow(to_user):
                n = self.pending(to_user)
                self.log("flush %s: proactive window exhausted (parked=%d)" % (to_user, n))
                if n > 0 and await self.window.take_reminder_slot(to_user):
                    async with self._lock:
                        qq = self._q.get(to_user) or []
                        tok = qq[0][1] if qq else ""
                    try:
                        await self.rate_limiter.acquire()
                        ok = await sender.send_text(to_user, self.reminder_text.format(n=n), tok)
                        self.log("window reminder to %s result: %s" % (to_user, ok))
                    except Exception as e:
                        self.log("window reminder to %s error: %s" % (to_user, e))
                break
            async with self._lock:
                q = self._q.get(to_user) or []
                if not q:
                    break
                item = q[0]
            await self.rate_limiter.acquire()
            ok = await sender.send_text(to_user, item[0], item[1])
            if not ok:
                self.log("flush to %s still rejected (parked=%d)" % (to_user, len(q)))
                break
            if self.window is not None:
                await self.window.record(to_user)
            async with self._lock:
                qq = self._q.get(to_user) or []
                if qq and qq[0] is item:
                    qq.pop(0)
            sent += 1
        if sent or self.pending(to_user):
            self.log("flush to %s done: sent=%d parked=%d" % (to_user, sent, self.pending(to_user)))

    async def flusher(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval)
            try:
                await self.flush()
            except Exception as e:
                self.log("flusher error: %s" % e)


class ProactiveWindow:
    """Per-user outbound window for the WeChat iLink proactive-message quota.

    Empirically the server allows roughly 10 outbound messages per inbound
    message from the user (the ret=-2 "prepare failed" quota wall is the 11th).
    After outbound_limit successful sends (default 9, leaving one slot for the
    reminder itself), further texts are parked without touching the API and a
    one-shot reminder asks the user to send any message to re-open the window.
    The counter resets on every inbound message from that user.
    """

    def __init__(self, outbound_limit: int = 9, log_fn=None):
        self.limit = max(1, int(outbound_limit))
        self.log = log_fn or (lambda m: None)
        self._sent: dict[str, int] = {}
        self._reminded: set[str] = set()
        self._lock = asyncio.Lock()

    async def on_inbound(self, user_id: str) -> None:
        async with self._lock:
            prev = self._sent.get(user_id, 0)
            was_reminded = user_id in self._reminded
            self._sent[user_id] = 0
            self._reminded.discard(user_id)
        if prev or was_reminded:
            self.log("window for %s re-opened by inbound (sent=%d)" % (user_id, prev))

    async def allow(self, user_id: str) -> bool:
        async with self._lock:
            return self._sent.get(user_id, 0) < self.limit

    async def record(self, user_id: str) -> None:
        async with self._lock:
            self._sent[user_id] = self._sent.get(user_id, 0) + 1
            n = self._sent[user_id]
        if n >= self.limit:
            self.log("window for %s exhausted (%d/%d sent)" % (user_id, n, self.limit))

    async def take_reminder_slot(self, user_id: str) -> bool:
        """True exactly once per exhausted window, for the reminder send."""
        async with self._lock:
            if self._sent.get(user_id, 0) < self.limit or user_id in self._reminded:
                return False
            self._reminded.add(user_id)
            return True


async def main():
    cfg = load_plugin_config()
    app_id = cfg.get("app_id", "ilink_main")

    logger = setup_logging(cfg, app_id)

    if not cfg.get("enabled", True):
        logger.info("Disabled by config")
        return

    bridge_url = cfg["bridge_url"].rstrip("/")
    mode = cfg.get("mode", "upstream")
    ws_url = f"{bridge_url}/ws/{mode}"
    app_secret = cfg["app_secret"]
    storage_dir = cfg.get("storage_dir", ".ilink-bridge")

    logger.info("Starting (app_id=%s, ws=%s)", app_id, ws_url)

    # Outbound pacing: WeChat iLink throttles bursts (ret=-2 "prepare failed")
    # and can silently drop messages sent during the cooldown. Every send waits
    # for its turn; excess messages queue up and drain automatically.
    rl_cfg = cfg.get("send_rate_limit", {}) or {}
    rate_limiter = SendRateLimiter(
        min_interval=rl_cfg.get("min_interval", 4.0),
        max_burst=rl_cfg.get("max_burst", 8),
        window=rl_cfg.get("window", 60.0),
        log_fn=lambda m: logger.info("[ratelimit] %s", m),
    )
    rl_max_retries = int(rl_cfg.get("max_retries", 3))

    # Parked-sends: quota-wall rejections (ret=-2) are retried here instead of
    # being dropped; the flusher retries every park_flush_interval seconds and
    # inbound messages trigger an immediate flush (new proactive window).
    sender_holder = {"sender": None}
    # Proactive window: ~10 outbound msgs allowed per inbound; after limit
    # (default 9) further texts are parked directly and the user is reminded
    # once that a WeChat inbound message is needed to re-open the window.
    pw_cfg = cfg.get("proactive_window", {}) or {}
    window = ProactiveWindow(
        outbound_limit=pw_cfg.get("outbound_limit", 9),
        log_fn=lambda m: logger.info("[window] %s", m),
    )
    pw_reminder_text = pw_cfg.get(
        "reminder_text",
        "⏳ 微信通道回复额度已用完，还有 {n} 条消息排队中。请回复任意内容（如「继续」）继续接收。",
    )
    park_queue = ParkQueue(
        sender_getter=lambda: sender_holder["sender"],
        rate_limiter=rate_limiter,
        max_per_user=int(rl_cfg.get("park_queue_max", 20)),
        flush_interval=float(rl_cfg.get("park_flush_interval", 60.0)),
        log_fn=lambda m: logger.info("[park] %s", m),
        window=window,
        reminder_text=pw_reminder_text,
    )

    reminder_config = cfg.get("wechat_reminder", {})
    data_dir = os.path.join(storage_dir, "data")
    os.makedirs(data_dir, exist_ok=True)
    data_file = os.path.join(data_dir, f"{app_id}_reminders.json")

    async def send_reminder(user_id, message, context_token):
        if ilink_sender is None:
            logger.warning("Cannot send reminder: iLink sender not initialized")
            return
        try:
            await rate_limiter.acquire()
            logger.info("Sending reminder to %s: %.60s", user_id, message)
            ok = await ilink_sender.send_text(user_id, message, context_token)
            logger.info("Send reminder to %s result: %s", user_id, ok)
        except Exception as e:
            logger.error("Send reminder error: %s", e)

    reminder_scheduler = WeChatReminderScheduler(
        data_file=data_file,
        reminder_hours=reminder_config.get("reminder_hours", [22, 23]),
        reminder_message=reminder_config.get("reminder_message", "⏰ 此对话已超过{hours}小时未活跃，请发送消息以维持通道。"),
        check_interval=reminder_config.get("check_interval", 60),
        on_send_reminder=send_reminder,
        log_fn=lambda m: logger.info("[reminder] %s", m),
    )

    token_data = None
    ilink_sender = None
    ilink_client = None
    running = True

    while running:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(ws_url) as ws:
                    logger.info("Connected to %s", ws_url)

                    await ws.send_json({
                        "type": "connect",
                        "app_id": app_id,
                        "app_secret": app_secret,
                    })

                    resp = await ws.receive(timeout=10)
                    if resp.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(resp.data)
                        if data.get("type") == "connect.error":
                            logger.warning("Auth failed: %s", data)
                            await asyncio.sleep(10)
                            continue
                        elif data.get("type") == "connect.ok":
                            logger.info("Authenticated: session=%s", data.get("session_id"))
                        else:
                            logger.warning("Unexpected response: %s", data)
                            continue
                    else:
                        logger.warning("WS error: %s", resp)
                        continue

                    auth_dir = os.path.join(storage_dir, "auth")
                    from plugins.ilink_plugin.ilink_auth import load_token, TokenData

                    if ilink_sender is None:
                        token_data = load_token(auth_dir)
                        if token_data is None:
                            from plugins.ilink_plugin.ilink_auth import login
                            logger.info("No saved token, starting QR login...")
                            bot_type = os.environ.get("ILINK_BOT_TYPE", "3")
                            base_url = os.environ.get("ILINK_BASE_URL", "https://ilinkai.weixin.qq.com")
                            token_data = await login(
                                base_url=base_url,
                                bot_type=bot_type,
                                storage_dir=auth_dir,
                                log_fn=lambda m: logger.info("[auth] %s", m),
                            )

                        cdn_base_url = os.environ.get(
                            "ILINK_CDN_URL",
                            "https://novac2c.cdn.weixin.qq.com/c2c",
                        )
                        ilink_sender = ILinkSender(
                            base_url=token_data.base_url or "https://ilinkai.weixin.qq.com",
                            cdn_base_url=cdn_base_url,
                            token=token_data.token,
                            logger=logger,
                        )
                        sender_holder["sender"] = ilink_sender

                    if ilink_client is None:
                        ilink_client = ILinkClient(
                            base_url=token_data.base_url or "https://ilinkai.weixin.qq.com",
                            token=token_data.token,
                            poll_timeout=38,
                            log_fn=lambda m: logger.info("[client] %s", m),
                            on_message=lambda msg: _on_ilink_message(ws, msg, logger, reminder_scheduler, park_queue, window),
                        )

                    if not reminder_scheduler._running:
                        await reminder_scheduler.start()

                    poll_task = asyncio.create_task(ilink_client.start())
                    park_task = asyncio.create_task(park_queue.flusher())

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
                                    asyncio.create_task(_handle_send(data, ilink_sender, logger, rate_limiter, rl_max_retries, park_queue, window, pw_reminder_text))
                                elif msg_type == "file.send":
                                    asyncio.create_task(_handle_file_send(data, ilink_sender, logger, rate_limiter, rl_max_retries))
                                elif msg_type == "message.typing":
                                    await _handle_typing(data, ilink_sender, logger)
                                else:
                                    logger.info("Unknown bridge msg: %s", msg_type)
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                                break
                    except Exception as e:
                        logger.error("WS loop error: %s", e)
                    finally:
                        poll_task.cancel()
                        park_task.cancel()
                        try:
                            await poll_task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            pass
                        try:
                            await park_task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            pass

                    if ilink_client:
                        await ilink_client.stop()
                    ilink_client = None
                    ilink_sender = None
                    sender_holder["sender"] = None
                    token_data = None

        except aiohttp.ClientError as e:
            logger.error("Connection error: %s", e)
        except asyncio.CancelledError:
            running = False
            break
        except Exception as e:
            logger.error("Unexpected error: %s", e)

        if running:
            logger.info("Reconnecting in 5s...")
            await asyncio.sleep(5)


async def _on_ilink_message(ws: aiohttp.ClientWebSocketResponse, msg, logger: logging.Logger,
                            reminder_scheduler: WeChatReminderScheduler,
                            park_queue: Optional[ParkQueue] = None,
                            window: Optional[ProactiveWindow] = None) -> None:
    if ws.closed:
        return
    logger.info("iLink msg: id=%s from=%s content=%s ctx=%s type=%s group=%s",
                 msg.message_id, msg.from_user_id, msg.text_content[:100],
                 msg.context_token, msg.message_type, msg.group_id)

    await reminder_scheduler.record_user_message(msg.from_user_id, msg.context_token)

    # An inbound message opens a fresh proactive window on the iLink side:
    # reset the outbound counter, then flush parked texts right away.
    if window is not None:
        await window.on_inbound(msg.from_user_id)

    # An inbound message opens a fresh proactive window on the iLink side: any
    # parked (quota-rejected) texts for this user get flushed right away.
    if park_queue is not None and park_queue.pending(msg.from_user_id):
        asyncio.create_task(park_queue.flush(msg.from_user_id))
    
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
        logger.error("Send to bridge error: %s", e)


async def _handle_send(data: dict, sender: ILinkSender, logger: logging.Logger,
                       rate_limiter: Optional[SendRateLimiter] = None,
                       max_retries: int = 3,
                       park_queue: Optional[ParkQueue] = None,
                       window: Optional[ProactiveWindow] = None,
                       reminder_text: str = "") -> None:
    to_user = data.get("to", "")
    content = data.get("content", "")
    context_token = data.get("context_token", "")
    if not (to_user and content):
        return
    # Proactive window exhausted: park directly (no API call -- sends during
    # the wall are hard-rejected or silently dropped) and remind the user once
    # that a WeChat inbound message is needed to re-open the window.
    if window is not None and not await window.allow(to_user):
        if park_queue is not None:
            await park_queue.park(to_user, content, context_token)
        if await window.take_reminder_slot(to_user):
            n = park_queue.pending(to_user) if park_queue else 1
            try:
                if rate_limiter:
                    await rate_limiter.acquire()
                ok = await sender.send_text(to_user, reminder_text.format(n=n), context_token)
                logger.info("Window reminder to %s result: %s", to_user, ok)
            except Exception as e:
                logger.error("Window reminder to %s error: %s", to_user, e)
        return
    attempts = max(1, max_retries)
    for attempt in range(1, attempts + 1):
        if rate_limiter:
            await rate_limiter.acquire()
        logger.info("Sending text to %s: %.60s", to_user, content)
        ok = await sender.send_text(to_user, content, context_token)
        logger.info("Send to %s result: %s", to_user, ok)
        if ok:
            if window is not None:
                await window.record(to_user)
            return
        if attempt >= attempts:
            # Hard-rejected after the quick retries (typically the hourly
            # proactive quota wall, ret=-2): park instead of dropping, the
            # park flusher / next inbound message will retry it.
            if park_queue is not None:
                await park_queue.park(to_user, content, context_token)
            else:
                logger.error("Send to %s failed after %d attempts", to_user, attempts)
            return
        backoff = 5.0 * attempt
        logger.info("Send to %s attempt %d/%d rejected, retrying in %.0fs", to_user, attempt, attempts, backoff)
        await asyncio.sleep(backoff)


async def _handle_file_send(data: dict, sender: ILinkSender, logger: logging.Logger,
                            rate_limiter: Optional[SendRateLimiter] = None,
                            max_retries: int = 3) -> None:
    to_user = data.get("to", "")
    file_data_b64 = data.get("file_data", "")
    file_name = data.get("file_name", "file")
    context_token = data.get("context_token", "")
    if not (to_user and file_data_b64):
        return
    import base64
    file_bytes = base64.b64decode(file_data_b64)
    attempts = max(1, max_retries)
    for attempt in range(1, attempts + 1):
        if rate_limiter:
            await rate_limiter.acquire()
        logger.info("Sending file to %s: %s (%d bytes)", to_user, file_name, len(file_bytes))
        try:
            ok = await sender.send_file(to_user, file_bytes, file_name, context_token)
        except Exception as e:
            logger.error("Send file to %s exception: %s", to_user, e)
            ok = False
        logger.info("Send file to %s result: %s", to_user, ok)
        if ok:
            return
        if attempt >= attempts:
            logger.error("Send file to %s failed after %d attempts", to_user, attempts)
            return
        backoff = 5.0 * attempt
        logger.info("Send file to %s attempt %d/%d rejected, retrying in %.0fs", to_user, attempt, attempts, backoff)
        await asyncio.sleep(backoff)


async def _handle_typing(data: dict, sender: ILinkSender, logger: logging.Logger) -> None:
    to_user = data.get("to", "")
    if to_user:
        await sender.send_typing(to_user)


if __name__ == "__main__":
    asyncio.run(main())
