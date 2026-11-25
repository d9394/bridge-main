from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import os
import time
from typing import Any, Callable, Optional

import aiohttp


class SynologyClient:
    """Synology Chat API client for sending messages."""

    def __init__(
        self,
        api_endpoint: str,
        log_fn: Optional[Callable[[str], None]] = None,
    ):
        self.api_endpoint = api_endpoint.rstrip("/")
        self.logger = log_fn or (lambda m, *a: print(f"[synology] {m % a if a else m}"))
        self._last_send_time = 0.0
        self._send_delay = 0.5

    async def send_text(self, user_id: str, text: str) -> bool:
        """Send text message to Synology Chat user."""
        await self._rate_limit()

        try:
            uids = [int(user_id)]
        except (ValueError, TypeError):
            uids = [user_id]

        payload = {"text": text, "user_ids": uids}
        post_data = {"payload": json.dumps(payload)}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(self.api_endpoint, data=post_data, ssl=False, timeout=15) as resp:
                    data = await resp.json()
                    success = data.get("success", False)
                    if not success:
                        self.logger("Send failed: %s", data)
                    return success
        except Exception as e:
            self.logger("Send error: %s", e)
            return False

    async def send_to_channel(self, channel_id: str, text: str) -> bool:
        """Send text message to Synology Chat channel."""
        await self._rate_limit()

        payload = {"text": text, "channel_id": int(channel_id)}
        post_data = {"payload": json.dumps(payload)}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(self.api_endpoint, data=post_data, ssl=False, timeout=15) as resp:
                    data = await resp.json()
                    success = data.get("success", False)
                    if not success:
                        self.logger("Send to channel failed: %s", data)
                    return success
        except Exception as e:
            self.logger("Send to channel error: %s", e)
            return False

    async def send_file(self, user_id: str, file_data: bytes, file_name: str) -> bool:
        """Send file info to Synology Chat user (direct file upload not supported by chatbot API)."""
        await self._rate_limit()

        try:
            # Synology Chat chatbot API doesn't support direct file uploads
            # Send file info as text message
            file_size = len(file_data)
            if file_size < 1024:
                size_str = f"{file_size} B"
            elif file_size < 1024 * 1024:
                size_str = f"{file_size / 1024:.1f} KB"
            else:
                size_str = f"{file_size / (1024 * 1024):.1f} MB"

            text = f"📎 文件: {file_name} ({size_str})\n⚠️ Chatbot API 不支持直接发送文件，请通过其他方式获取。"

            uids = [int(user_id)]
            payload = {"text": text, "user_ids": uids}
            post_data = {"payload": json.dumps(payload)}

            async with aiohttp.ClientSession() as session:
                async with session.post(self.api_endpoint, data=post_data, ssl=False, timeout=15) as resp:
                    data = await resp.json()
                    success = data.get("success", False)
                    if not success:
                        self.logger("Send file info failed: %s", data)
                    return success
        except Exception as e:
            self.logger("Send file info error: %s", e)
            return False

    async def send_image(self, user_id: str, image_data: bytes, file_name: str = "image.jpg") -> bool:
        """Send image info to Synology Chat user (direct upload not supported by chatbot API)."""
        await self._rate_limit()

        try:
            file_size = len(image_data)
            if file_size < 1024:
                size_str = f"{file_size} B"
            elif file_size < 1024 * 1024:
                size_str = f"{file_size / 1024:.1f} KB"
            else:
                size_str = f"{file_size / (1024 * 1024):.1f} MB"

            text = f"🖼️ 图片: {file_name} ({size_str})\n⚠️ Chatbot API 不支持直接发送图片，请通过其他方式获取。"

            uids = [int(user_id)]
            payload = {"text": text, "user_ids": uids}
            post_data = {"payload": json.dumps(payload)}

            async with aiohttp.ClientSession() as session:
                async with session.post(self.api_endpoint, data=post_data, ssl=False, timeout=15) as resp:
                    data = await resp.json()
                    success = data.get("success", False)
                    if not success:
                        self.logger("Send image info failed: %s", data)
                    return success
        except Exception as e:
            self.logger("Send image info error: %s", e)
            return False

    async def _rate_limit(self):
        """Enforce rate limiting between API calls."""
        now = time.monotonic()
        elapsed = now - self._last_send_time
        if elapsed < self._send_delay:
            await asyncio.sleep(self._send_delay - elapsed)
        self._last_send_time = time.monotonic()
