from __future__ import annotations

import asyncio
import json
import secrets
import time
from pathlib import Path
from typing import Any, Callable, Awaitable, Optional

from aiohttp import web

from core.database import Database
from downstream.downstream_manager import DownstreamManager
from downstream.ws_protocol import (
    ConnectOK, ConnectError, MessageReceived,
    TYPE_CONNECT, TYPE_MESSAGE_RECEIVED,
)
from upstream.upstream_manager import UpstreamManager
from security.logger import SecurityLogger

try:
    from core.file_cache import FileCache
except ImportError:
    FileCache = None


class WSServer:
    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 8765,
        db: Database = None,
        downstream_mgr: DownstreamManager = None,
        upstream_mgr: UpstreamManager = None,
        sec_logger: SecurityLogger = None,
        log_fn: Callable[[str], None] = None,
        file_cache=None,
        platform=None,
    ):
        self.host = host
        self.port = port
        self.db = db
        self.downstream_mgr = downstream_mgr
        self.upstream_mgr = upstream_mgr
        self.sec_logger = sec_logger
        self.file_cache = file_cache
        self.platform = platform
        self.log = log_fn or (lambda msg: print(f"[ws-server] {msg}"))
        self._app: Optional[web.Application] = None
        self._runner: Optional[web.AppRunner] = None
        self._ping_task: Optional[asyncio.Task] = None

    async def start(self):
        # Upload endpoint accepts files up to the cache limit plus multipart overhead.
        max_size = (self.file_cache.max_file_size + 4 * 1024 * 1024) if self.file_cache else 8 * 1024 * 1024
        self._app = web.Application(client_max_size=max_size)
        self._app.router.add_get("/ws/downstream", self._handle_downstream_ws)
        self._app.router.add_get("/ws/upstream", self._handle_upstream_ws)

        if self.file_cache:
            self._app.router.add_get("/api/file/{file_id}", self._handle_file_download)
            self._app.router.add_get("/api/file/{file_id}/info", self._handle_file_info)
            self._app.router.add_post("/api/file/upload/{token}", self._handle_file_upload)
            self._app.router.add_get("/api/file/delete/{token}/{file_id}", self._handle_file_delete_http)

        self._app.router.add_get("/api/msg/read/{token}", self._handle_msg_read)
        self._app.router.add_get("/api/msg/read/{token}/", self._handle_msg_read)
        self._app.router.add_get("/api/msg/read/{token}/{n}", self._handle_msg_read)
        self._app.router.add_get("/api/msg/read/{token}/{n}/", self._handle_msg_read)
        self._app.router.add_get("/api/msg/send/{token}/{msg}", self._handle_msg_send)
        self._app.router.add_get("/api/msg/send/{token}/{msg}/", self._handle_msg_send)

        self._app.router.add_post("/api/web/login", self._web_login)
        self._app.router.add_get("/api/web/me", self._web_me)
        self._app.router.add_post("/api/web/logout", self._web_logout)
        self._app.router.add_get("/api/web/stats", self._web_stats)
        self._app.router.add_get("/api/web/tenants", self._web_tenants_list)
        self._app.router.add_post("/api/web/tenants", self._web_tenants_create)
        self._app.router.add_put("/api/web/tenants/{tenant_id}", self._web_tenants_update)
        self._app.router.add_delete("/api/web/tenants/{tenant_id}", self._web_tenants_delete)
        self._app.router.add_post("/api/web/tenants/{tenant_id}/generate-code", self._web_tenants_gen_code)
        self._app.router.add_get("/api/web/plugins", self._web_plugins_list)
        self._app.router.add_post("/api/web/plugins", self._web_plugins_create)
        self._app.router.add_get("/api/web/plugins/{plugin_id}", self._web_plugins_get)
        self._app.router.add_put("/api/web/plugins/{plugin_id}", self._web_plugins_update)
        self._app.router.add_delete("/api/web/plugins/{plugin_id}", self._web_plugins_delete)
        self._app.router.add_get("/api/web/plugins/{plugin_id}/status", self._web_plugins_status)
        self._app.router.add_get("/api/web/plugins/{plugin_id}/qr", self._web_plugins_qr)
        self._app.router.add_post("/api/web/plugins/{plugin_id}/start", self._web_plugins_start)
        self._app.router.add_post("/api/web/plugins/{plugin_id}/stop", self._web_plugins_stop)
        self._app.router.add_get("/api/web/messages", self._web_messages_list)
        self._app.router.add_get("/api/web/config", self._web_config_get)
        self._app.router.add_put("/api/web/config", self._web_config_put)

        self._app.router.add_options("/api/{path:.*}", self._handle_cors)

        web_dir = Path(__file__).parent.parent / "web"
        if web_dir.is_dir():
            self._app.router.add_static("/web", web_dir, show_index=False)
            self._app.router.add_get("/", self._handle_web_index)
            self._app.router.add_get("/admin", self._handle_web_index)
            self._app.router.add_get("/admin/{path:.*}", self._handle_web_index)

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()
        self.log(f"WS server listening on {self.host}:{self.port}")

        self._ping_task = asyncio.create_task(self._ping_loop())

    async def stop(self):
        if self._ping_task:
            self._ping_task.cancel()
            try:
                await self._ping_task
            except asyncio.CancelledError:
                pass
        if self._runner:
            await self._runner.cleanup()

    async def _handle_downstream_ws(self, request: web.Request) -> web.WebSocketResponse:
        ip = request.remote or "unknown"
        app_id = ""

        ws = web.WebSocketResponse(max_msg_size=64 * 1024 * 1024)  # file_data base64
        await ws.prepare(request)

        try:
            try:
                msg = await asyncio.wait_for(ws.receive(), timeout=5.0)
            except asyncio.TimeoutError:
                self.sec_logger.auth_failed(ip, "", "connect_timeout")
                await ws.close(code=4001, message=b"connect timeout")
                return ws

            if msg.type == web.WSMsgType.TEXT:
                data = json.loads(msg.data)
            else:
                self.sec_logger.invalid_connection(ip, reason="non_text_first_message")
                await ws.close(code=4001)
                return ws

            msg_type = data.get("type", "")
            if msg_type != TYPE_CONNECT:
                self.sec_logger.auth_failed(ip, "", "not_connect_message")
                await ws.close(code=4001, message=b"expected connect")
                return ws

            app_id = data.get("app_id", "")
            app_secret = data.get("app_secret", "")
            role = data.get("role", "downstream")

            if not app_id:
                self.sec_logger.auth_failed(ip, "", "missing_app_id")
                await ws.close(code=4001, message=b"missing app_id")
                return ws

            plugin = await self.db.get_plugin(app_id)
            if not plugin:
                self.sec_logger.auth_failed(ip, app_id, "unknown_app_id")
                await ws.send_json(ConnectError(4002, "unknown app_id").to_dict())
                await ws.close(code=4001)
                return ws

            if plugin["app_secret"] and plugin["app_secret"] != app_secret:
                self.sec_logger.auth_failed(ip, app_id, "invalid_secret")
                await ws.send_json(ConnectError(4001, "invalid secret").to_dict())
                await ws.close(code=4001)
                return ws

            if not plugin["enabled"]:
                self.sec_logger.connection_refused(ip, reason="app_disabled")
                await ws.send_json(ConnectError(4003, "app disabled").to_dict())
                await ws.close(code=4003)
                return ws

            if plugin["mode"] != "downstream":
                self.sec_logger.connection_refused(ip, reason="wrong_path")
                await ws.send_json(ConnectError(4004, "use /ws/upstream for upstream plugins").to_dict())
                await ws.close(code=4004)
                return ws

            conn_info = await self.downstream_mgr.connect(app_id, ws, ip)
            await ws.send_json(conn_info.to_dict())

            async for msg in ws:
                if msg.type == web.WSMsgType.TEXT:
                    try:
                        payload = json.loads(msg.data)
                        await self.downstream_mgr.handle_message(app_id, payload)
                    except json.JSONDecodeError:
                        pass
                elif msg.type in (web.WSMsgType.ERROR, web.WSMsgType.CLOSED):
                    break

        except Exception as e:
            self.sec_logger.invalid_connection(ip, reason=f"exception:{e}")
        finally:
            if app_id:
                await self.downstream_mgr.disconnect(app_id, ws)

        return ws

    async def _handle_upstream_ws(self, request: web.Request) -> web.WebSocketResponse:
        ip = request.remote or "unknown"
        app_id = ""

        ws = web.WebSocketResponse(max_msg_size=64 * 1024 * 1024)  # file_data base64
        await ws.prepare(request)

        app_id = ""
        try:
            try:
                msg = await asyncio.wait_for(ws.receive(), timeout=5.0)
            except asyncio.TimeoutError:
                self.sec_logger.auth_failed(ip, "", "connect_timeout")
                await ws.close(code=4001, message=b"connect timeout")
                return ws

            if msg.type == web.WSMsgType.TEXT:
                data = json.loads(msg.data)
            else:
                self.sec_logger.invalid_connection(ip, reason="non_text_first_message")
                await ws.close(code=4001)
                return ws

            msg_type = data.get("type", "")
            if msg_type != TYPE_CONNECT:
                self.sec_logger.auth_failed(ip, "", "not_connect_message")
                await ws.close(code=4001, message=b"expected connect")
                return ws

            app_id = data.get("app_id", "")
            app_secret = data.get("app_secret", "")

            if not app_id:
                self.sec_logger.auth_failed(ip, "", "missing_app_id")
                await ws.close(code=4001, message=b"missing app_id")
                return ws

            plugin = await self.db.get_plugin(app_id)
            if not plugin:
                self.sec_logger.auth_failed(ip, app_id, "unknown_app_id")
                await ws.send_json(ConnectError(4002, "unknown app_id").to_dict())
                await ws.close(code=4001)
                return ws

            if plugin["app_secret"] and plugin["app_secret"] != app_secret:
                self.sec_logger.auth_failed(ip, app_id, "invalid_secret")
                await ws.send_json(ConnectError(4001, "invalid secret").to_dict())
                await ws.close(code=4001)
                return ws

            if not plugin["enabled"]:
                self.sec_logger.connection_refused(ip, reason="app_disabled")
                await ws.send_json(ConnectError(4003, "app disabled").to_dict())
                await ws.close(code=4003)
                return ws

            if plugin["mode"] != "upstream":
                self.sec_logger.connection_refused(ip, reason="wrong_path")
                await ws.send_json(ConnectError(4004, "use /ws/downstream for downstream plugins").to_dict())
                await ws.close(code=4004)
                return ws

            conn_info = await self.upstream_mgr.connect(app_id, ws, ip)
            await ws.send_json(conn_info.to_dict())

            async for msg in ws:
                if msg.type == web.WSMsgType.TEXT:
                    try:
                        payload = json.loads(msg.data)
                        await self.upstream_mgr.handle_message(app_id, payload)
                    except json.JSONDecodeError:
                        pass
                elif msg.type in (web.WSMsgType.ERROR, web.WSMsgType.CLOSED):
                    break

        except Exception as e:
            self.sec_logger.invalid_connection(ip, reason=f"exception:{e}")
        finally:
            if app_id:
                await self.upstream_mgr.disconnect(app_id, ws)

        return ws

    async def _ping_loop(self):
        while True:
            await asyncio.sleep(self.downstream_mgr.heartbeat_interval)
            await self.downstream_mgr.send_ping()
            if self.upstream_mgr:
                await self.upstream_mgr.send_ping()

    async def _handle_file_download(self, request: web.Request) -> web.Response:
        if not self.file_cache:
            return web.json_response({"error": "file cache not enabled"}, status=503)
        from urllib.parse import quote
        file_id = request.match_info["file_id"]
        file_path = self.file_cache.get_file_path(file_id)
        if not file_path or not file_path.exists():
            return web.json_response({"error": "file not found"}, status=404)
        meta = self.file_cache.get_metadata(file_id)
        file_name = meta.get("original_name", file_path.name) if meta else file_path.name
        safe_name = file_name.encode("ascii", "ignore").decode("ascii").strip()
        if not safe_name:
            safe_name = "download"
        encoded_name = quote(file_name)
        return web.FileResponse(
            path=file_path,
            headers={
                "Content-Disposition": f"attachment; filename=\"{safe_name}\"; filename*=UTF-8''{encoded_name}",
                "Access-Control-Allow-Origin": "*",
            },
        )

    async def _handle_file_info(self, request: web.Request) -> web.Response:
        if not self.file_cache:
            return web.json_response({"error": "file cache not enabled"}, status=503)
        file_id = request.match_info["file_id"]
        meta = self.file_cache.get_metadata(file_id)
        if not meta:
            return web.json_response({"error": "file not found"}, status=404)
        return web.json_response(meta)

    def _file_url(self, file_id: str) -> str:
        if self.platform:
            try:
                return self.platform._build_download_url(file_id)
            except Exception:
                pass
        return f"http://{self.host}:{self.port}/api/file/{file_id}"

    async def _handle_file_upload(self, request: web.Request) -> web.Response:
        """POST /api/file/upload/{token}  (multipart, field "file") -> stage on bridge-main."""
        if not self.file_cache:
            return web.json_response({"ok": False, "error": "file cache not enabled"}, status=503)
        token = request.match_info["token"]
        plugin = await self.db.get_plugin_by_secret(token)
        if not plugin:
            return web.json_response({"ok": False, "error": "unknown token"}, status=404)
        try:
            reader = await request.multipart()
        except Exception:
            return web.json_response(
                {"ok": False, "error": "multipart form required, e.g. curl -F file=@path URL"},
                status=400)
        part = None
        while True:
            p = await reader.next()
            if p is None:
                break
            if getattr(p, "filename", None):
                part = p
                break
        if part is None:
            return web.json_response({"ok": False, "error": "no file part"}, status=400)
        try:
            data = await part.read(decode=False)
        except Exception as e:
            return web.json_response({"ok": False, "error": f"read failed: {e}"}, status=400)
        if len(data) > self.file_cache.max_file_size:
            return web.json_response(
                {"ok": False, "error": f"file exceeds max {self.file_cache.max_file_size} bytes"}, status=413)
        file_name = part.filename or "upload.bin"
        mime = part.headers.get("Content-Type", "application/octet-stream")
        try:
            file_id = await self.file_cache.store_file(
                data, file_name, mime,
                source_plugin=plugin["id"], target_plugin="main",
            )
        except Exception as e:
            return web.json_response({"ok": False, "error": f"store failed: {e}"}, status=500)
        meta = self.file_cache.get_metadata(file_id) or {}
        self.sec_logger.info(
            f"file.upload: {plugin['id']} -> {file_id} ({file_name}, {len(data)}B) ip={request.remote}")
        return web.json_response({
            "ok": True,
            "file_id": file_id,
            "url": self._file_url(file_id),
            "file_name": file_name,
            "size": len(data),
            "expire": meta.get("expire_time", ""),
        })

    async def _handle_file_delete_http(self, request: web.Request) -> web.Response:
        """GET /api/file/delete/{token}/{file_id} -> remove a staged file."""
        if not self.file_cache:
            return web.json_response({"ok": False, "error": "file cache not enabled"}, status=503)
        token = request.match_info["token"]
        plugin = await self.db.get_plugin_by_secret(token)
        if not plugin:
            return web.json_response({"ok": False, "error": "unknown token"}, status=404)
        file_id = request.match_info["file_id"]
        info = await self.file_cache.delete_file(file_id)
        if not info:
            return web.json_response({"ok": False, "error": "file not found"}, status=404)
        self.sec_logger.info(f"file.delete http: {plugin['id']} removed {file_id} ip={request.remote}")
        return web.json_response({"ok": True, **info})

    def _get_buffer(self, plugin_id: str) -> list:
        if not self.platform:
            return []
        tenant_id = self.platform._get_tenant_for_plugin(plugin_id)
        tenant_buf = self.platform._ds_msg_buffer.get(tenant_id, {})
        buf = tenant_buf.get(plugin_id)
        return list(buf) if buf else []

    async def _handle_msg_read(self, request: web.Request) -> web.Response:
        token = request.match_info["token"]
        n = request.match_info.get("n", "1")
        try:
            n = int(n)
        except ValueError:
            return web.json_response(
                {"ok": False, "error": "n must be an integer"}, status=400
            )
        if n < 1:
            return web.json_response(
                {"ok": False, "error": "n must be >= 1"}, status=400
            )

        plugin = await self.db.get_plugin_by_secret(token)
        if not plugin:
            return web.json_response(
                {"ok": False, "error": "unknown token"}, status=404
            )

        buffer = self._get_buffer(plugin["id"])
        tenant_id = self.platform._get_tenant_for_plugin(plugin["id"]) if self.platform else "default"
        tenant_read_seq = self.platform._ds_read_seq.get(tenant_id, {}) if self.platform else {}
        read_seq = tenant_read_seq.get(plugin["id"], 0)
        unread = [m for m in buffer if m.get("seq", 0) > read_seq]
        total = len(unread)
        if total == 0:
            return web.json_response(
                {"ok": True, "total": 0, "message": None}
            )
        if n > total:
            return web.json_response(
                {"ok": False, "error": "index out of range", "total": total},
                status=404,
            )

        message = unread[n - 1]
        if self.platform:
            tenant_id = self.platform._get_tenant_for_plugin(plugin["id"])
            tenant_read = self.platform._ds_read_seq.setdefault(tenant_id, {})
            tenant_read[plugin["id"]] = max(
                read_seq, message.get("seq", read_seq)
            )

        return web.json_response(
            {"ok": True, "total": total - n, "n": n, "message": message}
        )

    async def _handle_msg_send(self, request: web.Request) -> web.Response:
        token = request.match_info["token"]
        msg = request.match_info["msg"]
        if not msg:
            return web.json_response(
                {"ok": False, "error": "empty message"}, status=400
            )

        plugin = await self.db.get_plugin_by_secret(token)
        if not plugin:
            return web.json_response(
                {"ok": False, "error": "unknown token"}, status=404
            )
        if self.platform is None:
            return web.json_response(
                {"ok": False, "error": "platform not available"}, status=500
            )

        target_ds = self.platform.router.resolve(msg, plugin.get("tenant_id", "default"))
        if target_ds:
            data = {
                "type": "message.send",
                "to": "",
                "content": msg,
                "message_type": "text",
                "request_id": f"http_{int(time.time() * 1000)}",
            }
            success = await self.platform._on_downstream_message(plugin["id"], data)
            if success:
                return web.json_response({"ok": True, "to": target_ds})
            return web.json_response(
                {"ok": False, "error": "send failed"}, status=502
            )

        buffer = self._get_buffer(plugin["id"])
        if buffer:
            last = buffer[-1]
            target_user = last.get("from") or last.get("from_user", "")
        else:
            target_user = self.platform._last_upstream_user.get("*") if self.platform else None
        if not target_user:
            target_user = await self.db.get_last_inbound_user()
        if not target_user:
            return web.json_response(
                {"ok": False, "error": "no conversation to reply to"}, status=404
            )

        data = {
            "type": "message.send",
            "to": target_user,
            "content": msg,
            "message_type": "text",
            "request_id": f"http_{int(time.time() * 1000)}",
        }
        success = await self.platform._on_downstream_message(plugin["id"], data)
        if success:
            return web.json_response({"ok": True, "to": target_user})
        return web.json_response(
            {"ok": False, "error": "send failed"}, status=502
        )

    # ====== CORS ======

    def _cors_headers(self) -> dict:
        return {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, Authorization",
        }

    async def _handle_cors(self, request: web.Request) -> web.Response:
        return web.Response(status=204, headers=self._cors_headers())

    # ====== Web 管理鉴权 ======

    async def _get_web_session(self, request: web.Request) -> Optional[dict]:
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return None
        token = auth[7:]
        return await self.db.get_web_session(token)

    def _json_ok(self, data: dict) -> web.Response:
        return web.json_response({"ok": True, **data}, headers=self._cors_headers())

    def _json_err(self, msg: str, status: int = 400) -> web.Response:
        return web.json_response({"ok": False, "error": msg}, status=status, headers=self._cors_headers())

    # ====== POST /api/web/login ======

    async def _web_login(self, request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        code = body.get("code", "").strip()
        if not code or len(code) != 6 or not code.isdigit():
            return self._json_err("invalid code format")

        result = await self.db.validate_web_code(code)
        if not result:
            return self._json_err("invalid or expired code", 401)

        tenant_id, user_id, role = result
        token = secrets.token_urlsafe(32)
        await self.db.create_web_session(token, tenant_id, user_id, role)

        tenant = await self.db.get_tenant(tenant_id)
        return self._json_ok({
            "token": token,
            "tenant_id": tenant_id,
            "user_id": user_id,
            "role": role,
            "tenant_name": tenant["name"] if tenant else tenant_id,
        })

    # ====== GET /api/web/me ======

    async def _web_me(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        tenant = await self.db.get_tenant(session["tenant_id"])
        return self._json_ok({
            "tenant_id": session["tenant_id"],
            "user_id": session["upstream_user_id"],
            "role": session["role"],
            "tenant_name": tenant["name"] if tenant else session["tenant_id"],
        })

    # ====== POST /api/web/logout ======

    async def _web_logout(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if session:
            await self.db.logout_web_session(
                request.headers.get("Authorization", "")[7:]
            )
        return self._json_ok({"message": "logged out"})

    # ====== GET /api/web/stats ======

    async def _web_stats(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        if session["role"] == "admin":
            tenants = await self.db.get_all_tenants()
            plugins = await self.db.get_all_plugins()
            total_messages = await self.db.get_message_count()
            return self._json_ok({
                "tenants": len(tenants),
                "plugins": len(plugins),
                "plugins_online": sum(1 for p in plugins if p["status"] == 1),
                "total_messages": total_messages,
            })
        else:
            plugins = await self.db.get_tenant_plugins(session["tenant_id"])
            msg_count = await self.db.get_message_count(session["tenant_id"])
            return self._json_ok({
                "tenant_id": session["tenant_id"],
                "plugins": len(plugins),
                "plugins_online": sum(1 for p in plugins if p["status"] == 1),
                "total_messages": msg_count,
            })

    # ====== GET /api/web/tenants ======

    async def _web_tenants_list(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        tenants = await self.db.get_all_tenants()
        result = []
        for t in tenants:
            plugins = await self.db.get_tenant_plugins(t["id"])
            config = json.loads(t["config"]) if isinstance(t["config"], str) else t["config"]
            result.append({
                "id": t["id"],
                "name": t["name"],
                "enabled": bool(t["enabled"]),
                "role": t["role"],
                "plugin_count": len(plugins),
                "config": config,
                "created_at": t["created_at"],
            })
        return self._json_ok({"tenants": result})

    # ====== POST /api/web/tenants ======

    async def _web_tenants_create(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        name = body.get("name", "").strip()
        if not name:
            return self._json_err("name required")

        tenant_id = body.get("id", "").strip() or name.lower().replace(" ", "-")
        config = body.get("config", {})

        existing = await self.db.get_tenant(tenant_id)
        if existing:
            return self._json_err("tenant id already exists", 409)

        await self.db.upsert_tenant(tenant_id, name, config=config)
        return self._json_ok({"tenant_id": tenant_id})

    # ====== PUT /api/web/tenants/{tenant_id} ======

    async def _web_tenants_update(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        tenant_id = request.match_info["tenant_id"]
        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        existing = await self.db.get_tenant(tenant_id)
        if not existing:
            return self._json_err("tenant not found", 404)

        name = body.get("name", existing["name"])
        enabled = body.get("enabled")
        role = body.get("role", existing["role"])
        config = body.get("config")

        await self.db.upsert_tenant(
            tenant_id, name,
            enabled=enabled if enabled is not None else bool(existing["enabled"]),
            role=role,
            config=config if config is not None else (
                json.loads(existing["config"]) if isinstance(existing["config"], str) else existing["config"]
            ),
        )
        return self._json_ok({"tenant_id": tenant_id})

    # ====== DELETE /api/web/tenants/{tenant_id} ======

    async def _web_tenants_delete(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        tenant_id = request.match_info["tenant_id"]
        existing = await self.db.get_tenant(tenant_id)
        if not existing:
            return self._json_err("tenant not found", 404)

        await self.db.delete_tenant(tenant_id)
        return self._json_ok({"tenant_id": tenant_id})

    # ====== POST /api/web/tenants/{tenant_id}/generate-code ======

    async def _web_tenants_gen_code(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        tenant_id = request.match_info["tenant_id"]
        existing = await self.db.get_tenant(tenant_id)
        if not existing:
            return self._json_err("tenant not found", 404)

        code = await self.db.create_web_code(
            tenant_id=tenant_id,
            user_id="",
        )
        return self._json_ok({"code": code, "tenant_id": tenant_id})

    # ====== GET /api/web/plugins ======

    async def _web_plugins_list(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        if session["role"] == "admin":
            plugins = await self.db.get_all_plugins()
        else:
            plugins = await self.db.get_tenant_plugins(session["tenant_id"])

        result = []
        for p in plugins:
            item = {
                "id": p["id"],
                "mode": p["mode"],
                "type": p["type"],
                "name": p["name"],
                "alias": p["alias"],
                "enabled": bool(p["enabled"]),
                "status": "online" if p["status"] == 1 else "offline",
                "tenant_id": p["tenant_id"],
                "app_secret": p["app_secret"] or "",
                "connected_at": p["connected_at"],
                "capabilities": p.get("capabilities", ["text"]),
            }
            if p["mode"] == "upstream" and p["type"] == "ilink":
                status = self.platform.plugin_manager.get_instance_status(p["id"])
                item["bound"] = status.get("bound", False)
            result.append(item)
        return self._json_ok({"plugins": result})

    # ====== POST /api/web/plugins ======

    async def _web_plugins_create(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        plugin_id = body.get("id", "").strip()
        plugin_type = body.get("type", "opencode").strip()
        name = body.get("name", "").strip()
        mode = body.get("mode", "downstream").strip()
        tenant_id = body.get("tenant_id", session["tenant_id"]).strip()
        alias = body.get("alias", "")
        enabled = body.get("enabled", True)

        if not plugin_id or not name:
            return self._json_err("id, name required")

        if session["role"] != "admin" and tenant_id != session["tenant_id"]:
            return self._json_err("forbidden: cannot create plugins in other tenants", 403)

        tenant = await self.db.get_tenant(tenant_id)
        if not tenant:
            return self._json_err("tenant not found", 404)

        existing = await self.db.get_plugin(plugin_id)
        if existing:
            return self._json_err("plugin id already exists", 409)

        app_secret = body.get("app_secret", "").strip() or f"Aa-{secrets.token_urlsafe(16)}"

        auto_launch_command = body.get("auto_launch_command", "")
        auto_launch_workdir = body.get("auto_launch_workdir", ".")
        auto_launch_restart = body.get("auto_launch_restart", "on-failure")

        if mode == "upstream" and plugin_type in ("ilink", "synology"):
            extra = body.get("extra", {})
            if plugin_type == "synology" and not extra.get("webhook_port"):
                existing_plugins = await self.db.get_plugins()
                extra["webhook_port"] = self.platform.plugin_manager.allocate_synology_port(existing_plugins)

            try:
                result = await self.platform.plugin_manager.create_instance(
                    plugin_id, plugin_type, app_secret, extra,
                )
                auto_launch_command = result["auto_launch_command"]
                auto_launch_workdir = result["auto_launch_workdir"]
                auto_launch_restart = result["auto_launch_restart"]
            except Exception as e:
                self.log_fn(f"[ws] instance create failed: {e}")

        await self.db.upsert_plugin(
            plugin_id, mode, plugin_type, name,
            alias=alias, enabled=enabled,
            app_secret=app_secret, tenant_id=tenant_id,
            auto_launch_command=auto_launch_command,
            auto_launch_workdir=auto_launch_workdir,
            auto_launch_restart=auto_launch_restart,
        )

        started = None
        if mode == "upstream" and plugin_type in ("ilink", "synology"):
            started = await self.platform.plugin_manager.start_instance(plugin_id, plugin_type)

        return self._json_ok({
            "plugin_id": plugin_id,
            "app_secret": app_secret,
            "started": started,
        })

    # ====== PUT /api/web/plugins/{plugin_id} ======

    async def _web_plugins_update(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden: cannot edit plugins in other tenants", 403)

        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        name = body.get("name", existing["name"])
        alias = body.get("alias", existing["alias"])
        enabled = body.get("enabled")
        tenant_id = body.get("tenant_id", existing["tenant_id"])
        mode = body.get("mode", existing["mode"])
        plugin_type = body.get("type", existing["type"])
        app_secret = body.get("app_secret", "").strip() or existing["app_secret"]

        await self.db.upsert_plugin(
            plugin_id, mode, plugin_type, name,
            alias=alias,
            enabled=enabled if enabled is not None else bool(existing["enabled"]),
            app_secret=app_secret, tenant_id=tenant_id,
        )
        return self._json_ok({"plugin_id": plugin_id})

    # ====== DELETE /api/web/plugins/{plugin_id} ======

    async def _web_plugins_delete(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden: cannot delete plugins in other tenants", 403)

        if existing["mode"] == "upstream" and existing["type"] in ("ilink", "synology"):
            await self.platform.plugin_manager.delete_instance(plugin_id)

        await self.db.delete_plugin(plugin_id)
        return self._json_ok({"plugin_id": plugin_id})

    # ====== GET /api/web/plugins/{plugin_id} ======

    async def _web_plugins_get(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden", 403)

        return self._json_ok(existing)

    # ====== GET /api/web/plugins/{plugin_id}/status ======

    async def _web_plugins_status(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden", 403)

        if existing["mode"] != "upstream":
            return self._json_ok({"running": False, "message": "not upstream"})

        status = self.platform.plugin_manager.get_instance_status(plugin_id)
        return self._json_ok(status)

    # ====== GET /api/web/plugins/{plugin_id}/qr ======

    async def _web_plugins_qr(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden", 403)

        qr_url = self.platform.plugin_manager.get_qr_url(plugin_id)
        if qr_url:
            return self._json_ok({"qr_url": qr_url})
        return self._json_err("no qr available", 404)

    # ====== POST /api/web/plugins/{plugin_id}/start ======

    async def _web_plugins_start(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden", 403)

        if existing["mode"] != "upstream":
            return self._json_err("not upstream", 400)

        ok = await self.platform.plugin_manager.start_instance(plugin_id, existing["type"])
        if ok:
            return self._json_ok({"started": True})
        return self._json_err("start failed", 500)

    # ====== POST /api/web/plugins/{plugin_id}/stop ======

    async def _web_plugins_stop(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        plugin_id = request.match_info["plugin_id"]
        existing = await self.db.get_plugin(plugin_id)
        if not existing:
            return self._json_err("plugin not found", 404)

        if session["role"] != "admin" and existing["tenant_id"] != session["tenant_id"]:
            return self._json_err("forbidden", 403)

        ok = await self.platform.plugin_manager.stop_instance(plugin_id)
        return self._json_ok({"stopped": True})

    # ====== GET /api/web/messages ======

    async def _web_messages_list(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)

        tenant_id = request.query.get("tenant_id")
        plugin_id = request.query.get("plugin_id")
        direction = request.query.get("direction")
        keyword = request.query.get("keyword", "").strip() or None
        limit = min(int(request.query.get("limit", "50")), 200)
        offset = int(request.query.get("offset", "0"))

        if session["role"] != "admin":
            tenant_id = session["tenant_id"]

        messages = await self.db.get_messages(
            tenant_id=tenant_id, plugin_id=plugin_id,
            direction=direction, keyword=keyword,
            limit=limit, offset=offset,
        )
        total = await self.db.get_message_count(tenant_id, keyword=keyword)
        return self._json_ok({"messages": messages, "total": total})

    # ====== GET /api/web/config ======

    async def _web_config_get(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        raw = await self.db.get_all_config()
        return self._json_ok({"config": raw})

    # ====== PUT /api/web/config ======

    async def _web_config_put(self, request: web.Request) -> web.Response:
        session = await self._get_web_session(request)
        if not session:
            return self._json_err("unauthorized", 401)
        if session["role"] != "admin":
            return self._json_err("forbidden", 403)

        try:
            body = await request.json()
        except Exception:
            return self._json_err("invalid json")

        configs = body.get("config", {})
        if not isinstance(configs, dict):
            return self._json_err("config must be a dict")

        await self.db.set_config_batch(configs)

        if self.platform:
            await self.platform.reload_config()

        return self._json_ok({"updated": len(configs)})

    # ====== Web UI ======

    async def _handle_web_index(self, request: web.Request) -> web.Response:
        index = Path(__file__).parent.parent / "web" / "index.html"
        if not index.exists():
            return web.Response(text="not found", status=404)
        return web.FileResponse(index)
