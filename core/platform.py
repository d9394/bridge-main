from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import subprocess
import time
from collections import deque
from typing import Optional

from core.database import Database
from core.file_cache import FileCache
from core.router import Router
from core.session import SessionManager
from downstream.downstream_manager import DownstreamManager
from downstream.ws_server import WSServer

from downstream.ws_protocol import MessageReceived
from upstream.upstream_manager import UpstreamManager
from commands.bridge_commands import BridgeCommands
from security.logger import SecurityLogger
from utils.config_parser import AppConfig, expand_path, PluginEntry, TenantConfig
from core.plugin_manager import PluginInstanceManager


class BridgePlatform:
    def __init__(self, config: AppConfig, db: Database = None):
        self.config = config
        self._running = False

        log_dir = os.path.join(config.bridge.storage_dir, "logs")
        self.sec_logger = SecurityLogger(
            log_dir,
            level=config.bridge.log.level,
            max_size_mb=config.bridge.log.max_size_mb,
            backup_count=config.bridge.log.backup_count,
        )

        if db:
            self.db = db
        else:
            db_path = os.path.join(config.bridge.storage_dir, "bridge.db")
            self.db = Database(db_path)

        self.router = Router(config)

        self.session_mgr = SessionManager(self.db)

        cache_dir = os.path.join(config.bridge.storage_dir, config.file_cache.cache_dir)
        self.file_cache = FileCache(
            cache_dir=cache_dir,
            max_days=config.file_cache.max_days,
            cleanup_interval=config.file_cache.cleanup_interval,
            max_file_size=config.file_cache.max_file_size,
            log_fn=self.sec_logger.info,
        )

        self.upstream_mgr = UpstreamManager(
            db=self.db,
            sec_logger=self.sec_logger,
            heartbeat_interval=config.heartbeat.interval_seconds,
            heartbeat_timeout=config.heartbeat.timeout_seconds,
            log_fn=self.sec_logger.info,
            on_message=self._on_upstream_message,
            on_connect=self._on_upstream_connect,
            on_disconnect=self._on_upstream_disconnect,
        )

        self.downstream_mgr = DownstreamManager(
            db=self.db,
            sec_logger=self.sec_logger,
            heartbeat_interval=config.heartbeat.interval_seconds,
            heartbeat_timeout=config.heartbeat.timeout_seconds,
            log_fn=self.sec_logger.info,
            on_message=self._on_downstream_message,
        )

        self.ws_server = WSServer(
            host=config.ws_server.host,
            port=config.ws_server.port,
            db=self.db,
            downstream_mgr=self.downstream_mgr,
            upstream_mgr=self.upstream_mgr,
            sec_logger=self.sec_logger,
            log_fn=self.sec_logger.info,
            file_cache=self.file_cache,
            platform=self,
        )

        self.cmd_handler = BridgeCommands(
            config=config,
            router=self.router,
            session_mgr=self.session_mgr,
            downstream_mgr=self.downstream_mgr,
            upstream_mgr=self.upstream_mgr,
            db=self.db,
            file_cache=self.file_cache,
            file_url_builder=self._build_download_url,
        )

        instances_dir = os.path.join(config.bridge.storage_dir, "plugin_instances")
        self.plugin_manager = PluginInstanceManager(
            instances_dir=instances_dir,
            logger=self.sec_logger,
        )

        # ====== 按租户隔离的内存状态 ======
        self._ds_msg_buffer: dict[str, dict[str, deque]] = {}    # tenant_id -> downstream_id -> deque
        self._ds_buffer_max = 200
        self._ds_msg_seq: dict[str, dict[str, int]] = {}          # tenant_id -> downstream_id -> seq
        self._ds_read_seq: dict[str, dict[str, int]] = {}         # tenant_id -> downstream_id -> read_seq

        self._user_upstream_map: dict[str, dict[str, str]] = {}   # tenant_id -> user_id -> upstream_id
        self._last_upstream_user: dict[str, Optional[str]] = {}   # tenant_id -> user_id
        self._plugin_processes: dict[str, subprocess.Popen] = {}
        self._last_context_tokens: dict[str, dict[str, str]] = {} # tenant_id -> user_id -> token
        self._default_upstream: dict[str, Optional[str]] = {}     # tenant_id -> upstream_id
        self._dedup_cache: dict[str, dict[str, float]] = {}       # tenant_id -> key -> timestamp
        self._dedup_window = 8.0

        # Persist the routing decisions so a bridge restart does not send
        # replies out through the wrong upstream: on boot the first connector
        # to connect becomes _default_upstream (e.g. synology_main), and the
        # in-memory per-user map is empty, so WeChat-bound messages were
        # silently handed to the Synology channel until the user happened to
        # message again (2026-11-11 15:27 digest lost exactly this way).
        self._route_cache_file = os.path.join(config.bridge.storage_dir, "user_route_cache.json")
        self._load_route_cache()

    def _load_route_cache(self) -> None:
        import json as _json
        try:
            with open(self._route_cache_file, "r", encoding="utf-8") as f:
                data = _json.load(f) or {}
            for tid, m in (data.get("user_map") or {}).items():
                if isinstance(m, dict):
                    self._user_upstream_map.setdefault(tid, {}).update(m)
            for tid, uid in (data.get("default") or {}).items():
                if uid and not self._default_upstream.get(tid):
                    self._default_upstream[tid] = uid
            if data:
                self.sec_logger.info(
                    "Route cache loaded: %d user routes, defaults=%s"
                    % (sum(len(m) for m in self._user_upstream_map.values()), self._default_upstream)
                )
        except FileNotFoundError:
            pass
        except Exception as e:
            self.sec_logger.error(f"Route cache load failed: {e}")

    def _save_route_cache(self) -> None:
        import json as _json
        try:
            os.makedirs(os.path.dirname(self._route_cache_file), exist_ok=True)
            tmp = self._route_cache_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                _json.dump({"user_map": self._user_upstream_map, "default": self._default_upstream}, f, ensure_ascii=False)
            os.replace(tmp, self._route_cache_file)
        except Exception as e:
            self.sec_logger.error(f"Route cache save failed: {e}")

    def _get_tenant_for_plugin(self, plugin_id: str) -> str:
        plugin = self.config.plugins.get(plugin_id)
        return plugin.tenant_id if plugin else ""

    def _get_tenant_config(self, tenant_id: str):
        return self.config.tenants.get(tenant_id)

    def _ensure_tenant_state(self, tenant_id: str):
        """确保租户的内存状态已初始化"""
        if tenant_id not in self._dedup_cache:
            self._dedup_cache[tenant_id] = {}
        if tenant_id not in self._ds_msg_buffer:
            self._ds_msg_buffer[tenant_id] = {}
        if tenant_id not in self._ds_msg_seq:
            self._ds_msg_seq[tenant_id] = {}
        if tenant_id not in self._user_upstream_map:
            self._user_upstream_map[tenant_id] = {}
        if tenant_id not in self._last_context_tokens:
            self._last_context_tokens[tenant_id] = {}
        if tenant_id not in self._last_upstream_user:
            self._last_upstream_user[tenant_id] = None

    async def start(self):
        self._running = True
        self.sec_logger.info("Starting ilink-bridge...")

        await self.db.init()
        self.sec_logger.info("Database initialized")

        # 从数据库加载插件到 config
        db_plugins = await self.db.get_all_plugins()
        for p in db_plugins:
            auto_launch = None
            if p.get("auto_launch_command"):
                from utils.config_parser import AutoLaunchEntry
                auto_launch = AutoLaunchEntry(
                    command=p["auto_launch_command"],
                    workdir=p.get("auto_launch_workdir", "."),
                    restart=p.get("auto_launch_restart", "on-failure"),
                )
            caps = ["text"]
            if p.get("capabilities"):
                try:
                    import json as _json
                    caps = _json.loads(p["capabilities"])
                except Exception:
                    pass
            self.config.plugins[p["id"]] = PluginEntry(
                mode=p["mode"], type=p["type"], name=p["name"],
                alias=p["alias"] or "", enabled=bool(p["enabled"]),
                app_secret=p["app_secret"] or "", app_version=p.get("app_version", 1),
                tenant_id=p["tenant_id"],
                auto_launch=auto_launch, capabilities=caps,
            )
        self.sec_logger.info(f"Loaded {len(db_plugins)} plugins from database")
        self.router._rebuild_all()

        # 从 config.yaml 补充 auto_launch 数据（首次迁移）
        needs_update = False
        for pid, plugin in self.config.plugins.items():
            if plugin.auto_launch is None and plugin.mode == "upstream":
                try:
                    from utils.config_parser import load_config as _load_cfg
                    yaml_cfg = _load_cfg(os.path.join(os.path.dirname(os.path.dirname(__file__)), "config.yaml"))
                    if pid in yaml_cfg.plugins and yaml_cfg.plugins[pid].auto_launch:
                        plugin.auto_launch = yaml_cfg.plugins[pid].auto_launch
                        needs_update = True
                        self.sec_logger.info(f"Loaded auto_launch from config.yaml for {pid}")
                except Exception:
                    pass
        if needs_update:
            for pid, plugin in self.config.plugins.items():
                if plugin.auto_launch:
                    await self.db.upsert_plugin(
                        pid, plugin.mode, plugin.type, plugin.name,
                        plugin.alias, plugin.enabled, plugin.app_secret,
                        plugin.app_version, plugin.capabilities, plugin.tenant_id,
                        auto_launch_command=plugin.auto_launch.command,
                        auto_launch_workdir=plugin.auto_launch.workdir,
                        auto_launch_restart=plugin.auto_launch.restart,
                    )
            self.sec_logger.info("Synced auto_launch data to database")

        # 从数据库加载租户到 config
        db_tenants = await self.db.get_all_tenants()
        for t in db_tenants:
            import json as _json
            cfg = _json.loads(t["config"]) if isinstance(t["config"], str) else t["config"]
            if not isinstance(cfg, dict):
                cfg = {}
            # The admin API persists the whole TenantConfig (including
            # name/enabled/role) into this JSON blob; strip keys passed
            # explicitly below or TenantConfig(**cfg) raises
            # "got multiple values for keyword argument" and startup dies.
            for k in ("name", "enabled", "role"):
                cfg.pop(k, None)
            self.config.tenants[t["id"]] = TenantConfig(
                name=t["name"], enabled=bool(t["enabled"]),
                role=t["role"], **cfg,
            )
        self.sec_logger.info(f"Loaded {len(db_tenants)} tenants from database")

        # 迁移 "default" 租户
        new_tenant_id = await self.db.migrate_default_tenant()
        if new_tenant_id:
            self.sec_logger.info(f"Migrated 'default' tenant to '{new_tenant_id}'")
            self._ensure_tenant_state(new_tenant_id)
            for pid, p in self.config.plugins.items():
                if p.tenant_id == "default":
                    p.tenant_id = new_tenant_id
            self.router._rebuild_all()

        # 初始化每个租户的内存状态
        for tenant_id in self.config.tenants:
            self._ensure_tenant_state(tenant_id)
        for tenant_id in set(p.tenant_id for p in self.config.plugins.values()):
            self._ensure_tenant_state(tenant_id)

        # 初始化每个租户的 default_upstream
        # The route cache (if present) wins: get_tenant_default_upstream()
        # falls back to the FIRST upstream plugin in config order, which can
        # be synology_main and would silently re-route WeChat replies.
        for tenant_id in self.config.tenants:
            if not self._default_upstream.get(tenant_id):
                upstream = self.router.get_tenant_default_upstream(tenant_id)
                if upstream:
                    self._default_upstream[tenant_id] = upstream

        if self.config.file_cache.enabled:
            await self.file_cache.start()

        await self.upstream_mgr.start()
        await self.downstream_mgr.start()

        await self.ws_server.start()

        await self._launch_managed_plugins()

        self.sec_logger.info("ilink-bridge started successfully")

    def _save_config_tenant_ids(self):
        """将迁移后的 tenant_id 保存到 storage 目录"""
        import json
        state_path = os.path.join(self.config.bridge.storage_dir, "tenant_state.json")
        try:
            state = {}
            if os.path.exists(state_path):
                with open(state_path, "r", encoding="utf-8") as f:
                    state = json.load(f)
            for pid, p in self.config.plugins.items():
                state[pid] = p.tenant_id
            os.makedirs(os.path.dirname(state_path) or ".", exist_ok=True)
            with open(state_path, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2)
            self.sec_logger.info(f"Saved tenant state to {state_path}")
        except Exception as e:
            self.sec_logger.info(f"Failed to save tenant state: {e}")

    def _load_config_tenant_ids(self):
        """从 storage 目录加载 tenant_id，覆盖 config 中的默认值"""
        import json
        state_path = os.path.join(self.config.bridge.storage_dir, "tenant_state.json")
        if not os.path.exists(state_path):
            return
        try:
            with open(state_path, "r", encoding="utf-8") as f:
                state = json.load(f)
            for pid, tid in state.items():
                if pid in self.config.plugins:
                    self.config.plugins[pid].tenant_id = tid
            self.sec_logger.info(f"Loaded tenant state from {state_path}")
        except Exception as e:
            self.sec_logger.info(f"Failed to load tenant state: {e}")

    async def stop(self):
        self._running = False
        self.sec_logger.info("Stopping ilink-bridge...")

        loop = asyncio.get_event_loop()
        for name, proc in self._plugin_processes.items():
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(
                        loop.run_in_executor(None, proc.wait), timeout=5
                    )
                except asyncio.TimeoutError:
                    proc.kill()

        await self.ws_server.stop()
        await self.downstream_mgr.stop()
        await self.upstream_mgr.stop()
        if self.config.file_cache.enabled:
            await self.file_cache.stop()
        await self.db.close()
        self.sec_logger.info("ilink-bridge stopped")

    async def _launch_managed_plugins(self):
        for plugin_id, plugin in self.config.plugins.items():
            if not plugin.auto_launch or not plugin.auto_launch.command:
                continue
            if not plugin.enabled:
                continue

            cmd = plugin.auto_launch.command
            workdir = plugin.auto_launch.workdir or "."
            restart_policy = plugin.auto_launch.restart

            self.sec_logger.info(
                f"Launching managed plugin: {plugin_id} cmd={cmd}"
            )

            asyncio.create_task(
                self._run_managed_plugin(plugin_id, cmd, workdir, restart_policy)
            )

    async def _run_managed_plugin(
        self, plugin_id: str, command: str, workdir: str, restart: str
    ):
        max_restarts = 5 if restart == "on-failure" else 999
        restart_count = 0

        while self._running and restart_count < max_restarts:
            loop = asyncio.get_event_loop()
            try:
                proc = await loop.run_in_executor(
                    None,
                    lambda: subprocess.Popen(command.split(), cwd=workdir),
                )
                self._plugin_processes[plugin_id] = proc
                self.sec_logger.info(f"Plugin process started: {plugin_id} (pid={proc.pid})")

                await loop.run_in_executor(None, proc.wait)

                if proc.returncode != 0:
                    self.sec_logger.warn(
                        f"Plugin {plugin_id} exited with code {proc.returncode}"
                    )
                    if restart == "never":
                        break
                    restart_count += 1
                else:
                    restart_count = 0

            except Exception as e:
                self.sec_logger.error(f"Plugin {plugin_id} launch error: {e}")
                break

            if self._running and restart != "never":
                wait = min(restart_count * 2, 30)
                self.sec_logger.info(
                    f"Restarting {plugin_id} in {wait}s (attempt {restart_count})..."
                )
                await asyncio.sleep(wait)

    async def reload_config(self):
        """从数据库重新加载插件/租户配置"""
        try:
            new_config = AppConfig()
            new_config.bridge = self.config.bridge
            new_config.ws_server = self.config.ws_server
            new_config.heartbeat = self.config.heartbeat
            new_config.file_cache = self.config.file_cache
            new_config.routing = self.config.routing

            db_plugins = await self.db.get_all_plugins()
            for p in db_plugins:
                caps = ["text"]
                if p.get("capabilities"):
                    try:
                        import json as _json
                        caps = _json.loads(p["capabilities"])
                    except Exception:
                        pass
                new_config.plugins[p["id"]] = PluginEntry(
                    mode=p["mode"], type=p["type"], name=p["name"],
                    alias=p["alias"] or "", enabled=bool(p["enabled"]),
                    app_secret=p["app_secret"] or "", app_version=p.get("app_version", 1),
                    tenant_id=p["tenant_id"], capabilities=caps,
                )

            db_tenants = await self.db.get_all_tenants()
            for t in db_tenants:
                import json as _json
                cfg = _json.loads(t["config"]) if isinstance(t["config"], str) else t["config"]
                if not isinstance(cfg, dict):
                    cfg = {}
                for k in ("name", "enabled", "role"):
                    cfg.pop(k, None)
                new_config.tenants[t["id"]] = TenantConfig(
                    name=t["name"], enabled=bool(t["enabled"]),
                    role=t["role"], **cfg,
                )
        except Exception as e:
            self.sec_logger.error(f"Config reload failed: {e}")
            return False

        self.sec_logger.info("Reloading config.yaml...")

        # 注册新租户
        for tenant_id, tenant_cfg in new_config.tenants.items():
            await self.db.upsert_tenant(
                tenant_id, tenant_cfg.name, tenant_cfg.enabled, tenant_cfg.role
            )
            self._ensure_tenant_state(tenant_id)

        # 注册新插件
        for plugin_id, plugin in new_config.plugins.items():
            await self.db.upsert_plugin(
                plugin_id, plugin.mode, plugin.type, plugin.name,
                plugin.alias, plugin.enabled, plugin.app_secret,
                plugin.app_version, plugin.capabilities, plugin.tenant_id,
            )

        old_ids = set(self.config.plugins.keys())
        new_ids = set(new_config.plugins.keys())
        for removed_id in old_ids - new_ids:
            if self.downstream_mgr.is_online(removed_id):
                await self.downstream_mgr.disconnect(removed_id)
                self.sec_logger.info(f"Disconnected removed plugin: {removed_id}")
            if self.upstream_mgr.is_online(removed_id):
                await self.upstream_mgr.disconnect(removed_id)
                self.sec_logger.info(f"Disconnected removed upstream: {removed_id}")

        for plugin_id in old_ids & new_ids:
            plugin = new_config.plugins.get(plugin_id)
            if plugin and not plugin.enabled:
                if self.downstream_mgr.is_online(plugin_id):
                    await self.downstream_mgr.disconnect(plugin_id)
                if self.upstream_mgr.is_online(plugin_id):
                    await self.upstream_mgr.disconnect(plugin_id)

        # 更新每个租户的 default_upstream
        for tenant_id in new_config.tenants:
            if tenant_id in self._default_upstream and self._default_upstream[tenant_id] not in new_ids:
                self._default_upstream[tenant_id] = self.router.get_tenant_default_upstream(tenant_id)

        self.router.update_config(new_config)
        self.downstream_mgr.update_heartbeat(
            new_config.heartbeat.interval_seconds,
            new_config.heartbeat.timeout_seconds,
        )
        self.upstream_mgr.update_heartbeat(
            new_config.heartbeat.interval_seconds,
            new_config.heartbeat.timeout_seconds,
        )
        self.cmd_handler.config = new_config
        self.config = new_config
        self.sec_logger.info(
            f"Config reloaded: {len(new_config.plugins)} plugins, {len(new_config.tenants)} tenants"
        )
        return True

    async def _on_upstream_connect(self, upstream_id: str):
        tenant_id = self._get_tenant_for_plugin(upstream_id)
        self._ensure_tenant_state(tenant_id)
        if self._default_upstream.get(tenant_id) is None:
            self._default_upstream[tenant_id] = upstream_id
            self.sec_logger.info(f"Active upstream auto-set for tenant {tenant_id}: {upstream_id}")
        self._save_route_cache()

    async def _on_upstream_disconnect(self, upstream_id: str):
        tenant_id = self._get_tenant_for_plugin(upstream_id)
        if self._default_upstream.get(tenant_id) == upstream_id:
            remaining = self.upstream_mgr.get_online_upstream_ids()
            # 过滤同租户的在线上游
            tenant_upstreams = [
                uid for uid in remaining
                if self._get_tenant_for_plugin(uid) == tenant_id
            ]
            self._default_upstream[tenant_id] = tenant_upstreams[0] if tenant_upstreams else None
            self.sec_logger.info(
                f"Active upstream {upstream_id} disconnected, switched to: {self._default_upstream.get(tenant_id)}"
            )
        self._save_route_cache()

    async def _on_upstream_message(
        self, upstream_id: str, from_user: str, content: str, raw_data: dict
    ):
        if not from_user:
            return

        tenant_id = self._get_tenant_for_plugin(upstream_id)
        self._ensure_tenant_state(tenant_id)

        self._default_upstream[tenant_id] = upstream_id
        context_token = raw_data.get("context_token", "")
        if context_token:
            self._last_context_tokens[tenant_id][from_user] = context_token
        self._user_upstream_map[tenant_id][from_user] = upstream_id
        self._last_upstream_user[tenant_id] = from_user
        self._save_route_cache()

        self.sec_logger.info(
            f"Upstream({upstream_id}) tenant={tenant_id} inbound from {from_user}: {content[:100]}"
        )

        stripped = content.strip()

        if stripped.lower() == "/online -list":
            reply = await self._online_list_reply(tenant_id)
            await self.upstream_mgr.send_to_upstream(upstream_id, {
                "type": "message.send",
                "to": from_user,
                "content": reply,
                "context_token": context_token,
            })
            return

        if stripped.startswith("/") and stripped.split()[0].lower() in (
            "/help", "/h", "/status", "/s", "/list", "/l", "/echo", "/e", "/default", "/d",
            "/switch", "/silent", "/next", "/version", "/v", "/caps", "/web",
            "/files", "/f", "/tenant",
        ):
            reply = await self.cmd_handler.handle(from_user, stripped, tenant_id=tenant_id)
            if reply:
                payload = {
                    "type": "message.send",
                    "to": from_user,
                    "content": reply,
                }
                if context_token:
                    payload["context_token"] = context_token
                await self.upstream_mgr.send_to_upstream(upstream_id, payload)
            return

        # "@main <cmd>" hands the message to bridge-main itself: built-in
        # commands only, never forwarded to the tenant default downstream.
        # Without the prefix, routing (alias > binding > default) is unchanged.
        # A downstream plugin that actually owns the alias "main" keeps it.
        if stripped.lower() == "@main" or stripped.lower().startswith("@main "):
            main_alias_taken = any(
                alias.lower() == "main"
                for alias, _, _ in self.router.list_aliases(tenant_id)
            )
            if not main_alias_taken:
                rest = stripped[5:].strip()
                reply = await self._handle_main_direct(from_user, rest, tenant_id)
                payload = {
                    "type": "message.send",
                    "to": from_user,
                    "content": reply,
                }
                if context_token:
                    payload["context_token"] = context_token
                await self.upstream_mgr.send_to_upstream(upstream_id, payload)
                return

        # Inbound media (image/file): stage it on bridge-main and hand the user
        # a durable HTTP link. Always handled here - never routed downstream as
        # pseudo-text. Requires file_data from the connector (media bytes).
        if raw_data.get("message_type", "text") != "text":
            staged = None
            if raw_data.get("file_data"):
                staged = await self._stage_upstream_file(upstream_id, raw_data)
            if staged:
                content = (
                    f"📎 已暂存: {staged['file_name']} ({self._format_size(staged['size'])})\n"
                    f"下载链接（{self.file_cache.max_days} 天内有效）:\n"
                    f"{staged['url']}"
                )
            else:
                content = "📎 已收到媒体消息，但未能暂存（文件数据缺失或超过大小上限）"
            payload = {"type": "message.send", "to": from_user, "content": content}
            if context_token:
                payload["context_token"] = context_token
            await self.upstream_mgr.send_to_upstream(upstream_id, payload)
            await self.db.log_message(
                from_user, upstream_id, "inbound", raw_data.get("message_type", "file"),
                raw_data.get("file_name", ""),
                tenant_id=tenant_id,
                upstream_plugin_id=upstream_id,
            )
            return

        downstream_id = self.router.resolve(content, tenant_id)
        if downstream_id:
            target_plugin = self.config.plugins.get(downstream_id)
            if target_plugin and target_plugin.mode != "downstream":
                downstream_id = None
        if not downstream_id:
            if self.router.has_explicit_mention(content):
                mention_alias = self.router.get_explicit_mention_alias(content)
                await self.upstream_mgr.send_to_upstream(upstream_id, {
                    "type": "message.send",
                    "to": from_user,
                    "content": f"⚠️ 未找到目标 @{mention_alias}，请检查别名是否正确",
                    "context_token": context_token,
                })
                return
            downstream_id = await self.session_mgr.get_binding(tenant_id, from_user)
        if not downstream_id:
            downstream_id = self.router.get_tenant_default_downstream(tenant_id)

        # Tenant default = "main": the platform itself handles the message
        # (built-ins already dispatched above; plain text gets the main-direct
        # notice, never a downstream fallback).
        if downstream_id == "main":
            reply = await self._handle_main_direct(from_user, content, tenant_id)
            await self.upstream_mgr.send_to_upstream(upstream_id, {
                "type": "message.send",
                "to": from_user,
                "content": reply,
                "context_token": context_token,
            })
            await self.db.log_message(
                from_user, "main", "inbound",
                raw_data.get("message_type", "text"), content,
                tenant_id=tenant_id,
                upstream_plugin_id=upstream_id,
            )
            return

        clean_content = self.router.strip_mention(content, downstream_id)

        ds_msg = MessageReceived(
            request_id=f"in_{raw_data.get('request_id', '')}",
            from_user=from_user,
            sender_name=raw_data.get("sender_name", ""),
            content=clean_content,
            message_type=raw_data.get("message_type", "text"),
            media_url=raw_data.get("media_url", ""),
        )

        msg_dict = ds_msg.to_dict()
        files = raw_data.get("files") or raw_data.get("file_info")
        if files:
            msg_dict["files"] = files

        tenant_buf = self._ds_msg_buffer.setdefault(tenant_id, {})
        tenant_seq = self._ds_msg_seq.setdefault(tenant_id, {})
        buf = tenant_buf.setdefault(downstream_id, deque(maxlen=self._ds_buffer_max))
        seq = tenant_seq.get(downstream_id, 0) + 1
        tenant_seq[downstream_id] = seq
        msg_dict["seq"] = seq
        buf.append(dict(msg_dict))

        success = await self.downstream_mgr.send_raw_to_downstream(downstream_id, msg_dict)
        if not success:
            await self.upstream_mgr.send_to_upstream(upstream_id, {
                "type": "message.send",
                "to": from_user,
                "content": f"\u26a0\ufe0f \u4e0b\u6e38 {downstream_id} \u5f53\u524d\u79bb\u7ebf\uff0c\u6d88\u606f\u672a\u9001\u8fbe",
                "context_token": context_token,
            })

        await self.db.log_message(
            from_user, downstream_id, "inbound",
            raw_data.get("message_type", "text"), content,
            tenant_id=tenant_id,
            upstream_plugin_id=upstream_id,
        )

    async def _handle_file_stage(self, app_id: str, data: dict) -> bool:
        """file.stage: downstream stores a file on bridge-main, gets a direct HTTP link back."""
        request_id = data.get("request_id", "")

        def err(message: str) -> dict:
            return {"type": "file.stage.error", "request_id": request_id, "message": message}

        if not self.config.file_cache.enabled or not self.file_cache:
            await self.downstream_mgr.send_raw_to_downstream(app_id, err("文件缓存未启用"))
            return True
        file_data_b64 = data.get("file_data", "")
        file_name = data.get("file_name", "") or "file"
        if not file_data_b64:
            await self.downstream_mgr.send_raw_to_downstream(app_id, err("缺少 file_data"))
            return True
        try:
            file_bytes = base64.b64decode(file_data_b64)
        except Exception as e:
            await self.downstream_mgr.send_raw_to_downstream(app_id, err(f"file_data base64 解码失败: {e}"))
            return True
        if len(file_bytes) > self.file_cache.max_file_size:
            await self.downstream_mgr.send_raw_to_downstream(
                app_id, err(f"文件超过大小上限 {self._format_size(self.file_cache.max_file_size)}"))
            return True
        try:
            file_id = await self.file_cache.store_file(
                file_bytes, file_name, data.get("mime_type", "application/octet-stream"),
                source_plugin=app_id, target_plugin="main",
            )
        except Exception as e:
            await self.downstream_mgr.send_raw_to_downstream(app_id, err(f"暂存失败: {e}"))
            return True
        meta = self.file_cache.get_metadata(file_id) or {}
        await self.downstream_mgr.send_raw_to_downstream(app_id, {
            "type": "file.stage.ok",
            "request_id": request_id,
            "file_id": file_id,
            "file_name": file_name,
            "size": len(file_bytes),
            "expire": meta.get("expire_time", ""),
            "url": self._build_download_url(file_id),
        })
        self.sec_logger.info(f"file.stage: {app_id} -> {file_id} ({file_name}, {len(file_bytes)}B)")
        return True

    async def _handle_file_delete_ws(self, app_id: str, data: dict) -> bool:
        """file.delete: downstream removes a staged file by file_id."""
        request_id = data.get("request_id", "")
        file_id = data.get("file_id", "")
        info = await self.file_cache.delete_file(file_id) if (self.file_cache and file_id) else None
        if info:
            reply = {
                "type": "file.delete.ok",
                "request_id": request_id,
                "file_id": file_id,
                "file_name": info.get("file_name", ""),
            }
            self.sec_logger.info(f"file.delete: {app_id} removed {file_id}")
        else:
            reply = {
                "type": "file.delete.error",
                "request_id": request_id,
                "file_id": file_id,
                "message": "文件不存在或已删除",
            }
        await self.downstream_mgr.send_raw_to_downstream(app_id, reply)
        return True

    async def _stage_upstream_file(self, upstream_id: str, raw_data: dict) -> Optional[dict]:
        """Stage an inbound upstream media message that carries inline file data."""
        if not self.config.file_cache.enabled or not self.file_cache:
            return None
        try:
            file_bytes = base64.b64decode(raw_data.get("file_data", ""))
        except Exception:
            return None
        if not file_bytes:
            return None
        file_name = raw_data.get("file_name") or f"{raw_data.get('message_type', 'file')}_{int(time.time())}"
        try:
            file_id = await self.file_cache.store_file(
                file_bytes, file_name, raw_data.get("mime_type", "application/octet-stream"),
                source_plugin=upstream_id, target_plugin="main",
            )
        except Exception as e:
            self.sec_logger.error(f"upstream file stage failed: {e}")
            return None
        meta = self.file_cache.get_metadata(file_id) or {}
        return {
            "file_id": file_id,
            "file_name": file_name,
            "size": len(file_bytes),
            "url": self._build_download_url(file_id),
            "expire": meta.get("expire_time", ""),
        }

    async def _online_list_reply(self, tenant_id: str) -> str:
        tenant_plugins = await self.db.get_tenant_plugins(tenant_id)
        online_upstreams = set(self.upstream_mgr.get_online_upstream_ids())
        online_downstreams = set(self.downstream_mgr.get_online_app_ids())
        lines = [f"Tenant: {tenant_id} | Plugins:"]
        for p in tenant_plugins:
            mode_label = "upstream" if p["mode"] == "upstream" else "downstream"
            is_online = (p["mode"] == "upstream" and p["id"] in online_upstreams) or \
                        (p["mode"] == "downstream" and p["id"] in online_downstreams)
            status_str = "online" if is_online else "offline"
            active_mark = " <ACTIVE" if p["id"] == self._default_upstream.get(tenant_id) else ""
            lines.append(f"  {p['id']} ({mode_label}) [{status_str}]{active_mark}")
        return "\n".join(lines)

    async def _handle_main_direct(self, from_user: str, rest: str, tenant_id: str) -> str:
        """Handle a '@main ...' message: built-in commands only, no downstream fallback."""
        if not rest:
            return "ℹ️ 用法: @main <内置指令>（如 @main /status、@main /files）。@main 消息只由 main 处理，不转发下游。"
        if rest.lower() == "/online -list":
            return await self._online_list_reply(tenant_id)
        if rest.startswith("/"):
            reply = await self.cmd_handler.handle(from_user, rest, tenant_id=tenant_id)
            if reply:
                return reply
            return f"⚠️ 未知指令 {rest.split()[0]}，main 不转发该消息。发送 @main /help 查看内置指令。"
        return "ℹ️ @main 只处理内置指令，不转发普通消息。发送 @main /help 查看指令列表。"

    async def _on_downstream_message(self, app_id: str, data: dict):
        msg_type = data.get("type", "")
        target_user = data.get("to", "")
        content = data.get("content", "")
        tenant_id = self._get_tenant_for_plugin(app_id)
        self._ensure_tenant_state(tenant_id)

        # Explicit downstream -> bridge-main file staging (and delete): never
        # routed to an upstream user, the reply goes back to the plugin itself.
        if msg_type == "file.stage":
            return await self._handle_file_stage(app_id, data)
        if msg_type == "file.delete":
            return await self._handle_file_delete_ws(app_id, data)

        # to="@main" on a file.send: deliver the file to bridge-main itself -
        # stage it and reply to the plugin with the download link (file.stage.ok).
        # Text to @main gets a usage hint instead of a user-lookup miss.
        if target_user.strip().lower() in ("@main", "main"):
            if msg_type == "file.send" or data.get("file_data"):
                data.setdefault("request_id", "")
                return await self._handle_file_stage(app_id, data)
            await self.downstream_mgr.send_raw_to_downstream(app_id, {
                "type": "file.stage.error",
                "request_id": data.get("request_id", ""),
                "message": 'to="@main" 只接收文件（file.send + file_data）',
            })
            return True

        if content and msg_type in ("message", "message.send", ""):
            target_ds = self.router.resolve(content, tenant_id)
            if target_ds:
                target_plugin = self.config.plugins.get(target_ds)
                if target_plugin and target_plugin.mode == "downstream":
                    # 跨租户检查
                    if target_plugin.tenant_id != tenant_id:
                        tc = self._get_tenant_config(tenant_id)
                        allowed = tc.allowed_cross_tenant if tc else []
                        if target_plugin.tenant_id not in allowed:
                            self.sec_logger.info(
                                f"Cross-tenant blocked: {tenant_id} -> {target_plugin.tenant_id}"
                            )
                            return False

                    now = time.time()
                    dedup_key = f"relay:{target_ds}:{hashlib.md5(content.encode()).hexdigest()}"
                    tenant_dedup = self._dedup_cache.setdefault(tenant_id, {})
                    if dedup_key in tenant_dedup and (now - tenant_dedup[dedup_key]) < self._dedup_window:
                        self.sec_logger.info(
                            f"Dedup: dropped duplicate relay to {target_ds} from {app_id}: {content[:40]}"
                        )
                        return False
                    tenant_dedup[dedup_key] = now

                    sender_plugin = self.config.plugins.get(app_id)
                    sender_alias = sender_plugin.alias if sender_plugin else ""
                    sender = sender_alias or app_id
                    clean = self.router.strip_mention(content, target_ds)

                    relay_msg = MessageReceived(
                        request_id=f"relay_{int(time.time() * 1000)}",
                        from_user=sender,
                        sender_name=app_id,
                        content=clean,
                        message_type="text",
                    ).to_dict()

                    tenant_buf = self._ds_msg_buffer.setdefault(tenant_id, {})
                    tenant_seq = self._ds_msg_seq.setdefault(tenant_id, {})
                    buf = tenant_buf.setdefault(target_ds, deque(maxlen=self._ds_buffer_max))
                    seq = tenant_seq.get(target_ds, 0) + 1
                    tenant_seq[target_ds] = seq
                    relay_msg["seq"] = seq
                    buf.append(dict(relay_msg))

                    self.sec_logger.info(
                        f"Relay: {app_id} -> {target_ds}: {clean[:100]}"
                    )
                    await self.downstream_mgr.send_raw_to_downstream(target_ds, relay_msg)
                    return True

        if not target_user:
            return False

        now = time.time()
        tenant_dedup = self._dedup_cache.setdefault(tenant_id, {})

        request_id = data.get("request_id", "")
        if request_id and request_id.startswith(("q_", "p_")):
            if request_id in tenant_dedup and (now - tenant_dedup[request_id]) < self._dedup_window:
                self.sec_logger.info(
                    f"Dedup: dropped duplicate request_id={request_id} to {target_user} from {app_id}"
                )
                return False
            tenant_dedup[request_id] = now

        content = data.get("content", "")
        if content and msg_type in ("message", "message.send", ""):
            dedup_key = f"{target_user}:{hashlib.md5(content.encode()).hexdigest()}"
            if dedup_key in tenant_dedup and (now - tenant_dedup[dedup_key]) < self._dedup_window:
                self.sec_logger.info(
                    f"Dedup: dropped duplicate content to {target_user} from {app_id}: {content[:40]}"
                )
                return False
            tenant_dedup[dedup_key] = now

        expired = [k for k, t in tenant_dedup.items() if now - t > self._dedup_window * 2]
        for k in expired:
            del tenant_dedup[k]

        # Route replies through the upstream this user last messaged from (set
        # on every inbound, see _on_upstream_message). The tenant-wide default
        # alone is wrong after a connector restart: _on_upstream_disconnect
        # flips it to any other online upstream in the tenant (e.g. synology_main),
        # so WeChat replies would silently go out on the Synology channel until
        # the user happens to send another message.
        upstream_id = self._user_upstream_map.get(tenant_id, {}).get(target_user)
        if not upstream_id or not self.upstream_mgr.is_online(upstream_id):
            upstream_id = self._default_upstream.get(tenant_id)
        if not upstream_id or not self.upstream_mgr.is_online(upstream_id):
            online_upstreams = self.upstream_mgr.get_online_upstream_ids()
            tenant_upstreams = [
                uid for uid in online_upstreams
                if self._get_tenant_for_plugin(uid) == tenant_id
            ]
            if tenant_upstreams:
                upstream_id = tenant_upstreams[0]
            else:
                self.sec_logger.warn(
                    f"No upstream available for tenant {tenant_id} downstream reply to {target_user}"
                )
                return False

        if msg_type == "file.send" and not self._upstream_accepts_files(upstream_id):
            await self._handle_file_degradation(upstream_id, target_user, data)
            return True

        modified_data = dict(data)
        content = data.get("content", "")
        if content and msg_type in ("message", "message.send", ""):
            plugin = self.config.plugins.get(app_id)
            if plugin:
                prefix = f"({plugin.alias})" if plugin.alias else f"({app_id})"
            else:
                prefix = f"({app_id})"
            modified_data["content"] = f"{prefix} {content}"

        success = await self.upstream_mgr.send_to_upstream(upstream_id, modified_data)
        if success and msg_type in ("message", "message.send", "file.send", ""):
            await self.db.log_message(
                target_user, app_id, "outbound",
                data.get("message_type", msg_type),
                data.get("content", ""),
                tenant_id=tenant_id,
                upstream_plugin_id=upstream_id,
            )
        return success

    def _plugin_has_capability(self, plugin_id: str, cap: str) -> bool:
        plugin = self.config.plugins.get(plugin_id)
        if not plugin:
            return False
        return cap in (plugin.capabilities or ["text"])

    # Connector types that natively support file delivery. The DB `plugins`
    # table can carry stale/default capabilities (e.g. API-registered plugins
    # get ["text"] even when the connector itself implements file.send), which
    # silently degraded every file.send into a localhost download link. Trust
    # the connector type first; only clearly text-only channels degrade.
    _FILE_CAPABLE_TYPES = {"ilink", "wechat", "synology", "hermes"}

    def _upstream_accepts_files(self, plugin_id: str) -> bool:
        plugin = self.config.plugins.get(plugin_id)
        if not plugin:
            # Unknown plugin: assume the live WS connector knows what it registered
            # for; bridge cannot verify capability without config anyway.
            return True
        if plugin.type in self._FILE_CAPABLE_TYPES:
            return True
        return "files" in (plugin.capabilities or ["text"])

    @staticmethod
    def _detect_lan_ip() -> str:
        """Best-effort primary outbound IP (UDP connect trick, no packets sent)."""
        import socket
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                s.connect(("8.8.8.8", 80))
                return s.getsockname()[0]
            finally:
                s.close()
        except Exception:
            return ""

    def _build_download_url(self, file_id: str) -> str:
        """Direct HTTP URL for a cached file. download_base_url wins; otherwise
        ws_server.host is usually 0.0.0.0 and a localhost link is useless to a
        remote chat user -- prefer the detected primary external IP, fall back
        to localhost only when detection fails (local-only access)."""
        base = self.config.file_cache.download_base_url
        if base:
            return f"{base.rstrip('/')}/api/file/{file_id}"
        host = self.config.ws_server.host
        if not host or host == "0.0.0.0":
            host = self._detect_lan_ip() or "localhost"
        return f"http://{host}:{self.config.ws_server.port}/api/file/{file_id}"

    def _format_size(self, size: int) -> str:
        if size < 1024:
            return f"{size} B"
        elif size < 1024 * 1024:
            return f"{size / 1024:.1f} KB"
        else:
            return f"{size / (1024 * 1024):.1f} MB"

    async def _handle_file_degradation(self, upstream_id: str, target_user: str, data: dict):
        file_data_b64 = data.get("file_data", "")
        file_name = data.get("file_name", "unknown")
        file_size = len(base64.b64decode(file_data_b64)) if file_data_b64 else 0

        plugin = self.config.plugins.get(upstream_id)
        plugin_name = plugin.name if plugin else upstream_id

        if self.config.file_cache.enabled and file_data_b64:
            try:
                file_bytes = base64.b64decode(file_data_b64)
                mime_type = data.get("mime_type", "application/octet-stream")
                file_id = await self.file_cache.store_file(
                    file_bytes, file_name, mime_type,
                    source_plugin=data.get("app_id", ""),
                    target_plugin=upstream_id,
                )
                download_url = self._build_download_url(file_id)

                content = (
                    f"📎 文件: {file_name} ({self._format_size(file_size)})\n"
                    f"下载链接（{self.file_cache.max_days} 天内有效）:\n"
                    f"{download_url}\n"
                    f"💡 {plugin_name} 不支持直接接收文件，请点击链接下载。"
                )
            except Exception as e:
                self.sec_logger.error(f"File cache error: {e}")
                content = (
                    f"📎 文件: {file_name} ({self._format_size(file_size)})\n"
                    f"⚠️ {plugin_name} 不支持文件接收，且缓存存储失败: {e}"
                )
        else:
            content = (
                f"📎 文件: {file_name} ({self._format_size(file_size)})\n"
                f"⚠️ {plugin_name} 不支持文件接收，文件内容无法传递。"
            )

        await self.upstream_mgr.send_to_upstream(upstream_id, {
            "type": "message.send",
            "to": target_user,
            "content": content,
        })
