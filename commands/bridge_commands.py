from __future__ import annotations

import datetime
import secrets
from typing import TYPE_CHECKING, Optional

from commands.base import parse_command

if TYPE_CHECKING:
    from core.router import Router
    from core.session import SessionManager
    from core.database import Database
    from downstream.downstream_manager import DownstreamManager
    from utils.config_parser import AppConfig


HELP_TEXT = """\U0001f4da ilink-bridge \u547d\u4ee4\u5217\u8868

/help|/h          \u663e\u793a\u6b64\u5e2e\u52a9
/status|/s        \u663e\u793a\u5e73\u53f0\u72b6\u6001
/list|/l          \u5217\u51fa\u672c\u79df\u6237\u6240\u6709\u63d2\u4ef6\u53ca\u5728\u7ebf\u72b6\u6001
/echo|/e <text>    \u56de\u663e\u6d88\u606f\uff08\u6d4b\u8bd5\u8fde\u63a5\u7528\uff09
/default|/d       \u663e\u793a\u5f53\u524d\u9ed8\u8ba4\u4e0b\u6e38
/default -list     \u5217\u51fa\u672c\u79df\u6237\u6240\u6709\u4e0b\u6e38\u53ca\u522b\u540d
/switch <alias>    \u5207\u6362\u5230\u672c\u79df\u6237\u5185\u6307\u5b9a\u4e0b\u6e38\uff08\u5982 /switch oc1\uff09
/silent on|off     \u9759\u9ed8\u6a21\u5f0f\u5f00\u5173
/next              \u91cd\u7f6e\u6d88\u606f\u8ba1\u6570
/version|/v        \u663e\u793a\u7248\u672c\u4fe1\u6068
/caps              \u663e\u793a\u672c\u79df\u6237\u6240\u6709\u63d2\u4ef6\u7684\u80fd\u529b\u914d\u7f6e
/caps <alias>      \u663e\u793a\u6307\u5b9a\u63d2\u4ef6\u7684\u80fd\u529b
/web               \u751f\u6210Web\u767b\u5f55\u52a8\u6001\u7801
/files|/f         \u5217\u51famain\u6682\u5b58\u6587\u4ef6\u53ca\u4e0b\u8f7d\u94fe\u63a5
/files -del <id|\u5e8f\u53f7>  \u5220\u9664\u6682\u5b58\u6587\u4ef6

@main <指令>      指定由 main 直接处理（未知指令不转发下游兜底）"""


class BridgeCommands:
    def __init__(
        self,
        config: "AppConfig",
        router: "Router",
        session_mgr: "SessionManager",
        downstream_mgr: "DownstreamManager",
        db: "Database",
        upstream_mgr: "UpstreamManager" = None,
        file_cache=None,
        file_url_builder=None,
    ):
        self.config = config
        self.router = router
        self.session_mgr = session_mgr
        self.downstream_mgr = downstream_mgr
        self.upstream_mgr = upstream_mgr
        self.db = db
        self.file_cache = file_cache
        self.file_url_builder = file_url_builder

    # Max entries shown by /files before the "...N more" note.
    FILES_LIST_LIMIT = 20

    def _live_online(self, plugin: dict) -> bool:
        """Live liveness (WS connection table), consistent with the send path; falls back to DB status for unknown modes."""
        mode = plugin.get("mode") or ""
        pid = plugin["id"]
        try:
            if mode == "downstream":
                return self.downstream_mgr.is_online(pid)
            if mode == "upstream" and self.upstream_mgr is not None:
                return self.upstream_mgr.is_online(pid)
        except Exception:
            pass
        return plugin.get("status") == 1

    async def handle(self, user_id: str, text: str, tenant_id: str = "default") -> str | None:
        parsed = parse_command(text)
        if not parsed:
            return None

        cmd = parsed.command
        args = parsed.args

        if cmd in ("help", "h"):
            return await self._cmd_help()
        elif cmd in ("status", "s"):
            return await self._cmd_status(tenant_id)
        elif cmd in ("list", "l"):
            return await self._cmd_list(tenant_id)
        elif cmd == "switch":
            return await self._cmd_switch(user_id, args, tenant_id)
        elif cmd == "silent":
            return await self._cmd_silent(args)
        elif cmd in ("echo", "e"):
            return await self._cmd_echo(args)
        elif cmd in ("default", "d"):
            return await self._cmd_default(args, tenant_id)
        elif cmd == "next":
            return "\u2705 \u6d88\u606f\u8ba1\u6570\u5df2\u91cd\u7f6e"
        elif cmd in ("version", "v"):
            return "ilink-bridge v2.1.0"
        elif cmd == "caps":
            return await self._cmd_caps(args, tenant_id)
        elif cmd == "web":
            return await self._cmd_web(user_id, tenant_id)
        elif cmd in ("files", "f"):
            return await self._cmd_files(args)
        else:
            return None

    async def _cmd_echo(self, args: list[str]) -> str:
        now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        text = " ".join(args)
        if text:
            return f"\u23f0 {now}\uff0c{text}"
        return f"\u23f0 {now}"

    async def _cmd_default(self, args: list[str], tenant_id: str) -> str:
        if args and args[0] == "-list":
            lines = [f"Tenant [{tenant_id}] downstreams:"]
            for alias, pid, name in self.router.list_aliases(tenant_id):
                is_online = self.downstream_mgr.is_online(pid)
                status_icon = "\U0001f4aa" if is_online else "\U0001f4a4"
                lines.append(f"  @{alias} -> {pid} ({name}) {status_icon}")
            if not self.router.list_aliases(tenant_id):
                lines.append("  (no downstreams configured)")
            return "\n".join(lines)
        if args:
            target = args[0]
            new_pid = self.router.set_tenant_default_downstream(tenant_id, target)
            if not new_pid:
                aliases = self.router.list_aliases(tenant_id)
                alias_list = ", ".join(f"@{a}" for a, _, _ in aliases) if aliases else "无"
                return f"❌ 未找到下游 {target}，可用别名: {alias_list}（或 main = 由平台直接处理）"
            if new_pid == "main":
                return "✅ 默认目的地已切换为: main（主平台）\n- 指令由 main 直接处理\n- 发送文件/图片自动暂存并返回下载链接"
            plugin = self.config.plugins.get(new_pid)
            name = plugin.name if plugin else new_pid
            alias = f" @{plugin.alias}" if plugin and plugin.alias else ""
            tc = self.config.tenants.get(tenant_id)
            cfg = dict(tc.__dict__) if tc else {}
            cfg["default_downstream"] = new_pid
            await self.db.update_tenant_config(tenant_id, cfg)
            return f"✅ 默认下游已切换为: {new_pid} ({name}){alias}"
        default = self.router.get_tenant_default_downstream(tenant_id)
        if not default:
            return f"\u274c \u79df\u6237 {tenant_id} \u672a\u914d\u7f6e\u9ed8\u8ba4\u4e0b\u6e38"
        plugin = self.config.plugins.get(default)
        name = plugin.name if plugin else default
        alias = f" @{plugin.alias}" if plugin and plugin.alias else ""
        is_online = self.downstream_mgr.is_online(default)
        status_icon = "\U0001f4aa" if is_online else "\U0001f4a4"
        return f"Current default: {default} ({name}){alias} {status_icon}"

    async def _cmd_help(self) -> str:
        return HELP_TEXT

    async def _cmd_status(self, tenant_id: str) -> str:
        tenant_plugins = await self.db.get_tenant_plugins(tenant_id)
        online = sum(1 for p in tenant_plugins if self._live_online(p))
        total = len(tenant_plugins)
        return (
            f"\U0001F4CA ilink-bridge \u72b6\u6001 (tenant: {tenant_id})\n"
            f"\u63d2\u4ef6: {online}/{total} \u5728\u7ebf\n"
            f"\u5fc3\u8df3\u95f4\u9694: {self.config.heartbeat.interval_seconds}s\n"
            f"\u8d85\u65f6\u9608\u503c: {self.config.heartbeat.timeout_seconds}s"
        )

    async def _cmd_list(self, tenant_id: str) -> str:
        tenant_plugins = await self.db.get_tenant_plugins(tenant_id)
        if not tenant_plugins:
            return "\U0001F4CB \u6682\u65e0\u63d2\u4ef6\u914d\u7f6e"

        lines = [f"\U0001F4CA \u63d2\u4ef6\u72b6\u6001 (tenant: {tenant_id})\uff1a"]
        for p in tenant_plugins:
            status_icon = "\u2705" if self._live_online(p) else "\u274c"
            mode_tag = f"[{p['mode']}]" if p["mode"] else ""
            alias = f" ({p['alias']})" if p["alias"] else ""
            enabled = "" if p["enabled"] else " [\u5df2\u7981\u7528]"
            lines.append(f"{status_icon} {mode_tag} {p['id']}{alias} - {p['name']}{enabled}")
        return "\n".join(lines)

    async def _cmd_switch(self, user_id: str, args: list[str], tenant_id: str) -> str:
        if not args:
            aliases = self.router.list_aliases(tenant_id)
            return "\u7528\u6cd5: /switch <alias>\n\u53ef\u7528\u522b\u540d: " + ", ".join(
                f"{a}({n})" for a, _, n in aliases
            )

        alias = args[0].lower()
        plugin = await self.db.get_plugin_by_alias(alias)
        if not plugin:
            return f"\u274c \u672a\u627e\u5230\u522b\u540d '{alias}' \u5bf9\u5e94\u7684\u63d2\u4ef6"

        # 检查是否属于当前租户
        if plugin.get("tenant_id", "default") != tenant_id:
            return f"\u274c \u522b\u540d '{alias}' \u4e0d\u5c5e\u4e8e\u5f53\u524d\u79df\u6237"

        await self.session_mgr.set_binding(tenant_id, user_id, plugin["id"])
        return f"\u2705 \u5df2\u5207\u6362\u5230 {plugin['name']} ({plugin['id']})"

    async def _cmd_silent(self, args: list[str]) -> str:
        if not args:
            return "\u7528\u6cd5: /silent on|off"
        mode = args[0].lower()
        if mode not in ("on", "off"):
            return "\u7528\u6cd5: /silent on|off"
        return "\u2705 \u9759\u9ed8\u6a21\u5f0f\u5df2" + ("\u5f00\u542f" if mode == "on" else "\u5173\u95ed")

    async def _cmd_version(self) -> str:
        return "ilink-bridge v2.1.0"

    async def _cmd_caps(self, args: list[str], tenant_id: str) -> str:
        if args:
            alias = args[0].lower()
            plugin = await self.db.get_plugin_by_alias(alias)
            if not plugin:
                plugin_data = await self.db.get_plugin(alias)
                if not plugin_data:
                    return f"\u274c \u672a\u627e\u5230\u63d2\u4ef6 '{alias}'"
                plugin = plugin_data
            caps = plugin.get("capabilities", ["text"])
            status = "\u2705" if plugin["status"] == 1 else "\u274c"
            return (
                f"\U0001f4ca {plugin['name']} ({plugin['id']}) {status}\n"
                f"\u80fd\u529b: {', '.join(caps)}"
            )

        tenant_plugins = await self.db.get_tenant_plugins(tenant_id)
        if not tenant_plugins:
            return "\U0001F4CB \u6682\u65e0\u63d2\u4ef6\u914d\u7f6e"

        lines = [f"\U0001f4ca \u63d2\u4ef6\u80fd\u529b\u914d\u7f6e (tenant: {tenant_id})\uff1a"]
        for p in tenant_plugins:
            caps = p.get("capabilities", ["text"])
            status = "\u2705" if p["status"] == 1 else "\u274c"
            alias = f" ({p['alias']})" if p["alias"] else ""
            lines.append(f"{status} {p['id']}{alias}: {', '.join(caps)}")
        return "\n".join(lines)

    async def _cmd_web(self, user_id: str, tenant_id: str) -> str:
        code = await self.db.create_web_code(tenant_id, user_id)
        return (
            f"\U0001f510 Web \u767b\u5f55\u52a8\u6001\u7801\uff1a{code}\n"
            f"\u6709\u6548\u671f 15 \u5206\u949f\uff0c\u4e00\u6b21\u6027\u4f7f\u7528\n"
            f"\u8bbf\u95ee http://aprs2.hellocq.net:8765/"
        )

    @staticmethod
    def _fmt_size(size) -> str:
        try:
            size = int(size)
        except (TypeError, ValueError):
            return "?"
        if size < 1024:
            return f"{size} B"
        if size < 1024 * 1024:
            return f"{size / 1024:.1f} KB"
        return f"{size / (1024 * 1024):.1f} MB"

    def _file_download_url(self, file_id: str) -> str:
        """Direct HTTP link; the platform-provided builder knows the external base URL."""
        if self.file_url_builder:
            try:
                return self.file_url_builder(file_id)
            except Exception:
                pass
        base = ""
        try:
            base = (self.config.file_cache.download_base_url or "").rstrip("/")
        except Exception:
            pass
        return f"{base}/api/file/{file_id}" if base else f"/api/file/{file_id}"

    async def _cmd_files(self, args: list[str]) -> str:
        if self.file_cache is None:
            return "⚠️ 文件缓存未启用，无暂存文件"
        if args and args[0].lower() in ("-del", "-d", "-rm", "-delete"):
            return await self._files_delete(args[1:])
        try:
            files = self.file_cache.list_files()
        except Exception as e:
            return f"⚠️ 读取暂存文件失败: {e}"
        if not files:
            return "📭 main 上暂无暂存文件（文件在降级发送时自动暂存）"
        files.sort(key=lambda m: str(m.get("upload_time", "")), reverse=True)
        total = len(files)
        lines = [f"📎 main 暂存文件（共 {total} 个）:"]
        for i, meta in enumerate(files[: self.FILES_LIST_LIMIT], 1):
            name = meta.get("original_name", "?")
            fid = meta.get("file_id", "")
            expire = str(meta.get("expire_time", "")).replace("T", " ").removesuffix("Z")
            lines.append(f"{i}. {name}（{self._fmt_size(meta.get('size', 0))}，有效期至 {expire}）")
            # Bare URL on its own line: any prefix (emoji/space) breaks WeChat's
            # auto-linkify and the link arrives as dead plain text.
            lines.append(self._file_download_url(fid))
        if total > self.FILES_LIST_LIMIT:
            lines.append(f"…其余 {total - self.FILES_LIST_LIMIT} 个未显示")
        lines.append("删除: /files -del <file_id|序号>")
        return "\n".join(lines)

    async def _files_delete(self, targets: list[str]) -> str:
        if not targets:
            return "用法: /files -del <file_id|序号>（序号见 /files 列表，从 1 起，可一次多个）"
        try:
            files = sorted(self.file_cache.list_files(),
                           key=lambda m: str(m.get("upload_time", "")), reverse=True)
        except Exception as e:
            return f"⚠️ 读取暂存文件失败: {e}"
        by_id = {m.get("file_id", ""): m for m in files}
        lines = []
        for t in targets:
            meta = by_id.get(t)
            if meta is None and t.isdigit() and 1 <= int(t) <= len(files):
                meta = files[int(t) - 1]
            if meta is None:
                lines.append(f"⚠️ 未找到 {t}")
                continue
            fid = meta.get("file_id", "")
            info = await self.file_cache.delete_file(fid)
            if info:
                lines.append(f"🗑 已删除 {info.get('file_name', '?')}（{fid}）")
            else:
                lines.append(f"⚠️ 删除失败 {fid}")
        return "\n".join(lines)
