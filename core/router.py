from __future__ import annotations

import re
from typing import Optional

from utils.config_parser import AppConfig


class Router:
    def __init__(self, config: AppConfig):
        self.config = config
        self._tenant_alias_maps: dict[str, dict[str, str]] = {}
        self._rebuild_all()

    def _rebuild_all(self):
        self._tenant_alias_maps.clear()
        for plugin_id, plugin in self.config.plugins.items():
            tid = plugin.tenant_id
            if plugin.alias and plugin.enabled:
                self._tenant_alias_maps.setdefault(tid, {})[plugin.alias.lower()] = plugin_id

    def update_config(self, config: AppConfig):
        self.config = config
        self._rebuild_all()

    def resolve(self, text: str, tenant_id: str = "default") -> Optional[str]:
        text_lower = text.lower().strip()
        alias_map = self._tenant_alias_maps.get(tenant_id, {})
        for alias, plugin_id in alias_map.items():
            pattern = f"@{alias}"
            if text_lower.startswith(pattern + " ") or text_lower == pattern:
                return plugin_id
        return None

    def has_explicit_mention(self, text: str) -> bool:
        import re as _re
        m = _re.match(r"^@(\S+)", text.strip())
        return m is not None

    def get_explicit_mention_alias(self, text: str) -> Optional[str]:
        import re as _re
        m = _re.match(r"^@(\S+)", text.strip())
        return m.group(1) if m else None

    def strip_mention(self, text: str, plugin_id: str) -> str:
        plugin = self.config.plugins.get(plugin_id)
        if plugin and plugin.alias:
            pattern = f"@{plugin.alias.lower()}"
            text_lower = text.lower()
            if text_lower.startswith(pattern + " "):
                return text[len(plugin.alias) + 2:].strip()
            elif text_lower == pattern:
                return ""
        return text

    def format_reply_prefix(self, plugin_id: str) -> str:
        plugin = self.config.plugins.get(plugin_id)
        if plugin and plugin.alias:
            return f"@{plugin.alias} "
        return ""

    def list_aliases(self, tenant_id: Optional[str] = None) -> list[tuple[str, str, str]]:
        result = []
        for plugin_id, plugin in self.config.plugins.items():
            if plugin.mode == "downstream" and plugin.alias and plugin.enabled:
                if tenant_id is None or plugin.tenant_id == tenant_id:
                    result.append((plugin.alias, plugin_id, plugin.name))
        return result

    def get_tenant_default_downstream(self, tenant_id: str) -> Optional[str]:
        tc = self.config.tenants.get(tenant_id)
        if tc and tc.default_downstream:
            return tc.default_downstream
        for pid, p in self.config.plugins.items():
            if p.tenant_id == tenant_id and p.mode == "downstream" and p.enabled:
                return pid
        return None

    def set_tenant_default_downstream(self, tenant_id: str, alias_or_id: str) -> Optional[str]:
        alias_lower = alias_or_id.lower().lstrip("@")
        # "main" = the platform itself: not a plugin, handled as main-direct
        # routing in the platform (built-in commands, media auto-staging).
        if alias_lower == "main":
            tc = self.config.tenants.get(tenant_id)
            if tc:
                tc.default_downstream = "main"
            return "main"
        for pid, p in self.config.plugins.items():
            if p.tenant_id == tenant_id and p.mode == "downstream" and p.enabled:
                if p.alias and p.alias.lower() == alias_lower:
                    tc = self.config.tenants.get(tenant_id)
                    if tc:
                        tc.default_downstream = pid
                    return pid
                if pid == alias_or_id:
                    tc = self.config.tenants.get(tenant_id)
                    if tc:
                        tc.default_downstream = pid
                    return pid
        return None

    def get_tenant_default_upstream(self, tenant_id: str) -> Optional[str]:
        tc = self.config.tenants.get(tenant_id)
        if tc and tc.default_upstream:
            return tc.default_upstream
        for pid, p in self.config.plugins.items():
            if p.tenant_id == tenant_id and p.mode == "upstream" and p.enabled:
                return pid
        return None

    def get_tenant_plugins(
        self, tenant_id: str, mode: Optional[str] = None
    ) -> list[tuple[str, str, str, str]]:
        result = []
        for plugin_id, plugin in self.config.plugins.items():
            if plugin.tenant_id == tenant_id and plugin.enabled:
                if mode is None or plugin.mode == mode:
                    result.append((plugin_id, plugin.alias, plugin.mode, plugin.name))
        return result
