from __future__ import annotations

import json
import os
import random
import secrets
import string
import time
from pathlib import Path
from typing import Any, Optional

import aiosqlite

_TENANT_ID_CHARS = string.ascii_lowercase + string.digits


def _gen_tenant_id() -> str:
    return "".join(random.choices(_TENANT_ID_CHARS, k=8))


DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS plugins (
    id TEXT PRIMARY KEY,
    mode TEXT DEFAULT 'downstream',
    type TEXT NOT NULL,
    name TEXT NOT NULL,
    alias TEXT,
    enabled INTEGER DEFAULT 1,
    app_secret TEXT,
    app_version INTEGER DEFAULT 1,
    status INTEGER DEFAULT 0,
    last_heartbeat_at REAL,
    connected_at REAL,
    ws_session_id TEXT,
    capabilities TEXT DEFAULT '["text"]',
    tenant_id TEXT DEFAULT 'default',
    auto_launch_command TEXT DEFAULT '',
    auto_launch_workdir TEXT DEFAULT '.',
    auto_launch_restart TEXT DEFAULT 'on-failure'
);

CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    upstream_user_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    plugin_session_id TEXT,
    tenant_id TEXT DEFAULT 'default',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tenant_id, upstream_user_id)
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    upstream_user_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    upstream_plugin_id TEXT DEFAULT '',
    direction TEXT NOT NULL,
    content_type TEXT NOT NULL,
    content TEXT,
    tenant_id TEXT DEFAULT 'default',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS tenants (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    enabled INTEGER DEFAULT 1,
    role TEXT DEFAULT 'user',
    config TEXT DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS web_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code TEXT,
    tenant_id TEXT,
    upstream_user_id TEXT,
    role TEXT DEFAULT 'user',
    token TEXT,
    code_expires_at REAL,
    used INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS system_config (
    key TEXT PRIMARY KEY,
    value TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._db: Optional[aiosqlite.Connection] = None

    async def init(self):
        os.makedirs(os.path.dirname(self.db_path) or ".", exist_ok=True)
        self._db = await aiosqlite.connect(self.db_path)
        self._db.row_factory = aiosqlite.Row
        await self._db.executescript(DB_SCHEMA)

        await self._migrate_v1()
        await self._migrate_v2()
        await self._migrate_v3()
        await self._migrate_v4()
        await self._db.commit()

    # ====== 系统配置（key-value）======

    async def get_config(self, key: str, default: str = "") -> str:
        cursor = await self._db.execute(
            "SELECT value FROM system_config WHERE key = ?", (key,)
        )
        row = await cursor.fetchone()
        return row["value"] if row else default

    async def get_all_config(self) -> dict[str, str]:
        cursor = await self._db.execute("SELECT key, value FROM system_config")
        rows = await cursor.fetchall()
        return {r["key"]: r["value"] for r in rows}

    async def set_config(self, key: str, value: str):
        await self._db.execute(
            """INSERT INTO system_config (key, value, updated_at)
               VALUES (?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=CURRENT_TIMESTAMP""",
            (key, value),
        )
        await self._db.commit()

    async def set_config_batch(self, configs: dict[str, str]):
        for k, v in configs.items():
            await self._db.execute(
                """INSERT INTO system_config (key, value, updated_at)
                   VALUES (?, ?, CURRENT_TIMESTAMP)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=CURRENT_TIMESTAMP""",
                (k, v),
            )
        await self._db.commit()

    async def _migrate_v1(self):
        cur = await self._db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='downstreams'"
        )
        has_downstreams = await cur.fetchone()
        cur = await self._db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='plugins'"
        )
        has_plugins = await cur.fetchone()

        if has_downstreams and has_plugins:
            await self._db.execute(
                "INSERT OR IGNORE INTO plugins (id, mode, type, name, alias, enabled, app_secret, app_version, status, last_heartbeat_at, connected_at, ws_session_id) SELECT id, 'downstream', type, name, alias, enabled, app_secret, 1, status, last_heartbeat_at, connected_at, ws_session_id FROM downstreams"
            )
            await self._db.execute("DROP TABLE downstreams")
        elif has_downstreams:
            await self._db.execute("ALTER TABLE downstreams RENAME TO plugins")

        if has_downstreams or has_plugins:
            cols = await self._db.execute("PRAGMA table_info(plugins)")
            col_names = [row[1] for row in await cols.fetchall()]
            if "mode" not in col_names:
                await self._db.execute(
                    "ALTER TABLE plugins ADD COLUMN mode TEXT DEFAULT 'downstream'"
                )
            if "app_version" not in col_names:
                await self._db.execute(
                    "ALTER TABLE plugins ADD COLUMN app_version INTEGER DEFAULT 1"
                )
            if "capabilities" not in col_names:
                await self._db.execute(
                    "ALTER TABLE plugins ADD COLUMN capabilities TEXT DEFAULT '[\"text\"]'"
                )

    async def _migrate_v2(self):
        """多租户迁移：增加 tenant_id 列 + tenants 表 + web_sessions 表"""

        # --- plugins 表 ---
        cols = await self._db.execute("PRAGMA table_info(plugins)")
        col_names = [row[1] for row in await cols.fetchall()]
        if "tenant_id" not in col_names:
            await self._db.execute(
                "ALTER TABLE plugins ADD COLUMN tenant_id TEXT DEFAULT 'default'"
            )

        # --- sessions 表 ---
        cols = await self._db.execute("PRAGMA table_info(sessions)")
        col_names = [row[1] for row in await cols.fetchall()]
        if "tenant_id" not in col_names:
            await self._db.execute(
                "ALTER TABLE sessions ADD COLUMN tenant_id TEXT DEFAULT 'default'"
            )
        # 重建唯一索引为 (tenant_id, upstream_user_id)
        cur = await self._db.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND sql LIKE '%UNIQUE%upstream_user_id%'"
        )
        old_idx = await cur.fetchall()
        for idx in old_idx:
            await self._db.execute(f"DROP INDEX IF EXISTS {idx[0]}")
        await self._db.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_tenant_user ON sessions(tenant_id, upstream_user_id)"
        )

        # --- messages 表 ---
        cols = await self._db.execute("PRAGMA table_info(messages)")
        col_names = [row[1] for row in await cols.fetchall()]
        if "tenant_id" not in col_names:
            await self._db.execute(
                "ALTER TABLE messages ADD COLUMN tenant_id TEXT DEFAULT 'default'"
            )

        # --- tenants 表（CREATE IF NOT EXISTS 已在 schema 中处理）---

        # --- web_sessions 表（CREATE IF NOT EXISTS 已在 schema 中处理）---
        # 清理过期的动态码
        now = time.time()
        await self._db.execute(
            "DELETE FROM web_sessions WHERE code_expires_at IS NOT NULL AND code_expires_at < ?",
            (now - 86400,),
        )

    async def _migrate_v3(self):
        """给 plugins 表增加 auto_launch 字段"""
        cols = await self._db.execute("PRAGMA table_info(plugins)")
        col_names = [row[1] for row in await cols.fetchall()]
        if "auto_launch_command" not in col_names:
            await self._db.execute(
                "ALTER TABLE plugins ADD COLUMN auto_launch_command TEXT DEFAULT ''"
            )
            await self._db.execute(
                "ALTER TABLE plugins ADD COLUMN auto_launch_workdir TEXT DEFAULT '.'"
            )
            await self._db.execute(
                "ALTER TABLE plugins ADD COLUMN auto_launch_restart TEXT DEFAULT 'on-failure'"
            )

    async def _migrate_v4(self):
        """给 messages 表增加 upstream_plugin_id 字段"""
        cols = await self._db.execute("PRAGMA table_info(messages)")
        col_names = [row[1] for row in await cols.fetchall()]
        if "upstream_plugin_id" not in col_names:
            await self._db.execute(
                "ALTER TABLE messages ADD COLUMN upstream_plugin_id TEXT DEFAULT ''"
            )

    async def close(self):
        if self._db:
            await self._db.close()
            self._db = None

    # ====== 租户管理 ======

    async def upsert_tenant(
        self, tenant_id: str, name: str, enabled: bool = True,
        role: str = "user", config: dict | None = None,
    ):
        config_json = json.dumps(config or {})
        await self._db.execute(
            """INSERT INTO tenants (id, name, enabled, role, config)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                 name=excluded.name, enabled=excluded.enabled,
                 role=excluded.role, config=excluded.config""",
            (tenant_id, name, int(enabled), role, config_json),
        )
        await self._db.commit()

    async def get_tenant(self, tenant_id: str) -> Optional[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM tenants WHERE id = ?", (tenant_id,)
        )
        row = await cursor.fetchone()
        if row:
            d = dict(row)
            d["config"] = json.loads(d.get("config") or "{}")
            return d
        return None

    async def update_tenant_config(self, tenant_id: str, config: dict):
        config_json = json.dumps(config)
        await self._db.execute(
            "UPDATE tenants SET config = ? WHERE id = ?",
            (config_json, tenant_id),
        )
        await self._db.commit()

    async def get_all_tenants(self) -> list[dict]:
        cursor = await self._db.execute("SELECT * FROM tenants ORDER BY name")
        rows = await cursor.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            d["config"] = json.loads(d.get("config") or "{}")
            result.append(d)
        return result

    async def delete_tenant(self, tenant_id: str):
        await self._db.execute("DELETE FROM tenants WHERE id = ?", (tenant_id,))
        await self._db.commit()

    async def get_tenant_plugins(
        self, tenant_id: str, mode: Optional[str] = None
    ) -> list[dict]:
        if mode:
            cursor = await self._db.execute(
                "SELECT * FROM plugins WHERE tenant_id = ? AND mode = ? ORDER BY name",
                (tenant_id, mode),
            )
        else:
            cursor = await self._db.execute(
                "SELECT * FROM plugins WHERE tenant_id = ? ORDER BY name",
                (tenant_id,),
            )
        rows = await cursor.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            d["capabilities"] = json.loads(d.get("capabilities") or '["text"]')
            result.append(d)
        return result

    # ====== 插件管理 ======

    async def upsert_plugin(
        self, plugin_id: str, mode: str, plugin_type: str, name: str,
        alias: str = "", enabled: bool = True, app_secret: str = "",
        app_version: int = 1, capabilities: list[str] | None = None,
        tenant_id: str = "default",
        auto_launch_command: str = "",
        auto_launch_workdir: str = ".",
        auto_launch_restart: str = "on-failure",
    ):
        caps_json = json.dumps(capabilities or ["text"])
        await self._db.execute(
            """INSERT INTO plugins (id, mode, type, name, alias, enabled, app_secret, app_version, capabilities, tenant_id, auto_launch_command, auto_launch_workdir, auto_launch_restart)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                 mode=excluded.mode, type=excluded.type, name=excluded.name,
                 alias=excluded.alias, enabled=excluded.enabled,
                 app_secret=excluded.app_secret, app_version=excluded.app_version,
                 capabilities=excluded.capabilities, tenant_id=excluded.tenant_id,
                 auto_launch_command=excluded.auto_launch_command,
                 auto_launch_workdir=excluded.auto_launch_workdir,
                 auto_launch_restart=excluded.auto_launch_restart""",
            (plugin_id, mode, plugin_type, name, alias, int(enabled), app_secret, app_version, caps_json, tenant_id,
             auto_launch_command, auto_launch_workdir, auto_launch_restart),
        )
        await self._db.commit()

    async def update_plugin_status(
        self, plugin_id: str, status: int,
        ws_session_id: str = "", last_heartbeat_at: Optional[float] = None,
        connected_at: Optional[float] = None,
    ):
        sets = ["status = ?"]
        params: list[Any] = [status]
        if ws_session_id:
            sets.append("ws_session_id = ?")
            params.append(ws_session_id)
        if last_heartbeat_at is not None:
            sets.append("last_heartbeat_at = ?")
            params.append(last_heartbeat_at)
        if connected_at is not None:
            sets.append("connected_at = ?")
            params.append(connected_at)
        params.append(plugin_id)
        await self._db.execute(
            f"UPDATE plugins SET {', '.join(sets)} WHERE id = ?", params
        )
        await self._db.commit()

    async def delete_plugin(self, plugin_id: str):
        await self._db.execute("DELETE FROM plugins WHERE id = ?", (plugin_id,))
        await self._db.commit()

    async def get_plugin(self, plugin_id: str) -> Optional[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins WHERE id = ?", (plugin_id,)
        )
        row = await cursor.fetchone()
        if row:
            d = dict(row)
            d["capabilities"] = json.loads(d.get("capabilities") or '["text"]')
            return d
        return None

    async def get_all_plugins(self) -> list[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins ORDER BY name"
        )
        rows = await cursor.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            d["capabilities"] = json.loads(d.get("capabilities") or '["text"]')
            result.append(d)
        return result

    async def get_plugin_by_alias(self, alias: str) -> Optional[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins WHERE alias = ?", (alias,)
        )
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def get_plugin_by_secret(self, app_secret: str) -> Optional[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins WHERE app_secret = ? AND mode = 'downstream'",
            (app_secret,),
        )
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def get_last_inbound_user(self) -> Optional[str]:
        cursor = await self._db.execute(
            "SELECT upstream_user_id FROM messages "
            "WHERE direction = 'inbound' ORDER BY id DESC LIMIT 1"
        )
        row = await cursor.fetchone()
        return row["upstream_user_id"] if row else None

    async def get_downstreams(self) -> list[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins WHERE mode = 'downstream' ORDER BY name"
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def get_upstreams(self) -> list[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM plugins WHERE mode = 'upstream' ORDER BY name"
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    # ====== 会话管理（按租户隔离）======

    async def get_session(self, user_id: str, tenant_id: str = "default") -> Optional[dict]:
        cursor = await self._db.execute(
            "SELECT * FROM sessions WHERE upstream_user_id = ? AND tenant_id = ?",
            (user_id, tenant_id),
        )
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def upsert_session(
        self, user_id: str, plugin_id: str,
        plugin_session_id: str = "", tenant_id: str = "default",
    ):
        await self._db.execute(
            """INSERT INTO sessions (upstream_user_id, plugin_id, plugin_session_id, tenant_id)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(tenant_id, upstream_user_id) DO UPDATE SET
                 plugin_id=excluded.plugin_id,
                 plugin_session_id=excluded.plugin_session_id,
                 updated_at=CURRENT_TIMESTAMP""",
            (user_id, plugin_id, plugin_session_id, tenant_id),
        )
        await self._db.commit()

    # ====== 消息日志（按租户隔离）======

    async def log_message(
        self, user_id: str, plugin_id: str,
        direction: str, content_type: str, content: str = "",
        tenant_id: str = "default",
        upstream_plugin_id: str = "",
    ):
        await self._db.execute(
            """INSERT INTO messages (upstream_user_id, plugin_id, upstream_plugin_id, direction, content_type, content, tenant_id)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (user_id, plugin_id, upstream_plugin_id, direction, content_type, content, tenant_id),
        )
        await self._db.commit()

    async def get_message_count(self, tenant_id: Optional[str] = None, keyword: Optional[str] = None) -> int:
        where, params = [], []
        if tenant_id:
            where.append("tenant_id = ?")
            params.append(tenant_id)
        if keyword:
            where.append("content LIKE ?")
            params.append(f"%{keyword}%")
        sql = "SELECT COUNT(*) as cnt FROM messages"
        if where:
            sql += " WHERE " + " AND ".join(where)
        cursor = await self._db.execute(sql, params)
        row = await cursor.fetchone()
        return row["cnt"] if row else 0

    async def get_messages(
        self, tenant_id: Optional[str] = None, plugin_id: Optional[str] = None,
        direction: Optional[str] = None, keyword: Optional[str] = None,
        limit: int = 50, offset: int = 0,
    ) -> list[dict]:
        """查询消息历史，支持租户/插件/方向/关键字筛选，分页"""
        where, params = [], []
        if tenant_id:
            where.append("tenant_id = ?")
            params.append(tenant_id)
        if plugin_id:
            where.append("plugin_id = ?")
            params.append(plugin_id)
        if direction:
            where.append("direction = ?")
            params.append(direction)
        if keyword:
            where.append("content LIKE ?")
            params.append(f"%{keyword}%")
        sql = """SELECT m.*, t.name as tenant_name
                 FROM messages m
                 LEFT JOIN tenants t ON m.tenant_id = t.id"""
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY m.id DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        cursor = await self._db.execute(sql, params)
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    # ====== Web 认证（动态码 + 会话）======

    async def create_web_code(self, tenant_id: str, user_id: str) -> str:
        """生成 6 位动态码，15 分钟有效，一次性使用。租户不存在时自动创建。"""
        tenant = await self.get_tenant(tenant_id)
        if not tenant:
            tenant_id = _gen_tenant_id()
            await self.upsert_tenant(tenant_id, f"tenant-{tenant_id}")
            role = "user"
        else:
            role = tenant["role"]

        code = "".join(random.choices(string.digits, k=6))
        expires_at = time.time() + 900  # 15 分钟

        # 清理该用户旧的未使用码
        await self._db.execute(
            "DELETE FROM web_sessions WHERE upstream_user_id = ? AND tenant_id = ? AND used = 0",
            (user_id, tenant_id),
        )
        await self._db.execute(
            """INSERT INTO web_sessions (code, tenant_id, upstream_user_id, role, code_expires_at)
               VALUES (?, ?, ?, ?, ?)""",
            (code, tenant_id, user_id, role, expires_at),
        )
        await self._db.commit()
        return code

    async def validate_web_code(self, code: str) -> Optional[tuple[str, str, str]]:
        """验证动态码，返回 (tenant_id, user_id, role) 或 None"""
        now = time.time()
        cursor = await self._db.execute(
            "SELECT tenant_id, upstream_user_id, role FROM web_sessions WHERE code = ? AND used = 0 AND code_expires_at > ?",
            (code, now),
        )
        row = await cursor.fetchone()
        if not row:
            return None
        await self._db.execute(
            "UPDATE web_sessions SET used = 1 WHERE code = ?", (code,)
        )
        await self._db.commit()
        return (row["tenant_id"], row["upstream_user_id"], row["role"])

    async def create_web_session(
        self, token: str, tenant_id: str, user_id: str, role: str
    ):
        """登录成功后创建 web 会话"""
        await self._db.execute(
            """INSERT INTO web_sessions (token, tenant_id, upstream_user_id, role)
               VALUES (?, ?, ?, ?)""",
            (token, tenant_id, user_id, role),
        )
        await self._db.commit()

    async def get_web_session(self, token: str) -> Optional[dict]:
        """通过 token 获取 web 会话"""
        cursor = await self._db.execute(
            "SELECT tenant_id, upstream_user_id, role FROM web_sessions WHERE token = ? AND used = 0",
            (token,),
        )
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def logout_web_session(self, token: str):
        """登出：标记会话为已使用"""
        await self._db.execute(
            "UPDATE web_sessions SET used = 1 WHERE token = ?", (token,)
        )
        await self._db.commit()

    async def migrate_default_tenant(self) -> str:
        """将所有 tenant_id='default' 的数据迁移到新的随机 ID 租户，返回新租户 ID"""
        cursor = await self._db.execute(
            "SELECT id FROM tenants WHERE id = 'default'"
        )
        if await cursor.fetchone():
            new_id = _gen_tenant_id()
            await self._db.execute("UPDATE tenants SET id = ? WHERE id = 'default'", (new_id,))
            await self._db.execute("UPDATE plugins SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.execute("UPDATE sessions SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.execute("UPDATE messages SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.commit()
            return new_id

        cursor = await self._db.execute(
            "SELECT COUNT(*) as cnt FROM plugins WHERE tenant_id = 'default'"
        )
        row = await cursor.fetchone()
        if row and row["cnt"] > 0:
            new_id = _gen_tenant_id()
            await self.upsert_tenant(new_id, f"tenant-{new_id}", role="admin")
            await self._db.execute("UPDATE plugins SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.execute("UPDATE sessions SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.execute("UPDATE messages SET tenant_id = ? WHERE tenant_id = 'default'", (new_id,))
            await self._db.commit()
            return new_id
        return ""

    async def cleanup_expired_web_codes(self):
        """清理过期的动态码和会话"""
        now = time.time()
        await self._db.execute(
            "DELETE FROM web_sessions WHERE code_expires_at IS NOT NULL AND code_expires_at < ? AND used = 0",
            (now - 86400,),
        )
        await self._db.commit()

    # ====== 数据迁移（v1 → v2）======

    async def migrate_plugin_tenant_ids(self, plugin_tenant_map: dict[str, str]):
        """根据 plugin_id → tenant_id 映射，批量更新 plugins/sessions/messages 的 tenant_id

        Args:
            plugin_tenant_map: {plugin_id: tenant_id} 映射关系
        """
        if not plugin_tenant_map:
            return

        for plugin_id, tenant_id in plugin_tenant_map.items():
            await self._db.execute(
                "UPDATE plugins SET tenant_id = ? WHERE id = ?",
                (tenant_id, plugin_id),
            )
            await self._db.execute(
                "UPDATE sessions SET tenant_id = ? WHERE plugin_id = ? AND tenant_id = 'default'",
                (tenant_id, plugin_id),
            )
            await self._db.execute(
                "UPDATE messages SET tenant_id = ? WHERE plugin_id = ? AND tenant_id = 'default'",
                (tenant_id, plugin_id),
            )
        await self._db.commit()
