from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Optional

import yaml
from pydantic import BaseModel, Field


class LogConfig(BaseModel):
    file: str = "bridge.log"
    level: str = "INFO"
    max_size_mb: int = 10
    backup_count: int = 5


class BridgeConfig(BaseModel):
    name: str = "ilink-bridge"
    log_level: str = "INFO"
    debug: bool = False
    storage_dir: str = "~/.ilink-bridge"
    log: LogConfig = Field(default_factory=LogConfig)


class FileCacheConfig(BaseModel):
    enabled: bool = True
    cache_dir: str = "cache/files"
    max_days: int = 14
    cleanup_interval: int = 3600
    max_file_size: int = 52428800
    download_base_url: str = ""


class AutoLaunchEntry(BaseModel):
    command: str = ""
    workdir: str = "."
    restart: str = "on-failure"


class PluginEntry(BaseModel):
    mode: str = "downstream"
    type: str = ""
    name: str = ""
    enabled: bool = True
    app_secret: str = ""
    app_version: int = 1
    alias: str = ""
    tenant_id: str = "default"
    auto_launch: Optional[AutoLaunchEntry] = None
    capabilities: list[str] = Field(default_factory=lambda: ["text"])


class TenantConfig(BaseModel):
    name: str = ""
    enabled: bool = True
    role: str = "user"
    default_downstream: str = ""
    default_upstream: str = ""
    allowed_cross_tenant: list[str] = Field(default_factory=list)


class RoutingConfig(BaseModel):
    default_downstream: str = "opencode_main"


class HeartbeatConfig(BaseModel):
    interval_seconds: int = 60
    timeout_seconds: int = 300


class WSServerConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8765


class AppConfig(BaseModel):
    bridge: BridgeConfig = Field(default_factory=BridgeConfig)
    plugins: dict[str, PluginEntry] = Field(default_factory=dict)
    tenants: dict[str, TenantConfig] = Field(default_factory=dict)
    routing: RoutingConfig = Field(default_factory=RoutingConfig)
    heartbeat: HeartbeatConfig = Field(default_factory=HeartbeatConfig)
    ws_server: WSServerConfig = Field(default_factory=WSServerConfig)
    file_cache: FileCacheConfig = Field(default_factory=FileCacheConfig)


def expand_path(p: str) -> str:
    return os.path.expandvars(os.path.expanduser(p))


DEFAULT_CONFIG = {
    "bridge.name": "ilink-bridge",
    "bridge.log_level": "INFO",
    "bridge.debug": "false",
    "bridge.storage_dir": "~/.ilink-bridge",
    "bridge.log.file": "bridge.log",
    "bridge.log.level": "INFO",
    "bridge.log.max_size_mb": "10",
    "bridge.log.backup_count": "5",
    "ws_server.host": "0.0.0.0",
    "ws_server.port": "8765",
    "heartbeat.interval_seconds": "60",
    "heartbeat.timeout_seconds": "300",
    "file_cache.enabled": "true",
    "file_cache.cache_dir": "cache/files",
    "file_cache.max_days": "14",
    "file_cache.cleanup_interval": "3600",
    "file_cache.max_file_size": "52428800",
    "file_cache.download_base_url": "",
    "routing.default_downstream": "",
}


async def load_config_from_db(db) -> AppConfig:
    """从数据库加载配置，空数据库用默认值"""
    raw = await db.get_all_config()
    if not raw:
        await db.set_config_batch(DEFAULT_CONFIG)
        raw = DEFAULT_CONFIG.copy()

    bridge = {
        "name": raw.get("bridge.name", "ilink-bridge"),
        "log_level": raw.get("bridge.log_level", "INFO"),
        "debug": raw.get("bridge.debug", "false").lower() == "true",
        "storage_dir": raw.get("bridge.storage_dir", "~/.ilink-bridge"),
        "log": {
            "file": raw.get("bridge.log.file", "bridge.log"),
            "level": raw.get("bridge.log.level", "INFO"),
            "max_size_mb": int(raw.get("bridge.log.max_size_mb", "10")),
            "backup_count": int(raw.get("bridge.log.backup_count", "5")),
        },
    }
    ws_server = {
        "host": raw.get("ws_server.host", "0.0.0.0"),
        "port": int(raw.get("ws_server.port", "8765")),
    }
    heartbeat = {
        "interval_seconds": int(raw.get("heartbeat.interval_seconds", "60")),
        "timeout_seconds": int(raw.get("heartbeat.timeout_seconds", "300")),
    }
    file_cache = {
        "enabled": raw.get("file_cache.enabled", "true").lower() == "true",
        "cache_dir": raw.get("file_cache.cache_dir", "cache/files"),
        "max_days": int(raw.get("file_cache.max_days", "14")),
        "cleanup_interval": int(raw.get("file_cache.cleanup_interval", "3600")),
        "max_file_size": int(raw.get("file_cache.max_file_size", "52428800")),
        "download_base_url": raw.get("file_cache.download_base_url", ""),
    }
    routing = {
        "default_downstream": raw.get("routing.default_downstream", ""),
    }

    config_dict = {
        "bridge": bridge,
        "ws_server": ws_server,
        "heartbeat": heartbeat,
        "file_cache": file_cache,
        "routing": routing,
    }
    config = AppConfig(**config_dict)
    config.bridge.storage_dir = expand_path(config.bridge.storage_dir)
    return config


def load_config(path: str = "config.yaml") -> AppConfig:
    config_path = Path(expand_path(path))
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as f:
        raw: dict[str, Any] = yaml.safe_load(f) or {}

    config = AppConfig(**raw)
    config.bridge.storage_dir = expand_path(config.bridge.storage_dir)
    return config
