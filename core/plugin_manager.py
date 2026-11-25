from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import subprocess
from typing import Any, Optional


class PluginInstanceManager:
    """管理 upstream 插件的实例目录、配置文件、进程生命周期"""

    def __init__(self, instances_dir: str = "/app/plugin_instances",
                 logger: Optional[logging.Logger] = None,
                 db=None):
        self.instances_dir = instances_dir
        self.logger = logger or logging.getLogger("plugin_manager")
        self._processes: dict[str, subprocess.Popen] = {}
        self._db = db
        os.makedirs(instances_dir, exist_ok=True)

    # ====== 目录和配置管理 ======

    def instance_dir(self, plugin_id: str) -> str:
        return os.path.join(self.instances_dir, plugin_id)

    def instance_config_path(self, plugin_id: str) -> str:
        return os.path.join(self.instance_dir(plugin_id), "config.yaml")

    def instance_run_script(self, plugin_id: str) -> str:
        return os.path.join(self.instance_dir(plugin_id), "run.sh")

    def _generate_ilink_config(self, plugin_id: str, app_secret: str, extra: dict) -> dict:
        return {
            "bridge_url": "ws://127.0.0.1:8765",
            "app_id": plugin_id,
            "app_secret": app_secret,
            "app_version": "1",
            "mode": "upstream",
            "enabled": True,
            "storage_dir": ".ilink-bridge",
            "ILINK_BOT_TYPE": extra.get("bot_type", "3"),
            "ILINK_BASE_URL": extra.get("base_url", "https://ilinkai.weixin.qq.com"),
            "wechat_reminder": extra.get("wechat_reminder", {
                "reminder_hours": [22, 23],
                "check_interval": 60,
            }),
            "log": {
                "file": "ilink.log",
                "level": "INFO",
                "max_size_mb": 10,
                "backup_count": 5,
            },
        }

    def _generate_synology_config(self, plugin_id: str, app_secret: str, extra: dict) -> dict:
        return {
            "bridge_url": "ws://127.0.0.1:8765",
            "app_id": plugin_id,
            "app_secret": app_secret,
            "app_version": "1",
            "mode": "upstream",
            "enabled": True,
            "storage_dir": ".ilink-bridge",
            "synology": {
                "api_endpoint": extra.get("api_endpoint", ""),
                "webhook_secret": extra.get("webhook_secret", ""),
                "webhook_port": extra.get("webhook_port", 8086),
                "webhook_host": "0.0.0.0",
                "webhook_path": "/webhook",
            },
            "log": {
                "file": "synology.log",
                "level": "INFO",
                "max_size_mb": 10,
                "backup_count": 5,
            },
        }

    def _write_config(self, plugin_id: str, config: dict):
        """写入 config.yaml"""
        import yaml
        d = self.instance_dir(plugin_id)
        os.makedirs(d, exist_ok=True)
        fp = self.instance_config_path(plugin_id)
        with open(fp, "w", encoding="utf-8") as f:
            yaml.dump(config, f, default_flow_style=False, allow_unicode=True)
        self.logger.info(f"Config written: {fp}")

    def _write_run_script(self, plugin_id: str, plugin_type: str):
        """写入 run.sh 启动脚本"""
        d = self.instance_dir(plugin_id)
        fp = self.instance_run_script(plugin_id)

        if plugin_type == "ilink":
            env_var = "ILINK_CONFIG"
            connector = "/app/plugins/ilink_plugin/connector.py"
        elif plugin_type == "synology":
            env_var = "SYNOLOGY_CONFIG"
            connector = "/app/plugins/synology_plugin/connector.py"
        else:
            return

        config_path = self.instance_config_path(plugin_id)
        script = f"""#!/bin/bash
export {env_var}="{config_path}"
exec python {connector}
"""
        with open(fp, "w", encoding="utf-8") as f:
            f.write(script)
        os.chmod(fp, 0o755)
        self.logger.info(f"Run script written: {fp}")

    def _write_env_file(self, plugin_id: str, plugin_type: str):
        """写入 .env 文件（备用，供调试用）"""
        d = self.instance_dir(plugin_id)
        if plugin_type == "ilink":
            env_var = "ILINK_CONFIG"
        elif plugin_type == "synology":
            env_var = "SYNOLOGY_CONFIG"
        else:
            return
        config_path = self.instance_config_path(plugin_id)
        with open(os.path.join(d, ".env"), "w") as f:
            f.write(f'{env_var}="{config_path}"\n')

    # ====== 创建实例 ======

    async def create_instance(
        self, plugin_id: str, plugin_type: str,
        app_secret: str, extra: dict,
    ) -> dict:
        """创建插件实例：目录 + config.yaml + run.sh"""
        if plugin_type == "ilink":
            config = self._generate_ilink_config(plugin_id, app_secret, extra)
        elif plugin_type == "synology":
            config = self._generate_synology_config(plugin_id, app_secret, extra)
        else:
            raise ValueError(f"Unknown plugin type: {plugin_type}")

        self._write_config(plugin_id, config)
        self._write_run_script(plugin_id, plugin_type)
        self._write_env_file(plugin_id, plugin_type)

        # 返回 auto_launch 配置
        run_script = self.instance_run_script(plugin_id)
        return {
            "auto_launch_command": f"bash {run_script}",
            "auto_launch_workdir": self.instance_dir(plugin_id),
            "auto_launch_restart": "on-failure",
        }

    # ====== 删除实例 ======

    async def delete_instance(self, plugin_id: str):
        """删除实例目录"""
        await self.stop_instance(plugin_id)
        import shutil
        d = self.instance_dir(plugin_id)
        if os.path.exists(d):
            shutil.rmtree(d, ignore_errors=True)
            self.logger.info(f"Instance dir removed: {d}")

    # ====== 进程管理 ======

    async def start_instance(self, plugin_id: str, plugin_type: str) -> bool:
        """启动单个插件进程"""
        if plugin_id in self._processes:
            proc = self._processes[plugin_id]
            if proc.poll() is None:
                self.logger.info(f"Plugin {plugin_id} already running (pid={proc.pid})")
                return True

        run_script = self.instance_run_script(plugin_id)
        if not os.path.exists(run_script):
            self.logger.error(f"Run script not found: {run_script}")
            return False

        try:
            proc = subprocess.Popen(
                ["bash", run_script],
                cwd=self.instance_dir(plugin_id),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self._processes[plugin_id] = proc
            self.logger.info(f"Plugin {plugin_id} started (pid={proc.pid})")
            return True
        except Exception as e:
            self.logger.error(f"Failed to start {plugin_id}: {e}")
            return False

    async def stop_instance(self, plugin_id: str) -> bool:
        """停止单个插件进程"""
        proc = self._processes.get(plugin_id)
        if not proc or proc.poll() is not None:
            self._processes.pop(plugin_id, None)
            return True

        try:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
            self.logger.info(f"Plugin {plugin_id} stopped")
            self._processes.pop(plugin_id, None)
            return True
        except Exception as e:
            self.logger.error(f"Failed to stop {plugin_id}: {e}")
            return False

    async def restart_instance(self, plugin_id: str, plugin_type: str) -> bool:
        """重启插件进程"""
        await self.stop_instance(plugin_id)
        return await self.start_instance(plugin_id, plugin_type)

    def get_instance_status(self, plugin_id: str) -> dict:
        """获取实例状态"""
        proc = self._processes.get(plugin_id)
        running = proc is not None and proc.poll() is None
        pid = proc.pid if running else None

        # 读取 ilink 登录状态
        auth_status = None
        qr_url = None
        bound = False
        auth_dir = os.path.join(self.instance_dir(plugin_id), ".ilink-bridge", "auth")
        token_file = os.path.join(auth_dir, "token.json")
        if os.path.exists(token_file):
            bound = True
        # 兼容老机制：实例目录不存在时，检查 auto_launch_workdir 下的 token
        if not bound and not os.path.exists(self.instance_dir(plugin_id)):
            try:
                import sqlite3 as _sqlite3
                db_path = "/app/.ilink-bridge/bridge.db"
                conn = _sqlite3.connect(db_path)
                conn.row_factory = _sqlite3.Row
                row = conn.execute(
                    "SELECT auto_launch_workdir FROM plugins WHERE id=?", (plugin_id,)
                ).fetchone()
                conn.close()
                if row and row["auto_launch_workdir"]:
                    legacy_token = os.path.join(row["auto_launch_workdir"], ".ilink-bridge", "auth", "token.json")
                    if os.path.exists(legacy_token):
                        bound = True
            except Exception:
                pass
        auth_status_file = os.path.join(auth_dir, "auth_status.json")
        if os.path.exists(auth_status_file):
            try:
                with open(auth_status_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                auth_status = data.get("status")
                qr_url = data.get("qr_url")
            except Exception:
                pass

        # 读取 QR URL 文件（备用）
        qr_url_file = os.path.join(auth_dir, "qr_url.txt")
        if not qr_url and os.path.exists(qr_url_file):
            try:
                with open(qr_url_file, "r", encoding="utf-8") as f:
                    qr_url = f.read().strip()
                if qr_url:
                    auth_status = auth_status or "waiting"
            except Exception:
                pass

        return {
            "running": running,
            "pid": pid,
            "auth_status": auth_status,
            "qr_url": qr_url,
            "bound": bound,
        }

    def get_qr_url(self, plugin_id: str) -> Optional[str]:
        """获取 ilink QR URL"""
        auth_dir = os.path.join(self.instance_dir(plugin_id), ".ilink-bridge", "auth")
        qr_url_file = os.path.join(auth_dir, "qr_url.txt")
        if os.path.exists(qr_url_file):
            try:
                with open(qr_url_file, "r", encoding="utf-8") as f:
                    return f.read().strip() or None
            except Exception:
                pass
        return None

    def allocate_synology_port(self, existing_plugins: dict[str, Any]) -> int:
        """为 synology 分配可用 webhook_port"""
        used_ports = set()
        for pid, p in existing_plugins.items():
            if p.get("type") == "synology" and p.get("auto_launch_workdir"):
                config_path = os.path.join(p["auto_launch_workdir"], "config.yaml")
                if os.path.exists(config_path):
                    try:
                        import yaml
                        with open(config_path, "r", encoding="utf-8") as f:
                            cfg = yaml.safe_load(f) or {}
                        port = cfg.get("synology", {}).get("webhook_port")
                        if port:
                            used_ports.add(int(port))
                    except Exception:
                        pass

        port = 8086
        while port in used_ports:
            port += 1
        return port

    def update_config(self, plugin_id: str, updates: dict) -> bool:
        """更新实例的 config.yaml"""
        config_path = self.instance_config_path(plugin_id)
        if not os.path.exists(config_path):
            return False
        try:
            import yaml
            with open(config_path, "r", encoding="utf-8") as f:
                config = yaml.safe_load(f) or {}
            config.update(updates)
            with open(config_path, "w", encoding="utf-8") as f:
                yaml.dump(config, f, default_flow_style=False, allow_unicode=True)
            return True
        except Exception as e:
            self.logger.error(f"Failed to update config for {plugin_id}: {e}")
            return False
