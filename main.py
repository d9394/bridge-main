from __future__ import annotations

import asyncio
import os
import signal
import sys

from core.database import Database
from core.platform import BridgePlatform
from utils.config_parser import load_config, load_config_from_db, expand_path


async def bootstrap(db_path: str) -> tuple:
    """首次启动：初始化数据库 + 加载配置"""
    db = Database(db_path)
    await db.init()
    config = await load_config_from_db(db)
    return db, config


def main():
    db_path = os.environ.get("BRIDGE_DB", ".ilink-bridge/bridge.db")
    db_path = expand_path(db_path)

    db, config = asyncio.get_event_loop().run_until_complete(bootstrap(db_path))
    platform = BridgePlatform(config, db=db)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def shutdown_handler():
        print("\nShutting down...")
        loop.create_task(platform.stop())
        loop.call_later(1, loop.stop)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown_handler)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(platform.start())
        loop.run_forever()
    except KeyboardInterrupt:
        loop.run_until_complete(platform.stop())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
