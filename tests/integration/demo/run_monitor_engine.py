#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Sat Nov 21 23:16:22 2026

@author: dexter
"""

import logging
import asyncio
from tests.integration.fixtures.monitor_engine import MonitorEngine



async def main():
    logging.basicConfig(level=logging.DEBUG)

    engine = MonitorEngine(
        channel_cfg_addr="tests/integration/demo/configs/demo_redis_channel_docker.toml",
    )
    await engine.run()
    
if __name__ == "__main__":
    asyncio.run(main())