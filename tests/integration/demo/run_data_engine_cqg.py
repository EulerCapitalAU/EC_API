#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Wed Nov 18 18:58:18 2026

@author: dexter
"""
import asyncio
import logging
from tests.integration.fixtures.data_engine_cqg import DataEngineCQG

async def main():
    logging.basicConfig(level=logging.DEBUG)

    engine = DataEngineCQG(
        usr_cfg="tests/integration/demo/configs/demo_data_engine_cqg_cfg.toml",
        channel_cfg_addr="tests/integration/demo/configs/demo_redis_channel_docker.toml",
    )
    await engine.run()
    
if __name__ == "__main__":
    asyncio.run(main())