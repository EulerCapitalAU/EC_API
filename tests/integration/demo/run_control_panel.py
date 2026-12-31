import logging
import tomllib
import uvicorn
from tests.integration.fixtures.control_panel import create_app

if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)

    with open("tests/integration/demo/configs/demo_trade_engine_cqg_cfg.toml", "rb") as f:
        trade_cfg = tomllib.load(f)
    trade_recorders = trade_cfg.get("trade_recorders", {})
    
    app = create_app(
        cfg_path="tests/integration/demo/configs/demo_redis_channel_docker.toml",
        trade_log_db_addr=trade_recorders.get("TRADE_LOG_DB_ADDR", ""),
        ord_sts_table_name=trade_recorders.get("ord_sts_table_name", "ord_sts"),
    )
    uvicorn.run(app, host="0.0.0.0", port=8080)