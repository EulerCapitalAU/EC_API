import asyncio
import signal
from tests.servers.cqg.mock_exchange_server import FakeExchangeServerCQG
from tests.servers.cqg.server_brain import FakeServerBrainCQG

async def main():
    brain = FakeServerBrainCQG()
    exchange = FakeExchangeServerCQG(
        data_host = "localhost", data_port= 3342,
        trade_host = "localhost", trade_port= 3343,
        brain = brain,
        brain_cfg = "tests/integration/demo/configs/demo_exchange_cqg_brain_cfg.toml"

        )
    await exchange.start()

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    run_task = asyncio.create_task(exchange.run())
    await stop_event.wait()      # blocks here until SIGTERM/SIGINT arrives
    await exchange.stop()        # closes both servers -> both serve_forever() calls return
    await run_task
    
    
if __name__ == "__main__":
    asyncio.run(main())