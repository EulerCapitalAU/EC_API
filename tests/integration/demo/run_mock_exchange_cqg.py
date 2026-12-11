import asyncio
import signal
from tests.servers.cqg.mock_exchange_server import FakeExchangeServerCQG

async def main():
    exchange = FakeExchangeServerCQG(...)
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