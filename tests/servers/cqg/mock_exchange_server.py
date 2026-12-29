import asyncio
import functools
import logging
import time
from typing import Optional, Literal, AsyncIterator, Any

import websockets
from websockets.asyncio.server import ServerConnection, OPEN
from websockets.exceptions import ConnectionClosed, ConcurrencyError

from EC_API.ext.WebAPI.webapi_2_pb2 import ServerMsg, ClientMsg
from EC_API.exceptions import (
    ConfigInputError, 
    ConfigFormatError
    )
from tests.servers.ws_server_base import WSserver
from tests.servers.brains import ServerBrain 
from tests.servers.cqg.server_brain import (
    is_session_request,
    is_mkt_data_sub_sts_success,
    is_mkt_data_sub_sts_trade_tick_msg,
    is_mkt_data_sub_sts_unsub_msg,
    is_trade_sub_sts_success,
    is_trade_sub_unsub_msg,
    is_info_request,
    parse_client_order_request             
   )

    
logger = logging.getLogger(__name__)

class FakeExchangeServerCQG:
    """ 
    One connection, one pair of send+recv loop
    
    One symbol subscription, one drain task.
    
    Drain task read the queue in the stream router and put the data in the out_queue
    
    Data Streaming: 
    Trade Handling:
    """
    def __init__(
            self, 
            data_host: str, data_port: int,
            trade_host: str, trade_port: int,
            brain: ServerBrain, brain_cfg: str
        ):
        
        # -------- Brain parameters --------
        self.brain: ServerBrain = brain
        self._brain_cfg: str = brain_cfg
        
        # -------- Websocket server --------
        self.ws_data_server: WSserver = WSserver(data_host, data_port, self.data_handler)
        self.ws_trade_server: WSserver = WSserver(trade_host, trade_port, self.trade_handler)
        
        self._data_connections: dict[ServerConnection, int] = dict()
        self._trade_connections: dict[ServerConnection, int] = dict()
                
        self._pending_expiry_tasks: dict[str, asyncio.Task] = dict()
        # -------- Async Event --------
        self._wait_interval: float = 0.5 # seconds

        self.tg: asyncio.TaskGroup = asyncio.TaskGroup()
        
    # -------- Properties --------
    @property
    def data_connections(self) -> dict[ServerConnection, int]:
        return {c: c.protocol.state for c in self._data_connections if c.protocol.state is OPEN}
    
    @property
    def trade_connections(self) -> dict[ServerConnection, int]:
        return {c: c.protocol.state for c in self._trade_connections if c.protocol.state is OPEN}
    
    # -------- Control --------
    @property
    def wait_interval(self) -> float:
        return self._wait_interval
    
    @wait_interval.setter
    def wait_interval(self, value: float) -> None:
        # One can update wait_interval in the recv_loop to simulate lags
        self._wait_interval = value
        self.brain.wait_interval = value # force sync the value in brain

    # -------- Websocket related functions --------
    async def data_handler(self, conn: ServerConnection) -> None:
        in_queue, out_queue = asyncio.Queue(), asyncio.Queue()
        _data_stream_registry: dict[str, asyncio.Task] = dict()
        
        recv_task = asyncio.create_task(
            self._server_recv_loop(conn, in_queue)
            )
        send_task = asyncio.create_task(
            self._server_send_loop(conn, out_queue)
            )
        brain_task = asyncio.create_task(
            self._data_server_brain_loop(
                in_queue, out_queue, _data_stream_registry, conn
                )
            )
        core_tasks = {recv_task, send_task, brain_task}
        try:
            done, pending = await asyncio.wait(core_tasks, return_when=asyncio.FIRST_COMPLETED)
            self._data_connections[conn] = conn.protocol.state # change this to state registration later

            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc,  websockets.exceptions.ConnectionClosed):
                    raise exc
                
        finally:
            for task in _data_stream_registry.values():
                task.cancel()
            del self._data_connections[conn]
            self.brain.account_session_state.pop(conn, None)
            
    async def trade_handler(self, conn:ServerConnection):        
        in_queue, out_queue = asyncio.Queue(), asyncio.Queue()
        _trade_update_registry: dict[str, asyncio.Task] = dict()

        recv_task = asyncio.create_task(
            self._server_recv_loop(conn, in_queue)
            )
        send_task = asyncio.create_task(
            self._server_send_loop(conn, out_queue)
            )
        brain_task = asyncio.create_task(
            self._trade_server_brain_loop(
                in_queue, out_queue, _trade_update_registry, conn
                )
            )
        core_tasks = {recv_task, send_task, brain_task}

        try:
            done, pending = await asyncio.wait(core_tasks, return_when=asyncio.FIRST_COMPLETED)
            self._trade_connections[conn] = conn.protocol.state # change this to state registration later

            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc,  websockets.exceptions.ConnectionClosed):
                    raise exc

        finally:
            for task in _trade_update_registry.values():
                task.cancel()
            del self._trade_connections[conn]
            self.brain.account_session_state.pop(conn, None)
            
    # -------- Server Transport --------
    async def _server_recv_loop(
        self, conn:ServerConnection, 
        in_queue: asyncio.Queue,
    ): 
        while True:
            try:
                raw = await conn.recv()
                
                if raw is None:
                    continue
                
                msg = ClientMsg()
                msg.ParseFromString(raw)
                
                await in_queue.put(msg)
            
            except (ConnectionClosed, ConcurrencyError):
                session_token = self.brain.session_conn_lookup.get(conn)
                
                if session_token is not None:
                    self.brain.session_token_registry[session_token]["conn"] = None
                    self.brain.session_token_registry[session_token]["disconnected_at"] = time.monotonic()
                    
                    self.brain.account_session_state.pop(conn, None)
                    self.brain.session_conn_lookup.pop(conn, None)
                    
                    inactivity_timeout = self.brain.session_token_registry[session_token]["inactivity_timeout"]
                    self._pending_expiry_tasks[session_token] = asyncio.create_task(
                        self.brain.expire_token(session_token, inactivity_timeout)
                        )
                break


    async def _server_send_loop(
            self, conn:ServerConnection,
            out_queue: asyncio.Queue, 
        ):
        while True:
            try:
                server_msg: ServerMsg = await out_queue.get()
                
                await conn.send(server_msg.SerializeToString())   
                            
            except (ConnectionClosed, TypeError):
                session_token = self.brain.session_conn_lookup.get(conn)
                
                if session_token is not None:
                    self.brain.session_token_registry[session_token]["conn"] = None
                    self.brain.session_token_registry[session_token]["disconnected_at"] = time.monotonic()
    
                    self.brain.account_session_state.pop(conn, None)
                    self.brain.session_conn_lookup.pop(conn, None)
                    
                    inactivity_timeout = self.brain.session_token_registry[session_token]["inactivity_timeout"]
                    self._pending_expiry_tasks[session_token] = asyncio.create_task(
                        self.brain.expire_token(session_token, inactivity_timeout)
                        )
                break

    # ----- Data Server Core Functions/Tasks ----        
    async def _data_server_brain_loop(
            self, 
            in_queue: asyncio.Queue, 
            out_queue: asyncio.Queue, 
            data_stream_registry: dict[str, asyncio.Task],
            conn: ServerConnection
        ) -> None:
        
        while True:
            client_msg = await in_queue.get() # prefer get()/put() because server is in charge of responding
                    
            # Silent Ignore all invalid message type

            logger.debug(f"Data Server Client Msg:{client_msg}")

            if len(client_msg.market_data_subscriptions) > 0:
                for mkt_data_sub in client_msg.market_data_subscriptions:
                    server_msg: ServerMsg = self.brain.market_data_subscription_handle(
                        mkt_data_sub, data_stream_registry, conn
                        )
                    logger.debug(f"mkt_sub_response:{server_msg}")
                    
                    if server_msg is not None:
                        await out_queue.put(server_msg)

                        # Check for market_subscription               
                        if len(server_msg.market_data_subscription_statuses) > 0:    
                             for mkt_data_sub_sts in server_msg.market_data_subscription_statuses:                                
                                 if is_mkt_data_sub_sts_success(mkt_data_sub_sts):
                                     symbol_name = self.brain.symbol_registry.get_symbol_name(
                                             mkt_data_sub_sts.contract_id
                                         )
                                     # send out a snpashot first
                                     
                                    # Spawn mkt data stream task 
                                    # case 1: TradeTick 
                                     if is_mkt_data_sub_sts_trade_tick_msg(mkt_data_sub_sts):
                                        stream_queue, stream_task = self.brain.spawn_mkt_data_stream(
                                            symbol_name, out_queue
                                            )
                                        logger.info(f"[Mock Exchange] Market Data Stream task for {symbol_name} Spawned.")
                                        
                                        if stream_queue is not None and stream_task is not None:
                                             data_stream_registry[symbol_name] = stream_task
                                             stream_task.add_done_callback(
                                                functools.partial(self.brain.on_stream_task_done, symbol_name)
                                                )
                                     # case 2: Unsub path 
                                     elif is_mkt_data_sub_sts_unsub_msg(mkt_data_sub_sts):
                                         task = data_stream_registry.pop(symbol_name, None)
                                         if task is not None:
                                             task.cancel() # This also unsubscribe from stream router            
                                                             
            # Session related response
            if is_session_request(client_msg): # session handling
                server_msg: ServerMsg = self.brain.session_request_handle(client_msg, conn, "data")
                 
                if server_msg is not None:
                    await out_queue.put(server_msg)
                    logger.debug(f"session response: {server_msg}")

                    
            if is_info_request(client_msg):
                server_msg: ServerMsg = self.brain.medtadata_request_handle(client_msg, conn)
                 
                if server_msg is not None:
                    await out_queue.put(server_msg)
                    logger.debug(f"Metadata response: {server_msg}")

            
    # ----- Trade Server Core Functions/Tasks ----        
    async def _trade_server_brain_loop(        
            self,
            in_queue: asyncio.Queue, 
            out_queue: asyncio.Queue, 
            trade_update_registry: dict[str, asyncio.Task],
            conn: ServerConnection
        ) -> None:
        while True:
            client_msg = await in_queue.get()
            
            # Silent Ignore all invalid message type
            
            if len(client_msg.trade_subscriptions)>0: # trade sub handling        
                for trade_sub in client_msg.trade_subscriptions:
                    # I split the response to each trade_subscroptions into 
                    # a separate server_msg
                    server_msg = self.brain.trade_subscription_handle(conn, trade_sub)
                    if server_msg is not None:
                        await out_queue.put(server_msg)

                    # Trade Subscription route
                    if not is_trade_sub_unsub_msg(trade_sub) and\
                        is_trade_sub_sts_success(server_msg.trade_subscription_statuses[0]):
                        if conn not in trade_update_registry:
                            trade_update_queue, trade_update_task = self.brain.spawn_trade_update_loop(conn, out_queue)
                    
                        if trade_update_queue is not None and trade_update_task is not None:
                            trade_update_registry[conn] = trade_update_task
                            
                    # trade unsub route
                    elif is_trade_sub_unsub_msg(trade_sub) and\
                        is_trade_sub_sts_success(server_msg.trade_subscription_statuses[0]):
                            task = trade_update_registry.pop(conn, None)
                            if task is not None:
                                task.cancel()
                    
            if len(client_msg.order_requests)>0: # order request handling
                order_records: dict[str, Any] = parse_client_order_request(client_msg)

                for order_record in order_records:
                    await self.brain.order_request_handle(conn, order_record)
                                                              
            # Session related response
            if is_session_request(client_msg): # session handling
                server_msg = self.brain.session_request_handle(client_msg, conn, "trade")
                
                if server_msg is not None:
                    await out_queue.put(server_msg)
                    
            if is_info_request(client_msg):# information_requests
                server_msg: ServerMsg = self.brain.medtadata_request_handle(client_msg, conn)
                 
                if server_msg is not None:
                   await out_queue.put(server_msg)
            
                    
    # --------- Lifecycle ---------
    async def start(self):
        try: 
            # inintialise Server Brain. Spawn Data Production loops there
            self.brain.load_toml(self._brain_cfg)
    
            # initialise WS server layer
            await self.ws_data_server.start()
            await self.ws_trade_server.start()
        except (ConfigInputError, ConfigFormatError) as e:
            logger.warning(str(e))
        except (ConfigFormatError, ConfigInputError) as e:
            logger.warning(str(e))
            
    async def stop(self):
        # tear down stream tasks       
        self.brain.cleanup_brain_tasks()
        
        await self.ws_data_server.stop()
        await self.ws_trade_server.stop()
        
    async def run(self):     
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self.ws_data_server.run())
            tg.create_task(self.ws_trade_server.run())        
            