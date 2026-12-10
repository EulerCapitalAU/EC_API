import asyncio
from typing import Optional, Literal, AsyncIterator, Any
from collections import defaultdict
import websockets
from websockets.asyncio.server import ServerConnection, OPEN
from EC_API.ext.WebAPI.webapi_2_pb2 import ServerMsg, ClientMsg
from EC_API.channel.base import Channel
from EC_API.transport.routers import StreamRouter
from tests.servers.tape import SourceTape, GBMTape
from tests.servers.ws_server_base import WSserver
from tests.servers.brains import ServerBrain
from tests.servers.cqg.server_brain import FakeServerBrainCQG, TAPE_MAP

class MsgFormatterCQG:
    def __init__(self):...
    
RpcAction = tuple[Literal["rpc"], ServerMsg]
StreamAction = tuple[Literal["stream"], AsyncIterator[ServerMsg]]
BrainAction = RpcAction | StreamAction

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
            data_host: int, data_port: int,
            trade_host: int, trade_port: int,
            brain: ServerBrain,
            brain_cfg: str
        ):
        
        # -------- Brain parameters --------
        self.brain: ServerBrain = brain
        self._brain_cfg: str = brain_cfg
        
        #self.tapes: dict[int, SourceTape] = dict()
        #self.data_params: dict[str, Any] = data_params

        # -------- Websocket server --------
        self.ws_data_server: WSserver = WSserver(data_host, data_port, self.data_handler)
        self.ws_trade_server: WSserver = WSserver(trade_host, trade_port, self.trade_handler)
        
        self.data_connections: dict[ServerConnection, int] = dict()
        self.trade_connections: list[ServerConnection] = list()
        
        # -------- Server Engine containers --------
        #self.data_server_out_queue_pool: dict[int, asyncio.Queue[ClientMsg]] = defaultdict(asyncio.Queue)
        #self.trade_server_out_queue_pool: dict[int, asyncio.Queue[ClientMsg]] = defaultdict(asyncio.Queue)

        #self.data_server_in_queue_pool: dict[int, asyncio.Queue[ServerMsg]] = defaultdict(asyncio.Queue)
        #self.trade_server_in_queue_pool: dict[int, asyncio.Queue[ServerMsg]] = defaultdict(asyncio.Queue)

        # -------- Async tasks --------
        self._data_producers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task)
        self._trade_producers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task)
        
        self._data_consumers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task)
        self._trade_consumers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task)

        self.data_tg: asyncio.TaskGroup = asyncio.TaskGroup()
        self.trade_tg: asyncio.TaskGroup = asyncio.TaskGroup()
        
        # -------- Async Event --------
        self.interval: int = 10
        
    # -------- Properties --------
    @property
    def data_connections(self) -> set[ServerConnection]:
        return {c for c in self.data_connections if c.protocol.state is OPEN}
    
    @property
    def trade_connections(self) -> set[ServerConnection]:
        return {c for c in self.trade_connections if c.protocol.state is OPEN}

    # -------- Websocket related functions --------
    async def data_handler(self, conn: ServerConnection) -> None:
        in_queue, out_queue = asyncio.Queue(), asyncio.Queue()
        
        recv_task = asyncio.create_task(
            self._data_server_recv_loop(conn, in_queue)
            )
        send_task = asyncio.create_task(
            self._data_server_send_loop(conn, out_queue)
            )
        brain_task = asyncio.create_task(
            self._data_server_brain_loop(in_queue, out_queue)
            )
        core_tasks = {recv_task, send_task, brain_task}
        try:
            done, pending = await asyncio.wait(core_tasks, return_when=asyncio.FIRST_COMPLETED)
            # self.data_connections[conn] = None # change this to state registration later

            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc,  websockets.exceptions.ConnectionClosed):
                    raise exc
                        
        finally:
            del self.data_connections[conn]
            
    async def trade_handler(self, conn:ServerConnection):        
        in_queue, out_queue = asyncio.Queue(), asyncio.Queue()
        
        recv_task = asyncio.create_task(
            self._trade_server_recv_loop(conn, in_queue)
            )
        send_task = asyncio.create_task(
            self._trade_server_send_loop(conn, out_queue)
            )
        brain_task = asyncio.create_task(
            self._trade_server_brain_loop(in_queue, out_queue)
            )
        core_tasks = {recv_task, send_task, brain_task}

        try:
            done, pending = await asyncio.wait(core_tasks, return_when=asyncio.FIRST_COMPLETED)
            # self.data_connections[conn] = None # change this to state registration later

            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            
            for task in done:
                exc = task.exception()
                if exc is not None and not isinstance(exc,  websockets.exceptions.ConnectionClosed):
                    raise exc

        finally:
            del self.data_connections[conn]
    
    def spawn_data_transport(
        self, conn, data_tg, in_queue, out_queue, stop_evt
        ) -> tuple[asyncio.Task]:
        recv_loop = data_tg.create_task(
            self._data_server_recv_loop(conn, in_queue, stop_evt)
            )
        send_loop = data_tg.create_task(
            self._data_server_send_loop(conn, out_queue, stop_evt)
            )
        brain_loop = data_tg.create_task(
            self._data_server_brain_loop(in_queue, out_queue, stop_evt)
            )
        
        return recv_loop, send_loop, brain_loop
    
    def spawn_trade_transport(
        self, conn, trade_tg, in_queue, out_queue, stop_evt
        ) -> tuple[asyncio.Task]:
        recv_loop = trade_tg.create_task(
            self._trade_server_recv_loop(conn, in_queue, stop_evt)
            )
        send_loop = trade_tg.create_task(
            self._trade_server_send_loop(conn, out_queue, stop_evt)
            )
        brain_loop = trade_tg.create_task(
            self._trade_server_brain_loop(in_queue, out_queue, stop_evt)
            )
        return recv_loop, send_loop, brain_loop

    
    # -------- Brain related functions --------
    async def response_logic(self, msg: ClientMsg, **kwargs):
        return await self.brain.response_logic(msg, **kwargs)
       
    # -------- Data Server Core Function/Task --------   
    #async def data_handle(self): ...
    #         
    #async def _drain_data(self, contract_id, out_queue):
    #    # Put data from stream router to out_queue
    #    ...
        
    # -------- Trade Server Core Function/Task --------
    #async def _drain_trade(self, contract_id, out_queue):
    #    # Put trade from stream router to out_queue
    #    ...

    # -------- Control --------
    #
    # -------- Data Server Transport --------
    async def _data_server_recv_loop(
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
            except websockets.exceptions.ConnectionClosed:
                break
            finally:...
           
    async def _data_server_send_loop(
            self, conn:ServerConnection,
            out_queue: asyncio.Queue, 
        ):
        while True:
            try:
                if out_queue.empty():
                    continue
                server_msg = await out_queue.get()
                
                await conn.send(server_msg.SerializeToString())   
                
            except websockets.exceptions.ConnectionClosed:
                break
            
            
    async def _data_server_brain_loop(
            self, 
            in_queue: asyncio.Queue, 
            out_queue: asyncio.Queue, 
        ) -> None:
        while True:
            try:
               client_msg = await in_queue.get()
               
               server_msg = await self.response_logic(client_msg)

               await out_queue.put(server_msg)
               
               # Check for market_subscription               
               if server_msg.market_subscription is not None:
                   # check if the message is a confirmation of mkt data sub
                   symbol_name, contract_id = "", 0
                   tape_type = ""
                   # make metda_data
                   
                   # if yes, check if the brain has a tape already, if not spawn one
                   if contract_id not in self.brain.tape_registry.keys():
                       # !!! use register instead later once metadata creation is done
                       self.brain.symbol_registry.add_symbol(symbol_name, contract_id)
                       
                       self.brain.tape_registry[contract_id] = TAPE_MAP[tape_type]
                       
                   self.brain.spawn_mkt_data_stream(contract_id, out_queue)
               
            except websockets.exceptions.ConnectionClosed:
                break
            
    # ----- Trade Server Transport ----
    async def _trade_server_recv_loop(
        self, conn, in_queue
    ):
        while True:
            try:
                raw = await conn.recv()
                
                if raw is None:
                    continue
                
                msg = ClientMsg()
                msg.ParseFromString(raw)
                
                await in_queue.put(msg)
            except websockets.exceptions.ConnectionClosed:
                break
        
    async def _trade_server_send_loop(self):...


    # --------- Lifecycle ---------
    async def start(self):
        # initialise WS server layer
        await self.ws_server.start()
        
        # inintialise Server Brain
        self.brain.load_toml(self._brain_cfg)
        
        # setup Data Server tasks 
        # setup Trade Server tasks 

        # spawn loops
        
    async def stop(self):
        await self.ws_server.stop()
        
        # cancel all tasks
        await self.data_tg.cancel()
        
        await self.trade_tg.cancel()
        
    async def run(self):...