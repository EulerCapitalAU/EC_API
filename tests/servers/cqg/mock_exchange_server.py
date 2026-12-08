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
from tests.servers.cqg.server_brain import FakeServerBrainCQG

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
            data_params: dict[str, Any]
        ):
        
        # -------- Brain parameters --------
        self.brain: Optional[ServerBrain] = brain
        
        self.tapes: dict[int, SourceTape] = dict()
        self.data_params: dict[str, Any] = data_params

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
        stop_evt = asyncio.Event()
    
        try:
            # spawn send/recv loop
            async with asyncio.TaskGroup() as data_tg:
                recv_loop, send_loop, brain_loop = self.spawn_data_transport(
                    conn, data_tg, in_queue, out_queue, stop_evt
                    )
            
                self.data_connections[conn] = None # change this to state registration later
                
        except* websockets.exceptions.ConnectionClosed:
            pass
        
        finally:
            del self.data_connections[conn]
            
    async def trade_handler(self, conn:ServerConnection):        
        in_queue = asyncio.Queue()
        out_queue = asyncio.Queue()
        stop_evt = asyncio.Event()
        try:
            # spawn send/recv loop
            async with asyncio.TaskGroup() as trade_tg:
                recv_loop, send_loop, brain_loop = self._spawn_trade_transport(
                    conn, trade_tg, in_queue, out_queue, stop_evt
                    )
                
                self.data_connections[conn] = None
                
        except* websockets.exceptions.ConnectionClosed:
            pass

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
        tg, 
        writer_task, 
        #session_id
    ): 
        #tasks: dict[int, asyncio.Task] = {}
        while not self.stop_evt.is_set():
            try:
                # WS recv with raw formats
                raw = await conn.recv() # WS recv()
                
                if raw is None:
                    continue
                
                msg = ClientMsg() # make it into a client msg format
                msg.ParseFromString(raw)
                
                await in_queue.put(msg)
            except websockets.exceptions.ConnectionClosed:
                break
            finally:...
           
    async def _data_server_send_loop(
            self, conn,
            out_queue: asyncio.Queue, 
            stop_evt: asyncio.Event
        ):
        tasks: dict[int, asyncio.Task] = {}
        while not stop_evt.is_set():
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
            stop_evt: asyncio.Event
        ) -> None:
        while not stop_evt.is_set():
            try:
               client_msg = await in_queue.get()
               
               server_msg = await self.response_logic(client_msg)

               await out_queue.put(server_msg)
               
               # Check for market_subscription
               
            except websockets.exceptions.ConnectionClosed:
                break
            
    #async def _stream_loop(self, contract_id, queue, out_queue):
    #    try:
    #        while True:
    #            tick = await queue.get()
    #            await out_queue.put(tick)
    #    finally:
    #        self.brain.data_stream_router.unsubscribe(contract_id, queue)
            
    # ----- Trade Server Transport ----
    async def _trade_server_recv_loop(
        self, conn, out_queue, tg, writer_task, session_id
    ):
        try:
            ...
        finally:...
        
    async def _trade_server_send_loop(self):...


    # --------- Lifecycle ---------
    async def start(self):
        # initialise WS server layer
        await self.ws_server.start()
        
        # inintialise Server Brain
        
        # setup Data Server tasks 
        # setup Trade Server tasks 

        # spawn loops
        
    async def stop(self):
        await self.ws_server.stop()
        
        # cancel all tasks
        await self.data_tg.cancel()
        
        await self.trade_tg.cancel()
        
    async def run(self):...