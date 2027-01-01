#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Fri Jul  3 21:08:53 2026

@author: dexter
"""
import tomllib
import asyncio
import logging
from typing import Protocol, Optional, Callable, Any

from EC_API.channel.base import Channel
from EC_API.channel.redis import RedisChannel
from EC_API.connect.base import Connect
from EC_API.connect.enums import ConnectionState
from EC_API.connect.session_util import check_if_logoffed
from EC_API.connect.cqg.base import ConnectCQG
from EC_API.monitor.base import Monitor
from EC_API.monitor.enums import MktDataSubLevel
from EC_API.monitor.cqg.realtime_data import MonitorDataCQG
from EC_API.monitor.enums import MktDataSubLevel
from EC_API.utility.state_mgr import StateMgr
from EC_API.exceptions import (
    ChannelBroadcastError,
    ChannelListenError,
    ControllerInputError,
    ChannelMissingSettingError,
    ConnectRequestError, 
    ConnectTimeOutError,
    ConnectEnterError
    )
from tests.integration.fixtures.engine_enums import (
    EngineState, ENGINESTATE_LIFECYCLE
    )

logger = logging.getLogger(__name__)

class Controller(Protocol):
    SCOPE_MAP: dict[str, MktDataSubLevel]        
    async def add_out_stream(
            self, in_stream_name: str,
            callback: Optional[Callable[[Any], None]] = None,
        ) -> None: ...

    async def remove_out_stream(
            self,
            in_stream_name: str,
            callback: Optional[Callable[[Any], Any]] = None,
        ) -> Optional[Any]: ...

########
# (1) add symobl_resolution and streaming function
# (2) check if the DataFeed is updated and tick buffer stat calculated.
##########

class DataEngineController(Controller):
    def __init__(
            self, 
            monitor: Monitor, 
            channel: Channel 
        ):
        self._monitor = monitor
        self._channel = channel
        self.SCOPE_MAP = {
            "mkt_data": MktDataSubLevel.LEVEL_TRADES
            }
            
    async def add_out_stream(
            self, out_stream_name: str,
            callback: Optional[Callable[[Any], None]] = None
        ) -> None:
        # out_stream_name = "mkt_data:WTI"
        
        if self._channel.out_streams is None:
            raise ControllerInputError("Channel's 'out_streams' is not configured.")

        if out_stream_name in self._channel.out_streams:
            raise ControllerInputError(
                f"stream_name: {out_stream_name} is already in the channel."
                )

        # Format Check
        if len(out_stream_name.split(":")) !=3:
            raise ControllerInputError("Incorrect format for stream_name input.")
                    
        # Add in_stream, add symbols
        await self._channel.add_out_stream(out_stream_name)

        if callback: # often an engine internal function
            callback(out_stream_name)

    async def remove_out_stream(
            self, 
            out_stream_name: str,
            callback: Optional[Callable[[Any], Any]] = None
        ) -> Optional[Any]:
        if self._channel.out_streams is None:
            raise ControllerInputError("Channel's 'out_streams' is not configured.")
        if self._channel.last_ids is None:
            raise ControllerInputError("Channel's 'last_ids' is not configured.")
    
        if out_stream_name not in self._channel.out_streams:
            raise ControllerInputError(
                f"stream_name: {out_stream_name} is not in the channel."
                )
            
        if len(out_stream_name.split(":")) !=3:
            raise ControllerInputError("Incorrect format for stream_name input.")
            
        await self._channel.remove_out_stream(out_stream_name)
        #self._channel.last_ids.pop(out_stream_name, None)   

        if callback:
            return callback(out_stream_name)
        else:
            return None
   
class DataEngineCQG:
    def __init__(self,             
            usr_cfg: str,
            channel_cfg_addr: str
            ):
        # ---- user inputs setting ----
        with open(usr_cfg, mode="rb") as f:
            usr_para = tomllib.load(f)
        
        if usr_para.get('credentials') is None:
            logger.warning("'credentials' is missing in the user config.")
            return
        
        self.HOST_NAME: str = usr_para['credentials'].get("HOST_NAME","")
        self.USR_NAME: str = usr_para['credentials'].get("USR_NAME","")
        self.PASSWORD: str = usr_para['credentials'].get("PASSWORD","")
        self.ACCOUNT_ID: int = usr_para['credentials'].get("ACCOUNT_ID","")
        self.PRIVATE_LABEL: str = usr_para['credentials'].get("PRIVATE_LABEL","")
        
        # ---- IPC Channel setting ----
        self.channel: Channel = RedisChannel(
            channel_cfg_addr,
            service_tag="data_engine_streams"
            )

        # ---- Sessions setting ----
        self.conn: Optional[ConnectCQG] = None
        self.monitor: Optional[MonitorDataCQG] = None
        self.num_logon_trial: int = 10
        self.num_logoff_trial: int = 10

        # ---- Engine property ----
        self._terminate_evt: asyncio.Event = asyncio.Event()
        self._start_evt: asyncio.Event = asyncio.Event() # to start the server connection
        self._stop_evt: asyncio.Event = asyncio.Event() # to drop the server connection
        self._freeze_evt: asyncio.Event = asyncio.Event()
        self._notify_evt: asyncio.Event = asyncio.Event() # to wake up the main loop

        # ---- Engine Containers ----
        self._streaming_tasks: dict[str, asyncio.Task] = dict()
        self._missed_ticks: dict[str, int] = dict()
        
        # ---- Channel and Control----
        self.CTRL_STREAM: str = "CMD:DataEngineCQG"
        self.HEARTBEAT_TAG: str = "Evt:DataEngineCQG:session_info:heartbeat"

        self.controller: Optional[Controller] = None
        self._control_task: Optional[asyncio.Task] = None
        
        # ---- State Control ----
        self._state_mgr = StateMgr(
            ENGINESTATE_LIFECYCLE,
            start=EngineState.SETUP,
            cur=EngineState.SETUP,
            allowed_starts=[EngineState.SETUP],
        )
        
    @property
    def state(self):
        return self._state_mgr.cur
                    
    # ------- Engine functions (Monitor)
    async def stream_and_post(
        self, out_stream_name: str, symbol_name: str, level: MktDataSubLevel
        ) -> None:
        async for parsed_msg in self.monitor.stream(symbol_name, level):
            if self.state is not EngineState.RUNNING:
                continue            
            try:
                #logger.info(f"[Data Engine] {symbol_name} parsed_msg: {parsed_msg}")
                await self.channel.broadcast(parsed_msg, out_stream_name)
            except ChannelBroadcastError:
                logger.warning(f"[Data Engine] broadcast error_{symbol_name}")
                pass # no logging, latency senstivie

    def _add_new_data_stream_task(self, out_stream_name: str) -> None:
        self._streaming_tasks[out_stream_name] = asyncio.create_task(
            self._initiate_ingestion_loop(out_stream_name)
        )
        logger.info(f"[Data Engine] New Data Stream Task Spawned: {out_stream_name}")

    def _remove_data_stream_task(self, out_stream_name: str) -> Optional[asyncio.Task]:
        task = self._streaming_tasks.pop(out_stream_name, None)
        if task is not None:
            task.cancel()
        logger.info(f"New Data Stream Task Despawned: {out_stream_name}")

        return task
    
    async def _initiate_ingestion_loop(self, out_stream_name: str):
        logger.debug(f"[Data Engine] Ingestion Loop: {out_stream_name}")
        sub_scope = out_stream_name.split(":")[0]
        symbol_name = out_stream_name.split(":")[-1]
        level = self.controller.SCOPE_MAP[sub_scope]
        logger.debug(f"[Data Engine] Ingestion Loop: {sub_scope}, {symbol_name}, {level}")
        while not self._terminate_evt.is_set():
            await self.stream_and_post(out_stream_name, symbol_name, level)
            await asyncio.sleep(5.0)
    # taks helath update loop
    # ---- Signal tasks
    # routinely send engine_state to the control_panel

    # ---- Health tasks
    async def _heartbeat_loop(self, out_stream_pubsub: str) -> None:
        while not self._terminate_evt.is_set():
            if self.monitor.state != ConnectionState.CONNECTED_LOGON:
                await asyncio.sleep(self.ping_wait_time)
                continue
            else:
                try:
                    ping_token = "ping_"+str(self.monitor.rid())
                    parsed_server_msg: tuple[Any,...] = await self.monitor.conn.ping(token = ping_token)
                    
                    RTT = parsed_server_msg[-1] - parsed_server_msg[-2] # pong_time - ping_time
                    
                    await self.channel.broadcast_pubsub(
                        (parsed_server_msg[-1], RTT), out_stream_pubsub)
                except (ChannelBroadcastError, ChannelMissingSettingError) as e:
                    logger.exception(str(e))
                except Exception as e:
                    logger.exception(str(e))
                finally:
                    await asyncio.sleep(self.ping_wait_time)

    # ------- Controls
    async def command_response(self, cmd: tuple[Any, ...]) -> None:
        match cmd[0]: # ("CMD:add_stream", "mkt_data:trade_tick:WTI")
            case "CMD:add_stream":
                if self.state is not EngineState.RUNNING:
                    logger.warning("[Data Engine] Cannot add stream %s: engine is not running.", cmd[1])
                else:
                    logger.debug(f"[Data Engine] add_stream command: {cmd}")
                    await self.controller.add_out_stream(
                        cmd[1], callback = self._add_new_data_stream_task
                        )
            case "CMD:remove_stream":
                if self.state is not EngineState.RUNNING:
                    logger.warning("[Data Engine] Cannot remove stream %s: engine is not running.", cmd[1])
                else:
                    task = await self.controller.remove_out_stream(
                        cmd[1], callback = self._remove_data_stream_task)
                    if task is not None: 
                        try:
                            await task          # await ONLY here — to let CancelledError settle
                        except asyncio.CancelledError:
                            pass

            case "CMD:start_engine":
                await self.request_start()
            case "CMD:stop_engine":
                await self.request_stop()
            case "CMD:freeze_engine":
                await self.request_freeze()
            case "CMD:unfreeze_engine":
                await self.request_wake()
            case "CMD:shutdown_engine":
                await self.request_shutdown()
            case _:
                logger.warning("[Data Engine] Unknown Command: %s", cmd[0])

    async def _control_loop(self):
        # Take commands in the form of # ("CMD:add_stream", "mkt_data:WTI")
        # all data come from channel in_stream "CMD:DataEngineCQG"
        # (1) CMD:add_stream, "mkd_data:WTI"
        # (2) CMD:remove_stream, "mkd_data:WTI"
        # (3) CMD:start_engine, ""
        # (4) CMD:stop_engine, ""
        # (5) CMD:freeze_engine, ""
        # (6) CMD:unfreeze_engine, ""
        # (7) CMD:shutdown_engine, ""
        while not self._terminate_evt.is_set():
            try:
                # Listen to control command and add/remove out_stream
                cmd: Optional[tuple[str,str]] = await self.channel.listen(stream_name=self.CTRL_STREAM, data_name="data")
                if cmd is None:
                    continue
                
                await self.command_response(cmd)
                
            except ControllerInputError as e:
                logger.error("[Data Engine] Control_loop error: %s", e)
            except(ChannelMissingSettingError, ChannelListenError) as e:
                logger.error("[Data Engine] %s", e)
            
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[Data Engine] Control_loop error: %s", e, exc_info=True)

    async def _freeze(self) -> None:
        # During a freeze. order_info can come in but will be discarded so there
        # is no exection        
        self._state_mgr.transition_to(EngineState.FROZEN)
        logger.info("[Data Engine] EngineState: FROZEN")
        return 
        
    async def _unfreeze(self) -> None:
        self._state_mgr.transition_to(EngineState.RUNNING)
        logger.info("[Data Engine] EngineState: RUNNING")
        return

    # -------- Engine LifeCycle
    async def _setup(self) -> bool:
        try: # Connect to channel        
        
            if self.conn is None:
                # Create new connection and monitor objects            
                self.conn: Connect = ConnectCQG(
                    self.HOST_NAME, 
                    self.USR_NAME, 
                    self.PASSWORD, 
                    self.ACCOUNT_ID
                    )
                self.monitor: MonitorDataCQG = MonitorDataCQG(self.conn)
    
                # init controller and channel
                self.controller: Controller = DataEngineController(
                    self.monitor, self.channel,
                    )
                
            # start monitor
            await self.monitor.__aenter__()
            monitor_started = (self.monitor.state in (
                ConnectionState.CONNECTED_DEFAULT,
                ConnectionState.CONNECTED_LOGON,
                ConnectionState.CONNECTED_LOGOFF,
                ConnectionState.RECONNECTING
                ))
            if not monitor_started:
                logger.warning("[Data Engine]: Failed to launch Monitor.")
                await self.request_stop()
                return False
            
            for trial in range(self.num_logon_trial):
                logon_res = await self.monitor._conn.logon(
                    client_app_id = "WebApiTest",
                    client_version = "python-client-test-2-240",
                    protocol_version_major = 2,
                    protocol_version_minor = 240,
                    drop_concurrent_session = False,
                    private_label = self.PRIVATE_LABEL,
                    )
                if logon_res is not None:
                    logger.info(f"[Data Engine]: Logon attempt {trial} result: {logon_res.get('result_code')}.")
        
                if self.monitor.state == ConnectionState.CONNECTED_LOGON:
                    return True
            return False
        
        except (ConnectRequestError, ConnectTimeOutError) as e:
            logger.warning("[Data Engine]: %s", e)
            return False
        except ConnectEnterError as e:
            logger.warning("[Data Engine]: Failed to launch Monitor: %s", e)
            await self.request_stop()
            return False

    async def start(self) -> bool:
        # For starting server connection
        if not self._start_evt.is_set():
            return False
        try:
            setup_is_done = await self._setup()
            if setup_is_done:
                self._state_mgr.transition_to(EngineState.RUNNING)
                logger.info("[Data Engine] EngineState: RUNNING")
            else:
                await self.request_stop()
                return False

        except (ChannelMissingSettingError) as e:
            logger.warning("[Data Engine]: %s", e)
            await self.request_stop()
            return False
        finally:
            self._start_evt.clear()
        
        return True
    
    async def stop(self) -> bool:
        logoff_done = True
        if self.monitor.state == ConnectionState.CONNECTED_LOGON:
            try: # logoff
                for trial in range(self.num_logoff_trial):
                    logoff_res = await self.monitor._conn.logoff()
                    if logoff_res is not None:
                        logger.info(
                            f"[Data Engine]: Logoff attempt {trial} reason: {logoff_res.get('logoff_reason')}."
                            )
                    if self.monitor.state == ConnectionState.CONNECTED_LOGOFF:
                        break
                    
            except (ConnectRequestError, ConnectTimeOutError) as e:
                logger.warning("[Data Engine]: %s", e)
                logoff_done = False
        elif not check_if_logoffed(trans_log = self.monitor._conn._state_mgr.trans_log):
            logger.warning("[Data Engine]: Data Session not in a state to be logoff.")
            logoff_done = False

        try:
            await self.monitor.__aexit__(None, None, None)
        except (ConnectRequestError, ConnectTimeOutError) as e:
            logger.warning("[Data Engine]: %s", e)
            
        monitor_stopped = (self.monitor.state == ConnectionState.CLOSED)
        if not monitor_stopped:
            logger.error("[Data Engine] Monitor is not stopped.")
            
        self.conn = None
        self.monitor = None
        self.controller = None

        self._stop_evt.clear()
        return (logoff_done and monitor_stopped)
    
    async def shutdown(self) -> bool:
        # For channel disconnect and control task clean up
        stream_cleanup_done = True
        try: # stream cleanup
            if self.channel.out_streams is None:
                raise ControllerInputError("Channel's 'out_streams' is not configured.")
            for stream_name in list(self.channel.out_streams):
                await self.controller.remove_out_stream(
                    stream_name, callback=self._remove_data_stream_task,
                    )
        except ControllerInputError as e:
            logger.warning("[Data Engine]: %s", e)
            stream_cleanup_done = False

        # End control loop
        if self._control_task is not None:
            self._control_task.cancel()
            try:
                await self._control_task
            except asyncio.CancelledError:
                pass
            
        channel_disconnected = True
        try:
            await self.channel.disconnect()
        except ChannelMissingSettingError as e:
            logger.warning("[Data Engine]: %s", e)
            channel_disconnected = False

        return (stream_cleanup_done and channel_disconnected)
        
    # --- Engine request methods ----
    async def request_freeze(self) -> None:
        self._freeze_evt.set()
        self._notify_evt.set()
        
    async def request_wake(self) -> None:
        self._freeze_evt.clear()
        self._notify_evt.set()
        
    async def request_start(self) -> None:
        self._start_evt.set()
        self._notify_evt.set()
        
    async def request_stop(self) -> None:
        self._stop_evt.set()  
        self._notify_evt.set()
        
    async def request_shutdown(self) -> None:
        self._terminate_evt.set()
        self._notify_evt.set()

    # --- main ---      
    async def run(self) -> None:
        try:
            await self.channel.connect()
            
            self._control_task = asyncio.create_task(self._control_loop())
            
            self._state_mgr.transition_to(EngineState.READY)
            logger.info("[Data Engine] EngineState: READY")

            while not self._terminate_evt.is_set():
                # Main loop                    
                await self._notify_evt.wait()
                self._notify_evt.clear()

                # ---- Event handling
                if self._start_evt.is_set() and self.state is EngineState.READY: #
                    is_started = await self.start()
                    if not is_started:
                        logger.error("[Data Engine] Data Session failed to start.")
                    else:
                        logger.info("[Data Engine] Engine Started.")
                        
                if self._stop_evt.is_set() and self.state in (
                        EngineState.READY, EngineState.RUNNING, EngineState.FROZEN
                    ):
                    is_stopped = await self.stop()
                    if is_stopped:
                        self._state_mgr.transition_to(EngineState.READY)
                        logger.info("[Data Engine] Engine Stopped.")
                        logger.info("[Data Engine] EngineState: READY")

                if self._freeze_evt.is_set() and self.state is EngineState.RUNNING:
                    await self._freeze()
                    logger.info("[Data Engine] Engine Frozen.")
                    
                elif not self._freeze_evt.is_set() and self.state is EngineState.FROZEN:
                    await self._unfreeze()
                    logger.info("[Data Engine] Engine Unfrozen")
                
        except ChannelMissingSettingError as e:
            logger.warning("[Data Engine]: %s", e)
            
        finally:
            is_shutdown = await self.shutdown()
            if is_shutdown:
                self._state_mgr.transition_to(EngineState.TERMINATED)
                logger.info("[Data Engine] Engine Terminated.")
                logger.info("[Data Engine] EngineState: TERMINATED")

if __name__ == "__main__":
    engine = DataEngineCQG(
        usr_cfg = "test_cre", 
        channel_cfg_addr = ""
    )
    
    asyncio.run(engine.run())