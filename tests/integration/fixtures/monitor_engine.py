import logging
import asyncio
from typing import Protocol, Optional, Any, Callable
from EC_API.channel.base import Channel
from EC_API.channel.redis import RedisChannel
from EC_API.common.tick_buffers_ext import (
    StatType, StatConfig,
    DataExtractionPolicy,
    SlidingWindowBuffer,
    RingBuffer
    )
from EC_API.common.data_feeds import (
    DataFeed, CppBufferType, DATA_EXT_POLICY_MAP
    )
from EC_API.recorders.base import Recorder
from EC_API.recorders.sqlite_recorder import SQLiteRecorder
from EC_API.utility.state_mgr import StateMgr
from EC_API.exceptions import (
    ControllerInputError, 
    ChannelMissingSettingError, 
    ChannelListenError,
    ChannelBroadcastError,
    RecorderCriticalError
)
from tests.integration.fixtures.engine_enums import (
    EngineState, ENGINESTATE_LIFECYCLE
    )

logger = logging.getLogger(__name__)

class Controller(Protocol):
    async def add_out_stream(
            self, out_stream_name: str,
            callback: Optional[Callable[[Any], None]] = None,
        ) -> None: ...

    async def remove_out_stream(
            self, out_stream_name: str,
            callback: Optional[Callable[[Any], Any]] = None,
        ) -> Optional[Any]: ...
    
    async def add_in_stream(
            self, in_stream_name: str,
            callback: Optional[Callable[[Any], None]] = None,
        ) -> None: ...

    async def remove_in_stream(
            self,
            in_stream_name: str,
            callback: Optional[Callable[[Any], Any]] = None,
        ) -> Optional[Any]: ...


class MonitorEngineController(Controller):
    def __init__(self, channel: Channel):
        self._channel = channel

    async def add_out_stream(
            self, out_stream_name: str,
            callback: Optional[Callable[[Any], None]] = None
        ) -> Optional[Any]:
        # out_stream_name = "mkt_data:WTI"
        
        if self._channel.out_streams is None:
            raise ControllerInputError("Channel's 'out_streams' is not configured.")

        if out_stream_name in self._channel.out_streams:
            raise ControllerInputError(
                f"stream_name: {out_stream_name} is already in the channel."
                )
        await self._channel.add_out_stream(out_stream_name)

        if callback: # often an engine internal function
            callback(out_stream_name)

    async def remove_out_stream(
            self, out_stream_name: str,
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
            
        await self._channel.remove_out_stream(out_stream_name)

        if callback:
            return callback(out_stream_name)
        else:
            return None
   
    async def add_in_stream(
        self, in_stream_name: str,
        callback: Optional[Callable[[Any], None]] = None,
        ):            
        if in_stream_name in self._channel.in_streams:
            raise ControllerInputError(
                f"stream_name: {in_stream_name} is already in the channel."
                )
            
        await self._channel.add_in_stream(in_stream_name)

        if callback:
            callback(in_stream_name)

    async def remove_in_stream(
        self, in_stream_name,
        callback: Optional[Callable[[Any], None]] = None,
        ):            
        if in_stream_name not in self._channel.in_streams:
            raise ControllerInputError(
                f"stream_name: {in_stream_name} is not in the channel."
                )
        await self._channel.remove_in_stream(in_stream_name)
            
        if callback:
            return callback(in_stream_name)
        else:
            return None
            
class MonitorEngine:
    """
    create data feed, routinely pull from the buffer, the statistics
    send those statistics to the visualisation media (Control panel)
    
    Collect engine health information and send them out
    
    """
    def __init__(self, channel_cfg_addr: str):
        # DataFeed Mechanism
        # recorder for storing mkt data
        # ---- IPC Channel setting ----
        self.channel: Channel = RedisChannel(
            channel_cfg_addr,
            service_tag="monitor_engine_streams"
            )

        self.recorder: Optional[Recorder] = None # at the moment we omit recorders for the sake of simplicity

        # ---- Engine property ----
        self._terminate_evt:  asyncio.Event = asyncio.Event()
        self._start_evt: asyncio.Event = asyncio.Event()
        self._stop_evt: asyncio.Event = asyncio.Event()
        self._freeze_evt: asyncio.Event = asyncio.Event()
        self._notify_evt: asyncio.Event = asyncio.Event() # to wake up the main loop
        
        # ---- Engine Containers ----
        # Note tnat we use the in_stream_name as keys
        self.datafeeds: dict[str, DataFeed] = dict()
        self.tradefeeds: dict[str, str] = dict()
        self.engine_health: dict[str, dict] = dict() # {"TradeEngine": {}}
        
        # everything is tracked in here, health or data alike
        self.active_tracked_stream: set = set() 
        
        self._consumer_tasks: dict = dict() # for ingestion of data
        self._producer_tasks: dict = dict() # for publishing data

        # ---- Datafeed Setting ----
        self._usr_df_stat_cfg: dict[str, bool] = {
            "cal_ohlcv": True,
            "cal_moment": False,
            "cal_vwap": False,
            "cal_median": False
            }
        
        self.buf_type = CppBufferType.SlidingWindowBuffer
        self._buffer: Callable = SlidingWindowBuffer
        self.datafeed_stat_cfg = StatConfig(**self.usr_df_stat_cfg)

        self.accepted_stat_cfg = [
            "cal_ohlcv", "cal_moment", "cal_vwap", "cal_median"
            ]
        
        self.buffer_cfg: dict = {
            "policy" : DATA_EXT_POLICY_MAP["extract_trade_tick_cqg"],
            "window": 10.0,
            "stat_config": self.datafeed_stat_cfg
            }
        self.wait_time: float = 1.0
        
        # ---- CrossFeed Setting
        
        # ---- Channel and Control----
        self.CTRL_STREAM: str = "CMD:MonitorEngine"
        self.controller: Controller = MonitorEngineController(self.channel)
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
    
    @property
    def usr_df_stat_cfg(self) -> dict[str, bool]:
        return self._usr_df_stat_cfg
    
    @usr_df_stat_cfg.setter
    def usr_df_stat_cfg(self, value: dict[str, bool]) -> None:
        if not isinstance(value,dict):
            return 
        
        if not all([stat in value.keys() for stat in self.accepted_stat_cfg]):
            return 
        
        self._usr_df_stat_cfg = value
        self.datafeed_stat_cfg = StatConfig(**self._usr_df_stat_cfg)
        self.buffer_cfg["stat_config"] = self.datafeed_stat_cfg  
        
    @property
    def buffer(self) -> Callable:
        return self._buffer
    
    @buffer.setter
    def buffer(self, value: Callable) -> None:
        if value not in (SlidingWindowBuffer, RingBuffer):
            return 
        self._buffer = value
        
    # ------- Engine functions (Monitor)
    # ==== Data Feed related tasks =====
    async def _add_datafeed(self, in_stream_name: str, out_stream_name: str) -> None:
        if self.state is not EngineState.RUNNING:
            logger.warning(
                "[Montor Engine] Invalid Operation. Engine has to be in RUNNING state before adding a datafeed."
                )
            return 
        # upon receiving a in_stream, we also activate add datafeed

        # check for names first
        if in_stream_name in self.active_tracked_stream:
            logger.warning(f"[Monitor Engine] {in_stream_name} is already being tracked.")
            return 
        
        # stream management
        await self.controller.add_in_stream(in_stream_name)
        await self.controller.add_out_stream(out_stream_name)
        
        self.active_tracked_stream.add(in_stream_name)
        
        logger.info(f"[Monitor Engine] New active tracked stream: {in_stream_name}.")
        
        # create a data feed
        self.datafeeds[in_stream_name] = DataFeed(
            in_stream_name, 
            buffer_type = self.buf_type,
            buffer_cfg = self.buffer_cfg
            )
        logger.info(f"[Monitor Engine] New active tracked stream: {in_stream_name}.")

        # Task management
        # spawn an ingestion loop 
        self._consumer_tasks[in_stream_name] = asyncio.create_task(
            self._recv_raw_tick_loop(in_stream_name)
            )
        
        # spawn a snapshot send loop
        self._producer_tasks[out_stream_name] = asyncio.create_task(
            self._send_stat_snapshots_loop(in_stream_name, out_stream_name)
            )

        
    async def _remove_datafeed(self, in_stream_name: str, out_stream_name: str) -> None:
        if self.state is not EngineState.RUNNING:
            logger.warning(
                "[Montor Engine] Invalid Operation. Engine has to be in RUNNING state before removing a datafeed."
                )
            return 
        
        if in_stream_name not in self.active_tracked_stream:
            logger.warning(f"{in_stream_name} is not being tracked.")
            return 

        # kill the snapshot send loop
        self._remove_producer_task(out_stream_name)
        
        # kill the ingestion loop
        self._remove_consumer_task(in_stream_name)

        # kill the data feed object 
        del self.datafeeds[in_stream_name]
        
        await self.controller.remove_in_stream(in_stream_name)
        await self.controller.remove_out_stream(out_stream_name)
        
        self.active_tracked_stream.remove(in_stream_name)

    async def _update_df_stat_config(self, cfg: dict[str,bool]) -> bool:
        if not isinstance(cfg, dict):
            return False
        if not all([stat in cfg.keys() for stat in self.accepted_stat_cfg]):
            return False
        
        self.usr_df_stat_cfg = cfg
        return True
        
    async def _update_buffer_type(self) -> bool:        
        if self.buf_type == CppBufferType.RingBuffer:
            self._buffer = RingBuffer
        else:
            self._buffer = SlidingWindowBuffer
        return True
    
    async def _recv_raw_tick_loop(self, in_stream_name: str) -> None:
        while not self._terminate_evt.is_set():
            try:
                raw = await self.channel.listen(in_stream_name)
                if raw is None:
                    continue
                if self.state is not EngineState.RUNNING:
                    continue
                self.datafeeds[in_stream_name].on_tick(raw)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(
                    "[Monitor Engine] _recv_raw_tick_loop(%s): %s", 
                    in_stream_name, e, exc_info=True
                    )
                
    async def _send_stat_snapshots_loop(
        self, 
        in_stream_name: str, 
        out_stream_name: str,
        ) -> None:
        while not self._terminate_evt.is_set():

            await asyncio.sleep(self.wait_time)
            if self.state is not EngineState.RUNNING:
                continue            

            # pull and send            
            try:
                sts_res: dict[StatType, tuple[float,...]] = self.datafeeds[in_stream_name].get_stat_snapshot_batch()
                packable: tuple[tuple[int, tuple[float,...]]] = tuple((stat_type.value, values) for stat_type, values in sts_res.items())
                await self.channel.broadcast(packable, out_stream_name)
                #logger.debug(f"[Monitor Engine] Send Stat Snapshot of {out_stream_name}:{packable}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(
                    "[Monitor Engine] _send_stat_snapshots_loop(%s): %s", 
                    in_stream_name, e, exc_info=True
                    )
              
    
    # health info
    async def _send_engine_health_info_loop(self):...

    async def _add_send_health_info_task(self):...

    # ---- tasks removal ----
    def _remove_producer_task(self, stream_name: str) -> Optional[asyncio.Task]:
        task = self._producer_tasks.pop(stream_name, None)
        if task is not None:
            task.cancel()
        return task
    
    def _remove_consumer_task(self, stream_name: str) -> Optional[asyncio.Task]:
        task = self._consumer_tasks.pop(stream_name, None)
        if task is not None:
            task.cancel()
        return task

    # ------- Control
    async def command_response(self, cmd: tuple[Any, ...]) -> None:
        match cmd[0]: 
            case "CMD:add_datafeed": # ("CMD:add_datafeed", "mkt_data:trade_tick:WTI")
                out_stream_name: str = "mkt_data:snapshot:"+ cmd[1].split(":")[-1]
                await self._add_datafeed(cmd[1], out_stream_name)
                logger.info(f"[Monitor Engine] DataFeed Added: {cmd[1]}")

            case "CMD:remove_datafeed":
                out_stream_name: str = "mkt_data:snapshot:"+ cmd[1].split(":")[-1]
                await self._remove_datafeed(cmd[1], out_stream_name)
                logger.info(f"[Monitor Engine] DataFeed Removed: {cmd[1]}")

            case "CMD:update_df_stat_configs": # ("CMD:update_df_stat_configs", "")
                await self._update_df_stat_config(cmd[1])
                logger.info(f"[Monitor Engine] Stat Configs updated: {cmd[1]}")

            case "CMD:update_buffer_type": # val = "SlidingWindowBuffer" or "RingBugger"
                if cmd[1][0] == "SlidingWindowBuffer":
                    self.buf_type = CppBufferType.SlidingWindowBuffer
                elif cmd[1][0] == "RingBuffer":
                    self.buf_type = CppBufferType.RingBuffer
                else:
                    return
                self.buffer_cfg['window'] = cmd[1][1]

                await self._update_buffer_type()
                logger.info(f"[Monitor Engine] Buffer Type updated: {cmd[1]}")
                
            case "CMD:update_wait_time":
                self.wait_time = float(cmd[1])
                logger.info(f"[Monitor Engine] wait_time updated: {cmd[1]}")
                
            #case "CMD:start_engine":
            #    await self.request_start()
            #case "CMD:stop_engine":
            #    await self.request_stop()
            case "CMD:freeze_engine":
                await self.request_freeze()
            case "CMD:unfreeze_engine":
                await self.request_wake()
            case "CMD:shutdown_engine":
                await self.request_shutdown()

            case _:
                logger.warning("[Montior Engine] Unknown Command: %s", cmd[0])

    async def _control_loop(self):
        # Take commands in the form of # ("CMD:add_stream", "mkt_data:WTI")
        # all data come from channel in_stream "CMD:MonitorEngineCQG"
        # (1) add datafeed
        # (2) remove datafeed
        # (3) update df stat configs
        # (4) update_buffer_type
        # (5) CMD:start_engine, ""
        # (6) CMD:stop_engine, ""
        # (7) CMD:freeze_engine, ""
        # (8) CMD:unfreeze_engine, ""
        # (9) CMD:shutdown_engine, ""
        while not self._terminate_evt.is_set():
            try:
                # Listen to control command and add/remove in_stream
                cmd = await self.channel.listen(
                    stream_name=self.CTRL_STREAM, data_name="data"
                    )
                if cmd is None:
                    continue
                
                await self.command_response(cmd)
                
            except ControllerInputError as e:
                logger.error("[Monitor Engine] Control_loop error: %s", e)
            except(ChannelMissingSettingError, ChannelListenError) as e:
                logger.error("[Monitor Engine] %s", e)
            
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[Monitor Engine] Control_loop error: %s", e, exc_info=True)

    async def _freeze(self) -> None:
        # During a freeze. order_info can come in but will be discarded so there
        # is no exection        
        self._state_mgr.transition_to(EngineState.FROZEN)
        return
        
    async def _unfreeze(self) -> None:
        self._state_mgr.transition_to(EngineState.RUNNING)
        return 

    # -------- Engine LifeCycle
    async def _setup(self) -> bool:
        # !!! Run some setup, maybe config management
        
        # spawn system health check tasks
        # spawn service health check tasks
        
        return True
    
    async def start(self) -> bool:
        if self.state is not EngineState.READY:
            logger.warning("[Monitor Engine]: start() called from state %s.", self.state)
            return False
        
        try:
            setup_is_done = await self._setup()
            if setup_is_done:
                self._state_mgr.transition_to(EngineState.RUNNING)
            else:
                await self.request_stop()
                return False
            
        except (ChannelMissingSettingError, 
                RecorderCriticalError) as e:
            logger.warning("[Monitor Engine]: %s", e)
            await self.request_stop()
            return False
        finally:
            self._start_evt.clear()

        return True
    
    async def stop(self) -> bool:
        # !!! see if we need tratement on stop
        self._stop_evt.clear()
        return True
            
    async def shutdown(self) ->bool:
        # For channel disconnect and control task clean up
        stream_cleanup_done = True
        try: # stream cleanup
            if self.channel.in_streams is None:
                raise ControllerInputError("Channel's 'in_streams' is not configured.")
            
            if self.channel.out_streams is None:
                raise ControllerInputError("Channel's 'out_streams' is not configured.")

            for stream_name in list(self.channel.in_streams):
                await self.controller.remove_in_stream(
                    stream_name, callback=self._remove_consumer_task,
                    )
            for stream_name in list(self.channel.out_streams):
                await self.controller.remove_out_stream(
                    stream_name, callback=self._remove_producer_task,
                    )
                
        except ControllerInputError as e:
            logger.warning("[Monitor Engine]: %s", e)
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
            logger.warning("[Monitor Engine]: %s", e)
            channel_disconnected = False

        return (stream_cleanup_done and channel_disconnected)

    # --- Engine request methods ----
    async def request_freeze(self) -> None:
        self._freeze_evt.set()
        self._notify_evt.set()

    async def request_wake(self) -> None:
        self._freeze_evt.clear()
        self._notify_evt.set()
        
    ##async def request_start(self) -> None:
    #    self._start_evt.set()
    #    self._notify_evt.set()
        
    #async def request_stop(self) -> None:
    #    self._stop_evt.set()  
    #    self._notify_evt.set()
        
    async def request_shutdown(self) -> None:
        self._terminate_evt.set()
        self._notify_evt.set()

    # --- main ---  
    async def run(self) -> None:
        try:
            await self.channel.connect()
            
            self._control_task = asyncio.create_task(self._control_loop())
            self._state_mgr.transition_to(EngineState.READY)
            self._notify_evt.set()   # kick the initial start() call
            
            while not self._terminate_evt.is_set():
                # Main loop                    
                await self._notify_evt.wait()
                self._notify_evt.clear()

                # ---- Event handling
                is_started = await self.start()
                if not is_started:
                    logger.error("[Monitor Engine] Trade Session failed to start.")
                else:
                    logger.info("[Monitor Engine] Engine Started.")

# =============================================================================
#                 if self._start_evt.is_set() and self.state is EngineState.READY: #
#                     is_started = await self.start()
#                     if not is_started:
#                         logger.error("[Monitor Engine] Trade Session failed to start.")
#                     else:
#                         logger.info("[Monitor Engine] Engine Started.")
# 
#                 if self._stop_evt.is_set() and self.state in (
#                         EngineState.READY, EngineState.RUNNING, EngineState.FROZEN
#                     ):
#                     is_stopped = await self.stop()
#                     if is_stopped:
#                         self._state_mgr.transition_to(EngineState.READY)
#                         logger.info("[Monitor Engine] Engine Stopped.")
# =============================================================================

                if self._freeze_evt.is_set() and self.state is EngineState.RUNNING:
                    await self._freeze()
                    logger.info("[Monitor Engine] Engine Frozen.")
                    
                elif not self._freeze_evt.is_set() and self.state is EngineState.FROZEN:
                    await self._unfreeze()
                    logger.info("[Monitor Engine] Engine Unfrozen.")

        except ChannelMissingSettingError as e:
            logger.warning("[Monitor Engine]: %s", e)
            
        finally:
            is_shutdown = await self.shutdown()
            if is_shutdown:
                self._state_mgr.transition_to(EngineState.TERMINATED)
                logger.info("[Monitor Engine] Engine Terminated.")

if __name__ == "__main__":...