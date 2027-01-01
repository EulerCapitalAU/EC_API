from typing import Optional, Any
import os, json
import time
import logging
from contextlib import asynccontextmanager
import aiosqlite
import uvicorn
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi import WebSocket, WebSocketDisconnect
from fastapi.templating import Jinja2Templates
from fastapi import (
    FastAPI, Request, Depends,
    APIRouter,
    Form, Header, HTTPException, status
)
from EC_API.channel.base import Channel
from EC_API.channel.redis import RedisChannel
from EC_API.common.tick_buffers_ext import StatType
from EC_API.ordering.enums import (
    Side, Duration, ExecInstruction, OrderType, RequestType
    )
from EC_API.ordering.cqg.enums import (
    DurationCQG, ExecInstructionCQG, OrderTypeCQG
    )
from EC_API.utility.base import resolve_enum
from EC_API.exceptions import ChannelListenError, ChannelMissingSettingError
from tests.integration.fixtures.engine_enums import EngineState

logger = logging.getLogger(__name__)

class ControlPanel:
    def __init__(
            self, channel_cfg_addr:str,
            trade_log_db_addr: str,
            ord_sts_table_name: str
        ):
        self.channel_cfg_addr = channel_cfg_addr
        self.channel: Channel = RedisChannel(
            channel_cfg_addr, 
            service_tag="control_panel_streams"
            )
        
        self.TRADE_LOG_DB_ADDR: str = trade_log_db_addr
        self.ord_sts_table_name: str = ord_sts_table_name
        # ----- Feed Tracking -----
        self.feeds_in_use_data_engine: set = set()
        self.feeds_in_use_trade_engine: set = set()
        
        # ------ stream tags ------
        self.CMD_CTRL_trade_engine: str = "CMD:TradeEngineCQG"
        self.CMD_CTRL_data_engine: str = "CMD:DataEngineCQG"
        self.CMD_CTRL_monitor_engine: str = "CMD:MonitorEngine"
        
        # ------ Engine states ----
        self.data_engine_cqg_state: EngineState = None #!!! to be filled later
        self.trade_engine_cqg_state: EngineState = None
        self.monitor_engine_cqg_state: EngineState = None
        
        # ------ Order Tracking ----
        self.active_order_id: dict[str, Any] = dict()
        
    async def start(self):
        await self.channel.connect()
        
    async def stop(self):
        await self.channel.disconnect()

    # ------ observation ------
    def list_active_datafeeds(self) -> list[str]:
        return list(self.feeds_in_use_data_engine)

    def list_active_trade_symbols(self) -> list[str]:
        return list(self.feeds_in_use_trade_engine)
    
    # ------ Control Panel internal functions ------
    # --- loop tasks to listen to system-wide signals
    
    # --- the dispatch function 
    async def publish_event(self, kind: str, content: dict) -> None:
        event_stream: str = ""
        await self.channel.broadcast( 
            {"type": kind, "data": json.dumps(content)}, 
            event_stream
        )
        
    # ------ WS datafeeds ------
    async def create_ws_feed_channel(self, stream_name: str) -> RedisChannel:
        # This make a new channel and hand this to the fastapi
        channel = RedisChannel(
            self.channel_cfg_addr, 
            service_tag="control_panel_streams")
        await channel.connect()
        await channel.add_in_stream(stream_name)
        
        return channel
    
    async def create_ws_pubsub_channel(self, tag: str) -> RedisChannel:
        channel = RedisChannel(self.channel_cfg_addr, service_tag="control_panel_streams")
        await channel.connect()
        await channel.add_in_stream_pubsub(tag)
        await channel.subscribe_pubsub(tag)
        return channel
    
    def _write_datafeed_snapshot(self) -> None:...
    def _read_datafeed_snapshot(self) -> None:...
    
    # ------ Control Panel Global Functions ------
    # Data + Monitor Engines
    async def add_datafeed(self, symbol: str) -> None: 
        stream_name = "mkt_data:trade_tick:"+symbol
        self.feeds_in_use_data_engine.add(stream_name)
        
        await self._add_stream_data_engine(stream_name)
        
        await self._add_datafeed_monitor_engine(stream_name)
        
    async def remove_datafeed(self, symbol: str) -> None:
        stream_name = "mkt_data:trade_tick:"+symbol
        
        # !!! check if any servive is actively using it
        
        self.feeds_in_use_data_engine.remove(stream_name)
        await self._remove_datafeed_monitor_engine(stream_name)

        await self._remove_stream_data_engine(stream_name)
        

    async def remove_all_datafeeds(self): 
        for feed in self.list_active_datafeeds():
            # !!! check if any servive is actively using it (by strategy or 
            # other services other than data+monitor)
            
            #!!! might need to change feed into a name
            await self._remove_datafeed_monitor_engine(feed)
            await self._remove_stream_data_engine(feed)

        self.feeds_in_use_data_engine.clear()
    
    # ------ Trade Engine functions ------    
    async def _add_trade_feed_trade_engine(self, stream_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:add_stream", stream_name), 
            self.CMD_CTRL_trade_engine
            )
        
    async def _remove_trade_feed_trade_engine(self, stream_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:remove_stream", stream_name), 
            self.CMD_CTRL_trade_engine
            )

    async def enable_tradefeeds_trade_engine(self, symbol: str) -> None: 
        stream_name = "order_info:orders:"+symbol
        self.feeds_in_use_trade_engine.add(stream_name)
        await self._add_trade_feed_trade_engine(stream_name) 

    async def disable_tradefeeds_trade_engine(self, symbol:str) -> None: 
        stream_name = "order_info:orders:"+symbol
        self.feeds_in_use_trade_engine.remove(stream_name)
        await self._remove_trade_feed_trade_engine(stream_name)
        
    async def disable_all_tradefeeds_trade_engine(self) -> None: 
        for feed in self.list_active_trade_symbols():
            await self._remove_trade_feed_trade_engine(feed)
        self.feeds_in_use_trade_engine.clear()
        
    
    # ----
    async def send_manual_order(self, request_type_value: str, request_details: dict) -> None:
        await self.channel.broadcast(
            ("CMD:manual_order_request", (request_type_value, request_details)),
            self.CMD_CTRL_trade_engine
        )
        
    async def send_liquidateall_order(self, symbol_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:liquidate_all_request", symbol_name), 
            self.CMD_CTRL_trade_engine
            )
    async def send_cancelall_order(self) -> None:
        await self.channel.broadcast(
            ("CMD:cancel_all_request", ""), 
            self.CMD_CTRL_trade_engine
            )

    async def send_goflat_order(self) -> None:
        await self.channel.broadcast(
            ("CMD:goflat_request", ""), 
            self.CMD_CTRL_trade_engine
            )
      
    # ----
    async def start_trade_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:start_engine", ""), 
            self.CMD_CTRL_trade_engine
            )
        
    async def stop_trade_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:stop_engine", ""), 
            self.CMD_CTRL_trade_engine
            )
        
    async def freeze_trade_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:freeze_engine", ""), 
            self.CMD_CTRL_trade_engine
            )

    async def unfreeze_trade_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:unfreeze_engine", ""), 
            self.CMD_CTRL_trade_engine
            )

    async def shutdown_trade_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:shutdown_engine", ""), 
            self.CMD_CTRL_trade_engine
            )

    # ------ Data Engine functions ------
    async def _add_stream_data_engine(self, stream_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:add_stream", stream_name), 
            self.CMD_CTRL_data_engine
            )
        
    async def _remove_stream_data_engine(self, stream_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:remove_stream", stream_name), 
            self.CMD_CTRL_data_engine
            )
    
    async def start_data_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:start_engine", ""), 
            self.CMD_CTRL_data_engine
            )
        
    async def stop_data_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:stop_engine", ""), 
            self.CMD_CTRL_data_engine
            )
        
    async def freeze_data_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:freeze_engine", ""), 
            self.CMD_CTRL_data_engine
            )
        
    async def unfreeze_data_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:unfreeze_engine", ""), 
            self.CMD_CTRL_data_engine
            )
        
    async def shutdown_data_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:shutdown_engine", ""), 
            self.CMD_CTRL_data_engine
            )
        
    # ------ Monitor Engine functions ------       
    async def _add_datafeed_monitor_engine(self, datafeed_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:add_datafeed", datafeed_name), 
            self.CMD_CTRL_monitor_engine
            )
        
    async def _remove_datafeed_monitor_engine(self, datafeed_name: str) -> None:
        await self.channel.broadcast(
            ("CMD:remove_datafeed", datafeed_name),              
            self.CMD_CTRL_monitor_engine
            )
        
    async def update_df_stat_cfg_monitor_engine(self, cfg: dict) -> None:
        await self.channel.broadcast(
            ("CMD:update_df_stat_configs", cfg),              
            self.CMD_CTRL_monitor_engine
            )
        
    async def update_buffer_type_monitor_engine(self, buf_type: str, buf_size) -> None:
        await self.channel.broadcast(
            ("CMD:update_buffer_type", (buf_type, buf_size)),              
            self.CMD_CTRL_monitor_engine
            )
        
    async def update_wait_time_monitor_engine(self, new_wait_time: float) -> None:
        await self.channel.broadcast(
            ("CMD:update_wait_time", new_wait_time),              
            self.CMD_CTRL_monitor_engine
            )
        
    async def freeze_monitor_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:freeze_engine", ""), 
            self.CMD_CTRL_monitor_engine
            )
        
    async def unfreeze_monitor_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:unfreeze_engine", ""), 
            self.CMD_CTRL_monitor_engine
            )
    async def shutdown_monitor_engine(self) -> None:
        await self.channel.broadcast(
            ("CMD:shutdown_engine", ""), 
            self.CMD_CTRL_monitor_engine
            )
    
    # ------ Strategy Engine ------
    async def add_datafeed_in_use(self, symbol: str) -> None: ...
    async def remove_datafeed_in_use(self, symbol: str) -> None: ...
    async def remove_all_datafeeds_in_use(self):...
    async def list_datafeeds_in_use(self) -> list[str]:...

# ----- Control Panel Setup
def make_lifespan(cfg_path: str, trade_log_db_addr: str, ord_sts_table_name: str):
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        #cfg_path = os.environ["CONTROL_PANEL_CHANNEL_CFG"]   # or argv, or wherever you want it from
        
        control_panel = ControlPanel(cfg_path, trade_log_db_addr, ord_sts_table_name)
        await control_panel.start()
        app.state.control_panel = control_panel
        try:
            yield
        finally:
            await control_panel.stop()

    return lifespan
    
def get_control_panel(request: Request) -> ControlPanel:
    return request.app.state.control_panel

def create_app(
        cfg_path: str,
        trade_log_db_addr: str = "",
        ord_sts_table_name: str = "ord_sts",
    ) -> FastAPI:
    app = FastAPI(
        title="Control Channel", version="0.1.0", 
        lifespan=make_lifespan(cfg_path, trade_log_db_addr, ord_sts_table_name)
        )
    app.include_router(router)   # routes defined on an APIRouter() at module scope, see below
    #app.mount("/static", StaticFiles(directory=os.path.join(base_dir, "static")), name="static")

    return app

API_KEY = "" #os.getenv("CONTROL_API_KEY", "dev-secret") # Assume no password is needed

def require_api_key(x_api_key: Optional[str] = Header(None)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")

router = APIRouter()
base_dir = os.path.dirname(__file__)
templates = Jinja2Templates(directory=os.path.join(base_dir, "templates_ctrl_panel"))

# ----- Control Panel Layout
@router.get("/", response_class=HTMLResponse)
async def index(request: Request):
    #active_strategies = await STORE.list_strategies()
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            #"api_key_prefill": os.getenv("CONTROL_API_KEY", "dev-secret"),
            #"strategy_catalog": STRATEGY_CATALOG,
            #"active_strategies": active_strategies,
            #"active_signals": ACTIVE_SIGNALS
        }
    )

async def _feeds_partial(request: Request, control_panel: ControlPanel):
    feeds = control_panel.list_active_datafeeds()
    return templates.TemplateResponse(
        request,
        "partials/feeds.html",
        {"symbols": feeds}
    )

async def _trades_partial(request: Request, control_panel: ControlPanel):
    trade_symbols = control_panel.list_active_trade_symbols()
    return templates.TemplateResponse(
        request,
        "partials/trade_symbols.html",
        {"trade_symbols": trade_symbols}
    )

async def _monitor_feeds_partial(request: Request, control_panel: ControlPanel):
    feeds = control_panel.list_active_datafeeds()
    return templates.TemplateResponse(
        request, "partials/monitor_feeds.html", {"symbols": feeds}
    )

# ----- UI ----
@router.get("/ui/feeds", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def ui_feeds(request: Request, control_panel: ControlPanel = Depends(get_control_panel)):
    return await _feeds_partial(request, control_panel)

@router.get("/ui/trades", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def ui_trades(request: Request, control_panel: ControlPanel = Depends(get_control_panel)):
    return await _trades_partial(request, control_panel)

@router.get("/ui/monitor_feeds", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def ui_monitor_feeds(request: Request, control_panel: ControlPanel = Depends(get_control_panel)):
    return await _monitor_feeds_partial(request, control_panel)


@router.get("/ui/select_feed", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def select_feed(request: Request, symbol: str):
    return templates.TemplateResponse(request, "partials/live_feed.html", {"symbol": symbol})

@router.get("/ui/select_trade_symbol", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def select_trade_symbol(
        request: Request, symbol: str,
        control_panel: ControlPanel = Depends(get_control_panel)
    ):
    records = await query_order_records(symbol, control_panel)
    return templates.TemplateResponse(
        request, "partials/order_records.html", {"symbol": symbol, "records": records}
    )

@router.get("/ui/select_monitor_feed", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def select_monitor_feed(request: Request, symbol: str):
    return templates.TemplateResponse(request, "partials/monitor_feed_detail.html", {"symbol": symbol})



# ------ Websocket Feeds -----
def chart_parse(snapshot: tuple[tuple[int|float],...]) -> dict:
    bar: dict = {}
    for stat_value, values in snapshot:
        stat_type = StatType(stat_value)
        if stat_type == StatType.OHLCV:
            open_, high, low, close, volume = values
            bar.update(open=open_, high=high, low=low, close=close, volume=volume)
        elif stat_type == StatType.VWAP:
            (vwap,) = values
            bar["vwap"] = vwap
        elif stat_type == StatType.MEDIAN:
            (median,) = values
            bar["median"] = median
        elif stat_type == StatType.MOMENT:
            mean, variance, skewness, kurtosis = values
            bar.update(mean=mean, std=variance ** 0.5, skew=skewness, kurtosis=kurtosis)
    return bar

@router.websocket("/ws/feed/{symbol}")
async def ws_feed(websocket: WebSocket, symbol: str) -> None:
    await websocket.accept()
    control_panel: ControlPanel = websocket.app.state.control_panel
    
    bare_symbol = symbol.split(":")[-1]
    stream_name = "mkt_data:snapshot:" + bare_symbol
    
    channel = await control_panel.create_ws_feed_channel(stream_name)
    
    try:
        while True:
            snapshot = await channel.listen(stream_name)
            if snapshot is None:
                continue
            bar = chart_parse(snapshot)
            bar['time'] = int(time.time())

            await websocket.send_json(bar)
    except (WebSocketDisconnect, ChannelListenError, ChannelMissingSettingError) as e:
        logger.warning(f"[ws_feed] closing feed for {symbol}: {e}")
    finally:
        await channel.remove_in_stream(stream_name)
        await channel.disconnect()

@router.websocket("/ws/health/{tag}")
async def ws_health(websocket: WebSocket, tag: str) -> None:
    # for heartbeat mainly
    await websocket.accept()
    control_panel: ControlPanel = websocket.app.state.control_panel
    channel = await control_panel.create_ws_pubsub_channel(tag)
    try:
        while True:
            msg = await channel.listen_pubsub(tag)
            if msg is None:
                continue
            ts, value = msg
            await websocket.send_json({"time": ts, "value": value})
    except (WebSocketDisconnect, ChannelListenError, ChannelMissingSettingError) as e:
        logger.warning(f"[ws_health] closing feed for {tag}: {e}")
    finally:
        await channel.remove_in_stream_pubsub(tag)
        await channel.disconnect()


# ----- Recorder related -----
async def query_order_records(symbol: str, control_panel: ControlPanel) -> list[dict]:
    if not control_panel.TRADE_LOG_DB_ADDR or not control_panel.ord_sts_table_name:
        return []
    
    bare_symbol = symbol.split(":")[-1]
    async with aiosqlite.connect(control_panel.TRADE_LOG_DB_ADDR) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            f"SELECT * FROM {control_panel.ord_sts_table_name} "
            f"WHERE symbol_name = ? ORDER BY status_utc_timestamp DESC",
            (bare_symbol,),
        )
        rows = await cursor.fetchall()
        return [dict(row) for row in rows]
    # TODO: query ord_sts_table_name in TRADE_LOG_DB_ADDR for this symbol — see the
    # staleness/filtering design from the earlier brainstorm (latest row where
    # cl_order_id IS NOT NULL, not just latest by timestamp).
    # Not wired yet: ControlPanel doesn't currently hold TRADE_LOG_DB_ADDR or
    # ord_sts_table_name at all — those are only loaded inside TradeEngineCQG.__init__
    # from its own usr_cfg. You'll need to hand ControlPanel that path (new constructor
    # arg, or point it at the same usr_cfg) before this can do a real query.
    #return []

# ----- Trade Engine -----
@router.post("/action/tradefeeds/enable", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_enable_tradefeeds_trade_engine(
    request: Request, symbols: str = Form(""),
    control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    # if control_panel.trade_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot add trade feed. Trade Engine is not Running.")

    for s in [x.strip().upper() for x in symbols.split(",") if x.strip()]:
        if "order_info:orders:"+s not in control_panel.list_active_trade_symbols():
            # Add to in-memory database 
            await control_panel.enable_tradefeeds_trade_engine(s)
    return await _trades_partial(request, control_panel)


@router.post("/action/tradefeeds/disable", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_disable_tradefeeds_trade_engine(
    request: Request, symbols: str = Form(""),
    control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    # if control_panel.trade_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove trade feed. Trade Engine is not Running.")

    for s in [x.strip().upper() for x in symbols.split(",") if x.strip()]:
        if "order_info:orders:" + s in control_panel.list_active_trade_symbols():
            await control_panel.disable_tradefeeds_trade_engine(s)
    return await _trades_partial(request, control_panel)

@router.post("/action/tradefeeds/disable_all", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_disable_all_tradefeeds_trade_engine(
    request: Request, 
    control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    # if control_panel.trade_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove trade feed. Trade Engine is not Running.")
    
    await control_panel.disable_all_tradefeeds_trade_engine()

    resp = await _feeds_partial(request, control_panel)
    resp.headers["HX-Trigger"] = "feeds-changed"
    return resp

# ---- manual order submission ---
@router.post("/action/manual_order_request/submit", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_manual_order_new_order_submission(
    request: Request, 
    request_type: str = Form(...),       # always present
    # new_order fields
    symbol_name: str = Form(""),
    side: str = Form(""),
    qty: int | None = Form(None),
    order_type: str = Form(""),
    duration: str = Form(""),
    exec_instructions: str = Form(""),
    # modify_order / cancel_order / activate_order fields
    order_id: str = Form(""),
    # shared by new_order + modify_order, conditional on order_type
    limit_price: float | None = Form(None),
    stop_price: float | None = Form(None),    
    control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    
    try:
        request_details = {}
        req_type = request_type.upper()
        match req_type:
            case "NEW_ORDER": 
                if "order_info:orders:"+symbol_name not in control_panel.list_active_trade_symbols():
                    logger.warning(
                        "f[Control Panel] {symbol_name} is not in the registered trade feed. Abort manual order."
                        )
                    return
                
                request_details = {
                    "symbol_name": symbol_name,
                    "cl_order_id": "manual_cl_order_id_", # later amend a request_id str in trade engine
                    "order_type": order_type,
                    "duration": duration,
                    "side": side,
                    "qty": qty,
                    "is_manual": True,
                    #"scale_factor": # To be filled in Trade engine
                    "limit_price": limit_price if limit_price is not None else None,
                    "stop_price": stop_price if stop_price is not None else None,
                    "exec_instructions": exec_instructions if exec_instructions != "" else None
                    }
                
            case "MODIFY_ORDER":
                # !!! check order_id, implement later
                request_details = {
                    "order_id": order_id,
                    #"orig_cl_order_id": # to be filled in trade engine
                    "cl_order_id": "manual_cl_order_id_",
                     #"scale_factor":  # to be filled in trade engine
                    "qty": qty if qty is not None else None,
                    "limit_price": limit_price if limit_price is not None else None,
                    "stop_price": stop_price if stop_price is not None else None,
                    "duration": duration if duration is not None else None
    
                    }
            
            case "CANCEL_ORDER":
                request_details = {
                    "order_id": order_id,
                    #"orig_cl_order_id": # to be filled in trade engine
                    "cl_order_id": "manual_cl_order_id_",                
                    }            
                
            case "ACTIVATE_ORDER": 
                request_details = {
                    "order_id": order_id,
                     #"orig_cl_order_id": # to be filled in trade engine
                    "cl_order_id": "manual_cl_order_id_"
                    }
                
            case _:
                logger.warning("[Control Panel] Invalid request_type: {request_type}.")
                return 
    
        await control_panel.send_manual_order(req_type, request_details)
        logger.info(f"[Control Panel] Manual order of {request_type} sent!")
    except ValueError:
        logger.warning("[Control Panel] Failed to contruct request_details")
# ---- ----------------------- ---

@router.post("/action/cmd/start_trade_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_start_trade_engine(
    request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.start_trade_engine()
    
@router.post("/action/cmd/stop_trade_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_stop_trade_engine(
    request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.stop_trade_engine()

@router.post("/action/cmd/freeze_trade_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_freeze_trade_engine(
    request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.freeze_trade_engine()

@router.post("/action/cmd/unfreeze_trade_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_unfreeze_trade_engine(
        request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.unfreeze_trade_engine()

@router.post("/action/cmd/shutdown_trade_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_shutdown_trade_engine(
        request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.shutdown_trade_engine()

@router.post("/action/cmd/goflat", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_goflat(
        request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    # Send Command to redis DB here
    # Establish new connection and then send the go flat order
    # Doing so will automatically reset the conenction in the trade server, 
    # But the retry function the retry functions there should restart the service immediately

    # make this later-> publish to bus (Redis/Kafka): {"cmd":"GO_FLAT"}
    # check engine states -> then send    
    await control_panel.send_goflat_order()
    
    return templates.TemplateResponse(request, "partials/flash.html", {"msg": "GoFlat sent"})

@router.post("/action/cmd/cancelall", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_cancelall(
        request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.send_cancelall_order()

    return templates.TemplateResponse(request, "partials/flash.html", {"msg": "CancelAll sent"})


@router.post("/action/cmd/liquidateall", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_liquidateall(
        request: Request, symbols: str = Form(""),
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
        
    sym_list = [stream_name.split(":")[-1] 
                for stream_name in control_panel.list_active_trade_symbols()]
    
    sent_sym = []
    for s in [x.strip().upper() for x in symbols.split(",") if x.strip()]:
        if s in sym_list: 
            await control_panel.send_liquidateall_order(s)
            sent_sym.append(s)
            
    msg = f"LiquidateAll sent: {', '.join(sent_sym)}" if sent_sym else "Nothing sent — no matching symbols"
    return templates.TemplateResponse(request, "partials/flash.html", {"msg": msg})

# ----- Data Engine -----
@router.post("/action/cmd/start_data_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_start_data_engine(
    request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.start_data_engine()
    
@router.post("/action/cmd/stop_data_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_stop_data_engine(
    request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.stop_data_engine()

@router.post("/action/cmd/freeze_data_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_freeze_data_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.freeze_data_engine()

@router.post("/action/cmd/unfreeze_data_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_unfreeze_data_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.unfreeze_data_engine()

@router.post("/action/cmd/shutdown_data_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_shutdown_data_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.shutdown_data_engine()

@router.post("/action/datafeeds/add", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_datafeeds_add(
        request: Request, symbols: str = Form(""),
        control_panel: ControlPanel = Depends(get_control_panel)
    ):
    # if control_panel.data_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot add new data feed. Data Engine is not Running.")
    
    # if control_panel.monitor_engine_state is not EngineState.RUNNING:
    #    logger.warning("Cannot add new data feed. Monitor Engine is not Running.")

    # add both datafeed for monitor engine, and stream in data engine
    
    # Add symbols to in-process memory
    for s in [x.strip().upper() for x in symbols.split(",") if x.strip()]:
        # Check if the symbol is already in the list, if so, do nothing
        if "mkt_data:trade_tick:"+s not in control_panel.list_active_datafeeds():
            # Add to in-memory database 
            await control_panel.add_datafeed(s)
            
    # return updated feeds partial (HTMX swaps it in place)
    resp = await _feeds_partial(request, control_panel)
    resp.headers["HX-Trigger"] = "feeds-changed"
    return resp

@router.post("/action/datafeeds/remove", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_datafeeds_remove(
        request: Request, symbols: str = Form(""),
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    
    # if control_panel.data_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove data feed. Data Engine is not Running.")
    
    # if control_panel.monitor_engine_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove data feed. Monitor Engine is not Running.")

    # remove both datafeed for monitor engine, and stream in data engine

    for s in [x.strip().upper() for x in symbols.split(",") if x.strip()]:
        # Check if there are strategies currently using these symbols'        
        
        #if s in control_panel.list_active_datafeeds():
        #    print(f"'{s}' is currently in used. ")
        #    raise HTTPException(400, f"'{s} is currently in used.")
        if "mkt_data:trade_tick:"+s in control_panel.list_active_datafeeds():
            await control_panel.remove_datafeed(s)
        
    resp = await _feeds_partial(request, control_panel)
    resp.headers["HX-Trigger"] = "feeds-changed"
    return resp

@router.post("/action/datafeeds/remove_all", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_datafeeds_remove_all(
        request: Request, control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    # if control_panel.data_engine_cqg_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove data feed. Data Engine is not Running.")
    
    # if control_panel.monitor_engine_state is not EngineState.RUNNING:
    #    logger.warning("Cannot remove data feed. Monitor Engine is not Running.")

    # Check if there are strategies currently using these symbols'        
    #if len(control_panel.list_active_datafeeds()) != 0:
    #    raise HTTPException(400, "Some Data Feeds are still in-use.")

    await control_panel.remove_all_datafeeds()
    
    resp = await _feeds_partial(request, control_panel)
    resp.headers["HX-Trigger"] = "feeds-changed"
    return resp

# ----- Monitor Engine -----
## Choose the buffer parameter you want
## Choose what Stat you want
@router.post("/action/cmd/update_df_stat_config", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_update_df_stat_cfg_monitor_engine(
        request: Request,
        cal_ohlcv_bool: bool = Form(False),
        cal_moment_bool: bool = Form(False),
        cal_vwap_bool: bool = Form(False),
        cal_median_bool: bool = Form(False),
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:

    await control_panel.update_df_stat_cfg_monitor_engine({
        "cal_ohlcv": cal_ohlcv_bool,
        "cal_moment": cal_moment_bool,
        "cal_vwap": cal_vwap_bool,
        "cal_median": cal_median_bool,
    })
    
@router.post("/action/cmd/update_buffer_type", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_update_buffer_type_monitor_engine(
        request: Request,
        buffer_type: str = Form("SlidingWindowBuffer"),
        buf_size: str = Form("10.0"),
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    try:
        size: float | int = int(buf_size) if buffer_type == "RingBuffer" else float(buf_size)
    except ValueError:
        return
    await control_panel.update_buffer_type_monitor_engine(buffer_type, size)
    
@router.post("/action/cmd/update_wait_time", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_update_wait_time(
        wait_time: float = Form(...),
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.update_wait_time_monitor_engine(wait_time)
    
@router.post("/action/cmd/freeze_monitor_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_freeze_monitor_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.freeze_monitor_engine()

@router.post("/action/cmd/unfreeze_monitor_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_unfreeze_monitor_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.unfreeze_monitor_engine()

@router.post("/action/cmd/shutdown_monitor_engine", response_class=HTMLResponse, dependencies=[Depends(require_api_key)])
async def action_shutdown_monitor_engine(
        request: Request,
        control_panel: ControlPanel = Depends(get_control_panel)
    ) -> None:
    await control_panel.shutdown_monitor_engine()

# -------------------------------------------------------------
if __name__ == "__main__":
    app = create_app(cfg_path="tests/integration/fixtures/test_redis_channel.toml")
    uvicorn.run(app, host="0.0.0.0", port=8080)