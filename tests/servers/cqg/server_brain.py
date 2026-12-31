import asyncio
from enum import Enum
import functools
from collections import defaultdict, deque
from datetime import datetime
import time
import tomllib
import random
from typing import Any, Optional, Hashable
import logging
import uuid

from EC_API.ext.WebAPI.webapi_2_pb2 import ServerMsg, ClientMsg
from EC_API.ext.WebAPI.market_data_2_pb2 import MarketDataSubscription as MktDSub
from EC_API.ext.WebAPI.market_data_2_pb2 import MarketDataSubscriptionStatus as MktDSubStatus
from EC_API.ext.WebAPI.market_data_2_pb2 import Quote
from EC_API.ext.common.shared_1_pb2 import OrderStatus, TransactionStatus
from EC_API.ext.WebAPI.trade_routing_2_pb2 import TradeSubscription as TradeSub
from EC_API.ext.WebAPI.trade_routing_2_pb2 import TradeSubscriptionStatus as TradeSubSts
from EC_API.ext.WebAPI.order_2_pb2 import OrderRequest, Order
from EC_API.ext.WebAPI.order_2_pb2 import GoFlatStatus as GFltStatus
from EC_API.ext.WebAPI.user_session_2_pb2 import LogonResult as LgRes
from EC_API.ext.WebAPI.user_session_2_pb2 import RestoreOrJoinSessionResult as RstJoinSessRes
from EC_API.ext.WebAPI.user_session_2_pb2 import LoggedOff as LgOff
from EC_API.ext.WebAPI.webapi_2_pb2 import InformationReport as InfoRp
from EC_API.transport.routers import StreamRouter
from EC_API.utility.base import significand_exponent_to_decimal
from EC_API.utility.symbol_registry import SymbolRegistry
from EC_API.utility.error_handlers import toml_loader_error_handler
from EC_API.exceptions import (
    ConfigInputError, 
    ConfigFormatError, 
    DuplicateSymbolError,
    MaxSymbolsExceededError,
    MaxSubscribersExceededError,
    SymbolNotInRegistryError,
    UnknownSubscriptionError, 
    SubscriptionQueueMismatchError,
    # --- Server side Error
    ConnectionNotFoundError,
    OrderNotFoundError,
    AccountNotFoundError,
    UnknownOrderParaError,
    FunctionUnsupportedError,
    InvalidUserCredentialError,
    InvalidSessionParaError,
    InvalidSessionStateOpError
    )
from tests.unit.fixtures.server_msg_builders_CQG import (
    # --- Session + Metadatat
    build_logon_result_server_msg,
    build_logged_off_server_msg,
    build_restore_or_join_session_result_server_msg,
    build_ping_server_msg,
    build_pong_generic_server_msg,
    build_symbol_resolution_report_server_msg,
    # ---- meta data
    build_symbol_resolution_report_flexible_server_msg,
    validate_contract_metadata_params,
    # ---- market data
    build_market_data_subscription_statuses_server_msg,
    build_real_time_market_data_server_msg,
    build_real_time_market_data_flexible_quotes,
    # --- Trade
    build_trade_subscription_statuses_server_msg,
    build_trade_snapshot_completions_server_msg,
    build_order_statuses_server_msg,
    build_order_request_rejects_server_msg,
    build_order_request_acks_server_msg,
    build_go_flat_statuses_server_msg,
    build_order_statuses_flexible_server_msg,
    build_order_server_msg,
    build_position_statuses_server_msg,
    build_account_summary_statuses_server_msg
    )
from tests.servers.brains import ServerBrain
from tests.servers.tape import SourceTape, GBMTape

logger = logging.getLogger(__name__)

TAPE_MAP = {
    "GBM": GBMTape
    }

TAPE_FORMAT = {
    "GBM": {
        "seed": int, 
        "start_s": int,
        'scale': float,
        'mu': float,
        'sigma': float
        }
    }

class SessionState(Enum):
    NOT_LOGGED_ON = "not_logged_on"
    LOGGED_ON = "logged_on"
    LOGGED_OFF = "logged_off"

def client_msg_type(client_msg: ClientMsg) -> list[str]:
    return [fd.name for fd, val in client_msg.ListFields()]

def is_session_request(client_msg: ClientMsg) -> bool:
    if client_msg.HasField("logon") or\
       client_msg.HasField("restore_or_join_session") or\
       client_msg.HasField("logoff") or\
       client_msg.HasField("password_change") or\
       client_msg.HasField("obtain_demo_credentials") or\
       client_msg.HasField("user_session_state_request") or\
       client_msg.HasField("ping") or\
       client_msg.HasField("pong") or\
       client_msg.HasField("logon_routine_client") or\
       client_msg.HasField("password_change_routine_client") or\
       client_msg.HasField("set_collapsing_level_request"): return True
    return False

def is_info_request(client_msg: ClientMsg) -> bool:
    return len(client_msg.information_requests) > 0 

def is_mkt_data_sub_sts_success(mkt_data_sub_sts: MktDSubStatus) -> bool:
    return mkt_data_sub_sts.status_code == MktDSubStatus.StatusCode.STATUS_CODE_SUCCESS

def is_mkt_data_sub_trade_tick_msg(mkt_data_sub: MktDSub) -> bool:
    return mkt_data_sub.level == MktDSub.Level.LEVEL_TRADES

def is_mkt_data_sub_unsub_msg(mkt_data_sub: MktDSub) -> bool:
    return mkt_data_sub.level == MktDSub.Level.LEVEL_NONE

def is_mkt_data_sub_sts_trade_tick_msg(mkt_data_sub_sts: MktDSubStatus) -> bool:
    return mkt_data_sub_sts.level == MktDSub.Level.LEVEL_TRADES

def is_mkt_data_sub_sts_unsub_msg(mkt_data_sub_sts: MktDSubStatus) -> bool:
    return mkt_data_sub_sts.level == MktDSub.Level.LEVEL_NONE

def is_trade_sub_unsub_msg(trade_sub: TradeSub) -> bool:
    return trade_sub.subscribe == False

def is_trade_sub_sts_success(trade_sub_sts: TradeSubSts) -> bool:
    return trade_sub_sts.status_code == TradeSubSts.StatusCode.STATUS_CODE_SUCCESS


def parse_client_order_request(client_msg: ClientMsg) -> list[dict[str, Any]]:
    res = []
    for request in client_msg.order_requests:
        if request.HasField("new_order"):
            res.append({
                "request_type": "new_order",
                "request_id": request.request_id,
                "account_id": request.new_order.order.account_id,
                "contract_id": request.new_order.order.contract_id,
                "cl_order_id": request.new_order.order.cl_order_id,
                "side": request.new_order.order.side,
                "order_type": request.new_order.order.order_type,
                "duration": request.new_order.order.duration,
                "scaled_limit_price": request.new_order.order.scaled_limit_price\
                    if request.new_order.order.HasField("scaled_limit_price") else None,
                "scaled_stop_price": request.new_order.order.scaled_stop_price\
                    if request.new_order.order.HasField("scaled_stop_price") else None,
                "qty": int(significand_exponent_to_decimal(
                            request.new_order.order.qty.significand,
                            request.new_order.order.qty.exponent
                        ))
             })
            
        if request.HasField("modify_order"):
            res.append({
                "request_type": "modify_order",
                "request_id": request.request_id,
                "order_id": request.modify_order.order_id,
                "account_id": request.modify_order.account_id,
                "orig_cl_order_id": request.modify_order.orig_cl_order_id,
                "cl_order_id": request.modify_order.cl_order_id,
                "qty": int(significand_exponent_to_decimal(
                    request.modify_order.qty.significand,
                    request.modify_order.qty.exponent
                    )),
                "duration": request.modify_order.duration\
                    if request.modify_order.HasField("duration") else None,
                "scaled_limit_price": request.modify_order.scaled_limit_price\
                    if request.modify_order.HasField("scaled_limit_price") else None,
                "scaled_stop_price": request.modify_order.scaled_stop_price\
                        if request.modify_order.HasField("scaled_stop_price") else None,
                #"good_thru_date"
            })
                
        if request.HasField("cancel_order"):
            res.append({
                "request_type": "cancel_order",
                "request_id": request.request_id,
                "order_id": request.cancel_order.order_id,
                "account_id": request.cancel_order.account_id,
                "orig_cl_order_id": request.cancel_order.orig_cl_order_id,
                "cl_order_id": request.cancel_order.cl_order_id,
            })
            
        if request.HasField("cancel_all_orders"):  
            res.append({
                "request_type": "cancel_all_orders",
                "request_id": request.request_id,
                "cl_order_id": request.cancel_all_orders.cl_order_id,
                "account_ids": [account_order_filter.account_id \
                    for account_order_filter in request.cancel_all_orders.account_order_filters]
            })
            
        if request.HasField("liquidate_all"):
            res.append({
                "request_type": "liquidate_all",
                "request_id": request.request_id,
                "account_ids": [account_position_filter.account_id \
                    for account_position_filter in request.liquidate_all.account_position_filters]
            })
            
        if request.HasField("go_flat"):
            res.append({
                "request_type": "go_flat",
                "request_id": request.request_id,
                "account_ids": request.go_flat.account_ids
            })
            
        if request.HasField("suspend_order"):
            res.append({
                "request_type": "suspend_order",
                "request_id": request.request_id,
            })
        
        if request.HasField("activate_order"):
            res.append({
                "request_type": "activate_order",
                "request_id": request.request_id,
            })
            
    return res

class FakeServerBrainCQG(ServerBrain):
    def __init__(self):
        # --- Settings        
        self.pong_delay: float = 2.0
        self.wait_interval: float = 0.5
        
        # symbol management
        self.symbol_registry: SymbolRegistry = SymbolRegistry()
        #self.trade_symbol_registry: SymbolRegistry = SymbolRegistry()
        self._latest_contract_id: int = 0
        
        # ----- Session and Crendential management ----
        self._allowed_account_credentials: dict[str, dict[str, dict[str, Any]]] = {"data": dict(), "trade": dict()} # {"data": {"user_a": {}}, "trade": {...}}
        self.account_session_state: dict[Hashable, SessionState] = dict() # conn -> State
        
        self.session_token_registry: dict[str, dict[str, Any]] = dict() # uuid -> {"account_id":..., "conn":conn, "user_name":..., "basetime":...}
        self.session_conn_lookup: dict[Hashable, str] = dict() # conn -> uuid
        
        self._restore_wait_time_min: int = 5 # minutes
        
        # ---- Metadata
        self.contract_metadata: dict[str, dict[str, Any]] = dict()
        
        # ----- Data Server -----
        self._vol_rng: random.Random = random.Random(1001)

        self.data_stream_router: StreamRouter = StreamRouter() # tick data
        self.tape_registry: dict[int, SourceTape] = defaultdict(SourceTape)

        self._data_producers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task) # for data production
        
        # ----- Trade Server -----
        self.trade_stream_router: StreamRouter = StreamRouter(max_sub_size=1)
        self._trade_matchers_registry: dict[str, asyncio.Task] = defaultdict(asyncio.Task) # for trade matching
        
        self._trade_subscriptions: dict[Hashable, dict[int, dict[str: set]]] = dict() #conn-> {sub_id: {"scopes": set(...), "account_ids": set(...)}}
        self._account_registry: set[str] = set()

        self._chain_order_registry: dict[str, list[str]] = defaultdict(list) # chain_order_id -> [order_id, ...]
        self._order_registry: dict[str, str, dict[str, Any]] = defaultdict(dict) # order_id -> order_record
        self._account_order_registry: dict[str, set[str]] = defaultdict(set) # accoount_id -> set(order_id)
        self._account_position_registry: dict[str, dict[str, int]] =  defaultdict(lambda: defaultdict(int)) # account_id -> {symbol_name: qty}
        
        self._order_pool_registry: dict[str, deque[tuple[Hashable, str, dict[str, Any]]]] = defaultdict(deque) # symbol_name:\->queue[(conn, symbol_name, client_msg)]
        
        self._latest_order_id_int: int = 0
        self._latest_trans_id_int: int = 0
        
        # !!! New Data structure for queue processing: Two Heap implementation
        # Falls-bucket, max-heap by threshold
        # Rises-bucket, min-heap by threshold
        # TwoHeap class to handle this
        # rework the call pattern for modify to maintain some kind of heap ordering
        # !!! separate hanlding for request_type and order_type
        
        # ----- CQG message param -----
        self._mid: int = 0

    def mid(self) -> int: # message id
        self._mid += 1
        if self._mid > 2_000_000_000:  # Hard limit set by CQG
            self._mid = 1
        return self._mid
    
    def latest_contract_id(self) -> int:
        return self._latest_contract_id
    
    def next_trans_id_int(self) -> int:
        self._latest_trans_id_int += 1
        return self._latest_trans_id_int
    
    def next_order_id_int(self) -> int:
        self._latest_order_id_int += 1
        return self._latest_order_id_int
    
    def next_volume(self, alpha: float, beta: float) -> int:
        return max(1, round(self._vol_rng.gammavariate(alpha, beta)))
    
    #-------- Configs
    def load_toml(self, path: str) -> None:
        # This server omit the symbol resolution of translating 
        # variety of symbols to the generic one. We assume the user
        # subscribe to the exact match of symbol
        with toml_loader_error_handler(ConfigInputError, ConfigFormatError):
            with open(path, mode="rb") as f:
                para = tomllib.load(f)
                # -----------Load metadata related configs --------------------
                for contract_name in para["contract_metadata"]:
                    try:
                        validate_contract_metadata_params(para["contract_metadata"][contract_name])
                    except (ValueError, TypeError) as e:
                        raise ConfigFormatError(f"contract_metadata.{contract_name}: {e}") from e
                
                    self.contract_metadata[contract_name] = para["contract_metadata"][contract_name]

                # ----------- Load Tape and Symbol related configs ------------
                if para.get("allowed_symbols") is None :
                    raise ConfigInputError("The field 'allowed_sybols' is missing.")
                
                for symbol in para["allowed_symbols"]:
                    if "tape_type" not in para["allowed_symbols"][symbol]:
                        raise ConfigInputError(f"The field 'tape_type' is missing in {symbol}.")
                        
                    tape_type = para["allowed_symbols"][symbol]["tape_type"] 
                    if (tape_type not in TAPE_MAP.keys() or 
                        tape_type not in TAPE_FORMAT.keys()):
                        raise ConfigFormatError(
                            f"'{para['allowed_symbols'][symbol]['tape_type']}' is not an allowed type of tape."
                            )
                        
                    tape_param = dict()
                    for field in TAPE_FORMAT[tape_type].keys():                        
                        if field not in para["allowed_symbols"][symbol].keys():
                            raise ConfigFormatError(f"Field: {field} is missing in the config file.")
                            
                        if not isinstance(para["allowed_symbols"][symbol][field], TAPE_FORMAT[tape_type][field]):
                            raise TypeError(f"Field: {field} has to be of type: {TAPE_FORMAT[field]}.")
                            
                        tape_param[field] = para["allowed_symbols"][symbol][field]
                        
                    contract_id = para["contract_metadata"][symbol]["contract_id"]
                    self.register_symbol_and_tape(symbol, tape_type, tape_param, contract_id)
                    
                # ----------- Load account related configs --------------------
                required_crendential_fields: list[tuple[str, Any]] = [
                    ("user_name", str), ("password", str), 
                    ("account_id", int), ("private_label",str)
                    ]
                if para.get("allowed_trade_crendential"):
                    for user_name in para["allowed_trade_crendential"]:
                        for field_name, field_type in required_crendential_fields:
                            if field_name not in para["allowed_trade_crendential"][user_name].keys():
                                raise ConfigFormatError(
                                    f"Field: {field_name} is missing in crendential setting"
                                    )
                                
                            if not isinstance(para["allowed_trade_crendential"][user_name][field_name], field_type):
                                raise TypeError(
                                    f"{field_name}'s type need to be {str(field_type)}."
                                    )
                                
                        self._allowed_account_credentials["trade"][user_name] = para["allowed_trade_crendential"][user_name]
                        
                        account_id = self._allowed_account_credentials["trade"][user_name]["account_id"]
                        self._account_registry.add(account_id)
                else:
                    logger.info("No trade crendential is loaded.")
                    
                if para.get("allowed_data_crendential"):
                    for user_name in para["allowed_data_crendential"]:
                        for field_name, field_type in required_crendential_fields:
                            if field_name not in para["allowed_data_crendential"][user_name].keys():
                                raise ConfigFormatError(
                                    f"Field: {field_name} is missing in crendential setting"
                                    )
                                
                            if not isinstance(para["allowed_data_crendential"][user_name][field_name], field_type):
                                raise TypeError(
                                    f"{field_name}'s type need to be {str(field_type)}."
                                    )
                        self._allowed_account_credentials["data"][user_name] = para["allowed_data_crendential"][user_name]
                else:
                    logger.info("No data crendential is loaded.")

                    
    # ================ Exchange's Tasks ================
    def register_symbol_and_tape(
            self, symbol_name: str, 
            tape_type: str, 
            tape_param: dict[str, Any],
            contract_id: int
        ) -> None:
        # Init for symbol related tasks and setup
        try:
            # Setup bookkeeping
            self.symbol_registry.add_symbol(symbol_name, contract_id)
            self.symbol_registry.add_metadata(symbol_name, self.contract_metadata[symbol_name])
            
            self.tape_registry[contract_id] = TAPE_MAP[tape_type](**tape_param)
            
            # Spawn data production loops
            self._data_producers_registry[symbol_name] = asyncio.create_task(
                self._symbol_data_producer_loop(contract_id)
                )
            self._data_producers_registry[symbol_name].add_done_callback(
                functools.partial(self.on_stream_task_done, symbol_name)
                )
            # Spawn data consumer loops for trade matcher tasks to listen to 
            self._order_pool_registry[symbol_name] = deque()
            self._trade_matchers_registry[symbol_name] = asyncio.create_task(
                self._matcher_loop(symbol_name) 
                )
            logger.info(f"Symbol: {symbol_name}'s data production loop created")
            #self._latest_contract_id +=1
            
        except DuplicateSymbolError as e:
            logger.warning(str(e))
            
    def cleanup_brain_tasks(self):
        for task in self._data_producers_registry.values():
            task.cancel()
            
        for task in self._trade_matchers_registry.values():
            task.cancel()
            
    # ==================================
    # ========== Data Related ==========
    def market_data_subscription_handle(
            self, mkt_data_sub: MktDSub, 
            data_stream_registry: dict[str, asyncio.Task],
            conn: Hashable
            ) -> ServerMsg:
        
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )
            # unregistered contract_id
            symbol_name = self.symbol_registry.get_symbol_name(
                mkt_data_sub.contract_id
                )
            
            # unsupported server level
            if not (is_mkt_data_sub_trade_tick_msg(mkt_data_sub) or\
                    is_mkt_data_sub_unsub_msg(mkt_data_sub)):
                raise FunctionUnsupportedError(
                    f"The subscription level: {mkt_data_sub.level} is not yet implemented in the server."
                    )
                
            # Duplicate sub
            if is_mkt_data_sub_trade_tick_msg(mkt_data_sub):
                if symbol_name in data_stream_registry.keys():
                    raise DuplicateSymbolError(
                        f"{symbol_name} is already subscribed"
                        )
                    
                # router reached max subscribers
                if self.data_stream_router.is_max_subscriber_reached(symbol_name):
                    raise MaxSubscribersExceededError(
                        f"Maximum Subscribers for symbol: {symbol_name} is reached."
                        )
            
            # invalid unsub for contract never subscribe to
            if is_mkt_data_sub_unsub_msg(mkt_data_sub):
                if symbol_name not in data_stream_registry.keys():
                    raise SymbolNotInRegistryError(
                        f"{symbol_name} is not subscribed."
                        )                            
            
            return build_market_data_subscription_statuses_server_msg(
                ServerMsg(),
                contract_id = mkt_data_sub.contract_id,
                level =  mkt_data_sub.level,
                res = MktDSubStatus.StatusCode.STATUS_CODE_SUCCESS
                )
            
        except (SymbolNotInRegistryError, DuplicateSymbolError) as e:
            logger.warning(str(e))
            return build_market_data_subscription_statuses_server_msg(
                ServerMsg(),
                contract_id = mkt_data_sub.contract_id,
                level =  mkt_data_sub.level,
                res = MktDSubStatus.StatusCode.STATUS_CODE_INVALID_PARAMS
                )
        
        except FunctionUnsupportedError as e:
            logger.warning(str(e))
            return build_market_data_subscription_statuses_server_msg(
                ServerMsg(),
                contract_id = mkt_data_sub.contract_id,
                level =  mkt_data_sub.level,
                res = MktDSubStatus.StatusCode.STATUS_CODE_NOT_SUPPORTED
                )
        
        except MaxSubscribersExceededError as e:
            logger.warning(str(e))
            return build_market_data_subscription_statuses_server_msg(
                ServerMsg(),
                contract_id = mkt_data_sub.contract_id,
                level =  mkt_data_sub.level,
                res = MktDSubStatus.StatusCode.STATUS_CODE_ACCESS_DENIED
                )
        
        except InvalidSessionStateOpError as e:
            logger.warning(str(e))
            return  build_market_data_subscription_statuses_server_msg(
                ServerMsg(),
                contract_id = mkt_data_sub.contract_id,
                level =  mkt_data_sub.level,
                res = MktDSubStatus.StatusCode.STATUS_CODE_FAILURE
                )
    
    def spawn_mkt_data_stream(
            self, symbol_name:int,
            out_queue: asyncio.Queue
        ) -> Optional[tuple[asyncio.Queue|None, asyncio.Task|None]]:
        # allow Exchange object to call this function and create a data_stream 
        # per connection. producer queue and task for the server
        
        try:
            stream_queue = self.data_stream_router.subscribe(symbol_name)
            stream_task = asyncio.create_task(
                self._mkt_data_stream_loop(symbol_name, stream_queue, out_queue)
                )
            return stream_queue, stream_task 

        except (MaxSubscribersExceededError, MaxSymbolsExceededError) as e:
            logger.warning(str(e))
            return None, None
        
    def on_stream_task_done(self, symbol_name: str, task: asyncio.Task) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("stream task for %s died: %r", symbol_name, exc)

    async def _symbol_data_producer_loop(self, contract_id: int) -> None:
        # produce data, publish to the stream router
        try:
            symbol_name = self.symbol_registry.get_symbol_name(contract_id)
            for tick in self.tape_registry[contract_id].replay():    
                #logger.debug(f"contract_id: {contract_id}, tick:{tick}")
                
                await self.data_stream_router.publish(symbol_name, tick)    
                await asyncio.sleep(self.wait_interval)
        except SymbolNotInRegistryError as e:
            logger.warning(str(e))
        except TimeoutError as e:
            logger.warning(str(e))
            
    async def _mkt_data_stream_loop(
            self, symbol_name: str, 
            stream_queue: asyncio.Queue, # assumed to be a unique queue from the stream router
            out_queue: asyncio.Queue
        ) -> None:
        
        try:
            # the streaming data to a client, one loop per connection
            contract_id = self.symbol_registry.get_contract_ids(symbol_name)
            scale = self.tape_registry[contract_id].scale

            prev_price: int = 0
            while True:
                price = await stream_queue.get()
                
                parsed_tick: ServerMsg = self._parse_tick_to_server_msg(
                    contract_id, price, prev_price, scale
                    )
                #logger.debug(f"symbol_name:{symbol_name}: parsed_tick:{parsed_tick}")
                await out_queue.put(parsed_tick)
                prev_price = price
                
        except SymbolNotInRegistryError as e:
            logger.warning(str(e))
            
        except asyncio.QueueShutDown:
            pass
        
        finally:
            try:
                self.data_stream_router.unsubscribe(symbol_name, stream_queue)
                
                exit_msg = build_market_data_subscription_statuses_server_msg(
                    ServerMsg(),
                    contract_id,
                    level = MktDSub.Level.LEVEL_NONE,
                    res = MktDSubStatus.StatusCode.STATUS_CODE_SUCCESS
                    )
                await out_queue.put(exit_msg)
                
                
            except (UnknownSubscriptionError, SubscriptionQueueMismatchError) as e:
                logger.warning(str(e))
                
    def _parse_tick_to_server_msg(self, contract_id: int, price:int, prev_price, scale:float) -> ServerMsg:
        # None of the market data is snapshots, we aim to simulate one quote per server_msg only
        # ---------------------------------------------------
        # Here, we make the assumption that we are only parsing somple trade quotes
        # In RealTimeMarketData, we ignored the fields of:
        #   corrections, collapsing_level, detailed_dom, requests_for_quotation, 
        #   market_values
        # In Quote, we ignored the fields of:
        #   scaled_source_price, price_yield, indicators, sales_condition, 
        #   trade_attributes, scaled_currency_rate_price, scaled_premium.
        # For DOM level of granularity, a seperate parser and setup are needed 
        timestamp = int(datetime.now().timestamp())
        quote_params = [
            {"q_type": Quote.Type.TYPE_TRADE,
             "scaled_price": price,
             "quote_utc_time": timestamp,
             "volume": self.next_volume(2,2.5),
             #"indicators": list[int] | None = None,
             "sales_condition": Quote.SalesCondition.SALES_CONDITION_BUY_SIDE_AGGRESSOR if price > prev_price\
                                else Quote.SalesCondition.SALES_CONDITION_SELL_SIDE_AGGRESSOR
             }
            ]
        
        server_msg = build_real_time_market_data_flexible_quotes(
            ServerMsg(), contract_id, quote_params,
            correct_price_scale = self.contract_metadata[
                self.symbol_registry.get_symbol_name(contract_id)
                ]["correct_price_scale"]
            )
        return server_msg
    
    # ==================================
    # ========= Trade Related ==========
    def trade_subscription_handle(self, conn: Hashable, trade_sub: TradeSub) -> ServerMsg:
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )

            for account_id in trade_sub.account_ids:
                if account_id not in self._account_registry:
                    raise AccountNotFoundError(f"Account ID: {account_id} not found.")

            sub_id = trade_sub.id
            if not is_trade_sub_unsub_msg(trade_sub): # Subscription path
                entry = self._trade_subscriptions.setdefault(conn, {}).setdefault(
                    sub_id, {"sub_scopes": set(), "account_ids": set()}
                )
                entry["sub_scopes"].update(trade_sub.subscription_scopes)
                entry["account_ids"].update(trade_sub.account_ids)                                    
            else:
                self._trade_subscriptions.get(conn, {}).pop(sub_id, None)
                    
            server_msg = build_trade_subscription_statuses_server_msg(
                    ServerMsg(),
                    res = TradeSubSts.StatusCode.STATUS_CODE_SUCCESS,
                    sub_id = trade_sub.id
                )
            if not trade_sub.skip_orders_snapshot:
                server_msg = build_trade_snapshot_completions_server_msg(
                    server_msg, sub_id=trade_sub.id)
            return server_msg      
        
        #return build_trade_subscription_statuses_server_msg(
            #        ServerMsg(),
            #        res = TradeSubSts.StatusCode.STATUS_CODE_SUCCESS,
            #        sub_id = trade_sub.id
            #    )
                
        except (AccountNotFoundError, ConnectionNotFoundError, InvalidSessionStateOpError) as e:
             logger.warning(str(e))
             return build_trade_subscription_statuses_server_msg(
                    ServerMsg(),
                    res = TradeSubSts.StatusCode.STATUS_CODE_INVALID_PUBLICATION_ID,
                    sub_id = trade_sub.id
                )
         
    async def order_request_handle(
            self, conn: Hashable, order_record: dict[str, Any]
        ) -> None:
        try:                 
            match order_record['request_type']:
                case "new_order": 
                    symbol_name = self.symbol_registry.get_symbol_name(order_record["contract_id"])
                    await self.add_new_order(conn, symbol_name, order_record)
                    
                case "modify_order":
                    await self.modify_order(conn, order_record)
    
                case "cancel_order":
                    await self.cancel_order(conn, order_record)
                    
                case "cancel_all_orders":
                    await self.cancel_all_orders(conn, order_record)
                        
                case "liquidate_all":
                    for account_id in order_record["account_ids"]:
                        self.liquidate_all(conn, account_id, order_record)
                
                case "go_flat":
                    for account_id in order_record["account_ids"]:
                        await self.go_flat(conn, account_id, order_record)
                    
                case "suspend_order":...
                
                case "activate_order":...
                
                case _:
                    raise UnknownOrderParaError(
                        f"Invalid request type: {order_record['request_type']}."
                        )
        except (SymbolNotInRegistryError, UnknownOrderParaError) as e:
            logger.warning(str(e))
            

    def spawn_trade_update_loop(
            self, conn: str, out_queue: asyncio.Queue
        ) -> tuple[asyncio.Queue, asyncio.Task]:
        try: 
            trade_update_queue = self.trade_stream_router.subscribe(conn)
            
            # one matcher task per symbol          
            trade_update_task = asyncio.create_task(
                self._trade_update_loop(conn, trade_update_queue, out_queue)
                )
            return trade_update_queue, trade_update_task
            
        except (MaxSymbolsExceededError, MaxSubscribersExceededError) as e:
            logger.warning(str(e))
            return None, None
                
    def _sub_ids_for_scope(
            self, conn: Hashable, account_id: str, 
            scope: TradeSub.SubscriptionScope
        ) -> list[int]:
        return [sid for sid, info in self._trade_subscriptions.get(conn, {}).items()
                if scope in info["sub_scopes"] and account_id in info["account_ids"]]

    async def _trade_update_loop(
            self, conn: Hashable, 
            trade_update_queue: asyncio.Queue, # assumed to be a unique queue from the stream router
            out_queue: asyncio.Queue
        ) -> None:
        try: 
            while True:
                trade_update = await trade_update_queue.get()
                await out_queue.put(trade_update)
        finally:
            self.trade_stream_router.unsubscribe(conn, trade_update_queue) 

    
    async def _matcher_loop(self, symbol_name: str):
        try:
            stream_queue = self.data_stream_router.subscribe(symbol_name)
            order_queue = self._order_pool_registry[symbol_name]
            
            while True:
                cur_tick: int = await stream_queue.get()
                
                # matching order.
                n: int = len(order_queue)
                logger.debug(f"matcher_loop order_queue id={id(order_queue)} length: {n}")
                for _ in range(n):
                    conn, symbol_name, order_record = order_queue.pop()
                    logger.debug(f"new order_record in the matcher loop: {order_record}")
                    if order_record["tombstone"]:
                        # Delete tombstoned entries from the order pool
                        cancel_result_msg = self._ack(conn,
                            order_record, TransactionStatus.ACK_CANCEL
                            )
                        await self.trade_stream_router.publish(
                                conn, cancel_result_msg
                            )
                        del self._order_registry[order_record["order_id"]]
                        continue 
                    
                    if self._is_marketable(order_record, cur_tick) and not order_record["tombstone"]:
                        if order_record["order_type"] == Order.OrderType.ORDER_TYPE_STL:
                            await self.stl_order_handle(
                                conn, order_queue, order_record, cur_tick
                                )
                            
                        else:
                            trade_result_msg = await self._fill(
                                conn, order_record, cur_tick
                                )
                            await self.trade_stream_router.publish(conn, trade_result_msg)
                            logger.debug(f"[Mock Exchange] filled trade_result_msg: {trade_result_msg}")

                    else: # reinsert back into the waiting queue
                        order_queue.appendleft((conn, symbol_name, order_record))
                        logger.debug(f"Not match, reinsert order_record: {order_record}")
                        
        except (MaxSymbolsExceededError, MaxSubscribersExceededError) as e:
            logger.warning(str(e))
        except Exception:
            logger.exception("matcher_loop crashed")
            
    # --------- Trade Logic and CQG Msg generation           
    def _is_marketable(self, order_record: dict[str, Any], cur_tick: int) -> bool:
        # check if the sitting order is triggered 
        match order_record["order_type"]:
            case Order.OrderType.ORDER_TYPE_LMT:
                if order_record["side"] == Order.Side.SIDE_BUY:
                    logger.debug("LMT branch, Buy")
                    if cur_tick > order_record["scaled_limit_price"]:
                        return False
                elif order_record["side"] == Order.Side.SIDE_SELL:
                    logger.debug("LMT branch, Sell")
                    if cur_tick < order_record["scaled_limit_price"]:
                        return False

            case Order.OrderType.ORDER_TYPE_STP:
                if order_record["side"] == Order.Side.SIDE_BUY:
                    logger.debug("STP branch, Buy")
                    if cur_tick < order_record["scaled_stop_price"]:
                        return False
                elif order_record["side"] == Order.Side.SIDE_SELL:
                    logger.debug("STP branch, Sell")
                    if cur_tick > order_record["scaled_limit_price"]:
                        return False
            case Order.OrderType.ORDER_TYPE_STL: # once this is triggered, special path
                if order_record["side"] == Order.Side.SIDE_BUY:
                    logger.debug("STL branch, Buy")
                    if cur_tick < order_record["scaled_stop_price"]:
                        return False
                elif order_record["side"] == Order.Side.SIDE_SELL:
                    logger.debug("STL branch, Sell")
                    if cur_tick > order_record["scaled_stop_price"]:
                        return False
            case _: # MKT order
                logger.debug("MKT branch, Buy or Sell")
                pass
        return True
    
    def _ack(
            self, conn: Hashable, 
            order_record: dict[str, Any], 
            event_type: TransactionStatus.Status
        ) -> ServerMsg:
        # ---- ack or reject ----
        # Find orders in the registry
        chain_order_id = self._order_registry[order_record["order_id"]][2]["chain_order_id"]
        transaction_params = self._order_registry[order_record["order_id"]][2]["transaction_statuses"]
        
        # add transaction status to the real order record.
        transaction_params.append(
            {"status": event_type,
            "trans_id": self._latest_trans_id_int,
            "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                if order_record.get("trans_utc_timestamp") is not None \
                    else datetime.now(),
            "cl_order_id": order_record["cl_order_id"],
            "fill_qty": 0,
             "scaled_fill_price": None} 
            )
        self.next_trans_id_int()

        order_sub_ids = self._sub_ids_for_scope(
            conn, order_record["account_id"], TradeSub.SubscriptionScope.SUBSCRIPTION_SCOPE_ORDERS
        )
        
        order_stub = build_order_server_msg(
            cl_order_id=order_record["cl_order_id"],
            account_id=order_record["account_id"],
            contract_id=order_record["contract_id"],
            side=order_record.get("side"),
            order_type=order_record["order_type"],
            duration=order_record["duration"],
            qty=order_record.get("qty"),
            scaled_limit_price=order_record.get("scaled_limit_price"),
            scaled_stop_price=order_record.get("scaled_stop_price"),
            ) #if event_type == TransactionStatus.Status.ACK_PLACE else None
        
        return build_order_statuses_flexible_server_msg(
            ServerMsg(),
            sub_ids = order_sub_ids,
            order_id = order_record["order_id"],
            chain_order_id = chain_order_id,
            account_id = order_record["account_id"],
            fill_cnt = 0,
            scaled_avg_fill_price = None,
            qty = None,
            transaction_params = transaction_params,
            order = order_stub
        )
    
    def _reject(
            self, request_id, event_type: TransactionStatus.Status
        ) -> ServerMsg:       
        # For order reject specifically
        return build_order_request_rejects_server_msg(
            ServerMsg(), request_id = request_id
            )
    
    async def _fill(
            self, conn:Hashable, order_record: dict[str, Any], cur_tick: int
        ) -> ServerMsg:
        # Used For Successful fill for: NEW_ORDER, GO_FLAT
        # Only called in the _matcher_loop
        # we assume there is only one fill_cnt as we omitted slippage
        try:
            chain_order_id = self._order_registry[order_record["order_id"]][2]["chain_order_id"]
            transaction_params = self._order_registry[order_record["order_id"]][2]["transaction_statuses"]
    
            match order_record["order_type"]:
                case Order.OrderType.ORDER_TYPE_LMT:
                    price: int = order_record["scaled_limit_price"]
                case  Order.OrderType.ORDER_TYPE_STP:
                    price: int = cur_tick
                case Order.OrderType.ORDER_TYPE_MKT:
                    price: int = cur_tick  # FILL the entire order at cur_tick price
                case _:
                    raise UnknownOrderParaError(
                        f"Invalid order_type for a fill: {order_record['order_type']}" 
                       )        
                    
            transaction_params.append({
                    "status": TransactionStatus.FILL,
                    "trans_id": self._latest_trans_id_int,
                    "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                        if order_record.get("trans_utc_timestamp") is not None \
                            else datetime.now(),
                    "cl_order_id": order_record["cl_order_id"],
                    "fill_qty": order_record["qty"],
                     "scaled_fill_price": price
                    })
            self.next_trans_id_int()
                    
            # ---- bookkeeping. Position tracking ----
            account_id = order_record["account_id"]
            symbol_name = self.symbol_registry.get_symbol_name(order_record["contract_id"])
    
            delta = order_record['qty'] if order_record['side'] == Order.Side.SIDE_BUY else -order_record['qty']
            
            # Change account position 
            self._account_position_registry[account_id][symbol_name] += delta
                                
            if order_record["request_type"] == "go_flat":
                trade_result = build_go_flat_statuses_server_msg(
                    ServerMsg(),
                    res = GFltStatus.StatusCode.STATUS_CODE_COMPLETED,
                    request_id = self.mid(),
                    account_id = order_record["account_id"]
                    )
            else:
                order_sub_ids = self._sub_ids_for_scope(
                    conn, order_record["account_id"], TradeSub.SubscriptionScope.SUBSCRIPTION_SCOPE_ORDERS
                )
                
                order_stub = build_order_server_msg(
                    cl_order_id=order_record["cl_order_id"],
                    account_id=order_record["account_id"],
                    contract_id=order_record["contract_id"],
                    side=order_record.get("side"),
                    order_type=order_record["order_type"],
                    duration=order_record["duration"],
                    qty=order_record.get("qty"),
                    scaled_limit_price=order_record.get("scaled_limit_price"),
                    scaled_stop_price=order_record.get("scaled_stop_price"),
                    )
                # Package and build the server Msg for Order Statuses
                trade_result = build_order_statuses_flexible_server_msg(
                    ServerMsg(),
                    sub_ids = order_sub_ids,
                    order_id = order_record["order_id"],
                    chain_order_id = chain_order_id,
                    account_id = order_record["account_id"],
                    fill_cnt = 1,
                    scaled_avg_fill_price = price,
                    qty = abs(order_record['qty']),
                    transaction_params = transaction_params,
                    order = order_stub
                    )
                
                # -- Check for position Status subscope
                pos_sub_ids = self._sub_ids_for_scope(
                    conn, order_record["account_id"], TradeSub.SubscriptionScope.SUBSCRIPTION_SCOPE_POSITIONS
                )
                if pos_sub_ids:
                    trade_result = build_position_statuses_server_msg(
                        trade_result,
                        subscription_ids=pos_sub_ids,
                        contract_id=order_record["contract_id"],
                        account_id=account_id,
                        qty=self._account_position_registry[account_id][symbol_name],
                    )
                # --- Check for account summary, currently returning a dummy message.    
                acct_sub_ids = self._sub_ids_for_scope(
                    conn, order_record["account_id"], TradeSub.SubscriptionScope.SUBSCRIPTION_SCOPE_ACCOUNT_SUMMARY
                )
                if acct_sub_ids:
                    trade_result = build_account_summary_statuses_server_msg(
                        trade_result,
                        account_id=account_id,
                        purchasing_power=1_000_000,  # dummy, no real tracking yet
                    )
                logger.debug(f"filled trade_result:{trade_result}")
            return trade_result
        except UnknownOrderParaError as e:
            logger.warning(str(e))
            
    async def stl_order_handle(
            self, conn: Hashable,
            order_queue: deque[tuple[Hashable, str, dict[str, Any]]], 
            order_record: dict[str, Any], cur_tick: int
        ) -> None:
        # only called when STP is triggered in a STL order
        
        # the order is now a LMT order
        order_record["order_type"] = Order.OrderType.ORDER_TYPE_LMT
        
        if order_record["side"] not in (Order.Side.SIDE_BUY, Order.Side.SIDE_SELL):
            logger.warning(f"Side: {order_record['side']} is not a valid side.")
            return 
        
        # Check if we have an immediate fill
        if order_record["side"] == Order.Side.SIDE_BUY:
            if cur_tick > order_record["scaled_limit_price"]:
                # no immediate fill. reinsert LMT order back into the queue
                order_queue.appendleft(order_record)
                return 
            
        elif order_record["side"] == Order.Side.SIDE_SELL:
            if cur_tick < order_record["scaled_limit_price"]:
                order_queue.appendleft(order_record)
                return            
            
        trade_result = await self._fill(conn, order_record, cur_tick)
        await self.trade_stream_router.publish(conn, trade_result)
        
    # -------- Order request handling --------
    async def add_new_order(
            self, conn: Hashable, symbol_name: str, order_record: dict[str, Any]
        ) -> None:        
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )

            # make a unique order_id
            order_id = "ord_id_"+ str(self._latest_order_id_int)
            self.next_order_id_int()

            account_id = order_record["account_id"]
            
            # adding new fields to the record
            order_record["order_id"]: str = order_id
            order_record["chain_order_id"]: str = order_id # assign chain_order_id upon spawn using the first order_id
            order_record['tombstone']: bool = False
            order_record["transaction_statuses"]: list = [{
                "status": TransactionStatus.IN_TRANSIT,
                "trans_id": self._latest_trans_id_int,
                "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                    if order_record.get("trans_utc_timestamp") is not None \
                        else datetime.now(),
                "cl_order_id": order_record["cl_order_id"],
                "fill_qty": 0,
                 "scaled_fill_price": None
            }]
            order_record["pending_modify_ack"]: bool = False
            
            self.next_trans_id_int()
            
            # save order in the registries
            bundle = (conn, symbol_name, order_record)

            self._chain_order_registry[order_id].append(order_id)
            self._order_registry[order_id] = bundle
            self._account_order_registry[account_id].add(order_id)
            
            # enque in the format of conn
            order_queue: deque = self._order_pool_registry[symbol_name]
            order_queue.append(bundle)
                
            # send ack
            ack_msg = self._ack(conn, order_record, TransactionStatus.ACK_PLACE)
            await self.trade_stream_router.publish(conn, ack_msg)
            logger.debug(f"new_order_ack_message: {ack_msg}")
            
        except InvalidSessionStateOpError:
            reject_msg = self._reject(
                order_record["request_id"], TransactionStatus.REJECTED
                )
    
            await self.trade_stream_router.publish(conn, reject_msg)
        
    async def modify_order(
            self, conn: Hashable, order_record: dict[str, Any],
        ) -> None:
        
        is_modified: bool = False
        old_order_id = order_record["order_id"]

        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )

            if old_order_id not in self._order_registry.keys():
                raise OrderNotFoundError(f"order_id: {old_order_id} is not in the order registry.")
            
            ref_order = self._order_registry[old_order_id][2]

            chain_order_id = ref_order["chain_order_id"]
            symbol_name = self.symbol_registry.get_symbol_name(ref_order["contract_id"])
            
            # replace each items with the value in the modify_order
            for key, value in order_record.items():
                if key == "request_type":
                    continue
                if value is not None:
                    ref_order[key] = value 
                
            new_order_id = "ord_id_"+str(self._latest_order_id_int)
            ref_order["order_id"] = new_order_id 
            self._order_registry[new_order_id] = (conn, symbol_name, ref_order)
            
            self._chain_order_registry[chain_order_id].append(new_order_id)   
            
            self.next_order_id_int()

            ack_msg = self._ack(conn, ref_order, TransactionStatus.IN_MODIFY)
            await self.trade_stream_router.publish(conn, ack_msg)
            logger.debug(f"modify_ack_message: {ack_msg}")

            ref_order["pending_modify_ack"]: bool = True
            is_modified = True
            
        except (OrderNotFoundError, InvalidSessionStateOpError):
            reject_msg = self._reject(
                order_record["request_id"], TransactionStatus.REJECT_MODIFY
                )
            await self.trade_stream_router.publish(conn, reject_msg)
            
        finally: 
            if is_modified:
                if ref_order["pending_modify_ack"]:
                    mod_result_msg = self._ack(conn,
                        ref_order, TransactionStatus.ACK_MODIFY
                        )
                    await self.trade_stream_router.publish(conn, mod_result_msg)
                    logger.debug(f"modify_ack_message: {ack_msg}")

                    ref_order["pending_modify_ack"] = False
                del self._order_registry[old_order_id]


    async def cancel_order(self, conn: Hashable, order_record: dict[str, Any]) -> None:
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )
            order_id, account_id = order_record["order_id"], order_record['account_id']
            
            if order_id not in self._order_registry.keys():
                raise OrderNotFoundError(f"order_id: {order_id} is not in the order registry.")
            # send ack
            ack_msg = self._ack(conn, order_record, TransactionStatus.IN_CANCEL)
            logger.debug(f"cancel_ack_message: {ack_msg}")

            await self.trade_stream_router.publish(conn, ack_msg)        

            # Lazy deletion forthe cleanup later in the matcher queue
            self._order_registry[order_id][2]["tombstone"] = True            
            self._account_order_registry[account_id].discard(order_id)

        except (OrderNotFoundError, InvalidSessionStateOpError):
            reject_msg = self._reject(
                order_record["request_id"], TransactionStatus.REJECT_CANCEL
                )
            await self.trade_stream_router.publish(conn, reject_msg)

    async def cancel_all_orders(
            self, conn: Hashable, order_record: dict[str, Any]
        ) -> None:
        for account_id in order_record["account_ids"]:
            for order_id in list(self._account_order_registry[account_id]):
                ref_order_record = self._order_registry[order_id][2]
                
                await self.cancel_order(conn, ref_order_record)

    def liquidate_all(
            self, conn: Hashable, account_id: str, order_record: dict[str, Any]
        ) -> None:
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )
            if account_id not in self._account_position_registry.keys():
                raise AccountNotFoundError(
                    f"Account ID: {account_id} is not in the account position registry."
                    )
                
            live_positions = self._account_position_registry[account_id] #{symbol_name: qty}
            for symbol_name, qty in live_positions.items():
                amount = - 1* qty
                
                side = Order.Side.SIDE_SELL if qty > 0 else Order.Side.SIDE_BUY
                
                # make a new MKT order so that _fill() in the matcher_loop 
                # can fill the orders
                order_record = {
                    "request_type": "new_order",
                    "account_id": account_id,
                    "order_id": "ord_id_"+ str(self._latest_order_id_int),
                    "chain_order_id": "ord_id_"+ str(self._latest_order_id_int),
                    "contract_id": self.symbol_registry.get_contract_ids(symbol_name),
                    "cl_order_id": "cl_order_id", # place holder
                    "side": side,
                    "order_type": Order.OrderType.ORDER_TYPE_MKT,
                    "duration": Order.Duration.DURATION_GTC,
                    "scaled_limit_price": None,
                    "scaled_stop_price":  None,
                    "qty": amount,
                    "tombstone": False,
                    "transaction_statuses": [{
                        "status": TransactionStatus.IN_TRANSIT,
                        "trans_id": self._latest_trans_id_int,
                        "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                            if order_record.get("trans_utc_timestamp") is not None \
                                else datetime.now(),
                        "cl_order_id": order_record["cl_order_id"],
                        "fill_qty": 0,
                        "scaled_fill_price": None
                        }]
                    }
                 
                self.next_trans_id_int()
                self.next_order_id_int()
    
                self._order_pool_registry[symbol_name].append(
                    (conn, symbol_name, order_record)
                    )  
        except (AccountNotFoundError, InvalidSessionStateOpError) as e:
            logger.warning(str(e))
        
    async def go_flat(self, conn: Hashable, account_id: str,  order_record: dict[str,Any]):
        await self.cancel_all_orders(conn, order_record)
        self.liquidate_all(conn, account_id, order_record)
    
    async def suspend_order(self):...
    async def activate_order(self):...
    
    # ================ CQG Msg Handling ================
    # ---------------- Sessions ----------------
    def session_request_handle(
            self, client_msg: ClientMsg, 
            conn: Hashable, server_type: str = "data"
        ) -> ServerMsg:
        session_request_names: list[str] = client_msg_type(client_msg)
        
        try: 
            server_msg = ServerMsg()
            for request_name in session_request_names:
                match request_name:
                    case "logon":
                        server_msg: ServerMsg = self.logon(
                            client_msg, server_msg, conn, server_type = server_type
                            )
                        
                    case "logoff":
                        server_msg: ServerMsg | None = self.logoff(
                            client_msg, server_msg, conn
                            )
                        
                    case "restore_or_join_session":
                        server_msg = self.restore_conn(client_msg, server_msg, conn)
                        
                    case "ping":
                       server_msg = self.ping_response(client_msg, server_msg)
                       
                    case "pong": pass
                    
                    case _:
                        raise FunctionUnsupportedError(
                            f"{request_name} request function is not yet implemented in this server."
                            )
            return server_msg
                
        except FunctionUnsupportedError as e:
            logger.warning(str(e))          
            
    async def expire_token(self, token: str, inactivity_timeout: int) -> None:
        await asyncio.sleep(inactivity_timeout * 60) #inactivity measured in minute
        record = self.session_token_registry.get(token)
        if record is None or record["conn"] is not None:
            return
        if time.monotonic() - record["disconnected_at"] >= inactivity_timeout * 60:
            del self.session_token_registry[token]

    # --- Session function calls
    def logon(
            self, client_msg: ClientMsg, 
            server_msg: ServerMsg, conn: Hashable, 
            server_type: str = "data"
        ) -> ServerMsg:
        try:
            if server_type == "data":
                crendential = self._allowed_account_credentials["data"][client_msg.logon.user_name]
            elif server_type == "trade":
                crendential = self._allowed_account_credentials["trade"][client_msg.logon.user_name]
            else: raise InvalidSessionParaError(
                "Server Type must be either 'data' or 'trade'."
                )
            
            self.account_session_state[conn] = SessionState.NOT_LOGGED_ON

            # check allowed account
            matched_user_name = (client_msg.logon.user_name == crendential["user_name"])
            matched_password = (client_msg.logon.password == crendential["password"])
                
            #matched_account_id = (client_msg.logon.account_id == crendential["account_id"])
            matched_private_label = (client_msg.logon.private_label == crendential["private_label"])
                                
            if not (matched_user_name and matched_password and matched_private_label):
                raise InvalidUserCredentialError(
                    f"""Mismatch Credential:\
                      user_name matched: {matched_user_name},\
                      password_matched: {matched_password},\
                      private_label: {matched_private_label}
                    """
                    )
                    
            # Session token minting
            session_token = uuid.uuid4().hex
            self.session_token_registry[session_token] = {
                "account_id": crendential["account_id"],
                "conn": conn,
                "user_name": client_msg.logon.user_name,
                "base_time": datetime.now().isoformat(),
                "inactivity_timeout": self._restore_wait_time_min, # minutes
                "resolved_contracts": {},  # symbol -> contract_id
                }
            self.session_conn_lookup[conn] = session_token
            
            self.account_session_state[conn] = SessionState.LOGGED_ON
            
            return build_logon_result_server_msg(
                server_msg, res_code= LgRes.ResultCode.RESULT_CODE_SUCCESS,
                session_token = session_token,
                base_time = self.session_token_registry[session_token]["base_time"],
                protocol_version_minor = client_msg.logon.protocol_version_minor,
                protocol_version_major = client_msg.logon.protocol_version_major,
                inactivity_timeout = self.session_token_registry[session_token]["inactivity_timeout"]
                )
        except (InvalidUserCredentialError, KeyError) as e: 
            logger.warning(str(e))
            return  build_logon_result_server_msg(
                server_msg, res_code= LgRes.ResultCode.RESULT_CODE_FAILURE
                )
    
    def logoff(
            self, client_msg: ClientMsg, 
            server_msg: ServerMsg, conn: Hashable,
        ) -> Optional[ServerMsg]: 
        try:
            if not self.account_session_state.get(conn):
                raise InvalidSessionStateOpError(
                    "Connection not found."
                    )
                
            if not self.account_session_state.get(conn) is SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "Session State for this connection is not in LOGGED_ON"
                    )
            session_token = self.session_conn_lookup.get(conn)
            if not session_token:
                raise InvalidSessionStateOpError(
                    "session_token is missing"
                    )

            self.session_token_registry.pop(session_token, None)
            self.session_conn_lookup.pop(conn, None)
            
            self.account_session_state[conn] = SessionState.LOGGED_OFF

            return build_logged_off_server_msg(
                server_msg, 
                res=  LgOff.LogoffReason.LOGOFF_REASON_BY_REQUEST,
                )
        except InvalidSessionStateOpError as e :
            logger.warning(str(e))
            return None
        
    def restore_conn(
            self, client_msg: ClientMsg, server_msg: ServerMsg, conn:Hashable
        ) -> ServerMsg:
        try:
            session_token = client_msg.restore_or_join_session.session_token
            
            if session_token not in self.session_token_registry:
                raise InvalidSessionStateOpError(
                    "Invalid Session Token."
                    )
                
            if self.session_token_registry[session_token]["conn"] is not None:
                # prevent this being called for an old connection
                raise InvalidSessionStateOpError(
                    "Connection has not been cleaned up for this session_token."
                    )
                
            # register the new connection
            self.session_token_registry[session_token]["conn"] = conn
            
            # rebind new connection's session token lookup
            self.session_conn_lookup[conn] = session_token
            
            # restore logon status
            self.account_session_state[conn] = SessionState.LOGGED_ON
            
            return build_restore_or_join_session_result_server_msg(
                    server_msg,
                    res_code = RstJoinSessRes.ResultCode.RESULT_CODE_SUCCESS,
                    inactivity_timeout = self.session_token_registry[session_token]["inactivity_timeout"],
                    base_time = self.session_token_registry[session_token]["base_time"],
                    server_time = int(datetime.now().timestamp()),
                )
        
        except InvalidSessionStateOpError as e:
            logger.warning(str(e))
            return build_restore_or_join_session_result_server_msg(
                    server_msg, res_code = RstJoinSessRes.ResultCode.RESULT_CODE_FAILURE
                    )
    
    def ping_response(self, client_msg: ClientMsg, server_msg: ServerMsg) -> ServerMsg:
        return build_pong_generic_server_msg(
            server_msg, token = client_msg.ping.token, 
            ping_time = client_msg.ping.ping_utc_time,
            pong_time = int(datetime.now().timestamp()*1000)
            )
    
    def ping(self) -> ServerMsg:
        return build_ping_server_msg(ServerMsg(), token=self.mid())

    # ---------------- Metadata ----------------
    def medtadata_request_handle(self, client_msg: ClientMsg, conn: Hashable) -> ServerMsg | None:
        try:
            if self.account_session_state.get(conn) != SessionState.LOGGED_ON:
                raise InvalidSessionStateOpError(
                    "This account is not logon yet to perform this operation"
                    )
            session_token = self.session_conn_lookup.get(conn)
            if session_token is None:
                raise InvalidSessionStateOpError("No session token for this connection.")
    
            server_msg = ServerMsg()
            for info_request in client_msg.information_requests:
                
                if not info_request.HasField("symbol_resolution_request"):
                    continue  # other request kinds not handled yet
    
                symbol = info_request.symbol_resolution_request.symbol
                metadata = self.contract_metadata.get(symbol)
    
                if metadata is None:
                    build_symbol_resolution_report_flexible_server_msg(
                        server_msg, report_id=info_request.id,
                        res=InfoRp.StatusCode.STATUS_CODE_FAILURE,
                        )
                    continue
    
                if not info_request.HasField("subscribe"):
                    # bare one-shot lookup — no subscription state change
                    status = InfoRp.StatusCode.STATUS_CODE_SUCCESS
                    self.session_token_registry[session_token]["resolved_contracts"][symbol] = metadata["contract_id"]
                elif info_request.subscribe:
                    status = InfoRp.StatusCode.STATUS_CODE_SUBSCRIBED
                    self.session_token_registry[session_token]["resolved_contracts"][symbol] = metadata["contract_id"]
                else:
                    status = InfoRp.StatusCode.STATUS_CODE_DROPPED
                    self.session_token_registry[session_token]["resolved_contracts"].pop(symbol, None)
    
                build_symbol_resolution_report_flexible_server_msg(
                    server_msg, report_id=info_request.id,
                    res=status,
                    contract_metadata_params=metadata if status != InfoRp.StatusCode.STATUS_CODE_DROPPED else None,                    
                    )
    
                self.session_token_registry[session_token]["resolved_contracts"][symbol] = metadata["contract_id"]
    
            return server_msg
    
        except InvalidSessionStateOpError as e:
            logger.warning(str(e))
            server_msg = ServerMsg()
            for info_request in client_msg.information_requests:
                build_symbol_resolution_report_flexible_server_msg(
                    server_msg, report_id=info_request.id,
                    res=InfoRp.StatusCode.STATUS_CODE_FAILURE,
                    )
            return server_msg
    
    # =================================================================
    # =================================================================

