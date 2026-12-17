import asyncio
from collections import defaultdict, deque
from datetime import datetime
import tomllib
import random
from typing import Any, Optional, Hashable
import logging

from EC_API.ext.WebAPI.webapi_2_pb2 import ServerMsg, ClientMsg
from EC_API.ext.WebAPI.market_data_2_pb2 import MarketDataSubscription as MktDSub
from EC_API.ext.WebAPI.market_data_2_pb2 import MarketDataSubscriptionStatus as MktDSubStatus
from EC_API.ext.WebAPI.market_data_2_pb2 import Quote
from EC_API.ext.common.shared_1_pb2 import OrderStatus, TransactionStatus
from EC_API.ext.WebAPI.order_2_pb2 import OrderRequest, Order
from EC_API.ext.WebAPI.order_2_pb2 import GoFlatStatus as GFltStatus
from EC_API.ext.WebAPI.user_session_2_pb2 import LogonResult as LgRes
from EC_API.ext.WebAPI.user_session_2_pb2 import RestoreOrJoinSessionResult as RstJoinSessRes
from EC_API.ext.WebAPI.user_session_2_pb2 import LoggedOff as LOff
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
    OrderNotFoundError,
    AccountNotFoundError
    )
from tests.unit.fixtures.server_msg_builders_CQG import (
    # --- Session + Metadatat
    build_logon_result_server_msg,
    build_logged_off_server_msg,
    build_restore_or_join_session_result_server_msg,
    build_ping_server_msg,
    build_pong_server_msg,
    build_symbol_resolution_report_server_msg,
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
    build_order_statuses_flexible_server_msg
    )
from tests.servers.brains import ServerBrain
from tests.servers.tape import SourceTape, GBMTape
# =============================================================================
#   (2) mechanism of _fill() tightening
#   (4) error path handling
#   (5) is_marketable() logic work from scratch
#   (6) session-related basic functions implementation.
# =============================================================================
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

STANDARD_TRANSACTION_STATUS_CHAIN_SUCCESS = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.ACK_PLACE,
    TransactionStatus.FILL
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_MODIFY_SUCCESS = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.IN_MODIFY,
    TransactionStatus.ACK_MODIFY
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_CANCEL_SUCCESS = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.IN_CANCEL,
    TransactionStatus.ACK_CANCEL
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_SUSPEND_SUCCESS = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.SUSPEND,
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_ACTIVATE_SUCCESS = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.ACTIVEAT,
    ]

STANDARD_TRANSACTION_STATUS_CHAIN_FAIL = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.ACK_PLACE,
    TransactionStatus.REJECTED
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_MODIFY_FAIl = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.IN_MODIFY,
    TransactionStatus.REJECT_MODIFY
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_CANCEL_FAIL = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.IN_CANCEL,
    TransactionStatus.REJECT_CANCEL
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_SUSPEND_FAIL = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.REJECTED,
    ]
STANDARD_TRANSACTION_STATUS_CHAIN_ACTIVATE_FAIL = [
    TransactionStatus.IN_TRANSIT, 
    TransactionStatus.REJECTED,
    ]

def client_msg_type(client_msg: ClientMsg) -> list[str]:
    return [fd.name for fd, val in client_msg.ListFields()]

def is_mkt_data_sub_success(server_msg: ServerMsg) -> bool:
    return server_msg.market_data_subscription_statuses[0].status_code == MktDSubStatus.StatusCode.STATUS_CODE_SUCCESS

def is_mkt_data_trade_tick_sub_msg(server_msg: ServerMsg) -> bool:
    return server_msg.market_data_subscription_statuses[0].level == MktDSub.Level.LEVEL_TRADES

def is_mkt_data_unsub_msg(server_msg: ServerMsg) -> bool:
    return server_msg.market_data_subscription_statuses[0].level == MktDSub.Level.LEVEL_NONE

def parse_client_order_request(client_msg: ClientMsg) -> list[dict[str, Any]]:
    res = []
    for request in client_msg.order_requests:
        if request().HasField("new_order"):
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
                "scaled_stop_price": request.new_order.order.HasField("scaled_stop_price")\
                    if request.new_order.order.scaled_stop_price else None,
                "qty": int(significand_exponent_to_decimal(
                            request.new_order.order.qty.significand,
                            request.new_order.order.qty.exponent
                        ))
             })
            
        if request().HasField("modify_order"):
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
                "duration": request.modify_order.duration,
                "scaled_limit_price": request.modify_order.scaled_limit_price\
                    if request.modify_order.HasField("scaled_limit_price") else None,
                "scaled_stop_price": request.modify_order.scaled_stop_price\
                        if request.modify_order.HasField("scaled_stop_price") else None,
                #"good_thru_date"
            })
                
        if request().HasField("cancel_order"):
            res.append({
                "request_type": "cancel_order",
                "request_id": request.request_id,
                "order_id": request.cancel_order.order_id,
                "account_id": request.cancel_order.account_id,
                "orig_cl_order_id": request.cancel_order.orig_cl_order_id,
                "cl_order_id": request.cancel_order.cl_order_id,
            })
            
        if request().HasField("cancel_all_orders"):
            
            res.append({
                "request_type": "cancel_all_orders",
                "request_id": request.request_id,
                "cl_order_id": request.cancel_all_orders.cl_order_id,
                "account_ids": [account_order_filter.account_id \
                    for account_order_filter in request.cancel_all_orders.account_order_filters]
            })
            
        if request().HasField("liquidate_all"):
            res.append({
                "request_type": "liquidate_all",
                "request_id": request.request_id,
                "account_ids": [account_position_filter.account_id \
                    for account_position_filter in request.liquidate_all.account_position_filters]
            })
            
        if request().HasField("go_flat"):
            res.append({
                "request_type": "go_flat",
                "request_id": request.request_id,
                "account_ids": request.go_flat.account_ids
            })
            
        if request().HasField("suspend_order"):
            res.append({
                "request_type": "suspend_order",
                "request_id": request.request_id,
            })
        
        if request().HasField("activate_order"):
            res.append({
                "request_type": "activate_order",
                "request_id": request.request_id,
            })
            
    return res

class FakeServerBrainCQG(ServerBrain):
    def __init__(
            self, 
            success_decisions: dict = dict(),
            extra_instructions: dict = dict(),
            cfg_file: str = "",
            allowed_symbols_param: dict = dict()
            ):
        # --- Settings
        self.success_decisions = success_decisions # Determine if a response return success or not
        self.extra_instructions = extra_instructions
        
        self.pong_delay: float = 2.0
        self.wait_interval: float = 0.5
        
        # symbol management
        self.symbol_registry: SymbolRegistry = SymbolRegistry()
        self._latest_contract_id: int = 0
        
        # ----- Data Server -----
        self._vol_rng: random.Random = random.Random(1001)

        self.data_stream_router: StreamRouter = StreamRouter() # tick data
        self.tape_registry: dict[int, SourceTape] = defaultdict(SourceTape)

        self._data_producers_registry: dict[int, asyncio.Task] = defaultdict(asyncio.Task) # for data production
        
        # ----- Trade Server -----
        self.trade_stream_router: StreamRouter = StreamRouter(max_sub_size=1)
        self._trade_matchers_registry: dict[str, asyncio.Task] = defaultdict(asyncio.Task) # for trade matching
        
        self._chain_order_registry: dict[str, list[str]] = defaultdict(list) # chain_order_id -> [order_id, ...]
        self._order_registry: dict[str, dict[str, Any]] = defaultdict(dict) # order_id -> order_record
        self._account_order_registry: dict[str, set[str]] = defaultdict(set) # accoount_id -> set(order_id)
        self._account_position_registry: dict[str, dict[str, int]] = defaultdict(dict) # account_id -> {symbol_name: qty}
        
        self._order_pool_registry: dict[str, deque[tuple[Hashable, ClientMsg]]] = defaultdict(deque) # symbol_name:\->queue[(conn, symbol_name, client_msg)]
        
        self._latest_order_id_int: int = 0
        self._latest_trans_id_int: int = 0
        # !!! New Data structure for queue processing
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

                if para.get("allowed_symbols") is None :
                    raise ConfigInputError("The field 'allowed_sybols' is missing.")
                
                for symbol in para["allowed_symbols"]:
                    if "tape_type" not in para["allowed_symbols"][symbol]:
                        raise ConfigInputError(f"The field 'tape_type' is missing in {symbol}.")
                        
                    tape_type = para["allowed_symbols"][symbol]["tape_type"] 
                    if (tape_type not in TAPE_MAP.keys() or 
                        tape_type not in TAPE_FORMAT.keys()):
                        raise ConfigFormatError(
                            f"'{para["allowed_symbols"][symbol]["tape_type"]}' is not an allowed type of tape."
                            )
                        
                    tape_param = dict()
                    for field in TAPE_FORMAT[tape_type].keys():                        
                        if field not in para["allowed_symbols"][symbol].keys():
                            raise ConfigFormatError(f"Field: {field} is missing in the config file.")
                            
                        if not isinstance(para["allowed_symbols"][symbol][field], TAPE_FORMAT[tape_type][field]):
                            raise TypeError(f"Field: {field} has to be of type: {TAPE_FORMAT[field]}.")
                            
                        tape_param[field] = para["allowed_symbols"][symbol][field]
                        
                    # !!! meta data method to be implemented later
                    self.register_symbol_and_tape(symbol, tape_type, tape_param)
                    
                
    # ---- The logic for server response ----
    async def response_logic(self, msg: ClientMsg, **kwargs) -> ServerMsg | None:
        msg_name = client_msg_type(msg)[0] 
        # we assume client dispatch message one at a time
        match msg_name:
            # ---- Session ----
            case "logon":
                return await self._logon_response(msg)
            case "logoff":
                return await self._logoff_response(msg)
            
            case "restore_or_join_session":
                return await self._restore_response(msg)
            
            case "ping":
                return await self._pong_response(msg)
                        
            # ---- Metadata ----
            case "information_requests": 
                return await self._sym_res_response(msg, **kwargs)
                 
            # ---- Realtime Data ----
            case "market_data_subscriptions":
                # two branches, sub/unsubs
                return await self._mkt_data_status_response(msg)

            # ---- Trade handling ----
            case "trade_subscriptions":
                return 
                                
            # ---- -------- ----
            case _:
                logger.warning()
                pass
                    
    # ================ Exchange's Tasks ================
    def register_symbol_and_tape(
            self, symbol_name: str, 
            tape_type: str, 
            tape_param: dict[str, Any]
        ) -> None:
        # Init for symbol related tasks and setup
        try:
            # Setup bookkeeping
            self.symbol_registry.add_symbol(symbol_name, self._latest_contract_id)
            self.symbol_registry.add_metadata(symbol_name, dict()) # !!! fix metadata later
            
            self.tape_registry[self._latest_contract_id] = TAPE_MAP[tape_type](**tape_param)
            
            # Spawn data production loops
            self._data_producers_registry[symbol_name] = asyncio.create_task(
                self._symbol_data_producer_loop(self._latest_contract_id)
                )
            
            # Spawn data consumer loops for trade matcher tasks to listen to 
            self._order_pool_registry[symbol_name] = deque()
            self._trade_matchers_registry[symbol_name] = asyncio.create_task(
                self._matcher_loop(symbol_name) 
                )
            
            self._latest_contract_id +=1
            
        except DuplicateSymbolError as e:
            logger.warning(str(e))
            
    def cleanup_brain_tasks(self):
        for task in self._data_producers_registry.values():
            task.cancel()
            
        for task in self._trade_matchers_registry.values():
            task.cancel()
            
    # ==================================
    # ========== Data Related ==========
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
                await out_queue.put(parsed_tick)
                prev_price = price
                
        except SymbolNotInRegistryError as e:
            logger.warning(str(e))
            
        except asyncio.QueueShutDown:
            pass
        
        finally:
            try:
                self.data_stream_router.unsubscribe(symbol_name, stream_queue)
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
            ServerMsg(), contract_id, quote_params
            )
        return server_msg
    
    # ==================================
    # ========= Trade Related ==========
    async def order_request_handle(self, conn: Hashable, order_record: dict[str, Any]):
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
                logger.warning(f"Invalid request type: {order_record['request_type']}.")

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

    async def _trade_update_loop(
            self, symbol_name: str, 
            trade_update_queue: asyncio.Queue, # assumed to be a unique queue from the stream router
            out_queue: asyncio.Queue
        ) -> None:
        while True:
            trade_update = await trade_update_queue.get()
            await out_queue.put(trade_update)
    
    async def _matcher_loop(self, symbol_name: str):
        try:
            stream_queue = self.data_stream_router.subscribe(symbol_name)
            order_queue = self._order_pool_registry[symbol_name]
            
            while True:
                cur_tick: int = await stream_queue.get()
                
                # matching order.
                n: int = len(order_queue)
                
                for _ in range(n):
                    conn, symbol_name, order_record = order_queue.pop()
                    if order_record["tombstone"]:
                        # Delete tombstoned entries from the order pool
                        cancel_result_msg = await self._ack(
                            order_record, TransactionStatus.ACK_CANCEL
                            )
                        await self.trade_stream_router.publish(
                                conn, cancel_result_msg
                            )
                        del self._order_registry[order_record["order_id"]]
                        continue 
                    
                   # if self._is_modifiable(order_record): # modify_order                        
                   #     mod_result_msg = await self._ack_reject(
                   #         order_record, TransactionStatus.ACK_MODIFY
                   #         )
                   #     await self.trade_stream_router.publish(conn, mod_result_msg)
                   #     order_record["pending_modify_ack"] = False

                    
                    if self._is_marketable(order_record, cur_tick): # new_order only
                        trade_result_msg = await self._fill(order_record, cur_tick)
                        await self.trade_stream_router.publish(conn, trade_result_msg)

                    else: # reinsert back into the waiting queue
                        order_queue.appendleft(order_record)
                        
        except (MaxSymbolsExceededError, MaxSubscribersExceededError) as e:
            logger.warning(str(e))

    # --------- Trade Logic and CQG Msg generation
    #def _is_modifiable(self, order_record: dict[str, Any]) -> bool:
    #    if not order_record["pending_modify_ack"]:
    #        return False
    #    
    #    ...
    #    # check if the order has the necessary fields, types
    #    return True
    
    def _is_marketable(self, order_record: dict[str, Any], cur_tick: int) -> bool:
        if order_record["request_type"] != "new_order":
            return False
        ...
        # check if the sitting order is triggered 

        return True
    
    async def _ack(
            self, order_record: dict[str, Any], event_type: TransactionStatus.Status
        ) -> ServerMsg:
        # ---- ack or reject ----
        # Find orders in the registry
        chain_order_id = self._order_registry[order_record["order_id"]][2]["chain_order_id"]
        transaction_params = self._order_registry[order_record["order_id"]][2]["transaction_statuses"]
        
        # add transaction status
        transaction_params.append(
            {"status": event_type,
            "trans_id": self._latest_trans_id_int,
            "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                if order_record.get("trans_utc_timestamp") is not None \
                    else int(datetime.now().timestamp()),
            "cl_order_id": order_record["cl_order_id"],
            "fill_qty": 0,
             "scaled_fill_price": None} 
            )
        self.next_trans_id_int()

        return build_order_statuses_flexible_server_msg(
            ServerMsg(),
            sub_ids = [1],
            order_id = order_record["order_id"],
            chain_order_id = chain_order_id,
            fill_cnt = 0,
            scaled_avg_fill_price = None,
            qty = None,
            transaction_params = transaction_params
        )
    
    async def _reject(
            self, request_id, event_type: TransactionStatus.Status
        ) -> ServerMsg:       
        # For order reject specifically
        return build_order_request_rejects_server_msg(
            ServerMsg(), request_id = request_id
            )
    
    async def _fill(self, order_record: dict[str, Any], cur_tick: int) -> ServerMsg:
        # !!! UNFINISHED
        # Used For Successful fill for: NEW_ORDER, LIQUIDATE_ORDER, GO_FLAT
        # Only called in the _matcher_loop
        # Choose how to fill the order. publish to trade update queue keyed by connection
        # we assume there is only one fill_cnt since we omitted slippage
        match order_record["order_type"]:
            case Order.OrderType.ORDER_TYPE_LMT:
                price = order_record["scaled_limit_price"]
                transaction_sequence = []

            case  Order.OrderType.ORDER_TYPE_STP:
                price = order_record["scaled_stop_price"]
                transaction_sequence = []

            case Order.OrderType.ORDER_TYPE_STL:
                price = order_record["scaled_limit_price"]
                transaction_sequence = []

            case Order.OrderType.ORDER_TYPE_MKT:
                # FILL the entire order at cur_tick price
                price: int = cur_tick
                trans_status_sequence = STANDARD_TRANSACTION_STATUS_CHAIN_SUCCESS
                
                transaction_sequence = []
                for trans_status in trans_status_sequence:
                    transaction_sequence.append({
                        "status":trans_status,
                        "trans_id": self._latest_trans_id_int,
                        "trans_utc_timestamp": order_record.get("trans_utc_timestamp") \
                            if order_record.get("trans_utc_timestamp") is not None \
                                else int(datetime.now().timestamp()),
                        "cl_order_id": order_record["cl_order_id"],
                        "fill_qty": order_record["qty"],
                         "scaled_fill_price": price
                        })
                        
                    self.next_trans_id_int()

            case _:
                logger.warning(f"Invalid order_type: {order_record['order_type']}")
                
        # bookkeeping. Position tracking
        account_id = order_record["account_id"]
        symbol_name = self.symbol_registry.get_symbol_name(order_record["contract_id"])
        
        # !!! branches to handle buy/sell sides
        # Change account position 
        self._account_position_registry[account_id][symbol_name] += order_record['qty']
        #    del self._order_registry[order_id] # delete the one in order_registry
        #    self._account_order_registry[account_id].discard(order_id) # destroy the one in order_registry
                
        if order_record["request_type"] in ("new_order", "liquidate_all"):
            # Package and build the server Msg for Order Statuses
            trade_result = build_order_statuses_flexible_server_msg(
                ServerMsg(),
                sub_ids = [1],
                chain_order_id = order_record["chain_order_id"],
                fill_cnt = 1,
                scaled_avg_fill_price = price,
                qty = order_record['qty'],
                transaction_params = transaction_sequence,
                )
        elif order_record["request_type"] == "go_flat":
            trade_result = build_go_flat_statuses_server_msg(
                ServerMsg(),
                res = GFltStatus.StatusCode.STATUS_CODE_COMPLETED,
                request_id = self.mid(),
                account_id = order_record["account_id"]
                )

        return trade_result

    # -------- Order request handling --------
    async def add_new_order(
            self, conn: Hashable, symbol_name: str, order_record: dict[str, Any]
        ) -> None:        
        try:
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
                        else int(datetime.now().timestamp()),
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
            ack_msg = await self._ack(order_record, TransactionStatus.ACK_PLACE)
            await self.trade_stream_router.publish(conn, ack_msg)
            
        except:
            reject_msg = await self._reject(
                order_record["request_id"], TransactionStatus.REJECTED
                )
    
            await self.trade_stream_router.publish(conn, reject_msg)
        
    async def modify_order(
            self, conn: Hashable, order_record: dict[str, Any],
        ) -> None:
        
        is_modified: bool = False
        old_order_id = order_record["order_id"]

        try:
            if old_order_id not in self._order_registry.keys():
                raise OrderNotFoundError(f"order_id: {old_order_id} is not in the order registry.")
            
            ref_order = self._order_registry[old_order_id][2]

            chain_order_id = ref_order["chain_order_id"]
            symbol_name = self.symbol_registry.get_symbol_name(ref_order["contract_id"])
            
            # replace each items with the value in the modify_order
            for key, value in order_record.items():
                if key == "request_type":
                    continue
                ref_order[key] = value 
                
            new_order_id = "ord_id_"+str(self._latest_order_id_int)
            ref_order["order_id"] = new_order_id 
            self._order_registry[new_order_id] = (conn, symbol_name, ref_order)
            
            self._chain_order_registry[chain_order_id].append(new_order_id)   
            
            self.next_order_id_int()

            ack_msg = await self._ack(ref_order, TransactionStatus.IN_MODIFY)
            await self.trade_stream_router.publish(conn, ack_msg)
            
            ref_order["pending_modify_ack"]: bool = True
            is_modified = True
            
        except OrderNotFoundError:
            reject_msg = await self._reject(
                order_record["request_id"], TransactionStatus.REJECT_MODIFY
                )
            await self.trade_stream_router.publish(conn, reject_msg)
            
        finally: 
            if is_modified:
                if ref_order["pending_modify_ack"]:
                    mod_result_msg = await self._ack(
                        ref_order, TransactionStatus.ACK_MODIFY
                        )
                    await self.trade_stream_router.publish(conn, mod_result_msg)
                    ref_order["pending_modify_ack"] = False
                del self._order_registry[old_order_id]


    async def cancel_order(self, conn: Hashable, order_record: dict[str, Any]) -> None:
        try:
            order_id, account_id = order_record["order_id"], order_record['account_id']
            
            if order_id not in self._order_registry.keys():
                raise OrderNotFoundError(f"order_id: {order_id} is not in the order registry.")
            # send ack
            ack_msg = await self._ack(order_record, TransactionStatus.IN_CANCEL)
            await self.trade_stream_router.publish(conn, ack_msg)        

            # Lazy deletion forthe cleanup later in the matcher queue
            self._order_registry[order_id][2]["tombstone"] = True            
            self._account_order_registry[account_id].discard(order_id)

        except OrderNotFoundError:
            reject_msg = await self._reject(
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
                                else int(datetime.now().timestamp()),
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
        except AccountNotFoundError as e:
            logger.warning(str(e))
        
    async def go_flat(self, conn: Hashable, account_id: str,  order_record: dict[str,Any]):
        await self.cancel_all_orders(conn, order_record)
        self.liquidate_all(conn, account_id, order_record)
    
    async def suspend_order(self):...
    async def activate_order(self):...
    
    # ================ CQG Msg Handling ================
    # ---------------- Sessions ----------------
    def session_request_handle(self):...
    
    async def _logon_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        if self.success_decisions.get("logon") is not None:
            if self.success_decisions['logon']:
                server_msg = build_logon_result_server_msg(
                    ServerMsg(),
                    res_code = LgRes.ResultCode.RESULT_CODE_SUCCESS
                    )           
                return server_msg
            elif not self.success_decisions['logon']:
                server_msg = build_logon_result_server_msg(
                    ServerMsg(),
                    res_code = LgRes.ResultCode.RESULT_CODE_FAILURE
                    )
                return server_msg

    async def _logoff_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        if self.success_decisions.get("logoff") is not None:
            if self.success_decisions['logoff']:
                server_msg = build_logged_off_server_msg(
                    ServerMsg(),
                    res = LOff.LogoffReason.LOGOFF_REASON_BY_REQUEST
                    )
                return server_msg
            else:
                server_msg = build_logged_off_server_msg(
                    ServerMsg(),
                    res = LOff.LogoffReason.LOGOFF_REASON_BY_REQUEST
                    )
                return server_msg
            
    async def _restore_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        if self.success_decisions.get("restore") is not None:
            if self.success_decisions['restore']:
                server_msg = build_restore_or_join_session_result_server_msg(
                    ServerMsg()                    
                    )
                return server_msg
        
    async def _ping(self, client_msg: ClientMsg) -> ServerMsg | None:
        return build_ping_server_msg(ClientMsg(), token= str(self.mid()))


    async def _pong_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        return build_pong_server_msg(
                ServerMsg(), token = client_msg.ping.token,
                ping_time = client_msg.ping.ping_utc_time,
                delay = self.pong_delay
        )
    
    # ---------------- Metadata ----------------
    def medtadata_request_handle(self):...

    async def _sym_res_response(self, client_msg: ClientMsg, **kwargs) -> ServerMsg | None:
        if self.success_decisions.get("information_requests") is not None:
            sym = client_msg.information_requests[0].symbol_resolution_request.symbol

            if self.success_decisions["information_requests"]:
                
                if client_msg.information_requests[0].subscribe is None:
                    success_code = InfoRp.StatusCode.STATUS_CODE_SUCCESS
                else:
                    if client_msg.information_requests[0].subscribe:
                        success_code = InfoRp.StatusCode.STATUS_CODE_SUBSCRIBED
                    elif not client_msg.information_requests[0].subscribe:
                        success_code = InfoRp.StatusCode.STATUS_CODE_DROPPED
                    
                sym_rp = build_symbol_resolution_report_server_msg(
                    ServerMsg(), 
                    report_id = client_msg.information_requests[0].id,
                    cotract_id = kwargs['contract_id'] if 'contract_id' in kwargs else int(sym.split("_")[-1]),
                    contract_symbol = sym,
                    res = success_code
                    )
                return sym_rp
                
            elif not self.success_decisions["information_requests"]:
                sym_rp = build_symbol_resolution_report_server_msg(
                    ServerMsg(), 
                    report_id = client_msg.information_requests[0].id,
                    cotract_id = kwargs['contract_id'] if 'contract_id' in kwargs else int(sym.split("_")[-1]),
                    contract_symbol = sym,
                    res = InfoRp.StatusCode.STATUS_CODE_FAILURE
                    )
                return sym_rp
        return
    
    # =================================================================
    # =================================================================
    # =================================================================
        
    # ---------------- Realtime Market ----------------
    async def _mkt_data_status_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        if self.success_decisions.get("market_data_subscriptions") is not None:
            if self.success_decisions["market_data_subscriptions"]:
                for mkt_sub in client_msg.market_data_subscriptions:
                    mkt_status = build_market_data_subscription_statuses_server_msg(
                        ServerMsg(),
                        contract_id= mkt_sub.contract_id,
                        level = mkt_sub.level
                        )
                    return mkt_status
            elif not self.success_decisions["market_data_subscriptions"]:
                for mkt_sub in client_msg.market_data_subscriptions:

                    mkt_status = build_market_data_subscription_statuses_server_msg(
                        ServerMsg(),
                        contract_id= mkt_sub.contract_id,
                        level = mkt_sub.level
                        )
                    return mkt_status
        return
    
    async def _unsubscribe_mkt_data_response(self, client_msg: ClientMsg) -> ServerMsg | None:
        if self.success_decisions.get("unsubscribe_mkt_data") is not None:
            ...
        return
    
    # ---------------- Trade  ----------------
    async def _trade_subscription_response(self) -> ServerMsg:
        return
    
    # ---- Live Order ----
    #!!! Need hevay rework on the decisions
    async def _new_order_request_response(self, client_msg: ClientMsg):
        
        for i, order in enumerate(client_msg.order_requests):
            if self.success_decisions['new_order_request']:
                status = OrderStatus.Status.WORKING
            elif not self.success_decisions['new_order_request']:
                status = OrderStatus.Status.REJECTED
            
            if self.extra_instructions.get('new_order_request_reject'):
                if self.extra_instructions['new_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = order.request_id
                        )
                        
            else:
                server_msg = build_order_statuses_server_msg(
                    ServerMsg(),
                    res = status,
                    contract_id = order.new_order.order.contract_id,
                    sub_ids = [1],
                    order_id = f"order_id_{i}",
                    chain_order_id = f"chain_order_id_{i}",
                    order = order.new_order.order,
                    account_id = order.new_order.order.account_id
                    )
            await self.transport.in_q.put(server_msg)
        
    async def _modify_order_request_response(self, client_msg: ClientMsg):

        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['modify_order_request']:
                status = OrderStatus.Status.IN_MODIFY
            elif not self.success_decisions['modify_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('modify_order_request_reject'):
                if self.extra_instructions['modify_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:
                server_msg = build_order_statuses_server_msg(
                    ServerMsg(),
                    res = status,
                    sub_ids = [1],
                    order_id = ore.modify_order.order_id,
                    chain_order_id = ore.modify_order.order_id+"chain",
                    account_id = ore.modify_order.account_id
                    )
            await self.transport.in_q.put(server_msg)

    async def _cancel_order_request_response(self, client_msg: ClientMsg):

        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['cancel_order_request']:
                status = OrderStatus.Status.IN_CANCEL
            elif not self.success_decisions['cancel_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('cancel_order_request_reject'):
                if self.extra_instructions['cancel_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:                
                server_msg = build_order_statuses_server_msg(
                    ServerMsg(),
                    res = status,
                    sub_ids = [1],
                    order_id = ore.cancel_order.order_id,
                    chain_order_id = ore.cancel_order.order_id+"chain"  ,
                    account_id = ore.cancel_order.account_id
                    )
                print("[Server]", server_msg)
            await self.transport.in_q.put(server_msg)
        
    async def _activate_order_request_response(self, client_msg: ClientMsg):

        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['activate_order_request']:
                status = OrderStatus.Status.ACTIVEAT
            elif not self.success_decisions['activate_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('activate_order_request_reject'):
                if self.extra_instructions['activate_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:
                server_msg = build_order_statuses_server_msg(
                    ServerMsg(),
                    res = status,
                    sub_ids = [1],
                    order_id = ore.activate_order.order_id,
                    chain_order_id = ore.activate_order.order_id+"chain",
                    account_id = ore.activate_order.account_id
                    )
        
    async def _cancelall_order_request_response(self, client_msg: ClientMsg):
        
        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['cancelall_order_request']:
                status = OrderStatus.Status.ACTIVEAT
            elif not self.success_decisions['cancelall_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('cancelall_order_request_reject'):
                if self.extra_instructions['cancelall_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:
                server_msg = build_order_request_acks_server_msg(
                    ServerMsg(),
                    request_id = ore.request_id
                    )

        
    async def _liquidateall_order_request_response(self, client_msg: ClientMsg):
        
        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['liquidateall_order_request']:
                status = OrderStatus.Status.ACTIVEAT
            elif not self.success_decisions['liquidateall_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('liquidateall_order_request_reject'):
                if self.extra_instructions['liquidateall_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:
                server_msg = build_order_request_acks_server_msg(
                    ServerMsg(),
                    request_id = ore.request_id
                    )

        
    async def _goflat_order_request_response(self, client_msg: ClientMsg):
        
        for i, ore in enumerate(client_msg.order_requests):
            if self.success_decisions['goflat_order_request']:
                status = OrderStatus.Status.ACTIVEAT
            elif not self.success_decisions['goflat_order_request']:
                status = OrderStatus.Status.REJECTED
                
            if self.extra_instructions.get('goflat_order_request_reject'):
                if self.extra_instructions['goflat_order_request_reject']:
                    server_msg = build_order_request_rejects_server_msg(
                        ServerMsg(),
                        request_id = ore.request_id
                        )
            else:
                server_msg = build_go_flat_statuses_server_msg(
                    ServerMsg(),
                    request_id = ore.request_id,
                    account_id = ore.go_flat.account_ids[0]
                    )
                
