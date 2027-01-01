#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Mon May 18 00:29:07 2026

@author: dexter
"""
import tomllib
from typing import Optional, Any
import msgpack
import redis.asyncio as aioredis
from redis.asyncio.client import PubSub, Pipeline
from EC_API.channel.base import Channel
from EC_API.utility.error_handlers import toml_loader_error_handler
from EC_API.exceptions import (
    ChannelMissingSettingError,
    ChannelSubscriptionError,
    ChannelBroadcastError,
    ChannelListenError,
    ConfigInputError,
    ConfigFormatError
    )

class RedisChannel(Channel):
    def __init__(self, path: str = "", service_tag: str = "streams"):        
        
        self._service_tag = service_tag
        # --- global settings
        self.r: Optional[aioredis.Redis] = None
        self.pipeline: Optional[Pipeline] = None
        #self.pubsub: Optional[PubSub] = None
        self.pubsub_map: dict[str, PubSub] = dict() # {stream_name:PubSub()}
        
        # --- Redis Stream settings
        self.host_name: Optional[dict[str, str]] = None

        self.out_streams: Optional[set[str]] = None
        self.in_streams: Optional[set[str]] = None
        
        self.out_streams_pubsub: Optional[set[str]] = None
        self.in_streams_pubsub: Optional[set[str]] = None
        
        self.maxlen_out_stream: int = 50_000
        self.xread_block: int = 5000
        
        self.pubsub_block: float = 5.0   # seconds
        # for redis stream message tracking
        self.last_ids: Optional[dict[str, str]] = None
        
        # We only allow one active listener to stream at a time
        self._active_listeners: set[str] = set()
        
        if path:
            self.load(path)

    # --- I/O ----
    def load(self, path: str) -> None:
        with toml_loader_error_handler(ConfigInputError, ConfigFormatError):
            with open(path, mode="rb") as f:
                para = tomllib.load(f)
        
                self.host_name = para.get("host_name", {})
                if not self.host_name:
                    raise KeyError("Field 'host_name' is missing in the toml file.")
                
                if not para.get(self._service_tag):
                    raise KeyError("Field: 'streams' is missing in the toml file.")
                    
                self.in_streams = set(para[self._service_tag].get("in_streams", []))
                self.out_streams = set(para[self._service_tag].get("out_streams", []))
                
                if not (self.in_streams or self.out_streams):
                    raise KeyError("In field 'streams', at least one of these must be present: 'in_streams' and 'out_streams'.")
                
                self.last_ids = {name: '0' for name in self.in_streams}
                
                # empty set by default with/without inputs
                self.in_streams_pubsub = set(para[self._service_tag].get("in_streams_pubsub", []))
                self.out_streams_pubsub = set(para[self._service_tag].get("out_streams_pubsub", []))

    # --- Redis stream
    async def add_in_stream(self, stream_name: str) -> None:
        if self.in_streams is None or self.last_ids is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name in self.in_streams:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is already in the channel.")
    
        self.in_streams.add(stream_name)
        if self.r is not None:
            last = await self.r.xrevrange(stream_name, count=1)
            self.last_ids[stream_name] = last[0][0] if last else '0'
        else:
            self.last_ids[stream_name] = '0'
    
    async def remove_in_stream(self, stream_name: str) -> None:
        if self.in_streams is None or self.last_ids is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name not in self.in_streams:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is not in the channel.")
    
        self.in_streams.discard(stream_name)
        self.last_ids.pop(stream_name, None)
    
    async def add_out_stream(self, stream_name: str) -> None:
        if self.out_streams is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name in self.out_streams:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is already in the channel.")
        self.out_streams.add(stream_name)
    
    async def remove_out_stream(self, stream_name: str) -> None:
        if self.out_streams is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name not in self.out_streams:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is not in the channel.")
        self.out_streams.discard(stream_name)
        if self.last_ids is not None:
            self.last_ids.pop(stream_name, None)
            
    # --- Redis Pubsub
    async def add_in_stream_pubsub(self, stream_name: str) -> None: 
        if self.in_streams_pubsub is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name in self.in_streams_pubsub:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is already in the channel Pubsub.")
    
        self.in_streams_pubsub.add(stream_name)        
        
    async def add_out_stream_pubsub(self, stream_name: str) -> None:
        if self.out_streams_pubsub is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name in self.out_streams_pubsub:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is already in the channel Pubsub.")
    
        self.out_streams_pubsub.add(stream_name)
            
    async def remove_in_stream_pubsub(self, stream_name:str) -> None:
        if self.in_streams_pubsub is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name not in self.in_streams_pubsub:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is not in the channel.")
        pubsub_stream = self.pubsub_map.pop(stream_name, None)
        if pubsub_stream is not None:
            await pubsub_stream.unsubscribe(stream_name)
            await pubsub_stream.aclose()
    
        self.in_streams_pubsub.discard(stream_name)
    
    async def remove_out_stream_pubsub(self, stream_name: str) -> None:
        if self.out_streams_pubsub is None:
            raise ChannelMissingSettingError("Channel streams are not configured.")
        if stream_name not in self.out_streams_pubsub:
            raise ChannelSubscriptionError(f"stream_name: {stream_name} is not in the channel.")
        
        pubsub_stream = self.pubsub_map.pop(stream_name, None)
        if pubsub_stream is not None:
            await pubsub_stream.unsubscribe(stream_name)
            await pubsub_stream.aclose()
    
        self.out_streams_pubsub.discard(stream_name)
            
    # ---- Connection
    async def connect(self):
        if not self.host_name:
            raise ChannelMissingSettingError("Missing URL to start a redis server.")
            
        self.r = aioredis.Redis.from_url(
            self.host_name['URL'],
            decode_responses=False,
            socket_timeout=None,
            )
        
        #self.pubsub = self.r.pubsub()
        self.pipeline = self.r.pipeline()
        
        if (self.in_streams is not None) and (self.last_ids is not None):
            for stream_name in self.in_streams:
                last = await self.r.xrevrange(stream_name, count=1)
                self.last_ids[stream_name] = last[0][0] if last else "0"

    async def disconnect(self):
        if not self.r:
            raise ChannelMissingSettingError("Redis server was not initiated.")
        assert self.pubsub_map
        for k, v in self.pubsub_map.items():
            await v.aclose()
        await self.r.aclose()
        self.r = None
        self.pubsub_map = dict()
        self.pipeline = None

    # --- Regular method. Redis default to stream
    async def broadcast(self, parsed_msg: tuple, stream_name:str, data_name: str='data') -> None:
        if not self.r:
            raise ChannelMissingSettingError("Redis server was not initiated.")
            
        if stream_name not in self.out_streams:
            raise ChannelBroadcastError(f"Stream name: {stream_name} not in out_streams list.")

        try:
           await self.r.xadd(stream_name, {data_name: msgpack.packb(parsed_msg)},
                             maxlen=self.maxlen_out_stream, approximate=True)
        except Exception as e:
            raise ChannelBroadcastError(str(e))

    async def listen(self, stream_name: str, data_name: str='data') -> tuple | None:
        if not self.r:
            raise ChannelMissingSettingError("Redis server was not initiated.")
            
        if stream_name not in self.in_streams:
            raise ChannelListenError(f"Stream name: {stream_name} not in in_streams list.")

        if self.last_ids is None:
            raise ChannelMissingSettingError("Streams not configured.")

        if stream_name in self._active_listeners:
            raise ChannelListenError(f"{stream_name} already has an active listener")
        self._active_listeners.add(stream_name)

        try:
            #!!! Fix the design of count = 1 and [-1] read. I should change this
            # to allow batch read and loop through the batch to return to caller
            # [stream_name, [(id, fields_dict),...]]
            l = await self.r.xread(count=1, block=self.xread_block, streams = {stream_name: self.last_ids[stream_name]})
            if not l:
                return None
            self.last_ids[stream_name] = l[0][1][-1][0]       
            return tuple(msgpack.unpackb(l[0][1][-1][1][data_name.encode()], raw=False))
                    
        except Exception as e:
            raise ChannelListenError(str(e))
        
        finally:
            self._active_listeners.discard(stream_name)

    # --- Special method. For heartbeat or transient messages
    async def subscribe_pubsub(self, channel: str) -> None:   
        if not self.r:
            raise ChannelMissingSettingError("Redis server was not initiated.")
            
        if channel in self.pubsub_map.keys():
            raise ChannelSubscriptionError(f"Channel '{channel}' is already subscribed. ")

        try:
            self.pubsub_map[channel] = self.r.pubsub(ignore_subscribe_messages=True)
            await self.pubsub_map[channel].subscribe(channel.encode())
            #await self.pubsub_map[channel].get_message()
            
        except Exception as e:
            raise ChannelSubscriptionError(str(e))

    async def unsubscribe_pubsub(self, channel: str) -> None:
        if not self.r:
            raise ChannelMissingSettingError("Redis server was not initiated.")
                        
        if channel not in self.pubsub_map.keys():
            raise ChannelSubscriptionError(f"Not subscribed to '{channel}'")

        try:
            await self.pubsub_map[channel].unsubscribe(channel.encode())
            #await self.pubsub_map[channel].get_message()

            #!!! add our own tracker
        except Exception as e:
            raise ChannelSubscriptionError(str(e))

    async def broadcast_pubsub(self, parsed_msg: tuple, stream_name: str) -> None:
        if not self.pubsub_map.get(stream_name):
            raise ChannelMissingSettingError("Redis pubsub server was not initiated.")
        if stream_name not in self.out_streams_pubsub:
            raise ChannelBroadcastError(f"Stream name: {stream_name} not in out_streams_pubsub list.")

        try:
            await self.r.publish(stream_name, msgpack.packb(parsed_msg))
        except Exception as e:
            raise ChannelBroadcastError(str(e))
    
    async def listen_pubsub(self, stream_name: str):
        if not self.pubsub_map.get(stream_name):
            raise ChannelMissingSettingError("Redis pubsub server was not initiated.")
            
        if stream_name not in self.in_streams_pubsub:
            raise ChannelListenError(f"Stream name: {stream_name} not in in_streams_pubsub list.")

        try:
            message = await self.pubsub_map[stream_name].get_message(
                timeout=self.pubsub_block)
            if message is None or message["type"] != "message" or\
               message["channel"] != stream_name.encode():
                return 

            return tuple(msgpack.unpackb(message['data'], raw=False))
        except Exception as e:
            raise ChannelListenError(str(e))
