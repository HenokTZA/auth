import asyncio
import json
import logging
import time
import uuid
from typing import Dict, Any, Optional, Callable, List
import websockets
import aiohttp
from dataclasses import dataclass

logger = logging.getLogger(__name__)

@dataclass
class WebSocketConfig:
    ws_url: str
    api_base: str
    device_id: str
    serial_number: str
    channel_name: str
    heartbeat_interval: int = 30
    reconnect_delay: int = 5
    max_reconnect_attempts: int = 10

class WebSocketClient:
    def __init__(self, config: WebSocketConfig):
        self.config = config
        self.websocket: Optional[websockets.WebSocketServerProtocol] = None
        self.bearer_token: Optional[str] = None
        self.socket_id: Optional[str] = None
        self.channel_auth: Optional[str] = None
        self.tenant_id: Optional[str] = None
        self.branch_id: Optional[str] = None
        self.is_connected = False
        self.is_subscribed = False
        self.reconnect_attempts = 0
        self.event_handlers: Dict[str, List[Callable]] = {}
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._should_reconnect = True
    
    def register_event_handler(self, event_type: str, handler: Callable) -> None:
        if event_type not in self.event_handlers:
            self.event_handlers[event_type] = []
        self.event_handlers[event_type].append(handler)
        logger.debug(f"Registered handler for event type: {event_type}")
    
    async def connect(self) -> bool:
        try:
            logger.info(f"Connecting to WebSocket: {self.config.ws_url}")
            
            self.websocket = await websockets.connect(
                self.config.ws_url,
                ping_interval=25,
                ping_timeout=10
            )
            
            self.is_connected = True
            self.reconnect_attempts = 0
            
            asyncio.create_task(self._listen_for_messages())
            
            logger.info("WebSocket connected successfully")
            return True
            
        except Exception as e:
            logger.error(f"Failed to connect to WebSocket: {e}")
            self.is_connected = False
            return False
    
    async def disconnect(self) -> None:
        self._should_reconnect = False
        
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
        
        if self.websocket:
            await self.websocket.close()
            self.websocket = None
        
        self.is_connected = False
        self.is_subscribed = False
        logger.info("WebSocket disconnected")
    
    async def _listen_for_messages(self) -> None:
        try:
            async for message in self.websocket:
                await self._handle_message(message)
        except websockets.exceptions.ConnectionClosed:
            logger.warning("WebSocket connection closed")
            self.is_connected = False
            self.is_subscribed = False
            if self._should_reconnect:
                await self._handle_reconnection()
        except Exception as e:
            logger.error(f"Error listening for messages: {e}")
            self.is_connected = False
            self.is_subscribed = False
            if self._should_reconnect:
                await self._handle_reconnection()
    
    async def _handle_message(self, message: str) -> None:
        try:
            data = json.loads(message)
            event = data.get("event")
            event_data = data.get("data")
            channel = data.get("channel")
            
            if isinstance(event_data, str):
                try:
                    event_data = json.loads(event_data)
                except json.JSONDecodeError:
                    pass
            
            logger.debug(f"Received event: {event} on channel: {channel}")
            
            if event == "pusher:connection_established":
                await self._handle_connection_established(event_data)
            elif event == "pusher_internal:subscription_succeeded":
                await self._handle_subscription_succeeded(channel)
            elif event == "pusher:error":
                await self._handle_error(event_data)
            elif event == "pusher:pong":
                await self._handle_pong()
            else:
                await self._handle_custom_event(event, event_data, channel)
                
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse WebSocket message: {e}")
        except Exception as e:
            logger.error(f"Error handling WebSocket message: {e}")
    
    async def _handle_connection_established(self, data: Dict[str, Any]) -> None:
        try:
            self.socket_id = data.get("socket_id")
            if not self.socket_id:
                logger.error("No socket_id in connection established event")
                return
            
            logger.info(f"Connection established with socket_id: {self.socket_id}")
            
            await self._get_bearer_token()
            
            await self._authorize_channel()
            
            await self._subscribe_to_channel()
            
        except Exception as e:
            logger.error(f"Error handling connection established: {e}")
    
    async def _handle_subscription_succeeded(self, channel: str) -> None:
        self.is_subscribed = True
        logger.info(f"Successfully subscribed to channel: {channel}")
        
        self._heartbeat_task = asyncio.create_task(self._start_heartbeat())
        
        await self._notify_handlers("subscription_succeeded", {"channel": channel})
    
    async def _handle_error(self, data: Dict[str, Any]) -> None:
        logger.error(f"WebSocket error: {data}")
        await self._notify_handlers("error", data)
    
    async def _handle_pong(self) -> None:
        logger.debug("Received pong")
    
    async def _handle_custom_event(self, event: str, data: Any, channel: str) -> None:
        logger.info(f"Custom event: {event} on {channel}")
        
        if event == "member.update":
            await self._handle_member_update(data)
        elif event == "member.status_change":
            await self._handle_member_status_change(data)
        elif event == "attendance.record":
            await self._handle_attendance_record(data)
        else:
            await self._notify_handlers(event, data)
    
    async def _handle_member_update(self, data: Dict[str, Any]) -> None:
        logger.info(f"Member update received: {data}")
        await self._notify_handlers("member_update", data)
    
    async def _handle_member_status_change(self, data: Dict[str, Any]) -> None:
        logger.info(f"Member status change: {data}")
        await self._notify_handlers("member_status_change", data)
    
    async def _handle_attendance_record(self, data: Dict[str, Any]) -> None:
        logger.info(f"Attendance record: {data}")
        await self._notify_handlers("attendance_record", data)
    
    async def _get_bearer_token(self) -> None:
        try:
            url = f"{self.config.api_base}/api/v1/gateway/biometrics/getAccessToken"
            payload = {"device_id": self.config.serial_number}

            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=30) as response:
                    if response.status == 200:
                        data = await response.json()
                        self.bearer_token = data.get("bearer_token")

                        device_info = data.get("device", {})
                        tenant_id = device_info.get("tenant_id")
                        branch_id = device_info.get("branch_id")

                        if self.bearer_token and tenant_id and branch_id:
                            self.config.channel_name = f"private-tenant.{tenant_id}.branch.{branch_id}"
                            logger.info(f"Bearer token obtained successfully")
                            logger.info(f"Updated channel name: {self.config.channel_name}")
                        elif not self.bearer_token:
                            logger.error("No bearer token in response")
                        else:
                            logger.error(f"Missing device info: tenant_id={tenant_id}, branch_id={branch_id}")
                    else:
                        logger.error(f"Failed to get bearer token: {response.status}")

        except Exception as e:
            logger.error(f"Error getting bearer token: {e}")
    
    async def _authorize_channel(self) -> None:
        try:
            if not self.socket_id or not self.bearer_token:
                logger.error("Missing socket_id or bearer_token for channel authorization")
                return
            
            url = f"{self.config.api_base}/broadcasting/auth"
            headers = {
                "Authorization": f"Bearer {self.bearer_token}",
                "Content-Type": "application/json"
            }
            payload = {
                "socket_id": self.socket_id,
                "channel_name": self.config.channel_name
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload, timeout=30) as response:
                    if response.status == 200:
                        data = await response.json()
                        self.channel_auth = data.get("auth")
                        if self.channel_auth:
                            logger.info("Channel authorization successful")
                        else:
                            logger.error("No auth token in response")
                    else:
                        logger.error(f"Failed to authorize channel: {response.status}")
                        
        except Exception as e:
            logger.error(f"Error authorizing channel: {e}")
    
    async def _subscribe_to_channel(self) -> None:
        try:
            if not self.websocket or not self.channel_auth:
                logger.error("Missing WebSocket connection or channel auth")
                return
            
            subscribe_message = {
                "event": "pusher:subscribe",
                "data": {
                    "channel": self.config.channel_name,
                    "auth": self.channel_auth
                }
            }
            
            await self.websocket.send(json.dumps(subscribe_message))
            logger.info(f"Sent subscription request for channel: {self.config.channel_name}")
            
        except Exception as e:
            logger.error(f"Error subscribing to channel: {e}")
    
    async def _start_heartbeat(self) -> None:
        try:
            while self.is_connected and self.is_subscribed:
                await self._send_heartbeat()
                await asyncio.sleep(self.config.heartbeat_interval)
        except asyncio.CancelledError:
            logger.info("Heartbeat task cancelled")
        except Exception as e:
            logger.error(f"Error in heartbeat task: {e}")
    
    async def _send_heartbeat(self) -> None:
        try:
            if not self.bearer_token:
                logger.warning("No bearer token available for heartbeat")
                return
            
            url = f"{self.config.api_base}/api/v1/gateway/biometrics/heartbeat"
            headers = {"Authorization": f"Bearer {self.bearer_token}"}
            payload = {
                "device_id": self.config.device_id,
                "fw_version": "1.0.0",
                "ip": "192.168.1.50",
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload, timeout=30) as response:
                    if response.status == 200:
                        logger.debug("Heartbeat sent successfully")
                    else:
                        logger.warning(f"Heartbeat failed: {response.status}")
                        
        except Exception as e:
            logger.error(f"Error sending heartbeat: {e}")
    
    async def send_checkin_event(self, member_id: int, biometric_data: str) -> bool:
        return await self._send_attendance_event("checkin", member_id, biometric_data)
    
    async def send_checkout_event(self, member_id: int, biometric_data: str) -> bool:
        return await self._send_attendance_event("checkout", member_id, biometric_data)
    
    async def _send_attendance_event(self, event_type: str, member_id: int, biometric_data: str) -> bool:
        try:
            if not self.bearer_token:
                logger.error("No bearer token available for attendance event")
                return False
            
            url = f"{self.config.api_base}/api/v1/gateway/biometrics/{event_type}"
            headers = {
                "Authorization": f"Bearer {self.bearer_token}",
                "Idempotency-Key": str(uuid.uuid4())
            }
            payload = {
                "member_id": member_id,
                "biometric_data": biometric_data
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload, timeout=30) as response:
                    if response.status == 200:
                        data = await response.json()
                        if data.get("success"):
                            logger.info(f"Successfully sent {event_type} event for member {member_id}")
                            return True
                        else:
                            logger.error(f"Backend rejected {event_type} event: {data}")
                            return False
                    else:
                        logger.error(f"Failed to send {event_type} event: {response.status}")
                        return False
                        
        except Exception as e:
            logger.error(f"Error sending {event_type} event: {e}")
            return False
    
    async def _handle_reconnection(self) -> None:
        if self.reconnect_attempts >= self.config.max_reconnect_attempts:
            logger.error("Max reconnection attempts reached")
            return
        
        self.reconnect_attempts += 1
        logger.info(f"Attempting reconnection {self.reconnect_attempts}/{self.config.max_reconnect_attempts}")
        
        await asyncio.sleep(self.config.reconnect_delay)
        
        if await self.connect():
            logger.info("Reconnection successful")
        else:
            logger.warning("Reconnection failed")
    
    async def _notify_handlers(self, event_type: str, data: Any) -> None:
        if event_type in self.event_handlers:
            for handler in self.event_handlers[event_type]:
                try:
                    if asyncio.iscoroutinefunction(handler):
                        await handler(data)
                    else:
                        handler(data)
                except Exception as e:
                    logger.error(f"Error in event handler for {event_type}: {e}")
    
    def get_connection_status(self) -> Dict[str, Any]:
        return {
            "connected": self.is_connected,
            "subscribed": self.is_subscribed,
            "socket_id": self.socket_id,
            "has_bearer_token": self.bearer_token is not None,
            "reconnect_attempts": self.reconnect_attempts,
            "channel": self.config.channel_name
        }
