import json
import time
import threading
import logging
from collections import deque
from typing import Optional, Dict, Any
import uuid

import requests
import websocket

from config import WS_URL, API_BASE, ENABLE_WS_TRACE, SERIAL_NUMBER, WS_STATUS_CHECK_CHANNEL

HEARTBEAT_PAYLOAD = {
    "device_id": "sim-rpi-d450-001",
    "fw_version": "1.0.0",
    "ip": "192.168.1.50",
    "ts": "2025-08-20T13:20:22Z",
}

RECONNECT_DELAY = 5
RECONNECT_MAX_DELAY = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

def get_bearer_token_and_device_info(serial_number: str) -> dict:
    url = f"{API_BASE}/api/v1/gateway/biometrics/getAccessToken"
    payload = {"device_id": serial_number}
    try:
        r = requests.post(url, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        if not data.get("success") or "bearer_token" not in data:
            raise RuntimeError(f"Unexpected token response: {data}")

        device_info = data.get("device", {})
        tenant_id = device_info.get("tenant_id")
        branch_id = device_info.get("branch_id")

        if not tenant_id or not branch_id:
            raise RuntimeError(f"Missing device info: tenant_id={tenant_id}, branch_id={branch_id}")

        return {
            "bearer_token": data["bearer_token"],
            "tenant_id": tenant_id,
            "branch_id": branch_id,
            "channel_name": f"private-tenant.{tenant_id}.branch.{branch_id}"
        }
    except requests.exceptions.ConnectionError as e:
        raise RuntimeError(f"Cannot connect to API server at {API_BASE}: {e}")
    except requests.exceptions.Timeout as e:
        raise RuntimeError(f"API server timeout at {API_BASE}: {e}")
    except requests.exceptions.HTTPError as e:
        raise RuntimeError(f"API server error {r.status_code}: {e}")
    except Exception as e:
        raise RuntimeError(f"Bearer token request failed: {e}")

def authorize_channel(socket_id: str, channel_name: str, bearer_token: str) -> str:
    url = f"{API_BASE}/broadcasting/auth"
    headers = {"Authorization": f"Bearer {bearer_token}", "Content-Type": "application/json"}
    payload = {"channel_name": channel_name, "socket_id": socket_id}
    try:
        r = requests.post(url, headers=headers, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        if "auth" not in data:
            raise RuntimeError(f"Unexpected auth response: {data}")
        return data["auth"]
    except requests.exceptions.ConnectionError as e:
        raise RuntimeError(f"Cannot connect to API server at {API_BASE}: {e}")
    except requests.exceptions.Timeout as e:
        raise RuntimeError(f"API server timeout at {API_BASE}: {e}")
    except requests.exceptions.HTTPError as e:
        raise RuntimeError(f"Channel auth error {r.status_code}: {e}")
    except Exception as e:
        raise RuntimeError(f"Channel authorization failed: {e}")

def send_heartbeat(bearer_token: str, payload: dict) -> dict:
    url = f"{API_BASE}/api/v1/gateway/biometrics/heartbeat"
    headers = {"Authorization": f"Bearer {bearer_token}", "Content-Type": "application/json"}
    r = requests.post(url, headers=headers, json=payload, timeout=30)
    r.raise_for_status()
    return r.json()



class PusherClient:
    def __init__(self, ws_url: str, serial_number: str, heartbeat_payload: dict):
        self.ws_url = ws_url
        self.serial_number = serial_number
        self.heartbeat_payload = heartbeat_payload
        self.bearer_token: Optional[str] = None
        self.socket_id: Optional[str] = None
        self.channel_auth: Optional[str] = None
        self.channel_name: Optional[str] = None
        self.tenant_id: Optional[str] = None
        self.branch_id: Optional[str] = None
        self._subscribed = threading.Event()
        self.ws_app: Optional[websocket.WebSocketApp] = None
        self._should_run = True
        self._processed_event_lock = threading.Lock()
        self._processed_event_keys = set()
        self._processed_event_recent = deque()
        self._processed_event_recent_max = 512
        # Reconnect / backoff state
        self._backoff = RECONNECT_DELAY
        self._had_subscription = False
        # Status log loop guard
        self._status_thread_started = False
        # Status-check RPC (WS request/response)
        self.status_check_channel = WS_STATUS_CHECK_CHANNEL
        self._status_lock = threading.Lock()
        self._status_pending: Dict[str, Dict[str, Any]] = {}
        self._subscribed_channels = set()

        self._status_lock = threading.Lock()
        self._status_pending = {}  # request_id -> {"ev": Event, "resp": dict, "t0": float}


    @property
    def is_connected(self) -> bool:
        return self._subscribed.is_set()

    def on_open(self, ws):
        logger.info("[WS] Connection opened.")

    def on_error(self, ws, error):
        logger.error(f"[WS] Error: {error}")
        # Force the socket to close so run_forever exits and our run() loop can reconnect
        try:
            ws.close()
        except Exception:
            pass

    def on_close(self, ws, status_code, msg):
        logger.warning(f"[WS] Closed: code={status_code}, msg={msg}")
        self._subscribed.clear()
        # Do NOT reconnect from inside callbacks. The run() loop will handle reconnecting.


    def _status_loop(self):
        """Periodic status log so offline/online testing is visible in logs."""
        while self._should_run:
            try:
                logger.info(
                    f"[WS] Status: subscribed={self._subscribed.is_set()} "
                    f"socket_id={self.socket_id} channel={self.channel_name} "
                    f"token={'set' if bool(self.bearer_token) else 'none'}"
                )
            except Exception:
                pass
            time.sleep(60)



    def _handle_remote_door_open(self, data):
        try:
            logger.info(f"[WS] Received door.open event: {data}")

            # Run in background thread so we don't block WS callbacks
            def _run_handler():
                try:
                    from app import handle_remote_door_open
                    handle_remote_door_open(data)
                except Exception as e:
                    logger.error(f"[WS] Error running handle_remote_door_open: {e}")

            t = threading.Thread(target=_run_handler, daemon=True)
            t.start()

        except Exception as e:
            logger.error(f"[WS] Error handling door.open event: {e}")


    def on_message(self, ws, message: str):
        try:
            payload = json.loads(message)
        except Exception:
            logger.warning(f"[WS] Non-JSON message: {message}")
            return

        event = payload.get("event")
        data_field = payload.get("data")
        channel = payload.get("channel")

        parsed_data = None
        if isinstance(data_field, str):
            try:
                parsed_data = json.loads(data_field)
            except Exception:
                parsed_data = data_field
        else:
            parsed_data = data_field

        if event == "pusher:connection_established":
            self.socket_id = parsed_data.get("socket_id") if isinstance(parsed_data, dict) else None
            logger.info(f"[WS] Connection established. socket_id={self.socket_id}")
            if not self.socket_id:
                logger.error("[WS] No socket_id found; cannot proceed.")
                ws.close()
                return

            try:
                logger.info("[HTTP] Getting bearer token and device info...")
                auth_data = get_bearer_token_and_device_info(self.serial_number)
                self.bearer_token = auth_data["bearer_token"]
                self.tenant_id = auth_data["tenant_id"]
                self.branch_id = auth_data["branch_id"]
                self.channel_name = auth_data["channel_name"]
                logger.info("[HTTP] ✅ Bearer token obtained successfully")
                logger.info(f"[HTTP] ✅ Channel name: {self.channel_name}")

                logger.info("[HTTP] Authorizing channel...")
                self.channel_auth = authorize_channel(self.socket_id, self.channel_name, self.bearer_token)
                logger.info("[HTTP] ✅ Channel authorized successfully")
            except Exception as e:
                logger.error(f"[HTTP] ❌ Authorization flow failed: {e}")
                logger.error("[HTTP] This indicates the backend API is not responding or misconfigured")
                logger.error(f"[HTTP] API Base: {API_BASE}")
                logger.error(f"[HTTP] Serial Number: {self.serial_number}")
                logger.error(f"[HTTP] Channel: {self.channel_name}")
                ws.close()
                return

            subscribe_msg = {
                "event": "pusher:subscribe",
                "data": {
                    "channel": self.channel_name,
                    "auth": self.channel_auth,
                },
            }
            ws.send(json.dumps(subscribe_msg))
            logger.info(f"[WS] Sent subscribe for {self.channel_name}.")

            # Also subscribe to status-check channel if different
            if self.status_check_channel and self.status_check_channel != self.channel_name:
                self._subscribe_private_channel(self.status_check_channel)

            def delayed_heartbeat():
                time.sleep(0.3)
                try:
                    hb_resp = send_heartbeat(self.bearer_token, self.heartbeat_payload)
                    logger.info(f"[HTTP] Heartbeat response: {hb_resp}")
                except Exception as e:
                    logger.error(f"[HTTP] Heartbeat failed: {e}")

            threading.Thread(target=delayed_heartbeat, daemon=True).start()



        elif event in ("pusher_internal:subscription_succeeded", "pusher:subscription_succeeded"):
            # mark this channel as subscribed
            if channel:
                self._subscribed_channels.add(channel)

            # keep old behavior for main channel
            if channel == self.channel_name:
                self._subscribed.set()
                self._had_subscription = True
                self._backoff = RECONNECT_DELAY
                logger.info(f"[WS] Subscription succeeded for {channel}.")
            else:
                logger.info(f"[WS] Subscription succeeded for extra channel: {channel}")


        elif event == "Biometric request":
            self._handle_biometric_request(parsed_data)

        elif event == "biometric.member.update":
            self._handle_member_update(parsed_data)

        elif event == "biometric.checkin.queued":
            self._handle_attendance_queued("checkin", parsed_data)
        
        elif event == "biometric.checkout.queued":
            self._handle_attendance_queued("checkout", parsed_data)
        
        elif event == "biometric.checkin.processed":
            self._handle_attendance_processed("checkin", parsed_data)
        
        elif event == "biometric.checkout.processed":
            self._handle_attendance_processed("checkout", parsed_data)

        elif event == "door.open":
            self._handle_remote_door_open(parsed_data)

        elif event == "batch.member.update":
            # data is: {"member_ids": [...], "status": "...", "timestamp": "..."}
            self._handle_batch_member_update(parsed_data)

        elif event == "status-check-response":
            self._handle_status_check_response(parsed_data)

        else:
            logger.info(f"[WS] Event: {event} | Channel: {channel} | Data: {parsed_data}")

    def _subscribe_private_channel(self, channel: str):
        try:
            auth = authorize_channel(self.socket_id, channel, self.bearer_token)
            sub_msg = {
                "event": "pusher:subscribe",
                "data": {
                    "channel": channel,
                    "auth": auth,
                },
            }
            self.ws_app.send(json.dumps(sub_msg))
            logger.info(f"[WS] Sent subscribe for extra channel: {channel}")
        except Exception as e:
            logger.error(f"[WS] Failed to subscribe to extra channel {channel}: {e}")



    def status_check_ws(self, member_id: str, timeout: float = 0.6, channel_name: Optional[str] = None) -> Optional[dict]:
        """
        Send a WS status-check and wait for status-check-response.
        Returns response dict on success, or None if no response within timeout.
        """
        # Must be connected and subscribed
        if not self.ws_app or not self._subscribed.is_set():
            return None

        ch = channel_name or self.status_check_channel or self.channel_name
        if not ch:
            return None

        request_id = uuid.uuid4().hex
        ev = threading.Event()

        # Register pending request
        with self._status_lock:
            self._status_pending[request_id] = {"ev": ev, "resp": None, "t0": time.time()}
            # Prune stale entries to avoid leaks
            now = time.time()
            for rid in list(self._status_pending.keys()):
                if now - self._status_pending[rid].get("t0", now) > 10:
                    self._status_pending.pop(rid, None)

        msg = {
            "event": "client-device.status-check",
            "channel": ch,
            "data": json.dumps({
                "request_id": request_id,
                "member_id": str(member_id),
            }),
        }

        try:
            self.ws_app.send(json.dumps(msg))
        except Exception:
            with self._status_lock:
                self._status_pending.pop(request_id, None)
            return None

        # Wait for response
        if not ev.wait(timeout=timeout):
            with self._status_lock:
                self._status_pending.pop(request_id, None)
            return None

        with self._status_lock:
            entry = self._status_pending.pop(request_id, None)

        if not entry:
            return None
        return entry.get("resp")

    def _handle_status_check_response(self, data):
        """
        Receive: status-check-response
        Expected payload: { request_id, member_id, status, reason }
        """
        try:
            if isinstance(data, str):
                data = json.loads(data)
        except Exception:
            return

        if not isinstance(data, dict):
            return

        request_id = data.get("request_id") or data.get("requestId")
        if not request_id:
            return

        with self._status_lock:
            entry = self._status_pending.get(request_id)
            if not entry:
                return
            entry["resp"] = data
            entry["ev"].set()


    def _handle_biometric_request(self, data):
        try:
            logger.info(f"[WS] Received biometric request: {data}")

            if isinstance(data, str):
                data = json.loads(data)

            member_id = data.get("member_id")
            member_status = data.get("member_status", "unknown")
            request_type = data.get("type", "unknown")
            raw_is_staff = data.get("is_staff", False)

            # Robust conversion (handles True/False, "true"/"false", "1"/"0")
            if isinstance(raw_is_staff, str):
                is_staff = raw_is_staff.strip().lower() in ("1", "true", "yes", "y")
            else:
                is_staff = bool(raw_is_staff)

            if not member_id:
                logger.error("[WS] Biometric request missing member_id")
                return

            logger.info(
                f"[WS] Biometric request - Member ID: {member_id}, "
                f"Status: {member_status}, Type: {request_type}, is_staff={is_staff}"
            )

            # 🔒 Store flags for this member so _send_update can use them after enrollment
            try:
                from app import ENROLL_REQUEST_FLAGS
                ENROLL_REQUEST_FLAGS[str(member_id)] = {
                    "is_staff": is_staff,
                    "member_status": str(member_status),
                    "request_type": request_type,
                }
                logger.info(
                    f"[WS] Stored enroll flags for {member_id}: "
                    f"{ENROLL_REQUEST_FLAGS[str(member_id)]}"
                )
            except Exception as e:
                logger.error(f"[WS] Failed to store enroll flags for {member_id}: {e}")

            # Run handler in background thread to avoid blocking WebSocket/USB timing
            def _run_handler():
                try:
                    from app import handle_enrollment_message
                    handle_enrollment_message(str(member_id), f"Member {member_id}")
                    logger.info(f"[WS] Enrollment initiated for member {member_id}")
                except Exception as e:
                    logger.error(f"[WS] Error in enrollment handler: {e}")

            threading.Thread(
                target=_run_handler,
                daemon=True,
                name=f"EnrollHandler-{member_id}",
            ).start()
            logger.info(f"[WS] Spawned background thread for enrollment of member {member_id}")

        except Exception as e:
            logger.error(f"[WS] Error handling biometric request: {e}")


    def _handle_batch_member_update(self, data):
        """
        Handle WebSocket event: batch.member.update

        data example (already JSON-decoded here):
          {
            "member_ids": [15873, 16122, 16129, 16130, 16115],
            "status": "active",
            "timestamp": "2025-12-02T15:28:00.415371Z"
          }
        """
        try:
            logger.info(f"[WS] Received batch member update: {data}")

            # Ensure dict
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except Exception as e:
                    logger.error(f"[WS] Failed to parse batch member update data: {e}")
                    return

            member_ids = data.get("member_ids") or []
            status = data.get("status")
            ts = data.get("timestamp")

            if not member_ids:
                logger.error("[WS] Batch member update missing 'member_ids'")
                return

            logger.info(
                f"[WS] Batch member update: {len(member_ids)} members, "
                f"status={status}, ts={ts}"
            )

            # Delegate to app.py in a background thread to avoid circular import / blocking
            def _run_handler():
                try:
                    from app import handle_batch_member_status_update
                    handle_batch_member_status_update(data)
                    logger.info(
                        f"[WS] ✅ Processed batch member update for "
                        f"{len(member_ids)} members (status={status})"
                    )
                except Exception as e:
                    logger.error(f"[WS] Error in batch member update handler: {e}")

            threading.Thread(
                target=_run_handler,
                daemon=True,
                name="BatchMemberUpdateRealtime",
            ).start()

        except Exception as e:
            logger.error(f"[WS] Error handling batch member update: {e}")


    def _handle_member_update(self, data):
        """
        Handle biometric.member.update from Pusher.
        Supports both:
        - OLD flat payload
        - NEW nested { member: {...}, data: {...} } payload
        """

        try:
            logger.info(f"[WS] Received member update raw: {data}")

            # Ensure dict
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except Exception as e:
                    logger.error(f"[WS] Failed to parse member update data: {e}")
                    return

            # --- NORMALIZE PAYLOAD INTO FLAT FORMAT ---

            normalized = {}

            # Pass-through common fields
            normalized["tenant_id"] = data.get("tenant_id")
            normalized["branch_id"] = data.get("branch_id")
            normalized["timestamp"] = data.get("timestamp")
            normalized["is_staff"] = data.get("is_staff", False)

            # New format: data["member"] { id, name, status }
            member_obj = data.get("member", {})

            normalized["member_id"] = data.get("member_id") or member_obj.get("id")
            normalized["member_name"] = data.get("member_name") or member_obj.get("name")
            normalized["status"] = data.get("status") or member_obj.get("status")

            # Extra data
            normalized["extra"] = data.get("extra") or data.get("data") or {}

            # face_id might be missing in the new payload
            normalized["biometric_data"] = data.get("biometric_data")

            # Validate final result
            if not normalized["member_id"]:
                logger.error("[WS] Member update payload missing member_id (even after normalization)")
                return

            logger.info(f"[WS] Normalized member update: {normalized}")

            # --- BACKGROUND HANDLER CALL ---
            def _run_handler():
                try:
                    from app import handle_member_update_realtime
                    handle_member_update_realtime(normalized)
                    logger.info(
                        f"[WS] ? Processed realtime member update for {normalized['member_id']}"
                    )
                except Exception as e:
                    logger.error(f"[WS] Error in realtime member update handler: {e}")

            threading.Thread(
                target=_run_handler,
                daemon=True,
                name=f"MemberUpdateRealtime-{normalized['member_id']}",
            ).start()

        except Exception as e:
            logger.error(f"[WS] Error handling member update: {e}")

    def _handle_attendance_queued(self, event_type: str, data):
        """
        Handle WebSocket .queued events (biometric.checkin.queued or biometric.checkout.queued).
        These events confirm that the server has queued the attendance event.
        We don't mark synced yet - wait for .processed event.
        """
        try:
            logger.info(f"[WS] Received {event_type}.queued event: {data}")
            
            if isinstance(data, str):
                data = json.loads(data)
            
            member_id = data.get("member_id")
            timestamp = data.get("timestamp") or data.get("time")
            
            if member_id:
                logger.info(f"[WS] ✅ {event_type} queued for member {member_id} (timestamp: {timestamp})")
            else:
                logger.warning(f"[WS] ⚠️ {event_type}.queued event missing member_id: {data}")
                
        except Exception as e:
            logger.error(f"[WS] Error handling {event_type}.queued event: {e}")

    def _handle_attendance_processed(self, event_type: str, data):
        """
        Handle WebSocket .processed events (biometric.checkin.processed or biometric.checkout.processed).
        These events confirm that the server has processed the attendance event.
        Mark the local record as synced idempotently.
        """
        try:
            logger.info(f"[WS] Received {event_type}.processed event: {data}")
            
            if isinstance(data, str):
                data = json.loads(data)
            
            member_id = data.get("member_id")
            timestamp = data.get("timestamp") or data.get("time")
            
            if not member_id:
                logger.warning(f"[WS] ⚠️ {event_type}.processed event missing member_id: {data}")
                return
            
            event_id = data.get("event_id") or data.get("id")
            base_timestamp = timestamp or data.get("processed_at") or data.get("created_at")
            event_key = None
            if event_id:
                event_key = f"{event_type}:{event_id}"
            elif base_timestamp:
                event_key = f"{event_type}:{member_id}:{base_timestamp}"
            else:
                event_key = f"{event_type}:{member_id}:{json.dumps(data, sort_keys=True)}"
            
            if not self._register_processed_event(event_key):
                logger.info(f"[WS] ℹ️ Duplicate {event_type}.processed event ignored (key={event_key})")
                return
            
            # Import here to avoid circular imports
            from database import db_service
            
            # Mark attendance as synced idempotently
            # This will find the most recent unsynced record for this member and event type
            if hasattr(db_service, "mark_attendance_processed_by_member"):
                success = db_service.mark_attendance_processed_by_member(
                    member_id=str(member_id),
                    event_type=event_type,
                    timestamp=timestamp
                )
                if success:
                    logger.info(f"[WS] ✅ Marked {event_type} as synced for member {member_id} (timestamp: {timestamp})")
                else:
                    logger.info(f"[WS] ℹ️ No unsynced {event_type} record found for member {member_id} (may already be synced)")
            else:
                logger.warning(f"[WS] ⚠️ Database service does not have mark_attendance_processed_by_member method")
                
        except Exception as e:
            logger.error(f"[WS] Error handling {event_type}.processed event: {e}")
            import traceback
            logger.error(f"[WS] Traceback: {traceback.format_exc()}")

    def _register_processed_event(self, event_key: str) -> bool:
        """Return True if the event_key has not been seen recently and register it."""
        with self._processed_event_lock:
            if event_key in self._processed_event_keys:
                return False
            self._processed_event_keys.add(event_key)
            self._processed_event_recent.append(event_key)
            if len(self._processed_event_recent) > self._processed_event_recent_max:
                oldest = self._processed_event_recent.popleft()
                self._processed_event_keys.discard(oldest)
            return True

    def run(self):
        websocket.enableTrace(ENABLE_WS_TRACE)

        # Start status logger once
        if not self._status_thread_started:
            self._status_thread_started = True
            threading.Thread(target=self._status_loop, daemon=True).start()

        # Main reconnect loop
        while self._should_run:
            # Reset per-connection state
            self._subscribed.clear()
            self._had_subscription = False
            self.socket_id = None
            self.channel_auth = None

            try:
                logger.info(f"[WS] Connecting to {self.ws_url} ...")

                self.ws_app = websocket.WebSocketApp(
                    self.ws_url,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )

                # Block here until disconnected or error
                self.ws_app.run_forever(ping_interval=25, ping_timeout=10)

            except Exception as e:
                logger.error(f"[WS] run_forever crashed: {e}", exc_info=True)

            if not self._should_run:
                break

            # Backoff logic:
            # - If we never subscribed, increase backoff
            # - If we did subscribe, keep backoff small
            if not self._had_subscription:
                self._backoff = min(self._backoff * 2, RECONNECT_MAX_DELAY)
            else:
                self._backoff = RECONNECT_DELAY

            logger.info(f"[WS] Reconnecting in {self._backoff} seconds...")
            time.sleep(self._backoff)


    def stop(self):
        self._should_run = False
        self._subscribed.clear()
        if self.ws_app:
            self.ws_app.close()


def main():
    client = PusherClient(WS_URL, SERIAL_NUMBER, HEARTBEAT_PAYLOAD)
    try:
        client.run()
    except KeyboardInterrupt:
        logger.info("Interrupted by user, shutting down...")
        client.stop()

if __name__ == "__main__":
    main()
    
