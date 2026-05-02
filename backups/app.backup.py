import os
import time
import threading
import logging
from typing import Optional, Callable, List
from datetime import datetime
from collections import deque

import numpy as np
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO

from facedb import FaceDB
from database import db_service, Member, AttendanceRecord
from sync_service import SyncService
from authenticate import PusherClient
# NOTE: WEB_PORT and RSID_PORT are now separate in config.py
from config import WS_URL, API_BASE, SERIAL_NUMBER, HEARTBEAT_DEVICE_ID, WEB_PORT, RSID_PORT, DB_PATH

class WebLogHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.logs = deque(maxlen=100)

    def emit(self, record):
        log_entry = {
            'timestamp': datetime.fromtimestamp(record.created).strftime('%H:%M:%S'),
            'level': record.levelname,
            'message': record.getMessage(),
            'full_time': datetime.fromtimestamp(record.created).isoformat()
        }
        self.logs.append(log_entry)
        try:
            if 'socketio' in globals() and hasattr(socketio, 'emit'):
                socketio.emit('log_update', log_entry)
        except:
            pass

web_log_handler = WebLogHandler()
web_log_handler.setLevel(logging.INFO)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)
logger.addHandler(web_log_handler)

try:
    import rsid_py
    CAMERA_AVAILABLE = True
    logger.info("Intel F455 camera package loaded successfully")
except ImportError as e:
    rsid_py = None
    CAMERA_AVAILABLE = False
    logger.warning(f"Intel F455 camera not available: {e}")
    logger.warning("System will run in simulation mode")

class DoorController:
    def __init__(self):
        self.is_open = False
        self.open_duration = 3

    def trigger_open(self):
        if self.is_open:
            return
        self.is_open = True
        logger.info("Door opened")
        threading.Timer(self.open_duration, self._close_door).start()

    def _close_door(self):
        self.is_open = False
        logger.info("Door closed")

def sync_biometric_to_facedb(member_id: str, face_info: bytes,
                             version: Optional[int] = None,
                             features_type: Optional[int] = None,
                             flags: Optional[int] = None) -> bool:
    """
    Keeps your existing sync path working, but if metadata is available we save it too.
    """
    try:
        member = db_service.get_member(member_id)
        if not member:
            return False
        face_db.upsert_user(member_id, member.name or member_id)
        face_vec = np.frombuffer(face_info, dtype=np.float32)

        # Fallbacks if upstream didn’t provide metadata
        v = version if version is not None else 1
        ft = features_type if features_type is not None else 0
        fl = flags if flags is not None else 0

        face_db.save_faceprints(
            user_id=member_id,
            version=v,
            features_type=ft,
            flags=fl,
            enroll_vec=face_vec,
            adapt_nomask=face_vec,
            adapt_mask=np.zeros_like(face_vec)
        )
        return True
    except Exception as e:
        logger.error(f"Failed to sync biometric for {member_id}: {e}")
        return False

def rebuild_facedb_index():
    try:
        members = db_service.list_members()
        success_count = 0
        for member in members:
            if member.face_info:
                if sync_biometric_to_facedb(member.id, member.face_info):
                    success_count += 1
        logger.info(f"Facedb index rebuilt: {success_count} members")
        return True
    except Exception as e:
        logger.error(f"Failed to rebuild facedb index: {e}")
        return False

def _store_extracted_prints(user_id: str, extracted_prints) -> None:
    """
    Persist SDK faceprints (host-mode) into both:
    - your main DB (as raw float32 blob)
    - FaceDB index (with real metadata)
    """
    vec = np.asarray(extracted_prints.features, dtype=np.float32)
    # 1) Save raw vector to your main DB
    db_service.save_member_biometric(user_id, vec.tobytes())
    # 2) Upsert into FaceDB with true metadata
    m = db_service.get_member(user_id)
    face_db.upsert_user(user_id, m.name if m else user_id)
    face_db.save_faceprints(
        user_id=user_id,
        version=extracted_prints.version,
        features_type=extracted_prints.features_type,
        flags=extracted_prints.flags,
        enroll_vec=vec,
        adapt_nomask=vec,
        adapt_mask=np.zeros_like(vec)
    )

class HostModeLoop:
    """
    Converts your loop from device-mode to host-mode (FaceAuthenticator + on-host matching)
    while keeping your existing API, logs, and simulation behavior.
    """
    def __init__(self, rsid_serial_path: str, on_success: Callable[[str], None], db: FaceDB):
        self.serial_path = rsid_serial_path
        self.on_success = on_success
        self.db = db
        self.mode = "auth"
        self.current_user_id = None
        self.is_running = False
        self._thread = None

        self._fa = None                # rsid_py.FaceAuthenticator
        self._lock = threading.Lock()  # serialize camera access
        # New Guard Rails
        self._op_inflight = False           # true while a capture is running
        self._op_guard_timeout = 10.0       # seconds to wait for callback before retry

    # Exposed to /api/status to report *real* readiness
    def ok(self) -> bool:
        if not CAMERA_AVAILABLE or self._fa is None:
            return False
        # If we’re mid-capture, don’t poke the device; just say “looks okay”
        if self._op_inflight:
            return True
        try:
            # Lightweight sanity ping
            _ = self._fa.query_device_config()
            return True
        except Exception:
            return False

    def start(self):
        if self.is_running:
            return
        self.is_running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        logger.info("Host mode loop started")

    def stop(self):
        self.is_running = False
        if self._thread:
            self._thread.join(timeout=5)

    def set_mode(self, mode: str, user_id: Optional[str] = None):
        self.mode = mode
        self.current_user_id = user_id
        logger.info(f"Mode: {mode}" + (f" for {user_id}" if user_id else ""))
        try:
            if 'socketio' in globals() and hasattr(socketio, 'emit'):
                socketio.emit('mode_update', self.get_mode())
        except:
            pass

    def get_mode(self):
        return {
            "mode": self.mode,
            "user_id": self.current_user_id,
            "is_running": self.is_running
        }

    def _configure_device(self):
        cfg = rsid_py.DeviceConfig()
        cfg.algo_flow = rsid_py.AlgoFlow.All
        cfg.security_level = rsid_py.SecurityLevel.High
        cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.High
        self._fa.set_device_config(cfg)
        current = self._fa.query_device_config()
        logger.info("F455 device configured: %s", current)

    def _run_loop(self):
        if not CAMERA_AVAILABLE:
            logger.warning("Camera not available - running in simulation mode")
            while self.is_running:
                try:
                    if self.mode == "enroll" and self.current_user_id:
                        self._handle_enrollment_simulation()
                    elif self.mode == "auth":
                        self._handle_authentication_simulation()
                    else:
                        time.sleep(0.1)
                except Exception as e:
                    logger.error(f"Error in simulation mode: {e}")
                    time.sleep(1)
            return

        while self.is_running:
                try:
                    with rsid_py.FaceAuthenticator(self.serial_path) as fa:
                        self._fa = fa
                        logger.info(f"Intel F455 camera connected on {self.serial_path}")
                        self._configure_device()

                        while self.is_running:
                            try:
                                if self.mode == "enroll" and self.current_user_id:
                                    self._handle_enrollment_host()
                                elif self.mode == "auth":
                                    self._handle_authentication_host()
                                    time.sleep(0.05)  # tiny idle
                                else:
                                    time.sleep(0.1)
                            except Exception as e:
                                # Break inner loop to force a clean reopen
                                logger.error(f"Error in host mode loop: {e}")
                                break
                except Exception as e:
                    logger.error(f"Failed to initialize camera on {self.serial_path}: {e}")
                finally:
                    self._fa = None
                    self._op_inflight = False
                # brief backoff before retrying open
                time.sleep(1.0)

    # ---------- Host-mode (real device - fixed) ----------
    def _handle_enrollment_host(self):
        uid = self.current_user_id
        if not uid or self._op_inflight:
            time.sleep(0.05)
            return

        def on_progress(p):
            logger.info(f"[enroll] progress: {p}")

        done = threading.Event()

        def on_result(status, extracted_prints):
            try:
                logger.info(f"[enroll] result: {status}")
                if status == rsid_py.EnrollStatus.Success:
                    _store_extracted_prints(uid, extracted_prints)
                    logger.info(f"Enrollment successful for {uid}")
                    self.set_mode("auth")
                    emit_stats_update()
                else:
                    logger.warning(f"Enrollment failed for {uid}: {status}")
            except Exception as e:
                logger.error(f"Enrollment storage error for {uid}: {e}")
            finally:
                self._op_inflight = False
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_enroll(on_progress=on_progress, on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            logger.error(f"_handle_enrollment_host: start error: {e}")
            return

        # Wait for callback or timeout; prevents overlapping sessions
        if not done.wait(self._op_guard_timeout):
            logger.warning("[enroll] timed out waiting for device callback")
            self._op_inflight = False
            time.sleep(0.2)

    def _handle_authentication_host(self):
        if self._op_inflight:
            time.sleep(0.02)
            return

        best_user, best_score = None, -1e9
        done = threading.Event()

        def on_result(status, new_prints):
            nonlocal best_user, best_score
            try:
                if status != rsid_py.AuthenticateStatus.Success:
                    logger.debug(f"[auth] capture failed: {status}")
                    return

                new_vec = np.asarray(new_prints.features, dtype=np.float32)
                try:
                    candidates = [uid for uid, _d in face_db.search(new_vec, k=10)]
                except Exception:
                    candidates = []

                if not candidates:
                    members = db_service.list_members()
                    candidates = [m.id for m in members if m.face_info]

                updated = rsid_py.Faceprints()
                for uid in candidates:
                    rec = db_service.get_member(uid)
                    if not rec or not rec.face_info:
                        continue

                    # Prefer FaceDB metadata if available
                    rec_fp = face_db.load_faceprints(uid)
                    existing = rsid_py.Faceprints()
                    if rec_fp:
                        existing.version = rec_fp["version"]
                        existing.features_type = rec_fp["features_type"]
                        existing.flags = rec_fp["flags"]
                        existing.enroll_descriptor = list(rec_fp["enroll"])
                        existing.adaptive_descriptor_nomask = list(rec_fp["adapt_nomask"])
                        existing.adaptive_descriptor_withmask = list(rec_fp["adapt_mask"])
                    else:
                        enroll_vec = np.frombuffer(rec.face_info, dtype=np.float32)
                        existing.version = new_prints.version
                        existing.features_type = new_prints.features_type
                        existing.flags = new_prints.flags
                        existing.enroll_descriptor = list(enroll_vec)
                        existing.adaptive_descriptor_nomask = list(enroll_vec)
                        existing.adaptive_descriptor_withmask = [0.0] * len(enroll_vec)

                    res = self._fa.match_faceprints(new_prints, existing, updated)
                    logger.info(f"[auth] user={uid} success={res.success} score={res.score}")
                    if res.success and res.score > best_score:
                        best_user, best_score = uid, res.score

                if best_user:
                    logger.info(f"[auth] ✅ IDENTIFIED {best_user} (score={best_score})")
                    self.on_success(best_user)
                    self._log_attendance(best_user, "checkin")
                else:
                    logger.debug("[auth] no match")

            except Exception as e:
                logger.error(f"[auth] error during matching: {e}")
            finally:
                self._op_inflight = False
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_auth(on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            logger.error(f"_handle_authentication_host: start error: {e}")
            return

        # Wait for the device to finish this capture (or time out)
        if not done.wait(self._op_guard_timeout):
            logger.warning("[auth] timed out waiting for device callback")
            self._op_inflight = False
            time.sleep(0.1)

    # ---------- Simulation mode (unchanged except timing tweaks) ----------
    def _handle_enrollment_simulation(self):
        logger.info(f"SIMULATION: Enrollment for {self.current_user_id}")
        dummy_face_data = np.random.rand(515).astype(np.float32)
        face_info_bytes = dummy_face_data.tobytes()

        if db_service.save_member_biometric(self.current_user_id, face_info_bytes):
            sync_biometric_to_facedb(self.current_user_id, face_info_bytes)
            logger.info(f"SIMULATION: Enrollment successful for {self.current_user_id}")
            self.set_mode("auth")
            emit_stats_update()
        else:
            logger.error(f"SIMULATION: Failed to save biometric for {self.current_user_id}")
        time.sleep(2)

    def _handle_authentication_simulation(self):
        time.sleep(30)
        import random
        if random.random() < 0.2:
            members = db_service.list_members()
            enrolled_members = [m for m in members if m.face_info]
            if enrolled_members:
                test_user = enrolled_members[0]
                logger.info(f"SIMULATION: Authentication successful for {test_user.id}")
                self.on_success(test_user.id)
                self._log_attendance(test_user.id, "checkin")
        else:
            logger.debug("SIMULATION: Waiting for face scan...")

    def _log_attendance(self, user_id: str, event_type: str):
        try:
            record = AttendanceRecord(
                member_id=user_id,
                event_type=event_type,
                timestamp=datetime.utcnow().isoformat(),
                status="success",
                device_id=HEARTBEAT_DEVICE_ID
            )
            db_service.record_attendance(record)
            logger.info(f"Attendance logged: {event_type} for {user_id}")
        except Exception as e:
            logger.error(f"Failed to log attendance: {e}")

app = Flask(__name__)
app.config['SECRET_KEY'] = 'we-can-put-whatever-secret-key-well-this-also-can-be-a-secret'
socketio = SocketIO(app, cors_allowed_origins="*")

door = DoorController()
face_db = FaceDB(os.getenv("DB_PATH", "faceprints.sqlite"))
sync_service = SyncService()

bearer_token = None
websocket_client = None

def perform_sync(is_full_sync=True):
    global bearer_token
    try:
        if not bearer_token:
            return False

        data = sync_service.full_sync_sync(bearer_token) if is_full_sync else sync_service.incremental_sync(bearer_token)
        if not data or not data.get("success"):
            return False

        members = data.get("members", [])
        processed = 0

        for member_data in members:
            member_id = str(member_data.get("id"))
            member_name = member_data.get("name", f"Member {member_id}")
            member_status = member_data.get("status", "active")
            biometric_data = member_data.get("biometric_data")

            member = Member(id=member_id, name=member_name, status=member_status)

            existing_member = db_service.get_member(member_id)
            if existing_member:
                member.face_info = existing_member.face_info
                db_service.update_member(member)
            else:
                db_service.create_member(member)

            if biometric_data and isinstance(biometric_data, dict):
                face_info = biometric_data.get("face_info")
                if face_info:
                    try:
                        if isinstance(face_info, str):
                            import base64
                            face_info_bytes = base64.b64decode(face_info)
                        else:
                            face_info_bytes = face_info
                        db_service.save_member_biometric(member_id, face_info_bytes)
                    except Exception:
                        pass

            processed += 1

        if is_full_sync:
            rebuild_facedb_index()
            logger.info(f"Full sync completed: {processed} members")
        else:
            logger.info(f"Incremental sync completed: {processed} updates")

        return True
    except Exception as e:
        logger.error(f"Sync error: {e}")
        return False

def initialize_system():
    global bearer_token, websocket_client, channel_name
    try:
        if CAMERA_AVAILABLE:
            logger.info("Intel F455 camera package available")
        else:
            logger.warning("Intel F455 camera NOT available - running in simulation mode")

        try:
            heartbeat_payload = {
                "device_id": HEARTBEAT_DEVICE_ID,
                "fw_version": "1.0.0",
                "ip": "192.168.1.50",
                "ts": datetime.utcnow().isoformat() + "Z",
            }

            websocket_client = PusherClient(WS_URL, SERIAL_NUMBER, heartbeat_payload)
            ws_thread = threading.Thread(target=websocket_client.run, daemon=True)
            ws_thread.start()

            logger.info("WebSocket thread started, waiting for connection and subscription...")

            if websocket_client._subscribed.wait(timeout=60):
                logger.info("✅ WebSocket completed full connection flow:")
                bearer_token = websocket_client.bearer_token
                if bearer_token:
                    logger.info("✅ Bearer token is now available for sync operations")
                else:
                    logger.warning("⚠️ WebSocket connected but bearer token not available")
            else:
                logger.warning("⚠️ WebSocket connection flow timeout after 60 seconds")

        except Exception as e:
            logger.error(f"❌ Error setting up WebSocket: {e}")
            import traceback
            logger.error(f"WebSocket traceback: {traceback.format_exc()}")

        if websocket_client and websocket_client.bearer_token:
            bearer_token = websocket_client.bearer_token
            logger.info("Step 2: Performing initial sync with WebSocket bearer token...")
            try:
                if perform_sync(is_full_sync=True):
                    logger.info("✅ Initial sync completed successfully")
                else:
                    logger.warning("⚠️ Full sync failed - you can manually sync later via /api/sync")
            except Exception as e:
                logger.warning(f"⚠️ Error during sync: {e}")
        else:
            logger.warning("⚠️ Skipping initial sync - WebSocket flow incomplete")

        logger.info("🎉 System initialization completed")
        return True

    except Exception as e:
        logger.error(f"❌ System initialization failed: {e}")
        import traceback
        logger.error(f"Full traceback: {traceback.format_exc()}")
        return False

# Start the host-mode loop using the *serial path* (RSID_PORT), not the web port.
loop = HostModeLoop(RSID_PORT, on_success=lambda uid: door.trigger_open(), db=face_db)
loop.start()

def start_system():
    def init_thread():
        time.sleep(2)
        initialize_system()
    threading.Thread(target=init_thread, daemon=True).start()

start_system()

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/config")
def config_page():
    return render_template("config.html")

@app.post("/api/mode")
def api_mode():
    data = request.get_json(force=True) or {}
    mode = data.get("mode")
    user_id = data.get("user_id")

    if mode == "enroll":
        loop.set_mode("enroll", user_id=user_id)
        return jsonify({"ok": True, "mode": "enroll", "user_id": user_id})
    elif mode == "auth":
        loop.set_mode("auth")
        return jsonify({"ok": True, "mode": "auth"})
    else:
        return jsonify({"error": "Invalid mode"}), 400

@app.get("/api/mode")
def api_get_mode():
    return jsonify(loop.get_mode())

@app.get("/api/status")
def api_status():
    try:
        members = db_service.list_members()
        enrolled_members = [m for m in members if m.face_info]

        ws_status = "disconnected"
        ws_details = {}
        if websocket_client:
            try:
                ws_status = "connected" if websocket_client._subscribed.is_set() else "connecting"
                ws_details = {
                    "url": WS_URL,
                    "channel": getattr(websocket_client, 'channel_name', 'not_set'),
                    "subscribed": websocket_client._subscribed.is_set(),
                }
            except Exception:
                ws_status = "error"

        # camera_available = import success; camera_ready = actual device opened and pinged
        camera_ready = loop.ok()

        return jsonify({
            "camera_available": CAMERA_AVAILABLE,
            "camera_ready": camera_ready,
            "camera_status": "ready" if camera_ready else ("simulation_mode" if not CAMERA_AVAILABLE else "not_ready"),
            "mode": loop.get_mode(),
            "door_open": door.is_open,
            "total_members": len(members),
            "enrolled_members": len(enrolled_members),
            "bearer_token_available": bool(bearer_token),
            "websocket_status": ws_status,
            "websocket_details": ws_details,
            "config": {
                "api_base": API_BASE,
                "serial_number": SERIAL_NUMBER,
                "ws_url": WS_URL,
                "channel_name": getattr(websocket_client, 'channel_name', 'dynamic'),
                "heartbeat_device_id": HEARTBEAT_DEVICE_ID,
                "rsid_port": RSID_PORT
            }
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.get("/api/websocket/config")
def api_get_websocket_config():
    try:
        return jsonify({
            "ws_url": WS_URL,
            "api_base": API_BASE,
            "serial_number": SERIAL_NUMBER,
            "channel_name": getattr(websocket_client, 'channel_name', 'dynamic'),
            "heartbeat_device_id": HEARTBEAT_DEVICE_ID
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.post("/api/websocket/config")
def api_set_websocket_config():
    try:
        data = request.get_json(force=True) or {}

        required_fields = ["ws_url", "api_base", "serial_number", "heartbeat_device_id"]
        for field in required_fields:
            if not data.get(field):
                return jsonify({"error": f"Missing required field: {field}"}), 400

        import re
        url_pattern = re.compile(r'^https?://|^wss?://')
        if not url_pattern.match(data.get("ws_url", "")):
            return jsonify({"error": "Invalid WebSocket URL format"}), 400
        if not url_pattern.match(data.get("api_base", "")):
            return jsonify({"error": "Invalid API Base URL format"}), 400

        success = update_config_file(data)
        if not success:
            return jsonify({"error": "Failed to update configuration file"}), 500

        logger.info("Configuration updated successfully")

        return jsonify({
            "success": True,
            "message": "Configuration updated successfully. Restart the application to apply changes.",
            "config": {
                "ws_url": data.get("ws_url"),
                "api_base": data.get("api_base"),
                "serial_number": data.get("serial_number"),
                "heartbeat_device_id": data.get("heartbeat_device_id")
            }
        })
    except Exception as e:
        logger.error(f"Error updating configuration: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/restart")
def api_restart_application():
    try:
        logger.info("Application restart requested via API")

        def delayed_restart():
            import time
            time.sleep(2)
            logger.info("Restarting application...")
            os._exit(0)

        import threading
        threading.Thread(target=delayed_restart, daemon=True).start()

        return jsonify({
            "success": True,
            "message": "Application restart scheduled. Please wait a moment..."
        })
    except Exception as e:
        logger.error(f"Error restarting application: {e}")
        return jsonify({"error": str(e)}), 500

def update_config_file(config_data):
    try:
        config_path = os.path.join(os.path.dirname(__file__), 'config.py')

        backup_path = config_path + '.backup'
        try:
            with open(config_path, 'r') as src, open(backup_path, 'w') as dst:
                dst.write(src.read())
        except Exception as e:
            logger.warning(f"Could not create config backup: {e}")

        with open(config_path, 'r') as f:
            content = f.read()

        config_updates = {
            'WS_URL': config_data.get('ws_url'),
            'API_BASE': config_data.get('api_base'),
            'SERIAL_NUMBER': config_data.get('serial_number'),
            'HEARTBEAT_DEVICE_ID': config_data.get('heartbeat_device_id')
        }

        import re
        for key, value in config_updates.items():
            if value:
                escaped_value = re.escape(f'"{value}"')
                pattern = rf'^{key}\s*=\s*["\'][^"\']*["\']'
                replacement = f'{key} = "{value}"'
                content = re.sub(pattern, replacement, content, flags=re.MULTILINE)

        with open(config_path, 'w') as f:
            f.write(content)

        logger.info(f"Configuration file updated: {config_path}")
        return True

    except Exception as e:
        logger.error(f"Failed to update config file: {e}")
        return False

def emit_stats_update():
    """Emit real-time stats update via websocket"""
    try:
        members = db_service.list_members()
        enrolled_members = [m for m in members if m.face_info]

        stats_data = {
            "total_members": len(members),
            "enrolled_members": len(enrolled_members),
            "camera_available": CAMERA_AVAILABLE,
            "camera_ready": loop.ok(),
            "mode": loop.get_mode()
        }

        if 'socketio' in globals() and hasattr(socketio, 'emit'):
            socketio.emit('stats_update', stats_data)
    except Exception as e:
        logger.error(f"Failed to emit stats update: {e}")

@app.get("/api/logs")
def api_get_logs():
    try:
        return jsonify(list(web_log_handler.logs))
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.get("/api/users")
def api_get_users():
    try:
        members = db_service.list_members()
        users = []
        for member in members:
            users.append({
                "id": member.id,
                "member_id": member.id,
                "name": member.name,
                "status": member.status,
                "has_biometric": bool(member.face_info)
            })
        return jsonify({"success": True, "users": users, "total": len(users)})
    except Exception as e:
        logger.error(f"Error fetching users from local database: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/enroll")
def api_enroll_user():
    try:
        data = request.get_json()
        if not data or "user_id" not in data:
            return jsonify({"error": "user_id is required"}), 400

        user_id = data["user_id"]
        user_name = data.get("user_name", user_id)

        loop.set_mode("enroll", user_id=user_id)

        existing_member = db_service.get_member(user_id)
        if not existing_member:
            member = Member(id=user_id, name=user_name, status="active")
            db_service.create_member(member)
            logger.info(f"Created local member: {user_id}")

        logger.info(f"Started enrollment for user: {user_id}")
        socketio.emit('mode_update', loop.get_mode())

        return jsonify({"success": True, "message": f"Enrollment started for {user_name}", "mode": loop.get_mode()})
    except Exception as e:
        logger.error(f"Error starting enrollment: {e}")
        return jsonify({"error": str(e)}), 500

@socketio.on('connect')
def handle_connect():
    logger.info("Client connected to web interface")
    socketio.emit('status', {'msg': 'Connected to gym management system'})
    emit_stats_update()
    socketio.emit('mode_update', loop.get_mode())

@socketio.on('disconnect')
def handle_disconnect():
    logger.info("Client disconnected from web interface")

@socketio.on('get_status')
def handle_get_status():
    emit_stats_update()

def handle_enrollment_message(user_id: str, user_name: str = None):
    try:
        logger.info(f"Received enrollment request from WebSocket for user: {user_id}")

        existing_member = db_service.get_member(user_id)
        if not existing_member:
            logger.info(f"User {user_id} not found in local database, creating new member...")
            member = Member(id=user_id, name=user_name or f"Member {user_id}", status="active")
            if db_service.create_member(member):
                logger.info(f"✅ Created local member: {user_id} ({member.name})")
            else:
                logger.error(f"❌ Failed to create local member: {user_id}")
                return
        else:
            logger.info(f"Found existing member: {user_id} ({existing_member.name})")

        loop.set_mode("enroll", user_id)
        logger.info(f"System set to enrollment mode for user: {user_id}")
        try:
            socketio.emit('mode_update', loop.get_mode())
            logger.info("Sent mode update to web interface")
        except Exception as e:
            logger.warning(f"Failed to emit mode update: {e}")
        emit_stats_update()
    except Exception as e:
        logger.error(f"❌ Failed to handle enrollment message: {e}")

def periodic_stats_update():
    while True:
        try:
            time.sleep(10)
            emit_stats_update()
        except Exception as e:
            logger.error(f"Error in periodic stats update: {e}")

stats_thread = threading.Thread(target=periodic_stats_update, daemon=True)
stats_thread.start()

if __name__ == "__main__":
    logger.info("Starting Gym Management System...")
    logger.info(f"Face database: {DB_PATH}")
    logger.info(f"Web interface: http://localhost:{WEB_PORT}")

    if not CAMERA_AVAILABLE:
        logger.warning("=" * 60)
        logger.warning("CAMERA NOT AVAILABLE - RUNNING IN SIMULATION MODE")
        logger.warning("- Check /api/status for system status")
        logger.warning("=" * 60)

    try:
        socketio.run(app, host='0.0.0.0', port=WEB_PORT, debug=False, allow_unsafe_werkzeug=True)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        loop.stop()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        loop.stop()
