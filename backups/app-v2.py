import os
import sys
import time
import threading
import logging
import argparse
import shutil
import tempfile
from typing import Optional, Callable, List, Dict, Any
from datetime import datetime, timezone, timedelta
from collections import deque

import numpy as np
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO

# ------------------------------------------------------------------------------
# Imports from local modules
# ------------------------------------------------------------------------------
from facedb import FaceDB
from database import db_service, Member, AttendanceRecord
from sync_service import SyncService
from authenticate import PusherClient
from doorio import sender_from_env, build_open_payload

# ------------------------------------------------------------------------------
# Configuration
# ------------------------------------------------------------------------------
from config import (
    WS_URL, API_BASE, SERIAL_NUMBER, HEARTBEAT_DEVICE_ID, WEB_PORT, RSID_PORT, DB_PATH,
    DEVICE_TYPE, AUTO_CHECKOUT_ENABLED, AUTO_CHECKOUT_TIMEOUT_HOURS, ATTENDANCE_SYNC_INTERVAL_HOURS,
    HEARTBEAT_INTERVAL_MINUTES, RSID_CAMERAS
)

# ------------------------------------------------------------------------------
# Setup Logging & Door IO
# ------------------------------------------------------------------------------
door_sender = sender_from_env()
import atexit
atexit.register(door_sender.stop)

GATE_TO_DOOR_CH = {
    "gate1": 1,  # CH1
    "gate2": 2,  # CH2
    "gate3": 3,  # CH3
    "gate4": 4,  # CH4
}

# Thread Lock for Global State (Bearer Token, Branch ID)
state_lock = threading.Lock()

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


# ------------------------------------------------------------------------------
# Door Controller Logic
# ------------------------------------------------------------------------------
class DoorController:
    def __init__(self):
        self.is_open = False
        self.open_duration = 3

    def trigger_open(self):
        if self.is_open:
            return
        self.is_open = True
        logger.info("Door opened (Logical state)")
        threading.Timer(self.open_duration, self._close_door).start()

    def _close_door(self):
        self.is_open = False
        logger.info("Door closed (Logical state)")

def handle_remote_door_open(data: dict) -> None:
    try:
        member_id = str(data.get("member_id") or data.get("user_id") or "")
        logger.info(f"[REMOTE] door.open requested (member={member_id}, data={data})")

        door.trigger_open()

        try:
            payload = build_open_payload(member_id or None)

            if "door_ch" in data:
                try:
                    ch = int(data["door_ch"])
                    if 1 <= ch <= 8:
                        payload["door_ch"] = ch
                    else:
                        logger.warning(f"[REMOTE] Ignored invalid door_ch: {ch}")
                except (ValueError, TypeError):
                    logger.warning(f"[REMOTE] Ignored malformed door_ch: {data['door_ch']}")

            if "gate" in data:
                payload["gate"] = str(data["gate"])

            door_sender.enqueue_open(payload)
            logger.info(f"[REMOTE] door.open enqueued to door board (payload={payload})")
        except Exception as e:
            logger.error(f"[REMOTE] Failed to enqueue door.open to door board: {e}")

    except Exception as e:
        logger.error(f"[REMOTE] handle_remote_door_open error: {e}")


# ------------------------------------------------------------------------------
# FaceDB Helper Functions
# ------------------------------------------------------------------------------
def sync_biometric_to_facedb(member_id: str, face_info: bytes,
                             version: Optional[int] = None,
                             features_type: Optional[int] = None,
                             flags: Optional[int] = None) -> bool:
    try:
        member = db_service.get_member(member_id)
        if not member:
            return False
        face_db.upsert_user(member_id, member.name or member_id)
        face_vec = np.frombuffer(face_info, dtype=np.float32)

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
        
        for loop_instance in host_loops:
            loop_instance.refresh_member_cache()
            
        return True
    except Exception as e:
        logger.error(f"Failed to rebuild facedb index: {e}")
        return False

def _store_extracted_prints(user_id: str, extracted_prints) -> None:
    vec = np.asarray(extracted_prints.features, dtype=np.float32)

    db_service.save_member_biometric(user_id, vec.tobytes())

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

    for loop_instance in host_loops:
        loop_instance.refresh_member_cache()

    try:
        global sync_service
        with state_lock:
            token = bearer_token
            
        if not token:
            logger.warning(f"[BIOMETRIC SYNC] No bearer token available; skipping server update for member {user_id}")
            return

        import base64, json
        face_bytes = vec.tobytes()
        biometric_obj = {"face_info": base64.b64encode(face_bytes).decode("ascii")}
        biometric_str = json.dumps(biometric_obj)

        def _send_update():
            ok = sync_service.update_member_biometric_sync(user_id, biometric_str, token)
            if not ok:
                logger.warning(f"[BIOMETRIC SYNC] Server update failed for member {user_id}")

        threading.Thread(target=_send_update, daemon=True).start()

    except Exception as e:
        logger.error(f"[BIOMETRIC SYNC] Error while preparing/sending server update for member {user_id}: {e}")


# ------------------------------------------------------------------------------
# HostModeLoop (Camera Logic)
# ------------------------------------------------------------------------------
class HostModeLoop:
    def __init__(self, rsid_serial_path: str, on_success: Callable[[str], None], db: FaceDB):
        self.serial_path = rsid_serial_path
        self.on_success = on_success
        self.db = db
        self.mode = "auth"
        self.current_user_id = None
        self.is_running = False
        self._thread = None

        self._fa = None                
        self._lock = threading.Lock()  
        self._cached_member_ids_with_face = []

        self._op_inflight = False           
        self._op_guard_timeout = 10.0       
        self._device_ready = False        
        self._consec_start_errors = 0     
        self._cooldown_until = 0.0        

        self._min_auth_period = 0.75     
        self._post_op_settle = 0.15      
        self._last_auth_start = 0.0
        self._reopen_requested = False
        self._mode_switch_cooldown = 0.6   

    def ok(self) -> bool:
        return CAMERA_AVAILABLE and self._fa is not None and self._device_ready

    def start(self):
        if self.is_running:
            return
        self.refresh_member_cache()
        self.is_running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        logger.info(f"Host mode loop started for {self.serial_path}")

    def refresh_member_cache(self):
        try:
            members = db_service.list_members()
            self._cached_member_ids_with_face = [m.id for m in members if m.face_info]
        except Exception as e:
            logger.error(f"Failed to refresh member cache: {e}")

    def _force_reopen(self, cooldown: float = 1.2):
        self._cooldown_until = time.time() + float(cooldown)
        self._reopen_requested = True

    def stop(self):
        self.is_running = False
        if self._thread:
            self._thread.join(timeout=5)

    def set_mode(self, mode: str, user_id: Optional[str] = None):
        prev = self.mode
        self.mode = mode
        self.current_user_id = user_id
        logger.info(f"Mode: {mode}" + (f" for {user_id}" if user_id else ""))

        if prev != mode:
            self._cooldown_until = time.time() + self._mode_switch_cooldown
            self._reopen_requested = True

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

    def _in_cooldown(self) -> bool:
        return time.time() < self._cooldown_until

    def _configure_device(self):
        cfg = rsid_py.DeviceConfig()
        cfg.algo_flow = rsid_py.AlgoFlow.RecognitionOnly 
        cfg.security_level = rsid_py.SecurityLevel.Medium 
        cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.Medium 
        self._fa.set_device_config(cfg)
        current = self._fa.query_device_config()
        logger.info(f"F455 device ({self.serial_path}) configured: {current}")
        self._device_ready = True
        self._consec_start_errors = 0

    def _run_loop(self):
        """
        Main loop for this specific camera.
        Includes protection against missing hardware to prevent C++ core dumps.
        """
        if not CAMERA_AVAILABLE:
            logger.warning(f"Camera not available ({self.serial_path}) - running in simulation mode")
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
                # 1. CRITICAL FIX: Check if device path exists BEFORE attempting connection
                # If we don't check this, the C++ SDK library crashes the whole app with SIGABRT
                if not os.path.exists(self.serial_path):
                    if self._consec_start_errors == 0:
                        logger.warning(f"Camera hardware not found at {self.serial_path}. Waiting for connection...")
                    
                    self._consec_start_errors += 1
                    self._device_ready = False
                    
                    # Wait 2 seconds before checking again (Hot-plug support)
                    time.sleep(2.0)
                    continue

                # Reset consecutive errors once we see the file exists
                if self._consec_start_errors > 0 and os.path.exists(self.serial_path):
                    logger.info(f"Camera hardware detected at {self.serial_path}. Attempting connection...")
                    self._consec_start_errors = 0

                # 2. Handle Mode Switch Requests
                if self._reopen_requested and not self._op_inflight:
                    logger.info(f"[rsid:{self.serial_path}] Reopening device due to mode switch")
                    self._reopen_requested = False
                    # This break will exit the 'with FaceAuthenticator' block below
                    # and the outer loop will restart immediately
                    break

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
                                    time.sleep(0.05) 
                                else:
                                    time.sleep(0.1)
                            except Exception as e:
                                logger.error(f"Error in host mode loop ({self.serial_path}): {e}")
                                break
                except Exception as e:
                    self._device_ready = False
                    # Log error but don't crash.
                    logger.error(f"Failed to initialize/communicate with camera on {self.serial_path}: {e}")
                finally:
                    self._fa = None
                    self._op_inflight = False
                
                # Backoff before retrying connection
                time.sleep(1.4)

    def _handle_enrollment_host(self):
        uid = self.current_user_id
        if not uid or self._op_inflight or self._in_cooldown():
            time.sleep(0.05); return

        done = threading.Event()

        def on_result(status, extracted_prints):
            try:
                logger.info(f"[enroll] result: {status}")
                if status == rsid_py.EnrollStatus.Success:
                    _store_extracted_prints(uid, extracted_prints)
                    self._device_ready = True
                    self._consec_start_errors = 0
                    logger.info(f"Enrollment successful for {uid}")
                    self._cooldown_until = time.time() + 1.0
                    self._reopen_requested = True
                    self.set_mode("auth"); emit_stats_update()
                else:
                    logger.warning(f"[enroll] failed for {uid}: {status}")
            except Exception as e:
                logger.error(f"[enroll] storage error for {uid}: {e}")
            finally:
                self._op_inflight = False
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_enroll(on_progress=lambda p: logger.info(f"[enroll] progress: {p}"),
                                                    on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            self._device_ready = False
            self._consec_start_errors += 1
            logger.error(f"_handle_enrollment_host: start error: {e}")
            self._force_reopen(cooldown=0.9)
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning("[enroll] timed out waiting for callback")
            self._op_inflight = False
            self._device_ready = False
            self._force_reopen(cooldown=1.2)
            time.sleep(self._post_op_settle)
    
    def _handle_authentication_host(self):
        if self._op_inflight or self._in_cooldown():
            time.sleep(0.02); return

        now = time.time()
        wait_for = self._last_auth_start + self._min_auth_period - now
        if wait_for > 0:
            time.sleep(wait_for)
        self._last_auth_start = time.time()

        best_user, best_score = None, -1e9
        done = threading.Event()

        def on_result(status, new_prints):
            nonlocal best_user, best_score
            try:
                if status != rsid_py.AuthenticateStatus.Success:
                    return

                self._device_ready = True
                self._consec_start_errors = 0

                target_dim = len(new_prints.features)
                new_vec = np.asarray(new_prints.features, dtype=np.float32)

                try:
                    candidates = [uid for uid, _ in face_db.search(new_vec, k=10)]
                except Exception:
                    candidates = []
                
                if not candidates:
                    candidates = self._cached_member_ids_with_face

                updated = rsid_py.Faceprints()

                for uid in candidates:
                    existing = rsid_py.Faceprints()
                    existing.version = new_prints.version
                    existing.features_type = new_prints.features_type
                    existing.flags = new_prints.flags

                    rec_fp = face_db.load_faceprints(uid)
                    if rec_fp:
                        enc = np.asarray(rec_fp["enroll"], dtype=np.int16)
                        nom = np.asarray(rec_fp["adapt_nomask"], dtype=np.int16)
                        msk = np.asarray(rec_fp["adapt_mask"], dtype=np.int16)
                    else:
                        rec = db_service.get_member(uid)
                        if not rec or not rec.face_info: continue
                        raw = rec.face_info
                        
                        if len(raw) % 2 == 0 and (len(raw) // 2) in (515, 512):
                            enc = np.frombuffer(raw, dtype=np.int16, count=len(raw)//2)
                        elif len(raw) % 4 == 0 and (len(raw) // 4) in (515, 512):
                            enc = np.frombuffer(raw, dtype=np.float32, count=len(raw)//4).astype(np.int16)
                        else:
                            continue
                        nom = enc
                        msk = np.zeros_like(enc, dtype=np.int16)

                    if enc.size != target_dim: continue

                    existing.enroll_descriptor = enc.astype(np.int16).tolist()
                    existing.adaptive_descriptor_nomask = nom.astype(np.int16).tolist()
                    existing.adaptive_descriptor_withmask = msk.astype(np.int16).tolist()

                    res = self._fa.match_faceprints(new_prints, existing, updated)
                    
                    if res.success and res.score > best_score:
                        best_user, best_score = uid, res.score

                    if res.success:
                        try:
                            face_db.save_faceprints(
                                user_id=uid,
                                version=int(updated.version),
                                features_type=int(updated.features_type),
                                flags=int(updated.flags),
                                enroll_vec=np.asarray(getattr(updated, "enroll_descriptor", []), dtype=np.int16),
                                adapt_nomask=np.asarray(getattr(updated, "adaptive_descriptor_nomask", []), dtype=np.int16),
                                adapt_mask=np.asarray(getattr(updated, "adaptive_descriptor_withmask", []), dtype=np.int16),
                            )
                        except Exception as ex:
                            pass 

                if best_user:
                    try:
                        member = db_service.get_member(best_user)
                    except Exception:
                        member = None

                    if not member:
                        logger.warning(f"[auth] {best_user} identified but no record.")
                        self._cooldown_until = time.time() + 2.0
                        return

                    status = (member.status or "").strip().lower()
                    allowed_statuses = {"active", "live member"}

                    if status not in allowed_statuses:
                        logger.info(f"[auth] ACCESS DENIED for {best_user} (status={status})")
                        self._log_attendance(best_user, device_type, status="denied")
                        self._cooldown_until = time.time() + 2.0
                        return

                    logger.info(f"[auth] âœ… IDENTIFIED {best_user} (score={best_score})")

                    gate_name = getattr(self, "gate_name", "gate1")
                    door_ch = getattr(self, "door_ch", 1)

                    try:
                        payload = build_open_payload(best_user)
                        payload["gate"] = gate_name
                        payload["door_ch"] = int(door_ch)
                        door_sender.enqueue_open(payload)
                    except Exception as e:
                        logger.error(f"[door] enqueue failed: {e}")

                    self.on_success(best_user)
                    self._log_attendance(best_user, "checkin")
                    self._cooldown_until = time.time() + 2.0
                else:
                    pass

            except Exception as e:
                logger.error(f"[auth] error during matching: {e}")
            finally:
                self._op_inflight = False
                time.sleep(self._post_op_settle)
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_auth(on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            self._device_ready = False
            self._consec_start_errors += 1
            logger.error(f"_handle_authentication_host: start error: {e}")
            self._force_reopen(cooldown=0.9)
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning("[auth] timed out waiting for callback")
            self._op_inflight = False
            self._device_ready = False
            self._force_reopen(cooldown=1.2)
            time.sleep(self._post_op_settle)


    def _handle_enrollment_simulation(self):
        logger.info(f"SIMULATION: Enrollment for {self.current_user_id}")
        dummy_face_data = np.random.rand(515).astype(np.float32)
        face_info_bytes = dummy_face_data.tobytes()

        if db_service.save_member_biometric(self.current_user_id, face_info_bytes):
            sync_biometric_to_facedb(self.current_user_id, face_info_bytes)
            self.refresh_member_cache()
            logger.info(f"SIMULATION: Enrollment successful for {self.current_user_id}")
            self.set_mode("auth")
            emit_stats_update()
        else:
            logger.error(f"SIMULATION: Failed to save biometric for {self.current_user_id}")
        time.sleep(2)

    def _handle_authentication_simulation(self):
        time.sleep(5) # Slow down sim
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
            pass 

    def _log_attendance(self, user_id: str,
                        event_type: Optional[str] = None,
                        status: str = "success") -> Optional[int]:
        try:
            actual_event_type = (event_type or device_type).strip().lower()

            record = AttendanceRecord(
                member_id=user_id,
                event_type=actual_event_type,
                timestamp=datetime.utcnow().isoformat(),
                status=status,
                device_id=HEARTBEAT_DEVICE_ID
            )
            record_id = db_service.record_attendance(record)
            if record_id is None:
                logger.error(f"Failed to record attendance locally for {user_id}")
                return None

            with state_lock:
                token = bearer_token
                current_branch = branch_id

            if not token:
                logger.warning(f"[ATT] No bearer token; {status} recorded locally")
                return record_id

            result = sync_service.send_attendance_event_sync(
                member_id=user_id,
                event_type=actual_event_type,
                bearer_token=token,
                branch_id=current_branch,
                device_id=HEARTBEAT_DEVICE_ID,
                status=status
            )

            if not result or not result.get("success"):
                logger.warning(f"[ATT] Server rejected {status} for {user_id}")
                return record_id

            if status == "success":
                if result.get("processed"):
                    if record_id:
                        db_service.mark_attendance_synced([record_id])
                        logger.info(f"âœ… Immediate processed (record_id={record_id})")
                elif result.get("queued"):
                    logger.info(f"âœ… Queued (record_id={record_id}); awaiting WS")
            else:
                if record_id:
                    db_service.mark_attendance_synced([record_id])
                    logger.info(f"âœ… Denied recorded & synced (record_id={record_id})")

            return record_id

        except Exception as ex:
            logger.error(f"â Œ Error in _log_attendance for {user_id}: {ex}")
            return None


# ------------------------------------------------------------------------------
# Flask App Setup
# ------------------------------------------------------------------------------
app = Flask(__name__)
app.config['SECRET_KEY'] = 'we-can-put-whatever-secret-key-well-this-also-can-be-a-secret'
socketio = SocketIO(app, cors_allowed_origins="*")

door = DoorController()
face_db = FaceDB(os.getenv("DB_PATH", "faceprints.sqlite"))
sync_service = SyncService()

bearer_token = None
websocket_client = None
branch_id = None  

processed_event_ids = deque(maxlen=5000)

parser = argparse.ArgumentParser(description='Gym Management System')
parser.add_argument('--device-type', type=str, choices=['checkin', 'checkout'],
                    default=None, help='Device type: checkin or checkout')
args, unknown = parser.parse_known_args()

stored = db_service.get_setting('device_type', None)
if args.device_type:
    device_type = args.device_type
    db_service.set_setting('device_type', device_type)
elif stored in ('checkin', 'checkout'):
    device_type = stored
else:
    device_type = DEVICE_TYPE
    db_service.set_setting('device_type', device_type)

auto_checkout_enabled = db_service.get_setting('auto_checkout_enabled', str(AUTO_CHECKOUT_ENABLED)).lower() == 'true'
auto_checkout_timeout_hours = float(db_service.get_setting('auto_checkout_timeout_hours', str(AUTO_CHECKOUT_TIMEOUT_HOURS)))
attendance_sync_interval_hours = float(db_service.get_setting('attendance_sync_interval_hours', str(ATTENDANCE_SYNC_INTERVAL_HOURS)))
heartbeat_interval_minutes = float(db_service.get_setting('heartbeat_interval_minutes', str(HEARTBEAT_INTERVAL_MINUTES)))

# ------------------------------------------------------------------------------
# Sync Logic
# ------------------------------------------------------------------------------
def perform_sync(is_full_sync=True):
    global bearer_token
    try:
        with state_lock:
            token = bearer_token
        
        if not token:
            return False

        data = (sync_service.full_sync_sync(token)
                if is_full_sync else
                sync_service.incremental_sync_sync(token))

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
            for loop_instance in host_loops:
                loop_instance.refresh_member_cache()
            logger.info(f"Incremental sync completed: {processed} updates")

        return True
    except Exception as e:
        logger.error(f"Sync error: {e}")
        return False

def _mark_processed(member_id: str, event_type: str, timestamp: Optional[str] = None):
    try:
        if hasattr(db_service, "mark_attendance_processed_by_member"):
            db_service.mark_attendance_processed_by_member(member_id, event_type, timestamp)
            return True
    except Exception as e:
        pass

    try:
        if hasattr(db_service, "mark_last_attendance_synced"):
            db_service.mark_last_attendance_synced(member_id, event_type)
            return True
    except Exception as e:
        pass

    logger.warning(f"No suitable DB helper found to mark processed for member={member_id} type={event_type}")
    return False


def _register_ws_handlers():
    if not websocket_client or not hasattr(websocket_client, "register_event_handler"):
        logger.warning("WebSocket client not ready for handler registration")
        return

    def _mk_key(ev: str, data: dict) -> str:
        cid = str(data.get("checkin_id") or data.get("checkout_id") or "")
        if cid:
            return f"{ev}:{cid}"
        return f"{ev}:{data.get('member_id')}:{data.get('timestamp') or data.get('time')}"

    def on_checkin_queued(data: dict):
        logger.info(f"[WS] biometric.checkin.queued: {data}")

    def on_checkout_queued(data: dict):
        logger.info(f"[WS] biometric.checkout.queued: {data}")

    def on_checkin_processed(data: dict):
        try:
            key = _mk_key("biometric.checkin.processed", data)
            if key in processed_event_ids:
                return
            processed_event_ids.append(key) 

            member_id = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            if member_id:
                if _mark_processed(member_id, "checkin", ts):
                    logger.info(f"[WS] Marked CHECKIN processed for member {member_id}")
        except Exception as e:
            logger.error(f"[WS] processed checkin handler error: {e}")

    def on_checkout_processed(data: dict):
        try:
            key = _mk_key("biometric.checkout.processed", data)
            if key in processed_event_ids:
                return
            processed_event_ids.append(key) 

            member_id = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            if member_id:
                if _mark_processed(member_id, "checkout", ts):
                    logger.info(f"[WS] Marked CHECKOUT processed for member {member_id}")
        except Exception as e:
            logger.error(f"[WS] processed checkout handler error: {e}")

    websocket_client.register_event_handler("biometric.checkin.queued", on_checkin_queued)
    websocket_client.register_event_handler("biometric.checkin.processed", on_checkin_processed)
    websocket_client.register_event_handler("biometric.checkout.queued", on_checkout_queued)
    websocket_client.register_event_handler("biometric.checkout.processed", on_checkout_processed)

def initialize_system():
    global bearer_token, websocket_client, branch_id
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
                "ts": datetime.now(timezone.utc).isoformat() + "Z",
            }

            ws_client = PusherClient(WS_URL, SERIAL_NUMBER, heartbeat_payload)
            
            with state_lock:
                websocket_client = ws_client
            
            ws_thread = threading.Thread(target=websocket_client.run, daemon=True)
            ws_thread.start()

            logger.info("WebSocket thread started, waiting for connection and subscription...")

            if websocket_client._subscribed.wait(timeout=60):
                logger.info("âœ… WebSocket completed full connection flow:")
                
                with state_lock:
                    bearer_token = websocket_client.bearer_token
                    branch_id = websocket_client.branch_id
                
                if bearer_token:
                    logger.info("âœ… Bearer token available")
                    if branch_id:
                        logger.info(f"âœ… Branch ID: {branch_id}")
                    _register_ws_handlers()
                    logger.info("âœ… WebSocket event handlers registered")
                else:
                    logger.warning("âš ï¸  WebSocket connected but bearer token not available")
            else:
                logger.warning("âš ï¸  WebSocket connection flow timeout after 60 seconds")

        except Exception as e:
            logger.error(f"â Œ Error setting up WebSocket: {e}")
            import traceback
            logger.error(f"WebSocket traceback: {traceback.format_exc()}")

        token_for_sync = None
        with state_lock:
            token_for_sync = bearer_token

        if token_for_sync:
            logger.info("Step 2: Performing initial sync...")
            try:
                if perform_sync(is_full_sync=True):
                    logger.info("âœ… Initial sync completed successfully")
                else:
                    logger.warning("âš ï¸  Full sync failed - manual sync available via /api/sync")
            except Exception as e:
                logger.warning(f"âš ï¸  Error during sync: {e}")
        else:
            logger.warning("âš ï¸  Skipping initial sync - WebSocket flow incomplete")

        logger.info("ðŸŽ‰ System initialization completed")
        return True

    except Exception as e:
        logger.error(f"â Œ System initialization failed: {e}")
        return False


# ------------------------------------------------------------------------------
# Host Loops Initialization
# ------------------------------------------------------------------------------
host_loops: List[HostModeLoop] = []
loop: Optional[HostModeLoop] = None

def start_host_loops():
    from config import RSID_CAMERAS 

    global loop 

    for cam_cfg in RSID_CAMERAS:
        name = cam_cfg.get("name", "unnamed")
        port = cam_cfg.get("port")

        if not port:
            logger.warning(f"[init] Camera config for {name} is missing 'port'; skipping")
            continue

        raw_door_ch = cam_cfg.get("door_ch")
        try:
            door_ch = int(raw_door_ch)
        except (TypeError, ValueError):
            door_ch = 1
            if isinstance(name, str) and name.lower().startswith("gate") and name[4:].isdigit():
                try:
                    door_ch = int(name[4:])
                except ValueError:
                    door_ch = 1

        def make_on_success(camera_name: str):
            def _on_success(user_id: str) -> None:
                logger.info(f"[{camera_name}] on_success for user={user_id}")
                door.trigger_open()
            return _on_success

        logger.info(f"[init] Starting HostModeLoop for {name} on {port} (door_ch={door_ch})")

        instance = HostModeLoop(
            rsid_serial_path=port,
            on_success=make_on_success(name),
            db=face_db,
        )

        instance.gate_name = name
        instance.door_ch = door_ch
        instance.start()
        host_loops.append(instance)

    if host_loops:
        loop = host_loops[0]
        logger.info(f"[init] Primary camera: {RSID_CAMERAS[0].get('name', 'gate1')}")
    else:
        logger.warning("[init] No host loops started, primary loop is None")

def stop_host_loops():
    for loop in host_loops:
        try:
            loop.stop()
        except Exception as e:
            logger.error(f"Error stopping loop: {e}")

def start_system():
    def init_thread():
        time.sleep(2)
        initialize_system()
    threading.Thread(target=init_thread, daemon=True).start()

# ------------------------------------------------------------------------------
# Start Hardware
# ------------------------------------------------------------------------------
start_host_loops()
start_system()


# ------------------------------------------------------------------------------
# Routes
# ------------------------------------------------------------------------------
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

@app.post("/api/debug/door/open")
def debug_door_open():
    data = request.get_json(force=True) or {}
    handle_remote_door_open(data)
    return jsonify({"ok": True, "data": data})

@app.get("/api/status")
def api_status():
    try:
        members = db_service.list_members()
        enrolled_members = [m for m in members if m.face_info]
        unsynced_count = len(db_service.get_unsynced_attendance())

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

        camera_ready = loop.ok() if loop else False

        return jsonify({
            "camera_available": CAMERA_AVAILABLE,
            "camera_ready": camera_ready,
            "camera_status": "ready" if camera_ready else ("simulation_mode" if not CAMERA_AVAILABLE else "not_ready"),
            "mode": loop.get_mode() if loop else {},
            "door_open": door.is_open,
            "total_members": len(members),
            "enrolled_members": len(enrolled_members),
            "unsynced_attendance": unsynced_count,
            "bearer_token_available": bool(bearer_token),
            "websocket_status": ws_status,
            "websocket_details": ws_details,
            "device_type": device_type,
            "branch_id": branch_id,
            "config": {
                "api_base": API_BASE,
                "serial_number": SERIAL_NUMBER,
                "heartbeat_device_id": HEARTBEAT_DEVICE_ID,
            }
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.post("/api/websocket/config")
def api_set_websocket_config():
    try:
        data = request.get_json(force=True) or {}
        success = update_config_file(data)
        if not success:
            return jsonify({"error": "Failed to update configuration file"}), 500
        logger.info("Configuration updated successfully")
        return jsonify({"success": True, "message": "Restart required."})
    except Exception as e:
        logger.error(f"Error updating configuration: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/restart")
def api_restart_application():
    try:
        logger.info("Application restart requested via API")
        def delayed_restart():
            time.sleep(2)
            logger.info("Restarting application...")
            os._exit(0)
        threading.Thread(target=delayed_restart, daemon=True).start()
        return jsonify({"success": True, "message": "Restart scheduled."})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

def update_config_file(config_data):
    try:
        config_path = os.path.join(os.path.dirname(__file__), 'config.py')
        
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
                pattern = rf'^{key}\s*=\s*["\'][^"\']*["\']'
                replacement = f'{key} = "{value}"'
                content = re.sub(pattern, replacement, content, flags=re.MULTILINE)

        with tempfile.NamedTemporaryFile(mode='w', delete=False, dir=os.path.dirname(config_path)) as tf:
            tf.write(content)
            temp_name = tf.name

        shutil.copy2(config_path, config_path + '.backup')
        
        shutil.move(temp_name, config_path)
        os.chmod(config_path, 0o644)

        logger.info(f"Configuration file updated safely: {config_path}")
        return True

    except Exception as e:
        logger.error(f"Failed to update config file: {e}")
        return False

def emit_stats_update():
    try:
        members = db_service.list_members()
        enrolled_members = [m for m in members if m.face_info]

        stats_data = {
            "total_members": len(members),
            "enrolled_members": len(enrolled_members),
            "camera_available": CAMERA_AVAILABLE,
            "camera_ready": loop.ok() if loop else False,
            "mode": loop.get_mode() if loop else {}
        }

        if 'socketio' in globals() and hasattr(socketio, 'emit'):
            socketio.emit('stats_update', stats_data)
    except Exception as e:
        logger.error(f"Failed to emit stats update: {e}")

@app.get("/api/logs")
def api_get_logs():
    return jsonify(list(web_log_handler.logs))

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
        return jsonify({"error": str(e)}), 500

# ------------------------------------------------------------------------------
# Background Services
# ------------------------------------------------------------------------------
def periodic_stats_update():
    while True:
        try:
            time.sleep(10)
            emit_stats_update()
        except Exception as e:
            logger.error(f"Error in periodic stats update: {e}")

def periodic_attendance_sync():
    while True:
        try:
            time.sleep(attendance_sync_interval_hours * 3600)
            
            with state_lock:
                token = bearer_token
                current_branch = branch_id

            if not token:
                continue

            unsynced_records = db_service.get_unsynced_attendance()
            if not unsynced_records:
                continue

            result = sync_service.send_attendance_sync(
                bearer_token=token,
                attendance_records=unsynced_records,
                branch_id=current_branch,
                device_id=HEARTBEAT_DEVICE_ID
            )

            if result and result.get('success'):
                synced_ids = result.get('synced_ids', [])
                if synced_ids:
                    db_service.mark_attendance_synced(synced_ids)

        except Exception as e:
            logger.error(f"[Attendance Sync] Error: {e}")

def auto_checkout_service():
    while True:
        try:
            time.sleep(1800)
            if not auto_checkout_enabled:
                continue

            members = db_service.list_members()
            timeout_threshold = datetime.now(timezone.utc) - timedelta(hours=auto_checkout_timeout_hours)

            for member in members:
                last_checkin = db_service.get_last_checkin(member.id)
                if not last_checkin: continue

                checkin_time = datetime.fromisoformat(last_checkin['timestamp'].replace('Z', '+00:00'))
                if checkin_time < timeout_threshold:
                    if db_service.record_auto_checkout(member.id, HEARTBEAT_DEVICE_ID):
                        try:
                            socketio.emit('auto_checkout', {
                                'member_id': member.id,
                                'name': member.name,
                                'timeout_hours': auto_checkout_timeout_hours
                            })
                        except Exception:
                            pass

        except Exception as e:
            logger.error(f"[Auto-Checkout] Service error: {e}")

def heartbeat_service():
    while True:
        try:
            time.sleep(heartbeat_interval_minutes * 60)
            
            with state_lock:
                token = bearer_token
                current_branch = branch_id

            if not token:
                continue

            heartbeat_payload = {
                "device_id": HEARTBEAT_DEVICE_ID,
                "fw_version": "1.0.0",
                "ip": "192.168.1.50",
                "ts": datetime.now(timezone.utc).isoformat() + "Z",
                "status": "active",
                "device_type": device_type,
                "branch_id": current_branch,
                "camera_available": CAMERA_AVAILABLE,
                "camera_ready": loop.ok() if loop else False,
                "enrolled_members": len([m for m in db_service.list_members() if m.face_info]),
                "unsynced_attendance": len(db_service.get_unsynced_attendance())
            }

            try:
                import requests
                url = f"{API_BASE}/api/v1/gateway/biometrics/heartbeat"
                headers = {"Authorization": f"Bearer {token}"}
                requests.post(url, headers=headers, json=heartbeat_payload, timeout=30)
            except Exception as e:
                logger.error(f"[Heartbeat] Request error: {e}")

        except Exception as e:
            logger.error(f"[Heartbeat] Service error: {e}")

threading.Thread(target=periodic_stats_update, daemon=True).start()
threading.Thread(target=periodic_attendance_sync, daemon=True).start()
if auto_checkout_enabled:
    threading.Thread(target=auto_checkout_service, daemon=True).start()
threading.Thread(target=heartbeat_service, daemon=True).start()


if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("STARTING GYM MANAGEMENT SYSTEM")
    logger.info("=" * 60)
    logger.info(f"Web: http://localhost:{WEB_PORT}")
    logger.info(f"Cameras: {len(host_loops)}")
    
    try:
        socketio.run(app, host="0.0.0.0", port=WEB_PORT, debug=False, allow_unsafe_werkzeug=True)
    except KeyboardInterrupt:
        stop_host_loops()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        stop_host_loops()