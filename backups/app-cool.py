import os
import sys
import time
import threading
import logging
import argparse
import json
import base64
from typing import Optional, Callable, List, Dict, Any
from datetime import datetime, timezone, timedelta
from collections import deque
from config import DUPLICATE_ENROLL_MIN_SCORE
# import termios # For serial buffer flushing (disabled for cross-platform compatibility) 

import numpy as np
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO

from facedb import FaceDB
from database import db_service, Member, AttendanceRecord
from sync_service import SyncService
from authenticate import PusherClient
from config import (
    WS_URL, API_BASE, SERIAL_NUMBER, HEARTBEAT_DEVICE_ID, WEB_PORT, RSID_PORT, DB_PATH,
    DEVICE_TYPE, AUTO_CHECKOUT_ENABLED, AUTO_CHECKOUT_TIMEOUT_HOURS, ATTENDANCE_SYNC_INTERVAL_HOURS,
    HEARTBEAT_INTERVAL_MINUTES, RSID_CAMERAS
)

from doorio import sender_from_env, build_open_payload
door_sender = sender_from_env()

import atexit
atexit.register(door_sender.stop)

# Global Variables for Run Away Conditions Fix for Sync
#Threading lock to prevent concurrent syncs
sync_lock = threading.Lock()
# Simple cache 
update_cache = {} 


# app.py
import sys

# When run as a script ("python app.py"), this module is __main__.
# Make sure "import app" returns this same module, not a second copy.
if __name__ == "__main__":
    sys.modules.setdefault("app", sys.modules[__name__])




# --- Logging Setup (Preserved from old app.py) ---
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

# --- Hardware Check ---
try:
    import rsid_py
    CAMERA_AVAILABLE = True
    logger.info("Intel F455 camera package loaded successfully")
except ImportError as e:
    rsid_py = None
    CAMERA_AVAILABLE = False
    logger.warning(f"Intel F455 camera not available: {e}")
    logger.warning("System will run in simulation mode")


# --- Core Services ---
app = Flask(__name__)
app.config['SECRET_KEY'] = 'we-can-put-whatever-secret-key-well-this-also-can-be-a-secret'
socketio = SocketIO(app, cors_allowed_origins="*")

# UI Feedback Controller (Hardware logic is in doorio)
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

door = DoorController()
face_db = FaceDB(os.getenv("DB_PATH", "faceprints.sqlite"))
sync_service = SyncService()

bearer_token = None
websocket_client = None
branch_id = None
processed_event_ids = set()
# NEW: Global flag to pause cameras during heavy DB operations
maintenance_mode = threading.Event()

# --- Global Loop Registry (New Architecture) ---
# Stores active loops by name: {'gate1': <HostModeLoop>, 'gate2': ...}
gate_loops: Dict[str, Any] = {} 
# Points to the first available loop for legacy API/UI support
primary_loop: Any = None 

# --- CLI Args & Settings ---

parser = argparse.ArgumentParser(description='Gym Management System')

# Device type: checkin vs checkout (reception vs turnstile)
parser.add_argument(
    '--device-type',
    type=str,
    choices=['checkin', 'checkout'],
    default=None,
    help='Device type: checkin (enrollment) or checkout (turnstile/auth)'
)

# Default UI mode: auth vs enroll
parser.add_argument(
    '--default-mode',
    type=str,
    choices=['auth', 'enroll'],
    default=None,
    help='Default UI mode when the app starts: auth or enroll'
)

args, unknown = parser.parse_known_args()

# ---------------- DEVICE TYPE ----------------
stored_device_type = db_service.get_setting('device_type', None)
if args.device_type:
    device_type = args.device_type
    db_service.set_setting('device_type', device_type)
elif stored_device_type in ('checkin', 'checkout'):
    device_type = stored_device_type
else:
    device_type = DEVICE_TYPE  # from config.py
    db_service.set_setting('device_type', device_type)

# ---------------- DEFAULT MODE ----------------
stored_default_mode = db_service.get_setting('default_mode', None)
if args.default_mode:
    DEFAULT_MODE = args.default_mode
    db_service.set_setting('default_mode', DEFAULT_MODE)
elif stored_default_mode in ('auth', 'enroll'):
    DEFAULT_MODE = stored_default_mode
else:
    # GLOBAL FALLBACK: make 'enroll' the default if nothing was set yet
    DEFAULT_MODE = 'enroll'
    db_service.set_setting('default_mode', DEFAULT_MODE)

# Log the resolved device role at startup
try:
    role_label = "AUTH (turnstile)" if DEFAULT_MODE == "auth" else "ENROLLMENT"
    logger.info(f"[BOOT] Device default_mode={DEFAULT_MODE} → role={role_label}")
except NameError:
    # Fallback just in case DEFAULT_MODE is not defined for some reason
    logger.info("[BOOT] Device default_mode not resolved yet")



auto_checkout_enabled = db_service.get_setting('auto_checkout_enabled', str(AUTO_CHECKOUT_ENABLED)).lower() == 'true'
auto_checkout_timeout_hours = float(db_service.get_setting('auto_checkout_timeout_hours', str(AUTO_CHECKOUT_TIMEOUT_HOURS)))
attendance_sync_interval_hours = float(db_service.get_setting('attendance_sync_interval_hours', str(ATTENDANCE_SYNC_INTERVAL_HOURS)))
heartbeat_interval_minutes = float(db_service.get_setting('heartbeat_interval_minutes', str(HEARTBEAT_INTERVAL_MINUTES)))

# --- Helper Functions ---

def parse_face_info_blob(face_info_b64: str):
    """
    Parse the "face_info" blob from the server.

    Supports:
      1) New format: base64(JSON) with keys v, t, f, vec (vec is base64 of float32)
      2) Legacy format: base64 of raw float32 vector (no JSON)
    """
    if not face_info_b64:
        return None

    # Normalize to string
    face_info_b64 = str(face_info_b64)

    # Clean and pad
    clean_blob = face_info_b64.replace("\n", "").replace(" ", "").replace("\"", "")
    padded_blob = clean_blob + "=" * (-len(clean_blob) % 4)

    # -------- Try NEW tunneled JSON format first --------
    try:
        json_bytes = base64.b64decode(padded_blob)
        json_str = json_bytes.decode("utf-8")
        data = json.loads(json_str)

        # Accept both short keys (v/t/f/vec) and explicit ones as a fallback
        v = int(data.get("v", data.get("version", 1)))
        t = int(data.get("t", data.get("type", 0)))
        f = int(data.get("f", data.get("flags", 0)))

        vec_b64 = data.get("vec") or data.get("enroll")
        if not vec_b64:
            raise ValueError("face_info JSON missing 'vec' field")

        vec_b64_clean = str(vec_b64).replace("\n", "").replace(" ", "").replace("\"", "")
        vec_b64_padded = vec_b64_clean + "=" * (-len(vec_b64_clean) % 4)

        vec_bytes = base64.b64decode(vec_b64_padded)
        vec_np = np.frombuffer(vec_bytes, dtype=np.float32)

        if vec_np.size == 0:
            raise ValueError("decoded vector is empty")

        return {
            "version": v,
            "type": t,
            "flags": f,
            "vector_bytes": vec_bytes,
            "vector_np": vec_np,
        }

    except Exception as e_json:
        logger.error(f"[SYNC] face_info blob not in JSON tunneled format: {e_json}")
        logger.debug(f"[SYNC] face_info_b64 prefix: {face_info_b64[:200]}")

    # -------- Fallback: treat as base64 of raw float32 vector --------
    try:
        raw_bytes = base64.b64decode(padded_blob)
        vec_np = np.frombuffer(raw_bytes, dtype=np.float32)

        if vec_np.size == 0:
            raise ValueError("raw float32 fallback produced empty vector")

        return {
            "version": 1,         # legacy default
            "type": 0,
            "flags": 0,
            "vector_bytes": raw_bytes,
            "vector_np": vec_np,
        }

    except Exception as e_raw:
        logger.error(f"[SYNC] face_info blob not decodable as raw float32 either: {e_raw}")
        logger.debug(f"[SYNC] face_info_b64 prefix: {face_info_b64[:200]}")
        return None



def parse_remote_face_id(face_id_raw):
    """
    Takes the 'face_id' field from the server member object and parses it.

    On the server, 'face_id' is a JSON string like:
        '{"face_info": "eyJ2IjogOSwgInQiOiAwLCAiZiI6IDMsICJ2ZWMiOiAiQUFBUHd3..."}'

    This function:
      - json.loads(face_id_raw) to get dict
      - extracts 'face_info'
      - calls parse_face_info_blob(face_info)
    """
    if not face_id_raw:
        return None

    try:
        # API is returning a JSON-encoded string
        face_id_obj = json.loads(face_id_raw) if isinstance(face_id_raw, str) else face_id_raw
    except Exception as e:
        logger.error(f"[SYNC] Failed to json.loads(face_id): {e}")
        logger.debug(f"[SYNC] face_id_raw prefix: {str(face_id_raw)[:300]}")
        return None

    face_info_b64 = face_id_obj.get("face_info")
    if not face_info_b64:
        logger.warning("[SYNC] face_id object missing 'face_info'")
        return None

    parsed = parse_face_info_blob(face_info_b64)
    return parsed



def handle_remote_door_open(data: dict) -> None:
    """
    Called when the cloud sends a 'door.open' WebSocket event.
    """
    try:
        member_id = str(data.get("member_id") or data.get("user_id") or "")
        logger.info(f"[REMOTE] door.open requested (member={member_id}, data={data})")

        # 1) Update local logical door state (for /api/status & UI)
        door.trigger_open()

        # 2) Send command to ESP32 door board via doorio
        try:
            payload = build_open_payload(member_id or None)

            # Optional override from cloud side: data may contain "door_ch" or "gate"
            try:
                if "door_ch" in data:
                    payload["door_ch"] = int(data["door_ch"])
            except Exception:
                logger.warning(f"[REMOTE] Invalid door_ch in data: {data.get('door_ch')!r}")

            if "gate" in data:
                payload["gate"] = str(data["gate"])

            door_sender.enqueue_open(payload)
            logger.info(f"[REMOTE] door.open enqueued to door board (payload={payload})")
        except Exception as e:
            logger.error(f"[REMOTE] Failed to enqueue door.open to door board: {e}")
    except Exception as e:
        logger.error(f"[REMOTE] handle_remote_door_open error: {e}")

# --- METADATA TUNNELING (UNPACKER) ---

def handle_member_update_realtime(payload: dict):

    try:
        tenant_id = payload.get("tenant_id")
        branch_id = payload.get("branch_id")
        ts = payload.get("timestamp")
        member = payload.get("member") or {}

        member_id = str(member.get("id"))
        member_name = member.get("name") or f"Member {member_id}"
        status = str(member.get("status") or "").lower()
        raw_face_payload = member.get("face_id")

        logger.info(
            f"[WS MEMBER UPDATE] tenant={tenant_id} branch={branch_id} "
            f"member_id={member_id} status={status} ts={ts}"
        )

        # Get any existing local record   ### CHANGED: moved up
        existing_member = db_service.get_member(member_id)

        # If this device is branch-scoped & you want to ignore other branches,
        # you can enforce it here, for example:
        # if BRANCH_ID is not None and branch_id != BRANCH_ID:
        #     logger.info("[WS MEMBER UPDATE] Different branch, ignoring.")
        #     return

        # --- INACTIVE / NON-ACTIVE MEMBERS ---
        # We STILL update local DB status, but we DO NOT touch FaceDB.       ### CHANGED
        if status != "active":
            logger.info(
                f"[WS MEMBER UPDATE] Member {member_id} not active (status={status}), "
                f"updating local status only (no biometric update)."
            )

            if existing_member:
                existing_member.name = member_name
                existing_member.status = status
                # keep existing_member.face_info as-is
                db_service.update_member(existing_member)
                logger.info(
                    f"[WS MEMBER UPDATE] Updated DB entry for member {member_id} to status={status}"
                )
            else:
                # Create local member as inactive so gate logic can deny based on status
                member_obj = Member(
                    id=member_id,
                    name=member_name,
                    status=status,
                    face_info=None,
                )
                db_service.create_member(member_obj)
                logger.info(
                    f"[WS MEMBER UPDATE] Created inactive member {member_id} in local DB"
                )

            # No FaceDB change here; auth loop will block by status
            return

        # --- ACTIVE MEMBERS: update biometrics as before ---

        # Parse the remote base64 blob using the SAME logic as perform_sync
        parsed_face = None
        if raw_face_payload:
            parsed_face = parse_remote_face_id(raw_face_payload)

        if not parsed_face:
            logger.info(
                f"[WS MEMBER UPDATE] No valid face data for member {member_id}, skipping."
            )
            # Still make sure name/status are up to date in DB
            if existing_member:
                existing_member.name = member_name
                existing_member.status = status
                db_service.update_member(existing_member)
            else:
                member_obj = Member(
                    id=member_id,
                    name=member_name,
                    status=status,
                    face_info=None,
                )
                db_service.create_member(member_obj)
            return

        vector_bytes = parsed_face["vector_bytes"]
        v = parsed_face["version"]
        t = parsed_face["type"]
        f = parsed_face["flags"]

        # If we already have exactly the same bytes, skip
        if existing_member and existing_member.face_info == vector_bytes and existing_member.status == status:
            logger.info(
                f"[WS MEMBER UPDATE] Member {member_id} already has same biometric vector, no update needed."
            )
            return

        # Build or update Member object
        if existing_member:
            member_obj = existing_member
            member_obj.name = member_name
            member_obj.status = status
        else:
            member_obj = Member(id=member_id, name=member_name, status=status)

        member_obj.face_info = vector_bytes

        # Save into Gym Management DB
        if existing_member:
            db_service.update_member(member_obj)
            logger.info(f"[WS MEMBER UPDATE] Updated DB entry for member {member_id}")
        else:
            db_service.create_member(member_obj)
            logger.info(f"[WS MEMBER UPDATE] Created DB entry for new member {member_id}")

        # Push into facedb for THIS member only
        maintenance_mode.set()
        try:
            if sync_biometric_to_facedb(
                member_id,
                vector_bytes,
                version=v,
                features_type=t,
                flags=f
            ):
                logger.info(
                    f"[WS MEMBER UPDATE] Realtime biometric synced to FaceDB for member {member_id} "
                    f"(version={v}, type={t}, flags={f})"
                )
            else:
                logger.error(
                    f"[WS MEMBER UPDATE] Failed to sync biometric to FaceDB for member {member_id}"
                )
        finally:
            maintenance_mode.clear()

    except Exception as e:
        logger.error(f"[WS MEMBER UPDATE] Error handling realtime member update: {e}", exc_info=True)





def sync_biometric_to_facedb(member_id: str, face_info: bytes,
                             version: Optional[int] = None,
                             features_type: Optional[int] = None,
                             flags: Optional[int] = None) -> bool:
    """
    Decodes biometric blob. Handles both "Old Raw" format and "New Rich" (Tunneled) format.
    Ensures version/type metadata is preserved when syncing between Pis via server.
    """
    try:
        member = db_service.get_member(member_id)
        if not member:
            return False
        face_db.upsert_user(member_id, member.name or member_id)

        # DEFAULTS (Legacy fallback)
        final_vec = None
        final_v = version if version is not None else 1
        final_t = features_type if features_type is not None else 0
        final_f = flags if flags is not None else 0

        # 1. Try to unpack as "New Rich Format" (JSON inside Base64 inside DB Blob)
        try:
            # face_info comes from DB as bytes.
            blob_str = face_info.decode("utf-8") 
            # Decode the outer Base64 layer (if packaged)
            json_str = base64.b64decode(blob_str).decode("utf-8")
            # Parse JSON
            data = json.loads(json_str)
            
            if "v" in data and "vec" in data:
                final_v = data["v"]
                final_t = data.get("t", 0)
                final_f = data.get("f", 0)
                # Decode the inner vector
                raw_vec = base64.b64decode(data["vec"])
                final_vec = np.frombuffer(raw_vec, dtype=np.float32)
        except Exception:
            # 2. Fallback: It's "Old Raw Format" (just float32 bytes)
            # This happens for existing users before this update
            final_vec = np.frombuffer(face_info, dtype=np.float32)

        if final_vec is None:
            return False

        face_db.save_faceprints(
            user_id=member_id,
            version=final_v,
            features_type=final_t,
            flags=final_f,
            enroll_vec=final_vec,
            adapt_nomask=final_vec,
            adapt_mask=np.zeros_like(final_vec)
        )
        return True
    except Exception as e:
        logger.error(f"Failed to sync biometric for {member_id}: {e}")
        return False

def rebuild_facedb_index():
    import time
    start_ts = time.time()
    try:
        # 1. Pause cameras logically (don't close connection, just stop querying)
        maintenance_mode.set()
        time.sleep(0.2)

        logger.info("Starting FaceDB index rebuild (Gentle Mode)...")

        members = db_service.list_members()
        total_members = len(members)
        success_count = 0

        # Throttle based on number of faces, not total members
        faces_chunk_size = 200   # rebuild 200 faces, then short sleep
        throttle_sleep = 0.01    # 10 ms

        processed_faces = 0

        for member in members:
            if not member.face_info:
                continue  # skip members with no biometric

            if sync_biometric_to_facedb(member.id, member.face_info):
                success_count += 1

            processed_faces += 1
            if processed_faces % faces_chunk_size == 0:
                time.sleep(throttle_sleep)

        duration = time.time() - start_ts
        logger.info(
            f"Facedb index rebuilt: {success_count}/{total_members} members "
            f"({processed_faces} with face_info) in {duration:.2f}s"
        )
        return True
    except Exception as e:
        logger.error(f"Failed to rebuild facedb index: {e}")
        return False
    finally:
        # 3. Release cameras
        maintenance_mode.clear()
        logger.info("Maintenance Mode disabled.")

# --- METADATA TUNNELING (PACKER) ---
def _store_extracted_prints(user_id: str, extracted_prints) -> None:
    """
    Persist SDK faceprints using 'Tunneling' to preserve metadata (Version/Type).
    """
    # 1. Prepare the vector
    vec = np.asarray(extracted_prints.features, dtype=np.float32)

    # 1a. DUPLICATE CHECK (centralized here)
    try:
        # Only try if FaceDB has an index
        if face_db is not None and face_db._dim is not None:
            matches = face_db.search(vec, k=3)  # returns list of (user_id, distance)

            if matches:
                debug_lines = []
                for mid, dist in matches:
                    sim = 1.0 - float(dist or 0.0)
                    debug_lines.append(f"user={mid}, dist={dist:.4f}, sim={sim:.4f}")
                logger.info(
                    f"[DUP CHECK] For uid={user_id}: {len(matches)} matches -> "
                    + " | ".join(debug_lines)
                )

                best_id, best_dist = matches[0]
                best_sim = 1.0 - float(best_dist or 0.0)

                # Block only if it's a *different* user AND high similarity
                if best_id is not None and str(best_id) != str(user_id) and best_sim >= DUPLICATE_ENROLL_MIN_SCORE:
                    logger.info(
                        f"[DUP CHECK] Duplicate enrollment BLOCKED inside _store_extracted_prints: "
                        f"new uid={user_id} ~ existing uid={best_id} "
                        f"(sim={best_sim:.3f}, dist={best_dist:.3f})"
                    )
                    # HARD STOP: do not save to DB, FaceDB, or server
                    return
            else:
                logger.info(f"[DUP CHECK] For uid={user_id}: FaceDB has no matches (empty index?)")
    except Exception as e:
        logger.error(f"[DUP CHECK] Error during duplicate check in _store_extracted_prints: {e}", exc_info=True)

    vec_b64 = base64.b64encode(vec.tobytes()).decode("ascii")

    # 2. Create the Rich Metadata Object
    rich_data = {
        "v": extracted_prints.version,       # Version
        "t": extracted_prints.features_type, # Type
        "f": extracted_prints.flags,         # Flags
        "vec": vec_b64                       # The actual biometric data
    }
    
    # 3. Serialize to JSON string, then Base64 encode THAT string
    json_str = json.dumps(rich_data)
    packed_blob = base64.b64encode(json_str.encode("utf-8")).decode("ascii")
    
    # 4. Save to Local DB (As bytes, compatible with existing BLOB column)
    db_service.save_member_biometric(user_id, packed_blob.encode("utf-8"))

    # 5. Upsert into Local FaceDB Index immediately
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

    # 6. Push to Server (Async)
    try:
        global bearer_token, sync_service
        if not bearer_token:
            logger.warning(f"[BIOMETRIC SYNC] No bearer token available; recorded locally only.")
            return

        # Server expects {"face_info": "base64_string"}
        biometric_obj = {"face_info": packed_blob}
        biometric_str = json.dumps(biometric_obj)

        def _send_update():
            ok = sync_service.update_member_biometric_sync(user_id, biometric_str, bearer_token)
            if not ok:
                logger.warning(f"[BIOMETRIC SYNC] Server update failed for member {user_id}")

        threading.Thread(target=_send_update, daemon=True).start()

    except Exception as e:
        logger.error(f"[BIOMETRIC SYNC] Error: {e}")



# --- Host Mode Loop Class ---
class HostModeLoop:
    def __init__(
        self,
        rsid_serial_path: str,
        on_success: Callable[[str], None],
        db: FaceDB,
        name: str = "camera",
        device_type: Optional[str] = None,
    ):
        self.serial_path = rsid_serial_path
        self.on_success = on_success
        self.db = db
        self.name = name
        
        # New: per-camera device type ("checkin" / "checkout" or None)
        dt = (device_type or "").strip().lower()
        self.device_type = dt if dt in ("checkin", "checkout") else "checkin"

        self.mode = "enroll"
        self.current_user_id = None
        self.is_running = False
        self._thread = None
        self._fa = None
        self._lock = threading.Lock()
        
        # State & Guard Rails
        self._op_inflight = False
        self._op_guard_timeout = 10.0
        self._device_ready = False
        self._consec_start_errors = 0
        self._cooldown_until = 0.0
        self._reopen_requested = False
        self._mode_switch_cooldown = 0.6
        self._min_auth_period = 0.75
        self._post_op_settle = 0.15
        self._last_auth_start = 0.0
        
        # Camera High Temperature Fix
        # CHANGE 1: Define two distinct intervals
        self._idle_poll_interval = 1.5   # Slow check when no one is around (Cool down)
        self._active_poll_interval = 0.6 # Fast check when traffic is detected
        self._current_poll_interval = self._idle_poll_interval
        
        self._last_activity_time = 0
        self._active_mode_duration = 5.0 # Stay in fast mode for 5 seconds after activity


    def ok(self) -> bool:
        return CAMERA_AVAILABLE and self._fa is not None and self._device_ready

    def start(self):
        if self.is_running:
            return
        self.is_running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        logger.info(f"Host mode loop started for {self.name} ({self.device_type})")

    def _force_reopen(self, cooldown: float = 1.2):
        self._cooldown_until = time.time() + float(cooldown)
        self._reopen_requested = True

    def stop(self):
        self.is_running = False
        if self._thread:
            self._thread.join(timeout=5)

    """
    def set_mode(self, mode: str, user_id: Optional[str] = None):
        prev = self.mode
        self.mode = mode
        self.current_user_id = user_id
        logger.info(f"[{self.name}] Mode: {mode}" + (f" for {user_id}" if user_id else ""))

        if prev != mode:
            self._cooldown_until = time.time() + self._mode_switch_cooldown
            self._reopen_requested = True

        try:
            if 'socketio' in globals() and hasattr(socketio, 'emit'):
                socketio.emit('mode_update', self.get_mode())
        except:
            pass
    """

    def set_mode(self, mode: str, user_id: Optional[str] = None):
        prev = self.mode
        self.mode = mode
        self.current_user_id = user_id
        logger.info(f"[{self.name}] Mode: {mode}" + (f" for {user_id}" if user_id else ""))

        # On mode change, only add a small cooldown.
        # Do NOT force device reopen – keep the FaceAuthenticator session.
        if prev != mode:
            self._cooldown_until = time.time() + self._mode_switch_cooldown

        try:
            if 'socketio' in globals() and hasattr(socketio, 'emit'):
                socketio.emit('mode_update', self.get_mode())
        except:
            pass


    def get_mode(self):
        return {
            "mode": self.mode,
            "user_id": self.current_user_id,
            "is_running": self.is_running,
            "gate": self.name
        }

    def _in_cooldown(self) -> bool:
        return time.time() < self._cooldown_until

    def _configure_device(self):
        cfg = rsid_py.DeviceConfig()
        cfg.algo_flow = rsid_py.AlgoFlow.RecognitionOnly
        cfg.security_level = rsid_py.SecurityLevel.Medium
        cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.Medium
        self._fa.set_device_config(cfg)
        self._device_ready = True
        self._consec_start_errors = 0
        logger.info(f"[{self.name}] F455 device configured.")

    # --- NEW HELPER METHOD ---
    def _flush_buffer(self):
        """
        Low-level flush of the serial input/output buffers.
        Removes stale bytes that cause VersionMismatch (107).
        """
        try:
            # Open port in non-blocking read/write mode
            with open(self.serial_path, 'rb+', buffering=0) as f:
                # TCIOFLUSH flushes both Input (received but not read) 
                # and Output (written but not transmitted)
                # termios.tcflush(f, termios.TCIOFLUSH)
                pass  # Placeholder if termios is not used
            logger.debug(f"[{self.name}] Serial buffer flushed.")
        except Exception as e:
            # It's okay if this fails (e.g. port busy), just warn
            logger.warning(f"[{self.name}] Buffer flush skipped: {e}")

    def _run_loop(self):
        if not CAMERA_AVAILABLE:
            logger.warning(f"[{self.name}] Camera not available - running in simulation mode")
            while self.is_running:
                time.sleep(1)
            return

        # Retry counter
        consecutive_errors = 0

        while self.is_running:
            # 1. Wait for Maintenance Mode
            if maintenance_mode.is_set():
                time.sleep(0.5)
                continue

            try:
                # Flush buffer before connecting
                self._flush_buffer()
                
                logger.info(f"[{self.name}] Opening session on {self.serial_path}...")
                
                with rsid_py.FaceAuthenticator(self.serial_path) as fa:
                    self._fa = fa
                    self._configure_device()
                    logger.info(f"[{self.name}] Session established.")
                    
                    consecutive_errors = 0 

                    # --- INNER LOOP ---
                    while self.is_running:
                        
                        if maintenance_mode.is_set():
                            # Don't break, just sleep longer to yield USB bus
                            time.sleep(0.5)
                            continue

                        if self._reopen_requested:
                            logger.info(f"[{self.name}] Reopen requested.")
                            self._reopen_requested = False
                            break 

                        try:
                            if self.mode == "enroll" and self.current_user_id:
                                self._handle_enrollment_host()
                            elif self.mode == "auth":
                                self._handle_authentication_host()
                                
                                # FIX: Increase sleep to 0.1s (100ms)
                                # 20ms was too aggressive for the Pi while doing other work.
                                # 100ms is still 10 checks/sec, plenty for auth.
                                time.sleep(0.1) 
                            else:
                                time.sleep(0.2)
                        
                        except Exception as e:
                            err_msg = str(e)
                            
                            if "103" in err_msg or "104" in err_msg or "SerialError" in err_msg:
                                logger.error(f"[{self.name}] Critical Hardware Error: {err_msg}")
                                raise e 
                            
                            logger.warning(f"[{self.name}] Recoverable Error: {err_msg}")
                            time.sleep(0.5)

            except Exception as e:
                consecutive_errors += 1
                logger.error(f"[{self.name}] Session dropped ({consecutive_errors}): {e}")
                
                self._fa = None
                self._op_inflight = False
                
                # Increased Backoff
                sleep_time = min(3.0 * consecutive_errors, 15.0)
                logger.info(f"[{self.name}] Sleeping {sleep_time}s before reconnect...")
                time.sleep(sleep_time)

    # ---------- Host-mode (Real Device) ----------
    def _handle_enrollment_host(self):
        uid = self.current_user_id
        if not uid or self._op_inflight or self._in_cooldown():
            time.sleep(0.05); return

        done = threading.Event()

        def on_result(status, extracted_prints):
            try:
                logger.info(f"[{self.name}] Enroll result: {status}")

                if status == rsid_py.EnrollStatus.Success:
                    # ---- DUPLICATE FACE CHECK WITH LOGGING ----
                    try:
                        # Vector from SDK
                        vec = np.asarray(extracted_prints.features, dtype=np.float32)

                        # Ask FaceDB for nearest neighbors
                        matches = face_db.search(vec, k=3)  # search, NOT query

                        if not matches:
                            logger.info(f"[{self.name}] Duplicate check for uid={uid}: FaceDB empty or no matches.")
                        else:
                            # Log raw matches
                            debug_lines = []
                            for mid, dist in matches:
                                sim = 1.0 - float(dist or 0.0)  # cosine -> similarity
                                debug_lines.append(f"user={mid}, dist={dist:.4f}, sim={sim:.4f}")
                            logger.info(
                                f"[{self.name}] Duplicate check for uid={uid}: {len(matches)} matches -> "
                                + " | ".join(debug_lines)
                            )

                            # Take best match
                            best_id, best_dist = matches[0]
                            best_sim = 1.0 - float(best_dist or 0.0)

                            # Only treat as duplicate if it's a *different* UID and similarity is high
                            if best_id is not None and str(best_id) != str(uid) and best_sim >= DUPLICATE_ENROLL_MIN_SCORE:
                                logger.info(
                                    f"[{self.name}] Duplicate enrollment BLOCKED: "
                                    f"new uid={uid} ~ existing uid={best_id} "
                                    f"(sim={best_sim:.3f}, dist={best_dist:.3f})"
                                )
                                # Do NOT save or sync
                                self.on_fail()
                                self._device_ready = True
                                self._cooldown_until = time.time() + 1.0
                                return

                    except Exception as e:
                        logger.error(f"[{self.name}] Error during duplicate-enroll check: {e}", exc_info=True)
                    # ---- END DUPLICATE CHECK ----

                    # If we reach here, it's not considered a duplicate -> proceed as normal
                    _store_extracted_prints(uid, extracted_prints)
                    self._device_ready = True
                    self._consec_start_errors = 0
                    logger.info(f"[{self.name}] Enrollment successful for {uid}")
                    self._cooldown_until = time.time() + 1.0

                    # Decide post-enrollment mode based on device role:
                    # - Auth devices → back to 'auth' so they keep opening the door.
                    # - Enrollment devices → go to 'idle' to avoid accidental extra enrollments.
                    if DEFAULT_MODE == "auth":
                        self.set_mode("auth")
                    else:
                        # Enrollment-only device
                        self.set_mode("idle")

                    emit_stats_update()



                else:
                    logger.warning(f"[{self.name}] Enroll failed: {status}")
            except Exception as e:
                logger.error(f"[{self.name}] Enroll storage error: {e}")
            finally:
                self._op_inflight = False
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_enroll(on_progress=lambda p: logger.info(f"[enroll] progress: {p}"), on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            self._device_ready = False
            self._consec_start_errors += 1
            logger.error(f"[{self.name}] Enroll start error: {e}")
            self._force_reopen(0.9)
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning(f"[{self.name}] Enroll timeout")
            self._op_inflight = False
            self._force_reopen(1.2)

    def _handle_authentication_host(self):
        # On enrollment-only devices, completely skip auth logic.
        # Please test carefully to ensure no side effects.
        if DEFAULT_MODE == "enroll":
            # Small sleep so we don't spin hot
            time.sleep(0.2)
            return

        if self._op_inflight or self._in_cooldown():
            time.sleep(0.02); return

        now = time.time()

        # CHANGE 2: Dynamic Wait Calculation
        # Check if we should be in Fast Mode or Idle Mode
        if now - self._last_activity_time < self._active_mode_duration:
             current_interval = self._active_poll_interval
        else:
             current_interval = self._idle_poll_interval

        # Calculate wait time based on DYNAMIC interval
        wait_for = self._last_auth_start + current_interval - now
        if wait_for > 0:
            time.sleep(wait_for)
            
        self._last_auth_start = time.time()

        best_user, best_score = None, -1e9
        done = threading.Event()

        def on_result(status, new_prints):
            nonlocal best_user, best_score
            try:
                # CHANGE 3: Detect Activity
                # If we get Success OR even a failure (meaning a face was seen but not matched),
                # we trigger "Fast Mode"
                if status == rsid_py.AuthenticateStatus.Success:
                    self._last_activity_time = time.time() # Reset active timer
                elif status == rsid_py.AuthenticateStatus.Forbidden: 
                    # Forbidden usually means "Face seen, but not authenticated"
                    self._last_activity_time = time.time()

                if status != rsid_py.AuthenticateStatus.Success:
                    return

                self._device_ready = True
                self._consec_start_errors = 0
                
                # --- MATCHING LOGIC (Using FaceDB) ---
                new_vec = np.asarray(new_prints.features, dtype=np.float32)
                try:
                    candidates = [uid for uid, _ in face_db.search(new_vec, k=10)]
                except Exception:
                    candidates = []
                
                if not candidates:
                    members = db_service.list_members()
                    candidates = [m.id for m in members if m.face_info]

                updated = rsid_py.Faceprints()

                for uid in candidates:
                    existing = rsid_py.Faceprints()
                    # The "Tunneled" data handles the versioning correctly now inside face_db.load_faceprints
                    # But we ensure we map it correctly to the SDK struct here.
                    rec_fp = face_db.load_faceprints(uid)
                    
                    if rec_fp:
                        existing.version = rec_fp["version"]
                        existing.features_type = rec_fp["features_type"]
                        existing.flags = rec_fp["flags"]
                        existing.enroll_descriptor = np.asarray(rec_fp["enroll"], dtype=np.int16).tolist()
                        existing.adaptive_descriptor_nomask = np.asarray(rec_fp["adapt_nomask"], dtype=np.int16).tolist()
                        existing.adaptive_descriptor_withmask = np.asarray(rec_fp["adapt_mask"], dtype=np.int16).tolist()
                    else:
                        continue

                    # Match via SDK
                    res = self._fa.match_faceprints(new_prints, existing, updated)
                    logger.debug(f"[{self.name}] User={uid} Score={res.score}")
                    
                    if res.success and res.score > best_score:
                        best_user, best_score = uid, res.score

                    # Save adaptive update logic (simplified for brevity)
                    if res.success:
                         pass 

                if best_user:
                    user_id = str(best_user)

                    # Look up the member in local DB
                    member = db_service.get_member(user_id)
                    member_status = (member.status if member else "unknown").lower()

                    # Only ACTIVE members may open the door
                    if member_status != "active":
                        logger.info(
                            f"[{self.name}] Auth denied for {user_id}: member_status={member_status}"
                        )
                        # Show red/fail on UI, DO NOT open door
                        self.on_fail()
                        return

                    # If we reach here, member is active: open door as usual
                    logger.info(f"[{self.name}] Auth success: {user_id} (Score: {best_score})")

                    try:
                        payload = {
                            "open": 1,
                            "gate": self.name,
                            "door_ch": getattr(self, "door_ch", 1),
                            "uid": user_id,
                        }
                        door_sender.enqueue_open(payload)
                    except Exception as e:
                        logger.error(f"[{self.name}] Door trigger fail: {e}")

                    self.on_success(user_id)
                    self._log_attendance(user_id)
                else:
                    self.on_fail()




            except Exception as e:
                logger.error(f"[{self.name}] Matching error: {e}")
            finally:
                self._op_inflight = False
                done.set()

        self._op_inflight = True
        try:
            with self._lock:
                self._fa.extract_faceprints_for_auth(on_result=on_result)
        except Exception as e:
            self._op_inflight = False
            self._device_ready = False
            self._consec_start_errors += 1
            logger.error(f"[{self.name}] Auth start error: {e}")
            self._force_reopen(0.9)
            return

        if not done.wait(self._op_guard_timeout):
            self._op_inflight = False
            self._force_reopen(1.2)
    
    # Callback helpers
    def on_fail(self):
        pass # Optional: UI feedback for fail

    # ---------- Simulation Mode ----------
    def _handle_enrollment_simulation(self):
        logger.info(f"SIMULATION: Enrollment for {self.current_user_id}")
        dummy_face_data = np.random.rand(515).astype(np.float32)
        
        # Use a simplified struct for simulation
        class MockPrints:
            version = 1
            features_type = 0
            flags = 0
            features = dummy_face_data
            
        _store_extracted_prints(self.current_user_id, MockPrints())
        logger.info(f"SIMULATION: Enrollment successful for {self.current_user_id}")

        # Same post-enrollment mode rules as real host mode.
        if DEFAULT_MODE == "auth":
            self.set_mode("auth")
        else:
            self.set_mode("idle")

        emit_stats_update()
        time.sleep(2)

    def _handle_authentication_simulation(self):
        time.sleep(10) # Slower simulation
        import random
        if random.random() < 0.2:
            members = db_service.list_members()
            enrolled_members = [m for m in members if m.face_info]
            if enrolled_members:
                test_user = enrolled_members[0]
                logger.info(f"SIMULATION: Authentication successful for {test_user.id}")
                self.on_success(test_user.id)
                self._log_attendance(test_user.id)
        else:
            logger.debug("SIMULATION: Waiting for face scan...")

    # ---------- Async Logging ----------
    def _log_attendance(self, user_id: str,
                        event_type: Optional[str] = None,
                        status: str = "success") -> Optional[int]:
        """
        Record attendance locally, then spawn a background thread to sync.
        Prevents blocking the biometric loop.
        """
        try:
            # Determine Event Type based on THIS CAMERA'S configuration
            loop_type = getattr(self, "device_type", None)
            base_type = event_type or loop_type or device_type or "checkin"
            actual_event_type = base_type.strip().lower()
            if actual_event_type not in ("checkin", "checkout"):
                actual_event_type = "checkin"

            # 1. Local Record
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

            # 2. Async Sync
            # If we have a token, fire and forget the network call
            if bearer_token:
                def _bg_sync():
                    try:
                        result = sync_service.send_attendance_event_sync(
                            member_id=user_id,
                            event_type=actual_event_type,
                            bearer_token=bearer_token,
                            branch_id=branch_id,
                            device_id=HEARTBEAT_DEVICE_ID,
                            status=status
                        )
                        if result and result.get("success"):
                            if result.get("processed") or status != "success":
                                db_service.mark_attendance_synced([record_id])
                                logger.info(f"✅ [Async] {actual_event_type} synced for {user_id}")
                            elif result.get("queued"):
                                logger.info(f"✅ [Async] {actual_event_type} queued for {user_id}")
                    except Exception as ex:
                        logger.error(f"❌ [Async] Error: {ex}")

                threading.Thread(target=_bg_sync, daemon=True).start()
            
            return record_id

        except Exception as ex:
            logger.error(f"❌ Error in _log_attendance: {ex}")
            return None




# --- Start Loops (Refactored) ---
def start_host_loops():
    global primary_loop



    for cam_cfg in RSID_CAMERAS:
        # SAFETY CHECK: Skip if config is not a dict
        if not isinstance(cam_cfg, dict):
            logger.warning(f"[init] Skipping invalid camera config entry: {cam_cfg}")
            continue
        name = cam_cfg.get("name", "unnamed")
        port = cam_cfg.get("port")
        door_ch = int(cam_cfg.get("door_ch", 1))
        cam_device_type = (cam_cfg.get("device_type") or "").strip().lower()

        if not port:
            logger.warning(f"[init] Camera config for {name} is missing 'port'; skipping")
            continue

        def make_on_success(camera_name: str, ch: int):
            def _on_success(user_id: str) -> None:
                # Trigger global door for UI visual feedback
                # Actual hardware trigger happens inside HostModeLoop
                door.trigger_open()
            return _on_success

        logger.info(f"[init] Starting Loop '{name}' on {port} (Mode: {cam_device_type}, Ch: {door_ch})")

        instance = HostModeLoop(
            rsid_serial_path=port,
            on_success=make_on_success(name, door_ch),
            db=face_db,
            name=name,
            device_type=cam_device_type,
        )
        instance.door_ch = door_ch

        # Initial mode depends on device role (DEFAULT_MODE):
        # - Auth devices → start in 'auth' (continuous authentication)
        # - Enrollment devices → start in 'idle' (no scanning until requested)
        try:
            if DEFAULT_MODE == "auth":
                instance.set_mode("auth")
            else:
                # Enrollment-only device
                instance.set_mode("idle")
        except NameError:
            # Fallback if DEFAULT_MODE is not defined for some reason
            instance.set_mode("idle")

        instance.start()
        
        # Add to registry
        gate_loops[name] = instance

    if gate_loops:
        # Default primary loop is the first one found (for UI status bar)
        primary_loop = next(iter(gate_loops.values()))
        logger.info(f"[init] Primary loop set to: {primary_loop.name}")
    else:
        logger.warning("[init] No host loops started")

def stop_host_loops():
    for name, loop in gate_loops.items():
        try:
            loop.stop()
        except Exception as e:
            logger.error(f"Error stopping loop {name}: {e}")

# --- API Routes (Refactored) ---

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/config")
def config_page():
    return render_template("config.html")

@app.post("/api/enroll")
def api_enroll_user():
    try:
        data = request.get_json()
        if not data or "user_id" not in data:
            return jsonify({"error": "user_id is required"}), 400

        user_id = data["user_id"]
        user_name = data.get("user_name", user_id)
        
        # Select specific gate, or default to primary
        gate_name = data.get("gate") 
        target_loop = gate_loops.get(gate_name) if gate_name else primary_loop

        if not target_loop:
            return jsonify({"error": "No camera available"}), 500
        
        # Prevent double enrollment initialization on the same gate
        if target_loop.mode == "enroll" and target_loop.current_user_id:
            return jsonify({
                "error": "Enrollment already in progress on this gate",
                "gate": target_loop.name,
                "user_id": target_loop.current_user_id
            }), 409


        if not target_loop:
             return jsonify({"error": "No camera available"}), 500

        # Logic to create member in DB
        existing_member = db_service.get_member(user_id)
        if not existing_member:
            member = Member(id=user_id, name=user_name, status="active")
            db_service.create_member(member)
            logger.info(f"Created local member: {user_id}")

        # Set ONLY the target camera to enroll mode
        target_loop.set_mode("enroll", user_id=user_id)
        
        logger.info(f"Enrollment started for {user_id} on camera: {target_loop.name}")
        socketio.emit('mode_update', target_loop.get_mode())

        return jsonify({
            "success": True, 
            "message": f"Enrollment started on {target_loop.name}", 
            "gate": target_loop.name,
            "mode": target_loop.get_mode()
        })
    except Exception as e:
        logger.error(f"Error starting enrollment: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/mode")
def api_mode():
    data = request.get_json(force=True) or {}
    mode = data.get("mode")
    user_id = data.get("user_id")
    gate_name = data.get("gate")

    # Target specific gate
    target_loop = gate_loops.get(gate_name) if gate_name else primary_loop
    if not target_loop:
        return jsonify({"error": "Target gate not found"}), 404

    # Enforce device role based on DEFAULT_MODE
    if DEFAULT_MODE == "enroll":
        # Enrollment-only device:
        if mode == "auth":
            return jsonify({
                "error": "This device is configured as enrollment-only and cannot switch to auth mode"
            }), 400
        elif mode == "enroll":
            target_loop.set_mode("enroll", user_id=user_id)
            return jsonify({"ok": True, "mode": "enroll", "gate": target_loop.name})
        elif mode in (None, "idle"):
            # Allow UI / API to explicitly put the enrollment device into idle
            target_loop.set_mode("idle")
            return jsonify({"ok": True, "mode": "idle", "gate": target_loop.name})
        else:
            return jsonify({"error": "Invalid mode"}), 400

    # DEFAULT_MODE == "auth" → Auth/turnstile device:
    if mode == "enroll":
        target_loop.set_mode("enroll", user_id=user_id)
        return jsonify({"ok": True, "mode": "enroll", "gate": target_loop.name})
    elif mode == "auth" or mode is None:
        target_loop.set_mode("auth")
        return jsonify({"ok": True, "mode": "auth", "gate": target_loop.name})
    else:
        return jsonify({"error": "Invalid mode"}), 400

@app.get("/api/mode")
def api_get_mode():
    # Returns mode of primary loop for backward compatibility
    if primary_loop:
        return jsonify(primary_loop.get_mode())
    return jsonify({"mode": "unknown", "is_running": False})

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

        camera_ready = primary_loop.ok() if primary_loop else False

        # NEW: Get status for ALL cameras
        cameras_status = []
        for name, l in gate_loops.items():
            cameras_status.append({
                "name": name,
                "ready": l.ok(),
                "mode": l.mode,
                "type": l.device_type
            })

        return jsonify({
            "camera_available": CAMERA_AVAILABLE,
            "camera_ready": camera_ready,
            "cameras": cameras_status, # List of all cameras
            "camera_status": "ready" if camera_ready else ("simulation_mode" if not CAMERA_AVAILABLE else "not_ready"),
            "mode": primary_loop.get_mode() if primary_loop else {},
            "door_open": door.is_open,
            "total_members": len(members),
            "enrolled_members": len(enrolled_members),
            "unsynced_attendance": unsynced_count,
            "bearer_token_available": bool(bearer_token),
            "websocket_status": ws_status,
            "websocket_details": ws_details,
            "device_role": DEFAULT_MODE, # 'auth' or 'enroll' → how this Pi behaves
            "device_type": device_type, # Global default
            "auto_checkout_enabled": auto_checkout_enabled,
            "auto_checkout_timeout_hours": auto_checkout_timeout_hours,
            "attendance_sync_interval_hours": attendance_sync_interval_hours,
            "heartbeat_interval_minutes": heartbeat_interval_minutes,
            "branch_id": branch_id,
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
            "camera_ready": primary_loop.ok() if primary_loop else False,
            "mode": primary_loop.get_mode() if primary_loop else {}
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

@app.get("/api/settings/attendance")
def api_get_attendance_settings():
    """Get attendance configuration settings"""
    try:
        return jsonify({
            "success": True,
            "settings": {
                "device_type": device_type,
                "auto_checkout_enabled": auto_checkout_enabled,
                "auto_checkout_timeout_hours": auto_checkout_timeout_hours,
                "attendance_sync_interval_hours": attendance_sync_interval_hours,
                "heartbeat_interval_minutes": heartbeat_interval_minutes,
                "unsynced_count": len(db_service.get_unsynced_attendance())
            }
        })
    except Exception as e:
        logger.error(f"Error getting attendance settings: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/settings/attendance")
def api_update_attendance_settings():
    global auto_checkout_enabled, auto_checkout_timeout_hours, attendance_sync_interval_hours, heartbeat_interval_minutes, device_type
    try:
        data = request.get_json()
        if "auto_checkout_enabled" in data:
            value = bool(data["auto_checkout_enabled"])
            db_service.set_setting("auto_checkout_enabled", str(value))
            auto_checkout_enabled = value
            logger.info(f"Auto-checkout enabled set to: {value}")
        if "auto_checkout_timeout_hours" in data:
            value = float(data["auto_checkout_timeout_hours"])
            if value <= 0: return jsonify({"error": "Timeout must be greater than 0"}), 400
            db_service.set_setting("auto_checkout_timeout_hours", str(value))
            auto_checkout_timeout_hours = value
            logger.info(f"Auto-checkout timeout set to: {value}h")
        if "attendance_sync_interval_hours" in data:
            value = float(data["attendance_sync_interval_hours"])
            if value <= 0: return jsonify({"error": "Sync interval must be greater than 0"}), 400
            db_service.set_setting("attendance_sync_interval_hours", str(value))
            attendance_sync_interval_hours = value
            logger.info(f"Attendance sync interval set to: {value}h")
        if "device_type" in data:
            value = str(data["device_type"]).lower()
            if value not in ("checkin", "checkout"):
                return jsonify({"error": "device_type must be checkin or checkout"}), 400
            db_service.set_setting("device_type", value)
            device_type = value
            logger.info(f"Device type set to: {value}")
        if "heartbeat_interval_minutes" in data:
            value = float(data["heartbeat_interval_minutes"])
            if value <= 0: return jsonify({"error": "Heartbeat interval must be greater than 0"}), 400
            db_service.set_setting("heartbeat_interval_minutes", str(value))
            heartbeat_interval_minutes = value
            logger.info(f"Heartbeat interval set to: {value} minutes")

        return jsonify({
            "success": True,
            "message": "Settings updated successfully",
            "settings": {
                "device_type": device_type,
                "auto_checkout_enabled": auto_checkout_enabled,
                "auto_checkout_timeout_hours": auto_checkout_timeout_hours,
                "attendance_sync_interval_hours": attendance_sync_interval_hours,
                "heartbeat_interval_minutes": heartbeat_interval_minutes
            }
        })
    except Exception as e:
        logger.error(f"Error updating attendance settings: {e}")
        return jsonify({"error": str(e)}), 500

@app.post("/api/attendance/sync")
def api_trigger_attendance_sync():
    """Manually trigger attendance sync"""
    try:
        if not bearer_token:
            return jsonify({"error": "No bearer token available"}), 400

        unsynced_records = db_service.get_unsynced_attendance()
        if not unsynced_records:
            return jsonify({"success": True, "message": "No unsynced records to sync", "synced_count": 0})

        logger.info(f"Manual sync: {len(unsynced_records)} unsynced records")
        result = sync_service.send_attendance_sync(
            bearer_token=bearer_token,
            attendance_records=unsynced_records,
            branch_id=branch_id,
            device_id=HEARTBEAT_DEVICE_ID
        )

        if result and result.get('success'):
            synced_ids = result.get('synced_ids', [])
            if synced_ids:
                db_service.mark_attendance_synced(synced_ids)
            return jsonify({
                "success": True,
                "message": f"Synced {len(synced_ids)} records",
                "synced_count": len(synced_ids),
                "failed_count": result.get('failed_count', 0)
            })
        else:
            return jsonify({"error": "Sync operation failed"}), 500
    except Exception as e:
        logger.error(f"Error triggering attendance sync: {e}")
        return jsonify({"error": str(e)}), 500

@socketio.on("connect")
def handle_connect(auth=None):
    logger.info("Client connected to web interface")
    socketio.emit("status", {"msg": "Connected to gym management system"})
    try:
        emit_stats_update()
    except Exception as e:
        logger.error(f"Failed to emit stats update: {e}")
    if primary_loop is not None:
        try:
            socketio.emit("mode_update", primary_loop.get_mode())
        except Exception as e:
            logger.error(f"Failed to emit mode update: {e}")

@socketio.on('disconnect')
def handle_disconnect():
    logger.info("Client disconnected from web interface")

@socketio.on('get_status')
def handle_get_status():
    emit_stats_update()

# --- WS Handler Functions (External) ---
def handle_enrollment_message(user_id: str, user_name: str = None):
    try:
        # Only devices configured as enrollment devices should react to WS enrollment broadcasts.
        if DEFAULT_MODE == "auth":
            logger.info(
                f"Ignoring WebSocket enrollment request for user {user_id} "
                f"because this device is configured as AUTH (turnstile) device."
            )
            return

        logger.info(f"Received enrollment request from WebSocket for user: {user_id}")
        existing_member = db_service.get_member(user_id)
        if not existing_member:
            logger.info(f"User {user_id} not found locally, creating new member...")
            member = Member(id=user_id, name=user_name or f"Member {user_id}", status="active")
            if db_service.create_member(member):
                logger.info(f"✅ Created local member: {user_id} ({member.name})")
            else:
                logger.error(f"❌ Failed to create local member: {user_id}")
                return
        
        # Default to primary loop for WS enrollment requests if not specified
        if primary_loop:
            primary_loop.set_mode("enroll", user_id)
            logger.info(f"System set to enrollment mode for user: {user_id}")
            try:
                socketio.emit('mode_update', primary_loop.get_mode())
            except Exception as e:
                logger.warning(f"Failed to emit mode update: {e}")
            emit_stats_update()
        else:
             logger.warning("No primary loop available for WS enrollment request")

    except Exception as e:
        logger.error(f"❌ Failed to handle enrollment message: {e}")

def handle_member_update_message(member_id: str, member_name: str, member_status: str):
    """
    Handle real-time updates. Pauses cameras to prevent USB resource contention.
    """
    # 1. Debounce (Prevent double-writes for the same event)
    import time
    now = time.time()
    last_update = update_cache.get(member_id, 0)
    if now - last_update < 2.0:
        logger.info(f"Skipping duplicate update for {member_id}")
        return
    update_cache[member_id] = now

    try:
        logger.info(f"Processing member update - ID: {member_id}, Name: {member_name}")
        
        # 2. PAUSE CAMERAS (Crucial Fix)
        maintenance_mode.set()
        time.sleep(0.2) # Give camera thread a tiny moment to release the handle

        existing_member = db_service.get_member(member_id)
        if existing_member:
            existing_member.name = member_name
            existing_member.status = member_status
            if db_service.update_member(existing_member):
                logger.info(f"✅ Updated member: {member_id}")
                try: face_db.upsert_user(member_id, member_name)
                except Exception as e: logger.warning(f"Failed to update face DB: {e}")
        else:
            member = Member(id=member_id, name=member_name, status=member_status)
            if db_service.create_member(member):
                logger.info(f"✅ Created new member: {member_id}")
                try: face_db.upsert_user(member_id, member_name)
                except Exception as e: logger.warning(f"Failed to add to face DB: {e}")

        try:
            socketio.emit('member_update', {'member_id': member_id, 'name': member_name, 'status': member_status, 'action': 'updated' if existing_member else 'created'})
        except Exception as e:
            logger.warning(f"Failed to emit member update: {e}")
        
        emit_stats_update()

    except Exception as e:
        logger.error(f"❌ Failed to handle member update message: {e}")
    finally:
        # 3. RESUME CAMERAS
        maintenance_mode.clear()

def handle_batch_member_update(payload: dict):
    """
    Handle server-driven batch status updates for members.

    Intended payload shapes:

    1) Already-decoded data (preferred by our WS client):
       {
         "member_ids": [116221, 2, 3],
         "status": "active",
         "timestamp": "2025-12-01T19:55:30.083801Z"
       }

    2) Raw WS frame shape:
       {
         "event": "batch.member.update",
         "data": "{\"member_ids\":[116221,2,3],\"status\":\"active\",\"timestamp\":\"...\"}",
         "channel": "...",
         ...
       }
    """
    try:
        # --- Normalize to the inner "data" dict we care about ---
        # Case A: WS client already passes `data` decoded as dict with member_ids
        if "member_ids" in payload:
            data = payload
        else:
            raw_data = payload.get("data") or {}

            if isinstance(raw_data, str):
                try:
                    data = json.loads(raw_data)
                except json.JSONDecodeError:
                    logger.error(
                        f"[WS BATCH MEMBER UPDATE] Could not parse JSON from data string: {raw_data!r}"
                    )
                    return
            elif isinstance(raw_data, dict):
                data = raw_data
            else:
                logger.error(
                    f"[WS BATCH MEMBER UPDATE] Unexpected data type: {type(raw_data)}"
                )
                return

        member_ids = data.get("member_ids") or data.get("members") or []
        status_raw = data.get("status") or ""
        status = str(status_raw).lower()
        ts = data.get("timestamp") or data.get("time")

        if not member_ids:
            logger.warning("[WS BATCH MEMBER UPDATE] No member_ids in payload, ignoring.")
            return

        if not status:
            logger.warning("[WS BATCH MEMBER UPDATE] No status in payload, ignoring.")
            return

        logger.info(
            f"[WS BATCH MEMBER UPDATE] members={member_ids} status={status} ts={ts}"
        )

        updated = 0
        created = 0

        for mid in member_ids:
            member_id = str(mid)

            existing_member = db_service.get_member(member_id)

            if existing_member:
                if existing_member.status != status:
                    existing_member.status = status
                    db_service.update_member(existing_member)
                    updated += 1
            else:
                # Create a minimal local record so gate logic can still see status
                member_name = f"Member {member_id}"
                member_obj = Member(
                    id=member_id,
                    name=member_name,
                    status=status,
                    face_info=None,
                )
                db_service.create_member(member_obj)
                created += 1

        logger.info(
            f"[WS BATCH MEMBER UPDATE] Applied status='{status}' "
            f"to {updated} existing + {created} new members"
        )

        # No FaceDB changes here:
        # - Our auth loop already enforces: only status=='active' is allowed.
        # - For non-active statuses (peak blocking, etc.), vectors can stay but will be denied.
    except Exception as e:
        logger.error(
            f"[WS BATCH MEMBER UPDATE] Error handling payload: {e}", exc_info=True
        )

# --- Initialization & Helper Functions ---

def perform_sync(is_full_sync=True):
    """
    Syncs members from server. 
    Also parses the remote base64 blob and stores the real biometric vector
    into our local DB so faceprints.sqlite can be rebuilt correctly.
    """
    global bearer_token

    maintenance_mode.set()

    lock_acquired = sync_lock.acquire(blocking=False)
    if not lock_acquired:
        logger.warning("Sync already in progress, skipping.")
        maintenance_mode.clear()
        return False
    
    try:
        if not bearer_token:
            logger.warning("Cannot perform sync: No bearer token available")
            return False

        logger.info(f"Starting {'FULL' if is_full_sync else 'INCREMENTAL'} sync...")

        data = (sync_service.full_sync_sync(bearer_token)
                if is_full_sync else
                sync_service.incremental_sync_sync(bearer_token))

        if not data or not data.get("success"):
            logger.error(f"Sync request failed: {data.get('message') if data else 'No response'}")
            return False

        # Decide which member list to use
        if is_full_sync:
            members = sync_service.full_sync_all_members_sync(bearer_token)
        else:
            members = data.get("members") or []

        if not members:
            logger.info("[SYNC] No members returned from server.")
            return True

        # Debug summary
        active_members = [m for m in members if str(m.get("status", "")).lower() == "active"]
        logger.info(
            f"[SYNC DEBUG] Total {len(members)} members in this batch, "
            f"{len(active_members)} active"
        )
        for i, sample in enumerate(active_members[:100]):
            logger.info(f"[SYNC DEBUG] Active member #{i+1}: {json.dumps(sample, default=str)[:500]}")
            logger.info(
                f"[SYNC DEBUG] face_id={sample.get('face_id')} "
                f"biometric_data={sample.get('biometric_data')}"
            )

        # --------- NEW: prepare rows for bulk DB upsert ----------
        rows_for_db = []
        biometric_updates = 0

        total = len(members)
        for idx, member_data in enumerate(members, start=1):
            try:
                member_id = str(member_data.get("id"))
                member_name = member_data.get("name", f"Member {member_id}")
                member_status = member_data.get("status", "active")

                # 1. Extract & PARSE Biometric Data

                raw_face_payload = member_data.get("face_id") or member_data.get("biometric_data")

                parsed_face = None
                face_bytes = None

                if raw_face_payload:
                    parsed_face = parse_remote_face_id(raw_face_payload)
                    if parsed_face:
                        biometric_updates += 1
                        logger.debug(...)

                        # NEW: extract the original "face_info" blob so we keep version/type/flags
                        try:
                            face_id_obj = json.loads(raw_face_payload) if isinstance(raw_face_payload, str) else raw_face_payload
                            face_info_b64 = face_id_obj.get("face_info")
                            if face_info_b64:
                                # Store the same thing _store_extracted_prints puts in DB: base64(JSON)
                                face_bytes = face_info_b64.encode("utf-8")
                            else:
                                # Fallback: at least store the raw vector
                                face_bytes = parsed_face["vector_bytes"]
                        except Exception as ex:
                            logger.error(f"[SYNC] Failed to extract face_info blob for member {member_id}: {ex}")
                            face_bytes = parsed_face["vector_bytes"] if parsed_face else None

                rows_for_db.append(
                    (member_id, member_name, member_status, face_bytes)
                )

                # Progress log while preparing
                if idx % 1000 == 0:
                    logger.info(
                        f"[SYNC] Prepared {idx}/{total} members for DB upsert "
                        f"({biometric_updates} with biometric data so far)..."
                    )

            except Exception as ex:
                logger.error(f"Error preparing member {member_data.get('id')}: {ex}")

        logger.info(
            f"[SYNC] Finished preparing {len(rows_for_db)} members "
            f"({biometric_updates} with biometric data)."
        )

        # 2. Bulk write to SQLite
        logger.info(
            f"[SYNC] Starting bulk upsert of {len(rows_for_db)} members into local DB..."
        )
        written, written_with_face = db_service.bulk_upsert_members(rows_for_db)

        logger.info(
            f"[SYNC] DB stage complete: {written} members upserted "
            f"({written_with_face} with face_info)."
        )

        # 3. Rebuild Vector Index (only if needed)
        if is_full_sync and biometric_updates > 0:
            rebuild_facedb_index()
        else:
            logger.info("No new biometric data; skipping FaceDB index rebuild.")

        return True

    except Exception as e:
        logger.error(f"Sync error: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return False

    finally:
        maintenance_mode.clear()

        if lock_acquired and sync_lock.locked():
            try:
                sync_lock.release()
            except RuntimeError:
                logger.warning("sync_lock was already released in finally")


def _mark_processed(member_id: str, event_type: str, timestamp: Optional[str] = None):
    """Helper to mark attendance as processed in DB."""
    try:
        if hasattr(db_service, "mark_attendance_processed_by_member"):
            return db_service.mark_attendance_processed_by_member(member_id, event_type, timestamp)
        elif hasattr(db_service, "mark_last_attendance_synced"):
            return db_service.mark_last_attendance_synced(member_id, event_type)
    except Exception as e:
        logger.debug(f"_mark_processed error: {e}")
    return False

def _register_ws_handlers():
    """Register specific event handlers with the WebSocket client."""
    if not websocket_client or not hasattr(websocket_client, "register_event_handler"):
        return

    def _mk_key(ev: str, data: dict) -> str:
        cid = str(data.get("checkin_id") or data.get("checkout_id") or "")
        if cid: return f"{ev}:{cid}"
        return f"{ev}:{data.get('member_id')}:{data.get('timestamp') or data.get('time')}"

    def on_checkin_queued(data: dict):
        logger.info(f"[WS] checkin.queued: {data}")

    def on_checkout_queued(data: dict):
        logger.info(f"[WS] checkout.queued: {data}")

    def on_checkin_processed(data: dict):
        try:
            key = _mk_key("biometric.checkin.processed", data)
            if key in processed_event_ids: return
            processed_event_ids.add(key)
            
            mid = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            if mid and _mark_processed(mid, "checkin", ts):
                logger.info(f"[WS] CHECKIN processed for {mid}")
        except Exception as e: logger.error(f"[WS] checkin proc error: {e}")

    def on_checkout_processed(data: dict):
        try:
            key = _mk_key("biometric.checkout.processed", data)
            if key in processed_event_ids: return
            processed_event_ids.add(key)
            
            mid = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            if mid and _mark_processed(mid, "checkout", ts):
                logger.info(f"[WS] CHECKOUT processed for {mid}")
        except Exception as e: logger.error(f"[WS] checkout proc error: {e}")

    websocket_client.register_event_handler("biometric.checkin.queued", on_checkin_queued)
    websocket_client.register_event_handler("biometric.checkin.processed", on_checkin_processed)
    websocket_client.register_event_handler("biometric.checkout.queued", on_checkout_queued)
    websocket_client.register_event_handler("biometric.checkout.processed", on_checkout_processed)
    # HENOK THIS IS WHERE YOU WANNA ADD MORE WS HANDLERS
    # Batch member status updates (server-driven access control: peak hours, schedules, etc.)
    websocket_client.register_event_handler(
        "batch.member.update",
        handle_batch_member_update
    )

    # Realtime biometric member updates (face_id changed / captured on server)
    websocket_client.register_event_handler(
        "biometric.member.update",
        handle_member_update_realtime
    )

def initialize_system():
    """
    Main system initialization: Connects WebSocket, gets Token, Registers Handlers, Performs Initial Sync.
    """
    global bearer_token, websocket_client, branch_id
    try:
        logger.info("Initializing system components...")
        
        heartbeat_payload = {
            "device_id": HEARTBEAT_DEVICE_ID,
            "fw_version": "1.0.0",
            "ip": "192.168.1.50",
            "ts": datetime.now(timezone.utc).isoformat() + "Z",
        }

        websocket_client = PusherClient(WS_URL, SERIAL_NUMBER, heartbeat_payload)
        ws_thread = threading.Thread(target=websocket_client.run, daemon=True)
        ws_thread.start()

        logger.info("WebSocket thread started, waiting for connection...")

        # Wait up to 60 seconds for full auth flow
        if websocket_client._subscribed.wait(timeout=60):
            logger.info("✅ WebSocket connected and subscribed")
            bearer_token = websocket_client.bearer_token
            branch_id = websocket_client.branch_id
            
            if bearer_token:
                logger.info("✅ Bearer token obtained")
                _register_ws_handlers()
                logger.info("Performing initial full sync...")
                perform_sync(is_full_sync=True)
            else:
                logger.warning("⚠️ WebSocket connected but no bearer token obtained")
        else:
            logger.warning("⚠️ WebSocket connection timed out (System will run in offline mode)")

    except Exception as e:
        logger.error(f"❌ System initialization failed: {e}")
        import traceback
        logger.error(traceback.format_exc())

# --- Periodic Service Functions ---

def periodic_attendance_sync():
    """Periodically sync unsynced attendance records to the server"""
    while True:
        try:
            # Wait for the configured interval
            time.sleep(attendance_sync_interval_hours * 3600)

            if not bearer_token:
                continue

            unsynced_records = db_service.get_unsynced_attendance()
            if not unsynced_records:
                continue

            logger.info(f"[Attendance Sync] Found {len(unsynced_records)} unsynced records")

            result = sync_service.send_attendance_sync(
                bearer_token=bearer_token,
                attendance_records=unsynced_records,
                branch_id=branch_id,
                device_id=HEARTBEAT_DEVICE_ID
            )

            if result and result.get('success'):
                synced_ids = result.get('synced_ids', [])
                if synced_ids:
                    db_service.mark_attendance_synced(synced_ids)
                    logger.info(f"[Attendance Sync] Synced {len(synced_ids)} records")
        except Exception as e:
            logger.error(f"[Attendance Sync] Error: {e}")

def auto_checkout_service():
    """Monitor for check-ins that need auto-checkout after timeout"""
    while True:
        try:
            # Run every 30 minutes
            time.sleep(1800)

            if not auto_checkout_enabled:
                continue

            members = db_service.list_members()
            # timeout_threshold is always timezone-aware (UTC)
            timeout_threshold = datetime.now(timezone.utc) - timedelta(
                hours=auto_checkout_timeout_hours
            )

            for member in members:
                try:
                    last_checkin = db_service.get_last_checkin(member.id)
                    if not last_checkin:
                        continue

                    # Safely parse timestamp (string or datetime, with/without tz)
                    ts_raw = last_checkin.get("timestamp")
                    if not ts_raw:
                        continue

                    if isinstance(ts_raw, str):
                        # Normalize Z → +00:00 if present
                        ts_str = ts_raw.replace("Z", "+00:00")
                        try:
                            checkin_time = datetime.fromisoformat(ts_str)
                        except ValueError:
                            logger.error(
                                f"[Auto-Checkout] Invalid timestamp format for member {member.id}: {ts_raw!r}"
                            )
                            continue
                    else:
                        # In case DB returns a datetime object directly
                        checkin_time = ts_raw

                    # If still naive, assume UTC; otherwise normalize to UTC
                    if checkin_time.tzinfo is None:
                        checkin_time = checkin_time.replace(tzinfo=timezone.utc)
                    else:
                        checkin_time = checkin_time.astimezone(timezone.utc)

                    # Now both sides are aware (UTC), safe to compare
                    if checkin_time < timeout_threshold:
                        logger.info(f"[Auto-Checkout] Member {member.id} exceeded timeout")
                        if db_service.record_auto_checkout(member.id, HEARTBEAT_DEVICE_ID):
                            try:
                                socketio.emit("auto_checkout", {
                                    "name": member.name,
                                    "timeout_hours": auto_checkout_timeout_hours,
                                })
                            except Exception:
                                # Non-critical: UI notification failed
                                pass

                except Exception as e:
                    logger.error(f"[Auto-Checkout] Error for {member.id}: {e}")

        except Exception as e:
            logger.error(f"[Auto-Checkout] Service error: {e}")

def heartbeat_service():
    """Send periodic heartbeat to server"""
    while True:
        try:
            time.sleep(heartbeat_interval_minutes * 60)

            if not bearer_token:
                continue

            heartbeat_payload = {
                "device_id": HEARTBEAT_DEVICE_ID,
                "fw_version": "1.0.0",
                "ip": "192.168.1.50",
                "ts": datetime.now(timezone.utc).isoformat() + "Z",
                "status": "active",
                "device_type": device_type,
                "branch_id": branch_id,
                "camera_available": CAMERA_AVAILABLE,
                "camera_ready": primary_loop.ok() if primary_loop else False,
                "unsynced_attendance": len(db_service.get_unsynced_attendance())
            }

            try:
                import requests
                url = f"{API_BASE}/api/v1/gateway/biometrics/heartbeat"
                requests.post(url, headers={"Authorization": f"Bearer {bearer_token}"}, json=heartbeat_payload, timeout=15)
                logger.info("[Heartbeat] Sent successfully")
            except Exception as e:
                logger.error(f"[Heartbeat] Request failed: {e}")

        except Exception as e:
            logger.error(f"[Heartbeat] Service error: {e}")

# --- Periodic Threads ---
def periodic_stats_update():
    while True:
        try:
            time.sleep(10)
            emit_stats_update()
        except Exception as e:
            logger.error(f"Error in periodic stats update: {e}")

def start_system():
    def init_thread():
        time.sleep(2)
        initialize_system()
    threading.Thread(target=init_thread, daemon=True).start()

stats_thread = threading.Thread(target=periodic_stats_update, daemon=True)
stats_thread.start()

attendance_sync_thread = threading.Thread(target=periodic_attendance_sync, daemon=True)
attendance_sync_thread.start()
logger.info(f"Attendance sync service started (interval: {attendance_sync_interval_hours}h)")

if auto_checkout_enabled:
    auto_checkout_thread = threading.Thread(target=auto_checkout_service, daemon=True)
    auto_checkout_thread.start()
    logger.info(f"Auto-checkout service started (timeout: {auto_checkout_timeout_hours}h)")

heartbeat_thread = threading.Thread(target=heartbeat_service, daemon=True)
heartbeat_thread.start()
logger.info(f"Heartbeat service started (interval: {heartbeat_interval_minutes} minutes)")

# --- Startup ---
start_host_loops()
start_system()

if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("STARTING GYM MANAGEMENT SYSTEM")
    logger.info("=" * 60)
    logger.info(f"Face database: {DB_PATH}")
    logger.info(f"Web interface: http://localhost:{WEB_PORT}")
    logger.info(f"Device Type: {device_type.upper()}")
    logger.info(f"Device Mode: {DEFAULT_MODE.upper()}")
    logger.info(f"Auto-Checkout: {'ENABLED' if auto_checkout_enabled else 'DISABLED'} ({auto_checkout_timeout_hours}h timeout)")
    logger.info(f"Attendance Sync Interval: {attendance_sync_interval_hours}h")
    logger.info(f"Heartbeat Interval: {heartbeat_interval_minutes} minutes")
    logger.info("=" * 60)

    if not CAMERA_AVAILABLE:
        logger.warning("=" * 60)
        logger.warning("CAMERA NOT AVAILABLE - RUNNING IN SIMULATION MODE")
        logger.warning("- Check /api/status for system status")
        logger.warning("=" * 60)

    logger.info("Usage: python app.py [--device-type {checkin|checkout}]")
    logger.info("")

    try:
        socketio.run(app, host="0.0.0.0", port=WEB_PORT, debug=False, allow_unsafe_werkzeug=True)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        stop_host_loops()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        stop_host_loops()
