import os
import sys
import time
import threading
import logging
import argparse
import json
import base64
import socket
from urllib.parse import urlparse

from typing import Optional, Callable, List, Dict, Any
from datetime import datetime, timezone, timedelta
from collections import deque
from config import DUPLICATE_ENROLL_MIN_SCORE
# import termios # For serial buffer flushing (disabled for cross-platform compatibility) 

import numpy as np
from insightface_engine import InsightFaceCameraEngine, InsightFacePrints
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
SIMULATION_DISABLE_IO = os.getenv("SIMULATION_DISABLE_IO", "0") == "1"

door_sender = sender_from_env()
# --- LED Controller ---
import ledio
led_sender = ledio.sender_from_env()
# ----------------------
if SIMULATION_DISABLE_IO:
    import logging
    logger = logging.getLogger(__name__)
    logger.info("[SIM] Disabling door_sender + led_sender IO (simulation mode)")
    try:
        door_sender.enqueue_open = lambda payload: None
    except Exception:
        pass
    try:
        led_sender.trigger_green = lambda ch: None
        led_sender.trigger_red = lambda ch: None
    except Exception:
        pass


import atexit
atexit.register(door_sender.stop) # FOR DOOR LOOP
atexit.register(led_sender.stop) # FOR LED LOOP (NEW)

import subprocess
import re
from dataclasses import dataclass

# Global Variables for Run Away Conditions Fix for Sync
#Threading lock to prevent concurrent syncs
sync_lock = threading.Lock()
# Simple cache 
update_cache = {} 
ENROLL_REQUEST_FLAGS: Dict[str, Dict[str, Any]] = {}

# Stop enrollment attempts after this many seconds if no face is captured.
ENROLL_REQUEST_TIMEOUT_SEC = 20

ATTENDANCE_DEDUP_SEC = 10  # 10–20s is a good start

STATUS_CHECK_CACHE_SEC = 10.0  # local TTL cache (seconds)
STATUS_CHECK_TIMEOUT_SEC = 2.5  # status-check read timeout (seconds)
STATUS_CHECK_WS_TIMEOUT_SEC = 0.6  # WS wait time before falling back to HTTP

# =========================
# Fast Server Offline Gate
# =========================
# Purpose: prevent long stalls (often ~5–10s) caused by DNS/network issues when calling
# the server "status-check" endpoint. If the server is deemed unreachable quickly,
# we skip the HTTP call and immediately fallback to local DB.

OFFLINE_GATE_ENABLED = os.getenv("OFFLINE_GATE_ENABLED", "1").strip() not in ("0", "false", "False")
OFFLINE_GATE_COOLDOWN_SEC = float(os.getenv("OFFLINE_GATE_COOLDOWN_SEC", "20"))
OFFLINE_GATE_OK_TTL_SEC = float(os.getenv("OFFLINE_GATE_OK_TTL_SEC", "10"))
OFFLINE_GATE_DNS_TIMEOUT_SEC = float(os.getenv("OFFLINE_GATE_DNS_TIMEOUT_SEC", "0.25"))
OFFLINE_GATE_TCP_TIMEOUT_SEC = float(os.getenv("OFFLINE_GATE_TCP_TIMEOUT_SEC", "0.25"))
OFFLINE_GATE_TCP_PORT = int(os.getenv("OFFLINE_GATE_TCP_PORT", "443"))

_offline_gate_lock = threading.Lock()
_server_offline_until_ts = 0.0
_server_last_ok_ts = 0.0
_server_last_mark_ts = 0.0
_server_offline_reason = ""

# app.py
import sys

# When run as a script ("python app.py"), this module is __main__.
# Make sure "import app" returns this same module, not a second copy.
if __name__ == "__main__":
    sys.modules.setdefault("app", sys.modules[__name__])


# =========================
# USB Profile Camera (5MP) for enrollment photos
# =========================

PROFILE_CAM_DEV = os.getenv("PROFILE_CAM_DEV", "/dev/video0")
PROFILE_CAM_JPEG_Q = int(os.getenv("PROFILE_CAM_JPEG_Q", "2"))     # 2 best .. 31 worst
PROFILE_CAM_WARMUP_S = float(os.getenv("PROFILE_CAM_WARMUP_S", "0.8"))

@dataclass
class _UsbCamMode:
    pixfmt: str
    width: int
    height: int

_USB_BEST_MODE: Optional[_UsbCamMode] = None
_USB_BEST_MODE_ERR: Optional[str] = None

def _run_cmd(cmd: list[str]) -> str:
    return subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT)

def _api_host_from_base() -> str:
    """Extract hostname from API_BASE (e.g. https://gympeak.io -> gympeak.io)."""
    try:
        host = urlparse(API_BASE).hostname
        return host or str(API_BASE).replace("https://", "").replace("http://", "").split("/")[0]
    except Exception:
        return "gympeak.io"


def _fast_resolve_ipv4(host: str, timeout_sec: float) -> Optional[str]:
    """Resolve IPv4 quickly using `getent` (killed by timeout)."""
    host = (host or "").strip()
    if not host:
        return None

    # Preferred: getent ahostsv4
    try:
        p = subprocess.run(
            ["getent", "ahostsv4", host],
            capture_output=True,
            text=True,
            timeout=float(timeout_sec),
        )
        if p.returncode == 0:
            for line in (p.stdout or "").splitlines():
                ip = (line.split() or [""])[0].strip()
                if ip.count(".") == 3:
                    return ip
    except Exception:
        pass

    # Fallback: do socket DNS in a short-lived thread
    out: Dict[str, Any] = {}

    def _worker():
        try:
            out["ip"] = socket.gethostbyname(host)
        except Exception as e:
            out["err"] = str(e)

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    t.join(timeout=float(timeout_sec))
    return out.get("ip")


def _fast_tcp_probe(ip: str, port: int, timeout_sec: float) -> bool:
    """Quick TCP connect probe (no TLS handshake) to verify basic reachability."""
    try:
        with socket.create_connection((ip, int(port)), timeout=float(timeout_sec)):
            return True
    except Exception:
        return False


def _mark_server_offline(reason: str) -> None:
    global _server_offline_until_ts, _server_offline_reason, _server_last_mark_ts
    now = time.time()
    with _offline_gate_lock:
        _server_offline_until_ts = now + OFFLINE_GATE_COOLDOWN_SEC
        _server_offline_reason = str(reason)
        # Avoid log spam: only log when we transition to offline (or after a while)
        if (now - _server_last_mark_ts) > 3.0:
            _server_last_mark_ts = now
            logger.warning(
                f"[offline-gate] Marking server OFFLINE for {OFFLINE_GATE_COOLDOWN_SEC:.1f}s (reason={reason})"
            )


def _server_status_check_allowed_fast() -> bool:
    """Return True if it's worth attempting a status-check HTTP call right now."""
    global _server_last_ok_ts, _server_offline_reason
    if not OFFLINE_GATE_ENABLED:
        return True

    now = time.time()
    host = _api_host_from_base()

    with _offline_gate_lock:
        if now < _server_offline_until_ts:
            return False
        if (now - _server_last_ok_ts) <= OFFLINE_GATE_OK_TTL_SEC:
            return True

    ip = _fast_resolve_ipv4(host, OFFLINE_GATE_DNS_TIMEOUT_SEC)
    if not ip:
        _mark_server_offline("dns")
        return False

    if not _fast_tcp_probe(ip, OFFLINE_GATE_TCP_PORT, OFFLINE_GATE_TCP_TIMEOUT_SEC):
        _mark_server_offline("tcp")
        return False

    # Mark OK
    with _offline_gate_lock:
        _server_last_ok_ts = now
        _server_offline_reason = ""
    return True


def _usb_get_best_mode(dev: str) -> _UsbCamMode:
    """
    Uses v4l2-ctl to list supported formats/resolutions.
    Picks largest resolution, preferring MJPG if available.
    """
    out = _run_cmd(["v4l2-ctl", "-d", dev, "--list-formats-ext"])

    pixfmt = None
    modes: list[_UsbCamMode] = []

    for line in out.splitlines():
        line = line.strip()
        m_fmt = re.search(r"Pixel Format:\s+'(\w+)'", line)
        if m_fmt:
            pixfmt = m_fmt.group(1)
            continue

        m_size = re.search(r"Size:\s+Discrete\s+(\d+)x(\d+)", line)
        if m_size and pixfmt:
            w = int(m_size.group(1))
            h = int(m_size.group(2))
            modes.append(_UsbCamMode(pixfmt=pixfmt, width=w, height=h))

    if not modes:
        return _UsbCamMode(pixfmt="MJPG", width=1920, height=1080)

    preferred = [m for m in modes if m.pixfmt.upper() == "MJPG"]
    candidates = preferred if preferred else modes
    return max(candidates, key=lambda m: (m.width * m.height, m.width))

def _usb_warmup(dev: str, mode: _UsbCamMode) -> None:
    input_fmt = "mjpeg" if mode.pixfmt.upper() == "MJPG" else "yuyv422"
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-f", "v4l2",
        "-input_format", input_fmt,
        "-video_size", f"{mode.width}x{mode.height}",
        "-i", dev,
        "-t", str(PROFILE_CAM_WARMUP_S),
        "-f", "null", "-"
    ]
    try:
        subprocess.run(cmd, check=True)
    except Exception:
        pass  # warmup is optional

def capture_profile_photo_usb_jpeg() -> Optional[bytes]:
    """
    Captures ONE JPEG frame from the USB camera and returns it as bytes (or None).
    """
    global _USB_BEST_MODE, _USB_BEST_MODE_ERR

    if not os.path.exists(PROFILE_CAM_DEV):
        logger.warning(f"[USB CAM] Device not found: {PROFILE_CAM_DEV}")
        return None

    if _USB_BEST_MODE is None:
        try:
            _USB_BEST_MODE = _usb_get_best_mode(PROFILE_CAM_DEV)
            _USB_BEST_MODE_ERR = None
            logger.info(f"[USB CAM] Mode: {_USB_BEST_MODE.pixfmt} {_USB_BEST_MODE.width}x{_USB_BEST_MODE.height}")
        except Exception as e:
            _USB_BEST_MODE_ERR = str(e)
            logger.error(f"[USB CAM] Failed to detect modes: {_USB_BEST_MODE_ERR}")
            return None

    mode = _USB_BEST_MODE
    input_fmt = "mjpeg" if mode.pixfmt.upper() == "MJPG" else "yuyv422"

    try:
        _usb_warmup(PROFILE_CAM_DEV, mode)

        # Write JPEG to stdout as bytes (no temp files)
        cmd = [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-f", "v4l2",
            "-input_format", input_fmt,
            "-video_size", f"{mode.width}x{mode.height}",
            "-i", PROFILE_CAM_DEV,
            "-vf", "select=gte(n\\,15)",   # skip unstable frames
            "-frames:v", "1",
            "-q:v", str(PROFILE_CAM_JPEG_Q),
            "-f", "image2pipe",
            "-vcodec", "mjpeg",
            "pipe:1"
        ]
        out = subprocess.check_output(cmd, stderr=subprocess.STDOUT)
        if out:
            return out
        return None

    except subprocess.CalledProcessError as e:
        logger.error(f"[USB CAM] ffmpeg capture failed: {e.output.decode(errors='ignore') if e.output else e}")
        return None
    except Exception as e:
        logger.error(f"[USB CAM] capture error: {e}", exc_info=True)
        return None



def normalize_profile_photo_jpeg(
    jpeg_bytes: bytes,
    out_w: int = 600,
    out_h: int = 800,          # 3x4 aspect
    face_h_ratio: float = 0.45, # face bbox height ≈ 45% of final crop height
    face_top_ratio: float = 0.18 # face top sits ≈ 18% from top of crop
) -> bytes:
    """
    Convert a raw camera JPEG into a normalized 'ID-style' 3x4 portrait.
    - Zooms (via crop+resize) when person is far.
    - Keeps head higher/consistent when person is shorter.
    """
    try:
        import cv2
        import numpy as np
    except ImportError:
        # If OpenCV isn't installed, just return original
        return jpeg_bytes

    img = cv2.imdecode(np.frombuffer(jpeg_bytes, np.uint8), cv2.IMREAD_COLOR)
    if img is None:
        return jpeg_bytes

    H, W = img.shape[:2]
    target_aspect = out_w / out_h  # 3/4 = 0.75

    gray = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)

    # Haar cascade is bundled with opencv-python via cv2.data.haarcascades
    cascade_path = cv2.data.haarcascades + "haarcascade_frontalface_default.xml"
    face_cascade = cv2.CascadeClassifier(cascade_path)

    faces = face_cascade.detectMultiScale(
        gray,
        scaleFactor=1.1,
        minNeighbors=5,
        minSize=(max(60, W // 20), max(60, H // 20)),
    )

    def clamp(v, lo, hi):
        return max(lo, min(hi, v))

    def crop_with_aspect_center(img_in, aspect, y_bias=-0.08):
        # fallback: center crop to aspect, with slight upward bias
        h, w = img_in.shape[:2]
        if w / h > aspect:
            crop_h = h
            crop_w = int(crop_h * aspect)
        else:
            crop_w = w
            crop_h = int(crop_w / aspect)

        cx = w // 2
        cy = int(h // 2 + y_bias * h)

        x1 = clamp(cx - crop_w // 2, 0, w - crop_w)
        y1 = clamp(cy - crop_h // 2, 0, h - crop_h)
        return img_in[y1:y1 + crop_h, x1:x1 + crop_w]

    if len(faces) == 0:
        crop = crop_with_aspect_center(img, target_aspect)
    else:
        # pick largest face
        x, y, w, h = max(faces, key=lambda f: f[2] * f[3])

        # If face is extremely small, result will be too blurry when zoomed.
        # You can enforce a minimum and ask user to come closer (optional).
        # if h < 0.10 * H: return jpeg_bytes

        crop_h = int(h / max(1e-6, face_h_ratio))
        crop_w = int(crop_h * target_aspect)

        cx = int(x + w / 2)
        # place face-top at a consistent position in the crop
        y1 = int(y - face_top_ratio * crop_h)
        x1 = int(cx - crop_w / 2)

        # clamp crop inside image
        x1 = clamp(x1, 0, W - crop_w)
        y1 = clamp(y1, 0, H - crop_h)

        crop = img[y1:y1 + crop_h, x1:x1 + crop_w]

    resized = cv2.resize(crop, (out_w, out_h), interpolation=cv2.INTER_AREA)

    ok, enc = cv2.imencode(".jpg", resized, [int(cv2.IMWRITE_JPEG_QUALITY), 90])
    return enc.tobytes() if ok else jpeg_bytes


def make_background_white_jpeg(jpeg_bytes: bytes, out_w=600, out_h=800) -> bytes:
    """
    Takes a 3x4 cropped portrait JPEG and replaces background with white using MediaPipe segmentation.
    """
    import cv2, numpy as np
    import mediapipe as mp

    img = cv2.imdecode(np.frombuffer(jpeg_bytes, np.uint8), cv2.IMREAD_COLOR)
    if img is None:
        return jpeg_bytes

    img = cv2.resize(img, (out_w, out_h), interpolation=cv2.INTER_AREA)
    rgb = cv2.cvtColor(img, cv2.COLOR_BGR2RGB)

    mp_seg = mp.solutions.selfie_segmentation
    with mp_seg.SelfieSegmentation(model_selection=1) as seg:
        res = seg.process(rgb)

    if res.segmentation_mask is None:
        return jpeg_bytes

    mask = res.segmentation_mask
    # Tune threshold: higher = keep less background, lower = keep more
    mask_bin = (mask > 0.6).astype(np.uint8) * 255

    # Feather edges to avoid harsh cutouts (hair/shoulders)
    mask_bin = cv2.GaussianBlur(mask_bin, (9, 9), 0)
    alpha = (mask_bin.astype(np.float32) / 255.0)[..., None]

    white = np.full_like(img, 255)
    out = (img.astype(np.float32) * alpha + white.astype(np.float32) * (1 - alpha)).astype(np.uint8)

    ok, enc = cv2.imencode(".jpg", out, [int(cv2.IMWRITE_JPEG_QUALITY), 92])
    return enc.tobytes() if ok else jpeg_bytes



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
# InsightFace uses normal RGB/USB cameras through OpenCV.
# We keep the CAMERA_AVAILABLE variable name so the rest of the app/UI remains compatible.
try:
    from insightface_engine import get_model
    get_model()
    CAMERA_AVAILABLE = True
    PREVIEW_AVAILABLE = False
    rsid_py = None  # compatibility only; the F455 SDK is no longer used
    logger.info("InsightFace camera package loaded successfully")
except Exception as e:
    rsid_py = None
    CAMERA_AVAILABLE = False
    PREVIEW_AVAILABLE = False
    logger.warning(f"InsightFace not available: {e}")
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
# Used only to coordinate simulation timing on machines without the camera
initial_full_sync_done = threading.Event()
# Marks whether we've already run the "first time online" sync after WS becomes ready
ws_post_connect_init_done = threading.Event()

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
    DEFAULT_MODE = 'auth'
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

        # 2) Send command to doorio
        try:
            payload = build_open_payload(member_id or None)

            # ✅ Choose channel:
            # - if server provides door_ch use it
            # - else use local configured default (CH2 in your setup)
            default_ch = int(os.getenv("DOOR_GPIO_DEFAULT_CH", "2"))
            try:
                payload["door_ch"] = int(data.get("door_ch", default_ch))
            except Exception:
                payload["door_ch"] = default_ch
                logger.warning(f"[REMOTE] Invalid door_ch in data; using default_ch={default_ch}")

            # Optional gate label (helps cooldown + logs)
            payload["gate"] = str(data.get("gate") or "remote")

            door_sender.enqueue_open(payload)
            logger.info(f"[REMOTE] door.open enqueued (payload={payload})")
        except Exception as e:
            logger.error(f"[REMOTE] Failed to enqueue door.open: {e}")
    except Exception as e:
        logger.error(f"[REMOTE] handle_remote_door_open error: {e}")



def handle_batch_member_status_update(payload: dict):
    try:
        member_ids = payload.get("member_ids") or []
        status = str(payload.get("status") or "").lower()
        ts = payload.get("timestamp")

        logger.info(
            f"[WS BATCH] batch.member.update: {len(member_ids)} members, "
            f"status={status}, ts={ts}"
        )

        if not member_ids:
            logger.info("[WS BATCH] No member_ids provided, nothing to update.")
            return

        updated_count = 0
        created_count = 0

        for mid in member_ids:
            member_id = str(mid)
            m = db_service.get_member(member_id)

            if m:
                if m.status != status:
                    old_status = m.status
                    m.status = status
                    db_service.update_member(m)
                    updated_count += 1
                    logger.debug(
                        f"[WS BATCH] Updated member {member_id} status "
                        f"{old_status} -> {status}"
                    )
            else:
                # Create a stub member with this status so auth logic
                # will know they are active/inactive even if biometrics
                # will be synced later.
                m = Member(
                    id=member_id,
                    name=f"Member {member_id}",
                    status=status,
                    face_info=None,
                )
                db_service.create_member(m)
                created_count += 1
                logger.debug(
                    f"[WS BATCH] Created stub member {member_id} with status={status}"
                )

        logger.info(
            f"[WS BATCH] batch.member.update complete: "
            f"{updated_count} updated, {created_count} created, status={status}"
        )

    except Exception as e:
        logger.error(
            f"[WS BATCH] Error handling batch.member.update: {e}",
            exc_info=True,
        )



# --- METADATA TUNNELING (UNPACKER) ---

def handle_member_update_realtime(payload: dict):
    """
    Handle realtime member updates from `biometric.member.update`.

    Expected payload (flat):

    {
      "tenant_id": 1,
      "branch_id": 1,
      "timestamp": "ISO8601",
      "is_staff": false,
      "member_id": 123,
      "member_name": "John Doe",
      "face_id": "hash...",
      "status": "active",
      "extra": {...}
    }
    """
    try:
        tenant_id = payload.get("tenant_id")
        branch_id = payload.get("branch_id")
        ts = payload.get("timestamp")

        # --- flat fields from WS payload ---
        member_id_raw = payload.get("member_id")
        if not member_id_raw:
            logger.error("[WS MEMBER UPDATE] Missing member_id in payload")
            return

        member_id = str(member_id_raw)
        member_name = payload.get("member_name") or f"Member {member_id}"
        status = str(payload.get("status") or "").lower()

        # face_id or biometric_data (just in case)
        raw_face_payload = payload.get("face_id") or payload.get("biometric_data")

        logger.info(
            f"[WS MEMBER UPDATE] tenant={tenant_id} branch={branch_id} "
            f"member_id={member_id} status={status} ts={ts}"
        )

        # --- normalize is_staff from top-level payload ---
        raw_is_staff = payload.get("is_staff")
        if isinstance(raw_is_staff, str):
            is_staff_bool = raw_is_staff.strip().lower() in ("1", "true", "yes", "y")
        else:
            is_staff_bool = bool(raw_is_staff)
        is_staff = 1 if is_staff_bool else 0  # store as int for DB

        # Get any existing local record
        existing_member = db_service.get_member(member_id)

        # If you ever want to filter by branch:
        # if BRANCH_ID is not None and branch_id != BRANCH_ID:
        #     logger.info("[WS MEMBER UPDATE] Different branch, ignoring.")
        #     return

        # --- INACTIVE / NON-ACTIVE MEMBERS ---
        # Update local DB status, but do NOT touch FaceDB

        if status != "active":
            logger.info(
                f"[WS MEMBER UPDATE] Member {member_id} not active (status={status}). "
                f"Still saving full payload to local DB (including biometric if provided)."
            )

            # Try to extract/store biometric for inactive too
            face_bytes_to_store = None
            if raw_face_payload:
                parsed_face = parse_remote_face_id(raw_face_payload)
                if parsed_face:
                    # Prefer base64 face_info blob (if your payload provides it)
                    try:
                        face_id_obj = (
                            json.loads(raw_face_payload)
                            if isinstance(raw_face_payload, str)
                            else raw_face_payload
                        )
                        face_info_b64 = face_id_obj.get("face_info")
                        if face_info_b64:
                            face_bytes_to_store = face_info_b64.encode("utf-8")
                        else:
                            # fallback: store raw vector bytes (if present)
                            face_bytes_to_store = parsed_face.get("vector_bytes")
                    except Exception:
                        face_bytes_to_store = parsed_face.get("vector_bytes")

            if existing_member:
                existing_member.name = member_name
                existing_member.status = status
                existing_member.is_staff = is_staff

                # IMPORTANT: update face_info even if inactive
                if face_bytes_to_store:
                    existing_member.face_info = face_bytes_to_store

                db_service.update_member(existing_member)
                logger.info(
                    f"[WS MEMBER UPDATE] Updated DB entry for member {member_id} "
                    f"to status={status}, is_staff={is_staff}, face={'yes' if face_bytes_to_store else 'no'}"
                )
            else:
                # Create local member even if inactive, WITH face_info if available
                member_obj = Member(
                    id=member_id,
                    name=member_name,
                    status=status,
                    face_info=face_bytes_to_store,   # <-- key change
                    is_staff=is_staff,
                )
                db_service.create_member(member_obj)
                logger.info(
                    f"[WS MEMBER UPDATE] Created member {member_id} in local DB "
                    f"status={status}, face={'yes' if face_bytes_to_store else 'no'}"
                )

            # OPTIONAL BUT RECOMMENDED:
            # Update FaceDB too, so camera matches the person and you can deny as "inactive"
            # instead of treating them as "unknown".
            if face_bytes_to_store:
                maintenance_mode.set()
                try:
                    sync_biometric_to_facedb(member_id, face_bytes_to_store)
                finally:
                    maintenance_mode.clear()

            return


        # --- ACTIVE MEMBERS: update biometrics as before ---

        # Parse the remote base64 blob using the SAME logic as perform_sync
        parsed_face = None
        if raw_face_payload:
            parsed_face = parse_remote_face_id(raw_face_payload)

        if not parsed_face:
            logger.info(
                f"[WS MEMBER UPDATE] No valid face data for member {member_id}, skipping biometric update."
            )
            # Still make sure name/status/is_staff are up to date in DB
            if existing_member:
                existing_member.name = member_name
                existing_member.status = status
                existing_member.is_staff = is_staff
                db_service.update_member(existing_member)
            else:
                member_obj = Member(
                    id=member_id,
                    name=member_name,
                    status=status,
                    face_info=None,
                    is_staff=is_staff,
                )
                db_service.create_member(member_obj)
            return

        vector_bytes = parsed_face["vector_bytes"]
        v = parsed_face["version"]
        t = parsed_face["type"]
        f = parsed_face["flags"]

        # If we already have exactly the same bytes/status/is_staff, skip
        if (
            existing_member
            and existing_member.face_info == vector_bytes
            and existing_member.status == status
            and getattr(existing_member, "is_staff", is_staff) == is_staff
        ):
            logger.info(
                f"[WS MEMBER UPDATE] Member {member_id} already has same biometric "
                f"vector + status + is_staff, no update needed."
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
        member_obj.is_staff = is_staff

        # Save into Gym Management DB
        if existing_member:
            db_service.update_member(member_obj)
            logger.info(f"[WS MEMBER UPDATE] Updated DB entry for member {member_id}")
        else:
            db_service.create_member(member_obj)
            logger.info(f"[WS MEMBER UPDATE] Created DB entry for new member {member_id}")

        # Push into FaceDB for THIS member only
        maintenance_mode.set()
        try:
            if sync_biometric_to_facedb(
                member_id,
                vector_bytes,
                version=v,
                features_type=t,
                flags=f,
            ):
                logger.info(
                    f"[WS MEMBER UPDATE] Realtime biometric synced to FaceDB for "
                    f"member {member_id} (version={v}, type={t}, flags={f})"
                )
            else:
                logger.error(
                    f"[WS MEMBER UPDATE] Failed to sync biometric to FaceDB for member {member_id}"
                )
        finally:
            maintenance_mode.clear()

    except Exception as e:
        logger.error(
            f"[WS MEMBER UPDATE] Error handling realtime member update: {e}",
            exc_info=True,
        )


def sync_biometric_to_facedb(member_id: str, face_info: bytes,
                             version: Optional[int] = None,
                             features_type: Optional[int] = None,
                             flags: Optional[int] = None,
                             member_name: Optional[str] = None) -> bool: # <-- Added member_name arg
    """
    Decodes biometric blob. Handles both "Old Raw" format and "New Rich" (Tunneled) format.
    Ensures version/type metadata is preserved when syncing between Pis via server.
    """
    try:
        # OPTIMIZATION: Only query DB if name is not provided
        name_to_use = member_name
        
        if not name_to_use:
            member = db_service.get_member(member_id) # <--- The Slow Line
            if not member:
                return False
            name_to_use = member.name or member_id

        # Insert into FaceDB (In-Memory or Memory-Mapped)
        face_db.upsert_user(member_id, name_to_use)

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
        
        expected_dim = int(os.getenv("INSIGHTFACE_EMBEDDING_DIM", "512"))
        if int(final_vec.shape[0]) != expected_dim:
            logger.warning(
                f"Skipping biometric for {member_id}: vector dim={final_vec.shape[0]} "
                f"does not match InsightFace dim={expected_dim}. Re-enrollment is required."
            )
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

# NEW FAST REBUILD METHOD:
def rebuild_facedb_index(preloaded_data=None):
    import time
    start_ts = time.time()
    try:
        # 1. Pause cameras
        maintenance_mode.set()
        logger.info("Starting FaceDB index rebuild (Batch Mode)...")

        members_source = []
        if preloaded_data:
            members_source = preloaded_data
            logger.info(f"Using {len(members_source)} preloaded records from memory.")
        else:
            logger.info("Reading members from Database...")
            members_source = db_service.list_members()

        # 2. Prepare Batch List
        batch_list = []
        
        for item in members_source:
            # Handle Tuple (Fast) vs Object (Slow)
            if isinstance(item, tuple):
                m_id = item[0]
                m_name = item[1]
                face_info = item[4]
            else:
                m_id = item.id
                m_name = item.name
                face_info = item.face_info

            if not face_info:
                continue

            # --- PARSING LOGIC (Inlined for speed) ---
            # We must parse the blob to get vector/version/etc
            final_vec = None
            final_v = 1
            final_t = 0
            final_f = 0

            try:
                # Try New Format
                blob_str = face_info.decode("utf-8")
                json_str = base64.b64decode(blob_str).decode("utf-8")
                data = json.loads(json_str)
                if "vec" in data:
                    final_v = data.get("v", 1)
                    final_t = data.get("t", 0)
                    final_f = data.get("f", 0)
                    raw_vec = base64.b64decode(data["vec"])
                    final_vec = np.frombuffer(raw_vec, dtype=np.float32)
            except Exception:
                # Fallback Old Format
                try:
                    final_vec = np.frombuffer(face_info, dtype=np.float32)
                except Exception:
                    pass

            if final_vec is None:
                continue
            expected_dim = int(os.getenv("INSIGHTFACE_EMBEDDING_DIM", "512"))
            if int(final_vec.shape[0]) != expected_dim:
                logger.warning(
                    f"[SYNC] Skipping member {m_id}: biometric dim={final_vec.shape[0]} "
                    f"is not InsightFace dim={expected_dim}. Re-enroll this member."
                )
                continue

            # Ensure user exists in FaceDB users table
            # (Upserting user is fast, we can keep doing this one-by-one or batch it too, 
            # but usually the bottleneck is the vector index, so this is fine).
            face_db.upsert_user(m_id, m_name)

            # Add to batch
            batch_list.append({
                'user_id': m_id,
                'version': final_v,
                'features_type': final_t,
                'flags': final_f,
                'enroll_vec': final_vec
            })

        # 3. Execute Batch Save
        if batch_list:
            logger.info(f"Writing {len(batch_list)} faces to FaceDB in one batch...")
            face_db.save_faceprints_batch(batch_list)

        duration = time.time() - start_ts
        logger.info(
            f"Facedb index rebuilt: {len(batch_list)}/{len(members_source)} members "
            f"in {duration:.2f}s"
        )
        return True

    except Exception as e:
        logger.error(f"Failed to rebuild facedb index: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return False
    finally:
        maintenance_mode.clear()
        logger.info("Maintenance Mode disabled.")

# OLD GENTLE REBUILD METHOD:
# kept as a failsafe fallback
def rebuild_facedb_index_SLOW_OLD():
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

def _store_extracted_prints(
    user_id: str,
    extracted_prints,
    profile_image_bytes: Optional[bytes] = None,
) -> None:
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

    rich_data = {
        "v": extracted_prints.version,
        "t": extracted_prints.features_type,
        "f": extracted_prints.flags,
        "model": os.getenv("INSIGHTFACE_MODEL_NAME", "buffalo_l"),
        "engine": "insightface",
        "dim": int(vec.shape[0]),
        "vec": vec_b64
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
            # Get flags we stored when the WebSocket "Biometric request" arrived
            flags = ENROLL_REQUEST_FLAGS.get(str(user_id)) or {}
            is_staff = bool(flags.get("is_staff"))

            ok = sync_service.update_member_biometric_sync(
                member_id=user_id,
                biometric_data=biometric_str,
                bearer_token=bearer_token,           # use global bearer_token
                profile_image_bytes=profile_image_bytes,
                is_staff=is_staff,
            )

            # Clean up for this user
            ENROLL_REQUEST_FLAGS.pop(str(user_id), None)

            if not ok:
                logger.warning(
                    f"[BIOMETRIC SYNC] Server update failed for member {user_id}"
                )


        threading.Thread(target=_send_update, daemon=True).start()

    except Exception as e:
        logger.error(f"[BIOMETRIC SYNC] Error: {e}")


def iso_utc_micro_z(dt=None) -> str:
    """
    Return UTC timestamp like: 2026-01-09T12:52:00.123456Z
    Always includes microseconds.
    """
    if dt is None:
        dt = datetime.now(timezone.utc)
    else:
        # make it UTC
        if getattr(dt, "tzinfo", None) is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)

    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")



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
        self._enroll_request_deadline = None

        self._last_event_ts = {}
        # status-check cache: {member_id: {'status': str, 'source': str, 'http_status': int|None, 'ts': float}}
        self._status_cache: Dict[str, Dict[str, Any]] = {}
        
        self._preview = None
        self._latest_frame = None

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

    def set_mode(self, mode: str, user_id: Optional[str] = None):
        prev = self.mode
        self.mode = mode
        self.current_user_id = user_id

        # Enrollment request timeout (prevents infinite enroll loop)
        if mode == "enroll" and user_id:
            self._enroll_request_deadline = time.time() + ENROLL_REQUEST_TIMEOUT_SEC
        else:
            self._enroll_request_deadline = None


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
        cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.High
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


    def _ensure_preview_started(self):
        """Start RealSense ID preview if available, so we can grab snapshots."""
        if not CAMERA_AVAILABLE or rsid_py is None:
            return
        if self._preview is not None:
            return

        try:
            cfg = rsid_py.PreviewConfig()
            self._preview = rsid_py.Preview(cfg)

            self._logged_frame_attrs = False  # <-- add this line in __init__ too

            # Called for continuous preview frames
            def _on_preview(image):
                # Log once what this object looks like
                if not getattr(self, "_logged_frame_attrs", False):
                    logger.info(
                        f"[{self.name}] Preview frame type={type(image)} "
                        f"dir={dir(image)}"
                    )
                    # If it has __dict__, log that too
                    d = getattr(image, "__dict__", None)
                    if d:
                        logger.info(f"[{self.name}] Preview frame __dict__={d}")
                    self._logged_frame_attrs = True

                # Just keep the last frame; we'll encode it later
                self._latest_frame = image

            # Called when the device produces snapshot frames (we still just store it)
            def _on_snapshot(image):
                self._latest_frame = image

            self._preview.start(_on_preview, _on_snapshot)
            logger.info(f"[{self.name}] Preview started for snapshots.")
        except Exception as e:
            logger.warning(f"[{self.name}] Failed to start preview: {e}")
            self._preview = None


    def capture_enroll_snapshot_jpeg(self):
        """
        Return a JPEG bytes snapshot from the latest preview/snapshot frame, or None.

        We take the raw buffer from rsid_py.Image.get_buffer(), then:
          - First try cv2.imdecode (if the buffer is already JPEG/MJPEG)
          - If that fails, treat it as raw 8-bit pixels and reshape based on width/height.
        """
        frame = self._latest_frame
        if frame is None:
            logger.info(f"[{self.name}] No preview frame available for snapshot.")
            return None

        try:
            import cv2
            import numpy as np
        except ImportError:
            logger.warning("OpenCV not installed; cannot encode snapshot image.")
            return None

        # 1) Get raw bytes from rsid_py.Image
        try:
            buf = frame.get_buffer()
        except Exception as e:
            logger.error(f"[{self.name}] frame.get_buffer() failed: {e}", exc_info=True)
            return None

        if not isinstance(buf, (bytes, bytearray, memoryview)):
            logger.warning(
                f"[{self.name}] get_buffer() returned unsupported type: {type(buf)}"
            )
            return None

        raw = np.frombuffer(buf, dtype=np.uint8)
        total_bytes = raw.size
        h, w = frame.height, frame.width

        logger.debug(
            f"[{self.name}] Snapshot buffer: len={total_bytes}, "
            f"width={w}, height={h}, stride={getattr(frame, 'stride', None)}, "
            f"size_attr={getattr(frame, 'size', None)}"
        )

        # 2) First try: assume buffer is already an encoded JPEG (MJPEG)
        try:
            img = cv2.imdecode(raw, cv2.IMREAD_COLOR)
            if img is not None:
                ok, out = cv2.imencode(".jpg", img)
                if ok:
                    logger.info(
                        f"[{self.name}] Snapshot captured via imdecode (encoded buffer). "
                        f"jpeg_size={len(out.tobytes())} bytes"
                    )
                    return out.tobytes()
                else:
                    logger.warning(f"[{self.name}] cv2.imencode failed after imdecode.")
            else:
                logger.debug(
                    f"[{self.name}] cv2.imdecode returned None; "
                    f"treating buffer as raw pixels."
                )
        except Exception as e:
            logger.warning(
                f"[{self.name}] cv2.imdecode error, will try raw reshape: {e}"
            )

        # 3) Fallback: treat buffer as raw 8-bit pixels and try common channel counts
        img = None
        for channels in (3, 1, 4):  # RGB/BGR, grayscale, RGBA
            expected = h * w * channels
            if total_bytes == expected:
                try:
                    if channels == 1:
                        img = raw.reshape((h, w))
                    else:
                        img = raw.reshape((h, w, channels))
                    logger.info(
                        f"[{self.name}] Snapshot buffer treated as raw "
                        f"{channels}-channel image."
                    )
                    break
                except Exception as reshape_err:
                    logger.warning(
                        f"[{self.name}] Failed to reshape raw buffer "
                        f"to (h={h}, w={w}, c={channels}): {reshape_err}"
                    )

        if img is None:
            logger.error(
                f"[{self.name}] Could not interpret preview buffer as encoded or raw image; "
                f"giving up on snapshot."
            )
            return None

        try:
            ok, out = cv2.imencode(".jpg", img)
            if not ok:
                logger.warning(f"[{self.name}] cv2.imencode failed for snapshot.")
                return None
            jpeg_bytes = out.tobytes()
            logger.info(
                f"[{self.name}] Snapshot captured from raw buffer. "
                f"jpeg_size={len(jpeg_bytes)} bytes"
            )
            return jpeg_bytes
        except Exception as e:
            logger.error(f"[{self.name}] Failed to encode snapshot: {e}", exc_info=True)
            return None

    def _should_emit_event(self, user_id: str, event_type: str) -> bool:
        now = time.time()
        key = f"{user_id}:{event_type}"
        last = float(self._last_event_ts.get(key, 0.0))
        if (now - last) < ATTENDANCE_DEDUP_SEC:
            return False
        self._last_event_ts[key] = now
        return True

    def _status_cache_get(self, user_id: str) -> Optional[Dict[str, Any]]:
        key = str(user_id)
        ent = self._status_cache.get(key)
        if not ent:
            return None

        ts = float(ent.get("ts", 0.0))
        if (time.time() - ts) <= STATUS_CHECK_CACHE_SEC:
            return ent

        # Expired
        try:
            del self._status_cache[key]
        except Exception:
            pass
        return None

    def _status_cache_set(self, user_id: str, status: str, source: str, http_status: Optional[int] = None) -> None:
        self._status_cache[str(user_id)] = {
            "status": str(status).strip().lower(),
            "source": source,
            "http_status": http_status,
            "ts": time.time(),
        }

    def _override_member_status_local(self, user_id: str, new_status: str, member_obj: Optional["Member"] = None) -> None:
        """
        Write the latest server status into the local DB so it can be used as an offline fallback.
        """
        try:
            m = member_obj or db_service.get_member(str(user_id))
            new_status_norm = str(new_status).strip().lower()

            if m:
                if (m.status or "").strip().lower() != new_status_norm:
                    old_status = m.status
                    m.status = new_status_norm
                    db_service.update_member(m)
                    logger.debug(
                        f"[{self.name}] Local status override for {user_id}: {old_status} -> {new_status_norm}"
                    )
            else:
                # Create stub record (face_info can be synced later)
                stub = Member(
                    id=str(user_id),
                    name=f"Member {user_id}",
                    status=new_status_norm,
                    face_info=None,
                )
                db_service.create_member(stub)
                logger.debug(
                    f"[{self.name}] Created stub member {user_id} with status={new_status_norm}"
                )
        except Exception as e:
            logger.error(
                f"[{self.name}] Failed to override local status for {user_id}: {e}",
                exc_info=True,
            )

    def _resolve_status_server_first(
        self, user_id: str
    ) -> tuple[str, str, Optional[int], Optional["Member"]]:
        """
        Resolve a member's access status with server as the primary source of truth.

        Rules:
          - Server 2xx: use server status, override local DB, no fallback.
          - Server 4xx: deny, no fallback.
          - Server 5xx or network/timeout: fallback to local DB.
        """
        # Fast path: local TTL cache (prevents repeated calls during rapid auth loops)
        cached = self._status_cache_get(user_id)
        http_status: Optional[int] = None
        if cached:
            status = str(cached.get("status", "unknown")).lower()
            source = str(cached.get("source", "cache"))
            http_status = cached.get("http_status")

            # Only fetch member object if needed later (active case)
            member_obj = db_service.get_member(str(user_id)) if status == "active" else None
            logger.debug(
                f"[{self.name}] status-check CACHE hit user_id={user_id} status={status} source={source} http={http_status}"
            )
            return status, source, http_status, member_obj

        # Local DB read (also used for staff flag)
        member_obj = db_service.get_member(str(user_id))
        local_status = (member_obj.status if member_obj else "unknown").strip().lower()
        is_staff = bool(getattr(member_obj, "is_staff", 0)) if member_obj else False

        # If we cannot call server, fallback to DB
        global sync_service, bearer_token
        if not bearer_token or not sync_service:
            src = "db_fallback_no_token" if not bearer_token else "db_fallback_no_sync_service"
            self._status_cache_set(user_id, local_status, src, None)
            return local_status, src, None, member_obj

        member_obj = db_service.get_member(str(user_id))
        # STAFF: server won't respond -> use local DB ONLY (skip WS + HTTP)
        try:
            if member_obj and bool(int(getattr(member_obj, "is_staff", 0))) == True:
                local_status = (getattr(member_obj, "status", "") or "unknown").strip().lower()

                logger.info(
                    f"[{self.name}] staff detected (user_id={user_id}) -> using LOCAL DB only "
                    f"(status={local_status})"
                )

                # Optional: cache it so you don't re-check DB every frame
                self._status_cache_set(user_id, local_status, "local_staff", None)

                return local_status, "local_staff", None, member_obj
        except Exception as e:
            logger.warning(f"[{self.name}] staff local-only check error: {e}")
            # continue with normal flow if something unexpected happens


        # 1) WS status-check first (fast path)
        try:
            global websocket_client
            if websocket_client and getattr(websocket_client, "is_connected", False):
                ws_resp = websocket_client.status_check_ws(
                    member_id=str(user_id),
                    timeout=STATUS_CHECK_WS_TIMEOUT_SEC,
                )

                if ws_resp and ws_resp.get("status") is not None:
                    server_status = str(ws_resp.get("status") or "unknown").strip().lower()
                    reason = ws_resp.get("reason")

                    logger.info(
                        f"[{self.name}] status-check WS reply user_id={user_id} "
                        f"status={server_status} reason={reason}"
                    )

                    # Override local DB for offline fallback consistency
                    self._override_member_status_local(user_id, server_status, member_obj=member_obj)

                    # Refresh member object if needed (especially when server says active)
                    if server_status == "active":
                        try:
                            member_obj = db_service.get_member(str(user_id))
                        except Exception:
                            pass

                    self._status_cache_set(user_id, server_status, "ws", None)
                    return server_status, "ws", None, member_obj
        except Exception as e:
            logger.warning(f"[{self.name}] status-check WS error: {e}")
            # continue to HTTP fallback


        # Fast offline gate: avoid long DNS stalls before we even reach requests timeouts.
        # If server is unreachable, immediately fallback to local DB.
        if not _server_status_check_allowed_fast():
            src = "db_fallback_offline_gate"
            self._status_cache_set(user_id, local_status, src, None)
            logger.warning(
                f"[{self.name}] offline-gate: skipping status-check; using DB status={local_status}"
            )
            return local_status, src, None, member_obj


        # Server status-check
        resp = sync_service.status_check_sync(
            member_id=str(user_id),
            bearer_token=bearer_token,
            is_staff=is_staff,
            timeout=STATUS_CHECK_TIMEOUT_SEC,
        )
        http_status = resp.get("http_status")
        logger.info(
            f"[{self.name}] status-check server reply user_id={user_id} "
            f"success={resp.get('success')} http={http_status} should_fallback={resp.get('should_fallback')} "
            f"server_status={resp.get('status')}"
        )

        if resp.get("success"):
            server_status = str(resp.get("status") or "unknown").strip().lower()

            # Override local DB for offline fallback
            self._override_member_status_local(user_id, server_status, member_obj=member_obj)

            # Refresh member_obj if it did not exist before (stub created)
            if member_obj is None:
                try:
                    member_obj = db_service.get_member(str(user_id))
                except Exception:
                    member_obj = None

            self._status_cache_set(user_id, server_status, "server", http_status)
            return server_status, "server", http_status, member_obj

        # Failure: decide fallback
        if resp.get("should_fallback"):
            self._status_cache_set(user_id, local_status, "db_fallback", http_status)
            logger.warning(
                f"[{self.name}] status-check FALLBACK to DB user_id={user_id} local_status={local_status} http={http_status}"
            )
            return local_status, "db_fallback", http_status, member_obj

        # 4xx: no fallback (deny)
        deny_status = resp.get("status")
        if not deny_status:
            deny_status = f"http_{http_status}" if http_status else "http_error"
        deny_status = str(deny_status).strip().lower()

        self._status_cache_set(user_id, deny_status, "server", http_status)
        logger.warning(
            f"[{self.name}] status-check NO-FALLBACK deny user_id={user_id} http={http_status} status={deny_status}"
        )
        return deny_status, "server", http_status, member_obj


    def _run_loop(self):
        """Main Host Mode Loop."""
        # ---------- Simulation-mode (No Device) ----------
        if not CAMERA_AVAILABLE:

            logger.warning("Camera not available - running in simulation mode")
            if self.name != "gate1":
                logger.info(f"SIMULATION: skipping on {self.name}")
                while self.is_running:
                    time.sleep(1)
                return
            
            # Wait until initialize_system finishes (and full sync attempt finishes if it ran)
            logger.info("SIMULATION: Waiting for initial full sync to finish before running simulation...")
            if not initial_full_sync_done.wait(timeout=180):
                logger.warning("SIMULATION: initial full sync did not finish within 180s; continuing anyway")
            else:
                logger.info("SIMULATION: initial full sync finished. Starting simulation now.")

            while self.is_running:
                try:
                    # Optional: respect maintenance_mode in simulation too
                    if maintenance_mode.is_set():
                        time.sleep(0.5)
                        continue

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

        # Retry counter
        consecutive_errors = 0

        # ---------- Host-mode (Real Device) ----------
        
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

                    #self._ensure_preview_started()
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

        # Stop trying after a short window if no one is in front of the camera.
        if (
            self._enroll_request_deadline
            and time.time() > float(self._enroll_request_deadline)
            and not self._op_inflight
        ):
            logger.info(
                f"[{self.name}] Enrollment request timed out for uid={uid} "
                f"after {ENROLL_REQUEST_TIMEOUT_SEC}s; returning to idle."
            )
            # optional cleanup so flags don't pile up
            try:
                ENROLL_REQUEST_FLAGS.pop(str(uid), None)
            except Exception:
                pass

            self.set_mode("idle")
            emit_stats_update()
            time.sleep(0.1)
            return

        if self._op_inflight or self._in_cooldown():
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
                    # Try to capture a snapshot from preview for this enrollment


                    profile_image_bytes = None
                    try:
                        profile_image_bytes = capture_profile_photo_usb_jpeg()
                        if profile_image_bytes:
                            profile_image_bytes = normalize_profile_photo_jpeg(profile_image_bytes)
                            profile_image_bytes = make_background_white_jpeg(profile_image_bytes)     # background -> white
                    except Exception as snap_err:
                        logger.error(f"[{self.name}] USB profile capture error during enroll for {uid}: {snap_err}")


                    _store_extracted_prints(
                        uid,
                        extracted_prints,
                        profile_image_bytes=profile_image_bytes,  # or enroll_snapshot_jpeg=profile_image_bytes
                    )
                    logger.info(
                        f"[{self.name}] Enrollment successful for {uid} "
                        f"(photo_sent={'yes' if profile_image_bytes else 'no'})"
                    )

                    self._device_ready = True
                    self._consec_start_errors = 0
                    self._cooldown_until = time.time() + 1.0
                    if DEFAULT_MODE == "auth":
                        self.set_mode("auth")
                    else:
                        self.set_mode("idle")
                    emit_stats_update()
                    return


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
                scores = []  # (uid, score, success)

                for uid in candidates:
                    existing = rsid_py.Faceprints()
                    rec_fp = face_db.load_faceprints(uid)
                    if not rec_fp:
                        continue

                    existing.version = rec_fp["version"]
                    existing.features_type = rec_fp["features_type"]
                    existing.flags = rec_fp["flags"]
                    existing.enroll_descriptor = np.asarray(rec_fp["enroll"], dtype=np.int16).tolist()
                    existing.adaptive_descriptor_nomask = np.asarray(rec_fp["adapt_nomask"], dtype=np.int16).tolist()
                    existing.adaptive_descriptor_withmask = np.asarray(rec_fp["adapt_mask"], dtype=np.int16).tolist()

                    res = self._fa.match_faceprints(new_prints, existing, updated)

                    # collect all scores, even failures, because "close but below TH" is still useful for ambiguity
                    scores.append((uid, int(res.score), bool(res.success)))

                    if res.success and res.score > best_score:
                        best_user, best_score = uid, res.score

                # after loop, apply ambiguity checks
                if not scores or not best_user:
                    self.on_fail()
                    return

                scores.sort(key=lambda x: x[1], reverse=True)
                top1_uid, top1_score, top1_success = scores[0]
                top2_score = scores[1][1] if len(scores) > 1 else -10**9
                gap = top1_score - top2_score

                RSID_MIN_SCORE = int(os.getenv("RSID_MIN_SCORE", "850"))
                RSID_SCORE_GAP_MIN = int(os.getenv("RSID_SCORE_GAP_MIN", "120"))

                # Must be a real "success" match AND strong enough
                #if not top1_success or top1_score < RSID_MIN_SCORE:
                    #logger.info(f"[{self.name}] Reject: weak match top1={top1_uid} score={top1_score} (min={RSID_MIN_SCORE})")
                    #self.on_fail()
                    #return

                # Must be clearly separated from runner-up
                if gap < RSID_SCORE_GAP_MIN:
                    logger.warning(
                        f"[{self.name}] Reject: ambiguous match top1={top1_uid} score={top1_score}, "
                        f"top2_score={top2_score}, gap={gap} (<{RSID_SCORE_GAP_MIN})"
                    )
                    self.on_fail()
                    return

                # if we pass gates, continue with your existing status-check + door open logic
                best_user, best_score = top1_uid, top1_score


                """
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
                """



                if best_user:
                    user_id = str(best_user)

                    # Look up the member in local DB -REMOVED
                    """
                    member = db_service.get_member(user_id)
                    member_status = (member.status if member else "unknown").lower()

                    # Only ACTIVE members may open the door
                    if member_status != "active":
                        logger.info(
                            f"[{self.name}] Auth denied for {user_id}: member_status={member_status}"
                        )
                    """
                    # NEW: Resolve status with server as primary source of truth
                    # Server-first status check (fallback to DB only on 5xx/offline)
                    member_status, status_source, status_http, member = self._resolve_status_server_first(user_id)

                    if self.device_type == "checkout" and member_status != "active":
                        logger.warning(
                            f"[{self.name}] Checkout device: allowing EXIT for {user_id} even though "
                            f"member_status={member_status} source={status_source} http={status_http}"
                        )

                    # Only ACTIVE members may open the door
                    if member_status != "active" and self.device_type != "checkout":
                        logger.info(
                            f"[{self.name}] Auth denied for {user_id}: member_status={member_status} "
                            f"source={status_source} http={status_http}"
                        )                    

                        # Optional: still flash RED every time (UI feedback), but debounce server log
                        try:
                            ch = getattr(self, "door_ch", 1)
                            led_sender.trigger_red(ch)   # if you have red trigger
                        except Exception:
                            pass

                        deny_type = f"deny_{member_status}"   # e.g. deny_inactive, deny_suspended

                        # ✅ Debounce denied logs too (same 15s window)
                        if self._should_emit_event(user_id, deny_type):
                            # self._notify_failed_checkin_inactive(user_id, member_status)
                            if member_status.startswith("http_") or member_status in ("staff_not_supported", "network_error", "non_json_response", "cloudflare_challenge"):
                                logger.info(f"[{self.name}] Skipping failed-checkin notify for status={member_status}")
                            else:
                                self._notify_failed_checkin_inactive(
                                    user_id,
                                    member_status,
                                    status_source=status_source,
                                    status_http=status_http,
                                )        
                        else:
                            logger.info(f"[{self.name}] Denied debounced for {user_id} ({member_status})")

                        self.on_fail()
                        return





                    # ✅ define staff flag here (fixes: name 'is_staff' is not defined)
                    is_staff = bool(getattr(member, "is_staff", 0)) if member else False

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
                        # ----- GREEN LED TRIGGER CODE
                        ch = getattr(self, "door_ch", 1)
                        led_sender.trigger_green(ch) # Channel gets dinamically updated                        
                    except Exception as e:
                        logger.error(f"[{self.name}] Door trigger fail: {e}")

                    

                    self.on_success(user_id)

                    # Log both members and staff to the backend. For staff,
                    # sync_service will route to /staff-checkin or /staff-checkout.
                    event_type = "checkout" if self.device_type == "checkout" else "checkin"
                    if self._should_emit_event(user_id, event_type):
                        self._log_attendance(user_id, event_type)
                    else:
                        logger.info(
                            f"[{self.name}] Attendance debounced for {user_id} "
                            f"({event_type}, staff={is_staff})"
                        )


                    """
                    if is_staff:
                        logger.info(f"[{self.name}] Staff auth: skipping attendance log for {user_id}")
                        return


                    # HENOK I MADE A FIX HERE FOR Attendace Check-in/out issue
                    #self._log_attendance(user_id, self.device_type)
                    # ONLY ONCE PER 15s: log attendance + send to server
                    event_type = "checkout" if self.device_type == "checkout" else "checkin"
                    if self._should_emit_event(user_id, event_type):
                        self._log_attendance(user_id, self.device_type)
                    else:
                        logger.info(f"[{self.name}] Attendance debounced for {user_id} ({event_type})")
                    """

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

    def _handle_authentication_simulation_OLD(self):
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

    def _handle_authentication_simulation_Staff(self):
        time.sleep(10) # Slower simulation
        import random
        if random.random() < 0.2:
            members = db_service.list_members()
            enrolled_members = [m for m in members if m.face_info]
            if enrolled_members:
                test_user = enrolled_members[0]
                logger.info(f"SIMULATION: Face match for {test_user.id} (running status-check)")

                member_status, status_source, status_http, _ = self._resolve_status_server_first(str(test_user.id))

                logger.info(
                    f"SIMULATION: status result user_id={test_user.id} "
                    f"status={member_status} source={status_source} http={status_http}"
                )

                if member_status == "active":
                    logger.info(f"SIMULATION: Access granted for {test_user.id}")
                    self.on_success(test_user.id)
                    self._log_attendance(test_user.id)
                else:
                    logger.info(
                        f"SIMULATION: Access denied for {test_user.id} "
                        f"status={member_status} source={status_source} http={status_http}"
                    )
                    if member_status.startswith("http_") or member_status in ("staff_not_supported", "network_error", "non_json_response", "cloudflare_challenge"):
                        logger.info(f"[{self.name}] Skipping failed-checkin notify for status={member_status}")
                    else:
                        self._notify_failed_checkin_inactive(
                            str(test_user.id),
                            member_status,
                            status_source=status_source,
                            status_http=status_http,
                        )

        else:
            logger.debug("SIMULATION: Waiting for face scan...")

    def _handle_authentication_simulation_(self):
        time.sleep(10)  # Slower simulation
        import random

        try:
            if random.random() < 0.2:
                members = db_service.list_members()

                # Build candidates: enrolled face + verified non-staff
                candidates = []
                debug_rows = []
                SIM_SKIP_MEMBER_IDS = {"1","100"}  # skip server-bug members for now

                for m in members:
                    # must have face_info (enrolled)
                    if not getattr(m, "face_info", None):
                        continue

                    mid = str(getattr(m, "id", ""))
                    if mid in SIM_SKIP_MEMBER_IDS:
                        continue                    

                    # Determine staff flag robustly:
                    # 1) direct attribute
                    staff_flag = bool(getattr(m, "is_staff", False))

                    # 2) metadata fallback (common)
                    meta = getattr(m, "metadata", None)
                    if isinstance(meta, dict) and "is_staff" in meta:
                        staff_flag = bool(meta.get("is_staff"))

                    # 3) authoritative lookup (your get_member() seems to have correct is_staff)
                    try:
                        m2 = db_service.get_member(mid)
                        if m2:
                            staff_flag = bool(getattr(m2, "is_staff", staff_flag))
                            meta2 = getattr(m2, "metadata", None)
                            if isinstance(meta2, dict) and "is_staff" in meta2:
                                staff_flag = bool(meta2.get("is_staff"))
                    except Exception:
                        pass

                    debug_rows.append((mid, staff_flag))

                    if not staff_flag:
                        candidates.append(m)

                # Helpful debug: show what we found
                logger.info(
                    "SIMULATION (MEMBERS ONLY): enrolled summary (first 10) = "
                    + ", ".join([f"{mid}:staff={sf}" for (mid, sf) in debug_rows[:10]])
                )

                if not candidates:
                    logger.warning(
                        "SIMULATION (MEMBERS ONLY): No enrolled non-staff members found. "
                        "Your local DB likely contains only staff enrollments right now."
                    )
                    return

                test_user = candidates[0]  # deterministic
                logger.info(f"SIMULATION (MEMBERS ONLY): Face match for {test_user.id} (running status-check)")

                member_status, status_source, status_http, _ = self._resolve_status_server_first(str(test_user.id))

                logger.info(
                    f"SIMULATION (MEMBERS ONLY): status result user_id={test_user.id} "
                    f"status={member_status} source={status_source} http={status_http}"
                )

                if member_status == "active" and staff_flag is False:
                    logger.info(f"SIMULATION (MEMBERS ONLY): Access granted for {test_user.id}")
                    self.on_success(test_user.id)
                    self._log_attendance(test_user.id)
                else:
                    logger.info(
                        f"SIMULATION (MEMBERS ONLY): Access denied for {test_user.id} "
                        f"status={member_status} source={status_source} http={status_http}"
                    )
                    self._notify_failed_checkin_inactive(
                        str(test_user.id),
                        member_status,
                        status_source=status_source,
                        status_http=status_http,
                    )
            else:
                logger.debug("SIMULATION: Waiting for face scan...")
        except Exception as e:
            logger.error(f"Error in simulation mode: {e}", exc_info=True)

    def _handle_authentication_simulation(self):
            """
            Advanced Simulation Mode:
            - Targets a specific User ID.
            - Simulates a full cycle: Check-in -> Wait -> Check-out.
            - Supports Duplicate Scan testing (Rapid fire scans).
            - Uses the exact same logic flow as the real hardware loop (Status check, Debounce, Sync).
            """
            
            # ================= CONFIGURATION =================
            TARGET_USER_ID = "9323"
            
            # How many full Test Cycles to run (Default: 1)
            # 1 Cycle = (Check-in Phase -> Wait -> Check-out Phase)
            TOTAL_TEST_CYCLES = 1 
            
            # Toggle Duplicate/Rapid-Fire Test
            # If True: It will scan multiple times in a row for check-in, then multiple for check-out
            ENABLE_DUPLICATE_TEST = False 
            DUPLICATE_COUNT = 1           # How many rapid scans per phase if enabled
            
            # Timings (Seconds)
            WAIT_TIME_BETWEEN_PHASES = 20  # Time to wait between Check-in and Check-out
            RAPID_FIRE_DELAY = 0.5         # Small delay between duplicate scans
            # =================================================

            # --- Internal State Tracker to prevent infinite loops ---
            if not hasattr(self, "_sim_cycles_done"):
                self._sim_cycles_done = 0

            if self._sim_cycles_done >= TOTAL_TEST_CYCLES:
                time.sleep(5) # Idle to prevent CPU spinning
                logger.info(f"SIMULATION: All {TOTAL_TEST_CYCLES} cycles complete. Idling...")
                return

            logger.info(f"SIMULATION: Starting Cycle {self._sim_cycles_done + 1}/{TOTAL_TEST_CYCLES} for User {TARGET_USER_ID}")

            # Helper to simulate a single hardware scan event
            def _simulate_single_scan(user_id, forced_event_type):
                logger.info(f"SIMULATION: 📸 FACE SCANNED (Simulated) - Type: {forced_event_type.upper()}")

                # 1. Resolve Status (Exact same logic as Host Loop)
                # This checks Server -> Local DB Fallback -> Cache
                member_status, status_source, status_http, member_obj = self._resolve_status_server_first(str(user_id))

                logger.info(
                    f"SIMULATION: Status Result | User={user_id} | Status={member_status} | "
                    f"Source={status_source} | HTTP={status_http}"
                )

                # 2. Authorization Decision
                # Note: We relax the 'active' check slightly for checkout if your business logic allows it,
                # but here we follow standard logic: Must be active.
                if member_status == "active":
                    # --- ACCESS GRANTED ---
                    
                    # A. UI Feedback (Door & Green LED)
                    self.on_success(user_id) 
                    try:
                        led_sender.trigger_green(getattr(self, "door_ch", 1))
                    except Exception:
                        pass
                    
                    logger.info(f"SIMULATION: ✅ Access GRANTED for {user_id}")

                    # B. Attendance Logging with DEBOUNCE
                    # We use the internal _should_emit_event to test if the system correctly ignores duplicates
                    if self._should_emit_event(user_id, forced_event_type):
                        logger.info(f"SIMULATION: 📝 Logging Attendance ({forced_event_type})...")
                        self._log_attendance(user_id, forced_event_type)
                    else:
                        logger.warning(f"SIMULATION: ⏳ Attendance DEBOUNCED (Duplicate ignored correctly)")

                else:
                    # --- ACCESS DENIED ---
                    
                    # A. UI Feedback (Red LED)
                    try:
                        led_sender.trigger_red(getattr(self, "door_ch", 1))
                    except Exception:
                        pass

                    logger.info(f"SIMULATION: ⛔ Access DENIED for {user_id} ({member_status})")

                    # B. Failed Check-in Notification with DEBOUNCE
                    deny_type = f"deny_{member_status}"
                    if self._should_emit_event(user_id, deny_type):
                        # Filter specific http errors like the real loop
                        if member_status.startswith("http_") or member_status in ("network_error", "cloudflare_challenge"):
                            logger.info("SIMULATION: Skipping notify for network error")
                        else:
                            logger.info("SIMULATION: 📨 Sending Failed Check-in Notification...")
                            self._notify_failed_checkin_inactive(
                                user_id, 
                                member_status, 
                                status_source=status_source, 
                                status_http=status_http
                            )
                    else:
                        logger.warning(f"SIMULATION: ⏳ Denial Notification DEBOUNCED")


            # ================= EXECUTION FLOW =================

            # Determine repetitions
            scans_per_phase = DUPLICATE_COUNT if ENABLE_DUPLICATE_TEST else 1

            # --- PHASE 1: CHECK-IN ---
            logger.info(f"SIMULATION: --- STARTING CHECK-IN PHASE ({scans_per_phase} scans) ---")
            for i in range(scans_per_phase):
                _simulate_single_scan(TARGET_USER_ID, "checkin")
                if scans_per_phase > 1:
                    time.sleep(RAPID_FIRE_DELAY)

            # --- PHASE 2: WAIT ---
            logger.info(f"SIMULATION: --- WAITING {WAIT_TIME_BETWEEN_PHASES}s ---")
            time.sleep(WAIT_TIME_BETWEEN_PHASES)

            # --- PHASE 3: CHECK-OUT ---
            # Note: Even if this device is configured as "checkin", we force "checkout" here 
            # to verify the server handles the event type correctly.
            logger.info(f"SIMULATION: --- STARTING CHECK-OUT PHASE ({scans_per_phase} scans) ---")
            for i in range(scans_per_phase):
                _simulate_single_scan(TARGET_USER_ID, "checkout")
                if scans_per_phase > 1:
                    time.sleep(RAPID_FIRE_DELAY)

            # Finish Cycle
            self._sim_cycles_done += 1
            logger.info(f"SIMULATION: Cycle {self._sim_cycles_done} Complete.\n")

    # ---------- Async Logging ----------

    def _log_attendance(self, member_id: str, event_type: str = "checkin") -> None:
        try:
            # Shared services from module scope
            global db_service, sync_service, bearer_token

            member = db_service.get_member(member_id)
            if not member:
                logger.warning(f"[{self.name}] Cannot log attendance; member {member_id} not in DB.")
                return

            # Decide if this is staff or member based on local DB
            is_staff = getattr(member, "is_staff", 0)  # may be int or bool
            is_staff = bool(is_staff)

            # Safely resolve config if it exists
            try:
                _config = config  # type: ignore[name-defined]
            except NameError:
                _config = {}

            # IMPORTANT: branch_id is set globally during initialize_system() from websocket_client.branch_id
            global branch_id  # use the module-level branch_id as fallback

            # Resolve device_id (your real device serial is SERIAL_NUMBER from config)
            device_id = getattr(self, "device_serial", None) or SERIAL_NUMBER or "UNKNOWN_DEVICE"

            # Resolve branch_id (prefer instance attribute if you have one, else global branch_id)
            resolved_branch_id = getattr(self, "branch_id", None) or branch_id

            # Optional: log what we resolved (helps confirm fix immediately)
            logger.info(
                f"[{self.name}] Attendance context resolved: device_id={device_id}, branch_id={resolved_branch_id}"
            )

            # use resolved_branch_id later when calling sync
            branch_id = resolved_branch_id


            status = "success"
            # ts = datetime.utcnow().isoformat()
            # ts = datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
            # Fix for time stamp issues.
            ts = iso_utc_micro_z()

            # 1) Record locally (for offline/backfill)
            record = AttendanceRecord(
                member_id=member_id,
                event_type=event_type,
                timestamp=ts,
                status=status,
                device_id=device_id,
                is_staff=1 if is_staff else 0,
            )
            rec_id = db_service.record_attendance(record)
            logger.info(
                f"[{self.name}] Local attendance logged (id={rec_id}) "
                f"for member={member_id} event={event_type} is_staff={is_staff}"
            )

            # 2) Immediately push to server (if we have token)

            # Prefer the global bearer_token that the WebSocket/auth flow sets
            token = bearer_token

            # Fallback: try from config if available
            if (not token) and isinstance(_config, dict):
                token = _config.get("api_auth_token")

            if not token:
                logger.warning(f"[{self.name}] No bearer token; attendance will be synced later.")
                return

            logger.info(
                f"[{self.name}] Sending immediate attendance to server "
                f"(member={member_id}, event={event_type}, staff={is_staff}, "
                f"device={device_id}, branch={branch_id})"
            )


            ok = False
            http_status = None
            queued = False

            try:
                resp = sync_service.send_attendance_event_sync(
                    member_id=member_id,
                    event_type=event_type,
                    bearer_token=token,
                    branch_id=branch_id,
                    device_id=device_id,
                    status=status,
                    is_staff=is_staff,
                )

                if isinstance(resp, dict):
                    ok = bool(resp.get("success"))
                    http_status = resp.get("status_code")
                    queued = bool(resp.get("queued"))

            except Exception as e:
                logger.error(
                    f"[{self.name}] Error sending attendance to server: {e}",
                    exc_info=True,
                )

            if ok and http_status in (200, 202):
                # ✅ Server team said 202 can be considered synced
                try:
                    db_service.mark_attendance_synced([rec_id])
                    logger.info(
                        f"[{self.name}] Attendance marked synced locally (id={rec_id}) "
                        f"http={http_status} queued={queued} staff={is_staff}"
                    )
                except Exception as e:
                    logger.warning(
                        f"[{self.name}] Could not mark attendance synced locally (id={rec_id}): {e}",
                        exc_info=True,
                    )

                logger.info(
                    f"[{self.name}] Attendance event accepted by server "
                    f"for member={member_id} (staff={is_staff}) http={http_status} queued={queued}."
                )
            else:
                logger.warning(
                    f"[{self.name}] Attendance event NOT accepted by server; "
                    f"will rely on backfill sync (staff={is_staff}) http={http_status}."
                )

        except Exception as e:
            logger.error(f"[{self.name}] _log_attendance error: {e}", exc_info=True)

    # def _notify_failed_checkin_inactive(self, member_id: str, member_status: str) -> None:
    
    def _notify_failed_checkin_inactive(
        self,
        member_id: str,
        member_status: str,
        status_source: Optional[str] = None,
        status_http: Optional[int] = None,
    ) -> None:
        """
        Called when a member is recognized biometrically but is not active.
        Sends a failed-checkin event to the server.
        """
        try:
            # Decide type based on camera role
            event_type = "checkout" if self.device_type == "checkout" else "checkin"

            # We reuse the same token + sync_service we use for normal attendance
            global sync_service, bearer_token, branch_id, SERIAL_NUMBER

            #bearer_token = current_bearer_token            
            if not bearer_token or not sync_service:
                logger.warning(
                    f"[{self.name}] No bearer token or sync_service; "
                    f"cannot notify backend about failed check-in for {member_id}."
                )
                return

            # Resolve device/branch the same way as _log_attendance()
            global branch_id, SERIAL_NUMBER

            device_serial = getattr(self, "device_serial", None) or SERIAL_NUMBER or "UNKNOWN_DEVICE"
            resolved_branch_id = getattr(self, "branch_id", None) or branch_id

            logger.info(
                f"[{self.name}] Failed-checkin context resolved: device_serial={device_serial}, branch_id={resolved_branch_id}"
            )


            # Build some useful metadata for the backend
            metadata = {
                "reason": "inactive_member",
                "member_status": member_status,
                "device_serial": device_serial,
                "camera_name": self.name,
                "device_type": self.device_type,
                "branch_id": resolved_branch_id,
            }

            if status_source is not None:
                metadata["status_source"] = status_source
            if status_http is not None:
                metadata["status_http"] = status_http

            logger.info(
                f"[{self.name}] Notifying backend of FAILED {event_type} "
                f"for inactive member {member_id} (status={member_status})"
            )

            resp = sync_service.send_failed_checkin_sync(
                member_id=str(member_id),
                event_type=event_type,
                bearer_token=bearer_token,
                metadata=metadata,
            )

            if resp.get("success"):
                logger.info(
                    f"[{self.name}] Backend logged failed check-in for member {member_id}."
                )
            else:
                logger.warning(
                    f"[{self.name}] Backend failed-checkin call not accepted for "
                    f"member {member_id}: {resp}"
                )

        except Exception as e:
            logger.error(
                f"[{self.name}] Error while sending failed check-in for {member_id}: {e}",
                exc_info=True,
            )

class InsightFaceHostModeLoop(HostModeLoop):
    """
    Drop-in replacement for the old F455 HostModeLoop.

    It keeps the same mode/status/attendance/door behavior, but replaces:

        F455 / rsid_py.extract_faceprints_for_enroll()
        F455 / rsid_py.extract_faceprints_for_auth()
        F455 / rsid_py.match_faceprints()

    with:

        OpenCV camera -> InsightFace embedding -> FaceDB cosine search
    """

    def __init__(
        self,
        rsid_serial_path: str,
        on_success: Callable[[str], None],
        db: FaceDB,
        name: str = "camera",
        device_type: Optional[str] = None,
    ):
        super().__init__(
            rsid_serial_path=rsid_serial_path,
            on_success=on_success,
            db=db,
            name=name,
            device_type=device_type,
        )

        # In the old code this was a serial path like /dev/rsid-gate3.
        # Now it is an OpenCV camera source, for example:
        #   0
        #   1
        #   "/dev/video0"
        self.camera_source = rsid_serial_path

        self._engine = None
        self._device_ready = False

        self._min_auth_period = float(
            os.getenv("INSIGHTFACE_AUTH_PERIOD_SEC", "0.5")
        )

        # Similarity threshold.
        # HNSW cosine distance = 1 - cosine_similarity.
        # Start with 0.38, then tune.
        self._match_threshold = float(
            os.getenv("INSIGHTFACE_MIN_SIM", "0.38")
        )

        # Difference between best match and second-best match.
        # Helps reject ambiguous matches.
        self._gap_min = float(
            os.getenv("INSIGHTFACE_GAP_MIN", "0.05")
        )

    def ok(self) -> bool:
        return CAMERA_AVAILABLE and self._engine is not None and self._device_ready

    def _ensure_engine(self) -> bool:
        """
        Create and open the OpenCV/InsightFace camera engine.
        """
        if self._engine is None:
            self._engine = InsightFaceCameraEngine(
                camera_source=self.camera_source,
                name=self.name,
            )

        if not self._engine.open():
            self._device_ready = False
            return False

        self._device_ready = True
        return True

    def _run_loop(self):
        """
        Main loop.

        This replaces the F455 session loop.
        """
        if not CAMERA_AVAILABLE:
            logger.warning("InsightFace not available - running in simulation mode")
            return super()._run_loop()

        logger.info(
            f"[{self.name}] InsightFace loop starting on camera source={self.camera_source!r}"
        )

        while self.is_running:
            try:
                if maintenance_mode.is_set():
                    time.sleep(0.3)
                    continue

                if not self._ensure_engine():
                    logger.warning(
                        f"[{self.name}] InsightFace camera not ready. Retrying..."
                    )
                    time.sleep(2.0)
                    continue

                if self.mode == "enroll" and self.current_user_id:
                    self._handle_enrollment_host()

                elif self.mode == "auth":
                    self._handle_authentication_host()
                    time.sleep(self._min_auth_period)

                else:
                    time.sleep(0.2)

            except Exception as e:
                logger.error(
                    f"[{self.name}] InsightFace loop error: {e}",
                    exc_info=True,
                )

                self._device_ready = False

                try:
                    if self._engine:
                        self._engine.close()
                except Exception:
                    pass

                time.sleep(1.0)

    def _handle_enrollment_host(self):
        """
        Live enrollment using InsightFace.

        Flow:
            camera frame
            detect face
            capture several samples
            average embeddings
            duplicate check
            save local FaceDB
            sync biometric data to server
        """
        uid = self.current_user_id

        if not uid or self._op_inflight or self._in_cooldown():
            time.sleep(0.05)
            return

        # Stop trying after enrollment timeout.
        if (
            self._enroll_request_deadline
            and time.time() > float(self._enroll_request_deadline)
            and not self._op_inflight
        ):
            logger.info(
                f"[{self.name}] InsightFace enrollment timed out for uid={uid}; "
                f"returning to idle."
            )

            try:
                ENROLL_REQUEST_FLAGS.pop(str(uid), None)
            except Exception:
                pass

            self.set_mode("idle")
            emit_stats_update()
            time.sleep(0.1)
            return

        self._op_inflight = True

        try:
            if not self._ensure_engine():
                logger.error(
                    f"[{self.name}] Camera not ready for InsightFace enrollment."
                )
                self.on_fail()
                return

            timeout_left = 20.0
            if self._enroll_request_deadline:
                timeout_left = max(
                    1.0,
                    float(self._enroll_request_deadline) - time.time(),
                )

            prints, profile_image_bytes = self._engine.capture_enrollment(
                samples_required=int(os.getenv("INSIGHTFACE_ENROLL_SAMPLES", "5")),
                timeout_sec=min(
                    float(os.getenv("INSIGHTFACE_ENROLL_TIMEOUT_SEC", "20")),
                    timeout_left,
                ),
            )

            if prints is None:
                logger.warning(
                    f"[{self.name}] No usable face captured for enrollment uid={uid}"
                )
                self.on_fail()
                return

            # ------------------------------------------------------------
            # Duplicate enrollment check
            # ------------------------------------------------------------
            try:
                matches = self.db.search(prints.features, k=3)

                if not matches:
                    logger.info(
                        f"[{self.name}] Duplicate check for uid={uid}: "
                        f"FaceDB empty or no matches."
                    )
                else:
                    debug_lines = []

                    for mid, dist in matches:
                        sim = 1.0 - float(dist or 0.0)
                        debug_lines.append(
                            f"user={mid}, dist={dist:.4f}, sim={sim:.4f}"
                        )

                    logger.info(
                        f"[{self.name}] InsightFace duplicate check for uid={uid}: "
                        + " | ".join(debug_lines)
                    )

                    best_id, best_dist = matches[0]
                    best_sim = 1.0 - float(best_dist or 0.0)

                    duplicate_threshold = float(
                        os.getenv(
                            "DUPLICATE_ENROLL_MIN_SCORE",
                            str(DUPLICATE_ENROLL_MIN_SCORE),
                        )
                    )

                    if (
                        best_id is not None
                        and str(best_id) != str(uid)
                        and best_sim >= duplicate_threshold
                    ):
                        logger.info(
                            f"[{self.name}] Duplicate enrollment BLOCKED: "
                            f"new uid={uid} ~ existing uid={best_id} "
                            f"sim={best_sim:.3f}, threshold={duplicate_threshold:.3f}"
                        )

                        self.on_fail()
                        self._cooldown_until = time.time() + 1.0
                        return

            except Exception as e:
                logger.error(
                    f"[{self.name}] Error during duplicate-enroll check: {e}",
                    exc_info=True,
                )

            # ------------------------------------------------------------
            # Optional profile photo processing
            # ------------------------------------------------------------
            try:
                if profile_image_bytes:
                    profile_image_bytes = normalize_profile_photo_jpeg(
                        profile_image_bytes
                    )
                    profile_image_bytes = make_background_white_jpeg(
                        profile_image_bytes
                    )
            except Exception as snap_err:
                logger.error(
                    f"[{self.name}] Profile photo processing error during enroll "
                    f"for {uid}: {snap_err}",
                    exc_info=True,
                )

            # ------------------------------------------------------------
            # Store local + sync to server
            # ------------------------------------------------------------
            _store_extracted_prints(
                str(uid),
                prints,
                profile_image_bytes=profile_image_bytes,
            )

            logger.info(
                f"[{self.name}] InsightFace enrollment successful for {uid} "
                f"(photo_sent={'yes' if profile_image_bytes else 'no'})"
            )

            self._device_ready = True
            self._consec_start_errors = 0
            self._cooldown_until = time.time() + 1.0

            if DEFAULT_MODE == "auth":
                self.set_mode("auth")
            else:
                self.set_mode("idle")

            emit_stats_update()

        except Exception as e:
            logger.error(
                f"[{self.name}] InsightFace enrollment error: {e}",
                exc_info=True,
            )
            self.on_fail()

        finally:
            self._op_inflight = False

    def _handle_authentication_host(self):
        """
        Live authentication using InsightFace.

        Flow:
            camera frame
            detect face
            extract embedding
            FaceDB search
            threshold + ambiguity check
            status check
            open door
            log attendance
        """

        # On enrollment-only devices, skip auth scanning.
        if DEFAULT_MODE == "enroll":
            time.sleep(0.2)
            return

        if self._op_inflight or self._in_cooldown():
            time.sleep(0.05)
            return

        now = time.time()
        wait_for = self._last_auth_start + self._min_auth_period - now

        if wait_for > 0:
            time.sleep(wait_for)

        self._last_auth_start = time.time()
        self._op_inflight = True

        try:
            if not self._ensure_engine():
                logger.warning(f"[{self.name}] Camera not ready for authentication.")
                return

            embedding, frame = self._engine.capture_auth_embedding()

            if embedding is None:
                self.on_fail()
                return

            matches = self.db.search(embedding, k=3)

            if not matches:
                logger.info(f"[{self.name}] InsightFace auth: no match candidates.")
                self.on_fail()
                return

            # HNSW cosine distance = 1 - cosine_similarity
            scored = []

            for uid, dist in matches:
                dist = float(dist or 0.0)
                sim = 1.0 - dist
                scored.append((uid, sim, dist))

            scored.sort(key=lambda x: x[1], reverse=True)

            top_uid, top_sim, top_dist = scored[0]
            second_sim = scored[1][1] if len(scored) > 1 else -1.0
            gap = top_sim - second_sim

            logger.info(
                f"[{self.name}] InsightFace match result: "
                f"top_uid={top_uid}, sim={top_sim:.3f}, "
                f"second_sim={second_sim:.3f}, gap={gap:.3f}"
            )

            # ------------------------------------------------------------
            # Threshold check
            # ------------------------------------------------------------
            if top_sim < self._match_threshold:
                logger.info(
                    f"[{self.name}] InsightFace reject: weak match uid={top_uid} "
                    f"sim={top_sim:.3f}, threshold={self._match_threshold:.3f}"
                )
                self.on_fail()
                return

            # ------------------------------------------------------------
            # Ambiguity check
            # ------------------------------------------------------------
            if len(scored) > 1 and gap < self._gap_min:
                logger.warning(
                    f"[{self.name}] InsightFace reject: ambiguous match. "
                    f"top1={top_uid}, sim={top_sim:.3f}, "
                    f"top2_sim={second_sim:.3f}, gap={gap:.3f}, "
                    f"min_gap={self._gap_min:.3f}"
                )
                self.on_fail()
                return

            user_id = str(top_uid)

            # ------------------------------------------------------------
            # Server-first status check
            # ------------------------------------------------------------
            member_status, status_source, status_http, member = (
                self._resolve_status_server_first(user_id)
            )

            if self.device_type == "checkout" and member_status != "active":
                logger.warning(
                    f"[{self.name}] Checkout device: allowing EXIT for {user_id} "
                    f"even though member_status={member_status}, "
                    f"source={status_source}, http={status_http}"
                )

            # Only ACTIVE members may open check-in door.
            # Checkout door can allow exit.
            if member_status != "active" and self.device_type != "checkout":
                logger.info(
                    f"[{self.name}] Auth denied for {user_id}: "
                    f"member_status={member_status}, "
                    f"source={status_source}, http={status_http}"
                )

                try:
                    ch = getattr(self, "door_ch", 1)
                    led_sender.trigger_red(ch)
                except Exception:
                    pass

                deny_type = f"deny_{member_status}"

                if self._should_emit_event(user_id, deny_type):
                    if member_status.startswith("http_") or member_status in (
                        "staff_not_supported",
                        "network_error",
                        "non_json_response",
                        "cloudflare_challenge",
                    ):
                        logger.info(
                            f"[{self.name}] Skipping failed-checkin notify "
                            f"for status={member_status}"
                        )
                    else:
                        self._notify_failed_checkin_inactive(
                            user_id,
                            member_status,
                            status_source=status_source,
                            status_http=status_http,
                        )
                else:
                    logger.info(
                        f"[{self.name}] Denied debounced for {user_id} "
                        f"({member_status})"
                    )

                self.on_fail()
                return

            # ------------------------------------------------------------
            # Access granted
            # ------------------------------------------------------------
            is_staff = bool(getattr(member, "is_staff", 0)) if member else False

            logger.info(
                f"[{self.name}] InsightFace auth success: "
                f"{user_id} similarity={top_sim:.3f}"
            )

            try:
                payload = {
                    "open": 1,
                    "gate": self.name,
                    "door_ch": getattr(self, "door_ch", 1),
                    "uid": user_id,
                }

                door_sender.enqueue_open(payload)

                ch = getattr(self, "door_ch", 1)
                led_sender.trigger_green(ch)

            except Exception as e:
                logger.error(f"[{self.name}] Door trigger fail: {e}", exc_info=True)

            self.on_success(user_id)

            # ------------------------------------------------------------
            # Attendance logging
            # ------------------------------------------------------------
            event_type = "checkout" if self.device_type == "checkout" else "checkin"

            if self._should_emit_event(user_id, event_type):
                self._log_attendance(user_id, event_type)
            else:
                logger.info(
                    f"[{self.name}] Attendance debounced for {user_id} "
                    f"({event_type}, staff={is_staff})"
                )

        except Exception as e:
            logger.error(
                f"[{self.name}] InsightFace authentication error: {e}",
                exc_info=True,
            )
            self.on_fail()

        finally:
            self._op_inflight = False

# --- Start Loops (Refactored) ---
def start_host_loops():
    global primary_loop

    # Optional: clear old loops if this is ever called twice
    # gate_loops.clear()

    for cam_cfg in RSID_CAMERAS:
        # SAFETY CHECK: Skip if config is not a dict
        if not isinstance(cam_cfg, dict):
            logger.warning(f"[init] Skipping invalid camera config entry: {cam_cfg}")
            continue

        name    = cam_cfg.get("name", "unnamed")
        port    = cam_cfg.get("port")
        door_ch = int(cam_cfg.get("door_ch", 1))
        logger.info(f"[init] Camera config loaded: name={name}, port={port!r}, type={type(port).__name__}")

        # Normalize device_type from config
        cam_device_type = (cam_cfg.get("device_type") or "").strip().lower()
        if cam_device_type not in ("checkin", "checkout"):
            # Fallback to a global default if present, else "checkin"
            try:
                from config import DEVICE_TYPE  # if you still have this in config.py
                cam_device_type = (DEVICE_TYPE or "checkin").strip().lower()
            except Exception:
                cam_device_type = "checkin"

        if port is None or port == "":
            logger.warning(f"[init] Camera config for {name} is missing 'port'; skipping")
            continue

        def make_on_success(camera_name: str, ch: int):
            def _on_success(user_id: str) -> None:
                # Trigger global door for UI visual feedback
                # Actual hardware trigger happens inside HostModeLoop
                door.trigger_open()
            return _on_success

        logger.info(
            f"[init] Starting InsightFace Loop '{name}' on camera source {port} "
            f"(Role: {cam_device_type}, Ch: {door_ch})"
        )

        instance = InsightFaceHostModeLoop(
            rsid_serial_path=port,
            on_success=make_on_success(name, door_ch),
            db=face_db,
            name=name,
            device_type=cam_device_type,  # 👈 this drives checkin vs checkout
        )
        instance.door_ch = door_ch

        # Initial mode depends on global DEFAULT_MODE (enrollment vs auth scanning)
        try:
            if DEFAULT_MODE == "auth":
                instance.set_mode("auth")
            else:
                # Enrollment-only mode by default; switching to auth is done by API/UI
                instance.set_mode("idle")
        except NameError:
            # Fallback if DEFAULT_MODE is not defined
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


# --- Initialization & Helper Functions ---

def perform_sync(is_full_sync: bool = True) -> bool:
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

        # 1) Call the appropriate sync endpoint
        if is_full_sync:
            data = sync_service.full_sync_sync(bearer_token)
        else:
            data = sync_service.incremental_sync_sync(bearer_token)

        if not data or not data.get("success", False):
            msg = None
            if isinstance(data, dict):
                msg = data.get("message") or data.get("error")
            logger.error(f"Sync request failed: {msg or 'No response or success flag false'}")
            return False

        # 2) Decide which member list to use
        if is_full_sync:
            # Use the paginated helper which understands the new /full-sync
            # format and returns a flat list of members.
            members = sync_service.full_sync_all_members_sync(bearer_token)
        else:
            # incremental-sync: backend now uses "data" (but keep "members"
            # as a fallback for backward compatibility)
            members = data.get("members") or data.get("data") or []

        if not members:
            logger.info("[SYNC] No members returned from server.")
            return True

        # Debug summary
        active_members = [
            m for m in members
            if str(m.get("status", "")).lower() == "active"
        ]
        logger.info(
            f"[SYNC DEBUG] Total {len(members)} members in this batch, "
            f"{len(active_members)} active"
        )
        # Log samples of active members
        for i, sample in enumerate(active_members[:100]):
            try:
                sample_preview = dict(sample)  # shallow copy
                bio = sample_preview.get("biometric_data", None)

                has_bio = bio is not None and bio != "" and bio != [] and bio != {}
                if has_bio:
                    bio_type = type(bio).__name__
                    try:
                        bio_len = len(bio) if hasattr(bio, "__len__") else None
                    except Exception:
                        bio_len = None
                    bio_summary = f"[-- PRESENT : type={bio_type} len={bio_len} --]"
                else:
                    bio_summary = "[== missing / enrolled ==]"

                if "biometric_data" in sample_preview:
                    sample_preview["biometric_data"] = f"<{bio_summary}>"

                logger.info(
                    f"[SYNC DEBUG] Active member #{i+1}: "
                    f"{json.dumps(sample_preview, default=str, ensure_ascii=False)[:500]}"
                )

            except Exception as e:
                logger.warning(f"[SYNC DEBUG] Could not log member sample #{i+1}: {e}")

        # 3) Prepare rows for bulk DB upsert
        rows_for_db = []
        biometric_updates = 0
        total = len(members)

        for idx, member_data in enumerate(members, start=1):
            try:
                member_id = str(member_data.get("id"))
                member_name = member_data.get("name", f"Member {member_id}")
                member_status = member_data.get("status", "active")

                
                # --- Extract & PARSE Biometric Data ---
                raw_face_payload = (
                    member_data.get("face_id")
                    or member_data.get("biometric_data")
                )

                parsed_face = None
                face_bytes = None

                if raw_face_payload:
                    parsed_face = parse_remote_face_id(raw_face_payload)
                    if parsed_face:
                        biometric_updates += 1
                        vec_bytes = parsed_face.get("vector_bytes") or b""
                        logger.debug(
                            f"[SYNC] Parsed face for member {member_id}: "
                            f"len(vector_bytes)={len(vec_bytes)}"
                        )

                        # Prefer to store the original "face_info" blob
                        # exactly as we send from enrollment (so version/type
                        # info stays intact).
                        try:
                            if isinstance(raw_face_payload, str):
                                face_id_obj = json.loads(raw_face_payload)
                            else:
                                face_id_obj = raw_face_payload

                            face_info_b64 = face_id_obj.get("face_info")
                            if face_info_b64:
                                # Store same format _store_extracted_prints uses:
                                # base64(JSON) as UTF-8 bytes
                                face_bytes = face_info_b64.encode("utf-8")
                            else:
                                # Fallback: store the raw vector bytes
                                face_bytes = vec_bytes
                        except Exception as ex:
                            logger.error(
                                f"[SYNC] Failed to extract face_info blob for "
                                f"member {member_id}: {ex}"
                            )
                            face_bytes = parsed_face.get("vector_bytes")


                # --- Normalize is_staff from API (bool / 0/1 / None / weird) ---
                
                is_staff = member_data.get("is_staff")
                if is_staff is None:
                    # Fallback for camelCase or other odd fields, if ever used
                    is_staff = member_data.get("isStaff", 0)

                # Convert to integer 0/1
                is_staff = 1 if is_staff else 0

                # NOTE: This assumes your SQLite members table now has:
                #   (id TEXT PRIMARY KEY, name TEXT, status TEXT,
                #    is_staff INTEGER, face_info BLOB)
                rows_for_db.append(
                    (member_id, member_name, member_status, is_staff, face_bytes)
                )
                

                # Progress log while preparing
                if idx % 1000 == 0:
                    logger.info(
                        f"[SYNC] Prepared {idx}/{total} members for DB upsert "
                        f"({biometric_updates} with biometric data so far)..."
                    )

            except Exception as ex:
                logger.error(
                    f"Error preparing member {member_data.get('id')}: {ex}"
                )

        logger.info(
            f"[SYNC] Finished preparing {len(rows_for_db)} members "
            f"({biometric_updates} with biometric data)."
        )

        # 4) Bulk write to SQLite
        logger.info(
            f"[SYNC] Starting bulk upsert of {len(rows_for_db)} members into local DB..."
        )
        written, written_with_face = db_service.bulk_upsert_members(rows_for_db)

        logger.info(
            f"[SYNC] DB stage complete: {written} members upserted "
            f"({written_with_face} with face_info)."
        )

        # 5) Rebuild Vector Index (only for full sync when we actually got biometric data)
        if is_full_sync and biometric_updates > 0:
            logger.info("[SYNC] Immediately rebuilding index using in-memory data...")
            
            # OPTIMIZATION: Pass 'rows_for_db' directly!
            # This contains exactly the bytes we need. 
            # We save the overhead of reading 5000+ rows from the SD card.
            rebuild_facedb_index(preloaded_data=rows_for_db)
            
        else:
            logger.info("No new biometric data; skipping FaceDB index rebuild.")
        """
        # OLD SLOW METHOD:
        if is_full_sync and biometric_updates > 0:
            rebuild_facedb_index_SLOW_OLD()
        else:
            logger.info("No new biometric data; skipping FaceDB index rebuild.")
        """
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
    try:
        # Try strict match first
        if hasattr(db_service, "mark_attendance_processed_by_member"):
            if timestamp:
                ok = db_service.mark_attendance_processed_by_member(member_id, event_type, timestamp)
                if ok:
                    return True

            # Try without timestamp (less strict)
            ok = db_service.mark_attendance_processed_by_member(member_id, event_type, None)
            if ok:
                return True

        # Last fallback
        if hasattr(db_service, "mark_last_attendance_synced"):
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

    def on_biometric_request(data: dict):
        """
        Handle 'Biometric request' events coming from the server via Pusher.

        Expected data example:
        {
            "member_id": 40,
            "member_status": "active",
            "is_staff": true,
            "type": "Biometric request",
            "timestamp": "2025-12-09T20:38:13+02:00"
        }
        """
        try:
            logger.info(f"[WS] Biometric request: {data}")

            member_id = data.get("member_id")
            if member_id is None:
                logger.warning("[WS] Biometric request missing member_id: %s", data)
                return

            member_id = str(member_id)

            # Remember staff flag (for when we send /update later)
            is_staff = bool(data.get("is_staff"))
            ENROLL_REQUEST_FLAGS[member_id] = {
                "is_staff": is_staff,
                "member_status": data.get("member_status"),
                "timestamp": data.get("timestamp"),
            }

            # Kick the local enrollment pipeline
            # This will ensure a local Member record exists and set the camera mode to 'enroll'
            handle_enrollment_message(member_id)

        except Exception as e:
            logger.exception(f"[WS] Failed to handle Biometric request: {e}")

    # Register our new handler with the websocket client
    websocket_client.register_event_handler("Biometric request", on_biometric_request)


    def on_checkin_queued(data: dict):
        logger.info(f"[WS] checkin.queued: {data}")

    def on_checkout_queued(data: dict):
        logger.info(f"[WS] checkout.queued: {data}")


    def on_checkin_processed(data: dict):
        try:
            key = _mk_key("biometric.checkin.processed", data)
            if key in processed_event_ids:
                return
            processed_event_ids.add(key)

            mid = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            checkin_id = data.get("checkin_id") or data.get("id")

            # Since we now mark synced locally when HTTP=202 (queued),
            # WS processed is mostly informational.
            # But we still try to mark legacy rows (from before the change).
            marked = False
            if mid:
                marked = _mark_processed(mid, "checkin", ts) or _mark_processed(mid, "checkin", None)

            if marked:
                logger.info(f"[WS] ✅ checkin.processed marked local row synced for member={mid} (checkin_id={checkin_id})")
            else:
                logger.debug(f"[WS] checkin.processed received for member={mid} (already synced locally) (checkin_id={checkin_id})")

        except Exception as e:
            logger.error(f"[WS] checkin proc error: {e}", exc_info=True)

    # ===
    def on_checkout_processed(data: dict):
        try:
            key = _mk_key("biometric.checkout.processed", data)
            if key in processed_event_ids:
                return
            processed_event_ids.add(key)

            mid = str(data.get("member_id") or data.get("memberId"))
            ts = data.get("timestamp") or data.get("time")
            checkout_id = data.get("checkout_id") or data.get("id")

            marked = False
            if mid:
                marked = _mark_processed(mid, "checkout", ts) or _mark_processed(mid, "checkout", None)

            if marked:
                logger.info(f"[WS] ✅ checkout.processed marked local row synced for member={mid} (checkout_id={checkout_id})")
            else:
                logger.debug(f"[WS] checkout.processed received for member={mid} (already synced locally) (checkout_id={checkout_id})")

        except Exception as e:
            logger.error(f"[WS] checkout proc error: {e}", exc_info=True)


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
                ws_post_connect_init_done.set()
                logger.info("✅ System initialization complete")
            else:
                logger.warning("⚠️ WebSocket connected but no bearer token obtained")
        else:
            logger.warning("⚠️ WebSocket connection timed out (System will run in offline mode)")

    except Exception as e:
        logger.error(f"❌ System initialization failed: {e}")
        import traceback
        logger.error(traceback.format_exc())

    finally:
        # Important: this fires AFTER perform_sync() finishes (if it ran)
        initial_full_sync_done.set()
        logger.info("[init] initial_full_sync_done set (simulation may proceed if enabled)")


def ws_token_watcher_working():
    """
    Keeps global bearer_token/branch_id in sync with websocket_client.
    Also performs a one-time full sync if the system started offline and later comes online.
    """
    global bearer_token, branch_id

    while True:
        try:
            if websocket_client:
                ws_token = getattr(websocket_client, "bearer_token", None)
                ws_branch = getattr(websocket_client, "branch_id", None)
                ws_subscribed = getattr(websocket_client, "_subscribed", None)

                # Update token and branch when WS obtains them
                if ws_token and ws_token != bearer_token:
                    bearer_token = ws_token
                    if ws_branch is not None:
                        branch_id = ws_branch
                    logger.info("[WS Watcher] Updated bearer_token and branch_id from WS client")

                # If we started offline, do the initial full sync once when WS becomes ready
                if (
                    ws_token
                    and ws_subscribed is not None
                    and ws_subscribed.is_set()
                    and not ws_post_connect_init_done.is_set()
                ):
                    logger.info("[WS Watcher] WS became ready after offline. Running post-connect full sync...")
                    perform_sync(is_full_sync=True)
                    ws_post_connect_init_done.set()

            time.sleep(2)

        except Exception as e:
            logger.error(f"[WS Watcher] Error: {e}", exc_info=True)
            time.sleep(5)

# GPT IMPROVED VERSION - NOT FULLY TESTED
def ws_token_watcher():
    """
    Keeps global bearer_token/branch_id in sync with websocket_client.
    Also performs a one-time full sync if the system started offline and later comes online.
    """
    global bearer_token, branch_id

    while True:
        try:
            if websocket_client:
                ws_token = getattr(websocket_client, "bearer_token", None)
                ws_branch = getattr(websocket_client, "branch_id", None)
                ws_subscribed = getattr(websocket_client, "_subscribed", None)

                # Update token and branch when WS obtains them
                if ws_token and ws_token != bearer_token:
                    bearer_token = ws_token
                    if ws_branch is not None:
                        branch_id = ws_branch
                    logger.info("[WS Watcher] Updated bearer_token and branch_id from WS client")

                # If we started offline, do the initial full sync once when WS becomes ready
                if (
                    ws_token
                    and ws_subscribed is not None
                    and ws_subscribed.is_set()
                    and not ws_post_connect_init_done.is_set()
                ):
                    # If initialize_system already started a sync, don't compete with it.
                    if sync_lock.locked():
                        logger.info("[WS Watcher] Initial sync already running; skipping post-connect sync.")
                        ws_post_connect_init_done.set()
                    else:
                        logger.info("[WS Watcher] WS became ready after offline. Running post-connect full sync...")
                        ok = perform_sync(is_full_sync=True)

                        # If perform_sync returned False because it skipped for another reason, retry later.
                        if ok:
                            ws_post_connect_init_done.set()
                        else:
                            logger.warning("[WS Watcher] Post-connect full sync skipped/failed; will retry in 10s")
                            time.sleep(10)
                            continue  # skip the normal sleep below

            time.sleep(2)

        except Exception as e:
            logger.error(f"[WS Watcher] Error: {e}", exc_info=True)
            time.sleep(5)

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

    ws_watch_thread = threading.Thread(target=ws_token_watcher, daemon=True)
    ws_watch_thread.start()
    logger.info("WebSocket token watcher started")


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
