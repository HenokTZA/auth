import os
import sys
import time
import threading
import logging
import argparse
from typing import Optional, Callable, List
from datetime import datetime, timezone, timedelta
from collections import deque

import numpy as np
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO

from facedb import FaceDB
from database import db_service, Member, AttendanceRecord
from sync_service import SyncService
from authenticate import PusherClient
# NOTE: WEB_PORT and RSID_PORT are now separate in config.py
from config import (
    WS_URL, API_BASE, SERIAL_NUMBER, HEARTBEAT_DEVICE_ID, WEB_PORT, RSID_PORT, DB_PATH,
    DEVICE_TYPE, AUTO_CHECKOUT_ENABLED, AUTO_CHECKOUT_TIMEOUT_HOURS, ATTENDANCE_SYNC_INTERVAL_HOURS,
    HEARTBEAT_INTERVAL_MINUTES
)

from doorio import sender_from_env, build_open_payload
door_sender = sender_from_env()

import atexit
atexit.register(door_sender.stop)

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
        # Dashboard Comptibility Fixes
        self._device_ready = False        # set true after successful config or capture
        self._consec_start_errors = 0     # for reopen logic
        self._cooldown_until = 0.0        # epoch seconds to pause new ops after errors
        # Auth Loop Fixes
        self._min_auth_period = 0.75     # seconds between auth starts
        self._post_op_settle = 0.15      # settle delay after each attempt
        self._last_auth_start = 0.0
        # Mode Change Fixes:
        self._reopen_requested = False
        self._mode_switch_cooldown = 0.6   # seconds to pause after changing modes

    # Exposed to /api/status to report *real* readiness (without continous SDK calls)
    def ok(self) -> bool:
        # Zero-touch: never call SDK here (status endpoint is chatty)
        return CAMERA_AVAILABLE and self._fa is not None and self._device_ready

    # Exposed to /api/status to report *real* readiness
    # def ok(self) -> bool:
    #     if not CAMERA_AVAILABLE or self._fa is None:
    #         return False
    #     # If we’re mid-capture, don’t poke the device; just say “looks okay”
    #     if self._op_inflight:
    #         return True
    #     try:
    #         # Lightweight sanity ping
    #         _ = self._fa.query_device_config()
    #         return True
    #     except Exception:
    #         return False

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
        prev = self.mode
        self.mode = mode
        self.current_user_id = user_id
        logger.info(f"Mode: {mode}" + (f" for {user_id}" if user_id else ""))

        # If mode actually changed, request a one-time clean reopen after the current op finishes
        if prev != mode:
            self._cooldown_until = time.time() + self._mode_switch_cooldown
            # if we’re not mid op, we can reopen immediately; otherwise the run loop will catch it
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
    # helper
    def _in_cooldown(self) -> bool:
        return time.time() < self._cooldown_until

    def _configure_device(self):
        cfg = rsid_py.DeviceConfig()
        #cfg.algo_flow = rsid_py.AlgoFlow.All
        #cfg.security_level = rsid_py.SecurityLevel.High
        #cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.High
        cfg.algo_flow = rsid_py.AlgoFlow.RecognitionOnly # Possible Options: All, FaceDetectOnly, SpoofOnly, RecognitionOnly
        cfg.security_level = rsid_py.SecurityLevel.Medium # Possible Options: High, Medium, Low
        cfg.matcher_confidence_level = rsid_py.MatcherConfidenceLevel.Medium # Possible Options: High, Medium, Low
        self._fa.set_device_config(cfg)
        current = self._fa.query_device_config()
        logger.info("F455 device configured: %s", current)
            # mark healthy after a successful config round-trip
        self._device_ready = True
        self._consec_start_errors = 0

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
                # If a mode switch requested a fresh session, do it as soon as the device is idle
                if self._reopen_requested and not self._op_inflight:
                    logger.info("[rsid] Reopening device due to mode switch")
                    self._reopen_requested = False
                    # breaking the inner loop causes the 'with FaceAuthenticator(...)' to close cleanly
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
                    # settle the line and reopen once before returning to auth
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
            # brief cooldown to avoid thrash; force reopen after a few consecutive errors
            if self._consec_start_errors >= 3:
                raise RuntimeError("force reopen after repeated enroll start errors")
            self._cooldown_until = time.time() + 0.5
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning("[enroll] timed out waiting for callback")
            self._op_inflight = False
            self._device_ready = False
            self._cooldown_until = time.time() + 0.5
            time.sleep(self._post_op_settle)
    
    def _handle_authentication_host(self):
        # pacing and cooldown guards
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
                    logger.debug(f"[auth] capture failed: {status}")
                    return

                self._device_ready = True
                self._consec_start_errors = 0

                # length of the live vector (typically 515 for F455)
                target_dim = len(new_prints.features)
                new_vec = np.asarray(new_prints.features, dtype=np.float32)

                # shortlist by ANN; fallback to all enrolled
                try:
                    candidates = [uid for uid, _ in face_db.search(new_vec, k=10)]
                except Exception:
                    candidates = []
                if not candidates:
                    members = db_service.list_members()
                    candidates = [m.id for m in members if m.face_info]

                updated = rsid_py.Faceprints()

                for uid in candidates:
                    # --- Build 'existing' with LIVE metadata to avoid version mismatches ---
                    existing = rsid_py.Faceprints()
                    existing.version = new_prints.version
                    existing.features_type = new_prints.features_type
                    existing.flags = new_prints.flags

                    # Load descriptors from FaceDB if available; otherwise from main DB blob
                    rec_fp = face_db.load_faceprints(uid)
                    if rec_fp:
                        # force int16 for Faceprints properties
                        enc = np.asarray(rec_fp["enroll"], dtype=np.int16)
                        nom = np.asarray(rec_fp["adapt_nomask"], dtype=np.int16)
                        msk = np.asarray(rec_fp["adapt_mask"], dtype=np.int16)
                    else:
                        rec = db_service.get_member(uid)
                        if not rec or not rec.face_info:
                            continue
                        raw = rec.face_info
                        # try to infer dtype: prefer int16; fall back from float32
                        if len(raw) % 2 == 0 and (len(raw) // 2) in (515, 512):
                            enc = np.frombuffer(raw, dtype=np.int16, count=len(raw)//2)
                        elif len(raw) % 4 == 0 and (len(raw) // 4) in (515, 512):
                            enc = np.frombuffer(raw, dtype=np.float32, count=len(raw)//4).astype(np.int16)
                        else:
                            logger.warning(f"[auth] {uid}: unknown face_info blob size={len(raw)}; skipping")
                            continue
                        nom = enc
                        msk = np.zeros_like(enc, dtype=np.int16)

                    # dimension guard against stale 512-d enrollments, etc.
                    if enc.size != target_dim or nom.size != target_dim or msk.size != target_dim:
                        logger.warning(f"[auth] skip {uid}: dim mismatch (enc={enc.size}, target={target_dim})")
                        continue

                    # IMPORTANT: assign as Python ints (pybind expects List[int])
                    existing.enroll_descriptor = enc.astype(np.int16).tolist()
                    existing.adaptive_descriptor_nomask = nom.astype(np.int16).tolist()
                    
                    # still accepted by SDK though marked deprecated — safe to keep
                    existing.adaptive_descriptor_withmask = msk.astype(np.int16).tolist()

                    # Match
                    res = self._fa.match_faceprints(new_prints, existing, updated)
                    logger.info(f"[auth] user={uid} success={res.success} score={res.score}")

                    # Track best candidate (by score) among successes
                    if res.success and res.score > best_score:
                        best_user, best_score = uid, res.score

                    # Persist adaptation on success to make future auths easier
                    if res.success:
                        try:
                            # Load the currently stored prints so we can preserve a good enroll
                            rec_fp = face_db.load_faceprints(uid)
                            prev_enroll = None
                            if rec_fp and rec_fp.get("enroll") is not None:
                                prev_enroll = np.asarray(rec_fp["enroll"], dtype=np.int16)

                            # Pull fields from the SDK "updated" object
                            upd_enroll = np.asarray(getattr(updated, "enroll_descriptor", []), dtype=np.int16)
                            upd_nom    = np.asarray(getattr(updated, "adaptive_descriptor_nomask", []), dtype=np.int16)
                            upd_mask   = np.asarray(getattr(updated, "adaptive_descriptor_withmask", []), dtype=np.int16)

                            # Decide target dim from the current live capture
                            target_dim = len(new_prints.features)

                            def _valid(v: np.ndarray) -> bool:
                                return v.size == target_dim and not np.all(v == 0)

                            # 1) ENROLL: keep previous enroll unless we truly have a valid updated enroll
                            if prev_enroll is not None and prev_enroll.size == target_dim:
                                enroll_to_store = prev_enroll
                            elif _valid(upd_enroll):
                                enroll_to_store = upd_enroll
                            else:
                                # last-ditch: fall back to the live vector (quantized)
                                enroll_to_store = (np.asarray(new_prints.features, dtype=np.float32)).astype(np.int16)

                            # 2) ADAPT NO-MASK: prefer updated if valid; else mirror enroll
                            if not _valid(upd_nom):
                                upd_nom = enroll_to_store

                            # 3) ADAPT MASK: if invalid or wrong dim, use zeros
                            if upd_mask.size != target_dim:
                                upd_mask = np.zeros(target_dim, dtype=np.int16)

                            face_db.save_faceprints(
                                user_id=uid,
                                version=int(updated.version),
                                features_type=int(updated.features_type),
                                flags=int(updated.flags),
                                enroll_vec=enroll_to_store,
                                adapt_nomask=upd_nom,
                                adapt_mask=upd_mask,
                            )
                        except Exception as ex:
                            logger.warning(f"[auth] couldn't persist adaptive prints for {uid}: {ex}")


                if best_user:
                    logger.info(f"[auth] ✅ IDENTIFIED {best_user} (score={best_score})")
                    try:
                        door_sender.enqueue_open(build_open_payload(best_user))
                        logger.info(f"[door] open enqueued for user={best_user}")
                    except Exception as e:
                        logger.error(f"[door] enqueue failed: {e}")

                    self.on_success(best_user)
                    self._log_attendance(best_user, "checkin")

                    self._cooldown_until = time.time() + 2.0

                else:
                    logger.debug("[auth] no match")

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
            err = str(e)
            logger.error(f"_handle_authentication_host: start error: {e}")

            fatal = any(key in err for key in (
                "VersionMismatch", "CrcError", "Invalid sequence", "unexpected msg id", "SecurityError"
            ))
            if fatal:
                raise RuntimeError("force reopen after fatal auth start error")

            self._cooldown_until = time.time() + 0.75
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning("[auth] timed out waiting for callback")
            self._op_inflight = False
            self._device_ready = False
            self._cooldown_until = time.time() + 0.5
            time.sleep(self._post_op_settle)

    # BACKUP of _handle_authentication_host with fewer changes
    def _handle_authentication_host_backup(self):
        # pacing and cooldown guards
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
                    logger.debug(f"[auth] capture failed: {status}")
                    return

                self._device_ready = True
                self._consec_start_errors = 0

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
                        rec = db_service.get_member(uid)
                        if not rec or not rec.face_info:
                            continue
                        enroll_vec = np.frombuffer(rec.face_info, dtype=np.float32)
                        # fallback metadata: use the live capture’s
                        existing.version = new_prints.version
                        existing.features_type = new_prints.features_type
                        existing.flags = new_prints.flags
                        existing.enroll_descriptor = list(enroll_vec)
                        existing.adaptive_descriptor_nomask = list(enroll_vec)
                        existing.adaptive_descriptor_withmask = [0.0] * len(enroll_vec)

                    res = self._fa.match_faceprints(new_prints, existing, updated)
                    logger.info(f"[auth] user={uid} success={res.success} score={res.score}")
                    # if res.success and res.score > best_score:
                    #     best_user, best_score = uid, res.score
                    if res.success:
                        # persist adaptation for next time
                        try:
                            upd = updated  # rsid_py.Faceprints already filled by match
                            face_db.save_faceprints(
                                user_id=uid,
                                version=int(upd.version),
                                features_type=int(upd.features_type),
                                flags=int(upd.flags),
                                enroll_vec=np.asarray(upd.enroll_descriptor, dtype=np.float32),
                                adapt_nomask=np.asarray(upd.adaptive_descriptor_nomask, dtype=np.float32),
                                adapt_mask=np.asarray(upd.adaptive_descriptor_withmask, dtype=np.float32),
                            )
                        except Exception as ex:
                            logger.warning(f"[auth] couldn't persist adaptive prints for {uid}: {ex}")
                            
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
            err = str(e)
            logger.error(f"_handle_authentication_host: start error: {e}")

            fatal = any(key in err for key in (
                "VersionMismatch", "CrcError", "Invalid sequence", "unexpected msg id", "SecurityError"
            ))
            if fatal:
                # Immediate reopen to resync the line
                raise RuntimeError("force reopen after fatal auth start error")

            # non-fatal backoff
            self._cooldown_until = time.time() + 0.75
            return

        if not done.wait(self._op_guard_timeout):
            logger.warning("[auth] timed out waiting for callback")
            self._op_inflight = False
            self._device_ready = False
            self._cooldown_until = time.time() + 0.5
            time.sleep(self._post_op_settle)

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
            # Use the configured device type instead of hardcoded event_type
            actual_event_type = device_type  # Use global device_type (checkin or checkout)

            record = AttendanceRecord(
                member_id=user_id,
                event_type=actual_event_type,
                timestamp=datetime.utcnow().isoformat(),
                status="success",
                device_id=HEARTBEAT_DEVICE_ID
            )
            db_service.record_attendance(record)
            logger.info(f"Attendance logged: {actual_event_type} for {user_id} (device: {device_type})")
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
branch_id = None  # Will be set from WebSocket auth response

# Parse command-line arguments
parser = argparse.ArgumentParser(description='Gym Management System')
parser.add_argument('--device-type', type=str, choices=['checkin', 'checkout'],
                    default=None, help='Device type: checkin or checkout')
args, unknown = parser.parse_known_args()

# Determine device type (command-line arg takes precedence over config)
stored = db_service.get_setting('device_type', None)
if args.device_type:
    device_type = args.device_type
    db_service.set_setting('device_type', device_type)
elif stored in ('checkin', 'checkout'):
    device_type = stored
else:
    device_type = DEVICE_TYPE
    db_service.set_setting('device_type', device_type)

# Load auto-checkout settings from database (or use config defaults)
auto_checkout_enabled = db_service.get_setting('auto_checkout_enabled', str(AUTO_CHECKOUT_ENABLED)).lower() == 'true'
auto_checkout_timeout_hours = float(db_service.get_setting('auto_checkout_timeout_hours', str(AUTO_CHECKOUT_TIMEOUT_HOURS)))
attendance_sync_interval_hours = float(db_service.get_setting('attendance_sync_interval_hours', str(ATTENDANCE_SYNC_INTERVAL_HOURS)))
heartbeat_interval_minutes = float(db_service.get_setting('heartbeat_interval_minutes', str(HEARTBEAT_INTERVAL_MINUTES)))

def perform_sync(is_full_sync=True):
    global bearer_token
    try:
        if not bearer_token:
            return False

        data = (sync_service.full_sync_sync(bearer_token)
                if is_full_sync else
                sync_service.incremental_sync_sync(bearer_token))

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
    global bearer_token, websocket_client, channel_name, branch_id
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

            websocket_client = PusherClient(WS_URL, SERIAL_NUMBER, heartbeat_payload)
            ws_thread = threading.Thread(target=websocket_client.run, daemon=True)
            ws_thread.start()

            logger.info("WebSocket thread started, waiting for connection and subscription...")

            if websocket_client._subscribed.wait(timeout=60):
                logger.info("✅ WebSocket completed full connection flow:")
                bearer_token = websocket_client.bearer_token
                branch_id = websocket_client.branch_id  # Get branch_id from WebSocket auth
                if bearer_token:
                    logger.info("✅ Bearer token is now available for sync operations")
                    if branch_id:
                        logger.info(f"✅ Branch ID: {branch_id}")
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
            "unsynced_attendance": unsynced_count,
            "bearer_token_available": bool(bearer_token),
            "websocket_status": ws_status,
            "websocket_details": ws_details,
            "device_type": device_type,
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
    """Update attendance configuration settings"""
    global auto_checkout_enabled, auto_checkout_timeout_hours, attendance_sync_interval_hours, heartbeat_interval_minutes
    try:
        data = request.get_json()

        if "auto_checkout_enabled" in data:
            value = bool(data["auto_checkout_enabled"])
            db_service.set_setting("auto_checkout_enabled", str(value))
            auto_checkout_enabled = value
            logger.info(f"Auto-checkout enabled set to: {value}")

        if "auto_checkout_timeout_hours" in data:
            value = float(data["auto_checkout_timeout_hours"])
            if value <= 0:
                return jsonify({"error": "Timeout must be greater than 0"}), 400
            db_service.set_setting("auto_checkout_timeout_hours", str(value))
            auto_checkout_timeout_hours = value
            logger.info(f"Auto-checkout timeout set to: {value}h")

        if "attendance_sync_interval_hours" in data:
            value = float(data["attendance_sync_interval_hours"])
            if value <= 0:
                return jsonify({"error": "Sync interval must be greater than 0"}), 400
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
            if value <= 0:
                return jsonify({"error": "Heartbeat interval must be greater than 0"}), 400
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
            return jsonify({
                "success": True,
                "message": "No unsynced records to sync",
                "synced_count": 0
            })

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

def handle_member_update_message(member_id: str, member_name: str, member_status: str):
    """
    Handle real-time member updates from WebSocket.
    Creates or updates member in local database and notifies web interface.
    """
    try:
        logger.info(f"Processing member update - ID: {member_id}, Name: {member_name}, Status: {member_status}")

        existing_member = db_service.get_member(member_id)

        if existing_member:
            # Update existing member
            logger.info(f"Updating existing member: {member_id}")
            existing_member.name = member_name
            existing_member.status = member_status

            if db_service.update_member(existing_member):
                logger.info(f"✅ Updated member: {member_id} ({member_name})")

                # Update face DB user info if exists
                try:
                    face_db.upsert_user(member_id, member_name)
                except Exception as e:
                    logger.warning(f"Failed to update face DB for {member_id}: {e}")
            else:
                logger.error(f"❌ Failed to update member: {member_id}")
                return
        else:
            # Create new member
            logger.info(f"Creating new member: {member_id}")
            member = Member(id=member_id, name=member_name, status=member_status)

            if db_service.create_member(member):
                logger.info(f"✅ Created new member: {member_id} ({member_name})")

                # Add to face DB (without biometric data yet)
                try:
                    face_db.upsert_user(member_id, member_name)
                except Exception as e:
                    logger.warning(f"Failed to add to face DB for {member_id}: {e}")
            else:
                logger.error(f"❌ Failed to create member: {member_id}")
                return

        # Emit real-time updates to web interface
        try:
            socketio.emit('member_update', {
                'member_id': member_id,
                'name': member_name,
                'status': member_status,
                'action': 'updated' if existing_member else 'created'
            })
            logger.info("Sent member update to web interface")
        except Exception as e:
            logger.warning(f"Failed to emit member update: {e}")

        # Update statistics
        emit_stats_update()

        logger.info(f"✅ Successfully processed member update for {member_id}")

    except Exception as e:
        logger.error(f"❌ Failed to handle member update message: {e}")
        import traceback
        logger.error(f"Traceback: {traceback.format_exc()}")

def periodic_stats_update():
    while True:
        try:
            time.sleep(10)
            emit_stats_update()
        except Exception as e:
            logger.error(f"Error in periodic stats update: {e}")

def periodic_attendance_sync():
    """Periodically sync unsynced attendance records to the server"""
    while True:
        try:
            # Wait for the configured interval (convert hours to seconds)
            time.sleep(attendance_sync_interval_hours * 3600)

            if not bearer_token:
                logger.warning("[Attendance Sync] No bearer token available, skipping sync")
                continue

            logger.info("[Attendance Sync] Starting periodic attendance sync...")

            # Get all unsynced records
            unsynced_records = db_service.get_unsynced_attendance()

            if not unsynced_records:
                logger.info("[Attendance Sync] No unsynced records found")
                continue

            logger.info(f"[Attendance Sync] Found {len(unsynced_records)} unsynced records")

            # Sync to server with branch_id and device_id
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
                    logger.info(f"[Attendance Sync] ✅ Successfully synced {len(synced_ids)} records")

                failed_count = result.get('failed_count', 0)
                if failed_count > 0:
                    logger.warning(f"[Attendance Sync] ⚠️ Failed to sync {failed_count} records")
            else:
                logger.error("[Attendance Sync] ❌ Sync operation failed")

        except Exception as e:
            logger.error(f"[Attendance Sync] Error: {e}")
            import traceback
            logger.error(f"[Attendance Sync] Traceback: {traceback.format_exc()}")

def auto_checkout_service():
    """Monitor for check-ins that need auto-checkout after timeout"""
    while True:
        try:
            # Check every 30 minutes
            time.sleep(1800)

            if not auto_checkout_enabled:
                continue

            logger.info("[Auto-Checkout] Checking for expired check-ins...")

            # Get all members
            members = db_service.list_members()

            timeout_threshold = datetime.now(timezone.utc) - timedelta(hours=auto_checkout_timeout_hours)

            for member in members:
                try:
                    # Get last check-in without checkout
                    last_checkin = db_service.get_last_checkin(member.id)

                    if not last_checkin:
                        continue

                    # Parse timestamp
                    checkin_time = datetime.fromisoformat(last_checkin['timestamp'].replace('Z', '+00:00'))

                    # Check if timeout exceeded
                    if checkin_time < timeout_threshold:
                        logger.info(f"[Auto-Checkout] Member {member.id} ({member.name}) exceeded {auto_checkout_timeout_hours}h timeout")

                        # Record auto-checkout
                        if db_service.record_auto_checkout(member.id, HEARTBEAT_DEVICE_ID):
                            logger.info(f"[Auto-Checkout] ✅ Auto-checkout recorded for {member.id}")

                            # Emit update to web interface
                            try:
                                socketio.emit('auto_checkout', {
                                    'member_id': member.id,
                                    'name': member.name,
                                    'timeout_hours': auto_checkout_timeout_hours
                                })
                            except Exception:
                                pass

                except Exception as e:
                    logger.error(f"[Auto-Checkout] Error processing member {member.id}: {e}")

        except Exception as e:
            logger.error(f"[Auto-Checkout] Service error: {e}")
            import traceback
            logger.error(f"[Auto-Checkout] Traceback: {traceback.format_exc()}")

def heartbeat_service():
    """Send periodic heartbeat to server to monitor device health"""
    while True:
        try:
            # Wait for the configured interval (convert minutes to seconds)
            time.sleep(heartbeat_interval_minutes * 60)

            if not bearer_token:
                logger.warning("[Heartbeat] No bearer token available, skipping heartbeat")
                continue

            logger.info("[Heartbeat] Sending heartbeat signal...")

            # Prepare heartbeat payload
            heartbeat_payload = {
                "device_id": HEARTBEAT_DEVICE_ID,
                "fw_version": "1.0.0",
                "ip": "192.168.1.50",
                "ts": datetime.now(timezone.utc).isoformat() + "Z",
                "status": "active",
                "device_type": device_type,
                "branch_id": branch_id,
                "camera_available": CAMERA_AVAILABLE,
                "camera_ready": loop.ok(),
                "enrolled_members": len([m for m in db_service.list_members() if m.face_info]),
                "unsynced_attendance": len(db_service.get_unsynced_attendance())
            }

            # Send heartbeat to server
            try:
                import requests
                url = f"{API_BASE}/api/v1/gateway/biometrics/heartbeat"
                headers = {"Authorization": f"Bearer {bearer_token}"}

                response = requests.post(url, headers=headers, json=heartbeat_payload, timeout=30)

                if response.status_code == 200:
                    logger.info("[Heartbeat] ✅ Heartbeat sent successfully")
                    data = response.json()
                    if data.get('success'):
                        logger.debug(f"[Heartbeat] Server acknowledged: {data.get('message', 'OK')}")
                else:
                    logger.error(f"[Heartbeat] ❌ Failed: HTTP {response.status_code}")
                    logger.error(f"[Heartbeat] Response: {response.text}")

            except Exception as e:
                logger.error(f"[Heartbeat] ❌ Request error: {e}")

        except Exception as e:
            logger.error(f"[Heartbeat] Service error: {e}")
            import traceback
            logger.error(f"[Heartbeat] Traceback: {traceback.format_exc()}")

stats_thread = threading.Thread(target=periodic_stats_update, daemon=True)
stats_thread.start()

# Start attendance sync service
attendance_sync_thread = threading.Thread(target=periodic_attendance_sync, daemon=True)
attendance_sync_thread.start()
logger.info(f"Attendance sync service started (interval: {attendance_sync_interval_hours}h)")

# Start auto-checkout service if enabled
if auto_checkout_enabled:
    auto_checkout_thread = threading.Thread(target=auto_checkout_service, daemon=True)
    auto_checkout_thread.start()
    logger.info(f"Auto-checkout service started (timeout: {auto_checkout_timeout_hours}h)")

# Start heartbeat service
heartbeat_thread = threading.Thread(target=heartbeat_service, daemon=True)
heartbeat_thread.start()
logger.info(f"Heartbeat service started (interval: {heartbeat_interval_minutes} minutes)")

if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("STARTING GYM MANAGEMENT SYSTEM")
    logger.info("=" * 60)
    logger.info(f"Face database: {DB_PATH}")
    logger.info(f"Web interface: http://localhost:{WEB_PORT}")
    logger.info(f"Device Type: {device_type.upper()}")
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
        socketio.run(app, host='0.0.0.0', port=WEB_PORT, debug=False, allow_unsafe_werkzeug=True)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        loop.stop()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        loop.stop()
