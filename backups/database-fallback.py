import os
import sqlite3
import threading
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
from dataclasses import dataclass
from contextlib import contextmanager

logger = logging.getLogger(__name__)

@dataclass
class Member:
    id: str
    name: str
    status: str = "active"
    face_info: Optional[bytes] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None

@dataclass
class AttendanceRecord:
    id: Optional[int] = None
    member_id: str = ""
    event_type: str = ""
    timestamp: str = ""
    status: str = "success"
    device_id: str = ""

class DatabaseService:
    def __init__(self, db_path: str = "gym_management.db"):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._ensure_database()

    def _ensure_database(self):
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS members (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    face_info BLOB,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS attendance_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    member_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    status TEXT NOT NULL,
                    device_id TEXT NOT NULL,
                    synced INTEGER DEFAULT 0,
                    auto_checkout INTEGER DEFAULT 0
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS system_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """)
            conn.commit()

    @contextmanager
    def _get_connection(self):
        conn = None
        try:
            conn = sqlite3.connect(self.db_path, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            yield conn
        except Exception as e:
            if conn:
                conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            if conn:
                conn.close()

    def create_member(self, member: Member) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO members (id, name, status, face_info, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    member.id,
                    member.name,
                    member.status,
                    member.face_info,
                    member.created_at or datetime.utcnow().isoformat(),
                    member.updated_at or datetime.utcnow().isoformat()
                ))
                conn.commit()
                return True
        except Exception as e:
            logger.error(f"Error creating member {member.id}: {e}")
            return False

    def get_member(self, member_id: str) -> Optional[Member]:
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, name, status, face_info, created_at, updated_at
                    FROM members WHERE id = ?
                """, (member_id,))
                row = cursor.fetchone()
                if row:
                    return Member(
                        id=row[0],
                        name=row[1],
                        status=row[2],
                        face_info=row[3],
                        created_at=row[4],
                        updated_at=row[5]
                    )
                return None
        except Exception as e:
            logger.error(f"Error getting member {member_id}: {e}")
            return None

    def update_member(self, member: Member) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE members
                    SET name = ?, status = ?, face_info = ?, updated_at = ?
                    WHERE id = ?
                """, (
                    member.name,
                    member.status,
                    member.face_info,
                    datetime.utcnow().isoformat(),
                    member.id
                ))
                if cursor.rowcount > 0:
                    conn.commit()
                    return True
                return False
        except Exception as e:
            logger.error(f"Error updating member {member.id}: {e}")
            return False

    def delete_member(self, member_id: str) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("DELETE FROM members WHERE id = ?", (member_id,))
                if cursor.rowcount > 0:
                    conn.commit()
                    return True
                return False
        except Exception as e:
            logger.error(f"Error deleting member {member_id}: {e}")
            return False

    def list_members(self) -> List[Member]:
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT id, name, status, face_info, created_at, updated_at FROM members ORDER BY name")
                rows = cursor.fetchall()
                return [
                    Member(
                        id=row[0],
                        name=row[1],
                        status=row[2],
                        face_info=row[3],
                        created_at=row[4],
                        updated_at=row[5]
                    )
                    for row in rows
                ]
        except Exception as e:
            logger.error(f"Error listing members: {e}")
            return []

    def save_member_biometric(self, member_id: str, face_info: bytes) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE members SET face_info = ?, updated_at = ? WHERE id = ?
                """, (face_info, datetime.utcnow().isoformat(), member_id))
                if cursor.rowcount > 0:
                    conn.commit()
                    return True
                return False
        except Exception as e:
            logger.error(f"Error saving biometric for {member_id}: {e}")
            return False

    def record_attendance(self, record: AttendanceRecord) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO attendance_records (member_id, event_type, timestamp, status, device_id, synced, auto_checkout)
                    VALUES (?, ?, ?, ?, ?, 0, 0)
                """, (record.member_id, record.event_type, record.timestamp, record.status, record.device_id))
                conn.commit()
                return True
        except Exception as e:
            logger.error(f"Error recording attendance: {e}")
            return False

    def get_unsynced_attendance(self) -> List[dict]:
        """Get all attendance records that haven't been synced to the server"""
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, member_id, event_type, timestamp, status, device_id, auto_checkout
                    FROM attendance_records WHERE synced = 0
                    ORDER BY timestamp ASC
                """)
                rows = cursor.fetchall()
                return [
                    {
                        'id': row[0],
                        'member_id': row[1],
                        'event_type': row[2],
                        'timestamp': row[3],
                        'status': row[4],
                        'device_id': row[5],
                        'auto_checkout': bool(row[6])
                    }
                    for row in rows
                ]
        except Exception as e:
            logger.error(f"Error getting unsynced attendance: {e}")
            return []

    def mark_attendance_synced(self, record_ids: List[int]) -> bool:
        """Mark attendance records as synced"""
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                placeholders = ','.join('?' * len(record_ids))
                cursor.execute(f"""
                    UPDATE attendance_records SET synced = 1
                    WHERE id IN ({placeholders})
                """, record_ids)
                conn.commit()
                return True
        except Exception as e:
            logger.error(f"Error marking attendance as synced: {e}")
            return False

    def get_last_checkin(self, member_id: str) -> Optional[dict]:
        """Get the last check-in record for a member that hasn't been checked out"""
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, timestamp FROM attendance_records
                    WHERE member_id = ? AND event_type = 'checkin'
                    AND id NOT IN (
                        SELECT id FROM attendance_records
                        WHERE member_id = ? AND event_type = 'checkout'
                        AND timestamp > (
                            SELECT MAX(timestamp) FROM attendance_records
                            WHERE member_id = ? AND event_type = 'checkin'
                        )
                    )
                    ORDER BY timestamp DESC LIMIT 1
                """, (member_id, member_id, member_id))
                row = cursor.fetchone()
                if row:
                    return {'id': row[0], 'timestamp': row[1]}
                return None
        except Exception as e:
            logger.error(f"Error getting last check-in: {e}")
            return None

    def record_auto_checkout(self, member_id: str, device_id: str) -> bool:
        """Record an automatic checkout"""
        try:
            record = AttendanceRecord(
                member_id=member_id,
                event_type="checkout",
                timestamp=datetime.utcnow().isoformat(),
                status="auto_checkout",
                device_id=device_id
            )
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO attendance_records (member_id, event_type, timestamp, status, device_id, synced, auto_checkout)
                    VALUES (?, ?, ?, ?, ?, 0, 1)
                """, (record.member_id, record.event_type, record.timestamp, record.status, record.device_id))
                conn.commit()
                return True
        except Exception as e:
            logger.error(f"Error recording auto checkout: {e}")
            return False

    def get_setting(self, key: str, default: str = None) -> Optional[str]:
        """Get a system setting value"""
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT value FROM system_settings WHERE key = ?", (key,))
                row = cursor.fetchone()
                return row[0] if row else default
        except Exception as e:
            logger.error(f"Error getting setting {key}: {e}")
            return default

    def set_setting(self, key: str, value: str) -> bool:
        """Set a system setting value"""
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO system_settings (key, value, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """, (key, value, datetime.utcnow().isoformat()))
                conn.commit()
                return True
        except Exception as e:
            logger.error(f"Error setting {key}: {e}")
            return False

db_service = DatabaseService()