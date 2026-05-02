import os
import sqlite3
import threading
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
from dataclasses import dataclass
from contextlib import contextmanager
import time

logger = logging.getLogger(__name__)

@dataclass
class Member:
    id: str
    name: str
    status: str = "active"
    face_info: Optional[bytes] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    is_staff: bool = False          # NEW

@dataclass
class AttendanceRecord:
    id: Optional[int] = None
    member_id: str = ""
    event_type: str = ""
    timestamp: str = ""
    status: str = "success"
    device_id: str = ""
    is_staff: bool = False          # NEW

class DatabaseService:
    def __init__(self, db_path: str = "gym_management.db"):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._ensure_database()


    def _ensure_database(self):
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Members: now include is_staff
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS members (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    is_staff INTEGER NOT NULL DEFAULT 0,
                    face_info BLOB,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Attendance: now include is_staff
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS attendance_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    member_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    status TEXT NOT NULL,
                    device_id TEXT NOT NULL,
                    synced INTEGER DEFAULT 0,
                    auto_checkout INTEGER DEFAULT 0,
                    is_staff INTEGER NOT NULL DEFAULT 0
                )
            """)

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS system_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # --- MIGRATIONS for existing DBs (safe if columns already exist) ---
            try:
                cursor.execute("ALTER TABLE members ADD COLUMN is_staff INTEGER NOT NULL DEFAULT 0")
            except sqlite3.OperationalError:
                pass

            try:
                cursor.execute("ALTER TABLE attendance_records ADD COLUMN is_staff INTEGER NOT NULL DEFAULT 0")
            except sqlite3.OperationalError:
                pass

            # Indexes (your existing ones, unchanged)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_attendance_synced 
                ON attendance_records(synced, timestamp)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_attendance_member_event 
                ON attendance_records(member_id, event_type, synced, timestamp)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_attendance_member_type 
                ON attendance_records(member_id, event_type, timestamp)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_attendance_member_type_time 
                ON attendance_records(member_id, event_type, timestamp)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_attendance_synced
                ON attendance_records(synced)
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
            # Try rollback only if the connection is alive and in a transaction
            try:
                if conn is not None and getattr(conn, "in_transaction", False):
                    conn.rollback()
            except Exception as rb_err:
                logger.warning(f"Rollback failed on DB error: {rb_err}")
            logger.error(f"Database error: {e}", exc_info=True)
            raise
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


    def create_member(self, member: Member) -> bool:
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                INSERT INTO members (id, name, status, is_staff, face_info, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                member.id,
                member.name,
                member.status,
                1 if member.is_staff else 0,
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
                    SELECT id, name, status, is_staff, face_info, created_at, updated_at
                    FROM members WHERE id = ?
                """, (member_id,))
                row = cursor.fetchone()
                if row:
                    return Member(
                        id=row[0],
                        name=row[1],
                        status=row[2],
                        is_staff=bool(row[3]),
                        face_info=row[4],
                        created_at=row[5],
                        updated_at=row[6],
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
                SET name = ?, status = ?, is_staff = ?, face_info = ?, updated_at = ?
                WHERE id = ?
            """, (
                member.name,
                member.status,
                1 if member.is_staff else 0,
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
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, name, status, face_info, created_at, updated_at
                    FROM members
                    ORDER BY name
                """)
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
            logger.error(f"Error listing members: {e}", exc_info=True)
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

    def record_attendance(self, record: AttendanceRecord) -> Optional[int]:
        """
        Record attendance and return the record ID for tracking.
        Returns None on error, or the record ID (int) on success.
        """
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                INSERT INTO attendance_records (
                    member_id,
                    event_type,
                    timestamp,
                    status,
                    device_id,
                    synced,
                    auto_checkout,
                    is_staff
                )
                VALUES (?, ?, ?, ?, ?, 0, 0, ?)
            """, (
                record.member_id,
                record.event_type,
                record.timestamp,
                record.status,
                record.device_id,
                1 if record.is_staff else 0,
            ))

                record_id = cursor.lastrowid
                conn.commit()
                return record_id
        except Exception as e:
            logger.error(f"Error recording attendance: {e}")
            return None


    def get_unsynced_attendance(self) -> List[dict]:
        """Get all attendance records that haven't been synced to the server"""
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, member_id, event_type, timestamp, status, device_id, auto_checkout, is_staff
                    FROM attendance_records
                    WHERE synced = 0
                    ORDER BY timestamp ASC
                """)
                rows = cursor.fetchall()

            return [
                {
                    "id": row[0],
                    "member_id": row[1],
                    "event_type": row[2],
                    "timestamp": row[3],
                    "status": row[4],
                    "device_id": row[5],
                    "auto_checkout": bool(row[6]),
                    "is_staff": bool(row[7]),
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
            # Look up whether this ID is staff
            member = self.get_member(member_id)
            is_staff = bool(member.is_staff) if member else False

            record = AttendanceRecord(
                member_id=member_id,
                event_type="checkout",
                timestamp=datetime.utcnow().isoformat(),
                status="auto_checkout",
                device_id=device_id,
                is_staff=is_staff,
            )
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO attendance_records (
                        member_id,
                        event_type,
                        timestamp,
                        status,
                        device_id,
                        synced,
                        auto_checkout,
                        is_staff
                    )
                    VALUES (?, ?, ?, ?, ?, 0, 1, ?)
                """, (
                    record.member_id,
                    record.event_type,
                    record.timestamp,
                    record.status,
                    record.device_id,
                    1 if record.is_staff else 0,
                ))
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
    
    def mark_attendance_processed_by_member(self, member_id: str, event_type: str, timestamp: Optional[str] = None) -> bool:
        """
        Mark the appropriate attendance record as synced (processed) for a member & event type.
        - If timestamp is given (from WS 'processed'), mark the most recent UNSYNCED record
        whose timestamp <= given timestamp.
        - Otherwise, mark the most recent UNSYNCED record for that member & type.

        Returns True if a row was updated, else False.
        """
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                if timestamp:
                    cursor.execute("""
                        SELECT id FROM attendance_records
                        WHERE member_id = ? AND event_type = ? AND synced = 0 AND timestamp <= ?
                        ORDER BY timestamp DESC LIMIT 1
                    """, (member_id, event_type, timestamp))
                else:
                    cursor.execute("""
                        SELECT id FROM attendance_records
                        WHERE member_id = ? AND event_type = ? AND synced = 0
                        ORDER BY timestamp DESC LIMIT 1
                    """, (member_id, event_type))

                row = cursor.fetchone()
                if not row:
                    # Nothing to mark; not an error—could already be synced or it was never recorded locally
                    logger.info(f"No UNSYNCED {event_type} to mark for member {member_id} (ts={timestamp})")
                    return False

                rec_id = row[0]
                cursor.execute("UPDATE attendance_records SET synced = 1 WHERE id = ?", (rec_id,))
                conn.commit()
                logger.info(f"Marked attendance id={rec_id} as synced (member={member_id}, type={event_type})")
                return True
        except Exception as e:
            logger.error(f"Error marking attendance processed for member={member_id}, type={event_type}: {e}")
            return False

    def mark_attendance_synced_by_id(self, record_id: int) -> bool:
        """
        Optional micro-helper: mark a single record by id.
        """
        try:
            with self._lock, self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE attendance_records SET synced = 1 WHERE id = ?", (record_id,))
                conn.commit()
                return cursor.rowcount > 0
        except Exception as e:
            logger.error(f"Error marking attendance id={record_id} as synced: {e}")
            return False


    def bulk_upsert_members(
        self,
        member_rows: list,
        chunk_size: int = 1000,
    ) -> tuple[int, int]:
        """
        Bulk upsert members into the local SQLite DB in chunks.

        member_rows: list of (id, name, status, is_staff, face_info_bytes_or_None)

        Returns:
            (total_rows_written, rows_with_face_info)
        """
        if not member_rows:
            return 0, 0

        start_time = time.time()
        total = len(member_rows)
        processed = 0
        with_face_info = 0

        logger.info(
            f"[DB BULK] Starting bulk upsert of {total} members "
            f"(chunk_size={chunk_size})..."
        )

        now = datetime.utcnow().isoformat()

        sql = """
        INSERT INTO members (id, name, status, is_staff, face_info, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            name       = excluded.name,
            status     = excluded.status,
            is_staff   = excluded.is_staff,
            -- IMPORTANT: don't blow away an existing face if the server sends NULL
            face_info  = COALESCE(excluded.face_info, face_info),
            updated_at = excluded.updated_at
        ;
        """

        try:
            with self._lock:
                with self._get_connection() as conn:
                    cursor = conn.cursor()

                    for start_idx in range(0, total, chunk_size):
                        chunk = member_rows[start_idx : start_idx + chunk_size]
                        batch = []

                        for member_id, name, status, is_staff, face_bytes in chunk:
                            processed += 1
                            if face_bytes:
                                with_face_info += 1

                            batch.append(
                                (
                                    member_id,
                                    name,
                                    status,
                                    1 if is_staff else 0,
                                    face_bytes,  # may be None
                                    now,
                                    now,
                                )
                            )

                        cursor.executemany(sql, batch)
                        conn.commit()

                        elapsed = time.time() - start_time
                        logger.info(
                            f"[DB BULK] Upserted {processed}/{total} members "
                            f"({with_face_info} with face_info) in {elapsed:.2f}s"
                        )

            total_elapsed = time.time() - start_time
            logger.info(
                f"[DB BULK] Finished bulk upsert: {processed} members "
                f"({with_face_info} with face_info) in {total_elapsed:.2f}s"
            )
            return processed, with_face_info

        except Exception as e:
            logger.error(f"[DB BULK] Bulk upsert failed: {e}")
            raise


db_service = DatabaseService()
