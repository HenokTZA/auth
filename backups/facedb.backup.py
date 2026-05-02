
import os
import sqlite3
import threading
import time
from typing import List, Tuple, Optional, Dict, Any

import numpy as np

try:
    import hnswlib
except Exception as e:
    raise RuntimeError("hnswlib is required: pip install hnswlib") from e


def _now() -> int:
    return int(time.time())


def _as_float32(v):
    a = np.asarray(v, dtype=np.float32)
    if a.ndim != 1:
        a = a.reshape(-1)
    return a


class FaceDB:
    """
    Simple SQLite + hnswlib index for Intel F455 host-mode faceprints.
    - Stores enroll/adaptive descriptors, version, flags, etc.
    - Builds a cosine-similarity HNSW index for fast candidate retrieval.
    - After candidate retrieval, caller should validate with rsid_py.match_faceprints.
    """
    def __init__(self, db_path: str = "faceprints.sqlite"):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._ensure_schema()

        # In-memory index
        self._index = None
        self._dim = None
        self._labels: Dict[int, str] = {}      # label -> user_id
        self._label_by_user: Dict[str, int] = {}  # user_id -> label
        self._next_label = 0
        self._rebuild_index_from_db()

    # ---------------- Schema ----------------
    def _ensure_schema(self):
        with self._conn:
            self._conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id TEXT PRIMARY KEY,
                display_name TEXT,
                created_at INTEGER
            )
            """)
            self._conn.execute("""
            CREATE TABLE IF NOT EXISTS faceprints (
                user_id TEXT PRIMARY KEY,
                version INTEGER,
                features_type INTEGER,
                flags INTEGER,
                dim INTEGER,
                enroll BLOB,
                adapt_nomask BLOB,
                adapt_mask BLOB,
                updated_at INTEGER,
                FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
            )
            """)

    # ---------------- Utilities ----------------
    def _row_to_vec(self, row, colname: str):
        # stored as raw np.float32.tobytes()
        idx = [desc[0] for desc in self._conn.execute("PRAGMA table_info(faceprints)")].index(colname)
        # sqlite3 row is a tuple; but we select explicitly later
        return np.frombuffer(row, dtype=np.float32)

    # ---------------- Public API ----------------
    def upsert_user(self, user_id: str, display_name: Optional[str] = None):
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO users(user_id, display_name, created_at) VALUES (?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET display_name=excluded.display_name",
                (user_id, display_name or user_id, _now()),
            )

    def save_faceprints(self, user_id: str, version: int, features_type: int, flags: int,
                        enroll_vec: np.ndarray,
                        adapt_nomask: Optional[np.ndarray] = None,
                        adapt_mask: Optional[np.ndarray] = None):
        enroll_vec = _as_float32(enroll_vec)
        dim = int(enroll_vec.shape[0])
        if adapt_nomask is None:
            adapt_nomask = enroll_vec
        if adapt_mask is None:
            adapt_mask = np.zeros_like(enroll_vec, dtype=np.float32)

        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO faceprints(user_id, version, features_type, flags, dim, enroll, adapt_nomask, adapt_mask, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET "
                "version=excluded.version, features_type=excluded.features_type, flags=excluded.flags, "
                "dim=excluded.dim, enroll=excluded.enroll, adapt_nomask=excluded.adapt_nomask, "
                "adapt_mask=excluded.adapt_mask, updated_at=excluded.updated_at",
                (
                    user_id,
                    int(version),
                    int(features_type),
                    int(flags),
                    dim,
                    enroll_vec.tobytes(),
                    _as_float32(adapt_nomask).tobytes(),
                    _as_float32(adapt_mask).tobytes(),
                    _now(),
                ),
            )
        # Update index
        self._add_or_update_index(user_id, enroll_vec)

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                "SELECT user_id, display_name FROM users WHERE user_id=?", (user_id,)
            )
            row = cur.fetchone()
            if not row:
                return None
            return {"user_id": row[0], "display_name": row[1]}

    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                "SELECT u.user_id, u.display_name, f.dim, f.updated_at FROM users u "
                "LEFT JOIN faceprints f ON f.user_id=u.user_id ORDER BY u.user_id"
            )
            out = []
            for user_id, display_name, dim, updated_at in cur.fetchall():
                out.append({
                    "user_id": user_id,
                    "display_name": display_name,
                    "dim": dim,
                    "updated_at": updated_at,
                })
            return out

    def load_faceprints(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                "SELECT version, features_type, flags, dim, enroll, adapt_nomask, adapt_mask "
                "FROM faceprints WHERE user_id=?", (user_id,)
            )
            row = cur.fetchone()
            if not row:
                return None
            version, features_type, flags, dim, enroll, adapt_nomask, adapt_mask = row
            return {
                "version": int(version),
                "features_type": int(features_type),
                "flags": int(flags),
                "dim": int(dim),
                "enroll": np.frombuffer(enroll, dtype=np.float32),
                "adapt_nomask": np.frombuffer(adapt_nomask, dtype=np.float32),
                "adapt_mask": np.frombuffer(adapt_mask, dtype=np.float32),
            }

    def delete_user(self, user_id: str):
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM users WHERE user_id=?", (user_id,))
        with self._lock:
            # rebuild for simplicity
            self._rebuild_index_from_db()

    # ------------- HNSW index management -------------
    def _rebuild_index_from_db(self):
        with self._lock:
            cur = self._conn.execute("SELECT user_id, dim, enroll FROM faceprints")
            rows = cur.fetchall()
            if not rows:
                self._index = None
                self._dim = None
                self._labels.clear()
                self._label_by_user.clear()
                self._next_label = 0
                return
            # assume all same dim; if not, skip mismatched
            dims = [row[1] for row in rows if row[1] is not None]
            dim = int(dims[0])
            self._dim = dim
            data = []
            labels = []
            self._labels.clear()
            self._label_by_user.clear()
            self._next_label = 0
            for user_id, row_dim, enroll in rows:
                if row_dim != dim:
                    continue
                vec = np.frombuffer(enroll, dtype=np.float32)
                if vec.shape[0] != dim:
                    continue
                lbl = self._next_label
                self._next_label += 1
                self._labels[lbl] = user_id
                self._label_by_user[user_id] = lbl
                data.append(vec / (np.linalg.norm(vec) + 1e-9))  # normalize for cosine
                labels.append(lbl)

            self._index = hnswlib.Index(space="cosine", dim=dim)
            self._index.init_index(max_elements=max(1, len(labels) + 16), ef_construction=200, M=32)
            if labels:
                self._index.add_items(np.vstack(data), np.asarray(labels, dtype=np.int64))
            self._index.set_ef(64)

    def _ensure_index(self, dim: int):
        if self._index is None or self._dim != dim:
            # rebuild from db if empty or dim mismatch
            self._rebuild_index_from_db()
            if self._index is None:
                # lazy init empty
                self._dim = dim
                self._index = hnswlib.Index(space="cosine", dim=dim)
                self._index.init_index(max_elements=16, ef_construction=200, M=32)
                self._index.set_ef(64)

    def _add_or_update_index(self, user_id: str, vec: np.ndarray):
        vec = _as_float32(vec)
        dim = int(vec.shape[0])
        with self._lock:
            self._ensure_index(dim)
            if user_id in self._label_by_user:
                lbl = self._label_by_user[user_id]
                try:
                    self._index.mark_deleted(lbl)
                except Exception:
                    pass
            else:
                lbl = self._next_label
                self._next_label += 1
                self._label_by_user[user_id] = lbl
                self._labels[lbl] = user_id

            v = vec / (np.linalg.norm(vec) + 1e-9)
            try:
                self._index.add_items(v.reshape(1, -1), np.array([lbl], dtype=np.int64))
            except RuntimeError:
                # grow index if needed
                self._index.resize_index(self._index.get_current_count() + 16)
                self._index.add_items(v.reshape(1, -1), np.array([lbl], dtype=np.int64))

    def search(self, query_vec: np.ndarray, k: int = 5) -> List[Tuple[str, float]]:
        query_vec = _as_float32(query_vec)
        dim = int(query_vec.shape[0])
        with self._lock:
            if self._index is None or self._dim != dim or self._index.get_current_count() == 0:
                return []
            q = query_vec / (np.linalg.norm(query_vec) + 1e-9)
            labels, dists = self._index.knn_query(q.reshape(1, -1), k=min(k, self._index.get_current_count()))
            out = []
            for lbl, dist in zip(labels[0], dists[0]):
                user_id = self._labels.get(int(lbl))
                if user_id is not None:
                    out.append((user_id, float(dist)))
            return out

