import os
import sqlite3
import threading
import time
import json
from typing import List, Tuple, Optional, Dict, Any

import numpy as np

try:
    import hnswlib
except Exception as e:
    raise RuntimeError("hnswlib is required. Install it with: pip install hnswlib") from e


INDEX_FORMAT = "float32-cosine-insightface"


def _now() -> int:
    return int(time.time())


def _as_float32(v) -> np.ndarray:
    """
    InsightFace embeddings must be stored as float32, not int16.
    We also normalize them for cosine search.
    """
    a = np.asarray(v, dtype=np.float32)

    if a.ndim != 1:
        a = a.reshape(-1)

    norm = float(np.linalg.norm(a))
    if norm > 1e-12:
        a = a / norm

    return a.astype(np.float32)


class FaceDB:
    """
    SQLite + HNSW face database for InsightFace embeddings.

    This version replaces the old F455/int16 FaceDB.

    Old F455:
        int16 descriptors from RealSense/F455 SDK

    New InsightFace:
        float32 512D embeddings from InsightFace buffalo_l

    search() returns:
        [(user_id, cosine_distance), ...]

    Important:
        cosine_similarity = 1.0 - cosine_distance
    """

    def __init__(self, db_path: str = "insightface_faceprints.sqlite"):
        self.db_path = db_path
        self.index_path = self.db_path + ".hnsw"
        self.meta_path = self.index_path + ".meta"

        self._lock = threading.RLock()

        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")

        self._ensure_schema()

        self._index = None
        self._dim = None
        self._labels: Dict[int, str] = {}
        self._label_by_user: Dict[str, int] = {}
        self._next_label = 0

        if not self._load_index_from_disk():
            print("[facedb] Rebuilding InsightFace index from SQLite...")
            self._rebuild_index_from_db()
            self._save_index_to_disk()

    # ---------------------------------------------------------------------
    # Schema
    # ---------------------------------------------------------------------

    def _ensure_schema(self):
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    display_name TEXT,
                    created_at INTEGER
                )
                """
            )

            self._conn.execute(
                """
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
                """
            )

    # ---------------------------------------------------------------------
    # Index disk cache
    # ---------------------------------------------------------------------

    def _save_index_to_disk(self):
        if self._index is None:
            return

        try:
            self._index.save_index(self.index_path)

            meta = {
                "format": INDEX_FORMAT,
                "dim": self._dim,
                "next_label": self._next_label,
                "labels": self._labels,
                "label_by_user": self._label_by_user,
            }

            with open(self.meta_path, "w", encoding="utf-8") as f:
                json.dump(meta, f)

        except Exception as e:
            print(f"[facedb] Failed to save index to disk: {e}")

    def _load_index_from_disk(self) -> bool:
        if not os.path.exists(self.index_path):
            return False

        if not os.path.exists(self.meta_path):
            return False

        try:
            with open(self.meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)

            if meta.get("format") != INDEX_FORMAT:
                print("[facedb] Old/unknown index format found. Rebuilding index.")
                return False

            self._dim = int(meta["dim"])
            self._next_label = int(meta.get("next_label", 0))

            self._labels = {
                int(k): str(v)
                for k, v in meta.get("labels", {}).items()
            }

            self._label_by_user = {
                str(k): int(v)
                for k, v in meta.get("label_by_user", {}).items()
            }

            max_elements = max(16, len(self._labels) + 100)

            self._index = hnswlib.Index(space="cosine", dim=self._dim)
            self._index.load_index(self.index_path, max_elements=max_elements)
            self._index.set_ef(64)

            print(f"[facedb] InsightFace index loaded from disk: {len(self._labels)} user(s).")
            return True

        except Exception as e:
            print(f"[facedb] Failed to load index. Rebuilding. Error: {e}")
            return False

    # ---------------------------------------------------------------------
    # Public API
    # ---------------------------------------------------------------------

    def upsert_user(self, user_id: str, display_name: Optional[str] = None):
        user_id = str(user_id)

        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users(user_id, display_name, created_at)
                VALUES (?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    display_name = excluded.display_name
                """,
                (user_id, display_name or user_id, _now()),
            )

    def save_faceprints(
        self,
        user_id: str,
        version: int,
        features_type: int,
        flags: int,
        enroll_vec: np.ndarray,
        adapt_nomask: Optional[np.ndarray] = None,
        adapt_mask: Optional[np.ndarray] = None,
    ):
        user_id = str(user_id)

        enroll = _as_float32(enroll_vec)
        dim = int(enroll.shape[0])

        if adapt_nomask is None:
            adapt_nomask = enroll
        else:
            adapt_nomask = _as_float32(adapt_nomask)

        if adapt_mask is None:
            adapt_mask = np.zeros(dim, dtype=np.float32)
        else:
            adapt_mask = _as_float32(adapt_mask)

        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO faceprints(
                    user_id,
                    version,
                    features_type,
                    flags,
                    dim,
                    enroll,
                    adapt_nomask,
                    adapt_mask,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    version       = excluded.version,
                    features_type = excluded.features_type,
                    flags         = excluded.flags,
                    dim           = excluded.dim,
                    enroll        = excluded.enroll,
                    adapt_nomask  = excluded.adapt_nomask,
                    adapt_mask    = excluded.adapt_mask,
                    updated_at    = excluded.updated_at
                """,
                (
                    user_id,
                    int(version),
                    int(features_type),
                    int(flags),
                    dim,
                    enroll.astype(np.float32).tobytes(),
                    adapt_nomask.astype(np.float32).tobytes(),
                    adapt_mask.astype(np.float32).tobytes(),
                    _now(),
                ),
            )

        self._add_or_update_index(user_id, enroll)
        self._save_index_to_disk()

    def save_faceprints_batch(self, batch_data: List[dict]):
        if not batch_data:
            return

        now_ts = _now()
        sql_params = []

        for item in batch_data:
            user_id = str(item["user_id"])

            enroll = _as_float32(item["enroll_vec"])
            dim = int(enroll.shape[0])

            a_nom = item.get("adapt_nomask")
            if a_nom is None:
                a_nom = enroll
            else:
                a_nom = _as_float32(a_nom)

            a_msk = item.get("adapt_mask")
            if a_msk is None:
                a_msk = np.zeros(dim, dtype=np.float32)
            else:
                a_msk = _as_float32(a_msk)

            sql_params.append(
                (
                    user_id,
                    int(item.get("version", 1)),
                    int(item.get("features_type", 0)),
                    int(item.get("flags", 0)),
                    dim,
                    enroll.astype(np.float32).tobytes(),
                    a_nom.astype(np.float32).tobytes(),
                    a_msk.astype(np.float32).tobytes(),
                    now_ts,
                )
            )

            self._add_or_update_index(user_id, enroll)

        with self._lock, self._conn:
            self._conn.executemany(
                """
                INSERT INTO faceprints(
                    user_id,
                    version,
                    features_type,
                    flags,
                    dim,
                    enroll,
                    adapt_nomask,
                    adapt_mask,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    version       = excluded.version,
                    features_type = excluded.features_type,
                    flags         = excluded.flags,
                    dim           = excluded.dim,
                    enroll        = excluded.enroll,
                    adapt_nomask  = excluded.adapt_nomask,
                    adapt_mask    = excluded.adapt_mask,
                    updated_at    = excluded.updated_at
                """,
                sql_params,
            )

        self._save_index_to_disk()

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        user_id = str(user_id)

        with self._lock:
            cur = self._conn.execute(
                """
                SELECT user_id, display_name
                FROM users
                WHERE user_id = ?
                """,
                (user_id,),
            )

            row = cur.fetchone()

            if not row:
                return None

            return {
                "user_id": row[0],
                "display_name": row[1],
            }

    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT
                    u.user_id,
                    u.display_name,
                    f.dim,
                    f.updated_at
                FROM users u
                LEFT JOIN faceprints f ON f.user_id = u.user_id
                ORDER BY u.user_id
                """
            )

            users = []

            for user_id, display_name, dim, updated_at in cur.fetchall():
                users.append(
                    {
                        "user_id": user_id,
                        "display_name": display_name,
                        "dim": dim,
                        "updated_at": updated_at,
                    }
                )

            return users

    def load_faceprints(self, user_id: str) -> Optional[Dict[str, Any]]:
        user_id = str(user_id)

        with self._lock:
            cur = self._conn.execute(
                """
                SELECT
                    version,
                    features_type,
                    flags,
                    dim,
                    enroll,
                    adapt_nomask,
                    adapt_mask
                FROM faceprints
                WHERE user_id = ?
                """,
                (user_id,),
            )

            row = cur.fetchone()

            if not row:
                return None

            version, features_type, flags, dim, enroll, adapt_nomask, adapt_mask = row

            if dim is None:
                return None

            dim = int(dim)

            def _from_blob(blob):
                if blob is None:
                    return None

                # InsightFace float32 blob must be dim * 4 bytes.
                # If this is old F455 int16 data, reject it.
                if len(blob) != dim * 4:
                    return None

                arr = np.frombuffer(blob, dtype=np.float32).copy()

                if arr.shape[0] != dim:
                    return None

                return arr

            enroll_vec = _from_blob(enroll)

            if enroll_vec is None:
                return None

            adapt_nomask_vec = _from_blob(adapt_nomask)
            adapt_mask_vec = _from_blob(adapt_mask)

            if adapt_nomask_vec is None:
                adapt_nomask_vec = enroll_vec

            if adapt_mask_vec is None:
                adapt_mask_vec = np.zeros(dim, dtype=np.float32)

            return {
                "version": int(version),
                "features_type": int(features_type),
                "flags": int(flags),
                "dim": dim,
                "enroll": enroll_vec,
                "adapt_nomask": adapt_nomask_vec,
                "adapt_mask": adapt_mask_vec,
            }

    def delete_user(self, user_id: str):
        user_id = str(user_id)

        with self._lock, self._conn:
            self._conn.execute(
                """
                DELETE FROM users
                WHERE user_id = ?
                """,
                (user_id,),
            )

        with self._lock:
            self._rebuild_index_from_db()
            self._save_index_to_disk()

    # ---------------------------------------------------------------------
    # HNSW index management
    # ---------------------------------------------------------------------

    def _rebuild_index_from_db(self):
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT user_id, dim, enroll
                FROM faceprints
                """
            )

            rows = cur.fetchall()

            self._labels.clear()
            self._label_by_user.clear()
            self._next_label = 0

            valid_vectors = []

            for user_id, dim, blob in rows:
                if blob is None or dim is None:
                    continue

                dim = int(dim)

                # Only accept float32 InsightFace embeddings.
                # Old F455 int16 blobs are dim * 2 bytes, so we skip them.
                if len(blob) != dim * 4:
                    print(f"[facedb] Skipping old/non-float32 biometric for user {user_id}")
                    continue

                try:
                    vec = np.frombuffer(blob, dtype=np.float32).copy()
                    vec = _as_float32(vec)

                    if vec.shape[0] != dim:
                        continue

                    valid_vectors.append((str(user_id), vec))

                except Exception as e:
                    print(f"[facedb] Failed to load vector for user {user_id}: {e}")

            if not valid_vectors:
                self._index = None
                self._dim = None
                return

            dim = int(valid_vectors[0][1].shape[0])
            self._dim = dim

            data = []
            labels = []

            for user_id, vec in valid_vectors:
                if vec.shape[0] != dim:
                    print(f"[facedb] Skipping user {user_id}: dimension mismatch")
                    continue

                label = self._next_label
                self._next_label += 1

                self._labels[label] = user_id
                self._label_by_user[user_id] = label

                data.append(vec)
                labels.append(label)

            self._index = hnswlib.Index(space="cosine", dim=dim)

            self._index.init_index(
                max_elements=max(16, len(labels) + 16),
                ef_construction=200,
                M=32,
            )

            if labels:
                self._index.add_items(
                    np.vstack(data),
                    np.asarray(labels, dtype=np.int64),
                )

            self._index.set_ef(64)

    def _ensure_index(self, dim: int):
        if self._index is None:
            self._dim = dim
            self._index = hnswlib.Index(space="cosine", dim=dim)
            self._index.init_index(
                max_elements=16,
                ef_construction=200,
                M=32,
            )
            self._index.set_ef(64)
            return

        if self._dim != dim:
            print(
                f"[facedb] Index dimension changed from {self._dim} to {dim}. "
                "Rebuilding index."
            )
            self._rebuild_index_from_db()

            if self._index is None or self._dim != dim:
                self._dim = dim
                self._index = hnswlib.Index(space="cosine", dim=dim)
                self._index.init_index(
                    max_elements=16,
                    ef_construction=200,
                    M=32,
                )
                self._index.set_ef(64)

    def _add_or_update_index(self, user_id: str, vec: np.ndarray):
        user_id = str(user_id)
        vec = _as_float32(vec)
        dim = int(vec.shape[0])

        with self._lock:
            self._ensure_index(dim)

            if user_id in self._label_by_user:
                label = self._label_by_user[user_id]

                try:
                    # hnswlib can update an existing label by adding the same label again.
                    self._index.add_items(
                        vec.reshape(1, -1),
                        np.asarray([label], dtype=np.int64),
                    )
                    return

                except Exception as e:
                    print(f"[facedb] Update existing index item failed. Rebuilding index. Error: {e}")
                    self._rebuild_index_from_db()
                    return

            label = self._next_label
            self._next_label += 1

            self._labels[label] = user_id
            self._label_by_user[user_id] = label

            try:
                self._index.add_items(
                    vec.reshape(1, -1),
                    np.asarray([label], dtype=np.int64),
                )

            except RuntimeError:
                try:
                    current_count = self._index.get_current_count()
                    self._index.resize_index(current_count + 32)
                    self._index.add_items(
                        vec.reshape(1, -1),
                        np.asarray([label], dtype=np.int64),
                    )
                except Exception as e:
                    print(f"[facedb] Failed to add item. Rebuilding index. Error: {e}")
                    self._rebuild_index_from_db()

    def search(self, query_vec: np.ndarray, k: int = 5) -> List[Tuple[str, float]]:
        query_vec = _as_float32(query_vec)
        dim = int(query_vec.shape[0])

        with self._lock:
            if self._index is None:
                return []

            if self._dim != dim:
                return []

            try:
                count = self._index.get_current_count()
            except Exception:
                return []

            if count <= 0:
                return []

            k = max(1, min(int(k), count))

            labels, distances = self._index.knn_query(
                query_vec.reshape(1, -1),
                k=k,
            )

            results = []

            for label, dist in zip(labels[0], distances[0]):
                user_id = self._labels.get(int(label))

                if user_id is None:
                    continue

                results.append((user_id, float(dist)))

            return results

    def close(self):
        try:
            self._conn.close()
        except Exception:
            pass