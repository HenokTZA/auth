"""
InsightFace camera/recognition adapter for the Gym Management app.

This replaces Intel RealSense ID / F455 SDK calls with:
OpenCV VideoCapture -> InsightFace FaceAnalysis -> 512D embedding.
"""

from __future__ import annotations

import os
import time
import logging
from dataclasses import dataclass
from typing import Optional, Tuple, List, Any

import cv2
import numpy as np
from insightface.app import FaceAnalysis

logger = logging.getLogger(__name__)

INSIGHTFACE_MODEL_NAME = os.getenv("INSIGHTFACE_MODEL_NAME", "buffalo_l")
INSIGHTFACE_DET_SIZE = tuple(
    int(x.strip()) for x in os.getenv("INSIGHTFACE_DET_SIZE", "640,640").split(",")[:2]
)
INSIGHTFACE_PROVIDER = os.getenv("INSIGHTFACE_PROVIDER", "CPUExecutionProvider")
INSIGHTFACE_ENROLL_SAMPLES = int(os.getenv("INSIGHTFACE_ENROLL_SAMPLES", "5"))
INSIGHTFACE_ENROLL_TIMEOUT_SEC = float(os.getenv("INSIGHTFACE_ENROLL_TIMEOUT_SEC", "20"))
INSIGHTFACE_CAPTURE_INTERVAL_SEC = float(os.getenv("INSIGHTFACE_CAPTURE_INTERVAL_SEC", "0.25"))
INSIGHTFACE_MIN_FACE_SIZE = int(os.getenv("INSIGHTFACE_MIN_FACE_SIZE", "80"))

INSIGHTFACE_BLOB_VERSION = 100
INSIGHTFACE_FEATURES_TYPE = 1001
INSIGHTFACE_FLAGS = 0


@dataclass
class InsightFacePrints:
    features: np.ndarray
    version: int = INSIGHTFACE_BLOB_VERSION
    features_type: int = INSIGHTFACE_FEATURES_TYPE
    flags: int = INSIGHTFACE_FLAGS


_MODEL: Optional[FaceAnalysis] = None
_MODEL_LOCK = None


def _get_lock():
    global _MODEL_LOCK
    if _MODEL_LOCK is None:
        import threading
        _MODEL_LOCK = threading.RLock()
    return _MODEL_LOCK


def normalize_embedding(embedding: Any) -> np.ndarray:
    vec = np.asarray(embedding, dtype=np.float32).reshape(-1)
    norm = float(np.linalg.norm(vec))
    if norm <= 1e-12:
        return vec
    return vec / norm


def get_model() -> FaceAnalysis:
    global _MODEL
    with _get_lock():
        if _MODEL is None:
            logger.info(
                "[InsightFace] Loading model name=%s provider=%s det_size=%s",
                INSIGHTFACE_MODEL_NAME,
                INSIGHTFACE_PROVIDER,
                INSIGHTFACE_DET_SIZE,
            )
            app = FaceAnalysis(
                name=INSIGHTFACE_MODEL_NAME,
                providers=[INSIGHTFACE_PROVIDER],
            )
            ctx_id = -1 if INSIGHTFACE_PROVIDER == "CPUExecutionProvider" else 0
            app.prepare(ctx_id=ctx_id, det_size=INSIGHTFACE_DET_SIZE)
            _MODEL = app
            logger.info("[InsightFace] Model loaded.")
        return _MODEL


def parse_camera_source(source: Any) -> Any:
    if source is None:
        return 0
    if isinstance(source, int):
        return source
    s = str(source).strip()
    if s.isdigit():
        return int(s)
    return s


def largest_face(faces: List[Any]) -> Optional[Any]:
    if not faces:
        return None
    return max(
        faces,
        key=lambda f: float((f.bbox[2] - f.bbox[0]) * (f.bbox[3] - f.bbox[1])),
    )


def face_size_ok(face: Any, min_size: int = INSIGHTFACE_MIN_FACE_SIZE) -> bool:
    x1, y1, x2, y2 = face.bbox.astype(int)
    return (x2 - x1) >= min_size and (y2 - y1) >= min_size


def jpeg_from_frame(frame: np.ndarray, quality: int = 92) -> Optional[bytes]:
    try:
        ok, enc = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), int(quality)])
        return enc.tobytes() if ok else None
    except Exception:
        return None


class InsightFaceCameraEngine:
    def __init__(self, camera_source: Any = 0, name: str = "camera"):
        self.camera_source = parse_camera_source(camera_source)
        self.name = name
        self.cap: Optional[cv2.VideoCapture] = None
        self.app = get_model()

        self.width = int(os.getenv("INSIGHTFACE_CAMERA_WIDTH", "1280"))
        self.height = int(os.getenv("INSIGHTFACE_CAMERA_HEIGHT", "720"))
        self.fps = int(os.getenv("INSIGHTFACE_CAMERA_FPS", "15"))

    def open(self) -> bool:
        if self.cap is not None and self.cap.isOpened():
            return True

        logger.info("[%s] Opening OpenCV camera source=%r", self.name, self.camera_source)
        cap = cv2.VideoCapture(self.camera_source)

        try:
            cap.set(cv2.CAP_PROP_FRAME_WIDTH, self.width)
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self.height)
            cap.set(cv2.CAP_PROP_FPS, self.fps)
        except Exception:
            pass

        if not cap.isOpened():
            logger.error("[%s] Could not open camera source=%r", self.name, self.camera_source)
            self.cap = None
            return False

        self.cap = cap

        for _ in range(5):
            self.cap.read()
            time.sleep(0.03)

        return True

    def close(self):
        try:
            if self.cap is not None:
                self.cap.release()
        finally:
            self.cap = None

    def read_frame(self) -> Optional[np.ndarray]:
        if not self.open():
            return None

        ok, frame = self.cap.read()
        if not ok or frame is None:
            return None

        return frame

    def detect(self, frame: np.ndarray) -> List[Any]:
        return self.app.get(frame)

    def capture_enrollment(
        self,
        samples_required: int = INSIGHTFACE_ENROLL_SAMPLES,
        timeout_sec: float = INSIGHTFACE_ENROLL_TIMEOUT_SEC,
    ) -> Tuple[Optional[InsightFacePrints], Optional[bytes]]:

        embeddings: List[np.ndarray] = []
        profile_jpeg: Optional[bytes] = None
        deadline = time.time() + float(timeout_sec)
        last_capture = 0.0

        while time.time() < deadline:
            frame = self.read_frame()
            if frame is None:
                time.sleep(0.1)
                continue

            faces = self.detect(frame)
            face = largest_face(faces)

            if face is None or not face_size_ok(face):
                time.sleep(0.05)
                continue

            now = time.time()
            if now - last_capture < INSIGHTFACE_CAPTURE_INTERVAL_SEC:
                time.sleep(0.02)
                continue

            last_capture = now

            emb = normalize_embedding(face.embedding)
            embeddings.append(emb)

            if profile_jpeg is None:
                profile_jpeg = jpeg_from_frame(frame)

            logger.info(
                "[%s] Enrollment sample %d/%d captured",
                self.name,
                len(embeddings),
                samples_required,
            )

            if len(embeddings) >= samples_required:
                avg = normalize_embedding(np.mean(np.vstack(embeddings), axis=0))
                return InsightFacePrints(features=avg), profile_jpeg

        return None, profile_jpeg

    def capture_auth_embedding(self) -> Tuple[Optional[np.ndarray], Optional[np.ndarray]]:
        frame = self.read_frame()
        if frame is None:
            return None, None

        faces = self.detect(frame)
        face = largest_face(faces)

        if face is None or not face_size_ok(face):
            return None, frame

        return normalize_embedding(face.embedding), frame