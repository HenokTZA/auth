import aiohttp
import os
import logging
from typing import Optional, Dict, Any, List
from datetime import datetime
import requests
import json
import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict, deque
import threading

from config import API_BASE

logger = logging.getLogger(__name__)
API_CONNECT_TIMEOUT_SEC = float(os.getenv("API_CONNECT_TIMEOUT_SEC", "0.4"))

class SyncService:
    def __init__(self, api_base: str = API_BASE):
        self.api_base = api_base.rstrip("/")

        # Pending local attendance IDs waiting for WS *.processed
        # key = (member_id_str, event_type) -> deque([local_record_id, ...])
        self._pending_attendance = defaultdict(deque)
        self._pending_lock = threading.Lock()

    # ---------------------------
    # Helpers (for pending attendance)
    # ---------------------------

    def _pending_key(self, member_id: str, event_type: str):
        return (str(member_id), str(event_type))

    def _push_pending(self, member_id: str, event_type: str, local_id: int):
        key = self._pending_key(member_id, event_type)
        with self._pending_lock:
            self._pending_attendance[key].append(int(local_id))
            return len(self._pending_attendance[key])

    def pop_pending_attendance(self, member_id: str, event_type: str):
        key = self._pending_key(member_id, event_type)
        with self._pending_lock:
            q = self._pending_attendance.get(key)
            if not q:
                return None
            rid = q.popleft()
            if not q:
                self._pending_attendance.pop(key, None)
            return rid

    # ---------------------------
    # Helpers (private)
    # ---------------------------
    """
    def _new_update_url(self) -> str:
        return f"{self.api_base}/api/v1/gateway/biometrics/update-member"
    """

    def _new_update_url(self) -> str:
        # New Update Biometrics API: /update
        return f"{self.api_base}/api/v1/gateway/biometrics/update"


    @staticmethod
    def _build_new_payload(members: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Build the new update payload. Ensures 'profile_picture' is present (None if not provided).
        Expected item: {"member_id": ..., "biometric_data": ..., ["profile_picture": ...]}
        """
        normalized = []
        for m in members:
            normalized.append({
                "member_id": m["member_id"],
                "biometric_data": m["biometric_data"],
                "profile_picture": m.get("profile_picture", None),
            })
        return {"members": normalized}

    @staticmethod
    def _safe_json_from_aiohttp(resp) -> Dict[str, Any]:
        # aiohttp response to dict safely
        try:
            # caller must await this; kept here for clarity
            pass
        except Exception:
            return {}

    @staticmethod
    def _ensure_microseconds_z(ts) -> str:
        """
        Normalize timestamps to: YYYY-MM-DDTHH:MM:SS.ffffffZ
        Handles inputs like:
          - 2026-01-09T12:52:00Z
          - 2026-01-09T12:52:00.1Z
          - 2026-01-09 12:52:00
        """
        if ts is None:
            return datetime.utcnow().isoformat(timespec="microseconds") + "Z"

        s = str(ts).strip()
        if not s:
            return datetime.utcnow().isoformat(timespec="microseconds") + "Z"

        # common DB format: "YYYY-MM-DD HH:MM:SS"
        if " " in s and "T" not in s:
            s = s.replace(" ", "T", 1)

        # convert +00:00 to Z if it exists
        if s.endswith("+00:00"):
            s = s[:-6] + "Z"

        # ensure it ends with Z
        if not s.endswith("Z"):
            s = s + "Z"

        core = s[:-1]  # remove trailing Z

        # ensure microseconds exist and are 6 digits
        if "." in core:
            base, frac = core.split(".", 1)
            frac = (frac + "000000")[:6]
            return f"{base}.{frac}Z"
        else:
            return f"{core}.000000Z"

    # ---------------------------
    # Existing methods (unchanged)
    # ---------------------------
    async def get_bearer_token(self, device_id: str, timeout: int = 30) -> Optional[str]:
        url = f"{self.api_base}/api/v1/gateway/biometrics/getAccessToken"
        payload = {"device_id": device_id}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=timeout) as resp:
                    if resp.status != 200:
                        logger.error(f"getAccessToken failed: HTTP {resp.status}")
                        return None
                    data = await resp.json()
                    token = data.get("bearer_token")
                    if not token:
                        logger.error(f"No bearer_token in response: {data}")
                        return None
                    return token
        except Exception as e:
            logger.error(f"get_bearer_token error: {e}")
            return None

    async def full_sync(self, bearer_token: str) -> Optional[Dict[str, Any]]:
        url = f"{self.api_base}/api/v1/gateway/biometrics/full-sync"
        headers = {"Authorization": f"Bearer {bearer_token}"}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, timeout=60) as resp:
                    if resp.status != 200:
                        logger.error(f"full_sync failed: HTTP {resp.status}")
                        response_text = await resp.text()
                        logger.error(f"Response: {response_text}")
                        return None

                    data = await resp.json()
                    logger.info(f"Full sync response: {len(data.get('members', []))} members received")
                    return data
        except Exception as e:
            logger.error(f"full_sync error: {e}")
            return None

    def full_sync_sync(self, bearer_token: str) -> Optional[Dict[str, Any]]:
        url = f"{self.api_base}/api/v1/gateway/biometrics/full-sync"
        headers = {"Authorization": f"Bearer {bearer_token}"}

        try:
            import requests
            response = requests.post(url, headers=headers, timeout=60)
            if response.status_code != 200:
                logger.error(f"full_sync_sync failed: HTTP {response.status_code}")
                logger.error(f"Response: {response.text}")
                return None

            data = response.json()
            logger.info(f"Full sync response: {len(data.get('members', []))} members received")
            return data
        except Exception as e:
            logger.error(f"full_sync_sync error: {e}")
            return None


    def full_sync_all_members_sync(
            self,
            bearer_token: str,
            per_page: int = 300,
            max_workers: int = 4,
        ) -> List[Dict[str, Any]]:
        """
        Fetch ALL members using the /full-sync endpoint with pagination.
        Uses per_page and runs pages 2..N in parallel for speed.

        Returns a flat list of member dicts.

        NOTE: New API returns records under "data", with a fallback to "members"
        for backward compatibility.
        """
        import requests

        base_url = f"{self.api_base}/api/v1/gateway/biometrics/full-sync"
        headers = {"Authorization": f"Bearer {bearer_token}"}

        all_members: List[Dict[str, Any]] = []

        # ----------------------------------------------------
        # 1) First request: page=1, per_page=per_page
        #    - get first chunk
        #    - read meta.last_page / meta.total
        # ----------------------------------------------------
        first_url = f"{base_url}?page=1&per_page={per_page}"
        logger.info(f"[SYNC DEBUG] Fetching page 1 from {first_url} ...")

        try:
            resp = requests.post(first_url, headers=headers, timeout=60)
        except Exception as e:
            logger.error(f"[SYNC DEBUG] Error fetching page 1: {e}")
            return []

        if resp.status_code != 200:
            logger.error(f"[SYNC DEBUG] Page 1 failed: HTTP {resp.status_code}")
            logger.error(f"[SYNC DEBUG] Response: {resp.text[:500]}")
            return []

        try:
            data = resp.json()
        except Exception as e:
            logger.error(f"[SYNC DEBUG] JSON decode error on page 1: {e}")
            logger.error(f"[SYNC DEBUG] Body (first 500 chars): {resp.text[:500]}")
            return []

        # NEW: API returns list under "data"; keep "members" as fallback
        members_page_1 = data.get("data") or data.get("members") or []
        meta = data.get("meta") or {}

        last_page = int(meta.get("last_page", 1))
        total = int(meta.get("total", len(members_page_1)))

        all_members.extend(members_page_1)

        logger.info(
            f"[SYNC DEBUG] Page 1 -> {len(members_page_1)} members, "
            f"meta: total={total}, last_page={last_page}, per_page={per_page}"
        )

        # If there is only one page, we are already done
        if last_page <= 1:
            logger.info("[SYNC DEBUG] last_page <= 1, no extra pages to fetch.")
            return all_members

        # ----------------------------------------------------
        # 2) Fetch pages 2..last_page in PARALLEL
        # ----------------------------------------------------
        def fetch_page(page: int) -> List[Dict[str, Any]]:
            page_url = f"{base_url}?page={page}&per_page={per_page}"
            try:
                logger.info(f"[SYNC DEBUG] Fetching page {page} from {page_url} ...")
                r = requests.post(page_url, headers=headers, timeout=60)
                if r.status_code != 200:
                    logger.error(f"[SYNC DEBUG] Page {page} failed: HTTP {r.status_code}")
                    logger.error(f"[SYNC DEBUG] Response: {r.text[:500]}")
                    return []
                try:
                    d = r.json()
                except Exception as ex:
                    logger.error(f"[SYNC DEBUG] JSON decode error on page {page}: {ex}")
                    logger.error(f"[SYNC DEBUG] Body (first 500 chars): {r.text[:500]}")
                    return []
                # NEW: same "data" / "members" fallback here
                m = d.get("data") or d.get("members") or []
                logger.info(f"[SYNC DEBUG] Page {page} -> {len(m)} members")
                return m
            except Exception as ex:
                logger.error(f"[SYNC DEBUG] Exception fetching page {page}: {ex}")
                return []

        pages = list(range(2, last_page + 1))
        logger.info(
            f"[SYNC DEBUG] Fetching remaining pages in parallel: {pages} "
            f"(max_workers={max_workers})"
        )

        # ThreadPoolExecutor for parallel HTTP requests
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_page = {executor.submit(fetch_page, p): p for p in pages}

            for future in as_completed(future_to_page):
                page = future_to_page[future]
                try:
                    page_members = future.result()
                    all_members.extend(page_members)
                except Exception as ex:
                    logger.error(f"[SYNC DEBUG] Future for page {page} raised: {ex}")

        logger.info(
            f"[SYNC DEBUG] Finished fetching all pages. "
            f"Total members collected: {len(all_members)} (meta.total={total})"
        )

        return all_members


    async def incremental_sync(self, bearer_token: str) -> Optional[Dict[str, Any]]:
        url = f"{self.api_base}/api/v1/gateway/biometrics/incremental-sync"
        headers = {"Authorization": f"Bearer {bearer_token}"}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, timeout=30) as resp:
                    print("incremental_sync done!")
                    if resp.status != 200:
                        logger.error(f"incremental_sync failed: HTTP {resp.status}")
                        return None
                    return await resp.json()
        except Exception as e:
            logger.error(f"incremental_sync error: {e}")
            return None

    def incremental_sync_sync(self, bearer_token: str) -> Optional[Dict[str, Any]]:
        """
        Synchronous variant of incremental-sync.
        Right now we use it to:
          - tell the server we did an incremental sync
          - get 'success' / 'message' flags

        NOTE: We still fetch members via full_sync_all_members_sync() below.
        If we ever want a *true* incremental member list, we can add a
        separate pagination helper here.
        """
        url = f"{self.api_base}/api/v1/gateway/biometrics/incremental-sync"
        headers = {"Authorization": f"Bearer {bearer_token}"}

        try:
            import requests
            resp = requests.post(url, headers=headers, timeout=30)
            if resp.status_code != 200:
                logger.error(f"incremental_sync_sync failed: HTTP {resp.status_code}")
                logger.error(f"Response: {resp.text}")
                return None

            data = resp.json()
            logger.info(
                f"Incremental sync response: success={data.get('success')} "
                f"message={data.get('message')}"
            )
            return data
        except Exception as e:
            logger.error(f"incremental_sync_sync error: {e}")
            return None

    # ---------------------------
    # UPDATED: permanent new update endpoint + new payload
    # ---------------------------

    async def update_member_biometric(self, member_id: str, biometric_data: str, bearer_token: str) -> bool:

        url = self._new_update_url()
        headers = {"Authorization": f"Bearer {bearer_token}"}
        payload = self._build_new_payload([{"member_id": member_id, "biometric_data": biometric_data}])

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload, timeout=30) as resp:
                    if resp.status == 200:
                        logger.info(f"Successfully updated biometric for member {member_id} (update-member)")
                        return True
                    logger.error(f"update_member_biometric failed: HTTP {resp.status}")
                    txt = await resp.text()
                    logger.error(f"Response: {txt}")
                    return False
        except Exception as e:
            logger.error(f"update_member_biometric error: {e}")
            return False


    def update_member_biometric_sync(
        self,
        member_id: str,
        biometric_data: str,
        bearer_token: str,
        profile_image_bytes: Optional[bytes] = None,
        is_staff: bool = False,      # 👈 NEW
    ) -> bool:
        """
        Push a single biometric update to /api/v1/gateway/biometrics/update.

        Members (is_staff == False) are sent in the "members" array:
            members[0][member_id]
            members[0][biometric_data]
            members[0][profile_picture] (optional)

        Staff (is_staff == True) are sent in the "users" array:
            users[0][id]
            users[0][biometric_data]
            users[0][profile_picture]   (optional)
        """

        url = self._new_update_url()   # should be .../biometrics/update
        headers = {"Authorization": f"Bearer {bearer_token}"}

        data = {}
        files = {}

        if is_staff or is_staff == 1:
            # 👇 Staff payload
            data = {
                "users[0][id]": str(member_id),
                "users[0][biometric_data]": biometric_data,
            }
            if profile_image_bytes is not None:
                files["users[0][profile_picture]"] = (
                    "profile.jpg",
                    profile_image_bytes,
                    "image/jpeg",
                )
        else:
            # 👇 Member payload
            data = {
                "members[0][member_id]": str(member_id),
                "members[0][biometric_data]": biometric_data,
            }
            if profile_image_bytes is not None:
                files["members[0][profile_picture]"] = (
                    "profile.jpg",
                    profile_image_bytes,
                    "image/jpeg",
                )

        logger.info(
            f"[BIOMETRIC SYNC] POST {url} "
            f"member_id={member_id} "
            f"is_staff={is_staff} "
            f"biometric_len={len(biometric_data)} "
            f"photo={'yes' if profile_image_bytes else 'no'}"
        )
        logger.debug(f"[BIOMETRIC SYNC] biometric_data prefix={biometric_data[:120]}")

        try:
            import requests

            resp = requests.post(
                url,
                headers=headers,
                data=data,
                files=files if files else None,
                timeout=30,
            )
            if resp.status_code == 200:
                logger.info(
                    f"Successfully updated biometric for "
                    f"{'staff' if is_staff else 'member'} {member_id}"
                )
                return True

            logger.error(
                f"update_member_biometric_sync failed: HTTP {resp.status_code}"
            )
            logger.error(f"Response: {resp.text}")
            return False
        except Exception as e:
            logger.error(f"update_member_biometric_sync error: {e}")
            return False


    # ---------------------------
    # NEW: Immediate (blocking) attendance sender for post-auth push
    # ---------------------------

    def send_attendance_event_sync(
        self,
        member_id: str,
        event_type: str,
        bearer_token: str,
        branch_id: int = None,
        device_id: str = None,
        status: str = "success",
        is_staff: bool = False,
    ) -> Dict[str, Any]:
        """
        Blocking/immediate sender for checkin/checkout right after face auth.

        If is_staff == False:
          - /checkin   with member_id
          - /checkout with member_id

        If is_staff == True:
          - /staff-checkin   with user_id
          - /staff-checkout  with user_id

        Returns dict with:
        - success: bool
        - queued: bool
        - processed: bool
        - status_code: int
        - message: str
        """
        # Pick endpoint based on event type + is_staff
        if is_staff:
            if event_type == "checkin":
                url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkin"
            elif event_type == "checkout":
                url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkout"
            else:
                logger.error(f"Invalid event type: {event_type}")
                return {
                    "success": False,
                    "queued": False,
                    "processed": False,
                    "status_code": 0,
                    "message": "Invalid event type",
                }
        else:
            if event_type == "checkin":
                url = f"{self.api_base}/api/v1/gateway/biometrics/checkin"
            elif event_type == "checkout":
                url = f"{self.api_base}/api/v1/gateway/biometrics/checkout"
            else:
                logger.error(f"Invalid event type: {event_type}")
                return {
                    "success": False,
                    "queued": False,
                    "processed": False,
                    "status_code": 0,
                    "message": "Invalid event type",
                }

        headers = {"Authorization": f"Bearer {bearer_token}"}
        now = datetime.utcnow().isoformat() + "Z"

        try:
            import requests

            # Decide field name: member_id vs user_id
            remote_id = int(member_id) if str(member_id).isdigit() else member_id
            id_key = "user_id" if is_staff else "member_id"


            if not is_staff:
                payload = {
                    id_key: remote_id,
                    "biometric_data": None,
                    "metadata": {
                        "synced_at": now,
                        "event_type": event_type,
                        "status": status,
                        "branch_id": branch_id,
                        "device_id": device_id,
                        "is_staff": False,
                    },
                }
            else:
                payload = {
                    id_key: remote_id,
                    "biometric_data": None,
                    "reason": None,
                    "device_type": "auth",
                    "metadata": {
                        "synced_at": now,
                        "event_type": event_type,
                        "status": status,
                        "branch_id": branch_id,
                        "device_id": device_id,
                        "is_staff": True,
                    },
                }


            """
            payload = {
                id_key: remote_id,
                "branch_id": branch_id,
                "biometric_data": None,
                "time": now,
                "type": event_type,
                "status": status,
                "device_id": device_id,
                "metadata": {
                    "synced_at": now,
                    "is_staff": is_staff,
                },
            }
            """

            resp = requests.post(url, headers=headers, json=payload, timeout=30)

            # Safe JSON parse
            data: Dict[str, Any] = {}
            try:
                if resp.headers.get("content-type", "").startswith("application/json"):
                    data = resp.json()
            except Exception:
                data = {}

            if resp.status_code == 202 and data.get("success") is True and data.get("queued") is True:
                logger.info(
                    f"✅ {event_type} queued (202) for "
                    f"{'staff' if is_staff else 'member'} {member_id}; awaiting WS .processed event."
                )
                return {
                    "success": True,
                    "queued": True,
                    "processed": False,
                    "status_code": 202,
                    "message": "Queued - awaiting WebSocket confirmation",
                }

            if resp.status_code == 200 and data.get("success") is True:
                logger.info(
                    f"✅ {event_type} processed immediately (200) for "
                    f"{'staff' if is_staff else 'member'} {member_id}."
                )
                return {
                    "success": True,
                    "queued": False,
                    "processed": True,
                    "status_code": 200,
                    "message": "Processed immediately",
                }

            if resp.status_code == 422:
                logger.error(
                    f"❌ {event_type} validation error (422) for "
                    f"{'staff' if is_staff else 'member'} {member_id}: {resp.text}"
                )
                return {
                    "success": False,
                    "queued": False,
                    "processed": False,
                    "status_code": 422,
                    "message": f"Validation error: {resp.text}",
                }

            if resp.status_code == 404:
                logger.error(
                    f"❌ {event_type} not found (404) for "
                    f"{'staff' if is_staff else 'member'} {member_id}: {resp.text}"
                )
                return {
                    "success": False,
                    "queued": False,
                    "processed": False,
                    "status_code": 404,
                    "message": f"Not found: {resp.text}",
                }

            if resp.status_code >= 500:
                logger.error(
                    f"❌ {event_type} server error ({resp.status_code}) for "
                    f"{'staff' if is_staff else 'member'} {member_id}: {resp.text}"
                )
                return {
                    "success": False,
                    "queued": False,
                    "processed": False,
                    "status_code": resp.status_code,
                    "message": f"Server error: {resp.text}",
                }

            logger.error(
                f"❌ {event_type} unexpected response ({resp.status_code}) for "
                f"{'staff' if is_staff else 'member'} {member_id}: {resp.text}"
            )
            return {
                "success": False,
                "queued": False,
                "processed": False,
                "status_code": resp.status_code,
                "message": f"Unexpected response: {resp.text}",
            }

        except Exception as e:
            logger.error(
                f"❌ Immediate {event_type} error for "
                f"{'staff' if is_staff else 'member'} {member_id}: {e}"
            )
            return {
                "success": False,
                "queued": False,
                "processed": False,
                "status_code": 0,
                "message": f"Exception: {str(e)}",
            }


    # ---------------------------
    # Attendance (UPDATED behavior)
    # ---------------------------

    async def send_attendance_event(
        self,
        member_id: str,
        event_type: str,
        biometric_data: str,
        bearer_token: str,
        is_staff: bool = False,
    ) -> bool:
        """
        Async variant. Keeps signature compatible (new param has default).

        If is_staff == False:
          - /checkin   with member_id
          - /checkout with member_id

        If is_staff == True:
          - /staff-checkin   with user_id
          - /staff-checkout  with user_id
        """
        # Pick endpoint
        if is_staff:
            if event_type == "checkin":
                url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkin"
            elif event_type == "checkout":
                url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkout"
            else:
                logger.error(f"Invalid event type: {event_type}")
                return False
        else:
            if event_type == "checkin":
                url = f"{self.api_base}/api/v1/gateway/biometrics/checkin"
            elif event_type == "checkout":
                url = f"{self.api_base}/api/v1/gateway/biometrics/checkout"
            else:
                logger.error(f"Invalid event type: {event_type}")
                return False

        headers = {"Authorization": f"Bearer {bearer_token}"}
        now = datetime.utcnow().isoformat() + "Z"

        remote_id = int(member_id) if str(member_id).isdigit() else member_id
        id_key = "user_id" if is_staff else "member_id"

        if not is_staff:
            payload = {
                "member_id": remote_id,
                "biometric_data": biometric_data,
                "metadata": {
                    "synced_at": now,   # event time (online, so now)
                    "is_staff": False,
                },
            }
        else:
            payload = {
                id_key: remote_id,
                "biometric_data": biometric_data,
                "reason": None,
                "device_type": "auth",
                "metadata": {
                    "synced_at": now,
                    "event_type": event_type,
                    "is_staff": is_staff,
                },
            }

        """
        else:
            # keep staff unchanged for now
            payload = {
                id_key: remote_id,
                "biometric_data": biometric_data,
                "time": now,
                "metadata": {
                    "is_staff": is_staff,
                },
            }
        """

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload, timeout=30) as resp:
                    data: Dict[str, Any] = {}
                    try:
                        if resp.headers.get("content-type", "").startswith("application/json"):
                            data = await resp.json()
                    except Exception:
                        data = {}

                    if resp.status == 202 and data.get("success") is True and data.get("queued") is True:
                        logger.info(
                            f"{event_type} queued (202) for "
                            f"{'staff' if is_staff else 'member'} {member_id}; awaiting WS processed."
                        )
                        return True

                    if resp.status == 200 and data.get("success") is True:
                        logger.warning(
                            f"{event_type} returned 200 for "
                            f"{'staff' if is_staff else 'member'} {member_id} (unexpected). Treating as success."
                        )
                        return True

                    if resp.status == 422:
                        txt = await resp.text()
                        logger.error(
                            f"{event_type} validation error (422) for "
                            f"{'staff' if is_staff else 'member'} {member_id}: {txt}"
                        )
                        return False

                    if resp.status == 404:
                        txt = await resp.text()
                        logger.error(
                            f"{event_type} not found (404) for "
                            f"{'staff' if is_staff else 'member'} {member_id}: {txt}"
                        )
                        return False

                    if resp.status >= 500:
                        txt = await resp.text()
                        logger.error(
                            f"{event_type} server error ({resp.status}) for "
                            f"{'staff' if is_staff else 'member'} {member_id}: {txt}"
                        )
                        return False

                    txt = await resp.text()
                    logger.error(
                        f"{event_type} unexpected response ({resp.status}) for "
                        f"{'staff' if is_staff else 'member'} {member_id}: {txt}"
                    )
                    return False

        except Exception as e:
            logger.error(f"send_attendance_event error: {e}")
            return False

    def send_attendance_sync(
        self,
        bearer_token: str,
        attendance_records: List[Dict[str, Any]],
        branch_id: int = None,
        device_id: str = None
    ) -> Optional[Dict[str, Any]]:
        """
        Sync attendance records to the server with proper payload format.

        For each record:
          - If record['is_staff'] is truthy:
              /staff-checkin   with user_id
              /staff-checkout  with user_id
          - Else:
              /checkin         with member_id
              /checkout        with member_id

        Status handling:
          - 202 + success:true + queued:true -> accepted; DON'T mark synced here (WS will mark on *.processed)
          - 200 + success:true                -> processed; mark synced immediately
          - 422 / 404                         -> terminal error; don't retry (counted)
          - 500 / others                      -> retry later; leave unsynced (counted as failed)
        """
        headers = {"Authorization": f"Bearer {bearer_token}"}

        try:
            import requests
            synced_ids: List[int] = []
            failed_count = 0
            queued_count = 0
            terminal_count = 0  # 422/404

            for record in attendance_records:
                event_type = record["event_type"]
                is_staff = bool(record.get("is_staff", False))

                # Pick endpoint
                if is_staff:
                    if event_type == "checkin":
                        endpoint_url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkin"
                    elif event_type == "checkout":
                        endpoint_url = f"{self.api_base}/api/v1/gateway/biometrics/staff-checkout"
                    else:
                        logger.error(f"Unknown event_type '{event_type}' for staff record {record['id']}")
                        failed_count += 1
                        continue
                else:
                    # Keep old behavior for members
                    if event_type not in ("checkin", "checkout"):
                        logger.error(f"Unknown event_type '{event_type}' for member record {record['id']}")
                        failed_count += 1
                        continue
                    endpoint_url = f"{self.api_base}/api/v1/gateway/biometrics/{event_type}"

                # Decide id field
                remote_id = int(record["member_id"]) if str(record["member_id"]).isdigit() else record["member_id"]
                id_key = "user_id" if is_staff else "member_id"
                
                # event time when attendance actually happened (stored locally)
                event_ts = self._ensure_microseconds_z(record.get("timestamp"))

                if not is_staff:
                    # MEMBERS: /checkin and /checkout expect member_id, biometric_data, metadata
                    payload = {
                        "member_id": remote_id,
                        "biometric_data": None,
                        "metadata": {
                            # IMPORTANT: server will use this as the attendance timestamp
                            "synced_at": event_ts,

                            # keep the extra info here (backend said metadata can contain extra keys)
                            "event_type": event_type,
                            "status": record.get("status"),
                            "branch_id": branch_id,
                            "device_id": device_id or record.get("device_id", "unknown"),
                            "auto_checkout": record.get("auto_checkout", False),
                            "is_staff": False,
                        },
                    }

                else:
                    # STAFF: /staff-checkin and /staff-checkout expect
                    # user_id, biometric_data, reason, metadata, device_type.
                    payload = {
                        id_key: remote_id,
                        "biometric_data": None,
                        "reason": None,
                        "device_type": "auth",
                        "metadata": {
                            "auto_checkout": record.get("auto_checkout", False),
                            "event_ts": event_ts,
                            "event_type": event_type,
                            "status": record["status"],
                            "branch_id": branch_id,
                            "device_id": device_id or record.get("device_id", "unknown"),
                            "synced_at": datetime.utcnow().isoformat() + "Z",
                            "is_staff": is_staff,
                        },
                    }

                """
                else:
                    # STAFF: leave as-is for now (since we're not changing staff endpoints yet)
                    payload = {
                        id_key: remote_id,
                        "branch_id": branch_id,
                        "biometric_data": None,
                        "time": event_ts,
                        "type": event_type,
                        "status": record["status"],
                        "device_id": device_id or record.get("device_id", "unknown"),
                        "metadata": {
                            "auto_checkout": record.get("auto_checkout", False),
                            "synced_at": datetime.utcnow().isoformat() + "Z",
                            "is_staff": is_staff,
                        },
                    }
                """
                try:
                    #logger.info(
                    #    f"[Attendance Sync] sending local_id={record['id']} member={record['member_id']} "
                    #    f"event={event_type} local_time={record['timestamp']} now_utc={datetime.utcnow().isoformat()}Z"
                    #)
                    logger.info(
                        f"[Missing Attendance Sync] local_id={record.get('id')} local_ts={record.get('timestamp')} "
                        f"event_ts={event_ts} metadata_synced_at={payload.get('metadata', {}).get('synced_at')}"
                    )

                    response = requests.post(endpoint_url, headers=headers, json=payload, timeout=30)

                    data: Dict[str, Any] = {}
                    try:
                        if response.headers.get("content-type", "").startswith("application/json"):
                            data = response.json()
                    except Exception:
                        data = {}

                    # Status handling
                    if response.status_code == 202 and data.get("success") is True and data.get("queued") is True:
                        queued_count += 1

                        rid = record.get("id")
                        if rid is not None:
                            synced_ids.append(rid)

                        logger.info(
                            f"Acked (queued) {event_type} for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']} (202). "
                            f"Marking local record synced (id={rid})."
                        )

                        

                    elif response.status_code == 200 and data.get("success") is True:
                        synced_ids.append(record["id"])
                        logger.warning(
                            f"{event_type} returned 200 for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']} (unexpected). Marked synced."
                        )

                    elif response.status_code == 422:
                        terminal_count += 1
                        logger.error(
                            f"{event_type} validation error (422) for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']}: {response.text}"
                        )

                    elif response.status_code == 404:
                        terminal_count += 1
                        logger.error(
                            f"{event_type} not found (404) for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']}: {response.text}"
                        )

                    elif response.status_code >= 500:
                        failed_count += 1
                        logger.error(
                            f"{event_type} server error ({response.status_code}) for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']}: {response.text}"
                        )

                    else:
                        failed_count += 1
                        logger.error(
                            f"{event_type} unexpected ({response.status_code}) for "
                            f"{'staff' if is_staff else 'member'} {record['member_id']}: {response.text}"
                        )

                except Exception as e:
                    logger.error(f"Error syncing record {record['id']}: {e}")
                    failed_count += 1

            return {
                "success": True,
                "synced_count": len(synced_ids),
                "queued_count": queued_count,
                "terminal_count": terminal_count,
                "failed_count": failed_count,
                "synced_ids": synced_ids,
            }

        except Exception as e:
            logger.error(f"send_attendance_sync error: {e}")
            return None

    def status_check_sync_(
        self,
        member_id: str,
        bearer_token: str,
        is_staff: bool = False,
        timeout: float = 2.5,
    ) -> Dict[str, Any]:
        """
        Check whether a member (or staff) should have access.

        Endpoint:
          POST /api/v1/gateway/biometrics/status-check
          Headers: Authorization: Bearer <token>
          Payload: { member_id: <id> }  (some deployments may accept user_id for staff)

        Returns a dict with:
          - success: bool
          - status: Optional[str]          # only present on success (or if server returned it)
          - http_status: Optional[int]
          - should_fallback: bool          # True only for 5xx or network/timeout errors
          - id_key: str                    # which id field was used (member_id or user_id)
          - body / error: debugging info
        """
        url = f"{self.api_base}/api/v1/gateway/biometrics/status-check"
        headers = {
            "Authorization": f"Bearer {bearer_token}",
            "Content-Type": "application/json",
        }

        def _normalize_id(v: str) -> Any:
            try:
                return int(v) if str(v).isdigit() else v
            except Exception:
                return v

        def _extract_status(body: Any) -> Optional[str]:
            if isinstance(body, dict):
                s = body.get("status")
                return str(s).strip().lower() if s is not None else None
            return None

        # Pick id field (best effort)
        id_key = "user_id" if is_staff else "member_id"
        payload = {id_key: _normalize_id(member_id)}

        # Requests timeout: (connect, read)
        #req_timeout = (1.0, float(timeout)) if isinstance(timeout, (int, float)) else timeout
        req_timeout = (API_CONNECT_TIMEOUT_SEC, float(timeout)) if isinstance(timeout, (int, float)) else timeout

        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=req_timeout)
            logger.info(
                f"[status-check] POST {url} payload={payload} -> http={resp.status_code}"
            )


            # Try parse JSON (even on non-200, for richer debug)
            body: Any
            try:
                body = resp.json()
            except Exception:
                body = {"raw": resp.text}
            
            logger.info(f"[status-check] response body={body}")

            # Success
            if 200 <= resp.status_code < 300:
                status = _extract_status(body) or "unknown"
                return {
                    "success": True,
                    "status": status,
                    "http_status": resp.status_code,
                    "should_fallback": False,
                    "id_key": id_key,
                    "body": body,
                }

            # If we tried member_id but this server expects user_id for staff, retry once
            if resp.status_code == 422 and id_key == "member_id":
                raw = (resp.text or "").lower()
                if "user_id" in raw or "user id" in raw:
                    alt_id_key = "user_id"
                    alt_payload = {alt_id_key: _normalize_id(member_id)}
                    alt_resp = requests.post(url, headers=headers, json=alt_payload, timeout=req_timeout)
                    try:
                        alt_body = alt_resp.json()
                    except Exception:
                        alt_body = {"raw": alt_resp.text}

                    if 200 <= alt_resp.status_code < 300:
                        status = _extract_status(alt_body) or "unknown"
                        return {
                            "success": True,
                            "status": status,
                            "http_status": alt_resp.status_code,
                            "should_fallback": False,
                            "id_key": alt_id_key,
                            "body": alt_body,
                        }

                    # Decide fallback based on alt response
                    return {
                        "success": False,
                        "status": _extract_status(alt_body),
                        "http_status": alt_resp.status_code,
                        "should_fallback": 500 <= alt_resp.status_code < 600,
                        "id_key": alt_id_key,
                        "body": alt_body,
                    }

            # Non-2xx handling
            return {
                "success": False,
                "status": _extract_status(body),
                "http_status": resp.status_code,
                "should_fallback": 500 <= resp.status_code < 600,
                "id_key": id_key,
                "body": body,
            }

        except requests.RequestException as e:
            # Network / timeout errors: allow fallback
            logger.warning(f"[status-check] Network/timeout error calling {url}: {e}")
            return {
                "success": False,
                "error": str(e),
                "http_status": None,
                "should_fallback": True,
                "id_key": id_key,
            }


    def status_check_sync(
        self,
        member_id: str,
        bearer_token: str,
        is_staff: bool = False,
        timeout: float = 2.5,
    ) -> Dict[str, Any]:
        """
        Check whether a member should have access (server as source of truth).

        Contract (preferred):
        POST /api/v1/gateway/biometrics/status-check
        Authorization: Bearer <token>
        Payload: { member_id: <id> }
        Response: { status: "active" }

        Rules:
        - Use server response when reachable.
        - Fallback to local DB ONLY on 5xx or network/timeout/unreachable (and Cloudflare challenge).
        - NO fallback on 4xx (deny).
        - If server returns HTML/non-JSON:
            - If Cloudflare challenge -> treat as "offline/unusable" => fallback allowed
            - Otherwise -> treat as denial/no fallback (usually auth redirect/login)
        """

        url = f"{self.api_base}/api/v1/gateway/biometrics/status-check"
        headers = {
            "Authorization": f"Bearer {bearer_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        def _normalize_id(v: str) -> Any:
            try:
                s = str(v).strip()
                return int(s) if s.isdigit() else s
            except Exception:
                return v

        def _extract_status(body: Any) -> Optional[str]:
            """
            Extract status from common response shapes.
            Examples supported:
            { "status": "active" }
            { "data": { "status": "active" } }
            { "result": { "status": "active" } }
            { "payload": { "status": "active" } }
            """
            if not isinstance(body, dict):
                return None

            # direct keys
            for k in ("status", "member_status", "access_status"):
                if body.get(k) is not None:
                    return str(body.get(k)).strip().lower()

            # nested keys
            for container_key in ("data", "result", "payload"):
                v = body.get(container_key)
                if isinstance(v, dict):
                    for k in ("status", "member_status", "access_status"):
                        if v.get(k) is not None:
                            return str(v.get(k)).strip().lower()

            return None

        def _is_cloudflare_challenge(text: str) -> bool:
            t = (text or "").lower()
            return ("cdn-cgi" in t) or ("cloudflare" in t) or ("__cf$cv$params" in t) or ("challenge-platform" in t)

        # Requests timeout: (connect, read)
        #req_timeout = (1.0, float(timeout)) if isinstance(timeout, (int, float)) else timeout
        req_timeout = (API_CONNECT_TIMEOUT_SEC, float(timeout)) if isinstance(timeout, (int, float)) else timeout

        def _do_post(payload: Dict[str, Any]) -> Dict[str, Any]:
            """
            Low-level POST that:
            - blocks redirects
            - validates content-type
            - parses JSON if possible
            - returns a structured dict with decision hints
            """
            try:
                logger.info(f"[status-check] POST {url} payload={payload}")
                resp = requests.post(
                    url,
                    headers=headers,
                    json=payload,
                    timeout=req_timeout,
                    allow_redirects=False,
                )

                http_status = resp.status_code
                content_type = (resp.headers.get("Content-Type") or "").lower()

                # Redirects: do NOT follow (we blocked), usually indicates auth/login routing
                if 300 <= http_status < 400:
                    location = resp.headers.get("Location")
                    logger.error(f"[status-check] Redirect blocked http={http_status} location={location}")
                    return {
                        "success": False,
                        "status": "redirect",
                        "http_status": http_status,
                        "should_fallback": False,  # redirect isn't "offline"
                        "body": {"location": location},
                    }

                # Non-JSON response (HTML, Cloudflare, etc.)
                if "application/json" not in content_type:
                    text = resp.text or ""
                    is_cf = _is_cloudflare_challenge(text)
                    snippet = text[:400].replace("\n", "\\n")

                    logger.error(
                        f"[status-check] Non-JSON response http={http_status} content-type={content_type} "
                        f"cloudflare={is_cf} snippet={snippet}"
                    )

                    return {
                        "success": False,
                        "status": "cloudflare_challenge" if is_cf else "non_json_response",
                        "http_status": http_status,
                        # Cloudflare challenge -> allow fallback; other HTML -> deny/no fallback
                        "should_fallback": bool(is_cf),
                        "body": {"raw_snippet": snippet},
                    }

                # JSON response
                try:
                    body: Any = resp.json()
                except Exception:
                    # JSON parse failed despite JSON content-type
                    text = resp.text or ""
                    snippet = text[:400].replace("\n", "\\n")
                    logger.error(f"[status-check] JSON parse failed http={http_status} snippet={snippet}")
                    return {
                        "success": False,
                        "status": "json_parse_failed",
                        "http_status": http_status,
                        "should_fallback": 500 <= http_status < 600,  # only fallback on 5xx
                        "body": {"raw_snippet": snippet},
                    }

                logger.info(f"[status-check] Response http={http_status} body={body}")

                # If backend uses success flag, honor it
                if isinstance(body, dict) and body.get("success") is False:
                    # server responded; do NOT fallback (treat like denial/4xx)
                    return {
                        "success": False,
                        "status": _extract_status(body) or "success_false",
                        "http_status": http_status,
                        "should_fallback": False,
                        "body": body,
                    }

                # 2xx => OK, but status might be nested
                if 200 <= http_status < 300:
                    st = _extract_status(body) or "unknown"
                    return {
                        "success": True,
                        "status": st,
                        "http_status": http_status,
                        "should_fallback": False,
                        "body": body,
                    }

                # non-2xx JSON responses
                st = _extract_status(body)

                # Special case: staff IDs are not valid "member_id" in backend yet
                if is_staff and resp.status_code == 422:
                    try:
                        errs = (body or {}).get("errors", {})
                        msg_list = errs.get("member_id") if isinstance(errs, dict) else None
                        msg = " ".join(msg_list).lower() if isinstance(msg_list, list) else str(body.get("message", "")).lower()
                    except Exception:
                        msg = ""

                    if "member id" in msg and ("invalid" in msg or "required" in msg):
                        logger.warning("[status-check] Staff not supported by status-check endpoint yet; allowing DB fallback for staff.")
                        return {
                            "success": False,
                            "status": "staff_not_supported",
                            "http_status": resp.status_code,
                            "should_fallback": True,   # <-- ONLY for staff
                            "body": body,
                        }

                return {
                    "success": False,
                    "status": st,
                    "http_status": resp.status_code,
                    "should_fallback": 500 <= resp.status_code < 600,  # members: no fallback on 4xx
                    "body": body,
                }


            except requests.RequestException as e:
                # Network/timeout/unreachable -> fallback allowed
                logger.warning(f"[status-check] Network/timeout error calling {url}: {e}")
                return {
                    "success": False,
                    "status": "network_error",
                    "http_status": None,
                    "should_fallback": True,
                    "error": str(e),
                }

        # --- Attempt 1: follow spec exactly (member_id) ---
        primary_payload = {"member_id": _normalize_id(member_id)}
        out = _do_post(primary_payload)
        out["id_key"] = "member_id"

        # If success -> done
        if out.get("success"):
            return out

        # If staff and server complains validation (422), retry once with user_id

        return out

    def send_failed_checkin_sync(
        self,
        member_id: str,
        event_type: str,
        bearer_token: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Call the Failed Check-in Logging endpoint.

        Backend docs:
          POST /failed-checkin
          member_id (int, required)
          timestamp (ISO8601, required)
          type ("checkin" | "checkout", optional)
          metadata (array or object, optional)

        NOTE: I'm assuming this lives under the same /api/v1/gateway/biometrics
        namespace as the other endpoints. Adjust if your backend dev gave you
        a different full path.
        """
        url = f"{self.api_base}/api/v1/gateway/biometrics/failed-checkin"

        headers = {
            "Authorization": f"Bearer {bearer_token}",
            "Accept": "application/json",
        }

        payload: Dict[str, Any] = {
            "member_id": int(member_id),
            "timestamp": datetime.utcnow().isoformat() + "Z",
        }

        # Only send type if we have it ("checkin" or "checkout")
        if event_type:
            payload["type"] = event_type

        # Backend docs say "metadata: array", but a JSON object is usually fine too.
        # You can shape this however your backend dev prefers.
        if metadata:
            payload["metadata"] = metadata

        logger.info(
            f"[FAILED CHECKIN] POST {url} "
            f"member_id={member_id} type={event_type} metadata={metadata}"
        )

        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=20)
            if resp.status_code == 200:
                try:
                    body = resp.json()
                except Exception:
                    body = {"raw": resp.text}
                logger.info(
                    f"[FAILED CHECKIN] Server accepted failed check-in for member {member_id}"
                )
                body.setdefault("success", True)
                return body

            logger.error(
                f"[FAILED CHECKIN] HTTP {resp.status_code} for member {member_id}"
            )
            logger.error(f"[FAILED CHECKIN] Response body: {resp.text[:500]}")
            return {"success": False, "http_status": resp.status_code, "body": resp.text}

        except Exception as e:
            logger.error(f"[FAILED CHECKIN] Error calling failed-checkin: {e}")
            return {"success": False, "error": str(e)}
