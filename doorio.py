# doorio.py
from __future__ import annotations
import os, time, json, threading, queue, logging, requests
from dataclasses import dataclass, field
from typing import Optional, Dict, Any, Literal

# Optional deps
try:
    import websocket  # websocket-client
except Exception:
    websocket = None

try:
    import RPi.GPIO as GPIO  # type: ignore
except Exception:
    GPIO = None

# Backoff defaults (match your old style)
RETRY_BASE_DELAY = float(os.getenv("RETRY_BASE_DELAY", "0.15"))
RETRY_MAX_DELAY  = float(os.getenv("RETRY_MAX_DELAY", "1.2"))

# ---------- Transports ----------
class DoorTransport:
    def connect(self): ...
    def close(self): ...
    def send_open(self, payload: Dict[str, Any]) -> None: ...

class HttpDoor(DoorTransport):
    def __init__(self, url: str, timeout: float, retries: int):
        self.url = url
        self.timeout = timeout
        self.retries = retries
        self.s = requests.Session()
        try:
            from requests.adapters import HTTPAdapter
            from urllib3.util.retry import Retry
            self.s.trust_env = False
            self.s.mount("http://", HTTPAdapter(pool_connections=1, pool_maxsize=1, max_retries=Retry(0)))
            self.s.mount("https://", HTTPAdapter(pool_connections=1, pool_maxsize=1, max_retries=Retry(0)))
        except Exception:
            pass

    def connect(self): pass
    def close(self):
        try: self.s.close()
        except Exception: pass

    def send_open(self, payload: Dict[str, Any]) -> None:
        for attempt in range(self.retries + 1):
            try:
                r = self.s.post(self.url, json=payload, timeout=self.timeout)
                r.raise_for_status()
                return
            except Exception:
                if attempt >= self.retries:
                    raise
                time.sleep(min(RETRY_BASE_DELAY * (2 ** attempt), RETRY_MAX_DELAY))

class WebSocketDoor(DoorTransport):
    def __init__(self, url: str, ping_interval: float, ping_timeout: float):
        if websocket is None:
            raise RuntimeError("websocket-client not installed. pip install websocket-client")
        self.url = url
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.ws: Optional[websocket.WebSocketApp] = None
        self._thread: Optional[threading.Thread] = None
        self._connected = threading.Event()
        self._stop = threading.Event()

    def _on_open(self, _ws): self._connected.set()
    def _on_close(self, _ws, *_args): self._connected.clear()
    def _on_error(self, _ws, err): 
        logging.error(f"Door WS error: {err}")
        self._connected.clear()

    def _runner(self):
        delay = RETRY_BASE_DELAY
        while not self._stop.is_set():
            try:
                self.ws.run_forever(ping_interval=self.ping_interval,
                                    ping_timeout=self.ping_timeout,
                                    ping_payload="ping")
                self._connected.clear()
            except Exception as e:
                logging.error(f"Door WS run_forever error: {e}")
                self._connected.clear()
            if self._stop.is_set(): break
            time.sleep(delay)
            delay = min(delay * 2, RETRY_MAX_DELAY)

    def connect(self):
        self.ws = websocket.WebSocketApp(
            self.url, on_open=self._on_open, on_close=self._on_close, on_error=self._on_error
        )
        self._stop.clear()
        self._thread = threading.Thread(target=self._runner, daemon=True)
        self._thread.start()
        self._connected.wait(timeout=2.0)

    def close(self):
        self._stop.set()
        try:
            if self.ws: self.ws.close()
        except Exception: pass

    def send_open(self, payload: Dict[str, Any]) -> None:
        if not self._connected.is_set():
            raise RuntimeError("WS not connected")
        # Most ESP32 doors accept `{"open":1}` exactly; send minimal unless meta is enabled.
        include_meta = os.getenv("DOOR_INCLUDE_META", "0") == "1"
        if not include_meta and list(payload.keys()) == ["open"] and payload["open"] == 1:
            data = '{"open":1}'
        else:
            data = json.dumps(payload, separators=(",", ":"))
        self.ws.send(data)

class GpioRelayDoor(DoorTransport):
    """Local GPIO relay driver (for Waveshare RPi Relay Board / Relay HAT).

    Notes:
    - Relays on these boards are typically *low-active* (GPIO low energizes relay).
    - We pulse the selected channel for `pulse_sec` then return it to the idle state.
    """

    def __init__(
        self,
        gpio_map: Dict[int, int],
        pulse_sec: float,
        active_low: bool = True,
        gpio_mode: str = "BCM",
        default_ch: int = 1,
    ):
        if GPIO is None:
            raise RuntimeError(
                "RPi.GPIO not available. On Bookworm/Pi5 install: sudo apt install python3-rpi-lgpio"
            )
        self.gpio_map = gpio_map
        self.pulse_sec = float(pulse_sec)
        self.active_low = bool(active_low)
        self.gpio_mode = gpio_mode.upper()
        self.default_ch = int(default_ch)
        self._configured = False

    def _levels(self):
        on_level = GPIO.LOW if self.active_low else GPIO.HIGH
        off_level = GPIO.HIGH if self.active_low else GPIO.LOW
        return on_level, off_level

    def connect(self):
        GPIO.setwarnings(False)
        if self.gpio_mode == "BOARD":
            GPIO.setmode(GPIO.BOARD)
        else:
            GPIO.setmode(GPIO.BCM)

        _on, off = self._levels()
        for _ch, pin in self.gpio_map.items():
            GPIO.setup(int(pin), GPIO.OUT, initial=off)
        self._configured = True

    def close(self):
        if not self._configured:
            return
        try:
            _on, off = self._levels()
            for _ch, pin in self.gpio_map.items():
                try:
                    GPIO.output(int(pin), off)
                except Exception:
                    pass
        finally:
            try:
                GPIO.cleanup([int(p) for p in self.gpio_map.values()])
            except Exception:
                pass
            self._configured = False

    def send_open(self, payload: Dict[str, Any]) -> None:
        if not self._configured:
            self.connect()

        ch = payload.get("door_ch", self.default_ch)
        try:
            ch = int(ch)
        except Exception:
            ch = self.default_ch

        pin = self.gpio_map.get(ch)
        if pin is None:
            raise ValueError(f"No GPIO mapping for door_ch={ch}. Map: {self.gpio_map}")

        on_level, off_level = self._levels()
        GPIO.output(int(pin), on_level)
        time.sleep(self.pulse_sec)
        GPIO.output(int(pin), off_level)


# ---------- Config, sender, cooldown ----------
@dataclass
class DoorConfig:
    mode: Literal["ws", "http", "gpio"]
    http_url: str
    http_timeout: float
    http_retries: int
    ws_url: str
    ws_ping_interval: float
    ws_ping_timeout: float
    cooldown_sec: float
    # GPIO mode options (defaults so other modules don't break)
    gpio_map: Dict[int, int] = field(default_factory=lambda: {1: 26, 2: 20, 3: 21})
    gpio_pulse_sec: float = 0.25
    gpio_active_low: bool = True
    gpio_default_ch: int = 1



class DoorSender:
    """Single worker thread; reconnects on failure, with bounded queue."""

    """
    def __init__(self, cfg: DoorConfig):
        self.cfg = cfg
        self.q: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=64)
        self._stop = threading.Event()
        self._thr: Optional[threading.Thread] = None
        self._transport: Optional[DoorTransport] = None
        self._lock = threading.Lock()
        self._last_fire = 0.0
    """

    def __init__(self, cfg: DoorConfig):
        self.cfg = cfg
        self.q: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=64)
        self._stop = threading.Event()
        self._thr: Optional[threading.Thread] = None
        self._transport: Optional[DoorTransport] = None
        self._lock = threading.Lock()

        # OLD:
        # self._last_fire = 0.0

        # NEW: cooldown per gate/door channel
        self._cooldown_lock = threading.Lock()
        # key = (gate, door_ch) → last_fire_timestamp
        self._last_fire_by_channel: Dict[tuple, float] = {}


    def _make_transport(self) -> DoorTransport:
        if self.cfg.mode == "ws":
            return WebSocketDoor(self.cfg.ws_url, self.cfg.ws_ping_interval, self.cfg.ws_ping_timeout)
        elif self.cfg.mode == "gpio":
            return GpioRelayDoor(
                gpio_map=self.cfg.gpio_map,
                pulse_sec=self.cfg.gpio_pulse_sec,
                active_low=self.cfg.gpio_active_low,
                default_ch=self.cfg.gpio_default_ch,
            )
        else:
            return HttpDoor(self.cfg.http_url, self.cfg.http_timeout, self.cfg.http_retries)


    def start(self):
        with self._lock:
            self._transport = self._make_transport()
            self._transport.connect()
            self._thr = threading.Thread(target=self._run, daemon=True)
            self._thr.start()

    def stop(self):
        self._stop.set()
        try:
            if self._transport:
                self._transport.close()
        except Exception:
            pass

    def restart_with(self, new_cfg: DoorConfig):
        with self._lock:
            try:
                if self._transport:
                    self._transport.close()
            except Exception:
                pass
            self.cfg = new_cfg
            self._transport = self._make_transport()
            self._transport.connect()


    def _cooldown_key(self, payload: Dict[str, Any]) -> tuple:
        """
        Build a cooldown key from payload.
        If 'gate'/'door_ch' are present, use them.
        Otherwise, fall back to a global key for backward compatibility.
        """
        gate = payload.get("gate") or "global"
        door_ch = payload.get("door_ch")
        try:
            door_ch = int(door_ch) if door_ch is not None else 0
        except (TypeError, ValueError):
            door_ch = 0
        return (gate, door_ch)

    def _can_fire(self, payload: Dict[str, Any]) -> bool:
        now = time.time()
        key = self._cooldown_key(payload)

        with self._cooldown_lock:
            last = self._last_fire_by_channel.get(key, 0.0)
            if (now - last) < self.cfg.cooldown_sec:
                return False
            self._last_fire_by_channel[key] = now
            return True


    def enqueue_open(self, payload: Dict[str, Any]):
        # cooldown here prevents floods even if face loop is chatty
        if not self._can_fire(payload):
            gate = payload.get("gate")
            door_ch = payload.get("door_ch")
            if gate is not None or door_ch is not None:
                logging.info(
                    "Door open skipped (cooldown) for gate=%s ch=%s",
                    gate,
                    door_ch,
                )
            else:
                logging.info("Door open skipped (cooldown, global)")
            return

        try:
            self.q.put_nowait(payload)
        except queue.Full:
            try:
                self.q.get_nowait()
                self.q.put_nowait(payload)
            except Exception:
                pass



    def _run(self):
        backoff = RETRY_BASE_DELAY
        while not self._stop.is_set():
            try:
                item = self.q.get(timeout=0.5)
            except queue.Empty:
                continue
            deadline = time.time() + 0.8
            while not self._stop.is_set():
                try:
                    with self._lock:
                        self._transport.send_open(item)
                    backoff = RETRY_BASE_DELAY
                    break
                except Exception as e:
                    logging.error(f"Door send error: {e}")
                    if time.time() > deadline:
                        break
                    try:
                        with self._lock:
                            self._transport.close()
                            self._transport.connect()
                    except Exception:
                        pass
                    time.sleep(backoff)
                    backoff = min(backoff * 2, RETRY_MAX_DELAY)

# ---------- Bootstrap from env ----------
def sender_from_env() -> DoorSender:
    mode = os.getenv("DOOR_MODE", "gpio").lower()  # "http" or "ws"
    # Default pin map for Waveshare RPi Relay Board (3 relays)
    default_map = {1: 26, 2: 20, 3: 21}
    gpio_map_env = os.getenv("DOOR_GPIO_MAP", "")
    if gpio_map_env.strip():
        try:
            # Expect JSON like: {"1": 26, "2": 20, "3": 21}
            raw = json.loads(gpio_map_env)
            gpio_map = {int(k): int(v) for k, v in raw.items()}
        except Exception:
            logging.warning("Invalid DOOR_GPIO_MAP, falling back to default_map")
            gpio_map = default_map
    else:
        gpio_map = default_map

    cfg = DoorConfig(
        mode=mode if mode in ("http", "ws", "gpio") else "http",
        http_url=os.getenv("DOOR_HTTP_URL", "http://192.168.73.71/door"),
        http_timeout=float(os.getenv("HTTP_TIMEOUT", "0.7")),
        http_retries=int(os.getenv("HTTP_RETRIES", "0")),
        ws_url=os.getenv("DOOR_WS_URL", "ws://192.168.73.71/ws"),
        ws_ping_interval=float(os.getenv("WS_PING_INTERVAL", "20")),
        ws_ping_timeout=float(os.getenv("WS_PING_TIMEOUT", "10")),
        cooldown_sec=float(os.getenv("DOOR_COOLDOWN_SEC", "1.0")),
        gpio_map=gpio_map,
        gpio_pulse_sec=float(os.getenv("DOOR_GPIO_PULSE_SEC", "0.25")),
        gpio_active_low=os.getenv("DOOR_GPIO_ACTIVE_LOW", "1") not in ("0", "false", "False"),
        gpio_default_ch=int(os.getenv("DOOR_GPIO_DEFAULT_CH", "1")),

    )
    s = DoorSender(cfg)
    s.start()
    return s

def build_open_payload(user_id: Optional[str] = None) -> Dict[str, Any]:
    # Minimal payload; add meta only if explicitly enabled.
    payload: Dict[str, Any] = {"open": 1}
    if os.getenv("DOOR_INCLUDE_META", "0") == "1":
        payload.update({"uid": str(user_id) if user_id is not None else None, "ts": int(time.time())})
    return payload
