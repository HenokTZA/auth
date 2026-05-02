# ledio.py
from __future__ import annotations
import os
import logging
from typing import Optional
import json  # ADD THIS

# Import the base classes from the existing doorio module
from doorio import DoorSender, DoorConfig

# Try to import config to get the IP
try:
    import config
except ImportError:
    config = None

# Fallback IP if not defined in config.py
DEFAULT_LED_IP = "192.168.73.13"

class LedSender(DoorSender):
    """
    Wrapper around DoorSender specifically for LED status feedback.
    Calculates channel offsets for Green/Red LEDs based on the Door Channel.
    """

    def trigger_green(self, _door_ch: int = 0):
        green_ch = int(os.getenv("LED_GREEN_CH", "1"))
        try:
            self.enqueue_open({"open": 1, "door_ch": green_ch, "gate": "led_green"})
            logging.info(f"[LED] GREEN -> CH{green_ch}")
        except Exception as e:
            logging.error(f"[LED] Failed to trigger Green LED: {e}")


    def trigger_red(self, _door_ch: int = 0):
        red_ch = int(os.getenv("LED_RED_CH", "3"))
        try:
            self.enqueue_open({"open": 1, "door_ch": red_ch, "gate": "led_red"})
            logging.info(f"[LED] RED -> CH{red_ch}")
        except Exception as e:
            logging.error(f"[LED] Failed to trigger Red LED: {e}")


# ---------- Bootstrap ----------

def sender_from_env() -> LedSender:
    mode = os.getenv("LED_MODE", "gpio").lower()

    # Waveshare default (CH1=26, CH2=20, CH3=21)
    default_map = {1: 26, 2: 20, 3: 21}

    # Allow override if you want, otherwise default is fine
    gpio_map = default_map
    for env_key in ("LED_GPIO_MAP", "DOOR_GPIO_MAP"):
        v = os.getenv(env_key, "").strip()
        if v:
            try:
                raw = json.loads(v)
                gpio_map = {int(k): int(val) for k, val in raw.items()}
                break
            except Exception:
                logging.warning("Invalid %s, using default GPIO map", env_key)

    cfg = DoorConfig(
        mode=mode if mode in ("http", "ws", "gpio") else "http",  # FIX
        http_url=os.getenv("LED_HTTP_URL", "http://127.0.0.1/door"),
        http_timeout=float(os.getenv("LED_HTTP_TIMEOUT", "0.5")),
        http_retries=int(os.getenv("LED_HTTP_RETRIES", "0")),
        ws_url=os.getenv("LED_WS_URL", "ws://127.0.0.1/ws"),
        ws_ping_interval=float(os.getenv("WS_PING_INTERVAL", "20")),
        ws_ping_timeout=float(os.getenv("WS_PING_TIMEOUT", "10")),
        cooldown_sec=float(os.getenv("LED_COOLDOWN_SEC", "0.1")),
        gpio_map=gpio_map,  # ADD
        gpio_pulse_sec=float(os.getenv("LED_GPIO_PULSE_SEC", "1.2")),  # LED visible time
        gpio_active_low=os.getenv("LED_GPIO_ACTIVE_LOW", "1") not in ("0","false","False"),
        gpio_default_ch=int(os.getenv("LED_GPIO_DEFAULT_CH", "1")),
    )

    s = LedSender(cfg)
    s.start()
    return s
