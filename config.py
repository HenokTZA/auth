# config.py

#WS_URL = "wss://myfitlifelb.com/app/DGUWuGZZI4xBwVrrcYSpFyjiYDWAGuQb?protocol=7&client=js&version=8.4.0&flash=false"

WS_URL = "wss://gympeak.io/app/DGUWuGZZI4xBwVrrcYSpFyjiYDWAGuQb?protocol=7&client=js&version=8.4.0&flash=false"

#API_BASE = "https://myfitlifelb.com"

API_BASE = "https://gympeak.io"

# Device info

#SERIAL_NUMBER = "enroll101"

SERIAL_NUMBER = "auth-a7f844983254f424"

# Heartbeat
HEARTBEAT_DEVICE_ID = "Auth-F455"
HEARTBEAT_FW_VERSION = "1.0.0"
HEARTBEAT_IP = "192.168.73.72"

# LED Controller
LED_CONTROLLER_IP = "192.168.73.13"

# Database
#DB_PATH = "faceprints.sqlite"
DB_PATH = "insightface_faceprints.sqlite"
MAIN_DB_PATH = "gym_management.db"

DUPLICATE_ENROLL_MIN_SCORE = 0.80

# WebSocket status-check channel override (optional)
# If None, the code uses the device's main subscribed channel (private-tenant.X.branch.Y)
WS_STATUS_CHECK_CHANNEL = "private-tenant.1.device.auth-a7f844983254f424"
# Example if your backend uses a different channel:
# WS_STATUS_CHECK_CHANNEL = "private-tenant.1.device.test"


# Hardware / IO
WEB_PORT = 5000  # Flask/SocketIO port

# Default camera port (used for fallback or legacy status checks)
#RSID_PORT = "/dev/rsid-gate3"
RSID_PORT = 0
# Multi-camera configuration
# Configure up to 4 cameras here.
# 'name': Used in API calls (e.g., {"gate": "gate2"})
# 'door_ch': Which relay on the ESP32 to trigger (1-4)
# 'device_type': Overrides the global default. "checkin" or "checkout"
RSID_CAMERAS = [
    #{
        #"name": "gate1",
        #"port": "/dev/rsid-gate1",
        #"door_ch": 1,
        #"device_type": "checkout",
    #},
    
    #{
        #"name": "gate2",
        #"port": "/dev/rsid-gate3",
        #"door_ch": 2,
        #"device_type": "checkin",
    #},
    {
        "name": "gate3",
        "port": 0,
        "door_ch": 2,
        "device_type": "checkin",
    },
    
    # Example for a 4th camera (e.g., dedicated enrollment or 4th door)
    # {
    #     "name": "gate4",
    #     "port": "/dev/rsid-gate4",
    #     "door_ch": 4,
    #     "device_type": "checkin", 
    # },
]

# WebSocket debug
ENABLE_WS_TRACE = False

# API Rate Limiting
API_MIN_DELAY = 1.0  # Minimum delay between API calls in seconds
API_HEARTBEAT_DELAY = 1.0  # Additional delay for heartbeat calls
API_SYNC_DELAY = 2.0  # Additional delay for sync operations

# Attendance Configuration
# Global default if not specified in RSID_CAMERAS
DEVICE_TYPE = "checkin"  
AUTO_CHECKOUT_ENABLED = False  # Enable automatic checkout after timeout
AUTO_CHECKOUT_TIMEOUT_HOURS = 3  # Hours before auto-checkout (default: 3)
ATTENDANCE_SYNC_INTERVAL_HOURS = 6  # Sync attendance every N hours (default: 6)

# Heartbeat Configuration
HEARTBEAT_INTERVAL_MINUTES = 15  # Send heartbeat every N minutes (default: 15)

# InsightFace settings
INSIGHTFACE_MODEL_NAME = "buffalo_l"
INSIGHTFACE_MIN_SIM = 0.38
INSIGHTFACE_GAP_MIN = 0.05
INSIGHTFACE_ENROLL_SAMPLES = 5