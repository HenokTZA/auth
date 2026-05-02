# 🏋️ Gym Management System

A comprehensive face recognition-based gym attendance management system with Intel F455 camera integration and modern web interface.

## 🎯 **System Overview**

The Gym Management System provides:

- **Face Recognition Attendance** - Intel F455 camera integration with fast biometric matching
- **Automatic Operation** - Runs in host mode loop, no manual initialization needed
- **Modern Web Dashboard** - Simple interface for enrollment and mode switching
- **Door Control** - Automatic door opening on successful authentication
- **Real-time Updates** - WebSocket communication for live status updates

## 🏗️ **Architecture**

### **Entry Point: `app.py`**

- **Single entry point** for the entire system
- **Flask web application** with simple dashboard
- **Host Mode Loop** - Automatic face recognition and authentication
- **WebSocket Support** - Real-time status updates

### **Core Components:**

#### **📊 Data Management:**

- **`database.py`** - Centralized SQLite operations (members, attendance, logs)
- **`facedb.py`** - Face recognition database with hnswlib indexing
- **`error_handler.py`** - Comprehensive error handling and logging

#### **🌐 Communication:**

- **`websocket_client.py`** - Real-time WebSocket communication
- **`sync_service.py`** - Backend API synchronization
- **`authenticate.py`** - Working authentication and heartbeat system

#### **⚙️ Configuration:**

- **`config.py`** - Environment variables and settings

#### **🎨 User Interface:**

- **`templates/index.html`** - Main dashboard for enrollment and control
- **`templates/config.html`** - Configuration interface for WebSocket settings

## 📁 **Project Structure**

```
Gym-Management/
├── app.py                    # 🚀 MAIN ENTRY POINT
├── database.py              # 📊 Centralized data operations
├── facedb.py               # 👤 Face recognition database
├── error_handler.py        # ⚠️ Error handling & logging
├── websocket_client.py     # 🌐 Real-time communication
├── sync_service.py         # 🔄 Backend synchronization
├── authenticate.py         # 🔧 Working authentication system
├── config.py               # ⚙️ Configuration settings
├── templates/
│   ├── index.html          # 🎨 Main dashboard
│   └── config.html         # ⚙️ Configuration interface
├── requirements.txt        # 📦 Dependencies
└── README.md              # 📖 This documentation
```

## 🛠️ **Installation**

### **Prerequisites:**

- Python 3.8+
- Intel F455 camera
- Network access to backend API

### **Setup:**

```bash
# Clone the repository
git clone <repository-url>
cd Gym-Management

# Install dependencies
pip install -r requirements.txt

# Set environment variables
export WS_URL="ws://your-websocket-url"
export API_BASE="http://your-api-base"
export SERIAL_NUMBER="your-device-serial"
export CHANNEL_NAME="your-channel-name"
export HEARTBEAT_DEVICE_ID="your-device-id"
```

## 🚀 **Usage**

### **Running the System:**

```bash
python app.py
```

The system will automatically:

1. Initialize the Intel F455 camera
2. Start the host mode loop for face recognition
3. Begin authentication mode by default
4. Start the web dashboard on `http://localhost:5000`

### **Web Dashboard:**

- **URL:** `http://localhost:5000`
- **Features:**
  - User enrollment interface
  - Mode switching (enroll/auth)
  - Real-time system status
  - User management

## 🔄 **System Operation**

### **Automatic Operation:**

The system runs automatically in host mode loop:

- **Authentication Mode** - Continuously scans for faces and authenticates users
- **Enrollment Mode** - Captures face data for new users
- **Door Control** - Automatically opens door on successful authentication
- **Attendance Logging** - Records all check-in events

### **Mode Switching:**

- **Auth Mode** - Default mode for attendance tracking
- **Enroll Mode** - Activated when enrolling new users
- **Automatic Return** - System returns to auth mode after enrollment

## 🔗 **API Endpoints**

### **System Control:**

- **`POST /api/mode`** - Set scanner mode (enroll/auth)
- **`GET /api/mode`** - Get current scanner mode
- **`POST /api/enroll`** - Start user enrollment
- **`POST /api/delete_user`** - Delete user

### **Configuration:**

- **`GET /api/websocket/config`** - Get WebSocket configuration
- **`POST /api/websocket/config`** - Set WebSocket configuration

### **Data Access:**

- **`GET /api/users`** - List all enrolled users

## 🔧 **Configuration**

### **Environment Variables:**

```bash
# WebSocket Configuration
WS_URL="ws://45.9.190.206:8080/app/DGUWuGZZI4xBwVrrcYSpFyjiYDWAGuQb?protocol=7&client=js&version=8.4.0&flash=false"

# API Configuration
API_BASE="https://myfitlifelb.com"

# Device Configuration
SERIAL_NUMBER="SERIAL_NUMBER_UNIQUE"
HEARTBEAT_DEVICE_ID="sim-rpi-d450-001"

# Database Configuration
DB_PATH="faceprints.sqlite"
MAIN_DB_PATH="gym_management.db"

# Hardware Configuration
PORT=5000
```

## 🎯 **Key Features**

### ✅ **System Features:**

- **Automatic Operation** - Runs continuously in host mode loop
- **Face Recognition** - Intel F455 camera integration
- **Fast Authentication** - Instant face matching and door control
- **User Enrollment** - Simple web-based enrollment process
- **Real-time Updates** - WebSocket communication for live status
- **Door Control** - Automatic door opening on successful authentication
- **Attendance Logging** - Complete attendance tracking
- **Error Handling** - Comprehensive error management and logging

### 📋 **Workflow:**

1. **System Startup** - Automatically initializes camera and starts host mode loop
2. **Authentication Mode** - Continuously scans for faces
3. **Face Recognition** - Matches faces against enrolled users
4. **Door Control** - Opens door on successful authentication
5. **Attendance Logging** - Records check-in events
6. **Enrollment Mode** - Web interface for enrolling new users

## 🔍 **Technical Details**

### **Face Recognition:**

- **Intel F455 Camera** - High-quality face capture
- **hnswlib Indexing** - Fast vector similarity search
- **Host Mode Loop** - Continuous face scanning and authentication
- **Real-time Processing** - Instant authentication and door control

### **Database Architecture:**

- **SQLite Main DB** - Members, attendance, logs, configuration
- **SQLite Face DB** - Biometric templates with hnswlib indexing
- **Automatic Sync** - Real-time data synchronization

### **Hardware Integration:**

- **Camera Control** - Direct Intel F455 camera integration
- **Door Control** - GPIO-based door opening mechanism
- **Real-time Processing** - Continuous face recognition loop

## 🚀 **Deployment**

### **Production Setup:**

1. **Environment Configuration** - Set all required environment variables
2. **Camera Setup** - Install and configure Intel F455 camera
3. **Hardware Setup** - Configure door control GPIO
4. **Network Access** - Ensure WebSocket and API connectivity
5. **Start System** - Run `python app.py`

### **Monitoring:**

- **Web Dashboard** - Real-time system monitoring
- **Log Files** - Comprehensive error and activity logging
- **WebSocket Status** - Connection and status monitoring
- **Camera Status** - Face recognition system health

## 📞 **Support**

For technical support or questions:

- **System Logs** - Check console output for detailed logs
- **Web Dashboard** - Monitor system status in real-time
- **Configuration** - Verify environment variables
- **Hardware** - Check camera and door control connections

## 🎉 **Project Status: PRODUCTION READY**

The Gym Management System is complete with:

- ✅ Automatic operation in host mode loop
- ✅ Intel F455 camera integration
- ✅ Real-time face recognition and authentication
- ✅ Automatic door control
- ✅ Simple web interface for enrollment
- ✅ Comprehensive error handling
- ✅ Real-time status updates

**Ready for production deployment!** 🚀✨
