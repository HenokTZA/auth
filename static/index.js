// Initialize Socket.IO connection
const sock = io();

// Global state
let isLoading = false;
let logs = [];
let users = [];
let selectedUser = null;
let connectedCameras = []; // Store camera list

// Socket event handlers
sock.on('status', (m) => {
    updateStatusLog(m.msg, 'info');
});

sock.on('connect', () => {
    showToast('CONNECTED TO SERVER', 'success');
    loadStats();
    refreshLogs();
});

sock.on('disconnect', () => {
    showToast('DISCONNECTED FROM SERVER', 'warning');
});

// Real-time updates
sock.on('log_update', (logEntry) => {
    addLogEntry(logEntry);
});

sock.on('stats_update', (stats) => {
    updateStatsDisplay(stats);
});

sock.on('mode_update', (modeData) => {
    updateModeDisplay(modeData);
});

sock.on('member_update', (memberData) => {
    handleMemberUpdate(memberData);
});

sock.on('auto_checkout', (data) => {
    showToast(`AUTO-CHECKOUT: ${data.name} (${data.timeout_hours}h timeout)`, 'warning');
    loadStats();
});

// Utility functions
function showToast(message, type = 'info') {
    const toast = document.getElementById('toast');
    toast.textContent = message;
    toast.className = `toast ${type}`;
    toast.classList.add('show');

    setTimeout(() => {
        toast.classList.remove('show');
    }, 3000);
}

function updateStatusLog(message, type = 'info') {
    const log = document.getElementById('statusLog');
    const timestamp = new Date().toLocaleTimeString();
    log.textContent = `[${timestamp}] ${message}`;
    log.className = `status-box ${type}`;
}

function updateModeDisplay(modeData) {
    const indicator = document.getElementById('modeIndicator');
    const modeText = document.getElementById('modeText');
    const modeDetails = document.getElementById('modeDetails');

    indicator.className = 'mode-indicator ' + modeData.mode;

    let gateInfo = modeData.gate ? ` (${modeData.gate})` : '';

    if (modeData.mode === 'enroll') {
        modeText.textContent = 'ENROLLMENT MODE' + gateInfo;
        modeDetails.textContent = modeData.user_id
            ? `ENROLLING USER: ${modeData.user_id}`
            : 'WAITING FOR USER ID FROM WEBSOCKET';
    } else if (modeData.mode === 'auth') {
        modeText.textContent = 'AUTHENTICATION MODE' + gateInfo;
        modeDetails.textContent = 'READY FOR FACE SCAN';
    } else if (modeData.mode === 'idle') {
        // New: explicit idle state
        modeText.textContent = 'IDLE MODE' + gateInfo;
        modeDetails.textContent = 'WAITING FOR ENROLLMENT REQUEST';
    } else {
        modeText.textContent = 'OFFLINE MODE';
        modeDetails.textContent = 'SYSTEM NOT READY';
    }
}

function addLogEntry(logEntry) {
    const container = document.getElementById('logsContainer');
    const logDiv = document.createElement('div');
    logDiv.className = 'log-entry';

    logDiv.innerHTML = `
        <span class="log-time">${logEntry.timestamp}</span>
        <span class="log-level ${logEntry.level}">${logEntry.level}</span>
        <span class="log-message">${logEntry.message}</span>
    `;

    container.appendChild(logDiv);

    // Keep only last 50 entries in DOM for performance
    const entries = container.querySelectorAll('.log-entry');
    if (entries.length > 50) {
        entries[0].remove();
    }

    // Auto-scroll to bottom
    container.scrollTop = container.scrollHeight;
}

function handleMemberUpdate(memberData) {
    const { member_id, name, status, action } = memberData;

    // Show toast notification
    const actionText = action === 'created' ? 'ADDED' : 'UPDATED';
    showToast(`USER ${actionText}: ${name} (ID: ${member_id})`, 'success');

    // Update user list if currently loaded
    if (users.length > 0) {
        const existingUserIndex = users.findIndex(u => u.id === member_id);

        if (existingUserIndex >= 0) {
            // Update existing user
            users[existingUserIndex] = {
                ...users[existingUserIndex],
                name: name,
                status: status
            };
        } else {
            // Add new user to list
            users.push({
                id: member_id,
                member_id: member_id,
                name: name,
                status: status,
                has_biometric: false
            });
        }

        // Refresh user list display if selector is visible
        const userListContainer = document.getElementById('userListContainer');
        if (userListContainer && userListContainer.children.length > 0) {
            renderUsers(users);
        }
    }

    // Request stats update to reflect changes
    loadStats();
}

function setLoading(element, loading) {
    if (loading) {
        element.disabled = true;
        const originalText = element.textContent;
        element.setAttribute('data-original-text', originalText);
        element.innerHTML = '<div class="loading-spinner"></div> PROCESSING...';
    } else {
        element.disabled = false;
        element.textContent = element.getAttribute('data-original-text');
    }
}

async function setMode(mode, event) {
    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        // Simple mode set sends request for primary camera
        // For specific enrollment, use the Enroll workflow
        const response = await fetch('/api/mode', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ mode })
        });

        const result = await response.json();

        if (response.ok) {
            showToast(`MODE: ${mode.toUpperCase()}`, 'success');
            updateStatusLog(`MODE CHANGED TO ${mode.toUpperCase()}`, 'info');
            updateModeDisplay(result);
        } else {
            showToast(result.error || 'MODE CHANGE FAILED', 'error');
        }
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        console.error('Mode change error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

async function getCurrentMode() {
    try {
        const response = await fetch('/api/mode');
        const modeData = await response.json();
        if (response.ok) {
            updateModeDisplay(modeData);
        }
    } catch (error) {
        console.error('Failed to get current mode:', error);
    }
}

async function refreshLogs(event) {
    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        const response = await fetch('/api/logs');
        const data = await response.json();

        if (response.ok) {
            logs = data;
            renderLogs();
            if (button) showToast('LOGS REFRESHED', 'success');
        } else {
            if (button) showToast('FAILED TO LOAD LOGS', 'error');
        }
    } catch (error) {
        if (button) showToast('NETWORK ERROR', 'error');
        console.error('Refresh logs error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

function clearLogs() {
    const container = document.getElementById('logsContainer');
    container.innerHTML = '<div class="log-entry"><span class="log-time">--:--:--</span><span class="log-level info">INFO</span><span class="log-message">Logs cleared</span></div>';
    showToast('LOGS CLEARED', 'success');
}

async function loadStats(event) {
    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        const response = await fetch('/api/status');
        const data = await response.json();

        if (response.ok) {
            updateStatsDisplay(data);
            if (button) showToast('STATS UPDATED', 'success');
        } else {
            if (button) showToast('FAILED TO LOAD STATS', 'error');
        }
    } catch (error) {
        if (button) showToast('NETWORK ERROR', 'error');
        console.error('Stats error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

function renderLogs() {
    const container = document.getElementById('logsContainer');
    container.innerHTML = '';

    if (logs.length === 0) {
        container.innerHTML = '<div class="log-entry"><span class="log-time">--:--:--</span><span class="log-level info">INFO</span><span class="log-message">No logs available</span></div>';
        return;
    }

    logs.forEach(log => {
        const logDiv = document.createElement('div');
        logDiv.className = 'log-entry';

        logDiv.innerHTML = `
            <span class="log-time">${log.timestamp}</span>
            <span class="log-level ${log.level}">${log.level}</span>
            <span class="log-message">${log.message}</span>
        `;

        container.appendChild(logDiv);
    });

    // Auto-scroll to bottom
    container.scrollTop = container.scrollHeight;
}

function formatDate(dateString) {
    if (!dateString) return 'N/A';
    try {
        return new Date(dateString).toLocaleString();
    } catch {
        return dateString;
    }
}

function updateStatsDisplay(data) {
    document.getElementById('totalMembers').textContent = data.total_members || 0;
    document.getElementById('activeMembers').textContent = data.total_members || 0;
    document.getElementById('enrolledMembers').textContent = data.enrolled_members || 0;
    
    // System Status (Global)
    const sysText = data.camera_ready ? 'READY' : (data.camera_available ? 'ONLINE' : 'SIM');
    document.getElementById('systemStatus').textContent = sysText;

    // --- NEW: Update Camera Status List ---
    if (data.cameras && Array.isArray(data.cameras)) {
        connectedCameras = data.cameras;
        renderCameraList(data.cameras);
        updateCameraDropdown(data.cameras);
    }

    // Update attendance settings display
    if (data.device_type) {
        document.getElementById('deviceType').textContent = data.device_type.toUpperCase();
    }
    // NEW: Show device role (auth / enroll) if provided
    if (data.device_role) {
        const roleEl = document.getElementById('deviceRoleLabel');
        if (roleEl) {
            const role =
                data.device_role.toLowerCase() === 'auth'
                    ? 'AUTH / TURNSTILE DEVICE'
                    : 'ENROLLMENT DEVICE';
            roleEl.textContent = `ROLE: ${role}`;
        }
    }
    if (data.unsynced_attendance !== undefined) {
        document.getElementById('unsyncedCount').textContent = data.unsynced_attendance;
    }
    if (data.auto_checkout_enabled !== undefined) {
        const status = data.auto_checkout_enabled ?
            `ON (${data.auto_checkout_timeout_hours}h)` : 'OFF';
        document.getElementById('autoCheckoutStatus').textContent = status;
    }
    if (data.attendance_sync_interval_hours !== undefined) {
        document.getElementById('syncIntervalDisplay').textContent = `${data.attendance_sync_interval_hours}h`;
    }

    // Also update mode if included
    if (data.mode) {
        updateModeDisplay(data.mode);
    }
    // NEW: Adjust mode buttons based on device_role to avoid user confusion
    try {
        const startEnrollBtn = document.getElementById('startEnrollBtn');
        const authModeBtn = document.getElementById('authModeBtn');

        if (data.device_role && startEnrollBtn && authModeBtn) {
            if (data.device_role.toLowerCase() === 'enroll') {
                // Enrollment-only device:
                // - Keep START ENROLLMENT
                // - Disable AUTH MODE button (backend would 400 anyway)
                authModeBtn.disabled = true;
                authModeBtn.title = 'This device is configured as ENROLLMENT-ONLY';

                // Optional: clarify in the status log once
                updateStatusLog('Device role: ENROLLMENT-ONLY (AUTH MODE DISABLED)', 'info');
            } else if (data.device_role.toLowerCase() === 'auth') {
                // Auth / Turnstile device
                authModeBtn.disabled = false;
                authModeBtn.title = '';
            }
        }
    } catch (e) {
        console.error('Error applying device_role UI logic:', e);
    }
}

// --- NEW: Render Camera List and Dropdown ---
function renderCameraList(cameras) {
    const listContainer = document.getElementById('cameraListContainer');
    if (!listContainer) return;

    if (cameras.length === 0) {
        listContainer.innerHTML = '<div class="camera-item">No cameras connected</div>';
        return;
    }

    listContainer.innerHTML = cameras.map(cam => {
        const statusClass = cam.ready ? 'ready' : (cam.mode === 'enroll' ? 'enroll' : 'offline');
        const statusText = cam.mode === 'enroll' ? 'ENROLLING' : (cam.ready ? 'READY' : 'OFFLINE');
        
        return `
        <div class="camera-item">
            <div class="camera-info">
                <span class="camera-name">${cam.name.toUpperCase()}</span>
                <span class="camera-type badge badge-info">${cam.type || 'N/A'}</span>
            </div>
            <div class="camera-status">
                <span class="status-dot ${statusClass}"></span>
                <span class="status-text">${statusText}</span>
            </div>
        </div>`;
    }).join('');
}

function updateCameraDropdown(cameras) {
    const selector = document.getElementById('enrollCameraSelector');
    if (!selector) return;

    // Check if we need to rebuild options (simple check based on length)
    // In a production app, we might diff options, but this is fine for stats polling
    const currentVal = selector.value;
    
    // Clear and rebuild
    selector.innerHTML = '';
    
    if (cameras.length === 0) {
        const opt = document.createElement('option');
        opt.value = "";
        opt.textContent = "No cameras available";
        selector.appendChild(opt);
        return;
    }

    cameras.forEach(cam => {
        const opt = document.createElement('option');
        opt.value = cam.name;
        // Mark if it's currently in enroll mode for clarity
        const enrollMark = cam.mode === 'enroll' ? ' (Currently Enrolling)' : '';
        opt.textContent = `${cam.name} [${cam.type}]${enrollMark}`;
        selector.appendChild(opt);
    });

    // Restore selection if possible, otherwise default to first
    if (currentVal && cameras.some(c => c.name === currentVal)) {
        selector.value = currentVal;
    }
}

// User selection functions
async function loadUsers(event) {
    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        const response = await fetch('/api/users');
        const data = await response.json();

        if (response.ok && data.success) {
            users = data.users;
            document.getElementById('selectUserBtn').disabled = false;
            updateUserStatus(`Loaded ${data.total} users from local database`);
            showToast(`LOADED ${data.total} USERS`, 'success');
        } else {
            showToast(data.error || 'FAILED TO LOAD USERS', 'error');
            updateUserStatus('Failed to load users from local database');
        }
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        updateUserStatus('Network error loading users');
        console.error('Load users error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

function showUserSelector() {
    if (users.length === 0) {
        showToast('LOAD USERS FIRST', 'warning');
        return;
    }

    document.getElementById('userSelectorContainer').style.display = 'block';
    renderUsers(users);
    document.getElementById('userSearch').focus();
}

function hideUserSelector() {
    document.getElementById('userSelectorContainer').style.display = 'none';
    selectedUser = null;
    document.getElementById('enrollBtn').disabled = true;
}

function renderUsers(userList) {
    const container = document.getElementById('userListContainer');

    if (userList.length === 0) {
        container.innerHTML = '<div class="no-users">No users found</div>';
        return;
    }

    container.innerHTML = userList.map(user => `
        <div class="user-item ${selectedUser?.id === user.id ? 'selected' : ''}"
             onclick="selectUser('${user.id}')">
            <div class="user-info">
                <div class="user-name">${user.name}</div>
                <div class="user-details">ID: ${user.member_id} | ${user.email || 'No email'}</div>
                <div class="user-status">
                    Status: ${user.status} |
                    Biometric: ${user.has_biometric ? '✅ Enrolled' : '❌ Not enrolled'}
                </div>
            </div>
        </div>
    `).join('');
}

function selectUser(userId) {
    selectedUser = users.find(u => u.id === userId);
    if (selectedUser) {
        document.getElementById('enrollBtn').disabled = false;
        renderUsers(users); // Re-render to show selection
        updateUserStatus(`Selected: ${selectedUser.name} (${selectedUser.member_id})`);
    }
}

async function enrollSelectedUser(event) {
    if (!selectedUser) {
        showToast('NO USER SELECTED', 'warning');
        return;
    }

    // Get selected camera
    const cameraSelect = document.getElementById('enrollCameraSelector');
    const selectedGate = cameraSelect ? cameraSelect.value : null;

    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        const response = await fetch('/api/enroll', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                user_id: selectedUser.member_id,
                user_name: selectedUser.name,
                email: selectedUser.email,
                gate: selectedGate // Send gate info
            })
        });

        const result = await response.json();

        if (response.ok && result.success) {
            showToast(`ENROLLMENT STARTED: ${selectedUser.name}`, 'success');
            updateUserStatus(`Enrolling: ${selectedUser.name} on ${selectedGate || 'Primary'}`);
            hideUserSelector();
            updateModeDisplay(result.mode);
        } else {
            showToast(result.error || 'ENROLLMENT FAILED', 'error');
        }
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        console.error('Enrollment error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

function updateUserStatus(message) {
    const statusBox = document.getElementById('userStatus');
    const timestamp = new Date().toLocaleTimeString();
    statusBox.textContent = `[${timestamp}] ${message}`;
}

// Search functionality
document.addEventListener('DOMContentLoaded', function() {
    const searchInput = document.getElementById('userSearch');
    if (searchInput) {
        searchInput.addEventListener('input', function() {
            const searchTerm = this.value.toLowerCase();
            const filteredUsers = users.filter(user =>
                user.name.toLowerCase().includes(searchTerm) ||
                user.member_id.toLowerCase().includes(searchTerm) ||
                (user.email && user.email.toLowerCase().includes(searchTerm))
            );
            renderUsers(filteredUsers);
        });
    }
});

// Attendance settings functions
async function syncAttendance(event) {
    const button = event?.target;
    if (button) setLoading(button, true);

    try {
        const response = await fetch('/api/attendance/sync', { method: 'POST' });
        const data = await response.json();

        if (response.ok && data.success) {
            showToast(`SYNCED ${data.synced_count} RECORDS`, 'success');
            if (data.failed_count > 0) {
                showToast(`WARNING: ${data.failed_count} FAILED`, 'warning');
            }
            loadStats();
        } else {
            showToast(data.error || 'SYNC FAILED', 'error');
        }
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        console.error('Sync error:', error);
    } finally {
        if (button) setLoading(button, false);
    }
}

async function showAttendanceSettings() {
    try {
        const response = await fetch('/api/settings/attendance');
        const data = await response.json();

        if (!response.ok || !data.success) {
            showToast('FAILED TO LOAD SETTINGS', 'error');
            return;
        }

        const settings = data.settings;

        // Populate modal form with current settings
        document.getElementById('deviceTypeInput').value = settings.device_type.toUpperCase();
        document.getElementById('autoCheckoutEnabled').value = settings.auto_checkout_enabled.toString();
        document.getElementById('autoCheckoutTimeout').value = settings.auto_checkout_timeout_hours;
        document.getElementById('syncIntervalInput').value = settings.attendance_sync_interval_hours;
        document.getElementById('heartbeatInterval').value = settings.heartbeat_interval_minutes;
        document.getElementById('unsyncedRecords').textContent = settings.unsynced_count;

        // Show modal
        document.getElementById('attendanceSettingsModal').style.display = 'block';
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        console.error('Settings error:', error);
    }
}

function closeAttendanceSettings() {
    document.getElementById('attendanceSettingsModal').style.display = 'none';
}

async function saveAttendanceSettings(event) {
    event.preventDefault();

    const formData = {
        auto_checkout_enabled: document.getElementById('autoCheckoutEnabled').value === 'true',
        auto_checkout_timeout_hours: parseFloat(document.getElementById('autoCheckoutTimeout').value),
        attendance_sync_interval_hours: parseFloat(document.getElementById('syncIntervalInput').value),
        heartbeat_interval_minutes: parseFloat(document.getElementById('heartbeatInterval').value)
    };

    try {
        const response = await fetch('/api/settings/attendance', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(formData)
        });

        const data = await response.json();

        if (response.ok && data.success) {
            showToast('SETTINGS SAVED SUCCESSFULLY', 'success');
            closeAttendanceSettings();
            loadStats(); // Refresh stats to show updated values
        } else {
            showToast(data.error || 'FAILED TO SAVE SETTINGS', 'error');
        }
    } catch (error) {
        showToast('NETWORK ERROR', 'error');
        console.error('Save settings error:', error);
    }
}

// Initialize the page
document.addEventListener('DOMContentLoaded', function() {
    // Load initial data immediately
    loadStats();
    refreshLogs();
    getCurrentMode();

    // Load initial data after loading screen
    setTimeout(() => {
        loadStats();
        refreshLogs();
        getCurrentMode();
    }, 1500);

    // Set up auto-refresh every 10 seconds for stats
    setInterval(() => {
        if (!isLoading) {
            loadStats();
            getCurrentMode();
        }
    }, 10000);

    // Set up attendance settings form submission
    const attendanceForm = document.getElementById('attendanceSettingsForm');
    if (attendanceForm) {
        attendanceForm.addEventListener('submit', saveAttendanceSettings);
    }

    // Close modal when clicking outside of it
    window.addEventListener('click', function(event) {
        const modal = document.getElementById('attendanceSettingsModal');
        if (event.target === modal) {
            closeAttendanceSettings();
        }
    });
});