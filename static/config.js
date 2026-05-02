// Load current configuration
async function loadConfig() {
    try {
        const response = await fetch('/api/websocket/config');
        const config = await response.json();

        document.getElementById('ws_url').value = config.ws_url || '';
        document.getElementById('api_base').value = config.api_base || '';
        document.getElementById('serial_number').value = config.serial_number || '';
        document.getElementById('channel_name').value = config.channel_name || '';
        document.getElementById('heartbeat_device_id').value = config.heartbeat_device_id || '';

        showStatus('Configuration loaded successfully', 'success');
    } catch (error) {
        showStatus('Failed to load configuration: ' + error.message, 'error');
    }
}

// Save configuration
document.getElementById('configForm').addEventListener('submit', async function(e) {
    e.preventDefault();

    const submitBtn = e.target.querySelector('button[type="submit"]');
    const originalText = submitBtn.textContent;
    submitBtn.disabled = true;
    submitBtn.textContent = 'SAVING...';

    const formData = new FormData(e.target);
    const config = Object.fromEntries(formData.entries());

    try {
        const response = await fetch('/api/websocket/config', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
            },
            body: JSON.stringify(config)
        });

        const result = await response.json();

        if (response.ok) {
            showStatus('CONFIGURATION SAVED SUCCESSFULLY - RESTART APPLICATION TO APPLY CHANGES', 'success');
        } else {
            showStatus('ERROR: ' + (result.error || 'Unknown error').toUpperCase(), 'error');
        }
    } catch (error) {
        showStatus('FAILED TO SAVE CONFIGURATION: ' + error.message.toUpperCase(), 'error');
    } finally {
        submitBtn.disabled = false;
        submitBtn.textContent = originalText;
    }
});

// Restart application
async function restartApplication() {
    if (!confirm('Are you sure you want to restart the application? This will temporarily interrupt all services.')) {
        return;
    }

    try {
        showStatus('RESTARTING APPLICATION...', 'success');

        const response = await fetch('/api/restart', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
            }
        });

        const result = await response.json();

        if (response.ok) {
            showStatus('APPLICATION RESTART INITIATED - PLEASE WAIT...', 'success');

            // Check if application is back online after restart
            setTimeout(() => {
                checkApplicationStatus();
            }, 5000);
        } else {
            showStatus('ERROR RESTARTING APPLICATION: ' + (result.error || 'Unknown error').toUpperCase(), 'error');
        }
    } catch (error) {
        showStatus('FAILED TO RESTART APPLICATION: ' + error.message.toUpperCase(), 'error');
    }
}

// Check if application is back online
async function checkApplicationStatus() {
    try {
        const response = await fetch('/api/mode');
        if (response.ok) {
            showStatus('APPLICATION RESTARTED SUCCESSFULLY', 'success');
            loadConfig(); // Reload config to show updated values
        } else {
            throw new Error('Application not ready');
        }
    } catch (error) {
        showStatus('WAITING FOR APPLICATION TO RESTART...', 'success');
        setTimeout(checkApplicationStatus, 2000);
    }
}

function showStatus(message, type) {
    const statusDiv = document.getElementById('status');
    const timestamp = new Date().toLocaleTimeString();
    statusDiv.textContent = `[${timestamp}] ${message}`;
    statusDiv.className = 'status ' + type;
    statusDiv.style.display = 'block';

    setTimeout(() => {
        statusDiv.style.display = 'none';
    }, 5000);
}

// Load configuration on page load
window.addEventListener('load', loadConfig);