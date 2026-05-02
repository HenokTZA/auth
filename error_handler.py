#!/usr/bin/env python3
import logging
import traceback
import functools
import asyncio
from typing import Any, Callable, Optional, Dict, Union
from datetime import datetime
from enum import Enum

logger = logging.getLogger(__name__)

class ErrorSeverity(Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

class ErrorCategory(Enum):
    DATABASE = "database"
    NETWORK = "network"
    AUTHENTICATION = "authentication"
    VALIDATION = "validation"
    HARDWARE = "hardware"
    SYSTEM = "system"
    USER_INPUT = "user_input"
    EXTERNAL_API = "external_api"

class GymManagementError(Exception):   
    def __init__(self, message: str, category: ErrorCategory = ErrorCategory.SYSTEM,
                 severity: ErrorSeverity = ErrorSeverity.MEDIUM, 
                 error_code: Optional[str] = None, 
                 details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.message = message
        self.category = category
        self.severity = severity
        self.error_code = error_code
        self.details = details or {}
        self.timestamp = datetime.utcnow().isoformat()
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "error": self.message,
            "category": self.category.value,
            "severity": self.severity.value,
            "error_code": self.error_code,
            "details": self.details,
            "timestamp": self.timestamp
        }

class DatabaseError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.HIGH, **kwargs):
        super().__init__(message, ErrorCategory.DATABASE, severity, **kwargs)

class NetworkError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.MEDIUM, **kwargs):
        super().__init__(message, ErrorCategory.NETWORK, severity, **kwargs)

class AuthenticationError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.HIGH, **kwargs):
        super().__init__(message, ErrorCategory.AUTHENTICATION, severity, **kwargs)

class ValidationError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.LOW, **kwargs):
        super().__init__(message, ErrorCategory.VALIDATION, severity, **kwargs)

class HardwareError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.HIGH, **kwargs):
        super().__init__(message, ErrorCategory.HARDWARE, severity, **kwargs)

class ExternalAPIError(GymManagementError):
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.MEDIUM, **kwargs):
        super().__init__(message, ErrorCategory.EXTERNAL_API, severity, **kwargs)

class ErrorHandler:    
    def __init__(self, db_service=None):
        self.db_service = db_service
        self.error_counts = {}
        self.last_error_times = {}
    
    def log_error(self, error: Exception, context: Optional[Dict[str, Any]] = None,
                  component: Optional[str] = None) -> None:
        try:
            error_info = {
                "error_type": type(error).__name__,
                "error_message": str(error),
                "component": component or "unknown",
                "context": context or {},
                "timestamp": datetime.utcnow().isoformat(),
                "traceback": traceback.format_exc()
            }
            
            if isinstance(error, GymManagementError):
                log_level = self._get_log_level(error.severity)
                error_info.update(error.to_dict())
            else:
                log_level = logging.ERROR
                error_info["severity"] = ErrorSeverity.MEDIUM.value
                error_info["category"] = ErrorCategory.SYSTEM.value
            
            logger.log(log_level, f"Error in {component or 'unknown'}: {str(error)}", 
                      extra={"error_info": error_info})
            
            if self.db_service:
                try:
                    self.db_service.log_event(
                        level=log_level.name,
                        message=str(error),
                        component=component,
                        metadata=str(error_info)
                    )
                except Exception as db_error:
                    logger.error(f"Failed to log error to database: {db_error}")
            
            error_key = f"{type(error).__name__}:{component}"
            self.error_counts[error_key] = self.error_counts.get(error_key, 0) + 1
            self.last_error_times[error_key] = datetime.utcnow()
            
        except Exception as log_error:
            logger.critical(f"Critical error in error handling: {log_error}")
    
    def _get_log_level(self, severity: ErrorSeverity) -> int:
        severity_map = {
            ErrorSeverity.LOW: logging.INFO,
            ErrorSeverity.MEDIUM: logging.WARNING,
            ErrorSeverity.HIGH: logging.ERROR,
            ErrorSeverity.CRITICAL: logging.CRITICAL
        }
        return severity_map.get(severity, logging.ERROR)
    
    def get_error_stats(self) -> Dict[str, Any]:
        return {
            "error_counts": self.error_counts.copy(),
            "last_error_times": {k: v.isoformat() for k, v in self.last_error_times.items()},
            "total_errors": sum(self.error_counts.values())
        }
    
    def reset_error_stats(self) -> None:
        """Reset error statistics."""
        self.error_counts.clear()
        self.last_error_times.clear()

error_handler = ErrorHandler()

def handle_errors(component: Optional[str] = None, 
                 reraise: bool = False,
                 default_return: Any = None):
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                error_handler.log_error(e, component=component or func.__name__)
                if reraise:
                    raise
                return default_return
        
        @functools.wraps(func)
        async def async_wrapper(*args, **kwargs):
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                error_handler.log_error(e, component=component or func.__name__)
                if reraise:
                    raise
                return default_return
        
        return async_wrapper if asyncio.iscoroutinefunction(func) else sync_wrapper
    return decorator

def safe_execute(func: Callable, *args, default_return: Any = None, 
                component: Optional[str] = None, **kwargs) -> Any:
    try:
        return func(*args, **kwargs)
    except Exception as e:
        error_handler.log_error(e, component=component or func.__name__)
        return default_return

async def safe_execute_async(func: Callable, *args, default_return: Any = None,
                           component: Optional[str] = None, **kwargs) -> Any:
    try:
        return await func(*args, **kwargs)
    except Exception as e:
        error_handler.log_error(e, component=component or func.__name__)
        return default_return

class RetryConfig:    
    def __init__(self, max_attempts: int = 3, delay: float = 1.0, 
                 backoff_factor: float = 2.0, max_delay: float = 60.0):
        self.max_attempts = max_attempts
        self.delay = delay
        self.backoff_factor = backoff_factor
        self.max_delay = max_delay

def retry_on_failure(config: RetryConfig = None, 
                    exceptions: tuple = (Exception,),
                    component: Optional[str] = None):
    if config is None:
        config = RetryConfig()
    
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            last_exception = None
            
            for attempt in range(config.max_attempts):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    if attempt == config.max_attempts - 1:
                        break
                    
                    delay = min(config.delay * (config.backoff_factor ** attempt), config.max_delay)
                    
                    error_handler.log_error(
                        e, 
                        context={"attempt": attempt + 1, "max_attempts": config.max_attempts},
                        component=component or func.__name__
                    )
                    
                    import time
                    time.sleep(delay)
            
            error_handler.log_error(
                last_exception,
                context={"final_attempt": True, "max_attempts": config.max_attempts},
                component=component or func.__name__
            )
            raise last_exception
        
        @functools.wraps(func)
        async def async_wrapper(*args, **kwargs):
            last_exception = None
            
            for attempt in range(config.max_attempts):
                try:
                    return await func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    if attempt == config.max_attempts - 1:
                        break
                    
                    delay = min(config.delay * (config.backoff_factor ** attempt), config.max_delay)
                    
                    error_handler.log_error(
                        e,
                        context={"attempt": attempt + 1, "max_attempts": config.max_attempts},
                        component=component or func.__name__
                    )
                    
                    await asyncio.sleep(delay)
            
            error_handler.log_error(
                last_exception,
                context={"final_attempt": True, "max_attempts": config.max_attempts},
                component=component or func.__name__
            )
            raise last_exception
        
        return async_wrapper if asyncio.iscoroutinefunction(func) else sync_wrapper
    return decorator

class CircuitBreaker:    
    def __init__(self, failure_threshold: int = 5, recovery_timeout: float = 60.0):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failure_count = 0
        self.last_failure_time = None
        self.state = "closed"
    
    def call(self, func: Callable, *args, **kwargs):
        if self.state == "open":
            if self._should_attempt_reset():
                self.state = "half_open"
            else:
                raise Exception("Circuit breaker is open")
        
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise e
    
    def _should_attempt_reset(self) -> bool:
        if self.last_failure_time is None:
            return True
        return (datetime.utcnow() - self.last_failure_time).total_seconds() >= self.recovery_timeout
    
    def _on_success(self):
        self.failure_count = 0
        self.state = "closed"
    
    def _on_failure(self):
        self.failure_count += 1
        self.last_failure_time = datetime.utcnow()
        
        if self.failure_count >= self.failure_threshold:
            self.state = "open"

def validate_input(data: Dict[str, Any], required_fields: List[str],
                 field_types: Optional[Dict[str, type]] = None) -> None:
    for field in required_fields:
        if field not in data:
            raise ValidationError(f"Missing required field: {field}")
        
        if data[field] is None or (isinstance(data[field], str) and not data[field].strip()):
            raise ValidationError(f"Field {field} cannot be empty")
    
    if field_types:
        for field, expected_type in field_types.items():
            if field in data and not isinstance(data[field], expected_type):
                raise ValidationError(f"Field {field} must be of type {expected_type.__name__}")

def create_error_response(error: Exception, status_code: int = 500) -> Dict[str, Any]:
    if isinstance(error, GymManagementError):
        return {
            "error": error.message,
            "error_code": error.error_code,
            "category": error.category.value,
            "severity": error.severity.value,
            "details": error.details,
            "timestamp": error.timestamp
        }, status_code
    else:
        return {
            "error": str(error),
            "error_type": type(error).__name__,
            "timestamp": datetime.utcnow().isoformat()
        }, status_code

def handle_database_error(func: Callable) -> Callable:
    return handle_errors(component="database", reraise=True)(func)

def handle_network_error(func: Callable) -> Callable:
    return handle_errors(component="network", reraise=True)(func)

def handle_api_error(func: Callable) -> Callable:
    return handle_errors(component="api", reraise=True)(func)

def handle_hardware_error(func: Callable) -> Callable:
    return handle_errors(component="hardware", reraise=True)(func)