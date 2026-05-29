import time
import logging
import threading
from collections import deque

logger = logging.getLogger(__name__)


class RateLimiter:
    def __init__(self, max_requests=100, window_seconds=1):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.requests = deque()
        self.lock = threading.Lock()

    def acquire(self):
        with self.lock:
            now = time.time()

            while self.requests and self.requests[0] < now - self.window_seconds:
                self.requests.popleft()

            if len(self.requests) >= self.max_requests:
                return False, self.requests[0] + self.window_seconds - now

            self.requests.append(now)
            return True, 0


class TokenBucket:
    def __init__(self, rate=50, capacity=200):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity
        self.last_update = time.time()
        self.lock = threading.Lock()

    def consume(self, tokens=1):
        with self.lock:
            now = time.time()
            elapsed = now - self.last_update
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.last_update = now

            if self.tokens >= tokens:
                self.tokens -= tokens
                return True, 0

            wait_time = (tokens - self.tokens) / self.rate
            return False, wait_time


class CircuitBreaker:
    def __init__(self, failure_threshold=5, recovery_timeout=30):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failures = 0
        self.state = "closed"
        self.open_time = None
        self.lock = threading.Lock()

    def call(self, func, *args, **kwargs):
        with self.lock:
            if self.state == "open":
                if time.time() - self.open_time > self.recovery_timeout:
                    self.state = "half_open"
                    logger.info("Circuit breaker transitioning to half-open")
                else:
                    raise CircuitBreakerOpen("Circuit breaker is open")

        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise

    def _on_success(self):
        with self.lock:
            if self.state == "half_open":
                self.state = "closed"
                self.failures = 0
                logger.info("Circuit breaker closed")

    def _on_failure(self):
        with self.lock:
            self.failures += 1
            if self.state == "half_open" or self.failures >= self.failure_threshold:
                self.state = "open"
                self.open_time = time.time()
                logger.warning("Circuit breaker opened after %d failures", self.failures)


class CircuitBreakerOpen(Exception):
    pass


_schedule_limiter = RateLimiter(max_requests=50, window_seconds=1)
_task_dispatcher = TokenBucket(rate=100, capacity=500)
_db_circuit = CircuitBreaker(failure_threshold=10, recovery_timeout=60)


def check_schedule_rate_limit():
    return _schedule_limiter.acquire()


def check_task_dispatch_rate():
    return _task_dispatcher.consume(1)


def call_with_circuit_breaker(func, *args, **kwargs):
    return _db_circuit.call(func, *args, **kwargs)
