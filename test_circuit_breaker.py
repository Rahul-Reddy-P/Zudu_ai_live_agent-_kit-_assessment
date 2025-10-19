
import time
from app.utils.circuit_breaker import CircuitBreaker

def test_circuit_breaker_opens_and_half_opens():
    cb = CircuitBreaker(failure_threshold=2, window_seconds=10, half_open_after=1)
    assert cb.can_pass()
    cb.on_failure()
    assert cb.can_pass()  # still closed
    cb.on_failure()       # reaches threshold
    assert not cb.can_pass()  # open now
    time.sleep(1.1)
    assert cb.can_pass()  # half-open after wait
    cb.on_success()
    assert cb.can_pass()  # closed again
