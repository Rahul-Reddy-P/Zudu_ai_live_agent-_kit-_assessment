
import asyncio
import pytest
from app.utils.retry import retry_with_jitter, RetryError

@pytest.mark.asyncio
async def test_retry_succeeds_after_failures():
    calls = {'n': 0}
    async def fn():
        calls['n'] += 1
        if calls['n'] < 3:
            raise RuntimeError('boom')
        return 42
    result = await retry_with_jitter(fn, attempts=5, base_ms=10, max_ms=50)
    assert result == 42
    assert calls['n'] == 3

@pytest.mark.asyncio
async def test_retry_exhausts():
    async def fn():
        raise RuntimeError('always')
    with pytest.raises(RetryError):
        await retry_with_jitter(fn, attempts=3, base_ms=5, max_ms=20)
