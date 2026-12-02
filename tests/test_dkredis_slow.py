"dkredis"

# pylint:disable=R0904
# R0904: Too many public methods
import time

import pytest
import dkredis

import dkredis.dkredislocks

from .conftest import unique


def test_rate_limiting_lock():
    "Test of rate_limiting_lock-function."
    x2 = unique('x2')
    assert dkredis.dkredislocks.rate_limiting_lock([], 0.5) is True
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 1) is True
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 0.5) is False
    time.sleep(1.5)
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 4) is True


def test_mutex():
    with dkredis.dkredislocks.mutex(unique('d'), 1) as lock:
        assert lock is None
