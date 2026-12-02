"dkredis"

# pylint:disable=R0904
# R0904: Too many public methods
import time
import uuid

import pytest
import dkredis

import dkredis.dkredislocks


def _unique(name):
    """A key name no other test run uses.

       CI points every job on a runner at the same Redis server
       (``CI_RUNNER_REDIS_HOST``), so the py313 and py314 jobs of one
       pipeline run these tests against shared keys at the same time.
    """
    return f'{name}-{uuid.uuid4().hex}'


def test_rate_limiting_lock():
    "Test of rate_limiting_lock-function."
    x2 = _unique('x2')
    assert dkredis.dkredislocks.rate_limiting_lock([], 0.5) is True
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 1) is True
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 0.5) is False
    time.sleep(1.5)
    assert dkredis.dkredislocks.rate_limiting_lock({x2: 1}, 4) is True


def test_mutex():
    with dkredis.dkredislocks.mutex(_unique('d'), 1) as lock:
        assert lock is None
