"""dkredis.dkredislocks.mutex: who holds the lock, and when it is released."""
import time
import uuid

import pytest

from dkredis import dkredis
from dkredis.dkredislocks import mutex
from dkredis.utils import later


@pytest.fixture
def name():
    """A mutex name no other run uses (CI jobs share one Redis server)."""
    name = f'test-{uuid.uuid4().hex}'
    yield name
    dkredis.connect().delete(f'dkredis:mutex:{name}')


def _key(name):
    return f'dkredis:mutex:{name}'


def test_the_lock_is_released_on_exit(name):
    with mutex(name, seconds=30):
        assert dkredis.connect().get(_key(name)) is not None
    assert dkredis.connect().get(_key(name)) is None


def test_the_next_caller_gets_the_lock_at_once(name):
    """Before the fix a valid lock was never released on exit, so the next
       caller waited until it expired (here: timed out).
    """
    with mutex(name, seconds=30):
        pass
    t0 = time.time()
    with mutex(name, seconds=30, timeout=2, waitsecs=1):
        pass
    assert time.time() - t0 < 1


def test_the_lock_is_released_when_the_block_raises(name):
    with pytest.raises(ZeroDivisionError):
        with mutex(name, seconds=30):
            1 / 0                               # noqa
    assert dkredis.connect().get(_key(name)) is None


def test_a_timed_out_caller_leaves_the_holders_lock_alone(name):
    r = dkredis.connect()
    r.set(_key(name), later(30))
    with pytest.raises(dkredis.Timeout):
        with mutex(name, seconds=30, timeout=1, waitsecs=0.2):
            pass                                # pragma: no cover
    assert r.get(_key(name)) is not None


def test_an_expired_lock_is_taken_over_for_seconds(name):
    """A taken-over lock lasts ``seconds``, like a fresh one, and is
       released on exit.
    """
    r = dkredis.connect()
    r.set(_key(name), later(-1))
    with mutex(name, seconds=5, timeout=2):
        held_until = float(r.get(_key(name)))
        assert held_until < later(6)
    assert r.get(_key(name)) is None


def test_unlock_false_keeps_the_lock(name):
    with mutex(name, seconds=30, unlock=False):
        pass
    assert dkredis.connect().get(_key(name)) is not None


def test_a_lock_that_expired_inside_the_block_is_not_deleted(name):
    """Once our lock has expired someone else may hold the name."""
    r = dkredis.connect()
    with mutex(name, seconds=1):
        time.sleep(1.2)
        r.set(_key(name), later(30))            # the next holder
    assert r.get(_key(name)) is not None
