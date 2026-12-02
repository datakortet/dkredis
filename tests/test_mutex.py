"""dkredis.dkredislocks.mutex: who holds the lock, and when it is released."""
import threading
import time
import uuid

import pytest

from dkredis import dkredis
from dkredis.dkredislocks import mutex


@pytest.fixture
def name():
    """A mutex name no other run uses (CI jobs share one Redis server)."""
    name = f'test-{uuid.uuid4().hex}'
    yield name
    dkredis.connect().delete(_key(name))


def _key(name):
    return f'dkredis:mutex:{name}'


def test_the_lock_is_released_on_exit(name):
    with mutex(name, seconds=30):
        assert dkredis.connect().get(_key(name)) is not None
    assert dkredis.connect().get(_key(name)) is None


def test_the_next_caller_gets_the_lock_at_once(name):
    """A released lock does not make the next caller wait.

       Before the fix a valid lock was never released on exit, so the next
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
    r.set(_key(name), 'the-holder', ex=30)
    with pytest.raises(dkredis.Timeout):
        with mutex(name, seconds=30, timeout=1, waitsecs=0.2):
            pass                                # pragma: no cover
    assert r.get(_key(name)) == b'the-holder'


def test_the_lock_expires_after_seconds(name):
    """The lock carries a Redis expiry of ``seconds``.

       A holder that crashes inside the block (or passes ``unlock=False``)
       frees the name when that runs out.
    """
    r = dkredis.connect()
    with mutex(name, seconds=5):
        assert 0 < r.pttl(_key(name)) <= 5000


def test_unlock_false_keeps_the_lock_until_it_expires(name):
    with mutex(name, seconds=30, unlock=False):
        pass
    assert dkredis.connect().get(_key(name)) is not None


def test_a_lock_that_expired_inside_the_block_is_not_deleted(name):
    """Once our lock has expired someone else may hold the name."""
    r = dkredis.connect()
    with mutex(name, seconds=1):
        time.sleep(1.2)
        r.set(_key(name), 'the-next-holder', ex=30)
    assert r.get(_key(name)) == b'the-next-holder'


def test_a_key_without_expiry_does_not_block_forever(name):
    """A key with no TTL (the old timestamp mutex wrote those) gets one."""
    r = dkredis.connect()
    r.set(_key(name), '1796220000.0')
    with mutex(name, seconds=1, timeout=5, waitsecs=0.2):
        pass
    assert r.get(_key(name)) is None


def test_mutual_exclusion_between_threads(name):
    """Only one thread at a time is inside the block."""
    inside = []
    overlaps = []

    def work():
        for _ in range(5):
            with mutex(name, seconds=10, timeout=30, waitsecs=0.01):
                inside.append(1)
                if len(inside) > 1:
                    overlaps.append(1)
                time.sleep(0.01)
                inside.pop()

    threads = [threading.Thread(target=work) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert overlaps == []
