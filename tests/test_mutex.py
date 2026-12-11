"""dkredis.dkredislocks.mutex: who holds the lock, and when it is released."""
import re
import threading
import time

import pytest

from dkredis import dkredis
from dkredis.dkredislocks import mutex


@pytest.fixture
def mutex_name(unique_name):
    """A mutex name no other run uses (CI jobs share one Redis server)."""
    name = unique_name('test')
    yield name
    dkredis.connect().delete(_key(name))


def _key(name):
    # The key format is part of what is tested: a lock taken by an older
    # dkredis on the same name must be seen.
    return f'dkredis:mutex:{name}'


def test_the_lock_is_released_on_exit(mutex_name):
    with mutex(mutex_name, seconds=30):
        assert dkredis.connect().get(_key(mutex_name)) is not None
    assert dkredis.connect().get(_key(mutex_name)) is None


def test_the_token_is_random(mutex_name):
    """A uuid4 token, not the fast unique_id(), which has no process id."""
    with mutex(mutex_name, seconds=30):
        token = dkredis.connect().get(_key(mutex_name))
    assert re.fullmatch(rb'[0-9a-f]{32}', token)


def test_the_next_caller_gets_the_lock_at_once(mutex_name):
    """A released lock does not make the next caller wait.

       Before the fix a valid lock was never released on exit, so the next
       caller waited until it expired (here: timed out).
    """
    with mutex(mutex_name, seconds=30):
        pass
    t0 = time.time()
    with mutex(mutex_name, seconds=30, timeout=2, waitsecs=1):
        pass
    assert time.time() - t0 < 1


def test_the_lock_is_released_when_the_block_raises(mutex_name):
    with pytest.raises(ZeroDivisionError):
        with mutex(mutex_name, seconds=30):
            1 / 0                               # noqa
    assert dkredis.connect().get(_key(mutex_name)) is None


def test_a_timed_out_caller_leaves_the_holders_lock_alone(mutex_name):
    """Neither deletes the holder's lock nor shortens its expiry."""
    r = dkredis.connect()
    r.set(_key(mutex_name), 'the-holder', ex=30)
    with pytest.raises(dkredis.Timeout):
        with mutex(mutex_name, seconds=1, timeout=1, waitsecs=0.2):
            pass                                # pragma: no cover
    assert r.get(_key(mutex_name)) == b'the-holder'
    assert r.pttl(_key(mutex_name)) > 25000


def test_no_try_after_the_deadline(mutex_name):
    """A ``waitsecs`` longer than ``timeout`` does not try again late.

       The holder's lock runs out after the deadline but before
       ``waitsecs``: a try after the sleep would get it, past the timeout.
    """
    r = dkredis.connect()
    r.set(_key(mutex_name), 'the-holder', px=1500)
    t0 = time.monotonic()
    with pytest.raises(dkredis.Timeout):
        with mutex(mutex_name, seconds=30, timeout=1, waitsecs=5):
            pass                                # pragma: no cover
    assert time.monotonic() - t0 < 1.4
    assert r.get(_key(mutex_name)) == b'the-holder'


def test_the_lock_expires_after_seconds(mutex_name):
    """The lock carries a Redis expiry of ``seconds``.

       A holder that crashes inside the block (or passes ``unlock=False``)
       frees the name when that runs out.
    """
    r = dkredis.connect()
    with mutex(mutex_name, seconds=5):
        assert 0 < r.pttl(_key(mutex_name)) <= 5000


def test_unlock_false_keeps_the_lock_until_it_expires(mutex_name):
    with mutex(mutex_name, seconds=30, unlock=False):
        pass
    assert dkredis.connect().get(_key(mutex_name)) is not None


def test_a_lock_that_expired_inside_the_block_is_not_deleted(mutex_name):
    """Once our lock has expired someone else may hold the name."""
    r = dkredis.connect()
    with mutex(mutex_name, seconds=1):
        time.sleep(1.2)
        # nx: proves our lock is gone before the next holder takes it
        assert r.set(_key(mutex_name), 'the-next-holder', ex=30, nx=True)
    assert r.get(_key(mutex_name)) == b'the-next-holder'


def test_a_key_without_expiry_does_not_block_forever(mutex_name):
    """A key with no TTL (the old timestamp mutex wrote those) gets one."""
    r = dkredis.connect()
    r.set(_key(mutex_name), '1796220000.0')
    with mutex(mutex_name, seconds=1, timeout=5, waitsecs=0.2):
        pass
    assert r.get(_key(mutex_name)) is None


def test_mutex_takes_a_connection(mutex_name):
    r = dkredis.connect()
    with mutex(mutex_name, seconds=30, cn=r):
        assert r.get(_key(mutex_name)) is not None
    assert r.get(_key(mutex_name)) is None


def test_mutual_exclusion_between_threads(mutex_name):
    """Only one thread at a time is inside the block."""
    inside = []
    overlaps = []
    done = []
    errors = []

    def work():
        try:
            for _ in range(5):
                with mutex(mutex_name, seconds=10, timeout=30,
                           waitsecs=0.01):
                    inside.append(1)
                    if len(inside) > 1:
                        overlaps.append(1)
                    time.sleep(0.01)
                    inside.pop()
                    done.append(1)
        except Exception as exc:                # noqa
            errors.append(exc)

    threads = [threading.Thread(target=work) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert len(done) == 25
    assert overlaps == []
