import time
from contextlib import contextmanager

from .utils import (
    is_valid_identifier,
    unique_id,
    convert_to_bytes,
    later,
)
from .dkredis import connect, Timeout, remove_if


@contextmanager
def fetch_lock(apiname: str, timeout=5, cn=None):
    """Use this lock to ensure that only one process is fetching
       expired cached data from an external api.

       It is important to have a timeout on the lock, so it will be released
       even if the process crashes.

       A process that doesn't get the lock should not wait for the lock, but
       should wait and try using the cached data instead.

       Usage::

            def get_weather_data():
                try:
                    return cache.get('weatherdata')
                except cache.DoesNotExist:
                    with fetch_lock('weatherapi') as should_fetch:
                        if should_fetch:
                            weatherdata = fetch_weather_data()
                            cache.put('weatherdata', weatherdata, 60)
                            return weatherdata
                        else:
                            # another process is fetching data, wait for it
                            time.sleep(1)
                            return cache.get_value('weatherdata', default=None)

    """
    if not is_valid_identifier(apiname):
        raise ValueError(
            f'`apiname` must be a valid lower-case python identifier, '
            f'got {apiname}'
        )
    key = f'dkredis:fetchlock:{apiname}'
    uniq = unique_id()
    r = cn or connect()
    if r.set(key, value=uniq, ex=timeout, nx=True):
        # We have the lock:
        # if set(..nx=True) returns True, then our value was set, and we have
        # the lock, yield to the context, then exit.

        try:
            yield True      # the client should do the fetch

        finally:
            # Release the lock:
            # The lock can have timed out while we were in the context, so we
            # need to check that we still have the lock before deleting it.
            # The get + del needs to be atomic, so we have to use a lua script.
            # See https://redis.io/commands/eval
            #
            # NB: don't `return` here -- a return inside a finally swallows
            # any exception raised inside the with-block.
            remove_if(key, uniq, cn=r)
    else:
        # Lock is already held by another process
        yield False    # the client should not do the fetch


def rate_limiting_lock(resources, seconds=30, cn=None):
    """Lock all the keys and keep them locked for ``seconds`` seconds.
       Useful e.g. to prevent sending email to the same domain more often
       than every 15 seconds.

       XXX: The keys get their expiry in a second step after ``MSETNX``,
            so a client that crashes in between leaves keys that never
            expire.

    """
    if not resources:
        return True

    resources = [convert_to_bytes(r) for r in resources]
    keys = {b'rl-lock.' + r: later(seconds) for r in resources}

    r = cn or connect()

    if r.msetnx(keys):
        with r.pipeline() as pipe:
            for key in keys:
                pipe.expire(key, seconds)
            pipe.execute()
        return True

    return False


# Give a key with no expiry one, in one step: between a separate PTTL and
# PEXPIRE the key can vanish and be taken by a new holder, whose lock the
# PEXPIRE would then shorten. (``PEXPIRE ... NX`` needs Redis 7.)
_EXPIRE_IF_PERSISTENT = """
    if redis.call('PTTL', KEYS[1]) == -1 then
        return redis.call('PEXPIRE', KEYS[1], ARGV[1])
    end
    return 0
"""


@contextmanager
def mutex(name, seconds: float = 30, timeout: float = 60,
          unlock: bool = True, waitsecs: float = 3, cn=None):
    """Hold the lock ``name`` for at most ``seconds`` seconds.

       Tries every ``waitsecs`` seconds and raises ``Timeout`` once
       ``timeout`` seconds have passed without getting it (``timeout=0``
       means an hour). The last wait is cut short so the last try falls
       at the deadline, not after it.

       The lock is the key ``'dkredis:mutex:' + name``, set with a random
       token and a Redis expiry of ``seconds`` (``SET NX PX``, the same
       scheme as :func:`fetch_lock`), so a crashed holder's lock expires on
       its own and no client clock is involved. On exit the lock is
       released, atomically and only if it still holds our token: a lock
       that expired inside the block may belong to someone else by then.
       ``unlock=False`` leaves it to expire.

       Usage::

           from dkredis.dkredislocks import mutex

           with mutex('mymutex'):
               # mutual exclusion zone ;-)

    """
    if timeout == 0:
        timeout = 60 * 60  # 1 hour

    k = f'dkredis:mutex:{name}'
    # uuid4: the fast unique_id() has no process id, so two processes on
    # one host could draw the same token.
    token = unique_id(fast=False)
    ttl_ms = max(1, int(seconds * 1000))
    deadline = time.monotonic() + timeout
    r = cn or connect()
    held = False

    try:
        while not r.set(k, token, px=ttl_ms, nx=True):
            # A key with no expiry (left by the timestamp-based mutex of
            # dkredis 1.0.6 and earlier) would block forever: let it expire.
            r.eval(_EXPIRE_IF_PERSISTENT, 1, k, ttl_ms)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise Timeout()
            time.sleep(min(waitsecs, remaining))
        held = True

        yield

    finally:
        if unlock and held:
            remove_if(k, token, cn=r)
