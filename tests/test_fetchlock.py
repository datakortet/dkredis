from multiprocessing.pool import ThreadPool
import time
from uuid import uuid1, uuid4
import dkredis
from dkredis.dkredislocks import fetch_lock
from dkredis import unique_id

import pytest
from unittest.mock import Mock, call, ANY

from .conftest import unique


@pytest.fixture()
def redis_mock():
    return Mock()


def test_fetch_lock_acquired(redis_mock):
    redis_mock.set.return_value = True

    with fetch_lock('weatherapi', cn=redis_mock) as should_fetch:
        assert redis_mock.set.call_args == call('dkredis:fetchlock:weatherapi', value=ANY, ex=5, nx=True)
        assert should_fetch

    assert redis_mock.eval.called


def test_fetch_lock_not_acquired(redis_mock):
    redis_mock.set.return_value = False

    with fetch_lock('weatherapi', cn=redis_mock) as should_fetch:
        assert redis_mock.set.call_args == call('dkredis:fetchlock:weatherapi', value=ANY, ex=5, nx=True)
        assert not should_fetch

    assert not redis_mock.eval.called


def test_fetch_lock_invalid_apiname(redis_mock):
    with pytest.raises(ValueError) as exc_info:
        with fetch_lock('Invalid Apiname', cn=redis_mock):
            pass

    assert '`apiname` must be a valid lower-case python identifier, got Invalid Apiname' in str(exc_info.value)


def test_fetch_lock_releases_on_exception():
    "An exception in the with-block propagates, and releases the lock."
    cn = dkredis.connect()
    apiname = unique('raises')
    key = f'dkredis:fetchlock:{apiname}'

    with pytest.raises(ValueError):
        with fetch_lock(apiname, 30, cn=cn) as should_fetch:
            assert should_fetch
            raise ValueError('the fetch failed')

    assert not cn.exists(key)


def uniqueid_test(n=100000):
    s = set()
    for i in range(n):
        s.add(unique_id())
    assert len(s) == n


def fetch_lock_test(n=1, apiname='test'):
    with fetch_lock(apiname, 4) as lock:
        if lock:
            print('have lock test', n)
            time.sleep(1)
            print('test', n)
            return n
        else:
            print(f'no lock test: {n}')
    return 0


# NB: 1-based -- a worker that both wins the lock and returns 0 would make
#     `sum(res) > 0` depend on which thread wins the race.
def test_gallopping_herd():
    apiname = unique('herd')

    def worker(n):
        return fetch_lock_test(n, apiname)

    with ThreadPool(4) as pool:
        res = pool.map(worker, range(1, 6))
    assert sum(res) > 0
    time.sleep(2)
    with ThreadPool(4) as pool:
        res = pool.map(worker, range(1, 6))
    assert sum(res) > 0
