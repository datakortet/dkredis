"""Fast tests of dkredis (no timeout tests).
"""
import os
import dkredis
import pytest

import dkredis.utils

from .conftest import unique


@pytest.fixture
def cn():
    return dkredis.connect()


def test_now_later():
    assert dkredis.utils.now() < dkredis.utils.later(5)


def test_convert_to_bytes():
    # Test when input is already bytes
    bytes_input = b'test bytes'
    assert dkredis.utils.convert_to_bytes(bytes_input) == bytes_input

    # Test when input is a string
    str_input = 'test string'
    assert dkredis.utils.convert_to_bytes(str_input) == str_input.encode('utf-8')

    # Test when input is an int
    int_input = 123
    assert dkredis.utils.convert_to_bytes(int_input) == str(int_input).encode('utf-8')

    # Test when input is a complex object e.g. a dictionary
    dict_input = {'key': 'value'}
    assert dkredis.utils.convert_to_bytes(dict_input) == str(dict_input).encode('utf-8')


def test_unique_id_is_unique():
    ids = {dkredis.utils.unique_id(fast=True) for _ in range(1000)}
    assert len(ids) == 1000

    ids = {dkredis.utils.unique_id(fast=False) for _ in range(1000)}
    assert len(ids) == 1000


def test_mhkeyget(cn):
    "Test of mhkeyget-function."
    p = unique('lock')
    assert cn.hset(f'{p}.a', key='x', value=1)
    assert cn.hset(f'{p}.b', key='x', value=2)
    assert cn.hset(f'{p}.c', key='x', value=3)
    all_locks = {f'{p}.a': '1', f'{p}.c': '3', f'{p}.b': '2'}
    assert dkredis.mhkeyget(f'{p}.*', 'x') == all_locks
    assert cn.delete(f'{p}.a', f'{p}.b', f'{p}.c')


def test_update(cn):
    k = unique('testupdate')
    cn.set(k, 42)
    assert dkredis.update(k, lambda x: int(x)+42, cn=cn) == 84
    assert cn.get(k) == b'84'
    cn.delete(k)


def test_setmax(cn):
    k = unique('testsetmax')
    cn.set(k, 'hello')
    assert dkredis.setmax(k, 'world', cn=cn) == 'world'
    cn.delete(k)
    # cn.set('testsetmax', 1)
    # assert dkredis.setmax('testsetmax', 2, cn=cn) == 2


def test_setmin(cn):
    k = unique('testsetmin')
    cn.set(k, 'hello')
    assert dkredis.setmin(k, 'world', cn=cn) == 'hello'
    cn.delete(k)
    # cn.set('testsetmax', 1)
    # assert dkredis.setmin('testsetmax', 2, cn=cn) == 1


def test_pyval():
    k = unique('pyval')
    dkredis.set_pyval(k, 40, secs=5)
    assert dkredis.get_pyval(k) + 2 == 42


def test_pop_pyval(cn):
    k = unique('testpoppyval')
    dkredis.set_pyval(k, 42)
    v = dkredis.pop_pyval(k, cn=cn)
    assert v == 42
    assert cn.keys(k) == []


def test_dict(cn):
    k = unique('testdict')
    dkredis.set_dict(k, dict(hello='world'), secs=5, cn=cn)
    assert dkredis.get_dict(k, cn=cn) == {'hello': 'world'}
