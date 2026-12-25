# AGENTS.md

Guidance for coding agents working in this repository.

## What is dkredis?

`dkredis` is a thin wrapper around `redis-py`: Python values stored with
pickle, Redis hashes, atomic updates, locking primitives, and an object
cache. It is a foundation package with no intra-`/srv` dependencies (only
`redis`). It lives on GitHub (`datakortet/dkredis`) and is published to
PyPI; in /srv it sits at `lib/core/dkredis`.

See `/srv/AGENTS.md` for environment setup and `/srv/DEVELOPING.md` for
development guidelines.

## Commands

```bash
# 314: the Python of current_venv in /srv/server.ini
dk testpackage                                   # package venv (dkredis314 etc.)
/srv/venv/dkredis314/Scripts/pytest.exe tests/
/srv/venv/dkredis314/Scripts/pytest.exe tests/ --ignore=tests/test_dkredis_slow.py
dk pylint
```

Tests need a Redis server on `localhost:6379` (or `REDIS_HOST`); start one
with `/srv/bin/start-redis.bat`. In CI every job on a runner shares one
Redis server, so tests must use unique key and lock names: use the
`unique_name` fixture / `unique()` helper in `tests/conftest.py`.
`test_dkredis_slow.py` holds the slow timing tests; the lock tests also
sleep.

CI: GitLab (`.gitlab-ci.yml`, dktools `dkbuild.yml` template with a
`redis:latest` service) and GitHub Actions (`.github/workflows/ci-cd.yml`:
flake8, Sphinx with `-W`, pytest on Python 3.13 and 3.14). The version is
in `setup.py`, `dkredis/__init__.py` and `dkbuild.yml`.

## Architecture

- **`dkredis/dkredis.py`**: `connect()` returns a `redis.StrictRedis`
  (`REDIS_HOST` / `REDIS_PASSWORD` from the environment). It passes
  `protocol=2` on purpose: redis-py 8 defaults to RESP3 and opens each
  connection with `HELLO`, which our older Redis servers don't support.
  Functions: `set_pyval` / `get_pyval` / `pop_pyval` (pickle,
  `PICKLE_PROTOCOL = 1`), `set_dict` / `get_dict` (hashes; `get_dict`
  decodes keys and values to str), `update` (WATCH/MULTI
  read-modify-write), `setmax` / `setmin`, `remove`, `remove_if` (Lua
  conditional delete), `mhkeyget` (one field from all hashes matching a
  pattern). Pass a connection as `cn=` to avoid reconnecting.
- **`dkredis/dkredislocks.py`**:
  - `fetch_lock(apiname, timeout)`: context manager against thundering
    herds on cache misses. One process gets `True` and fetches; the others
    get `False` and should fall back to stale cache, not wait for the lock.
    `SET NX EX` to acquire, Lua conditional delete to release.
  - `rate_limiting_lock(resources, seconds)`: sets all keys with `msetnx`.
  - `mutex(name, seconds, timeout, unlock, waitsecs)`: key
    `dkredis:mutex:<name>`, `SET NX PX` with a uuid token, polls every
    `waitsecs`, raises `Timeout` at the deadline, released only by its
    holder. It also expires keys with no TTL left by the timestamp-based
    mutex of 1.0.6 and earlier.
- **`dkredis/rediscache.py`**: object cache on top of `connect()`. `cache`
  (`get`, `get_value`, `put`, `remove`, `ping`; raises
  `cache.DoesNotExist`; keys are `obj-cache:<md5 of pickled key>`),
  `djangocache` (get/set facade), `Cached` (model mixin that removes
  `cache_keys` on `save()`), and the `@cached(cache_key, timeout)`
  decorator.
- **`dkredis/utils.py`**: `unique_id()` (lock tokens; `fast=False` gives a
  uuid4), `now()` / `later(n)`, `convert_to_bytes()`,
  `is_valid_identifier()`.
