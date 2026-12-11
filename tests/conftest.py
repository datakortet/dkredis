import uuid

import pytest


def unique(prefix):
    """A Redis key or lock name no other test run uses.

       CI points every job on a runner at the same Redis server
       (``CI_RUNNER_REDIS_HOST``), so the py313 and py314 jobs of one
       pipeline run the suite against one keyspace at the same time.
       Lower-case hex keeps the name a valid ``fetch_lock`` apiname.
    """
    return f'{prefix}_{uuid.uuid4().hex}'


@pytest.fixture
def unique_name():
    """``unique`` as a fixture: ``unique_name('x2')``."""
    return unique
