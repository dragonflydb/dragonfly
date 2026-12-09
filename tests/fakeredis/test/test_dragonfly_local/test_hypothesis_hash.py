"""The hypothesis hash machine of fakeredis-py, without the HPERSIST that dragonfly lacks.

`test_hypothesis/test_hash.py::test_hash` is skipped against dragonfly (see `dragonfly_skips.py`)
because its strategies send HPERSIST, which fakeredis accepts in dragonfly mode. This machine keeps
fuzzing the other hash commands against dragonfly until it implements HPERSIST.
"""

import pytest

from test.conftest import ServerDetails
from test.test_hypothesis.base import (
    MachineConfig,
    commands,
    expires_seconds,
    fields,
    ints,
    keys,
    run_machine,
    st,
    values,
)
from test.test_hypothesis.test_hash import HashMachine

# `hash_commands` of test_hypothesis/test_hash.py without HPERSIST. Filtering HPERSIST out of it
# instead would throw away every example that draws it, which fails hypothesis' health check.
hash_commands = (
    commands(st.just("hset"), keys, st.lists(st.tuples(fields, values)))
    | commands(st.just("hdel"), keys, st.lists(fields))
    | commands(st.just("hexists"), keys, fields)
    | commands(st.just("hget"), keys, fields)
    | commands(st.sampled_from(["hgetall", "hkeys", "hvals"]), keys)
    | commands(st.just("hincrby"), keys, fields, ints)
    | commands(st.just("hlen"), keys)
    | commands(st.just("hmget"), keys, st.lists(fields))
    | commands(st.just("hsetnx"), keys, fields, values)
    | commands(st.just("hstrlen"), keys, fields)
    | commands(
        st.just("hexpire"),
        keys,
        expires_seconds,
        st.just("fields"),
        st.just(2),
        st.lists(fields, min_size=2, max_size=2, unique=True),
    )
)


class HashMachineWithoutHpersist(HashMachine):
    base_commands = hash_commands


@pytest.mark.slow
def test_hash_without_hpersist(
    real_server_details: ServerDetails, real_server_address: tuple[str, int]
):
    host, port = real_server_address
    config = MachineConfig(
        server_type=real_server_details.server_type,
        version=real_server_details.server_version,
        host=host,
        port=port,
    )
    run_machine(HashMachineWithoutHpersist, config)
