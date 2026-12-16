"""The hypothesis zset machine of fakeredis-py, with a COUNT on every ZPOPMIN/ZPOPMAX.

`test_hypothesis/test_zset.py::test_zset` is skipped against dragonfly (see `dragonfly_skips.py`):
fakeredis still emulates the nested reply dragonfly used to send for ZPOPMIN/ZPOPMAX without a
COUNT, which dragonfly main now sends flat, as Redis does. Giving those a COUNT of 1 keeps the
machine fuzzing every other zset command against dragonfly until fakeredis catches up.
"""

import pytest

from test.conftest import ServerDetails
from test.test_hypothesis.base import Command, MachineConfig, run_machine
from test.test_hypothesis.test_zset import ZSetMachine


def _with_pop_count(command: Command) -> Command:
    name = Command.encode(command.args[0]).lower()
    if name in (b"zpopmin", b"zpopmax") and len(command.args) == 2:
        return Command(*command.args, 1)
    return command


class ZSetMachineWithPopCounts(ZSetMachine):
    base_commands = ZSetMachine.base_commands.map(_with_pop_count)


@pytest.mark.slow
def test_zset_with_pop_counts(
    real_server_details: ServerDetails, real_server_address: tuple[str, int]
):
    host, port = real_server_address
    config = MachineConfig(
        server_type=real_server_details.server_type,
        version=real_server_details.server_version,
        host=host,
        port=port,
    )
    run_machine(ZSetMachineWithPopCounts, config)
