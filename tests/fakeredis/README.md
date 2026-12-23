Running FakeRedis tests on Dragonfly
====================================

FakeRedis is a Python library that provides a full implementation of the Redis protocol. It is useful for testing Redis
clients and for running Redis commands in Python code without having a running Redis server.

The tests in this directory are running against FakeRedis and against a dragonfly instance.
The results are then compared to ensure that the two implementations are consistent.

## Prerequisites

- Python 3.10 or above is required to run the tests.
- Poetry is required to install the dependencies.
- A dragonfly instance running on port 6380.

## Setup environment

1. Install Poetry by following the instructions at https://python-poetry.org/docs/#installation.
2. From the root directory of the tests (`dragonfly/tests/fakeredis`) run `poetry env use python3.10` (or higher) to
   create a virtual environment for Python 3.10.
3. Run `poetry install` to install the dependencies.
4. Run `poetry run pytest -v` to run all the tests.
5. Or alternatively, run `poetry run pytest -v test/{test-name}` to run a specific set of tests.

## Tests

The tests under `test/` are copied from the [fakeredis-py][2] repository at the tag matching the `fakeredis` version
pinned in `pyproject.toml` (currently `v2.41.0`). Every test runs against both fakeredis and dragonfly, with RESP2 and
RESP3 connections.

- `test_mixins/*.py`: Tests for generic commands: bitmap, geo, hash, list, pubsub, scripting, streams, string, etc.
  `test_mixins/test_specific_redis_versions/` holds tests for commands added in specific Redis versions.
- `test_stack/*.py`: Tests for the stack commands: JSON, bloom filter, cuckoo filter, CMS, TDigest, time-series, top-k.
- `test_dragonfly/*.py`: Tests for dragonfly-specific commands and behaviors (`CL.THROTTLE`, `SADDEX`, ...).
- `test_async/*.py`: Tests using the asyncio clients.
- `test_hypothesis/*.py`: Hypothesis tests for the mixins commands. These tests are using [hypothesis][1] and generate
  random tests with edge cases. Note these tests take significantly more time to run.
- `test_dragonfly_local/*.py`: Tests that exist only in dragonfly and are not part of fakeredis-py. Some keep
  fakeredis-py tests running against dragonfly where a whole test or module is excluded from it: `test_cms.py` runs the
  CMS tests with one assertion adapted, `test_hypothesis_hash.py` the hash machine without the HPERSIST dragonfly
  lacks, and `test_hypothesis_zset.py` the zset machine with a COUNT on every ZPOPMIN/ZPOPMAX.

`dragonfly_skips.py`, next to `test/`, is a pytest plugin skipping, when the real server is dragonfly, the real-server
variants of tests where dragonfly main already behaves differently than fakeredis, which emulates the latest dragonfly
release. Each entry gives the reason. The run fails if an entry names a test that no longer exists.

### Updating to a newer fakeredis version

1. Bump `fakeredis` in `pyproject.toml` and run `poetry lock`.
2. Replace `test/` (except `test_dragonfly_local/`) with the `test/` directory of fakeredis-py at the matching tag,
   leaving out `test_internals/`, `test_kividb/`, `test_valkey/` and `test_tcp_server/`, which do not run against a
   real server, and `CLAUDE.md`, which holds notes for fakeredis-py contributors.
3. Change the real server port from `6390` to `6380`: `grep -rl 6390 test | xargs sed -i 's/\b6390\b/6380/g'`.
4. Reapply the local fixes, unless fakeredis-py already has them: `conftest.py` must accept the `df-dev` version a
   dragonfly built from source reports, and `testtools.py` must not import `lupa` just to probe for it (pyflakes).
5. Format the files with black, from the repository root:
   `pre-commit run --files $(git ls-files -co --exclude-standard tests/fakeredis/test)`.
6. Run the tests against a dragonfly built from main with the skips turned off,
   `poetry run pytest -p no:dragonfly_skips test/`, and remove the entries of `dragonfly_skips.py` whose variants
   pass. Then run the tests again as usual: they must all pass or be skipped.

## General info

- `@pytest.mark.unsupported_server_types("dragonfly")` decorator indicates to pytest that the test should not run on
  dragonfly.
  - Some tests are skipped because the commands are CURRENTLY not supported (e.g., `GEORADIUS`).
  - Others are skipped because dragonfly intentionally behaves differently, usually with a comment explaining why.
- `@pytest.mark.supported_server_versions(min_redis_ver=..., max_redis_ver=...)` skips tests for Redis versions other
  than the `redis_version` dragonfly reports.

[1]: https://hypothesis.readthedocs.io/en/latest/
[2]: https://github.com/cunla/fakeredis-py
