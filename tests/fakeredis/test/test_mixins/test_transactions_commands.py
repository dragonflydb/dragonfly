from collections.abc import Callable
from typing import Any

import pytest
import redis
import redis.client
import valkey

from fakeredis._typing import ClientType
from test import testtools
from test.conftest import ServerDetails


def test_multiple_successful_watch_calls(r: ClientType):
    p = r.pipeline()
    p.watch("bam")
    p.multi()
    p.set("foo", "bar")
    # Check that the watched keys buffer has been emptied.
    p.execute()

    # bam is no longer being watched, so it's ok to modify it now.
    p.watch("foo")
    r.set("bam", "boo")
    p.multi()
    p.set("foo", "bats")
    assert p.execute() == [True]


def test_watch_state_is_cleared_after_abort(r: ClientType):
    # redis-py's pipeline handling and connection pooling interferes with this test, so raw commands are used instead.
    testtools.raw_command(r, "watch", "foo")
    testtools.raw_command(r, "multi")
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "mget")  # Wrong number of arguments
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "exec")

    assert isinstance(
        ctx.value, (redis.exceptions.ExecAbortError, valkey.exceptions.ExecAbortError)
    )
    testtools.raw_command(r, "set", "foo", "bar")  # Should NOT trigger the watch from earlier
    testtools.raw_command(r, "multi")
    testtools.raw_command(r, "set", "abc", "done")
    testtools.raw_command(r, "exec")

    assert r.get("abc") == b"done"


def test_pipeline_transaction_shortcut(r: ClientType):
    # This example taken pretty much from the redis-py documentation.
    r.set("OUR-SEQUENCE-KEY", 13)
    calls = []

    def client_side_incr(pipe: redis.client.Pipeline):
        calls.append((pipe,))
        current_value = pipe.get("OUR-SEQUENCE-KEY")
        next_value = int(current_value) + 1

        if len(calls) < 3:
            # Simulate a change from another thread.
            r.set("OUR-SEQUENCE-KEY", next_value)

        pipe.multi()
        pipe.set("OUR-SEQUENCE-KEY", next_value)

    res = r.transaction(client_side_incr, "OUR-SEQUENCE-KEY")

    assert res == [True]
    assert int(r.get("OUR-SEQUENCE-KEY")) == 16
    assert len(calls) == 3


def test_pipeline_transaction_value_from_callable(r: ClientType):
    def callback(pipe: redis.client.Pipeline):
        # No need to do anything here since we only want the return value
        return "OUR-RETURN-VALUE"

    res = r.transaction(callback, "OUR-SEQUENCE-KEY", value_from_callable=True)
    assert res == "OUR-RETURN-VALUE"


def test_pipeline_empty(r: ClientType):
    p = r.pipeline()
    assert len(p) == 0


def test_pipeline_length(r: ClientType):
    p = r.pipeline()
    p.set("baz", "quux").get("baz")
    assert len(p) == 2


def test_pipeline_no_commands(r: ClientType):
    # Prior to 3.4, redis-py's execute is a nop if there are no commands queued, so it succeeds even if watched keys
    # have been changed.
    r.set("foo", "1")
    p = r.pipeline()
    p.watch("foo")
    r.set("foo", "2")
    with pytest.raises(Exception) as ctx:
        p.execute()

    assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))


def test_pipeline_failed_transaction(r: ClientType):
    p = r.pipeline()
    p.multi()
    p.set("foo", "bar")
    # Deliberately induce a syntax error
    p.execute_command("set")
    # It should be an ExecAbortError, but redis-py tries to DISCARD after the failed EXEC, which raises a ResponseError.
    with pytest.raises(Exception) as ctx:
        p.execute()
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert not r.exists("foo")


def test_pipeline_srem_no_change(r: ClientType):
    # A regression test for a case picked up by hypothesis tests.
    p = r.pipeline()
    p.watch("foo")
    r.srem("foo", "bar")
    p.multi()
    p.set("foo", "baz")
    p.execute()
    assert r.get("foo") == b"baz"


# The behaviour changed in redis 6.0 (see https://github.com/redis/redis/issues/6594).
@pytest.mark.supported_server_versions(min_redis_ver="6.0")
def test_pipeline_move(r: ClientType):
    # A regression test for a case picked up by hypothesis tests.
    r.set("foo", "bar")
    p = r.pipeline()
    p.watch("foo")
    r.move("foo", 1)
    # Ensure the transaction isn't empty, which had different behaviour in older versions of redis-py.
    p.multi()
    p.set("bar", "baz")
    with pytest.raises(Exception) as ctx:
        p.execute()

    assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))


@pytest.mark.supported_server_versions(min_redis_ver="6.0.6")
def _exec_takes_conditions(details: ServerDetails) -> bool:
    """Whether EXEC accepts the IFEQ/IFNE/NX/XX conditions Valkey 9.2 added."""
    return details.server_type == "valkey" and details.server_version >= (9, 2)


def test_exec_bad_arguments(r: ClientType, real_server_details: ServerDetails):
    with pytest.raises(Exception) as ctx:
        r.execute_command("exec", "blahblah")
    if _exec_takes_conditions(real_server_details):
        # Arguments are conditions now, and EXEC wants a transaction before it looks at them.
        assert isinstance(ctx.value, testtools.RESPONSE_ERRORS)
        assert str(ctx.value) == "EXEC without MULTI"
    else:
        # Redis 6.0.6 changed the behaviour of exec so that it always fails with EXECABORT, even when it's just bad
        # syntax.
        assert isinstance(
            ctx.value, (redis.exceptions.ExecAbortError, valkey.exceptions.ExecAbortError)
        )


@pytest.mark.supported_server_versions(min_valkey_ver="9.2")
@pytest.mark.unsupported_server_types("redis", "dragonfly", "kividb")
@pytest.mark.parametrize("condition", [["IFEQ", "k"], ["NX"], ["NX", "k", "extra"], ["BOGUS", "k"]])
def test_exec_invalid_condition_syntax(r: ClientType, condition: list[str]):
    r.execute_command("multi")
    r.execute_command("set", "a", "1")
    with pytest.raises(Exception) as ctx:
        r.execute_command("exec", *condition)
    assert isinstance(
        ctx.value, (redis.exceptions.ExecAbortError, valkey.exceptions.ExecAbortError)
    )
    assert str(ctx.value) == "Transaction discarded because of: invalid check condition syntax"
    # The transaction is gone.
    with pytest.raises(Exception, match="EXEC without MULTI"):
        r.execute_command("exec")
    assert r.get("a") is None


@pytest.mark.supported_server_versions(min_redis_ver="6.0.6")
def test_exec_bad_arguments_abort(r: ClientType):
    r.execute_command("multi")
    with pytest.raises(Exception) as ctx:
        r.execute_command("exec", "blahblah")
    assert isinstance(
        ctx.value, (redis.exceptions.ExecAbortError, valkey.exceptions.ExecAbortError)
    )
    # Should have aborted the transaction, so we can run another one
    p = r.pipeline()
    p.multi()
    p.set("bar", "baz")
    p.execute()
    assert r.get("bar") == b"baz"


def test_pipeline(r: ClientType):
    # The pipeline method returns an object for issuing multiple commands in a batch.
    p = r.pipeline()
    p.watch("bam")
    p.multi()
    p.set("foo", "bar").get("foo")
    p.lpush("baz", "quux")
    p.lpush("baz", "quux2").lrange("baz", 0, -1)
    res = p.execute()

    # Check return values returned as list.
    assert res == [True, b"bar", 1, 2, [b"quux2", b"quux"]]

    # Check side effects happened as expected.
    assert r.lrange("baz", 0, -1) == [b"quux2", b"quux"]

    # Check that the command buffer has been emptied.
    assert p.execute() == []


def test_pipeline_ignore_errors(r: ClientType):
    """Test the pipeline ignoring errors when asked."""
    with r.pipeline() as p:
        p.set("foo", "bar")
        p.rename("baz", "bats")
        with pytest.raises(Exception) as ctx:
            p.execute()
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert [] == p.execute()
    with r.pipeline() as p:
        p.set("foo", "bar")
        p.rename("baz", "bats")
        res = p.execute(raise_on_error=False)

        assert [] == p.execute()

        assert len(res) == 2
        assert isinstance(res[1], (redis.exceptions.ResponseError, valkey.ResponseError))


def test_pipeline_non_transactional(r: ClientType):
    # For our simple-minded model I don't think there is any observable difference.
    p = r.pipeline(transaction=False)
    res = p.set("baz", "quux").get("baz").execute()

    assert res == [True, b"quux"]


def test_pipeline_raises_when_watched_key_changed(r: ClientType):
    r.set("foo", "bar")
    r.rpush("greet", "hello")
    p = r.pipeline()
    try:
        p.watch("greet", "foo")
        nextf = bytes(p.get("foo")) + b"baz"
        # Simulate change happening on another thread.
        r.rpush("greet", "world")
        # Begin pipelining.
        p.multi()
        p.set("foo", nextf)

        with pytest.raises(Exception) as ctx:
            p.execute()
        assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))
    finally:
        p.reset()


def test_pipeline_succeeds_despite_unwatched_key_changed(r: ClientType):
    # Same setup as before except for the params to the WATCH command.
    r.set("foo", "bar")
    r.rpush("greet", "hello")
    p = r.pipeline()
    try:
        # Only watch one of the 2 keys.
        p.watch("foo")
        nextf = bytes(p.get("foo")) + b"baz"
        # Simulate change happening on another thread.
        r.rpush("greet", "world")
        p.multi()
        p.set("foo", nextf)
        p.execute()

        # Check the commands were executed.
        assert r.get("foo") == b"barbaz"
    finally:
        p.reset()


def test_pipeline_succeeds_when_watching_nonexistent_key(r: ClientType):
    r.set("foo", "bar")
    r.rpush("greet", "hello")
    p = r.pipeline()
    try:
        # Also watch a nonexistent key.
        p.watch("foo", "bam")
        nextf = bytes(p.get("foo")) + b"baz"
        # Simulate change happening on another thread.
        r.rpush("greet", "world")
        p.multi()
        p.set("foo", nextf)
        p.execute()

        # Check the commands were executed.
        assert r.get("foo") == b"barbaz"
    finally:
        p.reset()


def test_watch_state_is_cleared_across_multiple_watches(r: ClientType):
    r.set("foo", "one")
    r.set("bar", "baz")
    p = r.pipeline()

    try:
        p.watch("foo")
        # Simulate change happening on another thread.
        r.set("foo", "three")
        p.multi()
        p.set("foo", "three")
        with pytest.raises(Exception) as ctx:
            p.execute()

        assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))
        # Now watch another key.  It should be ok to change foo as we're no longer watching it.
        p.watch("bar")
        r.set("foo", "four")
        p.multi()
        p.set("bar", "five")
        assert p.execute() == [True]
    finally:
        p.reset()


def test_get_within_pipeline(r: ClientType):
    r.set("test", "foo")
    r.set("test2", "foo2")
    expected_keys = set(r.keys())
    with r.pipeline() as p:
        assert set(r.keys()) == expected_keys
        p.watch("test")
        assert set(r.keys()) == expected_keys


def test_multidb(create_connection: Callable[..., ClientType]):
    r1 = create_connection(db=2)
    r2 = create_connection(db=3)

    r1["r1"] = "r1"
    r2["r2"] = "r2"

    assert "r2" not in r1
    assert "r1" not in r2

    assert r1["r1"] == b"r1"
    assert r2["r2"] == b"r2"

    assert r1.flushall() is True

    assert "r1" not in r1
    assert "r2" not in r2


def _watch_is_invalidated(conn: ClientType, key: str, action: Callable[[], Any]) -> bool:
    p = conn.pipeline()
    try:
        p.watch(key)
        action()
        p.multi()
        p.ping()
        try:
            p.execute()
        except (redis.WatchError, valkey.WatchError):
            return True
        return False
    finally:
        p.reset()


def test_move_invalidates_watch_on_both_databases(
    r: ClientType, create_connection: Callable[..., ClientType]
):
    other_db = create_connection(db=3)
    r.set("foo", "bar", ex=100)
    assert _watch_is_invalidated(other_db, "foo", lambda: r.move("foo", 3))
    assert 0 < other_db.ttl("foo") <= 100

    other_db.delete("foo")
    r.set("foo", "bar")
    assert _watch_is_invalidated(r, "foo", lambda: r.move("foo", 3))


def test_smove_of_member_already_in_destination_and_its_watch(
    r: ClientType, real_server_details: ServerDetails
):
    r.sadd("src", "m", "x")
    r.sadd("dst", "m")
    # Dragonfly counts the destination as modified even though the member was already there.
    touches_dst = real_server_details.server_type == "dragonfly"
    assert _watch_is_invalidated(r, "dst", lambda: r.smove("src", "dst", "m")) == touches_dst
    assert set(r.smembers("src")) == {b"x"}
    assert set(r.smembers("dst")) == {b"m"}

    r.sadd("src", "y")
    assert _watch_is_invalidated(r, "dst", lambda: r.smove("src", "dst", "y"))
