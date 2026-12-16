import threading
from time import sleep

import pytest
import redis
import valkey

from fakeredis._typing import ClientType
from test.conftest import ServerDetails

from .. import testtools
from ..testtools import resp_conversion


def _push_thread(r: ClientType) -> threading.Thread:
    def run():
        sleep(0.5)
        r.rpush("foo", "value1")
        sleep(0.5)
        # Will wake the condition variable
        r.set("bar", "go back to sleep some more")
        r.rpush("foo", "value2")

    thread = threading.Thread(target=run)
    thread.start()
    return thread


def test_lpush_then_lrange_all(r: ClientType):
    assert r.lpush("foo", "bar") == 1
    assert r.lpush("foo", "baz") == 2
    assert r.lpush("foo", "bam", "buzz") == 4
    assert r.lrange("foo", 0, -1) == [b"buzz", b"bam", b"baz", b"bar"]


def test_lpush_then_lrange_portion(r: ClientType):
    r.lpush("foo", "one")
    r.lpush("foo", "two")
    r.lpush("foo", "three")
    r.lpush("foo", "four")
    assert r.lrange("foo", 0, 2) == [b"four", b"three", b"two"]
    assert r.lrange("foo", 0, 3) == [b"four", b"three", b"two", b"one"]


def test_lrange_negative_indices(r: ClientType):
    r.rpush("foo", "a", "b", "c")
    assert r.lrange("foo", -1, -2) == []
    assert r.lrange("foo", -2, -1) == [b"b", b"c"]


def test_lpush_key_does_not_exist(r: ClientType):
    assert r.lrange("foo", 0, -1) == []


def test_lpush_with_nonstr_key(r: ClientType):
    r.lpush(1, "one")
    r.lpush(1, "two")
    r.lpush(1, "three")
    assert r.lrange(1, 0, 2) == [b"three", b"two", b"one"]
    assert r.lrange("1", 0, 2) == [b"three", b"two", b"one"]


def test_lpush_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lpush("foo", "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_llen(r: ClientType):
    r.lpush("foo", "one")
    r.lpush("foo", "two")
    r.lpush("foo", "three")
    assert r.llen("foo") == 3


def test_llen_no_exist(r: ClientType):
    assert r.llen("foo") == 0


def test_llen_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.llen("foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lrem_positive_count(r: ClientType):
    r.lpush("foo", "same")
    r.lpush("foo", "same")
    r.lpush("foo", "different")
    r.lrem("foo", 2, "same")
    assert r.lrange("foo", 0, -1) == [b"different"]


def test_lrem_negative_count(r: ClientType):
    r.lpush("foo", "removeme")
    r.lpush("foo", "three")
    r.lpush("foo", "two")
    r.lpush("foo", "one")
    r.lpush("foo", "removeme")
    r.lrem("foo", -1, "removeme")
    # Should remove it from the end of the list, leaving the 'removeme' from the front of the list alone.
    assert r.lrange("foo", 0, -1) == [b"removeme", b"one", b"two", b"three"]


def test_lrem_zero_count(r: ClientType):
    r.lpush("foo", "one")
    r.lpush("foo", "one")
    r.lpush("foo", "one")
    r.lrem("foo", 0, "one")
    assert r.lrange("foo", 0, -1) == []


def test_lrem_default_value(r: ClientType):
    r.lpush("foo", "one")
    r.lpush("foo", "one")
    r.lpush("foo", "one")
    r.lrem("foo", 0, "one")
    assert r.lrange("foo", 0, -1) == []


def test_lrem_does_not_exist(r: ClientType):
    r.lpush("foo", "one")
    r.lrem("foo", 0, "one")
    # These should be noops.
    r.lrem("foo", -2, "one")
    r.lrem("foo", 2, "one")


def test_lrem_return_value(r: ClientType):
    r.lpush("foo", "one")
    count = r.lrem("foo", 0, "one")
    assert count == 1
    assert r.lrem("foo", 0, "one") == 0


def test_lrem_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lrem("foo", 0, "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_rpush(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("foo", "three")
    r.rpush("foo", "four", "five")
    assert r.lrange("foo", 0, -1) == [b"one", b"two", b"three", b"four", b"five"]


def test_rpush_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.rpush("foo", "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lpop(r: ClientType):
    assert r.rpush("foo", "one") == 1
    assert r.rpush("foo", "two") == 2
    assert r.rpush("foo", "three") == 3
    assert r.lpop("foo") == b"one"
    assert r.lpop("foo") == b"two"
    assert r.lpop("foo") == b"three"


def test_lpop_empty_list(r: ClientType):
    r.rpush("foo", "one")
    r.lpop("foo")
    assert r.lpop("foo") is None
    # Verify what happens if we try to pop from a key we've never seen before.
    assert r.lpop("noexists") is None


def test_lpop_zero_elem(r: ClientType):
    r.rpush(b"\x00", b"")
    assert r.lpop(b"\x00", 0) == []


def test_lpop_zero_non_existing_list(r: ClientType):
    assert r.lpop(b"", 0) is None


def test_lpop_zero_wrong_type(r: ClientType):
    r.set(b"", b"")
    with pytest.raises(Exception) as ctx:
        r.lpop(b"", 0)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lpop_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lpop("foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_lpop_count(r: ClientType):
    assert r.rpush("foo", "one") == 1
    assert r.rpush("foo", "two") == 2
    assert r.rpush("foo", "three") == 3
    assert testtools.raw_command(r, "lpop", "foo", 2) == [b"one", b"two"]
    # See https://github.com/redis/redis/issues/9680
    raw = testtools.raw_command(r, "rpop", "foo", 0)
    assert raw is None or raw == []  # https://github.com/redis/redis/pull/10095


@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_lpop_count_negative(r: ClientType):
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "lpop", "foo", -1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lset(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("foo", "three")
    r.lset("foo", 0, "four")
    r.lset("foo", -2, "five")
    assert r.lrange("foo", 0, -1) == [b"four", b"five", b"three"]


def test_lset_index_out_of_range(r: ClientType):
    r.rpush("foo", "one")
    with pytest.raises(Exception) as ctx:
        r.lset("foo", 3, "three")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lset_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lset("foo", 0, "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_rpushx(r: ClientType):
    r.rpush("foo", "one")
    r.rpushx("foo", "two")
    r.rpushx("bar", "three")
    assert r.lrange("foo", 0, -1) == [b"one", b"two"]
    assert r.lrange("bar", 0, -1) == []


def test_rpushx_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.rpushx("foo", "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ltrim(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("foo", "three")
    r.rpush("foo", "four")

    assert r.ltrim("foo", 1, 3)
    assert r.lrange("foo", 0, -1) == [b"two", b"three", b"four"]
    assert r.ltrim("foo", 1, -1)
    assert r.lrange("foo", 0, -1) == [b"three", b"four"]


def test_ltrim_with_non_existent_key(r: ClientType):
    assert r.ltrim("foo", 0, -1)


def test_ltrim_expiry(r: ClientType):
    r.rpush("foo", "one", "two", "three")
    r.expire("foo", 10)
    r.ltrim("foo", 1, 2)
    assert r.ttl("foo") > 0


def test_ltrim_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.ltrim("foo", 1, -1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.unsupported_server_types("valkey")
def test_watch_when_ltrim_does_not_change_value(r: ClientType):
    # Redis signals the key as modified for every LTRIM on an existing key, even a no-op trim that removes no elements.
    # A WATCH on the key must therefore be invalidated, aborting the transaction.
    r.rpush("foo", "one", "two", "three")

    with r.pipeline() as p:
        p.watch("foo")
        assert r.ltrim("foo", 0, -1)  # no elements removed, list is unchanged
        assert p.multi() is None
        with pytest.raises((redis.WatchError, valkey.WatchError)):
            p.execute()


def test_lindex(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    assert r.lindex("foo", 0) == b"one"
    assert r.lindex("foo", 4) is None
    assert r.lindex("bar", 4) is None


def test_lindex_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lindex("foo", 0)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lpushx(r: ClientType):
    r.lpush("foo", "two")
    r.lpushx("foo", "one")
    r.lpushx("bar", "one")
    assert r.lrange("foo", 0, -1) == [b"one", b"two"]
    assert r.lrange("bar", 0, -1) == []


def test_lpushx_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.lpushx("foo", "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_rpop(r: ClientType):
    assert r.rpop("foo") is None
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    assert r.rpop("foo") == b"two"
    assert r.rpop("foo") == b"one"
    assert r.rpop("foo") is None


def test_rpop_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.rpop("foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_rpop_count(r: ClientType):
    assert r.rpush("foo", "one") == 1
    assert r.rpush("foo", "two") == 2
    assert r.rpush("foo", "three") == 3
    assert testtools.raw_command(r, "rpop", "foo", 2) == [b"three", b"two"]
    # See https://github.com/redis/redis/issues/9680
    raw = testtools.raw_command(r, "rpop", "foo", 0)
    assert raw is None or raw == []  # https://github.com/redis/redis/pull/10095


@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_rpop_count_negative(r: ClientType):
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "rpop", "foo", -1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_linsert_before(r: ClientType):
    r.rpush("foo", "hello")
    r.rpush("foo", "world")
    assert r.linsert("foo", "before", "world", "there") == 3
    assert r.lrange("foo", 0, -1) == [b"hello", b"there", b"world"]
    assert r.linsert("empty_list", "before", "world", "there") == 0


def test_linsert_after(r: ClientType):
    r.rpush("foo", "hello")
    r.rpush("foo", "world")
    assert r.linsert("foo", "after", "hello", "there") == 3
    assert r.lrange("foo", 0, -1) == [b"hello", b"there", b"world"]


def test_linsert_bad_command(r: ClientType):
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "LINSERT", "x", "NOT_BEFORE", "pivot", "val")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_linsert_no_pivot(r: ClientType):
    r.rpush("foo", "hello")
    r.rpush("foo", "world")
    assert r.linsert("foo", "after", "goodbye", "bar") == -1
    assert r.lrange("foo", 0, -1) == [b"hello", b"world"]


def test_linsert_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.linsert("foo", "after", "bar", "element")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_rpoplpush(r: ClientType):
    assert r.rpoplpush("foo", "bar") is None
    assert r.lpop("bar") is None
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("bar", "one")

    assert r.rpoplpush("foo", "bar") == b"two"
    assert r.lrange("foo", 0, -1) == [b"one"]
    assert r.lrange("bar", 0, -1) == [b"two", b"one"]

    # Catch instances where we store bytes and strings inconsistently and thus bar = ['two', b'one']
    assert r.lrem("bar", -1, "two") == 1


def test_rpoplpush_to_nonexistent_destination(r: ClientType):
    r.rpush("foo", "one")
    assert r.rpoplpush("foo", "bar") == b"one"
    assert r.rpop("bar") == b"one"


def test_rpoplpush_expiry(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("bar", "two")
    r.expire("bar", 10)
    r.rpoplpush("foo", "bar")
    assert r.ttl("bar") > 0


def test_rpoplpush_one_to_self(r: ClientType):
    r.rpush("list", "element")
    assert r.brpoplpush("list", "list") == b"element"
    assert r.lrange("list", 0, -1) == [b"element"]


def test_rpoplpush_wrong_type(r: ClientType):
    r.set("foo", "bar")
    r.rpush("list", "element")
    with pytest.raises(Exception) as ctx:
        r.rpoplpush("foo", "list")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]
    with pytest.raises(Exception) as ctx:
        r.rpoplpush("list", "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]


def test_blpop_single_list(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("foo", "three")
    assert r.blpop(["foo"], timeout=1) == resp_conversion(r, [b"foo", b"one"], (b"foo", b"one"))


def test_blpop_test_multiple_lists(r: ClientType):
    r.rpush("baz", "zero")
    assert r.blpop(["foo", "baz"], timeout=1) == resp_conversion(
        r, [b"baz", b"zero"], (b"baz", b"zero")
    )
    assert not r.exists("baz")

    r.rpush("foo", "one")
    r.rpush("foo", "two")
    # bar has nothing, so the returned value should come from foo.
    assert r.blpop(["bar", "foo"], timeout=1) == resp_conversion(
        r, [b"foo", b"one"], (b"foo", b"one")
    )
    r.rpush("bar", "three")
    # bar now has something, so the returned value should come from bar.
    assert r.blpop(["bar", "foo"], timeout=1) == resp_conversion(
        r, [b"bar", b"three"], (b"bar", b"three")
    )
    assert r.blpop(["bar", "foo"], timeout=1) == resp_conversion(
        r, [b"foo", b"two"], (b"foo", b"two")
    )


def test_blpop_allow_single_key(r: ClientType):
    # blpop converts single key arguments to a one element list.
    r.rpush("foo", "one")
    assert r.blpop("foo", timeout=1) == resp_conversion(r, [b"foo", b"one"], (b"foo", b"one"))


@pytest.mark.slow
def test_blpop_block(r: ClientType):
    thread = _push_thread(r)
    try:
        assert r.blpop("foo") == resp_conversion(r, [b"foo", b"value1"], (b"foo", b"value1"))
        assert r.blpop("foo", timeout=5) == resp_conversion(
            r, [b"foo", b"value2"], (b"foo", b"value2")
        )
    finally:
        thread.join()


@pytest.mark.slow
def test_blpop_block_float(r: ClientType):
    thread = _push_thread(r)
    try:
        assert testtools.raw_command(r, "blpop", "foo", 0) == [b"foo", b"value1"]
        assert testtools.raw_command(r, "blpop", "foo", 1.1) == [b"foo", b"value2"]
    finally:
        thread.join()


@pytest.mark.slow
def test_brpop_block(r: ClientType):
    thread = _push_thread(r)
    try:
        assert r.brpop("foo") == resp_conversion(r, [b"foo", b"value1"], (b"foo", b"value1"))
        assert r.brpop("foo", timeout=5) == resp_conversion(
            r, [b"foo", b"value2"], (b"foo", b"value2")
        )
    finally:
        thread.join()


def test_blpop_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.blpop("foo", timeout=1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_blpop_transaction(r: ClientType, real_server_details: ServerDetails):
    p = r.pipeline()
    p.multi()
    p.blpop("missing", timeout=1000)
    result = p.execute()
    # Blocking commands behave like non-blocking versions in transactions
    assert result == [testtools.empty_blocking_reply(r, real_server_details.server_type)]


def test_brpop_test_multiple_lists(r: ClientType):
    r.rpush("baz", "zero")
    assert r.brpop(["foo", "baz"], timeout=1) == resp_conversion(
        r, [b"baz", b"zero"], (b"baz", b"zero")
    )
    assert not r.exists("baz")

    r.rpush("foo", "one")
    r.rpush("foo", "two")
    assert r.brpop(["bar", "foo"], timeout=1) == resp_conversion(
        r, [b"foo", b"two"], (b"foo", b"two")
    )


def test_brpop_single_key(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    assert r.brpop("foo", timeout=1) == resp_conversion(r, [b"foo", b"two"], (b"foo", b"two"))


def test_brpop_wrong_type(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception) as ctx:
        r.brpop("foo", timeout=1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_brpoplpush_multi_keys(r: ClientType):
    assert r.lpop("bar") is None
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    assert r.brpoplpush("foo", "bar", timeout=1) == b"two"
    assert r.lrange("bar", 0, -1) == [b"two"]

    # Catch instances where we store bytes and strings inconsistently and thus bar = ['two']
    assert r.lrem("bar", -1, "two") == 1


def test_brpoplpush_wrong_type(r: ClientType):
    r.set("foo", "bar")
    r.rpush("list", "element")
    with pytest.raises(Exception) as ctx:
        r.brpoplpush("foo", "list")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]
    with pytest.raises(Exception) as ctx:
        r.brpoplpush("list", "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]


@pytest.mark.slow
def test_blocking_operations_when_empty(r: ClientType, real_server_details: ServerDetails):
    empty = testtools.empty_blocking_reply(r, real_server_details.server_type)
    assert r.blpop(["foo"], timeout=1) == empty
    assert r.blpop(["bar", "foo"], timeout=1) == empty
    assert r.brpop("foo", timeout=1) == empty
    # BRPOPLPUSH replies with a bulk string, which is nil on every server.
    assert r.brpoplpush("foo", "bar", timeout=1) is None


def test_empty_list(r: ClientType):
    r.rpush("foo", "bar")
    r.rpop("foo")
    assert not r.exists("foo")


def test_lmove_to_nonexistent_destination(r: ClientType):
    r.rpush("foo", "one")
    assert r.lmove("foo", "bar", "RIGHT", "LEFT") == b"one"
    assert r.rpop("bar") == b"one"


def test_lmove_expiry(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("bar", "two")
    r.expire("bar", 10)
    r.lmove("foo", "bar", "RIGHT", "LEFT")
    assert r.ttl("bar") > 0


def test_lmove_wrong_type(r: ClientType):
    r.rpush("foo", "one")
    r.rpush("bar", "two")
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "LMOVE", "foo", "bar", "left", "NOT_LEFT_OR_RIGHT")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    r.set("foo", "bar")
    r.rpush("list", "element")
    with pytest.raises(Exception) as ctx:
        r.lmove("foo", "list", "RIGHT", "LEFT")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]
    with pytest.raises(Exception) as ctx:
        r.lmove("list", "foo", "RIGHT", "LEFT")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.get("foo") == b"bar"
    assert r.lrange("list", 0, -1) == [b"element"]


def test_lmove(r: ClientType):
    assert r.lmove("foo", "bar", "RIGHT", "LEFT") is None
    assert r.lpop("bar") is None
    r.rpush("foo", "one")
    r.rpush("foo", "two")
    r.rpush("bar", "one")

    # RPOPLPUSH
    assert r.lmove("foo", "bar", "RIGHT", "LEFT") == b"two"
    assert r.lrange("foo", 0, -1) == [b"one"]
    assert r.lrange("bar", 0, -1) == [b"two", b"one"]
    # LPOPRPUSH
    assert r.lmove("bar", "bar", "LEFT", "RIGHT") == b"two"
    assert r.lrange("bar", 0, -1) == [b"one", b"two"]
    # RPOPRPUSH
    r.rpush("foo", "three")
    assert r.lmove("foo", "bar", "RIGHT", "RIGHT") == b"three"
    assert r.lrange("foo", 0, -1) == [b"one"]
    assert r.lrange("bar", 0, -1) == [b"one", b"two", b"three"]
    # LPOPLPUSH
    assert r.lmove("bar", "foo", "LEFT", "LEFT") == b"one"
    assert r.lrange("foo", 0, -1) == [b"one", b"one"]
    assert r.lrange("bar", 0, -1) == [b"two", b"three"]

    # Catch instances where we store bytes and strings inconsistently and thus bar = ['two', b'one']
    assert r.lrem("bar", -1, "two") == 1


def test_blmove(r: ClientType):
    r.rpush("a", "one", "two", "three", "four")
    assert r.blmove("a", "b", 5)
    assert r.blmove("a", "b", 1, "RIGHT", "LEFT")


@pytest.mark.disconnected
@pytest.mark.fake_only
def test_lmove_disconnected_raises_connection_error(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.lmove(1, 2, "LEFT", "RIGHT")
    assert isinstance(ctx.value, (redis.ConnectionError, valkey.ConnectionError))


def test_lpos(r: ClientType):
    assert r.rpush("a", "a", "b", "c", "1", "2", "3", "c", "c") == 8
    assert r.lpos("a", "a") == 0
    assert r.lpos("a", "c") == 2

    assert r.lpos("a", "c", rank=1) == 2
    assert r.lpos("a", "c", rank=2) == 6
    assert r.lpos("a", "c", rank=4) is None
    assert r.lpos("a", "c", rank=-1) == 7
    assert r.lpos("a", "c", rank=-2) == 6

    assert r.lpos("a", "c", count=0) == [2, 6, 7]
    assert r.lpos("a", "c", count=1) == [2]
    assert r.lpos("a", "c", count=2) == [2, 6]
    assert r.lpos("a", "c", count=100) == [2, 6, 7]

    assert r.lpos("a", "c", count=0, rank=2) == [6, 7]
    assert r.lpos("a", "c", count=2, rank=-1) == [7, 6]

    assert r.lpos("axxx", "c", count=0, rank=2) == []
    assert r.lpos("axxx", "c") is None

    assert r.lpos("a", "x", count=2) == []
    assert r.lpos("a", "x") is None

    assert r.lpos("a", "a", count=0, maxlen=1) == [0]
    assert r.lpos("a", "c", count=0, maxlen=1) == []
    assert r.lpos("a", "c", count=0, maxlen=3) == [2]
    assert r.lpos("a", "c", count=0, maxlen=3, rank=-1) == [7, 6]
    assert r.lpos("a", "c", count=0, maxlen=7, rank=2) == [6]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_blmpop(r: ClientType):
    r.rpush("a", "1", "2", "3", "4", "5")
    res = [b"a", [b"1", b"2"]]
    assert r.blmpop(1, "2", "b", "a", direction="LEFT", count=2) == res
    with pytest.raises(TypeError):
        r.blmpop(1, "2", "b", "a", count=2)
    r.rpush("b", "6", "7", "8", "9")
    assert r.blmpop(0, "2", "b", "a", direction="LEFT") == [b"b", [b"6"]]
    assert r.blmpop(1, "2", "foo", "bar", direction="RIGHT") is None


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_lmpop(r: ClientType):
    r.rpush("foo", "1", "2", "3", "4", "5")
    result = [b"foo", [b"1", b"2"]]
    assert r.lmpop("2", "bar", "foo", direction="LEFT", count=2) == result
    with pytest.raises(Exception) as ctx:
        r.lmpop("2", "bar", "foo", direction="up", count=2)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    r.rpush("bar", "a", "b", "c", "d")
    assert r.lmpop("2", "bar", "foo", direction="LEFT") == [b"bar", [b"a"]]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_lmpop_count_not_positive(r: ClientType, real_server_details: ServerDetails):
    r.rpush("foo", "a", "b")
    if real_server_details.server_type == "dragonfly":
        # Dragonfly accepts COUNT 0, naming the key but popping nothing, and reports a negative count as a plain
        # decoding failure.
        assert testtools.raw_command(r, "lmpop", 1, "foo", "LEFT", "COUNT", 0) == [b"foo", []]
        for args in (
            ("lmpop", 1, "foo", "LEFT", "COUNT", -1),
            ("blmpop", 0.01, 1, "foo", "LEFT", "COUNT", -1),
        ):
            with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
                testtools.raw_command(r, *args)
            assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert r.lrange("foo", 0, -1) == [b"a", b"b"]
        return
    for count in (0, -1):
        with pytest.raises(Exception, match="count should be greater than 0") as ctx:
            testtools.raw_command(r, "lmpop", 1, "foo", "LEFT", "COUNT", count)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception, match="count should be greater than 0") as ctx:
        testtools.raw_command(r, "blmpop", 0.01, 1, "foo", "LEFT", "COUNT", -1)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # nothing should have been popped
    assert r.lrange("foo", 0, -1) == [b"a", b"b"]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_lmpop_numkeys_not_positive(r: ClientType, real_server_details: ServerDetails):
    r.rpush("foo", "a")
    is_dragonfly = real_server_details.server_type == "dragonfly"
    for numkeys in (0, -1):
        # Dragonfly reads numkeys as unsigned, so -1 fails to decode before the key check.
        if is_dragonfly:
            expected = (
                "at least 1 input key is needed"
                if numkeys == 0
                else "value is not an integer or out of range"
            )
        else:
            expected = "numkeys should be greater than 0"
        with pytest.raises(Exception, match=expected) as ctx:
            testtools.raw_command(r, "lmpop", numkeys, "foo", "LEFT")
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_lmpop_too_few_arguments(r: ClientType):
    for args in (
        ("lmpop", 1),
        ("lmpop", 1, "foo"),
        ("lmpop", 0, "LEFT"),
        ("blmpop", 0.01, 1, "foo"),
    ):
        with pytest.raises(Exception, match="wrong number of arguments") as ctx:
            testtools.raw_command(r, *args)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_lpos_negative_count_or_maxlen(r: ClientType, real_server_details: ServerDetails):
    r.rpush("foo", "a", "b", "a")
    # Dragonfly rejects these while decoding, so it never names the offending option.
    is_dragonfly = real_server_details.server_type == "dragonfly"
    generic = "value is not an integer or out of range"
    with pytest.raises(
        Exception, match=generic if is_dragonfly else "COUNT can't be negative"
    ) as ctx:
        r.lpos("foo", "a", count=-1)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(
        Exception, match=generic if is_dragonfly else "MAXLEN can't be negative"
    ) as ctx:
        r.lpos("foo", "a", count=0, maxlen=-1)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_blocking_list_commands_negative_timeout(r: ClientType):
    r.rpush("foo", "a")
    with pytest.raises(Exception, match="timeout is negative"):
        r.blpop("foo", timeout=-1)
    with pytest.raises(Exception, match="timeout is negative"):
        r.brpop("foo", timeout=-1)
    with pytest.raises(Exception, match="timeout is negative"):
        r.brpoplpush("foo", "bar", timeout=-1)
    with pytest.raises(Exception, match="timeout is negative"):
        r.blmove("foo", "bar", timeout=-1)
    # nothing should have been popped or moved
    assert r.lrange("foo", 0, -1) == [b"a"]
    assert r.exists("bar") == 0


lmovem_test = pytest.mark.supported_server_versions(min_redis_ver="8.10")
lmovem_servers = pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")


@lmovem_test
@lmovem_servers
def test_lmovem(r: ClientType):
    r.rpush("src", "1", "2", "3", "4", "5")
    # Without the how-many block it moves one element, like LMOVE, but replies with an array.
    assert r.execute_command("LMOVEM", "src", "dst", "LEFT", "RIGHT") == [b"1"]
    # One by one onto the head reverses the moved block; in bulk it keeps its order in the source.
    assert r.execute_command("LMOVEM", "src", "dst", "LEFT", "LEFT", "COUNT", 2, "OBO") == [
        b"3",
        b"2",
    ]
    assert r.lrange("dst", 0, -1) == [b"3", b"2", b"1"]
    assert r.execute_command("LMOVEM", "src", "dst", "right", "left", "count", 1, "bulk") == [b"5"]
    assert r.lrange("dst", 0, -1) == [b"5", b"3", b"2", b"1"]
    # COUNT moves what there is; the emptied source is deleted.
    assert r.execute_command("LMOVEM", "src", "dst", "LEFT", "RIGHT", "COUNT", 10, "OBO") == [b"4"]
    assert r.exists("src") == 0
    assert r.lrange("dst", 0, -1) == [b"5", b"3", b"2", b"1", b"4"]


@lmovem_test
@lmovem_servers
def test_lmovem_ordering(r: ClientType):
    for from_end, to_end, ordering, moved, dst in [
        ("LEFT", "LEFT", "OBO", [b"b", b"a"], [b"b", b"a", b"x"]),
        ("LEFT", "LEFT", "BULK", [b"a", b"b"], [b"a", b"b", b"x"]),
        ("LEFT", "RIGHT", "OBO", [b"a", b"b"], [b"x", b"a", b"b"]),
        ("LEFT", "RIGHT", "BULK", [b"a", b"b"], [b"x", b"a", b"b"]),
        ("RIGHT", "LEFT", "OBO", [b"c", b"d"], [b"c", b"d", b"x"]),
        ("RIGHT", "LEFT", "BULK", [b"c", b"d"], [b"c", b"d", b"x"]),
        ("RIGHT", "RIGHT", "OBO", [b"d", b"c"], [b"x", b"d", b"c"]),
        ("RIGHT", "RIGHT", "BULK", [b"c", b"d"], [b"x", b"c", b"d"]),
    ]:
        r.delete("src", "dst")
        r.rpush("src", "a", "b", "c", "d")
        r.rpush("dst", "x")
        assert (
            r.execute_command("LMOVEM", "src", "dst", from_end, to_end, "EXACTLY", 2, ordering)
            == moved
        )
        assert r.lrange("dst", 0, -1) == dst


@lmovem_test
@lmovem_servers
def test_lmovem_same_key(r: ClientType):
    r.rpush("l", "a", "b", "c")
    # One by one rotates the moved elements in reverse, in bulk it leaves them as they were.
    assert r.execute_command("LMOVEM", "l", "l", "LEFT", "LEFT", "EXACTLY", 2, "OBO") == [
        b"b",
        b"a",
    ]
    assert r.lrange("l", 0, -1) == [b"b", b"a", b"c"]
    assert r.execute_command("LMOVEM", "l", "l", "LEFT", "RIGHT", "COUNT", 2, "BULK") == [
        b"b",
        b"a",
    ]
    assert r.lrange("l", 0, -1) == [b"c", b"b", b"a"]


@lmovem_test
@lmovem_servers
def test_lmovem_nothing_to_move(r: ClientType):
    r.rpush("src", "a", "b")
    r.set("str", "value")
    # EXACTLY moves nothing when the source is short, before looking at the destination's type.
    assert r.execute_command("LMOVEM", "src", "dst", "LEFT", "RIGHT", "EXACTLY", 3, "OBO") is None
    assert r.execute_command("LMOVEM", "src", "str", "LEFT", "RIGHT", "EXACTLY", 3, "OBO") is None
    assert r.lrange("src", 0, -1) == [b"a", b"b"]
    # A missing source is nil whatever the options.
    assert r.execute_command("LMOVEM", "missing", "dst", "LEFT", "RIGHT") is None
    assert (
        r.execute_command("LMOVEM", "missing", "dst", "LEFT", "RIGHT", "COUNT", 2, "BULK") is None
    )
    assert r.execute_command("LMOVEM", "missing", "str", "LEFT", "RIGHT") is None
    assert r.exists("dst") == 0


@lmovem_test
@lmovem_servers
def test_lmovem_errors(r: ClientType):
    r.rpush("src", "a", "b")
    r.set("str", "value")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.execute_command("LMOVEM", "str", "dst", "LEFT", "RIGHT")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.execute_command("LMOVEM", "src", "str", "LEFT", "RIGHT", "COUNT", 1, "OBO")
    for bad_count in ("0", "-1", "x", "99999999999999999999"):
        with pytest.raises(redis.ResponseError, match="^count should be greater than 0$"):
            r.execute_command("LMOVEM", "src", "dst", "LEFT", "RIGHT", "COUNT", bad_count, "OBO")
    for args in (
        ("UP", "RIGHT"),
        ("LEFT", "RIGHT", "COUNT", 2),
        ("LEFT", "RIGHT", "OBO"),
        ("LEFT", "RIGHT", "OBO", "COUNT", 1),
        ("LEFT", "RIGHT", "COUNT", 1, "FOO"),
        ("LEFT", "RIGHT", "FOO", 1, "OBO"),
        ("LEFT", "RIGHT", "COUNT", 1, "OBO", "COUNT", 1, "OBO"),
    ):
        with pytest.raises(redis.ResponseError, match="^syntax error$"):
            r.execute_command("LMOVEM", "src", "dst", *args)
    assert r.lrange("src", 0, -1) == [b"a", b"b"]


@lmovem_test
@lmovem_servers
def test_blmovem(r: ClientType):
    r.rpush("src", "a", "b", "c")
    # The timeout comes before the how-many block.
    assert r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 0.1) == [b"a"]
    assert r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 0, "COUNT", 5, "BULK") == [
        b"b",
        b"c",
    ]
    assert r.lrange("dst", 0, -1) == [b"a", b"b", b"c"]
    assert (
        r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 0.1, "COUNT", 5, "BULK") is None
    )
    with pytest.raises(redis.ResponseError, match="timeout is negative"):
        r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", -1)
    with pytest.raises(redis.ResponseError, match="^syntax error$"):
        r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 0.1, "COUNT", 1)


@pytest.mark.slow
@lmovem_test
@lmovem_servers
def test_blmovem_exactly_waits_for_enough_elements(r: ClientType):
    r.rpush("src", "x1")

    def push():
        sleep(0.2)
        r.rpush("src", "x2")
        sleep(0.2)
        r.rpush("src", "x3")

    thread = threading.Thread(target=push)
    thread.start()
    try:
        moved = r.execute_command("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 5, "EXACTLY", 3, "BULK")
    finally:
        thread.join()
    assert moved == [b"x1", b"x2", b"x3"]
    assert r.exists("src") == 0


@lmovem_test
@lmovem_servers
def test_blmovem_in_transaction_does_not_block(r: ClientType):
    p = r.pipeline()
    p.rpush("src", "1", "2")
    p.execute_command("BLMOVEM", "src", "dst", "LEFT", "LEFT", 0, "EXACTLY", 5, "BULK")
    p.execute_command("BLMOVEM", "src", "dst", "LEFT", "LEFT", 0, "COUNT", 5, "BULK")
    assert p.execute() == [2, None, [b"1", b"2"]]
