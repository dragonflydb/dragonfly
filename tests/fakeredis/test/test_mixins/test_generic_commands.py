from datetime import datetime, timedelta
from time import sleep, time

import pytest
import redis
import valkey

from fakeredis import _msgs as msgs
from fakeredis._helpers import current_time
from fakeredis._typing import ClientType
from test import testtools
from test.conftest import ServerDetails
from test.testtools import RESPONSE_ERRORS, raw_command


@pytest.mark.slow
def test_expireat_should_expire_key_by_datetime(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.expireat("foo", datetime.now() + timedelta(seconds=1))
    sleep(1.5)
    assert r.get("foo") is None
    assert r.expireat("bar", datetime.now()) is False


@pytest.mark.slow
def test_expireat_should_expire_key_by_timestamp(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.expireat("foo", int(time() + 1))
    sleep(1.5)
    assert r.get("foo") is None
    assert r.expire("bar", 1) is False


def test_expireat_should_return_true_for_existing_key(r: ClientType):
    r.set("foo", "bar")
    assert r.expireat("foo", int(time() + 1)) is True


def test_expireat_should_return_false_for_missing_key(r: ClientType):
    assert r.expireat("missing", int(time() + 1)) is False


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expireat_should_not_expire_when_expire_is_set(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.expireat("foo", int(time() + 100), nx=True) == 1
    assert r.expireat("foo", int(time() + 200), nx=True) == 0


def test_del_operator(r: ClientType):
    r["foo"] = "bar"
    del r["foo"]
    assert r.get("foo") is None


def test_expire_should_not_handle_floating_point_values(r: ClientType):
    r.set("foo", "bar")
    with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
        r.expire("something_new", 1.2)
        r.pexpire("something_new", 1000.2)
        r.expire("some_unused_key", 1.2)
        r.pexpire("some_unused_key", 1000.2)

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_ttl_should_return_minus_one_for_non_expiring_key(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.ttl("foo") == -1


def test_sort_range_offset_range(r: ClientType):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "4")
    r.rpush("foo", "3")

    assert r.sort("foo", start=0, num=2) == [b"1", b"2"]


def test_sort_range_offset_range_and_desc(r: ClientType):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "4")
    r.rpush("foo", "3")

    assert r.sort("foo", start=0, num=1, desc=True) == [b"4"]


def test_sort_range_offset_norange(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.sort("foo", start=1)

    assert isinstance(ctx.value, (redis.RedisError, valkey.ValkeyError))


def test_sort_range_with_large_range(r: ClientType):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "4")
    r.rpush("foo", "3")
    # num=20 even though len(foo) is 4.
    assert r.sort("foo", start=1, num=20) == [b"2", b"3", b"4"]


def test_sort_descending(r: ClientType):
    r.rpush("foo", "1")
    r.rpush("foo", "2")
    r.rpush("foo", "3")
    assert r.sort("foo", desc=True) == [b"3", b"2", b"1"]


def test_sort_alpha(r: ClientType):
    r.rpush("foo", "2a")
    r.rpush("foo", "1b")
    r.rpush("foo", "2b")
    r.rpush("foo", "1a")

    assert r.sort("foo", alpha=True) == [b"1a", b"1b", b"2a", b"2b"]


def test_sort_foo(r: ClientType):
    r.rpush("foo", "2a")
    r.rpush("foo", "1b")
    r.rpush("foo", "2b")
    r.rpush("foo", "1a")
    with pytest.raises(Exception) as ctx:
        r.sort("foo", alpha=False)

    assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly stores the set in its own order
def test_sort_set_without_sorting_is_sorted_when_stored(r: ClientType):
    r.sadd("s", "10", "9", "1", "-2")
    assert r.sort("s", by="nosort", store="dst") == 4
    assert r.lrange("dst", 0, -1) == [b"-2", b"1", b"10", b"9"]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_sort_ro_on_set(r: ClientType):
    r.sadd("s", "b", "c", "a")
    # redis-py's sort_ro() sends SORT, so issue SORT_RO itself.
    assert raw_command(r, "SORT_RO", "s", "ALPHA") == [b"a", b"b", b"c"]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_sort_ro_rejects_store(r: ClientType):
    r.sadd("s", "a")
    with pytest.raises(Exception) as ctx:
        raw_command(r, "SORT_RO", "s", "STORE", "dst")
    assert isinstance(ctx.value, RESPONSE_ERRORS)
    assert "syntax error" in str(ctx.value)


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_sort_ro(r: ClientType):
    r["score:1"] = 8
    r["score:2"] = 3
    r["score:3"] = 5
    r.rpush("a", "3", "2", "1")
    assert r.sort_ro("a", by="score:*") == [b"2", b"3", b"1"]
    r.rpush("b", "2", "3", "1")
    assert r.sort_ro("b", desc=True) == [b"3", b"2", b"1"]


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expiretime(r: ClientType):
    r.set("a", "foo")
    r.expireat("a", 33_177_117_420)
    assert r.expiretime("a") == 33_177_117_420


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expiretime_dragonfly(r: ClientType):
    r.set("a", "foo")
    r.expire("a", 5)
    assert pytest.approx(int(r.expiretime("a"))) == current_time() // 1000 + 5


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_pexpiretime(r: ClientType):
    r.set("a", "foo")
    r.pexpireat("a", 33_177_117_420_000)
    assert r.pexpiretime("a") == 33_177_117_420_000


def test_sort_empty(r: ClientType):
    assert r.sort("foo") == []


def test_sort_wrong_type(r: ClientType):
    r.set("string", "3")
    with pytest.raises(Exception) as ctx:
        r.sort("string")

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_sort_with_store_option(r: ClientType):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "4")
    r.rpush("foo", "3")

    assert r.sort("foo", store="bar") == 4
    assert r.lrange("bar", 0, -1) == [b"1", b"2", b"3", b"4"]


def test_sort_with_by_and_get_option(r: ClientType, real_server_details: ServerDetails):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "4")
    r.rpush("foo", "3")

    r["weight_1"] = "4"
    r["weight_2"] = "3"
    r["weight_3"] = "2"
    r["weight_4"] = "1"

    r["data_1"] = "one"
    r["data_2"] = "two"
    r["data_3"] = "three"
    r["data_4"] = "four"

    assert r.sort("foo", by="weight_*", get="data_*") == [b"four", b"three", b"two", b"one"]
    assert r.sort("foo", by="weight_*", get="#") == [b"4", b"3", b"2", b"1"]
    assert r.sort("foo", by="weight_*", get=("data_*", "#")) == [
        b"four",
        b"4",
        b"three",
        b"3",
        b"two",
        b"2",
        b"one",
        b"1",
    ]
    # A GET pattern with no `*` yields nil on redis, but dragonfly looks the literal key up.
    if real_server_details.server_type == "dragonfly":
        assert r.sort("foo", by="weight_*", get="data_1") == [b"one"] * 4
    else:
        assert r.sort("foo", by="weight_*", get="data_1") == [None, None, None, None]
    # Test sort with different parameters order
    assert raw_command(r, "sort", "foo", "get", "data_*", "by", "weight_*", "get", "#") == [
        b"four",
        b"4",
        b"three",
        b"3",
        b"two",
        b"2",
        b"one",
        b"1",
    ]


def test_sort_by_nosort_keeps_natural_order(r: ClientType, real_server_details: ServerDetails):
    # A `BY` pattern with no `*` disables sorting: redis returns elements in natural order (insertion order for lists,
    # score order for sorted sets) and reverses only when DESC is given. Dragonfly ignores DESC here.
    natural = [b"3", b"1", b"2", b"5", b"4"]
    r.rpush("mylist", *natural)
    assert r.sort("mylist", by="nosort") == natural
    is_dragonfly = real_server_details.server_type == "dragonfly"
    assert r.sort("mylist", by="nosort", desc=True) == (natural if is_dragonfly else natural[::-1])
    # LIMIT must apply to the natural-order list, not a reversed one.
    assert r.sort("mylist", by="nosort", start=1, num=2) == [b"1", b"2"]

    r.zadd("myzset", {"a": 3, "c": 2, "b": 1})
    assert r.sort("myzset", by="nosort") == [b"b", b"c", b"a"]


def test_sort_with_hash(r: ClientType, real_server_details: ServerDetails):
    r.rpush("foo", "middle")
    r.rpush("foo", "eldest")
    r.rpush("foo", "youngest")
    r.hset("record_youngest", "age", 1)
    r.hset("record_youngest", "name", "baby")

    r.hset("record_middle", "age", 10)
    r.hset("record_middle", "name", "teen")

    r.hset("record_eldest", "age", 20)
    r.hset("record_eldest", "name", "adult")

    if real_server_details.server_type == "dragonfly":
        # Dragonfly has no `->` hash-field syntax: "record_*->age" is taken as a literal key name, so no weight
        # resolves, the list keeps its natural order and GET yields "".
        assert r.sort("foo", by="record_*->age") == [b"middle", b"eldest", b"youngest"]
        assert r.sort("foo", by="record_*->age", get="record_*->name") == [b"", b"", b""]
    else:
        assert r.sort("foo", by="record_*->age") == [b"youngest", b"middle", b"eldest"]
        assert r.sort("foo", by="record_*->age", get="record_*->name") == [
            b"baby",
            b"teen",
            b"adult",
        ]


def test_sort_with_set(r: ClientType):
    r.sadd("foo", "3")
    r.sadd("foo", "1")
    r.sadd("foo", "2")
    assert r.sort("foo") == [b"1", b"2", b"3"]


def test_ttl_should_return_minus_two_for_non_existent_key(r: ClientType):
    assert r.get("foo") is None
    assert r.ttl("foo") == -2


def test_type(r: ClientType):
    r.set("string_key", "value")
    r.lpush("list_key", "value")
    r.sadd("set_key", "value")
    r.zadd("zset_key", {"value": 1})
    r.hset("hset_key", "key", "value")

    assert r.type("string_key") == b"string"
    assert r.type("list_key") == b"list"
    assert r.type("set_key") == b"set"
    assert r.type("zset_key") == b"zset"
    assert r.type("hset_key") == b"hash"
    assert r.type("none_key") == b"none"


@pytest.mark.unsupported_server_types("kividb")  # KiviDB has no UNLINK
def test_unlink(r: ClientType):
    r.set("foo", "bar")
    r.unlink("foo")
    assert r.get("foo") is None


def test_dump_missing(r: ClientType):
    assert r.dump("foo") is None


def test_dump_restore(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    r.restore("baz", 0, dump)
    assert r.get("baz") == b"bar"
    assert r.ttl("baz") == -1


def test_dump_restore_ttl(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    r.restore("baz", 2000, dump)
    assert r.get("baz") == b"bar"
    assert 1000 <= r.pttl("baz") <= 2000


def test_dump_restore_replace(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    r.set("foo", "baz")
    r.restore("foo", 0, dump, replace=True)
    assert r.get("foo") == b"bar"


def test_restore_exists(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    with pytest.raises(Exception) as ctx:
        r.restore("foo", 0, dump)

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_restore_invalid_dump(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    with pytest.raises(Exception) as ctx:
        r.restore("baz", 0, dump[:-1])

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_restore_invalid_ttl(r: ClientType):
    r.set("foo", "bar")
    dump = r.dump("foo")
    with pytest.raises(Exception) as ctx:
        r.restore("baz", -1, dump)

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_set_then_get(r: ClientType):
    assert r.set("foo", "bar") is True
    assert r.get("foo") == b"bar"


def test_exists(r: ClientType):
    assert "foo" not in r
    r.set("foo", "bar")
    assert "foo" in r
    with pytest.raises(Exception, match=msgs.WRONG_ARGS_MSG6.format("exists")[4:]) as ctx:
        raw_command(r, "exists")

    assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.slow
def test_expire_should_expire_key(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.expire("foo", 1)
    sleep(1.5)
    assert r.get("foo") is None
    assert r.expire("bar", 1) is False


def test_expire_should_throw_error(r: ClientType, real_server_details: ServerDetails):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    # Dragonfly only rejects the directly contradictory pairs; NX with GT or LT is accepted.
    incompatible = [{"nx": True, "xx": True}, {"gt": True, "lt": True}]
    if real_server_details.server_type != "dragonfly":
        incompatible += [{"nx": True, "gt": True}, {"nx": True, "lt": True}]
    for kwargs in incompatible:
        with pytest.raises(Exception) as ctx:
            r.expire("foo", 1, **kwargs)
        assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expire_gt_lt_no_ttl_and_equal(r: ClientType):
    # A key with no expiry is treated as infinity: GT must not set one (nothing is greater than infinity) and returns 0,
    # while LT sets it. GT and LT are strict, so an equal expiry sets neither.
    r.set("foo", "bar")
    assert r.expire("foo", 100, gt=True) == 0
    assert r.ttl("foo") == -1
    assert r.expire("foo", 100, lt=True) == 1
    assert 0 < r.ttl("foo") <= 100

    ts = int(time()) + 500
    r.persist("foo")
    assert r.expireat("foo", ts) == 1
    assert r.expireat("foo", ts, gt=True) == 0
    assert r.expireat("foo", ts, lt=True) == 0
    assert r.expiretime("foo") == ts


@pytest.mark.supported_server_versions(max_redis_ver="6.9")
@pytest.mark.unsupported_server_types("valkey")
def test_expire_extra_params_return_error(r: ClientType):
    with pytest.raises(redis.exceptions.ResponseError) as ctx:
        r.expire("foo", 1, nx=True)
    assert isinstance(ctx.value, RESPONSE_ERRORS)


LLONG_MAX = 2**63 - 1
LLONG_MIN = -(2**63)


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize(
    "cmd,when",
    [
        ("EXPIRE", LLONG_MAX),
        ("EXPIRE", LLONG_MIN),
        (
            "EXPIRE",
            LLONG_MAX // 1000,
        ),  # Fits once converted to ms, but not once the current time is added.
        ("EXPIRE", -(LLONG_MAX // 1000) - 1),
        ("PEXPIRE", LLONG_MAX),
        ("EXPIREAT", LLONG_MAX),
        ("EXPIREAT", LLONG_MAX // 1000 + 1),
        ("EXPIREAT", LLONG_MIN),
    ],
)
def test_expire_out_of_range_time(r: ClientType, cmd: str, when: int):
    r.set("x", "v")
    with pytest.raises(RESPONSE_ERRORS, match=f"invalid expire time in '?{cmd.lower()}"):
        raw_command(r, cmd, "x", when)
    assert r.get("x") == b"v"
    assert r.ttl("x") == -1
    # The time is checked before the key is looked up.
    with pytest.raises(RESPONSE_ERRORS, match="invalid expire time"):
        raw_command(r, cmd, "missing", when)


@pytest.mark.unsupported_server_types("dragonfly")
def test_expire_in_range_extremes(r: ClientType):
    r.set("x", "v")
    assert raw_command(r, "EXPIREAT", "x", LLONG_MAX // 1000) == 1
    assert r.ttl("x") > 0
    assert raw_command(r, "PEXPIREAT", "x", LLONG_MAX) == 1
    assert r.pttl("x") > 0
    # A huge negative relative time is in range and deletes the key.
    assert raw_command(r, "EXPIRE", "x", -(LLONG_MAX // 1000)) == 1
    assert r.exists("x") == 0


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly")
def test_expire_out_of_range_time_checked_after_options(r: ClientType):
    r.set("x", "v")
    with pytest.raises(RESPONSE_ERRORS, match="not compatible"):
        raw_command(r, "EXPIRE", "x", LLONG_MAX, "NX", "XX")


def test_expire_should_return_true_for_existing_key(r: ClientType):
    r.set("foo", "bar")
    assert r.expire("foo", 1) is True


def test_expire_should_return_false_for_missing_key(r: ClientType):
    assert r.expire("missing", 1) is False


@pytest.mark.slow
def test_expire_should_expire_key_using_timedelta(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.expire("foo", timedelta(seconds=1))
    sleep(1.5)
    assert r.get("foo") is None
    assert r.expire("bar", 1) is False


@pytest.mark.slow
def test_expire_should_expire_immediately_with_millisecond_timedelta(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.expire("foo", timedelta(milliseconds=750))
    assert r.get("foo") is None
    assert r.expire("bar", 1) is False


def test_watch_expire(r: ClientType):
    """EXPIRE should mark a key as changed for WATCH."""
    r.set("foo", "bar")
    with r.pipeline() as p:
        p.watch("foo")
        r.expire("foo", 10000)
        p.multi()
        p.get("foo")
        with pytest.raises(Exception) as ctx:
            p.execute()

        assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))


@pytest.mark.slow
def test_pexpire_should_expire_key(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.pexpire("foo", 150)
    sleep(0.2)
    assert r.get("foo") is None
    assert r.pexpire("bar", 1) == 0


def test_pexpire_should_return_truthy_for_existing_key(r: ClientType):
    r.set("foo", "bar")
    assert r.pexpire("foo", 1)


def test_pexpire_should_return_falsey_for_missing_key(r: ClientType):
    assert not r.pexpire("missing", 1)


@pytest.mark.slow
def test_pexpire_should_expire_key_using_timedelta(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.pexpire("foo", timedelta(milliseconds=750))
    sleep(0.5)
    assert r.get("foo") == b"bar"
    sleep(0.5)
    assert r.get("foo") is None
    assert r.pexpire("bar", 1) == 0


@pytest.mark.slow
def test_pexpireat_should_expire_key_by_datetime(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.pexpireat("foo", datetime.now() + timedelta(milliseconds=150))
    sleep(0.2)
    assert r.get("foo") is None
    assert r.pexpireat("bar", datetime.now()) == 0


@pytest.mark.slow
def test_pexpireat_should_expire_key_by_timestamp(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    r.pexpireat("foo", int(time() * 1000 + 150))
    sleep(0.2)
    assert r.get("foo") is None
    assert r.expire("bar", 1) is False


def test_pexpireat_should_return_true_for_existing_key(r: ClientType):
    r.set("foo", "bar")
    assert r.pexpireat("foo", int(time() * 1000 + 150))


def test_pexpireat_should_return_false_for_missing_key(r: ClientType):
    assert not r.pexpireat("missing", int(time() * 1000 + 150))


def test_pttl_should_return_minus_one_for_non_expiring_key(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.pttl("foo") == -1


def test_pttl_should_return_minus_two_for_non_existent_key(r: ClientType):
    assert r.get("foo") is None
    assert r.pttl("foo") == -2


def test_randomkey_returns_none_on_empty_db(r: ClientType):
    assert r.randomkey() is None


def test_randomkey_returns_existing_key(r: ClientType):
    r.set("foo", 1)
    r.set("bar", 2)
    r.set("baz", 3)
    assert r.randomkey().decode() in ("foo", "bar", "baz")


def test_persist(r: ClientType):
    r.set("foo", "bar", ex=20)
    assert r.persist("foo") == 1
    assert r.ttl("foo") == -1
    assert r.persist("foo") == 0


def test_watch_persist(r: ClientType):
    """PERSIST should mark a variable as changed."""
    r.set("foo", "bar", ex=10000)
    with r.pipeline() as p:
        p.watch("foo")
        r.persist("foo")
        p.multi()
        p.get("foo")
        with pytest.raises(Exception) as ctx:
            p.execute()

        assert isinstance(ctx.value, (redis.WatchError, valkey.WatchError))


def test_set_existing_key_persists(r: ClientType):
    r.set("foo", "bar", ex=20)
    r.set("foo", "foo")
    assert r.ttl("foo") == -1


def test_set_non_str_keys(r: ClientType):
    assert r.set(2, "bar") is True
    assert r.get(2) == b"bar"
    assert r.get("2") == b"bar"


def test_getset_not_exist(r: ClientType):
    val = r.getset("foo", "bar")
    assert val is None
    assert r.get("foo") == b"bar"


def test_get_float_type(r: ClientType):  # Test for issue #58
    r.set("key", 123)
    assert r.get("key") == b"123"
    r.incr("key")
    assert r.get("key") == b"124"


def test_set_float_value(r: ClientType):
    x = 1.23456789123456789
    r.set("foo", x)
    assert float(r.get("foo")) == x


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expire_should_not_expire__when_no_expire_is_set(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.expire("foo", 1, xx=True) == 0


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expire_should_not_expire__when_expire_is_set(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.expire("foo", 1, nx=True) == 1
    assert r.expire("foo", 2, nx=True) == 0


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expire_should_expire__when_expire_is_greater(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.expire("foo", 100) == 1
    assert r.get("foo") == b"bar"
    assert r.expire("foo", 200, gt=True) == 1


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_expire_should_expire__when_expire_is_lessthan(r: ClientType):
    r.set("foo", "bar")
    assert r.get("foo") == b"bar"
    assert r.expire("foo", 20) == 1
    assert r.expire("foo", 10, lt=True) == 1


def test_rename(r: ClientType):
    r.set("foo", "unique value")
    assert r.rename("foo", "bar")
    assert r.get("foo") is None
    assert r.get("bar") == b"unique value"


def test_rename_nonexistent_key(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.rename("foo", "bar")

    assert isinstance(ctx.value, RESPONSE_ERRORS)


def test_renamenx_doesnt_exist(r: ClientType):
    r.set("foo", "unique value")
    assert r.renamenx("foo", "bar")
    assert r.get("foo") is None
    assert r.get("bar") == b"unique value"


def test_rename_does_exist(r: ClientType):
    r.set("foo", "unique value")
    r.set("bar", "unique value2")
    assert not r.renamenx("foo", "bar")
    assert r.get("foo") == b"unique value"
    assert r.get("bar") == b"unique value2"


def test_rename_expiry(r: ClientType):
    r.set("foo", "value1", ex=10)
    r.set("bar", "value2")
    r.rename("foo", "bar")
    assert r.ttl("bar") > 0


def test_keys(r: ClientType):
    r.set("", "empty")
    r.set("abc\n", "")
    r.set("abc\\", "")
    r.set("abcde", "")
    r.set(b"\xfe\xcd", "")
    assert sorted(r.keys()) == [b"", b"abc\n", b"abc\\", b"abcde", b"\xfe\xcd"]
    assert r.keys("??") == [b"\xfe\xcd"]
    # empty pattern not the same as no pattern
    assert r.keys("") == [b""]
    # ? must match \n
    assert sorted(r.keys("abc?")) == [b"abc\n", b"abc\\"]
    # must be anchored at both ends
    assert r.keys("abc") == []
    assert r.keys("bcd") == []
    # wildcard test
    assert r.keys("a*de") == [b"abcde"]
    # positive groups
    assert sorted(r.keys("abc[d\n]*")) == [b"abc\n", b"abcde"]
    assert r.keys("abc[c-e]?") == [b"abcde"]
    assert r.keys("abc[e-c]?") == [b"abcde"]
    assert r.keys("abc[e-e]?") == []
    assert r.keys("abcd[ef") == [b"abcde"]
    assert r.keys("abcd[]") == []
    # negative groups
    assert r.keys("abc[^d\\\\]*") == [b"abc\n"]
    assert r.keys("abc[^]e") == [b"abcde"]
    # escaping
    assert r.keys(r"abc\?e") == []
    assert r.keys(r"abc\de") == [b"abcde"]
    assert r.keys(r"abc[\d]e") == [b"abcde"]
    # some escaping cases that redis handles strangely
    assert r.keys("abc\\") == [b"abc\\"]
    assert r.keys(r"abc[\c-e]e") == []
    assert r.keys(r"abc[c-\e]e") == []


def test_contains(r: ClientType):
    assert not r.exists("foo")
    r.set("foo", "bar")
    assert r.exists("foo")


def test_delete(r: ClientType):
    r["foo"] = "bar"
    assert r.delete("foo") == 1
    assert r.get("foo") is None


@pytest.mark.slow
def test_delete_expire(r: ClientType):
    r.set("foo", "bar", ex=1)
    r.delete("foo")
    r.set("foo", "bar")
    sleep(2)
    assert r.get("foo") == b"bar"


def test_delete_multiple(r: ClientType):
    r["one"] = "one"
    r["two"] = "two"
    r["three"] = "three"
    # Since redis>=2.7.6 returns number of deleted items.
    assert r.delete("one", "two") == 2
    assert r.get("one") is None
    assert r.get("two") is None
    assert r.get("three") == b"three"
    assert r.delete("one", "two") == 0
    # If any keys are deleted, True is returned.
    assert r.delete("two", "three", "three") == 1
    assert r.get("three") is None


def test_delete_nonexistent_key(r: ClientType):
    assert r.delete("foo") == 0


def test_basic_sort(r: ClientType):
    r.rpush("foo", "2")
    r.rpush("foo", "1")
    r.rpush("foo", "3")

    assert r.sort("foo") == [b"1", b"2", b"3"]
    assert raw_command(r, "sort", "foo", "asc") == [b"1", b"2", b"3"]


def test_key_patterns(r: ClientType):
    r.mset({"one": 1, "two": 2, "three": 3, "four": 4})
    assert sorted(r.keys("*o*")) == [b"four", b"one", b"two"]
    assert r.keys("t??") == [b"two"]
    assert sorted(r.keys("*")) == [b"four", b"one", b"three", b"two"]
    assert sorted(r.keys()) == [b"four", b"one", b"three", b"two"]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_watch_when_setbit_does_not_change_value(r: ClientType, real_server_details: ServerDetails):
    r.set("foo", b"0")

    with r.pipeline() as p:
        p.watch("foo")
        assert r.setbit("foo", 0, 0) == 0
        assert p.multi() is None
        if real_server_details.server_type == "dragonfly":
            # Dragonfly dirties a watched key on any SETBIT, even one that writes back the value it already held.
            with pytest.raises((redis.WatchError, valkey.WatchError)):
                p.execute()
        else:
            assert p.execute() == []


def test_from_hypothesis_redis7(r: ClientType):
    r.set("foo", b"0")
    assert r.setbit("foo", 0, 0) == 0
    assert r.append("foo", b"") == 1

    r.set(b"", b"")
    assert r.setbit(b"", 0, 0) == 0
    assert r.get(b"") == b"\x00"


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_copy_preserves_expiry(r: ClientType, real_server_details: ServerDetails):
    expire_at = testtools.far_future_expiry(real_server_details.server_type)
    r.set("foo", "0")
    r.expireat("foo", expire_at)
    assert r.copy("foo", "bar") == 1
    assert r.expiretime("bar") == expire_at
    assert r.get("bar") == b"0"


def test_copy_replaces(r: ClientType):
    r.set("foo", "0")
    r.set("bar", "1")
    assert r.copy("foo", "bar") == 0
    assert r.get("bar") == b"1"

    assert r.copy("foo", "bar", replace=True) == 1
    assert r.get("bar") == b"0"


def test_copy_does_not_share_value_with_source(r: ClientType):
    r.rpush("list", "a")
    r.sadd("set", "a")
    r.zadd("zset", {"a": 1})
    r.hset("hash", "f", "a")
    for key in ("list", "set", "zset", "hash"):
        assert r.copy(key, key + "-copy") == 1

    r.rpush("list", "b")
    r.sadd("set-copy", "b")
    r.zadd("zset", {"a": 2})
    r.hset("hash-copy", "f", "b")

    assert r.lrange("list-copy", 0, -1) == [b"a"]
    assert set(r.smembers("set")) == {b"a"}  # valkey-py returns a list
    assert r.zscore("zset-copy", "a") == 1
    assert r.hget("hash", "f") == b"a"


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
def test_copy_db_does_not_share_value_with_source(r: ClientType):
    r.rpush("foo", "a")
    assert r.copy("foo", "foo", destination_db=1) == 1
    r.rpush("foo", "b")

    r.select(1)
    assert r.lrange("foo", 0, -1) == [b"a"]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_copy_replaces_with_expiry(r: ClientType, real_server_details: ServerDetails):
    expire_at = testtools.far_future_expiry(real_server_details.server_type)
    r.set("foo", "0")
    r.expireat("foo", expire_at)
    r.set("bar", "1")
    assert r.copy("foo", "bar") == 0
    assert r.get("bar") == b"1"

    assert r.copy("foo", "bar", replace=True) == 1
    assert r.get("bar") == b"0"

    assert r.expiretime("bar") == expire_at


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_copy_db_replaces_with_expire(r: ClientType):
    r.set("foo", "0")
    r.expireat("foo", 33177117420)

    r.select(1)
    r.set("bar", "1")

    r.select(2)
    assert r.copy("foo", "bar", destination_db="1") == 0

    r.select(1)
    assert r.get("bar") == b"1"

    r.select(2)
    assert r.copy("foo", "bar", destination_db="1", replace=True) == 1

    r.select(1)
    assert r.get("bar") == b"0"
    assert r.expiretime("bar") == 33177117420


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
def test_copy_invalid_db(r: ClientType):
    r.set("foo", "0")
    assert r.copy("foo", "bar", destination_db="1") == 1
    assert r.copy("foo", "bar", destination_db="3") == 1

    with pytest.raises(Exception, match=msgs.INVALID_INT_MSG[4:]) as ctx:
        r.copy("foo", "bar", destination_db="not a database")

    assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
def test_copy_non_existing_key(r: ClientType):
    r.set("foo", "0")
    assert r.copy("bar", "baz", destination_db="1") == 0
    assert r.copy("foo", "bar", destination_db="3") == 1

    with pytest.raises(Exception, match=msgs.INVALID_INT_MSG[4:]) as ctx:
        r.copy("foo", "bar", destination_db="not a database")

    assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
def test_copy_same_db(r: ClientType):
    r.select(1)
    r.set("foo", "0")
    with pytest.raises(Exception, match=msgs.SRC_DST_SAME_MSG[4:]) as ctx:
        r.copy("foo", "foo", destination_db="1")
    assert isinstance(ctx.value, RESPONSE_ERRORS)


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_copy_db_index_out_of_range(r: ClientType):
    r.set("foo", "0")
    for db in (-1, 16, 99):
        with pytest.raises(Exception, match=msgs.INVALID_DB_MSG[4:]) as ctx:
            raw_command(r, "copy", "foo", "bar", "DB", db)
        assert isinstance(ctx.value, RESPONSE_ERRORS)
    assert r.exists("bar") == 0


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly COPY has no DB option
@pytest.mark.supported_server_versions(min_redis_ver="6.2")
def test_copy_to_db_0(r: ClientType):
    # the test connection uses db 2; an explicit DB 0 must not fall back to the current db
    r.set("foo", "0")
    assert r.copy("foo", "bar", destination_db=0) == 1
    assert r.exists("bar") == 0
    r.select(0)
    assert r.get("bar") == b"0"
    r.select(2)
