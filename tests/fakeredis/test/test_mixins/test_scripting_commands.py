import gc
import logging
import weakref
from collections.abc import Callable
from typing import cast

import pytest
import redis
import valkey

import fakeredis
from fakeredis._typing import ClientType
from test.conftest import ServerDetails
from test.testtools import raw_command

_ = pytest.importorskip("lupa")


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_script_exists_redis7(r: ClientType):
    # test response for no arguments by bypassing the py-redis command as it requires at least one argument
    with pytest.raises(Exception) as ctx:
        raw_command(r, "SCRIPT EXISTS")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # use single character characters for non-existing scripts, as those will never be equal to an actual sha1 hash
    # digest
    assert r.script_exists("a") == [0]
    assert r.script_exists("a", "b", "c", "d", "e", "f") == [0, 0, 0, 0, 0, 0]

    sha1_one = r.script_load("return 'a'")
    assert r.script_exists(sha1_one) == [1]
    assert r.script_exists(sha1_one, "a") == [1, 0]
    assert r.script_exists("a", "b", "c", sha1_one, "e") == [0, 0, 0, 1, 0]

    sha1_two = r.script_load("return 'b'")
    assert r.script_exists(sha1_one, sha1_two) == [1, 1]
    assert r.script_exists("a", sha1_one, "c", sha1_two, "e", "f") == [0, 1, 0, 1, 0, 0]


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize("args", [("a",), tuple("abcdefghijklmn")])
def test_script_flush_errors_with_args(r: ClientType, args: tuple[str, ...]):
    with pytest.raises(Exception) as ctx:
        raw_command(r, "SCRIPT FLUSH {}".format(" ".join(args)))
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_script_flush(r: ClientType):
    # generate/load six unique scripts and store their sha1 hash values
    sha1_values = [r.script_load(f"return '{char}'") for char in "abcdef"]

    # assert the scripts all exist prior to flushing
    assert r.script_exists(*sha1_values) == [1] * len(sha1_values)

    # flush and assert OK response
    assert r.script_flush() is True

    # assert none of the scripts exists after flushing
    assert r.script_exists(*sha1_values) == [0] * len(sha1_values)


def test_script_no_subcommands(r: ClientType):
    with pytest.raises(Exception) as ctx:
        raw_command(r, "SCRIPT")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(max_redis_ver="6.9")
@pytest.mark.unsupported_server_types("valkey")
def test_script_help(r: ClientType):
    assert raw_command(r, "SCRIPT HELP") == [
        b"SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        b"DEBUG (YES|SYNC|NO)",
        b"    Set the debug mode for subsequent scripts executed.",
        b"EXISTS <sha1> [<sha1> ...]",
        b"    Return information about the existence of the scripts in the script cache.",
        b"FLUSH [ASYNC|SYNC]",
        b"    Flush the Lua scripts cache. Very dangerous on replicas.",
        b"    When called without the optional mode argument, the behavior is determined by the",
        b"    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
        b"    * ASYNC: Asynchronously flush the scripts cache.",
        b"    * SYNC: Synchronously flush the scripts cache.",
        b"KILL",
        b"    Kill the currently executing Lua script.",
        b"LOAD <script>",
        b"    Load a script into the scripts cache without executing it.",
        b"HELP",
        b"    Prints this help.",
    ]


@pytest.mark.supported_server_versions(min_redis_ver="7.1")
@pytest.mark.unsupported_server_types("valkey", "dragonfly")
def test_script_help73(r: ClientType):
    assert raw_command(r, "SCRIPT HELP") == [
        b"SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        b"DEBUG (YES|SYNC|NO)",
        b"    Set the debug mode for subsequent scripts executed.",
        b"EXISTS <sha1> [<sha1> ...]",
        b"    Return information about the existence of the scripts in the script cache.",
        b"FLUSH [ASYNC|SYNC]",
        b"    Flush the Lua scripts cache. Very dangerous on replicas.",
        b"    When called without the optional mode argument, the behavior is determined by the",
        b"    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
        b"    * ASYNC: Asynchronously flush the scripts cache.",
        b"    * SYNC: Synchronously flush the scripts cache.",
        b"KILL",
        b"    Kill the currently executing Lua script.",
        b"LOAD <script>",
        b"    Load a script into the scripts cache without executing it.",
        b"HELP",
        b"    Print this help.",
    ]


@pytest.mark.supported_server_versions(max_redis_ver="7.1")
@pytest.mark.unsupported_server_types("dragonfly", "valkey")
def test_eval_blpop(r: ClientType):
    r.rpush("foo", "bar")
    with pytest.raises(Exception, match="This Redis command is not allowed from script") as ctx:
        r.eval('return redis.pcall("BLPOP", KEYS[1], 1)', 1, "foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_set_value_to_arg(r: ClientType):
    r.eval('redis.call("SET", KEYS[1], ARGV[1])', 1, "foo", "bar")
    val = r.get("foo")
    assert val == b"bar"


def test_eval_conditional(r: ClientType):
    lua = """
    local val = redis.call("GET", KEYS[1])
    if val == ARGV[1] then
        redis.call("SET", KEYS[1], ARGV[2])
    else
        redis.call("SET", KEYS[1], ARGV[1])
    end
    """
    r.eval(lua, 1, "foo", "bar", "baz")
    val = r.get("foo")
    assert val == b"bar"
    r.eval(lua, 1, "foo", "bar", "baz")
    val = r.get("foo")
    assert val == b"baz"


def test_eval_table(r: ClientType):
    lua = """
    local a = {}
    a[1] = "foo"
    a[2] = "bar"
    a[17] = "baz"
    return a
    """
    val = r.eval(lua, 0)
    assert val == [b"foo", b"bar"]


def test_eval_table_with_nil(r: ClientType):
    lua = """
    local a = {}
    a[1] = "foo"
    a[2] = nil
    a[3] = "bar"
    return a
    """
    val = r.eval(lua, 0)
    assert val == [b"foo"]


def test_eval_table_with_numbers(r: ClientType):
    lua = """
    local a = {}
    a[1] = 42
    return a
    """
    val = r.eval(lua, 0)
    assert val == [42]


def test_eval_table_with_false(r: ClientType):
    # false is a value, not a hole, so it does not end the array
    assert r.eval("return {1, false, 3}", 0) == [1, None, 3]


def test_eval_large_table(r: ClientType):
    val = r.eval("local a = {} for i = 1, 5000 do a[i] = i end return a", 0)
    assert val == list(range(1, 5001))


def test_eval_nested_table(r: ClientType):
    lua = """
    local a = {}
    a[1] = {}
    a[1][1] = "foo"
    return a
    """
    val = r.eval(lua, 0)
    assert val == [[b"foo"]]


def test_eval_iterate_over_argv(r: ClientType):
    lua = """
    for i, v in ipairs(ARGV) do
    end
    return ARGV
    """
    val = r.eval(lua, 0, "a", "b", "c")
    assert val == [b"a", b"b", b"c"]


def test_eval_iterate_over_keys(r: ClientType):
    lua = """
    for i, v in ipairs(KEYS) do
    end
    return KEYS
    """
    val = r.eval(lua, 2, "a", "b", "c")
    assert val == [b"a", b"b"]


def test_eval_mget(r: ClientType):
    r.set("foo1", "bar1")
    r.set("foo2", "bar2")
    val = r.eval('return redis.call("mget", "foo1", "foo2")', 2, "foo1", "foo2")
    assert val == [b"bar1", b"bar2"]


def test_eval_mget_not_set(r: ClientType):
    val = r.eval('return redis.call("mget", "foo1", "foo2")', 2, "foo1", "foo2")
    assert val == [None, None]


def test_eval_hgetall(r: ClientType):
    r.hset("foo", "k1", "bar")
    r.hset("foo", "k2", "baz")
    val = r.eval('return redis.call("hgetall", "foo")', 1, "foo")
    sorted_val = sorted([val[:2], val[2:]])
    assert sorted_val == [[b"k1", b"bar"], [b"k2", b"baz"]]


def test_eval_hgetall_iterate(r: ClientType):
    r.hset("foo", "k1", "bar")
    r.hset("foo", "k2", "baz")
    lua = """
    local result = redis.call("hgetall", "foo")
    for i, v in ipairs(result) do
    end
    return result
    """
    val = r.eval(lua, 1, "foo")
    sorted_val = sorted([val[:2], val[2:]])
    assert sorted_val == [[b"k1", b"bar"], [b"k2", b"baz"]]


def test_eval_invalid_command(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval('return redis.call("FOO")', 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_syntax_error(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval('return "', 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_runtime_error(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval('error("CRASH")', 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_more_keys_than_args(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval("return 1", 42)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_numkeys_float_string(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval("return KEYS[1]", "0.7", "foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_numkeys_integer_string(r: ClientType):
    val = r.eval("return KEYS[1]", "1", "foo")
    assert val == b"foo"


def test_eval_numkeys_negative(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval("return KEYS[1]", -1, "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_numkeys_float(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval("return KEYS[1]", 0.7, "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_global_variable(r: ClientType):
    # Redis doesn't allow script to define global variables
    with pytest.raises(Exception) as ctx:
        r.eval("a=10", 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_global_and_return_ok(r: ClientType):
    # Redis doesn't allow script to define global variables
    with pytest.raises(Exception) as ctx:
        r.eval(
            """
            a=10
            return redis.status_reply("Everything is awesome")
            """,
            0,
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_convert_number(r: ClientType):
    # Redis forces all Lua numbers to integer
    val = r.eval("return 3.2", 0)
    assert val == 3
    val = r.eval("return 3.8", 0)
    assert val == 3
    val = r.eval("return -3.8", 0)
    assert val == -3


def test_eval_convert_bool(r: ClientType):
    # Redis converts true to 1 and false to nil (which redis-py converts to None)
    assert r.eval("return false", 0) is None
    val = r.eval("return true", 0)
    assert val == 1
    assert not isinstance(val, bool)


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("valkey", "dragonfly")
def test_eval_call_bool7_redis(r: ClientType):
    # Redis doesn't allow Lua bools to be passed to [p]call
    with pytest.raises(Exception) as exc_info:
        r.eval('return redis.call("SET", KEYS[1], true)', 1, "testkey")
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    assert "Lua redis lib command arguments must be strings or integers" in str(exc_info.value)


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("redis", "dragonfly", "kividb")
def test_eval_call_bool7_valkey(r: ClientType):
    # Redis doesn't allow Lua bools to be passed to [p]call
    with pytest.raises(Exception) as exc_info:
        r.eval('return redis.call("SET", KEYS[1], true)', 1, "testkey")
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    assert "Command arguments must be strings or integers script" in str(exc_info.value)


def test_eval_return_error(r: ClientType):
    with pytest.raises(Exception, match="Testing") as exc_info:
        r.eval('return {err="Testing"}', 0)
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    assert isinstance(exc_info.value.args[0], str)
    with pytest.raises(Exception, match="Testing") as exc_info:
        r.eval('return redis.error_reply("Testing")', 0)
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    assert isinstance(exc_info.value.args[0], str)


def test_eval_return_redis_error(r: ClientType):
    with pytest.raises(Exception) as exc_info:
        r.eval('return redis.pcall("BADCOMMAND")', 0)
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    assert isinstance(exc_info.value.args[0], str)


def test_eval_return_ok(r: ClientType):
    val = r.eval('return {ok="Testing"}', 0)
    assert val == b"Testing"
    val = r.eval('return redis.status_reply("Testing")', 0)
    assert val == b"Testing"


def test_eval_return_ok_nested(r: ClientType):
    val = r.eval(
        """
        local a = {}
        a[1] = {ok="Testing"}
        return a
        """,
        0,
    )
    assert val == [b"Testing"]


def test_eval_return_ok_wrong_type(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval("return redis.status_reply(123)", 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_pcall(r: ClientType):
    val = r.eval(
        """
        local a = {}
        a[1] = redis.pcall("foo")
        return a
        """,
        0,
    )
    assert isinstance(val, list)
    assert len(val) == 1
    assert isinstance(val[0], (redis.ResponseError, valkey.ResponseError))


def test_eval_pcall_return_value(r: ClientType):
    with pytest.raises(Exception) as ctx:
        r.eval('return redis.pcall("foo")', 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_eval_delete(r: ClientType):
    r.set("foo", "bar")
    val = r.get("foo")
    assert val == b"bar"
    val = r.eval('redis.call("DEL", KEYS[1])', 1, "foo")
    assert val is None


def test_eval_exists(r: ClientType):
    val = r.eval('return redis.call("exists", KEYS[1]) == 0', 1, "foo")
    assert val == 1


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_flushdb(r: ClientType):
    r.set("foo", "bar")
    val = r.eval(
        """
        local value = redis.call("FLUSHDB");
        return type(value) == "table" and value.ok == "OK";
        """,
        0,
    )
    assert val == 1


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_flushall(r: ClientType, create_connection: Callable[..., ClientType]):
    r1 = create_connection(db=2)
    r2 = create_connection(db=3)

    r1["r1"] = "r1"
    r2["r2"] = "r2"

    val = r.eval(
        """
        local value = redis.call("FLUSHALL");
        return type(value) == "table" and value.ok == "OK";
        """,
        0,
    )

    assert val == 1
    assert "r1" not in r1
    assert "r2" not in r2


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_incrbyfloat(r: ClientType):
    r.set("foo", 0.5)
    val = r.eval(
        """
        local value = redis.call("INCRBYFLOAT", KEYS[1], 2.0);
        return type(value) == "string" and tonumber(value) == 2.5;
        """,
        1,
        "foo",
    )
    assert val == 1


def test_eval_lrange(r: ClientType):
    r.rpush("foo", "a", "b")
    val = r.eval(
        """
        local value = redis.call("LRANGE", KEYS[1], 0, -1);
        return type(value) == "table" and value[1] == "a" and value[2] == "b";
        """,
        1,
        "foo",
    )
    assert val == 1


def test_eval_ltrim(r: ClientType):
    r.rpush("foo", "a", "b", "c", "d")
    val = r.eval(
        """
        local value = redis.call("LTRIM", KEYS[1], 1, 2);
        return type(value) == "table" and value.ok == "OK";
        """,
        1,
        "foo",
    )
    assert val == 1
    assert r.lrange("foo", 0, -1) == [b"b", b"c"]


def test_eval_lset(r: ClientType):
    r.rpush("foo", "a", "b")
    val = r.eval(
        """
        local value = redis.call("LSET", KEYS[1], 0, "z");
        return type(value) == "table" and value.ok == "OK";
        """,
        1,
        "foo",
    )
    assert val == 1
    assert r.lrange("foo", 0, -1) == [b"z", b"b"]


def test_eval_sdiff(r: ClientType):
    r.sadd("foo", "a", "b", "c", "f", "e", "d")
    r.sadd("bar", "b")
    val = r.eval(
        """
        local value = redis.call("SDIFF", KEYS[1], KEYS[2]);
        if type(value) ~= "table" then
            return redis.error_reply(type(value) .. ", should be table");
        else
            return value;
        end
        """,
        2,
        "foo",
        "bar",
    )
    # Note: while fakeredis sorts the result when using Lua, this isn't actually part of the redis contract (see
    # https://github.com/antirez/redis/issues/5538), and for Redis 5 we need to sort val to pass the test.
    assert sorted(val) == [b"a", b"c", b"d", b"e", b"f"]


def test_script(r: ClientType):
    script = r.register_script("return ARGV[1]")
    result = script(args=[42])
    assert result == b"42"


@pytest.mark.fake_only
def test_lua_log(r: ClientType, caplog: pytest.LogCaptureFixture):
    logger = fakeredis._core._server.LOGGER
    script = """
        redis.log(redis.LOG_DEBUG, "debug")
        redis.log(redis.LOG_VERBOSE, "verbose")
        redis.log(redis.LOG_NOTICE, "notice")
        redis.log(redis.LOG_WARNING, "warning")
    """
    script = r.register_script(script)
    with caplog.at_level("DEBUG"):
        script()
    assert (
        len(
            set(caplog.record_tuples).intersection(
                {
                    (logger.name, logging.DEBUG, "debug"),
                    (logger.name, logging.INFO, "verbose"),
                    (logger.name, logging.INFO, "notice"),
                    (logger.name, logging.WARNING, "warning"),
                }
            )
        )
        == 4
    )


def test_lua_log_no_message(r: ClientType):
    script = "redis.log(redis.LOG_DEBUG)"
    script = r.register_script(script)
    with pytest.raises(Exception) as ctx:
        script()
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.fake_only
def test_lua_log_different_types(r: ClientType, caplog: pytest.LogCaptureFixture):
    logger = logging.getLogger("fakeredis")
    script = "redis.log(redis.LOG_DEBUG, 'string', 1, true, 3.14, 'string')"
    script = r.register_script(script)
    with caplog.at_level("DEBUG"):
        script()
    assert (
        len(
            set(caplog.record_tuples).intersection(
                {(logger.name, logging.DEBUG, "string 1 3.14 string")}
            )
        )
        == 1
    )


@pytest.mark.unsupported_server_types("dragonfly")
def test_lua_log_wrong_level(r: ClientType):
    script = "redis.log(10, 'string')"
    script = r.register_script(script)
    with pytest.raises(Exception) as ctx:
        script()
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.fake_only
def test_lua_log_defined_vars(r: ClientType, caplog: pytest.LogCaptureFixture):
    logger = fakeredis._core._server.LOGGER
    script = """
        local var='string'
        redis.log(redis.LOG_DEBUG, var)
    """
    script = r.register_script(script)
    with caplog.at_level("DEBUG"):
        script()
    assert (
        len(set(caplog.record_tuples).intersection({(logger.name, logging.DEBUG, "string")})) == 1
    )


def test_hscan_cursors_are_bytes(r: ClientType):
    r.hset("hkey", "foo", 1)

    result = r.eval(
        """
        local results = redis.call("HSCAN", KEYS[1], "0")
        return results[1]
        """,
        1,
        "hkey",
    )

    assert result == b"0"
    assert isinstance(result, bytes)


@pytest.mark.unsupported_server_types(
    "dragonfly"
)  # dragonfly refuses keys a script did not declare
def test_deleting_while_scan(r: ClientType):
    for i in range(100):
        r.set(f"key-{i}", i)

    assert len(r.keys()) == 100

    script = """
        local cursor = 0
        local seen = {}
        repeat
            local result = redis.call('SCAN', cursor)
            for _,key in ipairs(result[2]) do
                seen[#seen+1] = key
                redis.call('DEL', key)
            end
            cursor = tonumber(result[1])
        until cursor == 0
        return seen
    """

    assert len(r.register_script(script)()) == 100
    assert len(r.keys()) == 0


@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly returns the set in its own order
def test_sort_set_without_sorting_is_sorted_in_script(r: ClientType):
    r.sadd("s", "10", "9", "1", "-2")
    # Outside a script the order is unspecified, but a script gets the members lexicographically.
    assert r.eval("return redis.call('SORT', KEYS[1], 'BY', 'nosort')", 1, "s") == [
        b"-2",
        b"1",
        b"10",
        b"9",
    ]


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly")  # dragonfly returns the set in its own order
def test_sort_ro_set_without_sorting_is_sorted_in_script(r: ClientType):
    r.sadd("s", "10", "9", "1", "-2")
    assert r.eval("return redis.call('SORT_RO', KEYS[1], 'BY', 'nosort')", 1, "s") == [
        b"-2",
        b"1",
        b"10",
        b"9",
    ]


def test_eval_cjson_encode_decode(r: ClientType) -> None:
    # Simple encode and decode roundtrip
    lua = """
    local t = {foo = "bar", num = 42}
    local encoded = cjson.encode(t)
    local decoded = cjson.decode(encoded)
    return decoded["foo"] == "bar" and decoded["num"] == 42
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_eval_cjson_no_whitespace(r: ClientType) -> None:
    """Cjson library doesn't produce any whitespace on encoding."""
    lua = """
    local t = {foo = "bar", num = 42}
    return cjson.encode(t)
    """
    val = cast(bytes, r.eval(lua, 0))
    # We can't guarantee the order here, so allow both
    assert b'{"foo":"bar","num":42}' == val or b'{"num":42,"foo":"bar"}' == val


def test_eval_cjson_null_decode(r: ClientType) -> None:
    # null in JSON becomes cjson.null in Lua
    lua = """
    local json_str = '{"a":null, "b":"val"}'
    local t = cjson.decode(json_str)
    return t["a"] == cjson.null and t["b"] == "val"
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_eval_cjson_null_encode(r: ClientType) -> None:
    # Explicitly construct a table with cjson.null and check encoding
    lua = """
    local t = {a = cjson.null, b = "val"}
    return cjson.encode(t)
    """
    val = cast(bytes, r.eval(lua, 0))
    # Order of keys isn't guaranteed, but we can check JSON content
    assert b'"a":null' in val and b'"b":"val"' in val


def test_eval_cjson_nested_structure(r: ClientType) -> None:
    lua = """
    local t = {a = {b = {c = 1}}}
    local encoded = cjson.encode(t)
    local decoded = cjson.decode(encoded)
    return decoded["a"]["b"]["c"] == 1
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_eval_cjson_array(r: ClientType) -> None:
    lua = """
    local t = {"a", "b", "c"}
    local encoded = cjson.encode(t)
    local decoded = cjson.decode(encoded)
    return decoded[1] == "a" and decoded[2] == "b" and decoded[3] == "c"
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_eval_cjson_dict_array(r: ClientType) -> None:
    # lua tables allow a combination of array and dict, cjson should treat this as dict with int keys
    lua = """
    local t = {"a", "b", c=3}
    local encoded = cjson.encode(t)
    local decoded = cjson.decode(encoded)
    return decoded["1"] == "a" and decoded["2"] == "b" and decoded["c"] == 3
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_eval_cjson_mixed(r: ClientType) -> None:
    lua = """
    local t = {"a", "b", c={"d", "e", f=3}}
    local encoded = cjson.encode(t)
    local decoded = cjson.decode(encoded)
    return decoded["1"] == "a" and decoded["2"] == "b" and decoded["c"]["1"] == "d" and decoded["c"]["2"] == "e" and decoded["c"]["f"] == 3
    """
    val = r.eval(lua, 0)
    assert val == 1


def test_lock(r: ClientType) -> None:
    from redis.lock import Lock

    lock = Lock(r, "my-lock")
    lock.acquire()
    assert lock.locked() is True
    lock.release()


@pytest.mark.fake_only
def test_lua_runtime_reused_across_eval_calls(r: ClientType) -> None:
    """LuaRuntime should be cached on FakeServer and reused across eval calls."""
    server = r.connection_pool.connection_kwargs["server"]

    r.eval("return 1", 0)
    runtime_id_1 = id(server._lua_runtime)

    r.eval("return 2", 0)
    runtime_id_2 = id(server._lua_runtime)

    assert runtime_id_1 == runtime_id_2


@pytest.mark.fake
def test_lua_runtime_freed_with_server() -> None:
    """FakeServer (and its cached LuaRuntime) should be garbage collected when destroyed."""
    server = fakeredis.FakeServer()
    r = fakeredis.FakeRedis(server=server)

    r.eval("return 1", 0)
    assert hasattr(server, "_lua_runtime")

    server_ref = weakref.ref(server)
    assert server_ref() is not None

    del r
    del server
    gc.collect()

    assert server_ref() is None


@pytest.mark.fake_only
def test_lua_state_isolated_between_eval_calls(r: ClientType) -> None:
    """Lua state should not leak between eval calls when runtime is reused."""
    # First call: set KEYS/ARGV and return them
    result1 = r.eval("return {KEYS[1], ARGV[1]}", 1, "key1", "arg1")
    assert result1 == [b"key1", b"arg1"]

    # Second call: different KEYS/ARGV should be independent
    result2 = r.eval("return {KEYS[1], ARGV[1]}", 1, "key2", "arg2")
    assert result2 == [b"key2", b"arg2"]

    # Third call: no KEYS/ARGV - verify they're reset (nil in Lua = empty table returned)
    result3 = r.eval("return {KEYS[1], ARGV[1]}", 0)
    assert result3 == []  # Lua tables stop at first nil

    # Verify KEYS/ARGV are actually nil, not stale values
    result4 = r.eval("return KEYS[1] == nil and ARGV[1] == nil", 0)
    assert result4 == 1  # true in Lua = 1


def test_eval_call_uses_resp2_shapes_whatever_the_client_speaks(
    r: ClientType, real_server_details: ServerDetails
) -> None:
    """A script sees RESP2 replies even on a RESP3 connection, until it asks for RESP3."""
    r.zadd("z", {"member": 42})
    script = """
    local candidate = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    return {#candidate, candidate[1], candidate[2]}
    """
    # Flat member/score, not a nested pair — identical under both protocols. Dragonfly hands the score to Lua as a
    # number, where redis sends the RESP2 bulk string.
    score = 42 if real_server_details.server_type == "dragonfly" else b"42"
    assert r.eval(script, 1, "z") == [2, b"member", score]


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_setresp_3_selects_resp3_shapes(r: ClientType) -> None:
    r.hset("h", mapping={"field": "value"})
    script = """
    redis.setresp(3)
    local reply = redis.call('HGETALL', KEYS[1])
    if reply['map'] == nil then return 'not-a-map' end
    return reply['map']['field']
    """
    assert r.eval(script, 1, "h") == b"value"


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_setresp_2_matches_the_default(r: ClientType) -> None:
    r.hset("h", mapping={"field": "value"})
    script = """
    {setresp}
    local reply = redis.call('HGETALL', KEYS[1])
    if reply['map'] ~= nil then return 'a-map' end
    return {{reply[1], reply[2]}}
    """
    assert r.eval(script.format(setresp="redis.setresp(2)"), 1, "h") == [b"field", b"value"]
    assert r.eval(script.format(setresp=""), 1, "h") == [b"field", b"value"]


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_setresp_does_not_leak_into_the_next_script(r: ClientType) -> None:
    r.hset("h", mapping={"field": "value"})
    assert r.eval("redis.setresp(3) return 'ok'", 0) == b"ok"

    # The next script starts from RESP2 again.
    script = """
    local reply = redis.call('HGETALL', KEYS[1])
    if reply['map'] ~= nil then return 'a-map' end
    return reply[1]
    """
    assert r.eval(script, 1, "h") == b"field"


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize("script", ["redis.setresp(1)", "redis.setresp(4)", "redis.setresp(nil)"])
def test_eval_setresp_rejects_other_versions(r: ClientType, script: str) -> None:
    with pytest.raises(Exception) as ctx:
        r.eval(script, 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert "RESP version must be 2 or 3" in str(ctx.value)


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize("script", ["redis.setresp()", "redis.setresp(2, 3)"])
def test_eval_setresp_requires_exactly_one_argument(r: ClientType, script: str) -> None:
    with pytest.raises(Exception) as ctx:
        r.eval(script, 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert "requires one argument" in str(ctx.value)


@pytest.mark.unsupported_server_types("dragonfly")
def test_eval_returns_resp3_shapes_a_script_built(r: ClientType) -> None:
    """A script may hand back the RESP3 types redis.setresp(3) produces."""
    assert r.eval("return {double=3.5}", 0) in (b"3.5", 3.5)
    assert r.eval("return {map={field='value'}}", 0) in ([b"field", b"value"], {b"field": b"value"})


def test_eval_container_command(r: ClientType):
    r.xadd("foo", {"a": 1})
    assert r.eval("return redis.call('XGROUP', 'CREATE', KEYS[1], 'group', '$')", 1, "foo") == b"OK"
    assert len(r.eval("return redis.call('xinfo', 'groups', KEYS[1])", 1, "foo")) == 1


def test_eval_global_variable_does_not_break_later_scripts(r: ClientType):
    # A script rejected for setting a global must not leave it behind for the scripts that follow
    with pytest.raises(Exception) as ctx:
        r.eval("a=10", 0)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.eval("return redis.call('set', KEYS[1], ARGV[1])", 1, "foo", "bar") == b"OK"
    assert r.get("foo") == b"bar"
