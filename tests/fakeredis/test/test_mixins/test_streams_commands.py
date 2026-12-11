import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
import redis
import valkey

from fakeredis import _msgs as msgs
from fakeredis._typing import ClientType
from test import testtools
from test.conftest import ServerDetails
from test.testtools import get_protocol_version, resp_conversion


def get_ids(results: list[Any]):
    return [result[0] for result in results]


def add_items(r: ClientType, stream: str, n: int):
    id_list = []
    for i in range(n):
        id_list.append(r.xadd(stream, {"k": i}))
    return id_list


@pytest.mark.resp3_only
@pytest.mark.decode_responses
def test_xadd_xread_resp3(r: ClientType):
    stream = "stream"
    fields = {"some": "other"}
    m1 = r.xadd(stream, fields=fields)
    res = r.xread({stream: "0-0"}, block=0)
    assert isinstance(res, dict)
    assert stream in res
    assert res[stream] == [[(m1, fields)]]


def test_xadd_redis__green(r: ClientType):
    stream = "stream"
    before = int(1000 * time.time())
    m1 = r.xadd(stream, {"some": "other"})
    ts1, seq1 = m1.decode().split("-")
    after = int(1000 * time.time()) + 1
    assert before <= int(ts1) <= after
    seq1 = int(seq1)
    m2 = r.xadd(stream, {"add": "more"}, id=f"{ts1}-{seq1 + 1}")
    ts2, seq2 = m2.decode().split("-")
    assert ts1 == ts2
    assert int(seq2) == int(seq1) + 1

    stream = "stream2"
    m1 = r.xadd(stream, {"some": "other"})
    ts1, seq1 = m1.decode().split("-")
    ts1 = int(ts1) - 1
    with pytest.raises(Exception) as ctx:
        r.xadd(stream, {"add": "more"}, id=f"{ts1}-*")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        r.xadd(stream, {"add": "more"}, id=f"{ts1}-1")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_xadd_redis7(r: ClientType):  # Using ts-*
    stream = "stream"
    m1 = r.xadd(stream, {"some": "other"})
    ts1, seq1 = m1.decode().split("-")
    m2 = r.xadd(stream, {"add": "more"}, id=f"{ts1}-*")
    ts2, seq2 = m2.decode().split("-")
    ts1, seq1 = int(ts1), int(seq1)
    ts2, seq2 = int(ts2), int(seq2)
    assert ts2 == ts1
    assert seq2 == seq1 + 1


def test_xadd_maxlen(r: ClientType):
    stream = "stream"
    id_list = add_items(r, stream, 10)
    maxlen = 5
    id_list.append(r.xadd(stream, {"k": "new"}, maxlen=maxlen, approximate=False))
    assert r.xlen(stream) == maxlen
    results = r.xrange(stream, id_list[0])
    assert get_ids(results) == id_list[len(id_list) - maxlen :]
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r, "xadd", stream, "maxlen", "3", "minid", "sometestvalue", "field", "value"
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.set("non-a-stream", 1) == 1
    with pytest.raises(Exception) as ctx:
        r.xlen("non-a-stream")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_xadd_minid(r: ClientType):
    stream = "stream"
    id_list = add_items(r, stream, 10)
    minid = id_list[6]
    id_list.append(r.xadd(stream, {"k": "new"}, minid=minid, approximate=False))
    assert r.xlen(stream) == len(id_list) - 6
    results = r.xrange(stream, id_list[0])
    assert get_ids(results) == id_list[6:]


def test_xtrim(r: ClientType):
    stream = "stream"

    # trimming an empty key doesn't do anything
    assert r.xtrim(stream, 1000) == 0
    add_items(r, stream, 4)

    # trimming an amount larger than the number of messages doesn't do anything
    assert r.xtrim(stream, 5, approximate=False) == 0

    # 1 message is trimmed
    assert r.xtrim(stream, 3, approximate=False) == 1


@pytest.mark.supported_server_versions(min_redis_ver="6.2.4")
def test_xtrim_minlen_and_length_args(r: ClientType):
    stream = "stream"
    add_items(r, stream, 4)

    # Future self: No limits without approximate, according to the api
    # with pytest.raises(redis.ResponseError):
    #     assert r.xtrim(stream, 3, approximate=False, limit=2)

    with pytest.raises(Exception) as ctx:
        assert r.xtrim(stream, maxlen=3, minid="sometestvalue")

    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "xtrim", stream, "maxlen", "3", "minid", "sometestvalue")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # minid with a limit
    stream = "s2"
    m1 = add_items(r, stream, 4)[0]
    assert r.xtrim(stream, minid=m1, limit=3) == 0

    # pure minid
    m4 = add_items(r, stream, 4)[-1]
    assert r.xtrim(stream, approximate=False, minid=m4) == 7

    # minid approximate
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    m3 = r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    assert r.xtrim(stream, approximate=False, minid=m3) == 3


def test_xadd_nomkstream(r: ClientType):
    r.xadd("stream2", {"some": "other"}, nomkstream=True)
    assert r.xlen("stream2") == 0
    # nomkstream option
    stream = "stream"
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"some": "other"}, nomkstream=False)
    assert r.xlen(stream) == 2
    r.xadd(stream, {"some": "other"}, nomkstream=True)
    assert r.xlen(stream) == 3


def _add_to_stream(r: ClientType, stream_name: str, n: int):
    res = []
    for _ in range(n):
        res.append(r.xadd(stream_name, {"foo": "bar"}))
    return res


def test_xrevrange(r: ClientType):
    stream = "stream"
    m1, m2, m3, m4 = _add_to_stream(r, stream, 4)

    results = r.xrevrange(stream, max=m4)
    assert get_ids(results) == [m4, m3, m2, m1]

    results = r.xrevrange(stream, max=m3, min=m2)
    assert get_ids(results) == [m3, m2]

    results = r.xrevrange(stream, min=m3)
    assert get_ids(results) == [m4, m3]

    results = r.xrevrange(stream, min=m2, count=1)
    assert get_ids(results) == [m4]


def test_xrange_xrevrange_count(r: ClientType):
    stream = "stream"
    ids = [r.xadd(stream, {"n": i}, id=f"{i}-0") for i in range(1, 11)]

    assert get_ids(r.xrange(stream, count=3)) == ids[:3]
    assert get_ids(r.xrange(stream, min="4", count=3)) == ids[3:6]
    assert get_ids(r.xrange(stream, min="(4-0", count=3)) == ids[4:7]
    assert get_ids(r.xrange(stream, min="4", max="5", count=3)) == ids[3:5]
    assert get_ids(r.xrange(stream, min="9", count=3)) == ids[8:]
    assert get_ids(r.xrange(stream, min="5", max="4", count=3)) == []
    assert get_ids(r.xrange(stream, min="11", count=3)) == []
    assert get_ids(r.xrange(stream, count=100)) == ids

    assert get_ids(r.xrevrange(stream, count=3)) == ids[:6:-1]
    assert get_ids(r.xrevrange(stream, max="7", count=3)) == ids[6:3:-1]
    assert get_ids(r.xrevrange(stream, max="(7-0", count=3)) == ids[5:2:-1]
    assert get_ids(r.xrevrange(stream, max="5", min="4", count=3)) == ids[4:2:-1]
    assert get_ids(r.xrevrange(stream, max="2", count=3)) == ids[1::-1]
    assert get_ids(r.xrevrange(stream, max="4", min="5", count=3)) == []
    assert get_ids(r.xrevrange(stream, count=100)) == ids[::-1]


def test_xread_count_limits(r: ClientType):
    stream = "stream"
    ids = [r.xadd(stream, {"n": i}, id=f"{i}-0") for i in range(1, 11)]

    def read_ids(start: str, count: int):
        res = r.xread({stream: start}, count=count)
        entries = res[0][1] if isinstance(res, list) else res[stream.encode()][0]
        return get_ids(entries)

    assert read_ids("0", 3) == ids[:3]
    assert read_ids("4", 3) == ids[4:7]
    assert read_ids("8", 3) == ids[8:]
    assert read_ids("0", 100) == ids


@pytest.mark.unsupported_server_types("dragonfly", "kividb")
def test_xread_count_not_positive(r: ClientType):
    stream = "stream"
    for i in range(1, 6):
        r.xadd(stream, {"n": i}, id=f"{i}-0")
    everything = r.execute_command("XREAD", "STREAMS", stream, "0")
    assert r.execute_command("XREAD", "COUNT", "0", "STREAMS", stream, "0") == everything
    assert r.execute_command("XREAD", "COUNT", "-2", "STREAMS", stream, "0") == everything


def test_xrevrange_exclusive(r: ClientType):
    stream = "stream"
    m1, m2, m3, m4 = _add_to_stream(r, stream, 4)

    def _exc(key: bytes) -> bytes:
        return b"(" + key

    results = r.xrevrange(stream, max=_exc(m4))
    assert get_ids(results) == [m3, m2, m1]

    results = r.xrevrange(stream, max=_exc(m3), min=m2)
    assert get_ids(results) == [m2]

    results = r.xrevrange(stream, min=_exc(m3))
    assert get_ids(results) == [m4]

    results = r.xrevrange(stream, min=_exc(m1))
    assert get_ids(results) == [m4, m3, m2]


def test_xrange(r: ClientType):
    m = r.xadd("stream1", {"foo": "bar"})
    assert r.xrange("stream1") == [(m, {b"foo": b"bar"})]

    stream = "stream2"
    m = testtools.raw_command(r, "xadd", stream, "*", b"field", b"value", b"foo", b"bar")

    assert r.xrevrange(stream) == [(m, {b"field": b"value", b"foo": b"bar"})]

    stream = "stream"
    m1, m2, m3, m4 = _add_to_stream(r, stream, 4)

    results = r.xrange(stream, min=m1)
    assert get_ids(results) == [m1, m2, m3, m4]

    results = r.xrange(stream, min=m2, max=m3)
    assert get_ids(results) == [m2, m3]

    results = r.xrange(stream, max=m3)
    assert get_ids(results) == [m1, m2, m3]

    results = r.xrange(stream, max=m2, count=1)
    assert get_ids(results) == [m1]


@pytest.mark.unsupported_server_types("kividb")
def test_xrange_bounds_without_sequence_number(r: ClientType):
    for seq in (1, 2, 3):
        r.xadd("s", {"f": "v"}, id=f"5-{seq}")
    r.xadd("s", {"f": "v"}, id="6-0")
    # A bare millisecond time starts a range at its first sequence number and ends it at its last.
    assert get_ids(r.xrange("s", min="5", max="5")) == [b"5-1", b"5-2", b"5-3"]
    assert get_ids(r.xrevrange("s", max="5", min="-")) == [b"5-3", b"5-2", b"5-1"]
    assert get_ids(r.xrange("s", min="(5", max="+")) == [b"5-1", b"5-2", b"5-3", b"6-0"]
    assert get_ids(r.xrange("s", min="-", max="(6")) == [b"5-1", b"5-2", b"5-3", b"6-0"]
    r.xgroup_create("s", "g", id="0")
    r.xreadgroup("g", "c", {"s": ">"})
    assert [p["message_id"] for p in r.xpending_range("s", "g", min="-", max="5", count=10)] == [
        b"5-1",
        b"5-2",
        b"5-3",
    ]


def get_stream_message(client: ClientType, stream: str, message_id: bytes):
    """Fetch a stream message and format it as a (message_id, fields) pair"""
    response = client.xrange(stream, min=message_id, max=message_id)
    assert len(response) == 1
    return response[0]


def test_xread_multiple_streams_blocking(r: ClientType):
    stream1 = "stream1"
    stream2 = "stream2"
    r.xadd(stream1, {"foo": "bar"})
    r.xadd(stream2, {"bing": "baz"})

    res = r.xread(streams={stream1: 0, stream2: 0}, block=10)
    assert len(res) == 2


def test_xread_blocking_no_count(r: ClientType):
    k = b"key"
    r.xadd(k, {"value": 1234})
    streams = {k: "0"}
    m1 = r.xread(streams=streams, block=10)
    if get_protocol_version(r) == 3:
        m1 = m1[k][0]
    else:
        m1 = m1[0][1]
    assert m1[0][1] == {b"value": b"1234"}


def test_xread(r: ClientType, real_server_details: ServerDetails):
    stream = "stream"
    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"bing": "baz"})

    # xread starting at 0 returns both messages
    actual = r.xread(streams={stream: 0})
    assert actual == resp_conversion(
        r,
        {stream.encode(): [[get_stream_message(r, stream, m1), get_stream_message(r, stream, m2)]]},
        [[stream.encode(), [get_stream_message(r, stream, m1), get_stream_message(r, stream, m2)]]],
    )

    # xread starting at 0 and count=1 returns only the first message
    assert r.xread(streams={stream: 0}, count=1) == resp_conversion(
        r,
        {stream.encode(): [[get_stream_message(r, stream, m1)]]},
        [[stream.encode(), [get_stream_message(r, stream, m1)]]],
    )

    # xread starting at m1 returns only the second message
    assert r.xread(streams={stream: m1}) == resp_conversion(
        r,
        {stream.encode(): [[get_stream_message(r, stream, m2)]]},
        [[stream.encode(), [get_stream_message(r, stream, m2)]]],
    )

    # xread starting at the last message returns an empty list
    testtools.assert_empty_stream_read(
        r, real_server_details.server_type, "XREAD", "STREAMS", stream, m2
    )


def test_xread_count(r: ClientType):
    r.xadd("test", {"x": 1})
    result = r.xread(streams={"test": "0"}, count=100, block=10)
    if get_protocol_version(r) == 3:
        key, values = b"test", result[b"test"][0][0][1]
    else:
        key, values = result[0][0], result[0][1][0][1]
    assert key == b"test"
    assert values == {b"x": b"1"}


def test_xread_bad_commands(r: ClientType):
    with pytest.raises(Exception) as exc_info:
        testtools.raw_command(r, "xread", "foo", "11-1")
    assert isinstance(exc_info.value, (redis.ResponseError, valkey.ResponseError))
    print(exc_info)
    with pytest.raises(Exception) as ex2:
        testtools.raw_command(
            r,
            "xread",
            "streams",
            "foo",
        )
    assert isinstance(ex2.value, (redis.ResponseError, valkey.ResponseError))
    print(ex2)


def test_xdel(r: ClientType):
    stream = "stream"

    # deleting from an empty stream doesn't do anything
    assert r.xdel(stream, 1) == 0

    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"foo": "bar"})
    m3 = r.xadd(stream, {"foo": "bar"})

    # xdel returns the number of deleted elements
    assert r.xdel(stream, m1) == 1
    assert r.xdel(stream, m2, m3) == 2

    with pytest.raises(Exception) as ex:
        testtools.raw_command(r, "XDEL", stream)
    assert isinstance(ex.value, (redis.ResponseError, valkey.ResponseError))
    assert ex.value.args[0] == msgs.WRONG_ARGS_MSG6.format("xdel")[4:]
    assert r.xdel("non-existing-key", "1-1") == 0

    with pytest.raises(Exception) as ex:
        testtools.raw_command(r, "XDEL", stream, b"")
    assert isinstance(ex.value, (redis.ResponseError, valkey.ResponseError))
    assert ex.value.args[0] == "Invalid stream ID specified as stream command argument"


def test_xgroup_destroy(r: ClientType):
    stream = "stream"
    group = "group"
    r.xadd(stream, {"foo": "bar"})

    assert r.xgroup_destroy(stream, group) == 0

    r.xgroup_create(stream, group, 0)
    assert r.xgroup_destroy(stream, group) == 1


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_xgroup_create_connection7(r: ClientType):
    stream, group = "stream", "group"
    message_id = r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, message_id)
    r.xadd(stream, {"foo": "bar"})
    expected = [
        {
            "name": group.encode(),
            "consumers": 0,
            "pending": 0,
            "last-delivered-id": message_id,
            "entries-read": None,
            "lag": 1,
        }
    ]
    assert r.xinfo_groups(stream) == expected


@pytest.mark.supported_server_versions(min_redis_ver="7", max_redis_ver="8.2")
def test_xgroup_setid_redis7(r: ClientType, real_server_details: ServerDetails):
    stream, group = "stream", "group"
    message_id = r.xadd(stream, {"foo": "bar"})

    r.xgroup_create(stream, group, 0)
    # advance the last_delivered_id to the message_id
    r.xgroup_setid(stream, group, message_id, entries_read=2)
    # Dragonfly uses -1 as its "lag unknown" sentinel and reports it as nil.
    expected = [
        {
            "name": group.encode(),
            "consumers": 0,
            "pending": 0,
            "last-delivered-id": message_id,
            "entries-read": 2,
            "lag": None if real_server_details.server_type == "dragonfly" else -1,
        }
    ]
    assert r.xinfo_groups(stream) == expected


def test_xgroup_delconsumer(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer"
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)

    # a consumer that hasn't yet read any messages doesn't do anything
    assert r.xgroup_delconsumer(stream, group, consumer) == 0

    # read all messages from the group
    r.xreadgroup(group, consumer, streams={stream: ">"})

    # deleting the consumer should return 2 pending messages
    assert r.xgroup_delconsumer(stream, group, consumer) == 2


def test_xgroup_createconsumer(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer"
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)
    assert r.xgroup_createconsumer(stream, group, consumer) == 1
    # Adding consumer with existing consumer name does nothing
    assert r.xgroup_createconsumer(stream, group, consumer) == 0

    # read all messages from the group
    r.xreadgroup(group, consumer, streams={stream: ">"})

    # deleting the consumer should return 2 pending messages
    assert r.xgroup_delconsumer(stream, group, consumer) == 2


def test_xinfo_consumers(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})

    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer1, streams={stream: ">"}, count=1)
    r.xreadgroup(group, consumer2, streams={stream: ">"})
    info = r.xinfo_consumers(stream, group)
    assert len(info) == 2
    expected = [
        {"name": consumer1.encode(), "pending": 1},
        {"name": consumer2.encode(), "pending": 2},
    ]

    # we can't determine the idle/inactive time, so just make sure it's an int
    assert isinstance(info[0].pop("idle"), int)
    assert isinstance(info[1].pop("idle"), int)
    assert isinstance(info[0].pop("inactive", 0), int)
    assert isinstance(info[1].pop("inactive", 0), int)
    assert info == expected


def test_xreadgroup(r: ClientType, real_server_details: ServerDetails):
    stream, group, consumer = "stream", "group", "consumer1"
    with pytest.raises(Exception) as ctx:
        r.xreadgroup(group, consumer, streams={stream: ">"})
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    c1 = {b"foo": b"bar"}
    c2 = {b"bing": b"baz"}
    m1 = r.xadd(stream, c1)
    m2 = r.xadd(stream, c2)
    with pytest.raises(
        Exception, match=msgs.XREADGROUP_KEY_OR_GROUP_NOT_FOUND_MSG.format(stream, group)
    ) as ctx:
        r.xreadgroup(group, consumer, streams={stream: ">"})
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    r.xgroup_create(stream, group, 0)

    expected_resp2 = [
        [
            stream.encode(),
            [get_stream_message(r, stream, m1), get_stream_message(r, stream, m2)],
        ]
    ]
    expected_resp3 = {
        stream.encode(): [[get_stream_message(r, stream, m1), get_stream_message(r, stream, m2)]]
    }
    actual = r.xreadgroup(group, consumer, streams={stream: ">"})
    # xread starting at 0 returns both messages
    assert actual == resp_conversion(r, expected_resp3, expected_resp2)

    r.xgroup_destroy(stream, group)
    r.xgroup_create(stream, group, 0)

    expected_resp2 = [[stream.encode(), [get_stream_message(r, stream, m1)]]]
    expected_resp3 = {stream.encode(): [[get_stream_message(r, stream, m1)]]}
    actual = r.xreadgroup(group, consumer, streams={stream: ">"}, count=1)
    # xread with count=1 returns only the first message
    assert actual == resp_conversion(r, expected_resp3, expected_resp2)

    r.xgroup_destroy(stream, group)

    # create the group using $ as the last id meaning subsequent reads will only find messages added after this
    r.xgroup_create(stream, group, "$")

    # xread starting after the last message returns an empty message list
    testtools.assert_empty_stream_read(
        r,
        real_server_details.server_type,
        "XREADGROUP",
        "GROUP",
        group,
        consumer,
        "STREAMS",
        stream,
        ">",
    )

    # xreadgroup with noack does not have any items in the PEL
    r.xgroup_destroy(stream, group)
    r.xgroup_create(stream, group, "0")
    tmp = r.xreadgroup(group, consumer, streams={stream: ">"}, noack=True)
    if get_protocol_version(r) == 3:
        res = tmp[stream.encode()][0]
    else:
        res = tmp[0][1]
    assert len(res) == 2
    # now there should be nothing pending
    tmp = r.xreadgroup(group, consumer, streams={stream: "0"})
    if get_protocol_version(r) == 3:
        res = tmp[stream.encode()][0]
    else:
        res = tmp[0][1]
    assert len(res) == 0

    r.xgroup_destroy(stream, group)
    r.xgroup_create(stream, group, "0")

    expected_resp2 = [[stream.encode(), [(m1, c1), (m2, c2)]]]
    expected_resp3 = {stream.encode(): [[(m1, c1), (m2, c2)]]}
    actual = r.xreadgroup(group, consumer, streams={stream: ">"})
    assert actual == resp_conversion(r, expected_resp3, expected_resp2)
    # delete all the messages in the stream
    assert r.xtrim(stream, 0) == 2
    # The group keeps the ids of the deleted messages pending, with their fields gone.
    expected_resp2 = [[stream.encode(), [(m1, {}), (m2, {})]]]
    expected_resp3 = {stream.encode(): [[(m1, {}), (m2, {})]]}
    assert r.xreadgroup(group, consumer, streams={stream: "0"}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )
    # A blocking read that finds nothing: on dragonfly under RESP3 the empty-array reply
    # is not something redis-py can parse, so issue it raw there.
    testtools.assert_empty_stream_read(
        r,
        real_server_details.server_type,
        "XREADGROUP",
        "GROUP",
        group,
        consumer,
        "COUNT",
        10,
        "BLOCK",
        500,
        "STREAMS",
        stream,
        ">",
    )


def test_xinfo_stream(r: ClientType):
    stream = "stream"
    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"foo": "bar"})
    info = r.xinfo_stream(stream)

    expected_keys = {
        "length",
        "radix-tree-keys",
        "radix-tree-nodes",
        "last-generated-id",
        "groups",
        "first-entry",
        "last-entry",
    }
    assert (
        len(expected_keys.difference(info.keys())) == 0
    ), f"Missing keys: {expected_keys.difference(info.keys())}"
    assert info["length"] == 2
    assert info["first-entry"] == get_stream_message(r, stream, m1)
    assert info["last-entry"] == get_stream_message(r, stream, m2)


def assert_consumer_info(r: ClientType, stream: str, group: str, equal_keys: list) -> list:
    res = r.xinfo_consumers(stream, group)
    assert len(res) == len(equal_keys)
    for i in range(len(equal_keys)):
        for k in res[i]:
            if k in equal_keys[i]:
                assert res[i][k] == equal_keys[i][k], f"res[{i}][{k}] mismatch, {res}!={equal_keys}"
            else:
                print(f"res[{i}][{k}]={res[i][k]}")
    return res


def test_xack(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer"
    # xack on a stream that doesn't exist
    assert r.xack(stream, group, "0-0") == 0

    m1 = r.xadd(stream, {"one": "one"})
    m2 = r.xadd(stream, {"two": "two"})
    m3 = r.xadd(stream, {"three": "three"})

    # xack on a group that doesn't exist
    assert r.xack(stream, group, m1) == 0

    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})
    assert_consumer_info(r, stream, group, [{"name": b"consumer", "pending": 3}])
    assert r.xack(stream, group, m1) == 1
    time.sleep(0.01)
    res = assert_consumer_info(r, stream, group, [{"name": b"consumer", "pending": 2}])
    assert "idle" in res[0] and res[0]["idle"] > 0
    assert r.xack(stream, group, m2, m3) == 2
    assert_consumer_info(r, stream, group, [{"name": b"consumer", "pending": 0}])


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_xinfo_stream_redis7(r: ClientType, real_server_details: ServerDetails):
    stream = "stream"
    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"foo": "bar"})
    info = r.xinfo_stream(stream)

    assert info["length"] == 2
    assert info["first-entry"] == get_stream_message(r, stream, m1)
    assert info["last-entry"] == get_stream_message(r, stream, m2)
    assert info["max-deleted-entry-id"] == b"0-0"
    assert info["entries-added"] == 2
    assert info["recorded-first-entry-id"] == m1
    assert "last-generated-id" in info

    r.xtrim(stream, 0)
    # Info about empty stream. Dragonfly answers the missing entries with a null array where redis sends nil, which
    # redis-py's parser cannot read, so bypass it.
    empty_entry = testtools.null_array_reply(r, real_server_details.server_type)
    if real_server_details.server_type == "dragonfly":
        info = testtools.xinfo_stream_raw(r, stream)
    else:
        info = r.xinfo_stream(stream)

    assert info["length"] == 0
    assert info["first-entry"] == empty_entry
    assert info["last-entry"] == empty_entry
    assert info["max-deleted-entry-id"] == b"0-0"
    assert info["entries-added"] == 2
    assert info["recorded-first-entry-id"] == b"0-0"

    with pytest.raises(Exception) as ctx:
        r.xinfo_stream("non-existing-key")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_xinfo_stream_full(r: ClientType):
    stream, group = "stream", "group"
    m1 = r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)
    info = r.xinfo_stream(stream, full=True)

    assert info["length"] == 1
    assert m1 in info["entries"]
    assert len(info["groups"]) == 1


def test_xinfo_groups_missing_stream(r: ClientType):
    stream = "missing"

    with pytest.raises((redis.ResponseError, valkey.ResponseError), match="no such key"):
        r.xinfo_groups(stream)

    assert not r.exists(stream)


def test_xpending_missing_stream_or_group(r: ClientType, real_server_details: ServerDetails):
    stream, group = "stream", "group"
    # Dragonfly looks the key up before the group, so a missing stream is "no such key".
    missing_stream_error = (
        "no such key" if real_server_details.server_type == "dragonfly" else "NOGROUP"
    )

    with pytest.raises((redis.ResponseError, valkey.ResponseError), match=missing_stream_error):
        r.xpending(stream, group)

    assert not r.exists(stream)

    r.xadd(stream, {"foo": "bar"})
    with pytest.raises((redis.ResponseError, valkey.ResponseError), match="NOGROUP"):
        r.xpending(stream, group)


def test_xpending_pipeline_missing_stream_or_group(r: ClientType):
    stream, group = "stream", "group"
    with r.pipeline() as pipe:
        pipe.xinfo_groups(stream)
        pipe.xpending(stream, group)

        result = pipe.execute(raise_on_error=False)

    assert all(isinstance(item, (redis.ResponseError, valkey.ResponseError)) for item in result)
    assert not r.exists(stream)


def test_xpending(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"
    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)

    # xpending on a group that has no consumers yet
    expected = {"pending": 0, "min": None, "max": None, "consumers": []}
    assert r.xpending(stream, group) == expected

    # read 1 message from the group with each consumer
    r.xreadgroup(group, consumer1, streams={stream: ">"}, count=1)
    r.xreadgroup(group, consumer2, streams={stream: ">"}, count=1)

    expected = {
        "pending": 2,
        "min": m1,
        "max": m2,
        "consumers": [
            {"name": consumer1.encode(), "pending": 1},
            {"name": consumer2.encode(), "pending": 1},
        ],
    }
    assert r.xpending(stream, group) == expected


def test_xpending_range(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"
    m1 = r.xadd(stream, {"foo": "bar"})
    m2 = r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)

    # xpending range on a group that has no consumers yet
    assert r.xpending_range(stream, group, min="-", max="+", count=5) == []

    # read 1 message from the group with each consumer
    r.xreadgroup(group, consumer1, streams={stream: ">"}, count=1)
    r.xreadgroup(group, consumer2, streams={stream: ">"}, count=1)

    response = r.xpending_range(stream, group, min="-", max="+", count=5)
    assert len(response) == 2
    assert response[0]["message_id"] == m1
    assert response[0]["consumer"] == consumer1.encode()
    assert isinstance(response[0]["time_since_delivered"], int)
    assert response[0]["time_since_delivered"] >= 0
    assert response[0]["times_delivered"] == 1
    assert response[1]["message_id"] == m2
    assert response[1]["consumer"] == consumer2.encode()
    assert isinstance(response[1]["time_since_delivered"], int)
    assert response[1]["time_since_delivered"] >= 0
    assert response[1]["times_delivered"] == 1

    # test with consumer name
    response = r.xpending_range(stream, group, min="-", max="+", count=5, consumername=consumer1)
    assert response[0]["message_id"] == m1
    assert response[0]["consumer"] == consumer1.encode()


def test_xpending_range_idle(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"
    r.xadd(stream, {"foo": "bar"})
    r.xadd(stream, {"foo": "bar"})
    r.xgroup_create(stream, group, 0)

    # read 1 message from the group with each consumer
    r.xreadgroup(group, consumer1, streams={stream: ">"}, count=1)
    r.xreadgroup(group, consumer2, streams={stream: ">"}, count=1)

    response = r.xpending_range(stream, group, min="-", max="+", count=5)
    assert len(response) == 2
    response = r.xpending_range(stream, group, min="-", max="+", count=5, idle=1000)
    assert len(response) == 0


def test_xpending_range_negative(r: ClientType):
    stream, group = "stream", "group"
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min="-", max="+", count=None)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(ValueError):
        r.xpending_range(stream, group, min="-", max="+", count="one")
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min="-", max="+", count=-1)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(ValueError):
        r.xpending_range(stream, group, min="-", max="+", count=5, idle="one")
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min="-", max="+", count=5, idle=1.5)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min="-", max="+", count=5, idle=-1)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min=None, max=None, count=None, idle=0)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        r.xpending_range(stream, group, min=None, max=None, count=None, consumername=0)

    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))


@pytest.mark.supported_server_versions(min_redis_ver="7")
@testtools.run_test_if_redispy_ver("gte", "4.4")
def test_xautoclaim_redis7(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"

    message_id1 = r.xadd(stream, {"john": "wick"})
    message_id2 = r.xadd(stream, {"johny": "deff"})
    message = get_stream_message(r, stream, message_id1)
    r.xgroup_create(stream, group, 0)

    # trying to claim a message that isn't already pending doesn't do anything
    assert r.xautoclaim(stream, group, consumer2, min_idle_time=0) == [b"0-0", [], []]

    # read the group as consumer1 to initially claim the messages
    r.xreadgroup(group, consumer1, streams={stream: ">"})

    # claim one message as consumer2
    response = r.xautoclaim(stream, group, consumer2, min_idle_time=0, count=1)
    assert response[1] == [message]

    # reclaim the messages as consumer1, but use the justid argument which only returns message ids
    assert r.xautoclaim(stream, group, consumer1, min_idle_time=0, start_id=0, justid=True) == [
        message_id1,
        message_id2,
    ]
    assert r.xautoclaim(
        stream, group, consumer1, min_idle_time=0, start_id=message_id2, justid=True
    ) == [message_id2]


@testtools.run_test_if_redispy_ver("gte", "4.4")
def test_xautoclaim_cursor_is_zero_when_scan_completes(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    add_items(r, stream, 3)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})

    assert r.xautoclaim(stream, group, "consumer2", min_idle_time=0)[0] == b"0-0"

    # Nothing idle enough to claim still means the scan reached the end of the PEL.
    assert r.xautoclaim(stream, group, "consumer3", min_idle_time=999999, count=1)[0] == b"0-0"


@testtools.run_test_if_redispy_ver("gte", "4.4")
def test_xautoclaim_cursor_resumes_after_the_returned_window(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    ids = add_items(r, stream, 3)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})

    # COUNT stopped the scan early, so the cursor is the next entry to scan, not the last claimed.
    cursor, entries = r.xautoclaim(stream, group, "consumer2", min_idle_time=0, count=1)[:2]
    assert get_ids(entries) == [ids[0]]
    assert cursor == ids[1]


@testtools.run_test_if_redispy_ver("gte", "4.4")
def test_xautoclaim_pagination_terminates(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    ids = add_items(r, stream, 5)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})

    cursor, claimed, rounds = b"0-0", [], 0
    while rounds < 10:
        cursor, entries = r.xautoclaim(
            stream, group, "consumer2", min_idle_time=0, start_id=cursor, count=2
        )[:2]
        claimed.extend(get_ids(entries))
        rounds += 1
        if cursor == b"0-0":
            break

    assert cursor == b"0-0"
    assert claimed == ids


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_xclaim_trimmed_redis7(r: ClientType):
    # xclaim should not raise an exception if the item is not there
    stream, group = "stream", "group"

    r.xgroup_create(stream, group, id="$", mkstream=True)

    # add a couple of new items
    sid1 = r.xadd(stream, {"item": 0})
    sid2 = r.xadd(stream, {"item": 0})

    # read them from consumer1
    r.xreadgroup(group, "consumer1", {stream: ">"})

    # add a 3rd and trim the stream down to 2 items
    r.xadd(stream, {"item": 3}, maxlen=2, approximate=False)

    # xclaim them from consumer2 the item that is still in the stream should be returned
    item = r.xclaim(stream, group, "consumer2", 0, [sid1, sid2])
    assert len(item) == 1
    assert item[0][0] == sid2


def test_xclaim(r: ClientType):
    stream, group, consumer1, consumer2 = "stream", "group", "consumer1", "consumer2"

    message_id = r.xadd(stream, {"john": "wick"})
    message = get_stream_message(r, stream, message_id)
    r.xgroup_create(stream, group, 0)

    # trying to claim a message that isn't already pending doesn't do anything
    assert r.xclaim(stream, group, consumer2, min_idle_time=0, message_ids=(message_id,)) == []

    # read the group as consumer1 to initially claim the messages
    r.xreadgroup(group, consumer1, streams={stream: ">"})

    # claim the message as consumer2
    assert r.xclaim(stream, group, consumer2, min_idle_time=0, message_ids=(message_id,)) == [
        message
    ]

    # reclaim the message as consumer1, but use the justid argument which only returns message ids
    assert r.xclaim(
        stream, group, consumer1, min_idle_time=0, message_ids=(message_id,), justid=True
    ) == [message_id]


def _times_delivered(r: ClientType, stream: str, group: str) -> int:
    return r.xpending_range(stream, group, min="-", max="+", count=10)[0]["times_delivered"]


def _deliver_one(r: ClientType, stream: str, group: str, consumer: str = "consumer1") -> bytes:
    r.xgroup_create(stream, group, id="0", mkstream=True)
    message_id = r.xadd(stream, {"john": "wick"})
    r.xreadgroup(group, consumer, streams={stream: ">"})
    return message_id


def test_xclaim_justid_does_not_increment_delivery_count(r: ClientType):
    stream, group = "stream", "group"
    message_id = _deliver_one(r, stream, group)
    assert _times_delivered(r, stream, group) == 1

    assert r.xclaim(
        stream, group, "consumer2", min_idle_time=0, message_ids=(message_id,), justid=True
    ) == [message_id]
    assert _times_delivered(r, stream, group) == 1

    # Control: without JUSTID the same claim does advance the counter.
    r.xclaim(stream, group, "consumer1", min_idle_time=0, message_ids=(message_id,))
    assert _times_delivered(r, stream, group) == 2


def test_xautoclaim_justid_does_not_increment_delivery_count(r: ClientType):
    stream, group = "stream", "group"
    _deliver_one(r, stream, group)
    assert _times_delivered(r, stream, group) == 1

    r.xautoclaim(stream, group, "consumer2", min_idle_time=0, justid=True)
    assert _times_delivered(r, stream, group) == 1

    # Control: without JUSTID the same claim does advance the counter.
    r.xautoclaim(stream, group, "consumer1", min_idle_time=0)
    assert _times_delivered(r, stream, group) == 2


def test_xclaim_retrycount_sets_delivery_count(r: ClientType):
    stream, group = "stream", "group"
    message_id = _deliver_one(r, stream, group)

    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=(message_id,), retrycount=42)
    assert _times_delivered(r, stream, group) == 42

    # 0 is a value, not "no RETRYCOUNT given".
    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=(message_id,), retrycount=0)
    assert _times_delivered(r, stream, group) == 0

    # RETRYCOUNT wins over JUSTID.
    r.xclaim(
        stream,
        group,
        "consumer2",
        min_idle_time=0,
        message_ids=(message_id,),
        retrycount=7,
        justid=True,
    )
    assert _times_delivered(r, stream, group) == 7

    # A negative RETRYCOUNT means "not given" and falls through to the auto-increment.
    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=(message_id,), retrycount=-1)
    assert _times_delivered(r, stream, group) == 8


def test_xclaim_force_delivery_count(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    message_id = r.xadd(stream, {"john": "wick"})  # never delivered, so not in the PEL

    # FORCE creates the entry with a delivery count of 1, then applies the usual rule.
    r.xclaim(stream, group, "consumer1", min_idle_time=0, message_ids=(message_id,), force=True)
    assert _times_delivered(r, stream, group) == 2

    r.xack(stream, group, message_id)
    r.xclaim(
        stream,
        group,
        "consumer1",
        min_idle_time=0,
        message_ids=(message_id,),
        force=True,
        justid=True,
    )
    assert _times_delivered(r, stream, group) == 1

    r.xack(stream, group, message_id)
    r.xclaim(
        stream,
        group,
        "consumer1",
        min_idle_time=0,
        message_ids=(message_id,),
        force=True,
        retrycount=7,
    )
    assert _times_delivered(r, stream, group) == 7


def test_xclaim_min_idle_time_not_met_leaves_delivery_count(r: ClientType):
    stream, group = "stream", "group"
    message_id = _deliver_one(r, stream, group)

    assert (
        r.xclaim(stream, group, "consumer2", min_idle_time=999999, message_ids=(message_id,)) == []
    )
    assert _times_delivered(r, stream, group) == 1


def test_xread_blocking(
    create_connection: Callable[..., ClientType], real_server_details: ServerDetails
):
    # thread with xread block 0 should hang putting data in the stream should unblock it
    event = threading.Event()
    event.clear()

    def thread_func():
        while not event.is_set():
            time.sleep(0.1)
        r = create_connection(db=1)
        r.xadd("stream", {"x": "1"})
        time.sleep(0.1)

    t = threading.Thread(target=thread_func)
    t.start()
    r1 = create_connection(db=1)
    # Dragonfly answers a blocking XREAD woken by a new entry with the RESP2-style array, which redis-py's RESP3 parser
    # cannot consume, so the reply is read unparsed there.
    resp2_shape = testtools.disable_xread_parsing(r1, real_server_details.server_type)
    event.set()
    result = r1.xread({"stream": "$"}, block=0, count=1)
    event.clear()
    t.join()
    if resp2_shape:  # read unparsed, so the entry's fields come back as a flat array
        assert result[0][0] == b"stream"
        assert result[0][1][0][1] == [b"x", b"1"]
    elif get_protocol_version(r1) == 2:
        assert result[0][0] == b"stream"
        assert result[0][1][0][1] == {b"x": b"1"}
    else:
        assert b"stream" in result
        assert result[b"stream"][0][0][1] == {b"x": b"1"}


def test_stream_ttl(r: ClientType):
    stream = "stream"

    m1 = r.xadd(stream, {"foo": "bar"})
    assert r.xread(streams={stream: 0}) == resp_conversion(
        r,
        {b"stream": [[get_stream_message(r, stream, m1)]]},
        [[stream.encode(), [get_stream_message(r, stream, m1)]]],
    )
    assert r.xtrim(stream, 0) == 1
    assert r.ttl(stream) == -1


def test_xreadgroup_length_less_than_count(r: ClientType):
    r.xadd("test-events", {"message": "hello"})
    r.xadd("test-events", {"message": "bye"})

    r.xgroup_create("test-events", "group1", id="0", mkstream=True)
    messages = r.xreadgroup(
        groupname="group1",
        consumername="consumer1",
        streams={"test-events": ">"},
        count=10,
        block=2000,
    )
    assert len(messages) == 1


def test_xreadgroup_read_2(r: ClientType):
    priority_range = (0, 1)
    stream_name = "test_stream"
    streams = {f"{stream_name}:{priority}": ">" for priority in priority_range}
    consumer_name = "test_consumer"

    # Create group and stream for each priority
    for stream in streams:
        r.xgroup_create(stream, consumer_name, mkstream=True)

    # Add 1 message to each stream
    for stream in streams:
        r.xadd(stream, {"field": "value"})

    # Consumer reads a message from each stream
    messages = r.xreadgroup(consumer_name, consumer_name, streams)
    assert len(messages) == len(streams)


def test_xreadgroup_pel_read(r: ClientType, real_server_details: ServerDetails):
    stream, group, consumer = "stream", "group", "consumer1"
    c1 = {b"foo": b"bar"}
    c2 = {b"bing": b"baz"}
    m1 = r.xadd(stream, c1)
    m2 = r.xadd(stream, c2)
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})

    expected_resp2 = [[stream.encode(), [(m1, c1), (m2, c2)]]]
    expected_resp3 = {stream.encode(): [[(m1, c1), (m2, c2)]]}
    assert r.xreadgroup(group, consumer, streams={stream: "0"}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )
    assert r.xreadgroup(group, consumer, streams={stream: "0"}, count=100) == resp_conversion(
        r, expected_resp3, expected_resp2
    )

    expected_resp2 = [[stream.encode(), [(m2, c2)]]]
    expected_resp3 = {stream.encode(): [[(m2, c2)]]}
    assert r.xreadgroup(group, consumer, streams={stream: m1}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )

    # PEL read does not advance last_delivered_id
    testtools.assert_empty_stream_read(
        r,
        real_server_details.server_type,
        "XREADGROUP",
        "GROUP",
        group,
        consumer,
        "STREAMS",
        stream,
        ">",
    )

    # other consumer has empty PEL
    tmp = r.xreadgroup(group, "consumer2", streams={stream: "0"})
    res = tmp[stream.encode()][0] if get_protocol_version(r) == 3 else tmp[0][1]
    assert len(res) == 0


def test_xreadgroup_pel_read_multi_consumer(r: ClientType):
    stream, group = "stream", "group"
    c1 = {b"k": b"1"}
    c2 = {b"k": b"2"}
    m1 = r.xadd(stream, c1)
    m2 = r.xadd(stream, c2)
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, "consumer1", streams={stream: ">"}, count=1)
    r.xreadgroup(group, "consumer2", streams={stream: ">"}, count=1)

    expected_resp2 = [[stream.encode(), [(m1, c1)]]]
    expected_resp3 = {stream.encode(): [[(m1, c1)]]}
    assert r.xreadgroup(group, "consumer1", streams={stream: "0"}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )

    expected_resp2 = [[stream.encode(), [(m2, c2)]]]
    expected_resp3 = {stream.encode(): [[(m2, c2)]]}
    assert r.xreadgroup(group, "consumer2", streams={stream: "0"}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )


def test_xreadgroup_pel_read_count(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer1"
    c1 = {b"k": b"1"}
    m1 = r.xadd(stream, c1)
    r.xadd(stream, {"k": "2"})
    r.xadd(stream, {"k": "3"})
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})

    expected_resp2 = [[stream.encode(), [(m1, c1)]]]
    expected_resp3 = {stream.encode(): [[(m1, c1)]]}
    assert r.xreadgroup(group, consumer, streams={stream: "0"}, count=1) == resp_conversion(
        r, expected_resp3, expected_resp2
    )


def test_xreadgroup_pel_read_bumps_delivery_count(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer1"
    m1 = r.xadd(stream, {"k": "1"})
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})
    r.xreadgroup(group, consumer, streams={stream: "0"})
    r.xreadgroup(group, consumer, streams={stream: "0"})

    pending = r.xpending_range(stream, group, min="-", max="+", count=10)
    assert len(pending) == 1
    assert pending[0]["message_id"] == m1
    assert pending[0]["times_delivered"] == 3


def test_xreadgroup_pel_read_after_ack(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer1"
    c1 = {b"k": b"1"}
    m1 = r.xadd(stream, c1)
    m2 = r.xadd(stream, {"k": "2"})
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})
    r.xack(stream, group, m2)

    expected_resp2 = [[stream.encode(), [(m1, c1)]]]
    expected_resp3 = {stream.encode(): [[(m1, c1)]]}
    assert r.xreadgroup(group, consumer, streams={stream: "0"}) == resp_conversion(
        r, expected_resp3, expected_resp2
    )


def test_xreadgroup_pel_read_preserves_group_state(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer1"
    r.xadd(stream, {"k": "1"})
    m2 = r.xadd(stream, {"k": "2"})
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})

    before_group = r.xinfo_groups(stream)[0]
    before_consumer = next(
        c for c in r.xinfo_consumers(stream, group) if c["name"] == consumer.encode()
    )

    r.xreadgroup(group, consumer, streams={stream: "0"})
    r.xreadgroup(group, consumer, streams={stream: "0"})

    after_group = r.xinfo_groups(stream)[0]
    after_consumer = next(
        c for c in r.xinfo_consumers(stream, group) if c["name"] == consumer.encode()
    )

    assert after_group["last-delivered-id"] == before_group["last-delivered-id"] == m2
    if "entries-read" in before_group:
        assert after_group["entries-read"] == before_group["entries-read"]
    assert after_group["pending"] == before_group["pending"] == 2
    assert after_consumer["pending"] == before_consumer["pending"] == 2


def test_xreadgroup_pel_read_deleted_entry(r: ClientType):
    stream, group, consumer = "stream", "group", "consumer1"
    m1 = r.xadd(stream, {"k": "1"})
    r.xgroup_create(stream, group, 0)
    r.xreadgroup(group, consumer, streams={stream: ">"})
    r.xdel(stream, m1)

    tmp = r.xreadgroup(group, consumer, streams={stream: "0"})
    res = tmp[stream.encode()][0] if get_protocol_version(r) == 3 else tmp[0][1]
    assert len(res) == 1
    assert res[0][0] == m1


def test_xadd_change_time(r: ClientType):
    res = r.xadd("foobar", {"a": "1"})
    ts, _seq = res.decode().split("-")
    new_ts = int(ts) - 10
    new_id = f"{new_ts}-*"
    with pytest.raises(Exception) as ctx:
        r.xadd("foobar", {"a": "2"}, id=new_id)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_xinfo_groups_pending(r: ClientType):
    stream_name = "testing_stream"
    group_name = "testing_group"
    consumer_name = "testing_consumer"

    r.delete(stream_name)
    r.xgroup_create(stream_name, group_name, id="0", mkstream=True)

    r.xadd(stream_name, {"key": "value"})

    r.xreadgroup(group_name, consumer_name, {stream_name: ">"}, count=1)
    assert r.xpending(stream_name, group_name)["pending"] == 1
    assert r.xinfo_groups(stream_name)[0]["pending"] == 1


def test_xgroup_delconsumer_removes_the_consumers_pending_entries(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    add_items(r, stream, 2)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})

    assert r.xgroup_delconsumer(stream, group, "consumer1") == 2
    assert r.xpending_range(stream, group, min="-", max="+", count=10) == []
    assert r.xpending(stream, group)["pending"] == 0
    assert r.xinfo_groups(stream)[0]["pending"] == 0


def test_xgroup_delconsumer_ignores_entries_the_consumer_no_longer_owns(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    ids = add_items(r, stream, 2)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})
    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=ids)

    assert r.xgroup_delconsumer(stream, group, "consumer1") == 0
    pending = r.xpending_range(stream, group, min="-", max="+", count=10)
    assert [entry["message_id"] for entry in pending] == ids
    assert r.xpending(stream, group)["pending"] == 2


def test_xgroup_delconsumer_unknown_consumer(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    add_items(r, stream, 1)
    r.xreadgroup(group, "consumer1", streams={stream: ">"})

    assert r.xgroup_delconsumer(stream, group, "never-existed") == 0
    assert r.xpending(stream, group)["pending"] == 1


def test_xack_after_xgroup_delconsumer(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    message_id = add_items(r, stream, 1)[0]
    r.xreadgroup(group, "consumer1", streams={stream: ">"})
    r.xgroup_delconsumer(stream, group, "consumer1")

    # The entry is gone with its consumer, so acking it is a no-op rather than an error.
    assert r.xack(stream, group, message_id) == 0


def _consumer_pending(r: ClientType, stream: str, group: str) -> dict:
    return {consumer["name"]: consumer["pending"] for consumer in r.xinfo_consumers(stream, group)}


def _deliver(r: ClientType, stream: str, group: str, n: int, consumer: str = "consumer1") -> list:
    r.xgroup_create(stream, group, id="0", mkstream=True)
    ids = add_items(r, stream, n)
    r.xreadgroup(group, consumer, streams={stream: ">"})
    return ids


def test_xclaim_moves_the_pending_count_to_the_new_consumer(r: ClientType):
    stream, group = "stream", "group"
    ids = _deliver(r, stream, group, 1)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1}

    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=ids)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 0, b"consumer2": 1}


def test_xautoclaim_moves_the_pending_count_to_the_new_consumer(r: ClientType):
    stream, group = "stream", "group"
    _deliver(r, stream, group, 3)

    r.xautoclaim(stream, group, "consumer2", min_idle_time=0, count=2)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1, b"consumer2": 2}


def test_xclaim_by_the_current_owner_does_not_double_count(r: ClientType):
    stream, group = "stream", "group"
    ids = _deliver(r, stream, group, 1)

    r.xclaim(stream, group, "consumer1", min_idle_time=0, message_ids=ids)
    r.xclaim(stream, group, "consumer1", min_idle_time=0, message_ids=ids)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1}


def test_xack_after_a_claim_does_not_drive_pending_negative(r: ClientType):
    stream, group = "stream", "group"
    ids = _deliver(r, stream, group, 3)

    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=ids[:2])
    r.xack(stream, group, ids[0])
    r.xack(stream, group, ids[1])
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1, b"consumer2": 0}
    assert r.xpending(stream, group)["pending"] == 1


@pytest.mark.unsupported_server_types(
    "dragonfly"
)  # Dragonfly checks the IDs before the key and group
def test_xack_invalid_id_on_missing_key_or_group(r: ClientType):
    stream, group = "stream", "group"
    # A missing key or group answers 0 before any ID is looked at.
    assert r.xack("nokey", group, "notanid") == 0
    _deliver(r, stream, group, 1)
    assert r.xack(stream, "nogroup", "notanid") == 0


def test_xack_invalid_id(r: ClientType):
    stream, group = "stream", "group"
    ids = _deliver(r, stream, group, 2)
    with pytest.raises((redis.ResponseError, valkey.ResponseError), match="Invalid stream ID"):
        r.xack(stream, group, "notanid")
    # The bad ID is rejected before the valid one is acknowledged.
    with pytest.raises((redis.ResponseError, valkey.ResponseError), match="Invalid stream ID"):
        r.xack(stream, group, ids[0], "notanid")
    assert r.xpending(stream, group)["pending"] == 2


def test_xclaim_force_credits_the_claiming_consumer(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    message_id = add_items(r, stream, 1)[0]  # never delivered, so not in the PEL

    r.xclaim(stream, group, "consumer1", min_idle_time=0, message_ids=[message_id], force=True)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1}
    assert r.xpending(stream, group)["pending"] == 1


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_xclaim_of_an_entry_deleted_from_the_stream_releases_the_owner(r: ClientType):
    # Redis 7.0 made XCLAIM drop a PEL entry whose stream record is gone; 6.2 keeps it and hands it to the claimer
    # instead.
    stream, group = "stream", "group"
    ids = _deliver(r, stream, group, 2)
    r.xdel(stream, ids[0])

    r.xclaim(stream, group, "consumer2", min_idle_time=0, message_ids=[ids[0]])
    assert _consumer_pending(r, stream, group) == {b"consumer1": 1, b"consumer2": 0}
    assert r.xpending(stream, group)["pending"] == 1


def test_xreadgroup_noack_leaves_the_pending_count_at_zero(r: ClientType):
    stream, group = "stream", "group"
    r.xgroup_create(stream, group, id="0", mkstream=True)
    add_items(r, stream, 2)

    r.xreadgroup(group, "consumer1", streams={stream: ">"}, noack=True)
    assert _consumer_pending(r, stream, group) == {b"consumer1": 0}
    assert r.xpending(stream, group)["pending"] == 0


@pytest.mark.parametrize("count", [None, 5])
def test_xreadgroup_blocking(create_connection: Callable[..., ClientType], count: int | None):
    r = create_connection(db=1)  # not flushed between tests
    r.delete("stream")
    r.xadd("stream", {"x": "1"}, id="1-0")
    r.xgroup_create("stream", "group", id="0")
    # Entries already there are returned right away
    start = time.time()
    res = r.xreadgroup("group", "consumer", {"stream": ">"}, count=count, block=5000)
    assert time.time() - start < 1
    assert get_ids(testtools.raw_command(r, "XRANGE", "stream", "-", "+")) == [b"1-0"]
    entries = res[0][1] if get_protocol_version(r) == 2 else res[b"stream"][0]
    assert get_ids(entries) == [b"1-0"]

    # Otherwise the read waits for one
    def add_entry():
        time.sleep(0.2)
        create_connection(db=1).xadd("stream", {"x": "2"}, id="2-0")

    thread = threading.Thread(target=add_entry)
    thread.start()
    start = time.time()
    res = r.xreadgroup("group", "consumer", {"stream": ">"}, count=count, block=5000)
    assert time.time() - start >= 0.1
    thread.join()
    entries = res[0][1] if get_protocol_version(r) == 2 else res[b"stream"][0]
    assert get_ids(entries) == [b"2-0"]


# Dragonfly reads nothing for COUNT 0, and rejects a negative COUNT
@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize("count", [0, -1])
def test_xreadgroup_count_not_positive(r: ClientType, count: int):
    for i in range(1, 4):
        r.xadd("stream", {"x": i}, id=f"{i}-0")
    r.xgroup_create("stream", "group", id="0")
    # Like XREAD, a COUNT of 0 or less reads everything, both new entries and the consumer's history
    for start_id in (">", "0"):
        res = testtools.raw_command(
            r, "XREADGROUP", "GROUP", "group", "c", "COUNT", count, "STREAMS", "stream", start_id
        )
        entries = res[0][1] if isinstance(res, list) else res[b"stream"]
        assert get_ids(entries) == [b"1-0", b"2-0", b"3-0"]
