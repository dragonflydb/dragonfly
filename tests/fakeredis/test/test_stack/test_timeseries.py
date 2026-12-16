import math
import time
from time import sleep
from typing import Any, AnyStr

import pytest
import redis
import valkey

from fakeredis import _msgs as msgs
from fakeredis._typing import ClientType
from test.testtools import (
    get_protocol_version,
    raw_command,
    resp_conversion,
    resp_conversion_from_resp2,
)

timeseries_tests = pytest.importorskip("probables")
pytestmark = []
pytestmark.extend(
    [
        pytest.mark.supported_server_versions(min_redis_ver="7"),
        pytest.mark.unsupported_server_types("dragonfly", "valkey"),
    ]
)


class InfoClass:
    def __init__(self, r: ClientType, response: dict[AnyStr, Any]):
        if get_protocol_version(r) == 2:
            self.rules = response.get("rules")
            self.source_key = response.get("source_key")
            self.chunk_count = response.get("chunk_count")
            self.memory_usage = response.get("memory_usage")
            self.total_samples = response.get("total_samples")
            self.labels = response.get("labels")
            self.retention_msecs = response.get("retention_msecs")
            self.last_timestamp = response.get("last_timestamp")
            self.first_timestamp = response.get("first_timestamp")
            self.max_samples_per_chunk = response.get("max_samples_per_chunk")
            self.chunk_size = response["chunk_size"]
            self.duplicate_policy = response["duplicate_policy"]
        else:
            self.rules = response.get(b"rules")
            self.source_key = response.get(b"sourceKey")
            self.chunk_count = response.get(b"chunkCount")
            self.memory_usage = response.get(b"memoryUsage")
            self.total_samples = response.get(b"totalSamples")
            self.labels = {k.decode(): v.decode() for k, v in response.get(b"labels").items()}
            self.retention_msecs = response.get(b"retentionTime")
            self.last_timestamp = response.get(b"lastTimestamp")
            self.first_timestamp = response.get(b"firstTimestamp")
            self.max_samples_per_chunk = response.get(b"maxSamplesPerChunk")
            self.chunk_size = response[b"chunkSize"]
            self.duplicate_policy = (
                response[b"duplicatePolicy"].decode() if response.get(b"duplicatePolicy") else None
            )

    def __getitem__(self, k: str):
        return getattr(self, k)


def test_ts_type(r: ClientType):
    key = "key"
    r.ts().add(key, "*", 1)
    assert r.type(key) == b"TSDB-TYPE"


def test_add_ts_close(r: ClientType):
    ts1 = r.ts().add(5, "*", 1)
    time.sleep(0.001)
    ts2 = r.ts().add(5, "*", 1)
    assert abs(ts2 - ts1) < 5


def test_createrule_errors(r: ClientType):
    timeseries = r.ts()
    with pytest.raises(Exception) as e:
        timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_DOES_NOT_EXIST

    timeseries.create("t1")
    with pytest.raises(Exception) as e:
        timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_DOES_NOT_EXIST

    timeseries.create("t2")
    with pytest.raises(Exception) as e:
        raw_command(r, "TS.CREATERULE", "t1", "t2", "AGGREGATION", "sum", 10, 1, 2)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) in msgs.WRONG_ARGS_MSG6.format("ts.createrule")

    with pytest.raises(Exception) as e:
        raw_command(r, "TS.CREATERULE", "t1", "t2", "AGGREGATION", "sum", 10, "20c")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_BAD_TIMESTAMP


def test_deleterule_errors(r: ClientType):
    timeseries = r.ts()
    with pytest.raises(Exception) as e:
        timeseries.deleterule("t1", "t2")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_DOES_NOT_EXIST

    timeseries.create("t1")
    with pytest.raises(Exception) as e:
        timeseries.deleterule("t1", "t2")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_RULE_DOES_NOT_EXIST


def test_create_key_exist(r: ClientType):
    assert r.ts().create(1)
    with pytest.raises(Exception) as e:
        r.ts().create(1)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_EXISTS


def test_create_bad_duplicate_policy(r: ClientType):
    with pytest.raises(Exception) as e:
        assert r.ts().create(1, duplicate_policy="bad")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_INVALID_DUPLICATE_POLICY


def test_create(r: ClientType):
    assert r.ts().create(1)
    assert r.ts().create(2, retention_msecs=5)
    assert r.ts().create(3, labels={"Redis": "Labs"})
    assert r.ts().create(4, retention_msecs=20, labels={"Time": "Series"})
    info = r.ts().info(4)
    info = InfoClass(r, info)
    assert 20 == info["retention_msecs"]
    assert "Series" == info["labels"]["Time"]

    # Test for a chunk size of 128 Bytes
    assert r.ts().create("time-serie-1", chunk_size=128)
    info = r.ts().info("time-serie-1")
    info = InfoClass(r, info)
    assert 128 == info["chunk_size"]


def test_create_duplicate_policy(r: ClientType):
    # Test for duplicate policy
    for duplicate_policy in ["block", "last", "first", "min", "max"]:
        ts_name = f"time-serie-ooo-{duplicate_policy}"
        assert r.ts().create(ts_name, duplicate_policy=duplicate_policy)
        info = r.ts().info(ts_name)
        info = InfoClass(r, info)
        assert duplicate_policy == info["duplicate_policy"]


def test_alter(r: ClientType):
    assert r.ts().create(1)
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert 0 == info["retention_msecs"]
    assert r.ts().alter(1, retention_msecs=10)
    assert {} == InfoClass(r, r.ts().info(1))["labels"]
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert 10 == info["retention_msecs"]

    assert r.ts().alter(1, labels={"Time": "Series"})
    assert "Series" == InfoClass(r, r.ts().info(1))["labels"]["Time"]
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert 10 == info["retention_msecs"]

    # Test for a chunk size of 50 Bytes on TS.ALTER
    with pytest.raises(Exception) as e:
        r.ts().alter(1, chunk_size=50)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert (
        str(e.value)
        == "TSDB: CHUNK_SIZE value must be a multiple of 8 in the range [48 .. 1048576]"
    )


def test_add(r: ClientType):
    assert 1 == r.ts().add(1, 1, 1)
    assert 2 == r.ts().add(2, 2, 3, retention_msecs=10)
    assert 3 == r.ts().add(3, 3, 2, labels={"Redis": "Labs"})
    assert 4 == r.ts().add(4, 4, 2, retention_msecs=10, labels={"Redis": "Labs", "Time": "Series"})

    info = r.ts().info(4)
    info = InfoClass(r, info)
    assert 10 == info["retention_msecs"]
    assert "Labs" == info["labels"]["Redis"]

    # Test for a chunk size of 128 Bytes on TS.ADD
    assert r.ts().add("time-serie-1", 1, 10.0, chunk_size=128)
    info = r.ts().info("time-serie-1")
    info = InfoClass(r, info)
    assert 128 == info["chunk_size"]


def test_add_before_retention(r: ClientType):
    r.ts().create("time-serie-1", retention_msecs=1000)
    assert r.ts().add("time-serie-1", 10000, 10.0)
    with pytest.raises(Exception) as e:
        r.ts().add("time-serie-1", 2, 20.0)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_TIMESTAMP_OLDER_THAN_RETENTION


def test_add_before_last(r: ClientType):
    r.ts().create("time-serie-1", retention_msecs=1000)
    assert r.ts().add("time-serie-1", 100, 10.0) == 100
    assert r.ts().add("time-serie-1", 2, 20.0) == 2

    assert r.ts().incrby("time-serie-1", 10.0, timestamp=100) == 100
    with pytest.raises(Exception) as e:
        r.ts().incrby("time-serie-1", 20.0, timestamp=2)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert (
        str(e.value) == msgs.TIMESERIES_TIMESTAMP_LOWER_THAN_MAX_V7
        or str(e.value) == msgs.TIMESERIES_TIMESTAMP_LOWER_THAN_MAX_V6
    )


def test_add_duplicate_policy(r: ClientType):
    # Test for duplicate policy BLOCK
    assert 1 == r.ts().add("time-serie-add-ooo-block", 1, 5.0)
    with pytest.raises(Exception) as e:
        r.ts().add("time-serie-add-ooo-block", 1, 5.0, on_duplicate="block")
    assert str(e.value).startswith(
        "TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode"
    )

    # Test for duplicate policy LAST
    assert 1 == r.ts().add("time-serie-add-ooo-last", 1, 5.0)
    assert 1 == r.ts().add("time-serie-add-ooo-last", 1, 10.0, on_duplicate="last")
    assert 10.0 == r.ts().get("time-serie-add-ooo-last")[1]

    # Test for duplicate policy FIRST
    assert 1 == r.ts().add("time-serie-add-ooo-first", 1, 5.0)
    assert 1 == r.ts().add("time-serie-add-ooo-first", 1, 10.0, on_duplicate="first")
    assert 5.0 == r.ts().get("time-serie-add-ooo-first")[1]

    # Test for duplicate policy MAX
    assert 1 == r.ts().add("time-serie-add-ooo-max", 1, 5.0)
    assert 1 == r.ts().add("time-serie-add-ooo-max", 1, 10.0, on_duplicate="max")
    assert 10.0 == r.ts().get("time-serie-add-ooo-max")[1]

    # Test for duplicate policy MIN
    assert 1 == r.ts().add("time-serie-add-ooo-min", 1, 5.0)
    assert 1 == r.ts().add("time-serie-add-ooo-min", 1, 10.0, on_duplicate="min")
    assert 5.0 == r.ts().get("time-serie-add-ooo-min")[1]


def test_madd(r: ClientType):
    r.ts().create("a")
    assert [1, 2, 3] == r.ts().madd([("a", 1, 5), ("a", 2, 10), ("a", 3, 15)])


def test_incrby_decrby(r: ClientType):
    for _ in range(100):
        assert r.ts().incrby(1, 1)
        sleep(0.001)
    assert 100 == r.ts().get(1)[1]
    for _ in range(100):
        assert r.ts().decrby(1, 1)
        sleep(0.001)
    assert 0 == r.ts().get(1)[1]

    assert r.ts().incrby(2, 1.5, timestamp=5)
    assert r.ts().get(2) == resp_conversion(r, [5, 1.5], (5, 1.5))
    assert r.ts().incrby(2, 2.25, timestamp=7)
    assert r.ts().get(2) == resp_conversion(r, [7, 3.75], (7, 3.75))

    assert r.ts().decrby(2, 1.5, timestamp=15)
    assert r.ts().get(2) == resp_conversion(r, [15, 2.25], (15, 2.25))

    # Test for a chunk size of 128 Bytes on TS.INCRBY
    assert r.ts().incrby("time-serie-1", 10, chunk_size=128)
    info = r.ts().info("time-serie-1")
    info = InfoClass(r, info)
    assert 128 == info["chunk_size"]

    # Test for a chunk size of 128 Bytes on TS.DECRBY
    assert r.ts().decrby("time-serie-2", 10, chunk_size=128)
    info = r.ts().info("time-serie-2")
    info = InfoClass(r, info)
    assert 128 == info["chunk_size"]


def test_create_and_delete_rule(r: ClientType):
    # test rule creation
    time = 100
    r.ts().create(1)
    r.ts().create(2)
    r.ts().createrule(1, 2, "avg", 100)
    for i in range(50):
        r.ts().add(1, time + i * 2, 1)
        r.ts().add(1, time + i * 2 + 1, 2)
    r.ts().add(1, time * 2, 1.5)
    assert round(r.ts().get(2)[1], 1) == 1.5
    info1 = r.ts().info(1)
    info1 = InfoClass(r, info1)
    if get_protocol_version(r) == 2:
        assert info1.rules[0][1] == 100
    else:
        assert info1.rules[b"2"][0] == 100

    info2 = r.ts().info(2)
    info2 = InfoClass(r, info2)
    assert info2["source_key"] == b"1"

    # test rule deletion
    r.ts().deleterule(1, 2)
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert not info["rules"]
    info2 = r.ts().info(2)
    info2 = InfoClass(r, info2)
    assert info2["source_key"] is None


def test_del_range(r: ClientType):
    with pytest.raises(Exception) as e:
        r.ts().delete("test", 0, 100)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_DOES_NOT_EXIST

    for i in range(100):
        r.ts().add(1, i, i % 7)
    assert 22 == r.ts().delete(1, 0, 21)
    assert [] == r.ts().range(1, 0, 21)
    assert r.ts().range(1, 22, 22) == resp_conversion(r, [[22, 1.0]], [(22, 1.0)])

    assert r.ts().delete(1, 60, 3) == 0


def test_range(r: ClientType):
    for i in range(100):
        r.ts().add(1, i, i % 7)
    assert 100 == len(r.ts().range(1, 0, 200))
    for i in range(100):
        r.ts().add(1, i + 200, i % 7)
    assert 200 == len(r.ts().range(1, 0, 500))

    range_with_count_result = r.ts().range(1, 0, 500, count=10)
    assert 10 == len(range_with_count_result)
    assert range_with_count_result[0] == resp_conversion(r, [0, 0], (0, 0))

    # last sample isn't returned
    assert 20 == len(r.ts().range(1, 0, 500, aggregation_type="avg", bucket_size_msec=10))


def test_range_advanced(r: ClientType):
    for i in range(100):
        r.ts().add(1, i, i % 7)
        r.ts().add(1, i + 200, i % 7)

    assert 2 == len(
        r.ts().range(
            1,
            0,
            500,
            filter_by_ts=list(range(10, 20)),
            filter_by_min_value=1,
            filter_by_max_value=2,
        )
    )
    res = r.ts().range(1, 0, 10, aggregation_type="count", bucket_size_msec=10)
    assert res == resp_conversion(r, [[0, 10.0], [10, 1.0]], [(0, 10.0), (10, 1.0)])

    res = r.ts().range(1, 0, 10, aggregation_type="twa", bucket_size_msec=10)
    assert res == resp_conversion(
        r, [[0, pytest.approx(2.55, 0.1)], [10, 3.0]], [(0, pytest.approx(2.55, 0.1)), (10, 3.0)]
    )


def test_range_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2")
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)
    assert timeseries.range("t1", 0, 20) == resp_conversion(
        r, [[1, 1.0], [2, 3.0], [11, 7.0], [13, 1.0]], [(1, 1.0), (2, 3.0), (11, 7.0), (13, 1.0)]
    )
    assert timeseries.range("t2", 0, 10) == resp_conversion(r, [[0, 4.0]], [(0, 4.0)])

    assert timeseries.range("t2", 0, 10, latest=True) == resp_conversion(r, [[0, 4.0]], [(0, 4.0)])
    assert timeseries.range("t2", 0, 9) == resp_conversion(r, [[0, 4.0]], [(0, 4.0)])


def test_range_bucket_timestamp(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.add("t1", 15, 1)
    timeseries.add("t1", 17, 4)
    timeseries.add("t1", 51, 3)
    timeseries.add("t1", 73, 5)
    timeseries.add("t1", 75, 3)
    assert timeseries.range(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10
    ) == resp_conversion(r, [[10, 4.0], [50, 3.0], [70, 5.0]], [(10, 4.0), (50, 3.0), (70, 5.0)])
    assert timeseries.range(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10, bucket_timestamp="+"
    ) == resp_conversion(r, [[20, 4.0], [60, 3.0], [80, 5.0]], [(20, 4.0), (60, 3.0), (80, 5.0)])


def test_range_empty(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.add("t1", 15, 1)
    timeseries.add("t1", 17, 4)
    timeseries.add("t1", 51, 3)
    timeseries.add("t1", 73, 5)
    timeseries.add("t1", 75, 3)
    assert timeseries.range(
        "t1", 0, 100, aggregation_type="max", bucket_size_msec=10
    ) == resp_conversion(r, [[10, 4.0], [50, 3.0], [70, 5.0]], [(10, 4.0), (50, 3.0), (70, 5.0)])

    res = timeseries.range("t1", 0, 100, aggregation_type="max", bucket_size_msec=10, empty=True)
    for i in range(len(res)):
        if math.isnan(res[i][1]):
            res[i] = (res[i][0], None)
    assert res == resp_conversion(
        r,
        [[10, 4.0], (20, None), (30, None), (40, None), [50, 3.0], (60, None), [70, 5.0]],
        [(10, 4.0), (20, None), (30, None), (40, None), (50, 3.0), (60, None), (70, 5.0)],
    )


def test_rev_range(r: ClientType):
    for i in range(100):
        r.ts().add(1, i, i % 7)
    assert 100 == len(r.ts().range(1, 0, 200))
    for i in range(100):
        r.ts().add(1, i + 200, i % 7)
    assert 200 == len(r.ts().range(1, 0, 500))
    assert 20 == len(r.ts().revrange(1, 0, 500, aggregation_type="avg", bucket_size_msec=10))
    assert 10 == len(r.ts().revrange(1, 0, 500, count=10))
    assert 2 == len(
        r.ts().revrange(
            1,
            0,
            500,
            filter_by_ts=list(range(10, 20)),
            filter_by_min_value=1,
            filter_by_max_value=2,
        )
    )
    assert r.ts().revrange(
        1, 0, 10, aggregation_type="count", bucket_size_msec=10
    ) == resp_conversion(r, [[10, 1.0], [0, 10.0]], [(10, 1.0), (0, 10.0)])

    assert r.ts().revrange(
        1, 0, 10, aggregation_type="twa", bucket_size_msec=10
    ) == resp_conversion(
        r,
        [[10, pytest.approx(3.0, 0.1)], [0, pytest.approx(2.55, 0.1)]],
        [(10, pytest.approx(3.0, 0.1)), (0, pytest.approx(2.55, 0.1))],
    )


def test_revrange_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2")
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)

    assert timeseries.revrange("t2", 0, 10) == resp_conversion(r, [[0, 4.0]], [(0, 4.0)])
    assert timeseries.revrange("t2", 0, 10, latest=True) == resp_conversion(
        r, [[0, 4.0]], [(0, 4.0)]
    )
    assert timeseries.revrange("t2", 0, 9, latest=True) == resp_conversion(
        r, [[0, 4.0]], [(0, 4.0)]
    )


def test_revrange_bucket_timestamp(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.add("t1", 15, 1)
    timeseries.add("t1", 17, 4)
    timeseries.add("t1", 51, 3)
    timeseries.add("t1", 73, 5)
    timeseries.add("t1", 75, 3)
    assert timeseries.revrange(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10
    ) == resp_conversion(r, [[70, 5.0], [50, 3.0], [10, 4.0]], [(70, 5.0), (50, 3.0), (10, 4.0)])
    assert timeseries.range(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10, bucket_timestamp="+"
    ) == resp_conversion(r, [[20, 4.0], [60, 3.0], [80, 5.0]], [(20, 4.0), (60, 3.0), (80, 5.0)])


def test_revrange_empty(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.add("t1", 15, 1)
    timeseries.add("t1", 17, 4)
    timeseries.add("t1", 51, 3)
    timeseries.add("t1", 73, 5)
    timeseries.add("t1", 75, 3)
    assert timeseries.revrange(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10
    ) == resp_conversion(r, [[70, 5.0], [50, 3.0], [10, 4.0]], [(70, 5.0), (50, 3.0), (10, 4.0)])
    res = timeseries.revrange(
        "t1", 0, 100, align=0, aggregation_type="max", bucket_size_msec=10, empty=True
    )
    for i in range(len(res)):
        if math.isnan(res[i][1]):
            res[i] = (res[i][0], None)
    assert res == resp_conversion(
        r,
        [[70, 5.0], (60, None), [50, 3.0], (40, None), (30, None), (20, None), [10, 4.0]],
        [(70, 5.0), (60, None), (50, 3.0), (40, None), (30, None), (20, None), (10, 4.0)],
    )


def test_mrange(r: ClientType):
    r.ts().create(1, labels={"Test": "This", "team": "ny"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That", "team": "sf"})
    for i in range(100):
        r.ts().add(1, i, i % 7)
        r.ts().add(2, i, i % 11)

    tmp_res = r.ts().mrange(0, 200, filters=["Test=This"])
    assert 2 == len(tmp_res)
    res = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    assert 100 == len(res)

    tmp_res = r.ts().mrange(0, 200, filters=["Test=This"], count=10)
    res = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    assert 10 == len(res)

    for i in range(100):
        r.ts().add(1, i + 200, i % 7)
    tmp_res = r.ts().mrange(
        0, 500, filters=["Test=This"], aggregation_type="avg", bucket_size_msec=10
    )
    assert 2 == len(tmp_res)
    res = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    assert 20 == len(res)

    # test withlabels
    if get_protocol_version(r) == 2:
        assert {} == tmp_res[0]["1"][0]
    else:
        assert {} == tmp_res[b"1"][0]
    tmp_res = r.ts().mrange(0, 200, filters=["Test=This"], with_labels=True)
    res = (
        tmp_res[0]["1"][0]
        if get_protocol_version(r) == 2
        else {k.decode(): v.decode() for k, v in tmp_res[b"1"][0].items()}
    )
    assert {"Test": "This", "team": "ny"} == res


def test_multi_range_advanced(r: ClientType):
    r.ts().create(1, labels={"Test": "This", "team": "ny"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That", "team": "sf"})
    for i in range(100):
        r.ts().add(1, i, i % 7)
        r.ts().add(2, i, i % 11)

    # test with selected labels
    res = r.ts().mrange(0, 200, filters=["Test=This"], select_labels=["team"])
    if get_protocol_version(r) == 2:
        assert {"team": "ny"} == res[0]["1"][0]
        assert {"team": "sf"} == res[1]["2"][0]
    else:
        assert {"team": "ny"} == {k.decode(): v.decode() for k, v in res[b"1"][0].items()}
        assert {"team": "sf"} == {k.decode(): v.decode() for k, v in res[b"2"][0].items()}
    # test with filterby
    res = r.ts().mrange(
        0,
        200,
        filters=["Test=This"],
        filter_by_ts=list(range(10, 20)),
        filter_by_min_value=1,
        filter_by_max_value=2,
    )
    if get_protocol_version(r) == 2:
        assert [(15, 1.0), (16, 2.0)] == res[0]["1"][1]
    else:
        assert [[15, 1.0], [16, 2.0]] == res[b"1"][2]

    # test groupby
    res = r.ts().mrange(0, 3, filters=["Test=This"], groupby="Test", reduce="sum")
    if get_protocol_version(r) == 2:
        assert [(0, 0.0), (1, 2.0), (2, 4.0), (3, 6.0)] == res[0]["Test=This"][1]
    else:
        assert [[0, 0.0], [1, 2.0], [2, 4.0], [3, 6.0]] == res[b"Test=This"][3]
    res = r.ts().mrange(0, 3, filters=["Test=This"], groupby="Test", reduce="max")
    if get_protocol_version(r) == 2:
        assert [(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)] == res[0]["Test=This"][1]
    else:
        assert [[0, 0.0], [1, 1.0], [2, 2.0], [3, 3.0]] == res[b"Test=This"][3]
    res = r.ts().mrange(0, 3, filters=["Test=This"], groupby="team", reduce="min")
    assert 2 == len(res)
    if get_protocol_version(r) == 2:
        assert [(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)] == res[0]["team=ny"][1]
        assert [(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)] == res[1]["team=sf"][1]
    else:
        assert [[0, 0.0], [1, 1.0], [2, 2.0], [3, 3.0]] == res[b"team=ny"][3]
        assert [[0, 0.0], [1, 1.0], [2, 2.0], [3, 3.0]] == res[b"team=sf"][3]
    # test align
    res = r.ts().mrange(
        0,
        10,
        filters=["team=ny"],
        aggregation_type="count",
        bucket_size_msec=10,
        align="-",
    )
    if get_protocol_version(r) == 2:
        assert [(0, 10.0), (10, 1.0)] == res[0]["1"][1]
    else:
        assert [[0, 10.0], [10, 1.0]] == res[b"1"][2]
    # res = r.ts().mrange(
    #     0,
    #     10,
    #     filters=["team=ny"],
    #     aggregation_type="count",
    #     bucket_size_msec=10,
    #     align=5,
    # )
    # assert [(0, 5.0), (5, 6.0)] == res[0]["1"][1]


def test_mrange_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2", labels={"is_compaction": "true"})
    timeseries.create("t3")
    timeseries.create("t4", labels={"is_compaction": "true"})
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.createrule("t3", "t4", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)
    timeseries.add("t3", 1, 1)
    timeseries.add("t3", 2, 3)
    timeseries.add("t3", 11, 7)
    timeseries.add("t3", 13, 1)

    assert r.ts().mrange(0, 10, filters=["is_compaction=true"], latest=True) == resp_conversion(
        r,
        {
            b"t2": [{}, {b"aggregators": []}, [[0, 4.0]]],
            b"t4": [{}, {b"aggregators": []}, [[0, 4.0]]],
        },
        [{"t2": [{}, [(0, 4.0)]]}, {"t4": [{}, [(0, 4.0)]]}],
    )


def test_multi_reverse_range(r: ClientType):
    r.ts().create(1, labels={"Test": "This", "team": "ny"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That", "team": "sf"})
    for i in range(100):
        r.ts().add(1, i, i % 7)
        r.ts().add(2, i, i % 11)

    tmp_res = r.ts().mrange(0, 200, filters=["Test=This"])
    assert 2 == len(tmp_res)
    res = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    assert 100 == len(res)

    tmp_res = r.ts().mrange(0, 200, filters=["Test=This"], count=10)
    res = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    assert 10 == len(res)

    for i in range(100):
        r.ts().add(1, i + 200, i % 7)

    tmp_res = r.ts().mrevrange(
        0, 500, filters=["Test=This"], aggregation_type="avg", bucket_size_msec=10
    )
    assert 2 == len(tmp_res)
    measurements = tmp_res[0]["1"][1] if get_protocol_version(r) == 2 else tmp_res[b"1"][2]
    labels = tmp_res[0]["1"][0] if get_protocol_version(r) == 2 else tmp_res[b"1"][0]
    assert 20 == len(measurements)
    assert {} == labels

    # test withlabels
    tmp_res = r.ts().mrevrange(0, 200, filters=["Test=This"], with_labels=True)
    res = (
        tmp_res[0]["1"][0]
        if get_protocol_version(r) == 2
        else {k.decode(): v.decode() for k, v in tmp_res[b"1"][0].items()}
    )
    assert {"Test": "This", "team": "ny"} == res

    # test with selected labels
    res = r.ts().mrevrange(0, 200, filters=["Test=This"], select_labels=["team"])
    if get_protocol_version(r) == 2:
        assert {"team": "ny"} == res[0]["1"][0]
        assert {"team": "sf"} == res[1]["2"][0]
    else:
        assert {b"team": b"ny"} == res[b"1"][0]
        assert {b"team": b"sf"} == res[b"2"][0]

    # test filterby
    tmp_res = r.ts().mrevrange(
        0,
        200,
        filters=["Test=This"],
        filter_by_ts=list(range(10, 20)),
        filter_by_min_value=1,
        filter_by_max_value=2,
    )
    if get_protocol_version(r) == 2:
        assert [(16, 2.0), (15, 1.0)] == tmp_res[0]["1"][1]
    else:
        assert [[16, 2.0], [15, 1.0]] == tmp_res[b"1"][2]

    # test groupby
    tmp_res = r.ts().mrevrange(0, 3, filters=["Test=This"], groupby="Test", reduce="sum")
    if get_protocol_version(r) == 2:
        res = tmp_res[0]["Test=This"][1]
    else:
        res = tmp_res[b"Test=This"][3]
    assert res == resp_conversion_from_resp2(r, [(3, 6.0), (2, 4.0), (1, 2.0), (0, 0.0)])
    tmp_res = r.ts().mrevrange(0, 3, filters=["Test=This"], groupby="Test", reduce="max")
    if get_protocol_version(r) == 2:
        res = tmp_res[0]["Test=This"][1]
    else:
        res = tmp_res[b"Test=This"][3]
    assert res == resp_conversion_from_resp2(r, [(3, 3.0), (2, 2.0), (1, 1.0), (0, 0.0)])
    res = r.ts().mrevrange(0, 3, filters=["Test=This"], groupby="team", reduce="min")
    assert 2 == len(res)
    if get_protocol_version(r) == 2:
        assert [(3, 3.0), (2, 2.0), (1, 1.0), (0, 0.0)] == res[0]["team=ny"][1]
        assert [(3, 3.0), (2, 2.0), (1, 1.0), (0, 0.0)] == res[1]["team=sf"][1]
    else:
        assert [[3, 3.0], [2, 2.0], [1, 1.0], [0, 0.0]] == res[b"team=ny"][3]
        assert [[3, 3.0], [2, 2.0], [1, 1.0], [0, 0.0]] == res[b"team=sf"][3]

    # test align
    res = r.ts().mrevrange(
        0,
        10,
        filters=["team=ny"],
        aggregation_type="count",
        bucket_size_msec=10,
        align="-",
    )
    if get_protocol_version(r) == 2:
        assert [(10, 1.0), (0, 10.0)] == res[0]["1"][1]
    else:
        assert [[10, 1.0], [0, 10.0]] == res[b"1"][2]


def test_mrevrange_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2", labels={"is_compaction": "true"})
    timeseries.create("t3")
    timeseries.create("t4", labels={"is_compaction": "true"})
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.createrule("t3", "t4", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)
    timeseries.add("t3", 1, 1)
    timeseries.add("t3", 2, 3)
    timeseries.add("t3", 11, 7)
    timeseries.add("t3", 13, 1)

    assert r.ts().mrevrange(0, 10, filters=["is_compaction=true"], latest=True) == resp_conversion(
        r,
        {
            b"t2": [{}, {b"aggregators": []}, [[0, 4.0]]],
            b"t4": [{}, {b"aggregators": []}, [[0, 4.0]]],
        },
        [{"t2": [{}, [(0, 4.0)]]}, {"t4": [{}, [(0, 4.0)]]}],
    )


def test_get(r: ClientType):
    name = "test"
    r.ts().create(name)
    assert r.ts().get(name) == resp_conversion(r, [], None)
    r.ts().add(name, 2, 3)
    assert 2 == r.ts().get(name)[0]
    r.ts().add(name, 3, 4)
    assert 4 == r.ts().get(name)[1]


def test_get_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2")
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)
    assert timeseries.get("t2") == resp_conversion(r, [0, 4.0], (0, 4.0))
    assert timeseries.get("t2", latest=True) == resp_conversion(r, [0, 4.0], (0, 4.0))


def test_mget_errors(r: ClientType):
    r.ts().create(1, labels={"Test": "This"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That"})
    with pytest.raises(Exception) as e:
        r.ts().mget([])
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value).lower() == "wrong number of arguments for 'ts.mget' command"

    with pytest.raises(Exception) as e:
        r.ts().mget(["Test=(Th=is"], with_labels="true")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == "TSDB: failed parsing labels"


def test_mget(r: ClientType):
    r.ts().create(1, labels={"Test": "This"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That"})
    act_res = r.ts().mget(["Test=This"])

    assert act_res == resp_conversion(
        r, {b"1": [{}, []], b"2": [{}, []]}, [{"1": [{}, None, None]}, {"2": [{}, None, None]}]
    )

    r.ts().add(1, "*", 15)
    r.ts().add(2, "*", 25)
    res = r.ts().mget(["Test=This"])
    if get_protocol_version(r) == 2:
        assert 15 == res[0]["1"][2]
        assert 25 == res[1]["2"][2]
    else:
        assert 15 == res[b"1"][1][1]
        assert 25 == res[b"2"][1][1]
    res = r.ts().mget(["Taste=That"])
    if get_protocol_version(r) == 2:
        assert 25 == res[0]["2"][2]
    else:
        assert 25 == res[b"2"][1][1]

    # test with_labels
    if get_protocol_version(r) == 2:
        assert {} == res[0]["2"][0]
    else:
        assert {} == res[b"2"][0]
    res = r.ts().mget(["Taste=That"], with_labels=True)
    if get_protocol_version(r) == 2:
        assert {"Taste": "That", "Test": "This"} == res[0]["2"][0]
    else:
        assert {"Taste": "That", "Test": "This"} == {
            k.decode(): v.decode() for k, v in res[b"2"][0].items()
        }


def test_mget_latest(r: ClientType):
    timeseries = r.ts()
    timeseries.create("t1")
    timeseries.create("t2", labels={"is_compaction": "true"})
    timeseries.createrule("t1", "t2", aggregation_type="sum", bucket_size_msec=10)
    timeseries.add("t1", 1, 1)
    timeseries.add("t1", 2, 3)
    timeseries.add("t1", 11, 7)
    timeseries.add("t1", 13, 1)
    res = timeseries.mget(filters=["is_compaction=true"])
    assert res == resp_conversion(r, {b"t2": [{}, [0, 4.0]]}, [{"t2": [{}, 0, 4.0]}])
    res = timeseries.mget(filters=["is_compaction=true"], latest=True)
    assert res == resp_conversion(r, {b"t2": [{}, [0, 4.0]]}, [{"t2": [{}, 0, 4.0]}])


def test_info(r: ClientType):
    r.ts().create(1, retention_msecs=5, labels={"currentLabel": "currentData"})
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert 5 == info["retention_msecs"]
    assert info["labels"]["currentLabel"] == "currentData"


@pytest.mark.supported_server_versions(min_redis_ver="7", max_redis_ver="7.5")
def testInfoDuplicatePolicy(r: ClientType):
    r.ts().create(1, retention_msecs=5, labels={"currentLabel": "currentData"})
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert info["duplicate_policy"] is None

    r.ts().create("time-serie-2", duplicate_policy="min")
    info = r.ts().info("time-serie-2")
    info = InfoClass(r, info)
    assert info["duplicate_policy"] == "min"


@pytest.mark.supported_server_versions(min_redis_ver="7.5")
def testInfoDuplicatePolicy_redis8(r: ClientType):
    r.ts().create(1, retention_msecs=5, labels={"currentLabel": "currentData"})
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert info["duplicate_policy"] == "block"

    r.ts().create("time-serie-2", duplicate_policy="min")
    info = r.ts().info("time-serie-2")
    info = InfoClass(r, info)
    assert info["duplicate_policy"] == "min"


@pytest.mark.supported_server_versions(min_redis_ver="7.5")
def test_alter_diplicate_policy_redis8(r: ClientType):
    assert r.ts().create(1)
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert info["duplicate_policy"] == "block"

    assert r.ts().alter(1, duplicate_policy="min")
    info = r.ts().info(1)
    info = InfoClass(r, info)
    assert "min" == info["duplicate_policy"]


def test_query_index(r: ClientType):
    r.ts().create(1, labels={"Test": "This"})
    r.ts().create(2, labels={"Test": "This", "Taste": "That"})
    assert 2 == len(r.ts().queryindex(["Test=This"]))
    assert 1 == len(r.ts().queryindex(["Taste=That"]))
    assert r.ts().queryindex(["Taste=That"]) == resp_conversion(r, [b"2"], [2])


def test_pipeline(r: ClientType):
    pipeline = r.ts().pipeline()
    pipeline.create("with_pipeline")
    for i in range(100):
        pipeline.add("with_pipeline", i, 1.1 * i)
    pipeline.execute()

    info = r.ts().info("with_pipeline")
    info = InfoClass(r, info)
    assert 99 == info["last_timestamp"]
    assert 100 == info["total_samples"]

    assert r.ts().get("with_pipeline")[1] == 99 * 1.1


def test_uncompressed(r: ClientType):
    r.ts().create("compressed")
    r.ts().create("uncompressed", uncompressed=True)
    compressed_info = r.ts().info("compressed")
    compressed_info = InfoClass(r, compressed_info)
    uncompressed_info = r.ts().info("uncompressed")
    uncompressed_info = InfoClass(r, uncompressed_info)
    assert compressed_info["memory_usage"] != uncompressed_info["memory_usage"]


def test_create_rule_green(r: ClientType):
    r.ts().create(1)
    r.ts().create(2)
    r.ts().createrule(1, 2, "avg", 100)
    for i in range(50):
        r.ts().add(1, 100 + i * 2, 1)
        r.ts().add(1, 100 + i * 2 + 1, 2)
    r.ts().add(1, 200, 1.5)
    last_sample = r.ts().get(2)
    assert last_sample[0] == 100
    assert round(last_sample[1], 5) == pytest.approx(1.5, 0.1)
    info = r.ts().info(2)
    info = InfoClass(r, info)
    assert info["source_key"] == b"1"


def test_create_rule_bad_aggregator(r: ClientType):
    r.ts().create(1)
    r.ts().create(2)
    with pytest.raises(Exception) as e:
        r.ts().createrule(1, 2, "bad", 100, align_timestamp=50)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_BAD_AGGREGATION_TYPE


def test_create_rule_key_not_exist(r: ClientType):
    with pytest.raises(Exception) as e:
        r.ts().createrule(1, 2, "avg", 100)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_KEY_DOES_NOT_EXIST


def test_create_rule_with_rule_to_dest_key_exists(r: ClientType):
    r.ts().create(1)
    r.ts().create(2)
    r.ts().createrule(1, 2, "avg", 100)
    with pytest.raises(Exception) as e:
        r.ts().createrule(1, 2, "avg", 100)
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == msgs.TIMESERIES_RULE_EXISTS


def test_mrange_with_in_condition(r: ClientType):
    r.ts().create("ts:1", labels={"sensor": "A"})
    r.ts().create("ts:2", labels={"sensor": "B"})
    r.ts().create("ts:3", labels={"sensor": "C"})

    t = 1_700_000_000_000
    r.ts().add("ts:1", t, 1.0)
    r.ts().add("ts:2", t, 2.0)
    r.ts().add("ts:3", t, 3.0)

    # Works
    info = InfoClass(r, r.ts().info("ts:1"))
    assert info["labels"]["sensor"] == "A"
    sensor_a = r.ts().mrange("-", "+", filters=["sensor=A"])
    assert len(sensor_a) == 1
    assert sensor_a == resp_conversion(
        r, {b"ts:1": [{}, {b"aggregators": []}, [[t, 1.0]]]}, [{"ts:1": [{}, [(t, 1.0)]]}]
    )
    sensor_c = r.ts().mrange("-", "+", filters=["sensor=C"])
    assert len(sensor_c) == 1
    assert sensor_c == resp_conversion(
        r, {b"ts:3": [{}, {b"aggregators": []}, [[t, 3.0]]]}, [{"ts:3": [{}, [(t, 3.0)]]}]
    )

    res = r.ts().mrange("-", "+", filters=["sensor=(A,C)"])
    assert len(res) == 2


def test_ts_create_bad_encoding(r: ClientType):
    """TS.CREATE with an invalid ENCODING raises an error."""
    with pytest.raises(Exception) as ctx:
        r.execute_command("TS.CREATE", "ts", "ENCODING", "INVALID")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_create_bad_chunk_size(r: ClientType):
    """TS.CREATE with a chunk_size not divisible by 8 raises an error."""
    with pytest.raises(Exception) as ctx:
        r.execute_command("TS.CREATE", "ts", "CHUNK_SIZE", "7")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_info_nonexistent_key(r: ClientType):
    """TS.INFO raises an error for a non-existent key."""
    with pytest.raises(Exception, match=msgs.TIMESERIES_KEY_DOES_NOT_EXIST) as ctx:
        r.ts().info("nokey")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_range_nonexistent_key(r: ClientType):
    """TS.RANGE and TS.REVRANGE raise errors for non-existent keys."""
    with pytest.raises(Exception, match=msgs.TIMESERIES_KEY_DOES_NOT_EXIST) as ctx:
        r.ts().range("nokey", "-", "+")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception, match=msgs.TIMESERIES_KEY_DOES_NOT_EXIST) as ctx:
        r.ts().revrange("nokey", "-", "+")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_alter_nonexistent_key(r: ClientType):
    """TS.ALTER raises an error for a non-existent key."""
    with pytest.raises(Exception, match=msgs.TIMESERIES_KEY_DOES_NOT_EXIST) as ctx:
        r.ts().alter("nokey", retention_msecs=1000)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_alter_bad_chunk_size(r: ClientType):
    """TS.ALTER with a chunk_size not divisible by 8 raises an error."""
    r.ts().create("ts")
    with pytest.raises(Exception) as ctx:
        r.execute_command("TS.ALTER", "ts", "CHUNK_SIZE", "9")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_add_invalid_duplicate_policy(r: ClientType):
    """TS.ADD with an invalid ON_DUPLICATE policy raises an error."""
    r.ts().create("ts")
    with pytest.raises(Exception) as ctx:
        r.execute_command("TS.ADD", "ts", "1000", "1.0", "ON_DUPLICATE", "INVALID")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_filter_no_equals_operator(r: ClientType):
    """A filter expression without = or != raises an error."""
    r.ts().create("ts", labels={"x": "1"})
    r.ts().add("ts", 1000, 1.0)
    with pytest.raises(Exception) as ctx:
        r.ts().mrange("-", "+", filters=["invalidfilter"])

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_incrby_timestamp_lower_than_max(r: ClientType):
    """TS.INCRBY raises an error when the timestamp is lower than the latest."""
    r.ts().create("ts")
    r.ts().incrby("ts", 1.0, timestamp=2000)
    with pytest.raises(Exception) as ctx:
        r.ts().incrby("ts", 1.0, timestamp=1000)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_range_bad_aggregation_type(r: ClientType):
    """TS.RANGE with an invalid aggregation type raises an error."""
    r.ts().create("ts")
    r.ts().add("ts", 1000, 1.0)
    with pytest.raises(Exception) as ctx:
        r.execute_command("TS.RANGE", "ts", "-", "+", "AGGREGATION", "BADTYPE", "100")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_ts_range_filter_by_ts(r: ClientType):
    """TS.RANGE with FILTER_BY_TS returns only matching timestamps."""
    r.ts().create("ts")
    for t in [1000, 2000, 3000, 4000]:
        r.ts().add("ts", t, float(t))
    res = r.ts().range("ts", "-", "+", filter_by_ts=[1000, 3000])
    assert len(res) == 2
    assert res[0][0] == 1000
    assert res[1][0] == 3000


def test_ts_range_align_to_range_boundary(r: ClientType):
    """TS.RANGE with ALIGN + (range end) executes without error."""
    r.ts().create("ts")
    for t in [1000, 2000, 3000]:
        r.ts().add("ts", t, float(t))
    res = r.execute_command(
        "TS.RANGE", "ts", "1000", "3000", "ALIGN", "+", "AGGREGATION", "sum", "1000"
    )
    assert len(res) > 0


def test_ts_madd_nonexistent_key(r: ClientType):
    """TS.MADD returns partial results when any key does not exist."""
    r.ts().create("ts1")
    result = r.ts().madd([("ts1", 1000, 1.0), ("nokey", 2000, 2.0)])
    assert result[0] == 1000
    assert isinstance(result[1], redis.ResponseError)


def _range_values(res: list[Any]) -> list:
    """Normalize [timestamp, value] rows: RESP2 sends values as bulk strings, RESP3 as doubles; NaN becomes "nan"."""
    return [[t, "nan" if math.isnan(float(v)) else float(v)] for t, v in res]


@pytest.mark.supported_server_versions(min_redis_ver="8")
def test_range_empty_bucket_values(r: ClientType):
    raw_command(r, "TS.CREATE", "t")
    raw_command(r, "TS.MADD", "t", 1000, 20, "t", 3000, 25)

    def empty_range(aggregator: str) -> list:
        return _range_values(
            raw_command(r, "TS.RANGE", "t", "-", "+", "AGGREGATION", aggregator, 1000, "EMPTY")
        )

    # An empty bucket counts and sums to 0, `last` carries the previous sample forward, the rest report NaN.
    assert empty_range("sum") == [[1000, 20.0], [2000, 0.0], [3000, 25.0]]
    assert empty_range("count") == [[1000, 1.0], [2000, 0.0], [3000, 1.0]]
    assert empty_range("last") == [[1000, 20.0], [2000, 20.0], [3000, 25.0]]
    assert empty_range("avg") == [[1000, 20.0], [2000, "nan"], [3000, 25.0]]
    assert empty_range("max") == [[1000, 20.0], [2000, "nan"], [3000, 25.0]]


@pytest.mark.supported_server_versions(min_redis_ver="8")
def test_range_align(r: ClientType):
    raw_command(r, "TS.CREATE", "t")
    raw_command(r, "TS.MADD", "t", 1000, 10, "t", 2000, 12, "t", 2500, 13)
    res = raw_command(r, "TS.RANGE", "t", "-", "+", "ALIGN", 500, "AGGREGATION", "sum", 1000)
    assert _range_values(res) == [[500, 10.0], [1500, 12.0], [2500, 13.0]]
    res = raw_command(r, "TS.RANGE", "t", 1200, "+", "ALIGN", "-", "AGGREGATION", "sum", 1000)
    assert _range_values(res) == [[1200, 12.0], [2200, 13.0]]


@pytest.mark.supported_server_versions(min_redis_ver="8")
def test_range_ignores_unknown_arguments(r: ClientType):
    raw_command(r, "TS.CREATE", "t")
    raw_command(r, "TS.MADD", "t", 1000, 10, "t", 2000, 12)
    assert _range_values(raw_command(r, "TS.RANGE", "t", "-", "+", "FOO")) == [
        [1000, 10.0],
        [2000, 12.0],
    ]
    res = raw_command(r, "TS.RANGE", "t", "-", "+", "FOO", "FILTER_BY_TS", 2000, "BAR")
    assert _range_values(res) == [[2000, 12.0]]
    with pytest.raises(
        redis.ResponseError, match="^TSDB: FILTER_BY_TS one or more arguments are missing$"
    ):
        raw_command(r, "TS.RANGE", "t", "-", "+", "FILTER_BY_TS")


@pytest.mark.supported_server_versions(min_redis_ver="8")
def test_range_count_aggregation_is_a_double(r: ClientType):
    if get_protocol_version(r) != 3:
        pytest.skip("RESP3 only")
    raw_command(r, "TS.CREATE", "t")
    raw_command(r, "TS.ADD", "t", 1000, 10)
    res = raw_command(r, "TS.RANGE", "t", "-", "+", "AGGREGATION", "count", 1000)
    assert res == [[1000, 1.0]] and isinstance(res[0][1], float)


def test_copy_does_not_share_samples(r: ClientType):
    r.ts().create("source")
    r.ts().add("source", 1, 1)
    assert r.copy("source", "copy")
    r.ts().add("source", 2, 2)
    assert r.ts().get("copy")[0] == 1
    assert r.ts().get("source")[0] == 2
