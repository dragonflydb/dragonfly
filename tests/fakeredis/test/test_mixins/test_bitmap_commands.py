import pytest
import redis
import valkey

from fakeredis._typing import ClientType
from test.testtools import raw_command

pytestmark = []
pytestmark.extend(
    [
        pytest.mark.unsupported_server_types("dragonfly"),
    ]
)


def test_getbit(r: ClientType):
    r.setbit("foo", 3, 1)
    assert r.getbit("foo", 0) == 0
    assert r.getbit("foo", 1) == 0
    assert r.getbit("foo", 2) == 0
    assert r.getbit("foo", 3) == 1
    assert r.getbit("foo", 4) == 0
    assert r.getbit("foo", 100) == 0


def test_getbit_wrong_type(r: ClientType):
    r.rpush("foo", b"x")
    with pytest.raises(Exception) as ctx:
        r.getbit("foo", 1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="7.4")
@pytest.mark.unsupported_server_types("dragonfly", "valkey")
def test_bitcount_error(r: ClientType):
    with pytest.raises(Exception) as e:
        raw_command(r, b"BITCOUNT", b"", b"", b"")
    assert isinstance(e.value, (redis.ResponseError, valkey.ResponseError))
    assert str(e.value) == "value is not an integer or out of range"


@pytest.mark.supported_server_versions(min_redis_ver="7.4")
def test_bitcount_does_not_exist(r: ClientType):
    res = raw_command(r, b"BITCOUNT", b"", 0, 0)
    assert res == 0


def test_multiple_bits_set(r: ClientType):
    r.setbit("foo", 1, 1)
    r.setbit("foo", 3, 1)
    r.setbit("foo", 5, 1)

    assert r.getbit("foo", 0) == 0
    assert r.getbit("foo", 1) == 1
    assert r.getbit("foo", 2) == 0
    assert r.getbit("foo", 3) == 1
    assert r.getbit("foo", 4) == 0
    assert r.getbit("foo", 5) == 1
    assert r.getbit("foo", 6) == 0


def test_unset_bits(r: ClientType):
    r.setbit("foo", 1, 1)
    r.setbit("foo", 2, 0)
    r.setbit("foo", 3, 1)
    assert r.getbit("foo", 1) == 1
    r.setbit("foo", 1, 0)
    assert r.getbit("foo", 1) == 0
    r.setbit("foo", 3, 0)
    assert r.getbit("foo", 3) == 0


def test_get_set_bits(r: ClientType):
    # set bit 5
    assert not r.setbit("a", 5, True)
    assert r.getbit("a", 5)
    # unset bit 4
    assert not r.setbit("a", 4, False)
    assert not r.getbit("a", 4)
    # set bit 4
    assert not r.setbit("a", 4, True)
    assert r.getbit("a", 4)
    # set bit 5 again
    assert r.setbit("a", 5, True)
    assert r.getbit("a", 5)


def test_setbits_and_getkeys(r: ClientType):
    # The bit operations and the get commands should play nicely with each other.
    r.setbit("foo", 1, 1)
    assert r.get("foo") == b"@"
    r.setbit("foo", 2, 1)
    assert r.get("foo") == b"`"
    r.setbit("foo", 3, 1)
    assert r.get("foo") == b"p"
    r.setbit("foo", 9, 1)
    assert r.get("foo") == b"p@"
    r.setbit("foo", 54, 1)
    assert r.get("foo") == b"p@\x00\x00\x00\x00\x02"


def test_setbit_wrong_type(r: ClientType):
    r.rpush("foo", b"x")
    with pytest.raises(Exception) as ctx:
        r.setbit("foo", 0, 1)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_setbit_expiry(r: ClientType):
    r.set("foo", b"0x00", ex=10)
    r.setbit("foo", 1, 1)
    assert r.ttl("foo") > 0


def test_bitcount(r: ClientType):
    r.delete("foo")
    assert r.bitcount("foo") == 0
    r.setbit("foo", 1, 1)
    assert r.bitcount("foo") == 1
    r.setbit("foo", 8, 1)
    assert r.bitcount("foo") == 2
    assert r.bitcount("foo", 1, 1) == 1
    r.setbit("foo", 57, 1)
    assert r.bitcount("foo") == 3
    r.set("foo", " ")
    assert r.bitcount("foo") == 1
    r.set("key", "foobar")
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitcount", "key", "1", "2", "dsd")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.bitcount("key") == 26
    assert r.bitcount("key", start=0, end=0) == 4
    assert r.bitcount("key", start=1, end=1) == 6


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_bitcount_mode_redis7(r: ClientType):
    r.set("key", "foobar")
    assert r.bitcount("key", start=1, end=1, mode="byte") == 6
    assert r.bitcount("key", start=5, end=30, mode="bit") == 17
    with pytest.raises(Exception) as ctx:
        r.bitcount("key", start=5, end=30, mode="dscd")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitcount", "key", "1", "2", "dsd", "cd")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitcount_wrong_type(r: ClientType):
    r.rpush("foo", b"x")
    with pytest.raises(Exception) as ctx:
        r.bitcount("foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitop(r: ClientType):
    r.set("key1", "foobar")
    r.set("key2", "abcdef")

    assert r.bitop("and", "dest", "key1", "key2") == 6
    assert r.get("dest") == b"`bc`ab"

    assert r.bitop("not", "dest1", "key1") == 6
    assert r.get("dest1") == b"\x99\x90\x90\x9d\x9e\x8d"

    assert r.bitop("or", "dest-or", "key1", "key2") == 6
    assert r.get("dest-or") == b"goofev"

    assert r.bitop("xor", "dest-xor", "key1", "key2") == 6
    assert r.get("dest-xor") == b"\x07\r\x0c\x06\x04\x14"


def test_bitop_different_lengths_and_missing_keys(r: ClientType):
    r.set("key1", "hello")
    r.set("key2", "10")

    # the shorter string is padded with zero bytes up to the longest one
    assert r.bitop("or", "dest", "key1", "key2") == 5
    assert r.get("dest") == b"yullo"
    assert r.bitop("xor", "dest", "key2", "key1") == 5
    assert r.get("dest") == b"YUllo"

    # a missing key counts as an empty string, wherever it appears
    assert r.bitop("and", "dest", "key1", "missing") == 5
    assert r.get("dest") == b"\x00" * 5
    assert r.bitop("or", "dest", "missing", "key1") == 5
    assert r.get("dest") == b"hello"

    # an empty result deletes the destination
    assert r.bitop("and", "dest", "missing", "missing2") == 0
    assert r.exists("dest") == 0
    r.set("dest", "x")
    assert r.bitop("not", "dest", "missing") == 0
    assert r.exists("dest") == 0


def test_bitop_errors(r: ClientType):
    r.set("key1", "foobar")
    r.set("key2", "abcdef")
    r.sadd("key-set", "member1")
    with pytest.raises(Exception) as ctx:
        r.bitop("not", "dest", "key1", "key2")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        r.bitop("badop", "dest", "key1", "key2")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        r.bitop("and", "dest", "key1", "key-set")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        r.bitop("and", "dest")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitpos(r: ClientType):
    key = "key:bitpos"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitpos(key, 0) == 12
    assert r.bitpos(key, 0, 2, -1) == 16
    assert r.bitpos(key, 0, -2, -1) == 12
    r.set(key, b"\x00\xff\xf0")
    assert r.bitpos(key, 1, 0) == 8
    assert r.bitpos(key, 1, 1) == 8
    r.set(key, b"\x00\x00\x00")
    assert r.bitpos(key, 1) == -1
    r.set(key, b"\xff\xff\xff")
    assert r.bitpos(key, 1) == 0
    assert r.bitpos(key, 1, 1) == 8
    assert r.bitpos(key, 1, 3) == -1
    assert r.bitpos(key, 0) == 24
    assert r.bitpos(key, 0, 1) == 24
    assert r.bitpos(key, 0, 3) == -1
    assert r.bitpos(key, 0, 0, -1) == -1
    r.set(key, b"\xff\xf0\x00")
    assert r.bitpos("nokey:bitpos", 0) == 0
    assert r.bitpos("nokey:bitpos", 1) == -1
    assert r.bitpos("nokey:bitpos", 0, 1) == 0
    assert r.bitpos("nokey:bitpos", 1, 1) == -1


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_bitops_mode_redis7(r: ClientType):
    key = "key:bitpos"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitpos(key, 0, 8, -1, "bit") == 12
    assert r.bitpos(key, 1, 8, -1, "bit") == 8
    with pytest.raises(Exception) as ctx:
        assert r.bitpos(key, 0, 8, -1, "bad_mode") == 12

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitpos_wrong_arguments(r: ClientType):
    key = "key:bitpos:wrong:args"
    r.set(key, b"\xff\xf0\x00")
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitpos", key, "7")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitpos", key, 1, "6", "5", "BYTE", "6")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitpos", key)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitfield_empty(r: ClientType):
    key = "key:bitfield"
    assert r.bitfield(key).execute() == []
    for overflow in ("wrap", "sat", "fail"):
        assert raw_command(r, "bitfield", key, "overflow", overflow) == []


def test_bitfield_wrong_arguments(r: ClientType):
    key = "key:bitfield:wrong:args"
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "overflow")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "overflow", "foo")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitfield_get(r: ClientType):
    key = "key:bitfield_get"
    r.set(key, b"\xff\xf0\x00")
    for i in range(12):
        assert r.bitfield(key).get("u1", i).get("i1", i).execute() == [1, -1]
    for i in range(12, 25):
        for j in range(1, 63):
            assert r.bitfield(key).get(f"u{j}", i).get(f"i{j}", i).execute() == [0, 0]

    for i in range(11):
        assert r.bitfield(key).get("u2", i).get("i2", i).execute() == [3, -1]
    assert r.bitfield(key).get("u2", 11).get("i2", 11).execute() == [2, -2]
    assert r.bitfield(key).get("u8", 0).get("u8", 8).get("u8", 16).execute() == [0xFF, 0xF0, 0]
    assert r.bitfield(key).get("i8", 0).get("i8", 8).get("i8", 16).execute() == [~0, ~0x0F, 0]

    assert r.bitfield(key).get("u32", 8).get("u8", 100).execute() == [0xF000_0000, 0]

    r.set(key, b"\x01\x23\x45\x67\x89\xab\xcd\xef")
    for enc in ("i16", "u16"):
        assert r.bitfield(key).get(enc, 0).execute() == [0x0123]
        assert r.bitfield(key).get(enc, 4).execute() == [0x1234]
        assert r.bitfield(key).get(enc, 8).execute() == [0x2345]

        assert r.bitfield(key).get(enc, 1).execute() == [0x0246]
        assert r.bitfield(key).get(enc, 5).execute() == [0x2468]
        assert r.bitfield(key).get(enc, 9).execute() == [0x468A]

        assert r.bitfield(key).get(enc, 2).execute() == [0x048D]
        assert r.bitfield(key).get(enc, 6).execute() == [0x48D1]

    assert r.bitfield(key).get("u16", 10).get("i16", 10).execute() == [0x8D15, 0xD15 - 0x8000]
    assert r.bitfield(key).get("u32", 16).get("u48", 8).execute() == [0x456789AB, 0x2345_6789_ABCD]
    assert r.bitfield(key).get("i32", 16).get("i48", 8).execute() == [0x456789AB, 0x2345_6789_ABCD]
    assert r.bitfield(key).get("u63", 1).execute() == [0x123456789_ABCDEF]
    assert r.bitfield(key).get("i63", 1).execute() == [0x123456789_ABCDEF]
    assert r.bitfield(key).get("i64", 0).execute() == [0x123456789_ABCDEF]
    assert raw_command(r, "bitfield", key, "get", "i16", 0) == [0x0123]


def test_bitfield_set(r: ClientType):
    key = "key:bitfield_set"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key).set("u8", 0, 0x55).set("u8", 16, 0xAA).execute() == [0xFF, 0]
    assert r.get(key) == b"\x55\xf0\xaa"
    assert r.bitfield(key).set("u1", 0, 1).set("u1", 16, 2).execute() == [0, 1]
    assert r.get(key) == b"\xd5\xf0\x2a"
    assert r.bitfield(key).set("i1", 31, 1).set("i1", 30, 1).execute() == [0, 0]
    assert r.get(key) == b"\xd5\xf0\x2a\x03"
    assert r.bitfield(key).set("u36", 4, 0xBADC0FFE).execute() == [0x5_F02A_0300]
    assert r.get(key) == b"\xd0\xba\xdc\x0f\xfe"
    assert r.bitfield(key, "WRAP").set("u12", 8, 0xFFF).execute() == [0xBAD]
    assert r.get(key) == b"\xd0\xff\xfc\x0f\xfe"


def test_bitfield_set_sat(r: ClientType):
    key = "key:bitfield_set"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key, "SAT").set("u8", 4, 0x123).set("u8", 8, 0x55).execute() == [0xFF, 0xF0]
    assert r.get(key) == b"\xff\x55\x00"
    assert r.bitfield(key, "SAT").set("u12", 0, -1).set("u1", 1, 2).execute() == [0xFF5, 1]
    assert r.get(key) == b"\xff\xf5\x00"
    assert r.bitfield(key, "SAT").set("i4", 0, 8).set("i4", 4, 7).execute() == [-1, -1]
    assert r.get(key) == b"\x77\xf5\x00"
    assert r.bitfield(key, "SAT").set("i4", 4, -8).set("i4", 0, -9).execute() == [7, 7]
    assert r.get(key) == b"\x88\xf5\x00"
    assert r.bitfield(key, "SAT").set("i60", 0, -(1 << 62) + 1).execute() == [
        0x88F5000_00000000 - (1 << 60)
    ]
    assert r.get(key) == b"\x80" + b"\0" * 7
    assert r.bitfield(key, "SAT").set("u60", 0, -(1 << 63) + 1).execute() == [1 << 59]
    assert r.get(key) == b"\xff" * 7 + b"\xf0"


def test_bitfield_set_fail(r: ClientType):
    key = "key:bitfield_set"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key, "FAIL").set("u8", 4, 0x123).set("u8", 8, 0x55).execute() == [None, 0xF0]
    assert r.get(key) == b"\xff\x55\x00"
    assert r.bitfield(key, "FAIL").set("u12", 0, -1).set("u1", 1, 2).execute() == [None, None]
    assert r.get(key) == b"\xff\x55\x00"
    assert r.bitfield(key, "FAIL").set("i4", 0, 8).set("i4", 4, 7).execute() == [None, -1]
    assert r.get(key) == b"\xf7\x55\x00"
    assert r.bitfield(key, "FAIL").set("i4", 4, -8).set("i4", 0, -9).execute() == [7, None]
    assert r.get(key) == b"\xf8\x55\x00"


def test_bitfield_incr(r: ClientType):
    key = "key:bitfield_incr"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key).incrby("u8", 0, 0x55).incrby("u8", 16, 0xAA).execute() == [0x54, 0xAA]
    assert r.get(key) == b"\x54\xf0\xaa"
    assert r.bitfield(key).incrby("u1", 0, 1).incrby("u1", 16, 2).execute() == [1, 1]
    assert r.get(key) == b"\xd4\xf0\xaa"
    assert r.bitfield(key).incrby("i1", 31, 1).incrby("i1", 30, 1).execute() == [-1, -1]
    assert r.get(key) == b"\xd4\xf0\xaa\x03"
    assert r.bitfield(key).incrby("u36", 4, 0xBADC0FFE).execute() == [0x5_AB86_12FE]
    assert r.get(key) == b"\xd5\xab\x86\x12\xfe"
    assert r.bitfield(key, "WRAP").incrby("u12", 8, 0xFFF).execute() == [0xAB7]
    assert r.get(key) == b"\xd5\xab\x76\x12\xfe"


def test_bitfield_incr_sat(r: ClientType):
    key = "key:bitfield_incr_sat"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key, "SAT").incrby("u8", 4, 0x123).incrby("u8", 8, 0x55).execute() == [
        0xFF,
        0xFF,
    ]
    assert r.get(key) == b"\xff\xff\x00"
    assert r.bitfield(key, "SAT").incrby("u12", 0, -1).incrby("u1", 1, 2).execute() == [0xFFE, 1]
    assert r.get(key) == b"\xff\xef\x00"
    assert r.bitfield(key, "SAT").incrby("i4", 0, 8).incrby("i4", 4, 7).execute() == [7, 6]
    assert r.get(key) == b"\x76\xef\x00"
    assert r.bitfield(key, "SAT").incrby("i4", 4, -8).incrby("i4", 0, -9).execute() == [-2, -2]
    assert r.get(key) == b"\xee\xef\x00"
    assert r.bitfield(key, "SAT").incrby("i60", 0, -(1 << 62) + 1).execute() == [-(1 << 59)]
    assert r.get(key) == b"\x80" + b"\0" * 7
    assert r.bitfield(key, "SAT").set("u60", 0, -(1 << 63) + 1).execute() == [1 << 59]
    assert r.get(key) == b"\xff" * 7 + b"\xf0"


def test_bitfield_incr_fail(r: ClientType):
    key = "key:bitfield_incr_fail"
    r.set(key, b"\xff\xf0\x00")
    assert r.bitfield(key, "FAIL").incrby("u8", 4, 0x123).incrby("u8", 8, 0x55).execute() == [
        None,
        None,
    ]
    assert r.get(key) == b"\xff\xf0\x00"
    assert r.bitfield(key, "FAIL").incrby("u12", 0, -1).incrby("u1", 1, 2).execute() == [
        0xFFE,
        None,
    ]
    assert r.get(key) == b"\xff\xe0\x00"
    assert r.bitfield(key, "FAIL").incrby("i4", 0, 8).incrby("i4", 4, 7).execute() == [7, 6]
    assert r.get(key) == b"\x76\xe0\x00"
    assert r.bitfield(key, "FAIL").incrby("i4", 4, -8).incrby("i4", 0, -9).execute() == [-2, -2]
    assert r.get(key) == b"\xee\xe0\x00"


def test_bitfield_get_wrong_arguments(r: ClientType):
    key = "key:bitfield_get:wrong:args"
    r.set(key, b"\xff\xf0\x00")
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "get")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "get", "i16")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "get", "i16", -1)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    for encoding in ("I8", "i-42", "i5?", "u0", "i0", "i65", "u64", "i 60"):
        with pytest.raises(Exception) as ctx:
            raw_command(r, "bitfield", key, "get", encoding, 0)

        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitfield_set_wrong_arguments(r: ClientType):
    key = "key:bitfield_set:wrong:args"
    r.set(key, b"\xff\xf0\x00")
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "set")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "set", "i16")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "set", "i16", -1)
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        raw_command(r, "bitfield", key, "set", "i16", 0, "foo")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    for encoding in ("I8", "i-42", "i5?", "u0", "i0", "i65", "u64", "i 60"):
        with pytest.raises(Exception) as ctx:
            raw_command(r, "bitfield", key, "set", encoding, 0, 0)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitfield_hash_offset(r: ClientType):
    # A '#' prefix multiplies the offset by the type width: `#1` on a u8 is the second byte (bit offset 8), not bit 1.
    key = "key:bitfield:hash_offset"
    r.set(key, b"\x00\x22\x00\x00")
    assert raw_command(r, "bitfield", key, "get", "u8", "#1") == [0x22]
    assert raw_command(r, "bitfield", key, "get", "u8", "#0", "get", "u8", "#1") == [0, 0x22]
    assert raw_command(r, "bitfield", key, "set", "u8", "#0", 99) == [0]
    assert raw_command(r, "bitfield", key, "get", "u8", "#0") == [99]
    assert raw_command(r, "bitfield", key, "incrby", "u8", "#1", 1) == [0x23]
    # Malformed '#' offsets are rejected like any other bad offset.
    for bad in ("#", "#-1", "#abc"):
        with pytest.raises(Exception) as ctx:
            raw_command(r, "bitfield", key, "get", "u8", bad)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_bitcount_invalid_range_existing_key(r: ClientType):
    r.set("foo", "foobar")
    with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
        raw_command(r, "bitcount", "foo", "a", "b")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


# The BYTE/BIT unit only exists from 7.0; older servers reject it as a syntax error.
@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_bitcount_invalid_range_existing_key_bit_unit(r: ClientType):
    r.set("foo", "foobar")
    with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
        raw_command(r, "bitcount", "foo", "a", "b", "BIT")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="7.4")
@pytest.mark.unsupported_server_types("dragonfly", "valkey")
def test_bitcount_invalid_range_missing_key(r: ClientType):
    with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
        raw_command(r, "bitcount", "missing", "a", "b")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.supported_server_versions(min_redis_ver="7.4")
@pytest.mark.unsupported_server_types("dragonfly", "valkey")
def test_bitpos_invalid_range_missing_key(r: ClientType):
    for args in (("missing", 1, "a"), ("missing", 1, "1", "b")):
        with pytest.raises(Exception, match="value is not an integer or out of range") as ctx:
            raw_command(r, "bitpos", *args)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
