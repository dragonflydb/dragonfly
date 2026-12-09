from typing import Any

import pytest
import redis
import valkey

from fakeredis._typing import ClientType
from test import testtools
from test.conftest import ServerDetails
from test.testtools import resp_conversion


def test_geoadd_ch(r: ClientType):
    values = (2.1909389952632, 41.433791470673, "place1")
    assert r.geoadd("a", values) == 1
    values = (
        2.1909389952632,
        31.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    assert r.geoadd("a", values, ch=True) == 2
    assert r.zrange("a", 0, -1) == [b"place1", b"place2"]


def test_geoadd(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    assert r.geoadd("barcelona", values) == 2
    assert r.zcard("barcelona") == 2

    values = (2.1909389952632, 41.433791470673, "place1")
    assert r.geoadd("a", values) == 1

    with pytest.raises(Exception) as ctx:
        r.geoadd("barcelona", (1, 2))
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        r.geoadd("t", values, ch=True, nx=True, xx=True)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "geoadd", "barcelona", "1", "2")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "geoadd", "barcelona", "nx", "xx", *values)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_geoadd_xx(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    assert r.geoadd("a", values) == 2
    values = (
        2.1909389952632,
        41.433791470673,
        b"place1",
        2.1873744593677,
        41.406342043777,
        b"place2",
        2.1804738294738,
        41.405647879212,
        b"place3",
    )
    assert r.geoadd("a", values, nx=True) == 1
    assert r.zrange("a", 0, -1) == [b"place3", b"place2", b"place1"]


def test_geohash(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    r.geoadd("barcelona", values)
    assert r.geohash("barcelona", "place1", "place2", "place3") == resp_conversion(
        r, [b"sp3e9yg3kd0", b"sp3e9cbc3t0", None], ["sp3e9yg3kd0", "sp3e9cbc3t0", None]
    )


def test_geopos(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    r.geoadd("barcelona", values)
    # small errors may be introduced.
    assert r.geopos("barcelona", "place1", "place4", "place2") == [
        pytest.approx((2.1909389952632, 41.433791470673), 0.00001),
        None,
        pytest.approx((2.1873744593677, 41.406342043777), 0.00001),
    ]


def test_geodist(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    assert r.geoadd("barcelona", values) == 2
    assert r.geodist("barcelona", "place1", "place2") == pytest.approx(3067.4157, 0.0001)


def test_geodist_units(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    r.geoadd("barcelona", values)
    assert r.geodist("barcelona", "place1", "place2", "km") == pytest.approx(3.0674, 0.0001)
    assert r.geodist("barcelona", "place1", "place2", "mi") == pytest.approx(1.906, 0.0001)
    assert r.geodist("barcelona", "place1", "place2", "ft") == pytest.approx(10063.6998, 0.0001)
    with pytest.raises(Exception) as ctx:
        assert r.geodist("x", "y", "z", "inches")

    assert isinstance(ctx.value, (redis.RedisError, valkey.ValkeyError))


def test_geodist_missing_one_member(r: ClientType):
    values = (2.1909389952632, 41.433791470673, "place1")
    r.geoadd("barcelona", values)
    assert r.geodist("barcelona", "place1", "missing_member", "km") is None


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize(
    "long,lat,radius,extra,expected",
    [
        (2.191, 41.433, 1000, {}, [b"place1"]),
        (2.187, 41.406, 1000, {}, [b"place2"]),
        (1, 2, 1000, {}, []),
        (2.191, 41.433, 1, {"unit": "km"}, [b"place1"]),
        (2.191, 41.433, 3000, {"count": 1}, [b"place1"]),
    ],
)
def test_georadius(
    r: ClientType,
    long: float,
    lat: float,
    radius: float,
    extra: dict[str, Any],
    expected: list[bytes],
):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )
    r.geoadd("barcelona", values)
    assert r.georadius("barcelona", long, lat, radius, **extra) == expected


@pytest.mark.unsupported_server_types("dragonfly")
@pytest.mark.parametrize(
    "member,radius,extra,expected",
    [
        ("place1", 1000, {}, [b"place1"]),
        ("place2", 1000, {}, [b"place2"]),
        ("place1", 1, {"unit": "km"}, [b"place1"]),
        ("place1", 3000, {"count": 1}, [b"place1"]),
    ],
)
def test_georadiusbymember(
    r: ClientType, member: str, radius: float, extra: dict[str, Any], expected: list[bytes]
):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        b"place2",
    )
    r.geoadd("barcelona", values)
    assert r.georadiusbymember("barcelona", member, radius, **extra) == expected
    assert r.georadiusbymember("barcelona", member, radius, **extra, store_dist="extract") == len(
        expected
    )
    assert r.zcard("extract") == len(expected)


@pytest.mark.unsupported_server_types("dragonfly")
def test_georadius_with(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )

    r.geoadd("barcelona", values)
    # test a bunch of combinations to test the parse response function.
    res = r.georadius("barcelona", 2.191, 41.433, 1, unit="km", withdist=True, withcoord=True)
    assert len(res) == 1
    name, dist, coord = res[0]
    assert name == b"place1"
    assert dist == pytest.approx(0.0881, 0.001)
    assert coord == pytest.approx((2.1909, 41.4337), 0.0001)

    res = r.georadius("barcelona", 2.191, 41.433, 1, unit="km", withcoord=True)
    assert res == [[b"place1", pytest.approx((2.1909, 41.4337), 0.0001)]]

    # test no values.
    assert r.georadius("barcelona", 2, 1, 1, unit="km", withdist=True, withcoord=True) == []


@pytest.mark.unsupported_server_types("dragonfly")
def test_georadius_count(r: ClientType):
    values = (
        2.1909389952632,
        41.433791470673,
        "place1",
        2.1873744593677,
        41.406342043777,
        "place2",
    )

    r.geoadd("barcelona", values)

    assert r.georadius("barcelona", 2.191, 41.433, 3000, count=1, store="barcelona") == 1
    assert r.georadius("barcelona", 2.191, 41.433, 3000, store_dist="extract") == 1
    assert r.zcard("extract") == 1
    res = r.georadius("barcelona", 2.191, 41.433, 3000, count=1, any=True)
    assert (res == [b"place2"]) or res == [b"place1"]

    values = (13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania")

    r.geoadd("Sicily", values)
    assert (
        testtools.raw_command(
            r,
            "GEORADIUS",
            "Sicily",
            "15",
            "37",
            "200",
            "km",
            "STOREDIST",
            "neardist",
            "STORE",
            "near",
        )
        == 2
    )
    assert r.zcard("near") == 2
    assert r.zcard("neardist") == 0


def test_georadius_errors(r: ClientType):
    values = (13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania")

    r.geoadd("Sicily", values)

    with pytest.raises(Exception) as ctx:
        r.georadius("barcelona", 2.191, 41.433, 3000, unit="dsf")
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r,
            "GEORADIUS",
            "Sicily",
            "15",
            "37",
            "200",
            "ddds",
            "STOREDIST",
            "neardist",
            "STORE",
            "near",
        )

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    bad_values = (13.361389, 38.115556, "Palermo", 15.087269, "Catania")
    with pytest.raises(Exception) as ctx:
        r.geoadd("newgroup", bad_values)
    assert isinstance(ctx.value, (redis.DataError, valkey.DataError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "geoadd", "newgroup", *bad_values)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_geosearch(r: ClientType, real_server_details: ServerDetails):
    values = (
        2.1909389952632,
        41.433791470673,
        b"place1",
        2.1873744593677,
        41.406342043777,
        b"place2",
        2.583333,
        41.316667,
        b"place3",
    )
    r.geoadd("barcelona", values)
    assert r.geosearch("barcelona", longitude=2.191, latitude=41.433, radius=1000) == [b"place1"]
    assert r.geosearch("barcelona", longitude=2.187, latitude=41.406, radius=1000) == [b"place2"]
    # assert r.geosearch("barcelona", longitude=2.191, latitude=41.433, height=1000, width=1000) == [b"place1"]
    assert set(r.geosearch("barcelona", member="place3", radius=100, unit="km")) == {
        b"place2",
        b"place1",
        b"place3",
    }
    # test count
    if real_server_details.server_type == "dragonfly":
        # COUNT alone does not imply an ascending sort on dragonfly: results come back in geohash (sorted-set score)
        # order unless ASC/DESC is asked for explicitly.
        assert r.geosearch("barcelona", member="place3", radius=100, unit="km", count=2) == [
            b"place2",
            b"place1",
        ]
        assert r.geosearch(
            "barcelona", member="place3", radius=100, unit="km", count=2, sort="ASC"
        ) == [
            b"place3",
            b"place2",
        ]
    else:
        assert r.geosearch("barcelona", member="place3", radius=100, unit="km", count=2) == [
            b"place3",
            b"place2",
        ]
    assert r.geosearch("barcelona", member="place3", radius=100, unit="km", count=1, any=True)[
        0
    ] in [
        b"place1",
        b"place3",
        b"place2",
    ]


@pytest.mark.unsupported_server_types("dragonfly")
def test_geosearch_bybox(r: ClientType, real_server_details: ServerDetails):
    r.geoadd(
        "Sicily",
        (
            13.361389,
            38.115556,
            "Palermo",
            15.087269,
            37.502669,
            "Catania",
            12.758489,
            38.788135,
            "edge1",
            17.241510,
            38.788135,
            "edge2",
        ),
    )
    # The GEOSEARCH example of the Redis documentation: edge1 and edge2 are just inside the 400 x 400 km box
    res = r.geosearch(
        "Sicily",
        longitude=15,
        latitude=37,
        width=400,
        height=400,
        unit="km",
        sort="ASC",
        withdist=True,
    )
    assert [name for name, _ in res[:2]] == [b"Catania", b"Palermo"]
    assert {name for name, _ in res[2:]} == {b"edge1", b"edge2"}
    assert [dist for _, dist in res] == pytest.approx(
        [56.4413, 190.4424, 279.7404, 279.7404], abs=0.001
    )
    # The default unit of redis-py is meters
    assert r.geosearch("Sicily", longitude=15, latitude=37, width=120000, height=120000) == [
        b"Catania"
    ]
    # Palermo is 166 km from Catania, but more than 150 km away in longitude, so it is outside a 300 km wide box
    assert r.geosearch("Sicily", member="Catania", width=300, height=200, unit="km") == [b"Catania"]
    assert (
        r.geosearchstore(
            "dst", "Sicily", longitude=15, latitude=37, width=400, height=400, unit="km"
        )
        == 4
    )
    assert r.zcard("dst") == 4

    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r, "GEOSEARCH", "Sicily", "FROMLONLAT", 15, 37, "BYBOX", -1, 400, "km"
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert "height or width cannot be negative" in str(ctx.value)
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r,
            "GEOSEARCH",
            "Sicily",
            "FROMLONLAT",
            15,
            37,
            "BYRADIUS",
            200,
            "km",
            "BYBOX",
            4,
            4,
            "km",
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "GEOSEARCH", "Sicily", "FROMLONLAT", 15, 37, "ASC", "WITHDIST")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    if real_server_details.server_type == "valkey" and real_server_details.server_version >= (9,):
        shapes = "BYRADIUS, BYBOX and BYPOLYGON"
    else:
        shapes = "BYRADIUS and BYBOX"
    assert f"exactly one of {shapes} can be specified for GEOSEARCH" in str(ctx.value)


@pytest.mark.unsupported_server_types("dragonfly")
def test_geosearch_bybox_options(r: ClientType):
    r.geoadd("Sicily", (13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania"))
    # STOREDIST scores are distances in the requested unit
    assert (
        r.geosearchstore(
            "dst",
            "Sicily",
            longitude=15,
            latitude=37,
            width=400,
            height=400,
            unit="km",
            storedist=True,
        )
        == 2
    )
    stored = r.zrange("dst", 0, -1, withscores=True)
    assert [name for name, _ in stored] == [b"Catania", b"Palermo"]
    assert [score for _, score in stored] == pytest.approx([56.4413, 190.4424], abs=0.001)
    # A repeated FROM* or BY* option overrides the earlier one
    assert (
        testtools.raw_command(
            r,
            "GEOSEARCH",
            "Sicily",
            "FROMLONLAT",
            15,
            37,
            "BYBOX",
            400,
            400,
            "km",
            "BYBOX",
            1,
            1,
            "km",
        )
        == []
    )
    assert testtools.raw_command(
        r,
        "GEOSEARCH",
        "Sicily",
        "FROMMEMBER",
        "Catania",
        "FROMMEMBER",
        "Palermo",
        "BYBOX",
        1,
        1,
        "km",
    ) == [b"Palermo"]

    for args, msg in [
        (("FROMLONLAT", 15, 37, "BYBOX", "abc", 1, "km"), "need numeric width"),
        (("FROMLONLAT", 15, 37, "BYBOX", 1, "abc", "km"), "need numeric height"),
        (("FROMLONLAT", 15, 37, "BYBOX", 1, 1, "parsec"), "unsupported unit provided"),
        (("FROMLONLAT", 15, 37, "BYBOX", 1, 1), "syntax error"),
        (("FROMLONLAT", 15, 37, "BYRADIUS", -1, "km"), "radius cannot be negative"),
        (
            ("BYBOX", 1, 1, "km", "ASC"),
            "exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH",
        ),
        (
            ("FROMLONLAT", 15, 37, "BYBOX", 1, 1, "km", "ANY"),
            "the ANY argument requires COUNT argument",
        ),
        (("FROMLONLAT", 15, 37, "BYBOX", 1, 1, "km", "COUNT", 0), "COUNT must be > 0"),
    ]:
        with pytest.raises(Exception) as ctx:
            testtools.raw_command(r, "GEOSEARCH", "Sicily", *args)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert msg in str(ctx.value)
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r,
            "GEOSEARCHSTORE",
            "dst",
            "Sicily",
            "FROMLONLAT",
            15,
            37,
            "BYBOX",
            1,
            1,
            "km",
            "WITHDIST",
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # Redis 6.2 words it "STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORDS options"
    assert "is not compatible with WITHDIST, WITHHASH and WITHCOORD" in str(ctx.value)


@pytest.mark.unsupported_server_types("dragonfly")  # rejects it too, but with its own error message
@pytest.mark.parametrize(
    "shapes",
    [
        ("BYRADIUS", 200, "km", "BYBOX", 400, 400, "km"),
        ("BYBOX", 400, 400, "km", "BYRADIUS", 200, "km"),
        ("BYBOX", 400, 400, "km", "ASC", "BYRADIUS", 200, "km"),
    ],
)
@pytest.mark.parametrize("origin", [("FROMLONLAT", 15, 37), ("FROMMEMBER", "Catania")])
def test_geosearch_byradius_and_bybox_are_exclusive(
    r: ClientType, origin: tuple[Any, ...], shapes: tuple[Any, ...]
):
    r.geoadd("Sicily", (13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania"))
    for command in (("GEOSEARCH", "Sicily"), ("GEOSEARCHSTORE", "dst", "Sicily")):
        with pytest.raises(Exception) as ctx:
            testtools.raw_command(r, *command, *origin, *shapes)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert "syntax error" in str(ctx.value)
    assert r.exists("dst") == 0


@pytest.mark.unsupported_server_types("dragonfly")  # rejects it too, but with its own error message
@pytest.mark.parametrize(
    "origins",
    [
        ("FROMMEMBER", "Catania", "FROMLONLAT", 15, 37),
        ("FROMLONLAT", 15, 37, "FROMMEMBER", "Catania"),
        ("FROMLONLAT", 15, 37, "ASC", "FROMMEMBER", "Catania"),
        # The member is only looked up when FROMMEMBER is accepted, so a missing one still gives the syntax error
        ("FROMLONLAT", 15, 37, "FROMMEMBER", "missing"),
    ],
)
@pytest.mark.parametrize("shape", [("BYRADIUS", 200, "km"), ("BYBOX", 400, 400, "km")])
@pytest.mark.parametrize("key", ["Sicily", "missing-key"])
def test_geosearch_frommember_and_fromlonlat_are_exclusive(
    r: ClientType, key: str, origins: tuple[Any, ...], shape: tuple[Any, ...]
):
    r.geoadd("Sicily", (13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania"))
    for command in (("GEOSEARCH", key), ("GEOSEARCHSTORE", "dst", key)):
        with pytest.raises(Exception) as ctx:
            testtools.raw_command(r, *command, *origins, *shape)
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert "syntax error" in str(ctx.value)
    assert r.exists("dst") == 0


@pytest.mark.unsupported_server_types("dragonfly")
def test_geosearch_missing_member_reported_before_fromlonlat(
    r: ClientType, real_server_details: ServerDetails
):
    # FROMMEMBER looks its member up as soon as it is parsed, so a missing member is reported before the FROMLONLAT
    # that follows it is rejected
    r.geoadd("Sicily", (15.087269, 37.502669, "Catania"))
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(
            r,
            "GEOSEARCH",
            "Sicily",
            "FROMMEMBER",
            "nope",
            "FROMLONLAT",
            15,
            37,
            "BYRADIUS",
            1,
            "km",
        )
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    if real_server_details.server_type == "valkey" and real_server_details.server_version >= (9,):
        assert "member nope does not exist" in str(ctx.value)
    else:
        assert "could not decode requested zset member" in str(ctx.value)


@pytest.mark.parametrize(
    "longitude,latitude",
    [
        ("-180.0001", "0"),
        ("180.0001", "0"),
        ("0", "-85.05112879"),
        ("0", "85.05112879"),
    ],
)
def test_geoadd_rejects_coordinates_outside_geohash_range(
    r: ClientType, longitude: str, latitude: str
):
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "geoadd", "geo", longitude, latitude, "member")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert "invalid longitude,latitude pair" in str(ctx.value)


def test_search_by_missing_member(r: ClientType, real_server_details: ServerDetails):
    r.geoadd("geo", (13.361389, 38.115556, "Palermo"))
    if real_server_details.server_type == "valkey" and real_server_details.server_version >= (9,):
        expected_msg = "member missing does not exist"
    else:
        expected_msg = "could not decode requested zset member"
    # dragonfly does not implement GEOSEARCHSTORE
    has_geosearchstore = real_server_details.server_type != "dragonfly"
    calls = [
        lambda: r.georadiusbymember("geo", "missing", 100, unit="km"),
        lambda: r.execute_command("GEORADIUSBYMEMBER_RO", "geo", "missing", 100, "km"),
        lambda: r.geosearch("geo", member="missing", radius=100, unit="km"),
    ]
    if has_geosearchstore:
        calls.append(
            lambda: r.geosearchstore("dst", "geo", member="missing", radius=100, unit="km")
        )
    for call in calls:
        with pytest.raises(Exception) as ctx:
            call()
        assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
        assert expected_msg in str(ctx.value)

    # a missing key is not an error, it just finds nothing
    assert r.georadiusbymember("missing-key", "x", 100, unit="km") == []
    assert r.geosearch("missing-key", member="x", radius=100, unit="km") == []
    if has_geosearchstore:
        assert r.geosearchstore("dst", "missing-key", member="x", radius=100, unit="km") == 0
