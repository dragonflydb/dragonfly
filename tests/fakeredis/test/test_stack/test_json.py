"""
Tests for `fakeredis-py`'s emulation of Redis's JSON.GET command subset.
"""

import json
from typing import Any

import pytest
import redis
import valkey
from redis.commands.json.path import Path

from fakeredis._typing import ClientType
from test import testtools
from test.conftest import ServerDetails

json_tests = pytest.importorskip("jsonpath_ng")
pytestmark = []
pytestmark.extend(
    [
        pytest.mark.unsupported_server_types("valkey"),
    ]
)


def test_jsonsetnx(r: ClientType):
    key = "test_key"
    assert r.json().set("test_key", "$", {}, nx=True, decode_keys=True) is True
    assert r.json().set(key, "$.group", {}, nx=True) is True
    assert r.json().set("test_key", "$.group", {"data": "value"}, nx=True) is None


def test_jsonget(r: ClientType):
    data = {"x": "bar", "y": {"x": 33}}
    r.json().set("foo", Path.root_path(), data)
    assert r.json().get("foo") == data
    assert r.json().get("foo", Path("$..x")) == ["bar", 33]

    data2 = {"x": "bar"}
    r.json().set("foo2", Path.root_path(), data2)
    assert r.json().get("foo2") == data2
    assert r.json().get("foo2", "$") == [data2]
    assert r.json().get("foo2", Path("$.a"), Path("$.x")) == {"$.a": [], "$.x": ["bar"]}

    assert r.json().get("non-existing-key") is None

    r.json().set("foo2", Path.root_path(), {"x": "bar", "y": {"x": 33}})
    assert r.json().get("foo2") == {"x": "bar", "y": {"x": 33}}
    assert r.json().get("foo2", Path("$..x")) == ["bar", 33]

    r.json().set("foo", Path.root_path(), {"x": "bar"})
    assert r.json().get("foo") == {"x": "bar"}
    assert r.json().get("foo", Path("$.a"), Path("$.x")) == {"$.a": [], "$.x": ["bar"]}
    assert r.json().get("unknown", "$") is None


def test_json_setgetdeleteforget(r: ClientType):
    data = {"x": "bar"}
    assert r.json().set("foo", Path.root_path(), data) == 1
    assert r.json().get("foo") == data
    assert r.json().get("baz") is None
    assert r.json().delete("foo") == 1
    assert r.json().forget("foo") == 0  # second delete
    assert r.exists("foo") == 0


def test_json_delete_with_dollar(r: ClientType):
    doc1 = {"a": 1, "nested": {"a": 2, "b": 3}}
    assert r.json().set("doc1", Path.root_path(), doc1)
    assert r.json().delete("doc1", "$..a") == 2
    assert r.json().get("doc1", Path.root_path()) == {"nested": {"b": 3}}

    doc2 = {"a": {"a": 2, "b": 3}, "b": ["a", "b"], "nested": {"b": [True, "a", "b"]}}
    r.json().set("doc2", "$", doc2)
    assert r.json().delete("doc2", "$..a") == 1
    assert r.json().get("doc2", Path.root_path()) == {
        "nested": {"b": [True, "a", "b"]},
        "b": ["a", "b"],
    }

    doc3 = [
        {
            "ciao": ["non ancora"],
            "nested": [
                {"ciao": [1, "a"]},
                {"ciao": [2, "a"]},
                {"ciaoc": [3, "non", "ciao"]},
                {"ciao": [4, "a"]},
                {"e": [5, "non", "ciao"]},
            ],
        }
    ]
    assert r.json().set("doc3", Path.root_path(), doc3)
    assert r.json().delete("doc3", '$.[0]["nested"]..ciao') == 3

    doc3val = [
        [
            {
                "ciao": ["non ancora"],
                "nested": [{}, {}, {"ciaoc": [3, "non", "ciao"]}, {}, {"e": [5, "non", "ciao"]}],
            }
        ]
    ]
    assert r.json().get("doc3", Path.root_path()) == doc3val[0]

    # Test default path
    assert r.json().delete("doc3") == 1
    assert r.json().get("doc3", Path.root_path()) is None

    r.json().delete("not_a_document", "..a")


@pytest.mark.parametrize(
    "path,count,remaining",
    [
        ("$.e[0]", 1, [2, 3, 4]),
        ("$.e[1:3]", 2, [1, 4]),
        ("$.e[-1]", 1, [1, 2, 3]),
        # Dragonfly's JSONPath has no union indices: any path with `[0,1]` is a syntax error.
        pytest.param(
            "$.e[0,1]", 2, [3, 4], marks=pytest.mark.unsupported_server_types("dragonfly", "valkey")
        ),
        ("$.e[3]", 1, [1, 2, 3]),
        ("$.e[2:]", 2, [1, 2]),
        ("$.e[*]", 4, []),
    ],
)
def test_json_delete_array_elements(r: ClientType, path: str, count: int, remaining: list[int]):
    r.json().set("k", "$", {"e": [1, 2, 3, 4]})
    assert r.json().delete("k", path) == count
    assert r.json().get("k") == {"e": remaining}


def test_json_et_non_dict_value(r: ClientType):
    r.json().set("str", Path.root_path(), "str_val")
    assert r.json().get("str") == "str_val"

    r.json().set("bool", Path.root_path(), True)
    assert r.json().get("bool") is True

    r.json().set("bool", Path.root_path(), False)
    assert r.json().get("bool") is False


def test_jsonset_existential_modifiers_should_succeed(r: ClientType):
    obj = {"foo": "bar"}
    assert r.json().set("obj", Path.root_path(), obj)

    # Test that flags prevent updates when conditions are unmet
    assert r.json().set("obj", Path("foo"), "baz", nx=True) is None
    assert r.json().get("obj") == obj

    assert r.json().set("obj", Path("qaz"), "baz", xx=True) is None
    assert r.json().get("obj") == obj

    # Test that flags allow updates when conditions are met
    assert r.json().set("obj", Path("foo"), "baz", xx=True) == 1
    assert r.json().set("obj", Path("foo2"), "qaz", nx=True) == 1
    assert r.json().get("obj") == {"foo": "baz", "foo2": "qaz"}

    # Test with raw
    obj = {"foo": "bar"}
    testtools.raw_command(r, "json.set", "obj", "$", json.dumps(obj))
    assert r.json().get("obj") == obj


def test_jsonset_flags_should_be_mutually_exclusive(r: ClientType):
    with pytest.raises(
        Exception,
        match="nx and xx are mutually exclusive: use one, the other or neither - but not both",
    ):
        r.json().set("obj", Path("foo"), "baz", nx=True, xx=True)
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "json.set", "obj", "$", json.dumps({"foo": "bar"}), "NX", "XX")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_json_unknown_param(r: ClientType):
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "json.set", "obj", "$", json.dumps({"foo": "bar"}), "unknown")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_jsonmget(r: ClientType):
    # Test mget with multi paths
    r.json().set(
        "doc1", "$", {"a": 1, "b": 2, "nested": {"a": 3}, "c": None, "nested2": {"a": None}}
    )
    r.json().set(
        "doc2", "$", {"a": 4, "b": 5, "nested": {"a": 6}, "c": None, "nested2": {"a": [None]}}
    )
    r.json().set(
        "doc3",
        "$",
        {"a": 5, "b": 5, "nested": {"a": 8}, "c": None, "nested2": {"a": {"b": "nested3"}}},
    )
    # Compare also to single JSON.GET
    assert r.json().get("doc1", Path("$..a")) == [1, 3, None]
    assert r.json().get("doc2", "$..a") == [4, 6, [None]]
    assert r.json().get("doc3", "$..a") == [5, 8, {"b": "nested3"}]

    # Test mget with single path
    assert r.json().mget(["doc1"], "$..a") == [[1, 3, None]]

    # Test mget with multi path
    assert r.json().mget(["doc1", "doc2", "doc3"], "$..a") == [
        [1, 3, None],
        [4, 6, [None]],
        [5, 8, {"b": "nested3"}],
    ]

    # Test missing key
    assert r.json().mget(["doc1", "missing_doc"], "$..a") == [[1, 3, None], None]
    assert r.json().mget(["missing_doc1", "missing_doc2"], "$..a") == [None, None]


def test_jsonmget_should_succeed(r: ClientType):
    r.json().set("1", Path.root_path(), 1)
    r.json().set("2", Path.root_path(), 2)

    assert r.json().mget(["1"], Path.root_path()) == [1]
    assert r.json().mget([1, 2], Path.root_path()) == [1, 2]


def test_jsonclear(r: ClientType):
    r.json().set("arr", Path.root_path(), [0, 1, 2, 3, 4])

    assert 1 == r.json().clear("arr", Path.root_path())
    assert [] == r.json().get("arr")


def test_jsonclear_dollar(r: ClientType):
    data = {
        "nested1": {"a": {"foo": 10, "bar": 20}},
        "a": ["foo"],
        "nested2": {"a": "claro"},
        "nested3": {"a": {"baz": 50}},
    }
    r.json().set("doc1", "$", data)
    # Test multi
    assert r.json().clear("doc1", "$..a") == 3

    assert r.json().get("doc1", "$") == [
        {"nested1": {"a": {}}, "a": [], "nested2": {"a": "claro"}, "nested3": {"a": {}}}
    ]

    # Test single
    r.json().set("doc1", "$", data)
    assert r.json().clear("doc1", "$.nested1.a") == 1
    assert r.json().get("doc1", "$") == [
        {
            "nested1": {"a": {}},
            "a": ["foo"],
            "nested2": {"a": "claro"},
            "nested3": {"a": {"baz": 50}},
        }
    ]

    # Test missing path (defaults to root)
    assert r.json().clear("doc1") == 1
    assert r.json().get("doc1", "$") == [{}]


def test_jsonclear_no_doc(r: ClientType):
    # Test missing key
    with pytest.raises(Exception) as ctx:
        r.json().clear("non_existing_doc", "$..a")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_jsonstrlen(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    data = {"x": "bar", "y": {"x": 33}}
    r.json().set("foo", Path.root_path(), data)
    assert r.json().strlen("foo", Path("$..x")) == [3, None]

    r.json().set("foo2", Path.root_path(), "data2")
    assert r.json().strlen("foo2") == testtools.json_legacy_reply(r, server_type, 5)
    assert r.json().strlen("foo2", Path.root_path()) == testtools.json_legacy_reply(
        r, server_type, 5
    )

    r.json().set("foo3", Path.root_path(), {"x": "string"})
    assert r.json().strlen("foo3", Path("$.x")) == [6]

    assert r.json().strlen("non-existing") is None

    r.json().set("str", Path.root_path(), "foo")
    assert r.json().strlen("str", Path.root_path()) == testtools.json_legacy_reply(
        r, server_type, 3
    )
    # Test multi
    r.json().set("doc1", "$", {"a": "foo", "nested1": {"a": "hello"}, "nested2": {"a": 31}})
    assert r.json().strlen("doc1", "$..a") == [3, 5, None]

    res2 = r.json().strappend("doc1", "bar", "$..a")
    res1 = r.json().strlen("doc1", "$..a")
    assert res1 == res2

    # Test single
    assert r.json().strlen("doc1", "$.nested1.a") == [8]
    assert r.json().strlen("doc1", "$.nested2.a") == [None]

    # Test missing key
    with pytest.raises(Exception) as ctx:
        r.json().strlen("non_existing_doc", "$..a")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # Dragonfly reports a missing key in its own, shorter wording.
    if server_type == "dragonfly":
        assert str(ctx.value) == "no such key"
    else:
        assert str(ctx.value) == "could not perform this operation on a key that doesn't exist"


def test_toggle(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    r.json().set("bool", Path.root_path(), False)
    assert r.json().toggle("bool", Path.root_path()) == testtools.json_toggle_reply(
        r, server_type, True
    )
    assert r.json().toggle("bool", Path.root_path()) == testtools.json_toggle_reply(
        r, server_type, False
    )

    r.json().set("num", Path.root_path(), 1)

    with pytest.raises(Exception) as ctx:
        r.json().toggle("num", Path.root_path())
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_toggle_dollar(r: ClientType):
    data = {
        "a": ["foo"],
        "nested1": {"a": False},
        "nested2": {"a": 31},
        "nested3": {"a": True},
    }
    r.json().set("doc1", "$", data)
    # Test multi
    assert r.json().toggle("doc1", "$..a") == [None, 1, None, 0]
    data["nested1"]["a"] = True
    data["nested3"]["a"] = False
    assert r.json().get("doc1", "$") == [data]

    # Test missing key
    with pytest.raises(Exception) as ctx:
        r.json().toggle("non_existing_doc", "$..a")
    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


def test_json_commands_in_pipeline(r: ClientType):
    p = r.json().pipeline()
    p.set("foo", Path.root_path(), "bar")
    p.get("foo")
    p.delete("foo")
    assert [True, "bar", 1] == p.execute()
    assert r.keys() == []
    assert r.get("foo") is None

    # now with a true, json object
    r.flushdb()
    p = r.json().pipeline()
    d = {"hello": "world", "oh": "snap"}

    with pytest.deprecated_call():
        p.jsonset("foo", Path.root_path(), d)
        p.jsonget("foo")

    p.exists("not-a-real-key")
    p.delete("foo")

    assert [True, d, 0, 1] == p.execute()
    assert r.keys() == []
    assert r.get("foo") is None


def test_strappend(r: ClientType, real_server_details: ServerDetails):
    # Test single
    r.json().set("json-key", Path.root_path(), "foo")
    assert r.json().strappend("json-key", "bar") == testtools.json_legacy_reply(
        r, real_server_details.server_type, 6
    )
    assert "foobar" == r.json().get("json-key", Path.root_path())

    # Test multi
    r.json().set(
        "doc1", Path.root_path(), {"a": "foo", "nested1": {"a": "hello"}, "nested2": {"a": 31}}
    )
    assert r.json().strappend("doc1", "bar", "$..a") == [6, 8, None]
    assert r.json().get("doc1") == {
        "a": "foobar",
        "nested1": {"a": "hellobar"},
        "nested2": {"a": 31},
    }

    # Test single
    assert r.json().strappend("doc1", "baz", "$.nested1.a") == [11]
    assert r.json().get("doc1") == {
        "a": "foobar",
        "nested1": {"a": "hellobarbaz"},
        "nested2": {"a": 31},
    }

    # Test missing key
    with pytest.raises(Exception) as ctx:
        r.json().strappend("non_existing_doc", "$..a", "err")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # Test multi
    r.json().set(
        "doc2", Path.root_path(), {"a": "foo", "nested1": {"a": "hello"}, "nested2": {"a": "hi"}}
    )
    assert r.json().strappend("doc2", "bar", "$.*.a") == [8, 5]
    assert r.json().get("doc2") == {
        "a": "foo",
        "nested1": {"a": "hellobar"},
        "nested2": {"a": "hibar"},
    }

    # Test missing path
    r.json().set(
        "doc1", Path.root_path(), {"a": "foo", "nested1": {"a": "hello"}, "nested2": {"a": 31}}
    )
    with pytest.raises(Exception) as ctx:
        r.json().strappend("doc1", "add", "piu")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # Test raw command with no arguments
    with pytest.raises(Exception) as ctx:
        testtools.raw_command(r, "json.strappend", "")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))


@pytest.mark.decode_responses(True)
def test_decode_null(r: ClientType):
    assert r.json().get("abc") is None


def test_decode_response_disabaled_null(r: ClientType):
    assert r.json().get("abc") is None


def test_json_get_jset(r: ClientType):
    assert r.json().set("foo", Path.root_path(), "bar") == 1
    assert "bar" == r.json().get("foo")
    assert r.json().get("baz") is None
    assert 1 == r.json().delete("foo")
    assert r.exists("foo") == 0


def test_nonascii_setgetdelete(r: ClientType):
    assert r.json().set("not-ascii", Path.root_path(), "hyvää-élève")
    assert "hyvää-élève" == r.json().get("not-ascii", no_escape=True)
    assert 1 == r.json().delete("not-ascii")
    assert r.exists("not-ascii") == 0


def test_json_setbinarykey(r: ClientType):
    data = {"hello": "world", b"some": "value"}

    with pytest.raises(TypeError):
        r.json().set("some-key", Path.root_path(), data)

    assert r.json().set("some-key", Path.root_path(), data, decode_keys=True)


def test_set_file(r: ClientType):
    # Standard Library Imports
    import json
    import tempfile

    obj = {"hello": "world"}
    jsonfile = tempfile.NamedTemporaryFile(suffix=".json")
    with open(jsonfile.name, "w+") as fp:
        fp.write(json.dumps(obj))

    no_json_file = tempfile.NamedTemporaryFile()
    no_json_file.write(b"Hello World")

    assert r.json().set_file("test", Path.root_path(), jsonfile.name)
    assert r.json().get("test") == obj
    with pytest.raises(json.JSONDecodeError):
        r.json().set_file("test2", Path.root_path(), no_json_file.name)


def test_set_path(r: ClientType):
    # Standard Library Imports
    import json
    import tempfile

    root = tempfile.mkdtemp()
    jsonfile = tempfile.NamedTemporaryFile(mode="w+", dir=root, delete=False)
    no_json_file = tempfile.NamedTemporaryFile(mode="a+", dir=root, delete=False)
    jsonfile.write(json.dumps({"hello": "world"}))
    jsonfile.close()
    no_json_file.write("hello")

    result = {jsonfile.name: True, no_json_file.name: False}
    assert r.json().set_path(Path.root_path(), root) == result
    assert r.json().get(jsonfile.name.rsplit(".")[0]) == {"hello": "world"}


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_type(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    r.json().set("1", Path.root_path(), 1)

    assert r.json().type("1", Path.root_path()) == testtools.resp_conversion(
        r, [b"integer"], b"integer"
    )
    assert r.json().type("1") == testtools.resp_conversion(r, [b"integer"], b"integer")

    meta_data = {
        "object": {},
        "array": [],
        "string": "str",
        "integer": 42,
        "number": 1.2,
        "boolean": False,
        "null": None,
    }
    data = {k: {"a": meta_data[k]} for k in meta_data}
    r.json().set("doc1", "$", data)
    # Test multi
    values = r.json().get("doc1", "$..a")
    expected = []
    for v in values:
        for k, val in meta_data.items():
            if v == val:
                expected.append(k.encode())
                break
    assert r.json().type("doc1", "$..a") == testtools.json_type_reply(r, server_type, expected)

    # Test single
    assert r.json().type("doc1", "$.integer.a") == testtools.resp_conversion(
        r, [[b"integer"]], [b"integer"]
    )
    assert r.json().type("doc1") == testtools.resp_conversion(r, [b"object"], b"object")

    # Test missing key. Dragonfly answers a legacy path with a plain null under RESP3 too.
    if testtools.get_protocol_version(r) == 2 or server_type == "dragonfly":
        assert r.json().type("non_existing_doc", "..a") is None
    else:
        assert r.json().type("non_existing_doc", "..a") == [None]


def test_objlen(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    # Test missing key, and path
    with pytest.raises(Exception) as ctx:
        r.json().objlen("non_existing_doc", "$..a")

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    obj = {"foo": "bar", "baz": "qaz"}

    r.json().set("obj", Path.root_path(), obj)
    assert r.json().objlen("obj", Path.root_path()) == testtools.json_legacy_reply(
        r, server_type, len(obj)
    )

    r.json().set("obj", Path.root_path(), obj)
    assert r.json().objlen("obj") == testtools.json_legacy_reply(r, server_type, len(obj))
    r.json().set(
        "doc1",
        "$",
        {"a": ["foo"], "nested1": {"a": {"foo": 10, "bar": 20}}, "nested2": {"a": {"baz": 50}}},
    )
    # Test multi
    assert r.json().objlen("doc1", "$..a") == [None, 2, 1]
    # Test single
    assert r.json().objlen("doc1", "$.nested1.a") == [2]

    assert r.json().objlen("doc1", "$.nowhere") == []

    # Test legacy
    assert r.json().objlen("doc1", ".*.a") == testtools.json_legacy_reply(r, server_type, 2)

    # Test single
    assert r.json().objlen("doc1", ".nested2.a") == testtools.json_legacy_reply(r, server_type, 1)

    # Test missing key
    assert r.json().objlen("non_existing_doc", "..a") is None

    # Test missing path with pytest.raises(exceptions.ResponseError):
    r.json().objlen("doc1", ".nowhere")


def test_objkeys(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    obj = {"foo": "bar", "baz": "qaz"}
    r.json().set("obj", Path.root_path(), obj)
    keys = testtools.json_legacy_value(r, server_type, r.json().objkeys("obj", Path.root_path()))
    keys.sort()
    exp = [k.encode() for k in obj]
    exp.sort()
    assert set(keys) == testtools.resp_conversion(r, {k.encode() for k in obj}, set(obj.keys()))

    r.json().set("obj", Path.root_path(), obj)
    assert set(
        testtools.json_legacy_value(r, server_type, r.json().objkeys("obj"))
    ) == testtools.resp_conversion(r, {k.encode() for k in obj}, set(obj.keys()))

    assert r.json().objkeys("fakekey") is None

    r.json().set(
        "doc1",
        "$",
        {"nested1": {"a": {"foo": 10, "bar": 20}}, "a": ["foo"], "nested2": {"a": {"baz": 50}}},
    )

    # Test single
    keys = r.json().objkeys("doc1", "$.nested1.a")
    assert isinstance(keys, list)
    assert isinstance(keys[0], list)
    assert set(keys[0]) == {b"foo", b"bar"}

    # Test legacy
    assert set(
        testtools.json_legacy_value(r, server_type, r.json().objkeys("doc1", ".*.a"))
    ) == testtools.resp_conversion(r, {b"foo", b"bar"}, {"foo", "bar"})
    # Test single
    assert r.json().objkeys("doc1", ".nested2.a") == testtools.json_legacy_reply(
        r, server_type, testtools.resp_conversion(r, [b"baz"], ["baz"])
    )

    # Test missing key
    assert r.json().objkeys("non_existing_doc", "..a") is None

    # Test non existing doc
    with pytest.raises(Exception) as ctx:
        assert r.json().objkeys("non_existing_doc", "$..a") == []

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    assert r.json().objkeys("doc1", "$..nowhere") == []


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_numincrby(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    r.json().set("num", Path.root_path(), 1)

    assert r.json().numincrby("num", Path.root_path(), 1) == testtools.json_number_reply(
        r, server_type, 2
    )
    assert r.json().numincrby("num", Path.root_path(), 0.5) == testtools.json_number_reply(
        r, server_type, 2.5
    )
    assert r.json().numincrby("num", Path.root_path(), -1.25) == testtools.json_number_reply(
        r, server_type, 1.25
    )
    # Test NUMINCRBY
    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})
    # Test multi
    assert r.json().numincrby("doc1", "$..a", 2) == [None, 4, 7.0, None]

    assert r.json().numincrby("doc1", "$..a", 2.5) == [None, 6.5, 9.5, None]
    # Test single
    assert r.json().numincrby("doc1", "$.b[1].a", 2) == [11.5]

    assert r.json().numincrby("doc1", "$.b[2].a", 2) == [None]
    assert r.json().numincrby("doc1", "$.b[1].a", 3.5) == [15.0]


@pytest.mark.supported_server_versions(min_redis_ver="7")
def test_nummultby(r: ClientType, real_server_details: ServerDetails):
    server_type = real_server_details.server_type
    r.json().set("num", Path.root_path(), 1)

    with pytest.deprecated_call():
        assert r.json().nummultby("num", Path.root_path(), 2) == testtools.json_number_reply(
            r, server_type, 2
        )
        assert r.json().nummultby("num", Path.root_path(), 2.5) == testtools.json_number_reply(
            r, server_type, 5
        )
        assert r.json().nummultby("num", Path.root_path(), 0.5) == testtools.json_number_reply(
            r, server_type, 2.5
        )

    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})

    # test list
    with pytest.deprecated_call():
        assert r.json().nummultby("doc1", "$..a", 2) == [None, 4, 10, None]
        assert r.json().nummultby("doc1", "$..a", 2.5) == [None, 10.0, 25.0, None]

    # Test single
    with pytest.deprecated_call():
        assert r.json().nummultby("doc1", "$.b[1].a", 2) == [50.0]
        assert r.json().nummultby("doc1", "$.b[2].a", 2) == [None]
        assert r.json().nummultby("doc1", "$.b[1].a", 3) == [150.0]

    # test missing keys
    with pytest.raises(Exception) as ctx:
        r.json().numincrby("non_existing_doc", "$..a", 2)
        r.json().nummultby("non_existing_doc", "$..a", 2)

    assert isinstance(ctx.value, (redis.ResponseError, valkey.ResponseError))
    # Test legacy NUMINCRBY
    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})
    assert r.json().numincrby("doc1", ".b[0].a", 3) == testtools.json_number_reply(
        r, server_type, 5
    )

    # Test legacy NUMMULTBY
    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})

    with pytest.deprecated_call():
        assert r.json().nummultby("doc1", ".b[0].a", 3) == testtools.json_number_reply(
            r, server_type, 6
        )


def _numpowby(r: ClientType, *args: Any):
    """JSON.NUMPOWBY, which redis-py has no method for: RESP2 carries the reply as JSON text."""
    res = testtools.raw_command(r, "JSON.NUMPOWBY", *args)
    return json.loads(res) if isinstance(res, (bytes, str)) else res


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby(r: ClientType):
    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})

    assert testtools.raw_command(r, "JSON.NUMPOWBY", "doc1", "$.b[0].a", 3) in (b"[8]", "[8]", [8])
    assert r.json().get("doc1", "$.b[0].a") == [8]
    # Test multi
    assert _numpowby(r, "doc1", "$..a", 2) == [None, 64, 25.0, None]
    # Test single
    assert _numpowby(r, "doc1", "$.b[1].a", 0.5) == [5.0]
    assert _numpowby(r, "doc1", "$.b[2].a", 2) == [None]
    assert _numpowby(r, "doc1", "$.nowhere", 2) == []
    assert r.json().get("doc1", "$") == [{"a": "b", "b": [{"a": 64}, {"a": 5.0}, {"a": "c"}]}]

    with pytest.raises(redis.ResponseError):
        _numpowby(r, "non_existing_doc", "$..a", 2)
    with pytest.raises(redis.ResponseError):
        _numpowby(r, "doc1", "$..a")


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby_integer_or_float(r: ClientType):
    def numpowby(base: float, exponent: float) -> str:
        """The stored result as JSON text, which tells `8` and `8.0` apart."""
        r.json().set("num", "$", base)
        _numpowby(r, "num", "$", exponent)
        return testtools.raw_command(r, "JSON.GET", "num", "$").decode()

    assert numpowby(2, "3") == "[8]"
    assert numpowby(-3, "3") == "[-27]"
    assert numpowby(0, "0") == "[1]"
    assert numpowby(2, "62") == "[4611686018427387904]"
    # A float on either side makes the result one
    assert numpowby(2, "3.0") == "[8.0]"
    assert numpowby(4.0, "2") == "[16.0]"
    assert numpowby(4.0, "0.5") == "[2.0]"
    assert numpowby(2, "-2.0") == "[0.25]"
    assert numpowby(2, "1e1") == "[1024.0]"
    assert numpowby(2, "-0") == "[1.0]"
    assert numpowby(2.5, "-10000") == "[0.0]"


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby_legacy_path(r: ClientType):
    r.json().set("doc1", "$", {"a": "b", "b": [{"a": 2}, {"a": 5.0}, {"a": "c"}]})

    assert _numpowby(r, "doc1", ".b[0].a", 3) == testtools.resp_conversion(r, [8], 8)
    assert _numpowby(r, "doc1", "b[1].a", 2) == testtools.resp_conversion(r, [25.0], 25.0)
    # A match that is no number, or no match at all, is an error under RESP2 only
    if testtools.get_protocol_version(r) == 2:
        for path in (".a", ".nowhere"):
            with pytest.raises(
                redis.ResponseError, match="does not exist or does not contains a number"
            ):
                _numpowby(r, "doc1", path, 2)
    else:
        assert _numpowby(r, "doc1", ".a", 2) == [None]
        assert _numpowby(r, "doc1", ".nowhere", 2) == []


@pytest.mark.supported_server_versions(min_redis_ver="7")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby_errors(r: ClientType):
    r.json().set("doc1", "$", {"neg": -8.0, "zero": 0, "f": 2.5, "i": 2})

    for path, exponent in (("$.neg", "0.5"), ("$.zero", "-0.5"), ("$.f", "10000")):
        with pytest.raises(redis.ResponseError, match="result is not a number"):
            _numpowby(r, "doc1", path, exponent)
    for exponent in ('"2"', "true", "null", "[1]"):
        with pytest.raises(redis.ResponseError, match="bad input number"):
            _numpowby(r, "doc1", "$.i", exponent)
    with pytest.raises(redis.ResponseError, match="expected value at line 1 column 1"):
        _numpowby(r, "doc1", "$.i", "x")
    with pytest.raises(redis.ResponseError, match="number out of range at line 1 column 5"):
        _numpowby(r, "doc1", "$.i", "1e400")
    assert r.json().get("doc1", "$") == [{"neg": -8.0, "zero": 0, "f": 2.5, "i": 2}]


@pytest.mark.supported_server_versions(min_redis_ver="8.8")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby_integer_overflow(r: ClientType):
    doc = {"a": 2, "b": 3, "c": 1}
    r.json().set("doc1", "$", doc)

    for path, exponent in (("$.a", 63), ("$.a", -1), ("$.c", -1), ("$.c", 4294967296)):
        with pytest.raises(redis.ResponseError, match="numeric overflow"):
            _numpowby(r, "doc1", path, exponent)
    assert r.json().get("doc1", "$") == [doc]
    # The matches before the one that overflows are written all the same
    with pytest.raises(redis.ResponseError, match="numeric overflow"):
        _numpowby(r, "doc1", "$.*", 62)
    assert r.json().get("doc1", "$") == [{"a": 2**62, "b": 3, "c": 1}]

    with pytest.raises(redis.ResponseError, match="wrong number of arguments"):
        _numpowby(r, "doc1", "$.b", 2, "extra")


@pytest.mark.supported_server_versions(min_redis_ver="7", max_redis_ver="8.6")
@pytest.mark.unsupported_server_types("dragonfly", "valkey", "kividb")
def test_numpowby_integer_wraps(r: ClientType):
    r.json().set("doc1", "$", {"a": 2, "b": 3, "c": 9223372036854775807, "d": 0})

    assert _numpowby(r, "doc1", "$.a", 63) == [-(2**63)]
    assert _numpowby(r, "doc1", "$.b", 40) == [-6289078614652622815]
    assert _numpowby(r, "doc1", "$.c", 2) == [1]
    # The exponent is truncated to 32 bits
    r.json().set("doc1", "$.a", 2)
    assert _numpowby(r, "doc1", "$.a", 4294967297) == [2]
    assert _numpowby(r, "doc1", "$.a", -1) == [0]
    assert _numpowby(r, "doc1", "$.d", -1) == [0]


@testtools.run_test_if_redispy_ver("gte", "4.6")
@pytest.mark.supported_server_versions(min_redis_ver="7.1")
def test_json_merge(r: ClientType):
    # Test with root path $
    assert r.json().set("person_data", "$", {"person1": {"personal_data": {"name": "John"}}})
    assert r.json().merge(
        "person_data", "$", {"person1": {"personal_data": {"hobbies": "reading"}}}
    )
    assert r.json().get("person_data") == {
        "person1": {"personal_data": {"name": "John", "hobbies": "reading"}}
    }

    # Test with root path path $.person1.personal_data
    assert r.json().merge("person_data", "$.person1.personal_data", {"country": "Israel"})
    assert r.json().get("person_data") == {
        "person1": {"personal_data": {"name": "John", "hobbies": "reading", "country": "Israel"}}
    }

    # Test with null value to delete a value
    assert r.json().merge("person_data", "$.person1.personal_data", {"name": None})
    assert r.json().get("person_data") == {
        "person1": {"personal_data": {"country": "Israel", "hobbies": "reading"}}
    }


@testtools.run_test_if_redispy_ver("gte", "4.6")
@pytest.mark.supported_server_versions(min_redis_ver="7.1")
def test_mset(r: ClientType):
    r.json().mset([("1", Path.root_path(), 1), ("2", Path.root_path(), 2)])

    assert r.json().mget(["1"], Path.root_path()) == [1]
    assert r.json().mget(["1", "2"], Path.root_path()) == [1, 2]
