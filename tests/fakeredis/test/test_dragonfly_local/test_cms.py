"""The CMS tests of fakeredis-py, run against dragonfly too.

fakeredis-py marks all of `test_stack/test_cms.py` unsupported on dragonfly because dragonfly words
one CMS.MERGE error differently than RedisBloom. The tests are taken from there without that
module mark, and `test_cms_merge` is repeated here with the assertion that differs.
"""

import pytest
import redis
import valkey

from fakeredis._typing import ClientType
from test.test_stack import test_cms as upstream

test_cms_type = upstream.test_cms_type
test_cms_create = upstream.test_cms_create
test_cms_incrby = upstream.test_cms_incrby
test_cms_info = upstream.test_cms_info
test_cms_merge_fail = upstream.test_cms_merge_fail

RESPONSE_ERRORS = (redis.ResponseError, valkey.ResponseError)


def test_cms_merge(r: ClientType):
    assert r.cms().initbydim("cmsDim", 100, 5)
    assert r.cms().initbydim("cms2", 100, 5)

    assert r.cms().incrby("cmsDim", ["foo"], [3]) == [3]
    assert r.cms().incrby("cms2", ["foo", "bar"], [4, 1]) == [4, 1]
    assert r.cms().merge("cmsDim", 1, ["cms2"])
    assert r.cms().query("cmsDim", "foo", "bar") == [4, 1]

    with pytest.raises(RESPONSE_ERRORS, match="CMS: key does not exist"):
        r.cms().merge("noexist", 1, ["cms2"])

    # Dragonfly words a key count of 0 its own way; fakeredis replies as RedisBloom does.
    with pytest.raises(
        RESPONSE_ERRORS, match="^CMS: (Number of keys must be positive|wrong number of keys)$"
    ):
        r.cms().merge("cms2", 0, ["cmsDim"])

    with pytest.raises(RESPONSE_ERRORS, match="wrong number of arguments for '.*' command"):
        r.cms().merge("cms2", 1, [])

    with pytest.raises(RESPONSE_ERRORS, match="CMS: wrong number of keys/weights"):
        r.cms().merge("cmsDim", 1, ["cms2", "cms1"], [4, 3])

    with pytest.raises(RESPONSE_ERRORS, match="CMS: key does not exist"):
        r.cms().merge("cmsDim", 2, ["cms2", "noexist"], [4, 3])
