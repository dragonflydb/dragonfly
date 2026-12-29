"""Skips for fakeredis-py tests that dragonfly main no longer agrees with.

The tests under `test/` are copied verbatim from fakeredis-py, which emulates the behavior of the
latest dragonfly *release*. When dragonfly main changes a behavior (usually to match Redis) before
fakeredis catches up, the real-server variant of the test fails while the fakeredis variant still
passes. Such variants are listed here instead of being edited in the copied files, so that the
next fakeredis update can drop the entries it fixes.

Only the listed real-server parameter ids are skipped, and only when the real server is dragonfly;
the fakeredis variants keep running. An entry without parameter ids skips a differential
hypothesis machine, which has no fakeredis variant, as a whole.

Run with `-p no:dragonfly_skips` to run the listed variants too, e.g. to find the entries a
fakeredis update made obsolete. An entry whose test no longer exists fails the run.
"""

import pytest

_RESP3_NULL = (
    "dragonfly now replies with RESP3 nil for a null array and with a map for XREAD (#8085); "
    "fakeredis still emulates the RESP2-style replies under RESP3"
)
_MULTI = (
    "dragonfly now keeps a transaction open after a refused command and aborts its EXEC, as Redis "
    "does; fakeredis still emulates ending the transaction"
)
_EXPIRY = "dragonfly now caps absolute expiry times beyond its horizon and words option conflicts as Redis does"
_MPOP_COUNT = "dragonfly now rejects a non-positive LMPOP/ZMPOP COUNT, as Redis does"
_GEOSEARCH = "dragonfly now sorts GEOSEARCH ... COUNT results ascending, as Redis does"
_HPERSIST = "dragonfly does not implement HPERSIST, which fakeredis accepts in dragonfly mode"
_SORT = (
    "dragonfly now returns nil for a SORT GET pattern without '*' and reads a hash field for "
    "'->field' (#8900), as Redis does"
)
_SHARD_CHANNELS = (
    "dragonfly now keeps shard channels apart from regular channels and serves PUBSUB "
    "SHARDCHANNELS and SHARDNUMSUB outside cluster mode (#8906), as Redis does"
)
_ZSET_REPLIES = (
    "dragonfly now replies to ZPOPMIN/ZPOPMAX without COUNT with a flat pair in both protocols, "
    "and to ZUNION/ZINTER WITHSCORES with pairs under RESP3 (#8841, #8861), as Redis does"
)
_FLOAT_INCR = (
    "dragonfly now replies to INCRBYFLOAT/HINCRBYFLOAT with a bulk string, also to Lua (#8861), "
    "as Redis does"
)
_SMOVE = (
    "dragonfly now replies 0 to SMOVE from a missing source without checking the destination "
    "(#8875), as Redis does"
)

_GROUP_LAG = (
    "dragonfly now excludes trimmed entries from the consumer group lag and forgets entries-read on "
    "XGROUP SETID without ENTRIESREAD (#9036), as Redis does"
)

_JSON_RESP3 = (
    "dragonfly now answers a JSON legacy path with the bare value and wraps the whole JSON.TYPE "
    "reply in one array under RESP3 (#8845), as Redis does"
)

_RESP2 = ("Strict2",)
_RESP3 = ("Strict3",)
_BOTH = ("Strict2", "Strict3")
_ASYNC_RESP3 = ("real_resp3",)

# test node id (without parameters) -> (real-server parameter ids to skip, reason).
# Parameter ids of None skip an unparametrized test (a hypothesis machine) altogether.
DIVERGENCES: dict[str, tuple[tuple[str, ...] | None, str]] = {
    "test/test_async/test_asyncredis.py::test_async_xread": (_ASYNC_RESP3, _RESP3_NULL),
    "test/test_async/test_blocking.py::test_blocking_timeout": (_ASYNC_RESP3, _RESP3_NULL),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_xinfo_stream_reports_the_entries_of_an_empty_stream_as_a_null_array": (
        _RESP3,
        _RESP3_NULL,
    ),
    "test/test_mixins/test_list_commands.py::test_blocking_operations_when_empty": (
        _RESP3,
        _RESP3_NULL,
    ),
    "test/test_mixins/test_list_commands.py::test_blpop_transaction": (_RESP3, _RESP3_NULL),
    "test/test_mixins/test_streams_commands.py::test_xinfo_stream_redis7": (_RESP3, _RESP3_NULL),
    "test/test_mixins/test_streams_commands.py::test_xread": (_RESP3, _RESP3_NULL),
    "test/test_mixins/test_streams_commands.py::test_xread_blocking": (_RESP3, _RESP3_NULL),
    "test/test_mixins/test_streams_commands.py::test_xreadgroup": (_RESP3, _RESP3_NULL),
    "test/test_mixins/test_streams_commands.py::test_xreadgroup_pel_read": (_RESP3, _RESP3_NULL),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_watch_inside_multi_ends_the_transaction": (
        _BOTH,
        _MULTI,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_a_command_that_cannot_be_queued_ends_the_transaction": (
        _BOTH,
        _MULTI,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_an_unknown_command_leaves_the_transaction_alone": (
        _BOTH,
        _MULTI,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_a_stopped_transaction_keeps_its_queue_for_the_next_multi": (
        _BOTH,
        _MULTI,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_discard_throws_the_kept_queue_away": (
        _BOTH,
        _MULTI,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_absolute_expiry_beyond_horizon_is_rejected": (
        _BOTH,
        _EXPIRY,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_expire_accepts_nx_with_gt_or_lt": (
        _BOTH,
        _EXPIRY,
    ),
    "test/test_mixins/test_list_commands.py::test_lmpop_count_not_positive": (_BOTH, _MPOP_COUNT),
    "test/test_mixins/test_sortedset_commands.py::test_zmpop_count_not_positive": (
        _BOTH,
        _MPOP_COUNT,
    ),
    "test/test_mixins/test_geo_commands.py::test_geosearch": (_BOTH, _GEOSEARCH),
    "test/test_mixins/test_generic_commands.py::test_sort_with_by_and_get_option": (_BOTH, _SORT),
    "test/test_mixins/test_generic_commands.py::test_sort_with_hash": (_BOTH, _SORT),
    "test/test_dragonfly/test_dragonfly_divergences.py::test_sort_has_no_hash_field_patterns": (
        _BOTH,
        _SORT,
    ),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_sort_get_pattern_without_star_is_a_literal_key": (_BOTH, _SORT),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_pubsub_shard_introspection_needs_cluster_mode": (_BOTH, _SHARD_CHANNELS),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_sunsubscribe_is_confirmed_as_unsubscribe": (_BOTH, _SHARD_CHANNELS),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_shard_and_plain_channels_share_one_namespace": (_BOTH, _SHARD_CHANNELS),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_zpopmin_returns_an_array_of_pairs_under_resp3": (_RESP3, _ZSET_REPLIES),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_zunion_and_zinter_keep_the_flat_withscores_shape": (_RESP3, _ZSET_REPLIES),
    "test/test_dragonfly/test_dragonfly_divergences.py::"
    "test_smove_checks_the_destination_type_even_when_the_source_is_missing": (_BOTH, _SMOVE),
    "test/test_dragonfly/test_scripting_dragonfly.py::test_eval_incrbyfloat_returns_a_number": (
        _BOTH,
        _FLOAT_INCR,
    ),
    "test/test_dragonfly/test_scripting_dragonfly.py::test_incrbyfloat_replies_with_a_double": (
        _RESP3,
        _FLOAT_INCR,
    ),
    "test/test_dragonfly/test_scripting_dragonfly.py::test_hincrbyfloat_replies_with_a_double": (
        _RESP3,
        _FLOAT_INCR,
    ),
    "test/test_mixins/test_stream_groups.py::test_xgroup_setid_entries_read": (_BOTH, _GROUP_LAG),
    "test/test_mixins/test_stream_groups.py::test_xinfo_groups_lag_with_deleted_entries": (
        _BOTH,
        _GROUP_LAG,
    ),
    "test/test_mixins/test_stream_groups.py::test_xinfo_groups_lag_after_trimming_past_the_group": (
        _BOTH,
        _GROUP_LAG,
    ),
    "test/test_stack/test_json.py::test_jsonstrlen": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_toggle": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_strappend": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_type": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_objlen": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_objkeys": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_numincrby": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json.py::test_nummultby": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrlen": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrappend": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrindex": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrinsert": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrpop": (_RESP3, _JSON_RESP3),
    "test/test_stack/test_json_arr_commands.py::test_arrtrim": (_RESP3, _JSON_RESP3),
    # test_dragonfly_local/test_hypothesis_zset.py runs this machine with a COUNT on every pop.
    "test/test_hypothesis/test_zset.py::test_zset": (None, _ZSET_REPLIES),
    # test_dragonfly_local/test_hypothesis_hash.py runs this machine without HPERSIST.
    "test/test_hypothesis/test_hash.py::test_hash": (None, _HPERSIST),
}

_DIVERGENCE = pytest.StashKey[str]()


def _stale_entries(config: pytest.Config, items: list[pytest.Item]) -> list[str]:
    """The entries whose test file or test function no longer exists."""
    modules = {
        item.nodeid.split("::", 1)[0]: item.module
        for item in items
        if isinstance(item, pytest.Function)
    }
    stale = []
    for node_id in DIVERGENCES:
        path, _, name = node_id.partition("::")
        if not (config.rootpath / path).is_file():
            stale.append(node_id)
        elif path in modules and not hasattr(modules[path], name):
            stale.append(node_id)
    return stale


# Run before `-k`/`-m` deselect anything, so that the stale check sees every collected module.
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    stale = _stale_entries(config, items)
    if stale:
        raise pytest.UsageError(
            "dragonfly_skips.py lists tests that no longer exist: " + ", ".join(stale)
        )
    for item in items:
        entry = DIVERGENCES.get(item.nodeid.split("[", 1)[0])
        if entry is None:
            continue
        param_ids, reason = entry
        callspec = getattr(item, "callspec", None)

        # The id joins the ids of all the test's parameters, e.g. "Strict2-SHARDCHANNELS".
        if param_ids is None or (
            callspec is not None and any(part in param_ids for part in callspec.id.split("-"))
        ):
            item.stash[_DIVERGENCE] = reason


@pytest.fixture(autouse=True)
def _skip_dragonfly_divergence(request: pytest.FixtureRequest) -> None:
    # The divergences are dragonfly's own, so the variants still run against Redis or Valkey.
    reason = request.node.stash.get(_DIVERGENCE, None)
    if reason is None:
        return
    if request.getfixturevalue("real_server_details").server_type == "dragonfly":
        pytest.skip(f"fakeredis diverges from dragonfly main: {reason}")
