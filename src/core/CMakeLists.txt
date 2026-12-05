find_library(LIB_PCRE2 NAMES pcre2-8)
if(LIB_PCRE2)
  set(PCRE2_LIB ${LIB_PCRE2})
else()
  message(STATUS "pcre2-8 not found. Building without PCRE2 support.")
  set(PCRE2_LIB "")
endif()

find_library(LIB_RE2 NAMES re2)
if(LIB_RE2)
  set(RE2_LIB ${LIB_RE2})
else()
  message(STATUS "re2 not found. Building without RE2 support.")
  set(RE2_LIB "")
endif()

if (WITH_SEARCH)
  add_subdirectory(search)
else()
  add_library(dfly_search_core INTERFACE)
endif()

add_subdirectory(json)
add_subdirectory(page_usage)

add_library(dfly_core allocation_tracker.cc bloom.cc topk.cc compact_object.cc cms.cc cuckoo.cc dense_set.cc
    dragonfly_core.cc extent_tree.cc lua_internals.cc
    interpreter.cc glob_matcher.cc memory_accounting.cc mi_memory_resource.cc qlist.cc dict_builder.cc sds_utils.cc
    segment_allocator.cc score_map.cc small_string.cc sorted_map.cc stream_node.cc task_queue.cc
    tx_queue.cc string_set.cc string_map.cc tiering_types.cc top_keys.cc
    detail/bitpacking.cc detail/listpack_wrap.cc detail/listpack.cc
    oah_entry.cc oah_map.cc oah_pair.cc oah_ptr.cc oah_set.cc oah_table.cc)

# Lua installs only its public headers, so the internal ones come from its source tree.
set_source_files_properties(lua_internals.cc PROPERTIES INCLUDE_DIRECTORIES ${THIRD_PARTY_DIR}/lua)

cxx_link(dfly_core base dfly_search_core dfly_page_usage fibers2 jsonpath
    absl::flat_hash_map absl::str_format absl::random_random redis_lib
    TRDP::lua lua_modules
    OpenSSL::Crypto dfly_common TRDP::zstd TRDP::hdr_histogram)

add_executable(dash_bench dash_bench.cc)
cxx_link(dash_bench dfly_core redis_test_lib)

helio_cxx_test(dfly_core_test dfly_core TRDP::fast_float ${PCRE2_LIB} ${RE2_LIB} LABELS DFLY)
helio_cxx_test(compact_object_test dfly_core LABELS DFLY)
helio_cxx_test(extent_tree_test dfly_core LABELS DFLY)
helio_cxx_test(dash_test dfly_core file redis_test_lib DATA testdata/ids.txt.zst LABELS DFLY)
helio_cxx_test(interpreter_test dfly_core LABELS DFLY)

helio_cxx_test(string_set_test dfly_core LABELS DFLY)
helio_cxx_test(string_map_test dfly_core LABELS DFLY)
helio_cxx_test(simd_op_test dfly_core LABELS DFLY)
helio_cxx_test(oah_set_test dfly_core LABELS DFLY)
helio_cxx_test(oah_map_test dfly_core LABELS DFLY)
helio_cxx_test(shorts_table_test dfly_core LABELS DFLY)
helio_cxx_test(sorted_map_test dfly_core redis_test_lib LABELS DFLY)
helio_cxx_test(bptree_set_test dfly_core LABELS DFLY)
helio_cxx_test(linear_search_map_test dfly_core LABELS DFLY)
helio_cxx_test(score_map_test dfly_core LABELS DFLY)
helio_cxx_test(flatbuffers_test dfly_core TRDP::flatbuffers LABELS DFLY)
helio_cxx_test(bloom_test dfly_core LABELS DFLY)
helio_cxx_test(allocation_tracker_test dfly_core absl::random_random LABELS DFLY)
helio_cxx_test(qlist_test dfly_core DATA testdata/list.txt.zst LABELS DFLY)
helio_cxx_test(listpack_test dfly_core redis_lib LABELS DFLY)
helio_cxx_test(zstd_test dfly_core TRDP::zstd LABELS DFLY)
helio_cxx_test(dict_builder_test dfly_core LABELS DFLY)
helio_cxx_test(top_keys_test dfly_core LABELS DFLY)
helio_cxx_test(topk_test dfly_core LABELS DFLY)
helio_cxx_test(sharded_hash_map_test dfly_core LABELS DFLY)
helio_cxx_test(page_usage_stats_test dfly_core LABELS DFLY)
helio_cxx_test(cms_test dfly_core LABELS DFLY)
helio_cxx_test(cuckoo_filter_test dfly_core LABELS DFLY)
helio_cxx_test(memory_test TRDP::mimalloc2 absl::flat_hash_set LABELS DFLY)

if(LIB_PCRE2)
  target_compile_definitions(dfly_core_test PRIVATE USE_PCRE2=1)
  # target_compile_definitions(dfly_core PUBLIC USE_PCRE2=1)
endif()

if(LIB_RE2)
  target_compile_definitions(dfly_core_test PRIVATE USE_RE2)
endif()
