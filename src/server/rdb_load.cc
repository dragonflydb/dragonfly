// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/rdb_load.h"

#include "absl/strings/escaping.h"
#include "server/common.h"
#include "server/search/global_hnsw_index.h"
#include "server/tiered_storage.h"
#include "strings/human_readable.h"

extern "C" {
#include "redis/intset.h"
#include "redis/listpack.h"
#include "redis/lzfP.h" /* LZF compression library */
#include "redis/stream.h"
#include "redis/util.h"
#include "redis/ziplist.h"
#include "redis/zmalloc.h"
}
#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_set.h>
#include <absl/numeric/bits.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <bit>
#include <cmath>
#include <cstring>

#include "base/endian.h"
#include "base/flags.h"
#include "base/logging.h"
#include "core/bloom.h"
#include "core/cms.h"
#include "core/cuckoo.h"
#include "core/detail/listpack_wrap.h"
#include "core/json/json_object.h"
#include "core/oah_map.h"
#include "core/oah_set.h"
#include "core/qlist.h"
#include "core/sorted_map.h"
#include "core/string_map.h"
#include "core/string_set.h"
#include "core/topk.h"
#include "server/cluster/cluster_config.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/family_utils.h"
#include "server/hset_family.h"
#include "server/journal/executor.h"
#include "server/journal/serializer.h"
#include "server/main_service.h"
#include "server/namespaces.h"
#include "server/rdb_extensions.h"
#include "server/script_mgr.h"
#include "server/search/doc_index.h"
#include "server/search/global_hnsw_index.h"
#include "server/serializer_commons.h"
#include "server/server_state.h"
#include "server/set_family.h"
#include "server/stream_family.h"
#include "server/transaction.h"
#include "server/zset_family.h"
#include "strings/human_readable.h"

ABSL_DECLARE_FLAG(int32_t, list_max_listpack_size);
ABSL_DECLARE_FLAG(int32_t, list_compress_depth);
ABSL_DECLARE_FLAG(uint32_t, dbnum);
ABSL_DECLARE_FLAG(bool, aof);
ABSL_FLAG(bool, deserialize_hnsw_index, false, "Deserialize HNSW vector index graph structure");
ABSL_FLAG(bool, rdb_load_dry_run, false, "Dry run RDB load without applying changes");
ABSL_FLAG(bool, rdb_ignore_expiry, false, "Ignore Key Expiry when loding from RDB snapshot");

namespace dfly {

using namespace std;
using base::IoBuf;
using nonstd::make_unexpected;
using namespace util;
using absl::GetFlag;
using rdb::errc;
using namespace tiering::literals;

namespace {

// The AOF base keeps keys past their deadline: the log deletes them where they expired.
bool KeepExpired() {
  return GetFlag(FLAGS_aof) && ServerState::tlocal()->gstate() == GlobalState::LOADING;
}

int64_t LpGetIntegerIfValid(unsigned char* ele, int* valid) {
  int64_t v = 0;
  *valid = lpGetInteger(ele, &v);
  return v;
}

// Returns 1 if the stream listpack entries structure is valid, 0 otherwise.
// Beyond the structural listpack check, it verifies the stream master entry and every
// record are internally consistent - in particular that the declared field and record
// counts match the entries actually present - so that later stream iteration cannot walk
// past the listpack end. Mirrors upstream streamValidateListpackIntegrity. The semantic
// walk runs regardless of `deep`: on a no-auth deployment an attacker can point the server
// at a hostile master via REPLICAOF, so the replication load path is not trusted either.
int StreamValidateListpackIntegrity(unsigned char* lp, size_t size, int deep) {
  int valid_record;
  unsigned char *p, *next;

  if (!lpValidateIntegrity(lp, size, deep, NULL, NULL))
    return 0;

  next = p = lpValidateFirst(lp);
  if (!lpValidateNext(lp, &next, size))
    return 0;
  if (!p)
    return 0;

  // Master entry header: valid-count, deleted-count, num-master-fields.
  int64_t entry_count = LpGetIntegerIfValid(p, &valid_record);
  if (!valid_record)
    return 0;
  p = next;
  if (!lpValidateNext(lp, &next, size))
    return 0;

  int64_t deleted_count = LpGetIntegerIfValid(p, &valid_record);
  if (!valid_record)
    return 0;
  p = next;
  if (!lpValidateNext(lp, &next, size))
    return 0;

  int64_t master_fields = LpGetIntegerIfValid(p, &valid_record);
  if (!valid_record)
    return 0;
  p = next;
  if (!lpValidateNext(lp, &next, size))
    return 0;

  if (entry_count < 0 || deleted_count < 0 || master_fields < 0)
    return 0;

  // The master field names.
  for (int64_t i = 0; i < master_fields; i++) {
    p = next;
    if (!lpValidateNext(lp, &next, size))
      return 0;
  }

  // The zero terminator that closes the master entry.
  int64_t zero = LpGetIntegerIfValid(p, &valid_record);
  if (!valid_record || zero != 0)
    return 0;
  p = next;
  if (!lpValidateNext(lp, &next, size))
    return 0;

  // Records. Their number is bounded by the declared valid + deleted counts, and each
  // record's trailing lp-count must match the entries it spans. Both counts are already
  // non-negative, so the total is summed in uint64_t: a signed sum could overflow to a
  // negative value (undefined behavior) and skip the loop, bypassing validation.
  uint64_t actual_deleted = 0;
  uint64_t records = static_cast<uint64_t>(entry_count) + static_cast<uint64_t>(deleted_count);
  while (records-- > 0) {
    if (!p)
      return 0;

    int64_t fields = master_fields, extra_fields = 3;
    int64_t flags = LpGetIntegerIfValid(p, &valid_record);
    if (!valid_record)
      return 0;
    if (flags & STREAM_ITEM_FLAG_DELETED)
      ++actual_deleted;
    p = next;
    if (!lpValidateNext(lp, &next, size))
      return 0;

    // The two entry-id deltas (ms, seq) relative to the master id.
    LpGetIntegerIfValid(p, &valid_record);
    if (!valid_record)
      return 0;
    p = next;
    if (!lpValidateNext(lp, &next, size))
      return 0;
    LpGetIntegerIfValid(p, &valid_record);
    if (!valid_record)
      return 0;
    p = next;
    if (!lpValidateNext(lp, &next, size))
      return 0;

    if (!(flags & STREAM_ITEM_FLAG_SAMEFIELDS)) {
      fields = LpGetIntegerIfValid(p, &valid_record);
      if (!valid_record || fields < 0)
        return 0;
      p = next;
      if (!lpValidateNext(lp, &next, size))
        return 0;

      // Per-record field names.
      for (int64_t i = 0; i < fields; i++) {
        p = next;
        if (!lpValidateNext(lp, &next, size))
          return 0;
      }
      extra_fields += fields + 1;
    }

    // The field values.
    for (int64_t i = 0; i < fields; i++) {
      p = next;
      if (!lpValidateNext(lp, &next, size))
        return 0;
    }

    int64_t lp_count = LpGetIntegerIfValid(p, &valid_record);
    if (!valid_record || lp_count != fields + extra_fields)
      return 0;
    p = next;
    if (!lpValidateNext(lp, &next, size))
      return 0;
  }

  if (actual_deleted != static_cast<uint64_t>(deleted_count))
    return 0;

  // The walk must consume the whole listpack: p must be the final (EOF) byte. Rejects an
  // early EOF with trailing bytes, which a non-deep load accepts and later reverse iteration
  // (lpLast/lpPrev) would then read out of bounds.
  if (next || p != lp + size - 1)
    return 0;

  return 1;
}

// Maximum length of each LoadTrace segment.
//
// Note kMaxBlobLen must be a multiple of 6 to avoid truncating elements
// containing 2 or 3 items.
constexpr size_t kMaxBlobLen = 4092;

inline auto Unexpected(errc ev) {
  return make_unexpected(RdbError(ev));
}

const error_code kOk;

using Error = RdbLoaderBase::Error;

// A failure being built: `return Fail(errc::x) << "context " << v;`. Converts to Error and
// Result<T>. Built from an existing Error, it adds a frame instead of starting a new trace.
class Fail {
 public:
  Fail(errc ev, std::source_location loc = std::source_location::current())
      : err_{RdbError(ev), {}, loc} {
  }
  Fail(std::error_code ec, std::source_location loc = std::source_location::current())
      : err_{ec, {}, loc} {
  }
  Fail(Error err, std::source_location loc = std::source_location::current())
      : err_{std::move(err)} {
    err_.trace.push_back({loc, {}});
  }

  template <typename V> Fail&& operator<<(const V& v) && {
    absl::StrAppend(&err_.trace.back().ctx, v);
    return std::move(*this);
  }

  operator Error() && {
    return std::move(err_);
  }
  template <typename T> operator RdbLoaderBase::Result<T>() && {
    return make_unexpected(std::move(err_));
  }

 private:
  Error err_;
};

std::string EofCtx(size_t got, size_t want, size_t offset) {
  return absl::StrCat("EOF: got ", got, "/", want, " bytes at offset ", offset);
}

// Like RETURN_ON_ERR / SET_OR_RETURN, but record the current frame. Context can be streamed:
// `RDB_TRY(ReadStringObj(&v)) << "node " << i;` (only evaluated on failure).
#define RDB_TRY(expr)            \
  if (auto __e = (expr); !__e) { \
  } else                         \
    return Fail(std::move(__e))

#define RDB_TRY_SET(expr, dest) \
  if (auto __r = (expr); __r)   \
    dest = std::move(*__r);     \
  else                          \
    return Fail(std::move(__r).error())

/* callback for ziplistValidateIntegrity.
 * The ziplist element pointed by 'p' will be converted and stored into listpack. */
int ziplistEntryConvertAndValidate(unsigned char* p, unsigned int head_count, void* userdata) {
  unsigned char* str;
  unsigned int slen;
  long long vll;
  unsigned char** lp = (unsigned char**)userdata;

  if (!ziplistGet(p, &str, &slen, &vll))
    return 0;

  if (str)
    *lp = lpAppend(*lp, (unsigned char*)str, slen);
  else
    *lp = lpAppendInteger(*lp, vll);

  return 1;
}
string ModuleTypeName(uint64_t module_id) {
  static const char ModuleNameSet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
      "abcdefghijklmnopqrstuvwxyz"
      "0123456789-_";

  char name[10];

  name[9] = '\0';
  char* p = name + 8;
  module_id >>= 10;
  for (int j = 0; j < 9; j++) {
    *p-- = ModuleNameSet[module_id & 63];
    module_id >>= 6;
  }

  return string{name};
}

bool RdbTypeAllowedEmpty(int type) {
  return type == RDB_TYPE_STRING || type == RDB_TYPE_JSON || type == RDB_TYPE_SBF ||
         type == RDB_TYPE_STREAM_LISTPACKS || type == RDB_TYPE_SET_WITH_EXPIRY ||
         type == RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED ||
         type == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS || type == RDB_TYPE_SBF2 ||
         type == RDB_TYPE_CMS || type == RDB_TYPE_TOPK || type == RDB_TYPE_CUCKOO;
}

DbSlice& GetCurrentDbSlice() {
  return namespaces->GetDefaultNamespace().GetCurrentDbSlice();
}

}  // namespace

class RdbLoaderBase::OpaqueObjLoader {
 public:
  OpaqueObjLoader(int rdb_type, PrimeValue* pv, LoadConfig config)
      : rdb_type_(rdb_type), pv_(pv), config_(config) {
  }

  void operator()(long long val) {
    // A JSON document with an int32 root is saved as an integer-encoded string.
    if (rdb_type_ == RDB_TYPE_JSON) {
      HandleBlob(absl::StrCat(val));
      return;
    }
    pv_->SetInt(val);
  }

  void operator()(const base::PODArray<char>& str);
  void operator()(const LzfString& lzfstr);
  void operator()(const unique_ptr<LoadTrace>& ptr);
  void operator()(const RdbSBF& src);
  void operator()(const RdbCMS& src);
  void operator()(const RdbTOPK& src);
  void operator()(const RdbCuckoo& src);

  std::error_code ec() const {
    return ec_;
  }

 private:
  using ScratchBuf = base::PODArray<char>;

  void CreateSet(const LoadTrace* ltrace);
  void CreateHMap(const LoadTrace* ltrace);
  void CreateList(const LoadTrace* ltrace);
  void CreateZSet(const LoadTrace* ltrace);
  void CreateStream(const LoadTrace* ltrace);

  void HandleBlob(string_view blob);

  string_view ToSV(const RdbVariant& obj, ScratchBuf* buf);

  // Returns whether pv_ has the given object type and encoding. If not ec_
  // is set to the error.
  bool EnsureObjEncoding(CompactObjType type, unsigned encoding);

  template <typename F> static void Iterate(const LoadTrace& ltrace, F&& f) {
    for (const auto& blob : ltrace.arr) {
      if (!f(blob)) {
        return;
      }
    }
  }

  std::error_code ec_;
  int rdb_type_;
  ScratchBuf buf1_, buf2_, buf3_;
  PrimeValue* pv_;
  LoadConfig config_;
};

RdbLoaderBase::RdbLoaderBase() : origin_mem_buf_{16_KB} {
  mem_buf_ = &origin_mem_buf_;
}

RdbLoaderBase::~RdbLoaderBase() {
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const base::PODArray<char>& str) {
  string_view sv(str.data(), str.size());
  HandleBlob(sv);
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const LzfString& lzfstr) {
  string tmp(lzfstr.uncompressed_len, '\0');
  if (lzf_decompress(lzfstr.compressed_blob.data(), lzfstr.compressed_blob.size(), tmp.data(),
                     tmp.size()) == 0) {
    LOG(ERROR) << "Invalid LZF compressed string";
    ec_ = RdbError(errc::rdb_file_corrupted);
    return;
  }
  HandleBlob(tmp);
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const unique_ptr<LoadTrace>& ptr) {
  switch (rdb_type_) {
    case RDB_TYPE_SET:
    case RDB_TYPE_SET_WITH_EXPIRY:
      CreateSet(ptr.get());
      break;
    case RDB_TYPE_HASH:
    case RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED:
    case RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS:
      CreateHMap(ptr.get());
      break;
    case RDB_TYPE_LIST_QUICKLIST:
    case RDB_TYPE_LIST_QUICKLIST_2:
      CreateList(ptr.get());
      break;
    case RDB_TYPE_ZSET:
    case RDB_TYPE_ZSET_2:
      CreateZSet(ptr.get());
      break;
    case RDB_TYPE_STREAM_LISTPACKS:
    case RDB_TYPE_STREAM_LISTPACKS_2:
    case RDB_TYPE_STREAM_LISTPACKS_3:
      CreateStream(ptr.get());
      break;
    default:
      LOG(FATAL) << "Unsupported rdb type " << rdb_type_;
  }
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const RdbSBF& src) {
  SBF* sbf = config_.append ? pv_->GetSBF()
                            : CompactObj::AllocateMR<SBF>(
                                  src.grow_factor, src.fp_prob, src.max_capacity, src.prev_size,
                                  src.current_size, CompactObj::memory_resource());
  for (unsigned i = 0; i < src.filters.size(); ++i) {
    const auto& blob = src.filters[i].blob;
    auto* ptr = sbf->AllocateFilter(blob.size(), src.filters[i].hash_cnt);
    memcpy(ptr, blob.data(), blob.size());
  }

  // new obj
  if (!config_.append)
    pv_->SetSBF(sbf);
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const RdbTOPK& src) {
  TOPK* topk = CompactObj::AllocateMR<TOPK>(CompactObj::memory_resource(), src.k, src.width,
                                            src.depth, src.decay);

  TOPK::SerializedData data;
  data.k = src.k;
  data.width = src.width;
  data.depth = src.depth;
  data.decay = src.decay;

  // Convert heap items from pairs to TopKItem structs
  for (const auto& [item_str, count] : src.heap_items) {
    data.heap_items.push_back({count, item_str});
  }

  // Convert counter data
  if (!src.counters_buffer.empty()) {
    const size_t sz = src.counters_buffer.size();
    DCHECK_EQ(sz % sizeof(uint32_t), 0u);
    const size_t counter_count = sz / sizeof(uint32_t);
    data.counters.resize(counter_count);
    const uint8_t* bytes = reinterpret_cast<const uint8_t*>(src.counters_buffer.data());

    for (size_t i = 0; i < counter_count; ++i) {
      data.counters[i] = absl::little_endian::Load32(bytes + (i * sizeof(uint32_t)));
    }
  }

  topk->Deserialize(data);
  pv_->SetTOPK(topk);
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const RdbCMS& src) {
  CMS* cms = CompactObj::AllocateMR<CMS>(src.width, src.depth, CompactObj::memory_resource());
  DCHECK_EQ(src.counters.size(), cms->NumCounters());
  cms->Load(src.total_incr_count, src.counters.data());
  pv_->SetCMS(cms);
}

void RdbLoaderBase::OpaqueObjLoader::operator()(const RdbCuckoo& src) {
  if (config_.append) {
    CuckooFilter* cf = pv_->GetCuckooFilter();
    DCHECK(cf);
    for (const std::string& blob : src.filters)
      cf->AppendFilter(blob);
    return;
  }
  CuckooFilter* cf =
      CompactObj::AllocateMR<CuckooFilter>(CuckooFilterOptions{}, CompactObj::memory_resource());
  cf->Deserialize({src.slots_per_bucket, src.max_iterations, src.expansion, src.num_buckets,
                   src.num_items, src.num_deletes, src.filters});
  pv_->SetCuckooFilter(cf);
}

void RdbLoaderBase::OpaqueObjLoader::CreateSet(const LoadTrace* ltrace) {
  size_t len = ltrace->arr.size();

  bool is_intset = true;
  if (!config_.chunked && rdb_type_ == RDB_TYPE_SET &&
      ltrace->arr.size() <= SetFamily::MaxIntsetEntries()) {
    Iterate(*ltrace, [&](const LoadBlob& blob) {
      if (!holds_alternative<long long>(blob.rdb_var)) {
        is_intset = false;
        return false;
      }
      return true;
    });
  } else {
    /* Use a regular set when there are too many entries, or when the
     * set is being chunked. */
    is_intset = false;
  }

  sds sdsele = nullptr;
  void* inner_obj = nullptr;

  auto cleanup = absl::MakeCleanup([&] {
    if (sdsele)
      sdsfree(sdsele);
    if (inner_obj) {
      if (is_intset) {
        zfree(inner_obj);
      } else if (g_use_oah_set) {
        CompactObj::DeleteMR<OAHSet>(inner_obj);
      } else {
        CompactObj::DeleteMR<StringSet>(inner_obj);
      }
    }
  });

  if (is_intset) {
    inner_obj = intsetNew();

    long long llval;
    Iterate(*ltrace, [&](const LoadBlob& blob) {
      llval = get<long long>(blob.rdb_var);
      uint8_t success;
      inner_obj = intsetAdd((intset*)inner_obj, llval, &success);
      if (!success) {
        LOG(ERROR) << "Duplicate set members detected";
        ec_ = RdbError(errc::duplicate_key);
        return false;
      }
      return true;
    });
  } else {
    auto load = [&]<typename Set>() {
      Set* set;
      if (config_.append) {
        if (!EnsureObjEncoding(OBJ_SET, kEncodingStrMap2)) {
          return;
        }
        set = static_cast<Set*>(pv_->RObjPtr());
      } else {
        set = CompactObj::AllocateMR<Set>();
        set->set_time(MemberTimeSeconds(config_.now_ms ? config_.now_ms : GetCurrentTimeMs()));
        inner_obj = set;

        // Expand the set up front to avoid rehashing.
        set->Reserve((config_.reserve > len) ? config_.reserve : len);
      }

      size_t increment = 1;
      if (rdb_type_ == RDB_TYPE_SET_WITH_EXPIRY) {
        increment = 2;
      }

      bool values_expired = false;

      for (size_t i = 0; i < ltrace->arr.size(); i += increment) {
        string_view element = ToSV(ltrace->arr[i].rdb_var, &buf1_);

        uint32_t ttl_sec = UINT32_MAX;
        if (increment == 2) {
          int64_t ttl_time = -1;
          string_view ttl_str = ToSV(ltrace->arr[i + 1].rdb_var, &buf2_);
          if (!absl::SimpleAtoi(ttl_str, &ttl_time)) {
            LOG(ERROR) << "Can't parse set TTL " << ttl_str;
            ec_ = RdbError(errc::rdb_file_corrupted);
            return;
          }

          if (ttl_time != -1) {
            if (ttl_time <= set->time_now()) {
              values_expired = true;
              continue;
            }

            ttl_sec = ttl_time - set->time_now();
          }
        }
        if (!set->Add(element, ttl_sec)) {
          LOG(ERROR) << "Duplicate set members detected " << absl::CHexEscape(element)
                     << " with TTL " << ttl_sec << " " << rdb_type_ << " " << set->ExpirationUsed()
                     << " " << config_.append;
          ec_ = RdbError(errc::duplicate_key);
          return;
        }
      }
      if (set->Empty() && values_expired) {
        ec_ = RdbError(errc::value_expired);
      } else if (set->Empty() && !config_.chunked && !config_.append) {
        ec_ = RdbError(errc::empty_key);
      }
    };
    if (g_use_oah_set)
      load.template operator()<OAHSet>();
    else
      load.template operator()<StringSet>();
  }

  if (ec_)
    return;

  if (!config_.append) {
    pv_->InitRobj(OBJ_SET, is_intset ? kEncodingIntSet : kEncodingStrMap2, inner_obj);
  }
  std::move(cleanup).Cancel();
}

void RdbLoaderBase::OpaqueObjLoader::CreateHMap(const LoadTrace* ltrace) {
  const bool is_expiry = (rdb_type_ == RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED ||
                          rdb_type_ == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS);
  const size_t increment = is_expiry ? 3 : 2;

  size_t len = ltrace->arr.size() / increment;

  /* Too many entries? Use a hash table right from the start. */
  bool keep_lp = !config_.chunked && (len <= 64) && increment == 2;

  size_t lp_size = 0;
  if (keep_lp) {
    Iterate(*ltrace, [&](const LoadBlob& blob) {
      size_t str_len = StrLen(blob.rdb_var);
      lp_size += str_len;

      if (str_len > server.max_map_field_len) {
        keep_lp = false;
        return false;
      }
      return true;
    });
  }

  if (keep_lp) {
    uint8_t* lp = lpNew(lp_size);

    CHECK(ltrace->arr.size() % 2 == 0);
    absl::flat_hash_set<string> seen;  // untrusted input only; a duplicate field is corruption
    for (size_t i = 0; i < ltrace->arr.size(); i += 2) {
      /* Add pair to listpack */
      string_view sv = ToSV(ltrace->arr[i].rdb_var, &buf1_);
      if (config_.deep_integrity && !seen.emplace(sv).second) {
        LOG(ERROR) << "Duplicate hash field detected";
        ec_ = RdbError(errc::duplicate_key);
        break;
      }
      lp = lpAppend(lp, reinterpret_cast<const uint8_t*>(sv.data()), sv.size());

      sv = ToSV(ltrace->arr[i + 1].rdb_var, &buf1_);
      lp = lpAppend(lp, reinterpret_cast<const uint8_t*>(sv.data()), sv.size());
    }

    if (ec_) {
      lpFree(lp);
      return;
    }

    lp = lpShrinkToFit(lp);
    pv_->InitRobj(OBJ_HASH, kEncodingListPack, lp);
  } else {
    auto load = [&]<typename Map>() {
      Map* string_map;
      if (config_.append) {
        // Note we always use a hash table when the object is being streamed.
        if (!EnsureObjEncoding(OBJ_HASH, kEncodingStrMap2)) {
          return;
        }

        string_map = static_cast<Map*>(pv_->RObjPtr());
      } else {
        string_map = CompactObj::AllocateMR<Map>();
        string_map->set_time(
            MemberTimeSeconds(config_.now_ms ? config_.now_ms : GetCurrentTimeMs()));

        // Expand the map up front to avoid rehashing.
        string_map->Reserve((config_.reserve > len) ? config_.reserve : len);
      }

      auto cleanup = absl::MakeCleanup([&] {
        if (!config_.append) {
          CompactObj::DeleteMR<Map>(string_map);
        }
      });
      bool values_expired = false;
      for (size_t i = 0; i < ltrace->arr.size(); i += increment) {
        string_view key = ToSV(ltrace->arr[i].rdb_var, &buf1_);
        string_view val = ToSV(ltrace->arr[i + 1].rdb_var, &buf2_);

        if (ec_)
          return;

        uint32_t ttl_sec = UINT32_MAX;
        if (increment == 3) {
          int64_t ttl_time = -1;
          string_view ttl_str = ToSV(ltrace->arr[i + 2].rdb_var, &buf3_);
          if (!absl::SimpleAtoi(ttl_str, &ttl_time)) {
            LOG(ERROR) << "Can't parse hashmap TTL for " << key << ", ttl='" << ttl_str
                       << "', val=" << val;
            ec_ = RdbError(errc::rdb_file_corrupted);
            return;
          }

          if (ttl_time != -1) {
            if (ttl_time <= string_map->time_now()) {
              values_expired = true;
              continue;
            }

            ttl_sec = ttl_time - string_map->time_now();
          }
        }

        if (!string_map->AddOrSkip(key, val, ttl_sec)) {
          LOG(ERROR) << "Duplicate hash field detected";
          ec_ = RdbError(errc::rdb_file_corrupted);
          return;
        }
      }
      if (string_map->Empty() && values_expired) {
        ec_ = RdbError(errc::value_expired);
        return;
      }
      if (!config_.append) {
        pv_->InitRobj(OBJ_HASH, kEncodingStrMap2, string_map);
      }
      std::move(cleanup).Cancel();
    };
    if (g_use_oah_map)
      load.template operator()<OAHMap>();
    else
      load.template operator()<StringMap>();
  }
}

void RdbLoaderBase::OpaqueObjLoader::CreateList(const LoadTrace* ltrace) {
  QList* qlv2 = nullptr;
  if (config_.append) {
    if (!EnsureObjEncoding(OBJ_LIST, kEncodingQL2))
      return;

    qlv2 = static_cast<QList*>(pv_->RObjPtr());
  } else {
    qlv2 = CompactObj::AllocateMR<QList>(GetFlag(FLAGS_list_max_listpack_size),
                                         GetFlag(FLAGS_list_compress_depth));
    qlv2->InitFromFlags();
  }

  auto cleanup = absl::Cleanup([&] {
    if (!config_.append) {
      CompactObj::DeleteMR<QList>(qlv2);
    }
  });

  Iterate(*ltrace, [&](const LoadBlob& blob) {
    unsigned container = blob.encoding;
    string_view sv = ToSV(blob.rdb_var, &buf1_);

    if (ec_)
      return false;

    uint8_t* lp = nullptr;
    if (container == QUICKLIST_NODE_CONTAINER_PLAIN) {
      lp = (uint8_t*)zmalloc(sv.size());
      ::memcpy(lp, (uint8_t*)sv.data(), sv.size());
      qlv2->AppendPlain(lp, sv.size());

      return true;
    }

    if (rdb_type_ == RDB_TYPE_LIST_QUICKLIST_2) {
      uint8_t* src = (uint8_t*)sv.data();

      // Validate deeply on every load path, not only RESTORE: the list node is built by walking
      // the listpack, so a forged entry length would read past the allocation during that walk.
      if (!lpValidateIntegrity(src, sv.size(), /*deep=*/1, nullptr, nullptr)) {
        LOG(ERROR) << "Listpack integrity check failed.";
        ec_ = RdbError(errc::rdb_file_corrupted);
        return false;
      }

      if (lpLength(src) == 0) {
        return true;
      }

      lp = (uint8_t*)zmalloc(sv.size());
      ::memcpy(lp, src, sv.size());
    } else {
      lp = lpNew(sv.size());
      if (!ziplistValidateIntegrity((uint8_t*)sv.data(), sv.size(), 1,
                                    ziplistEntryConvertAndValidate, &lp)) {
        LOG(ERROR) << "Ziplist integrity check failed: " << sv.size();
        zfree(lp);
        ec_ = RdbError(errc::rdb_file_corrupted);
        return false;
      }

      /* Silently skip empty ziplists, if we'll end up with empty quicklist we'll fail later. */
      if (lpLength(lp) == 0) {
        zfree(lp);
        return true;
      }

      lp = lpShrinkToFit(lp);
    }

    qlv2->AppendListpack(lp);
    return true;
  });

  if (ec_)
    return;
  if (qlv2 && qlv2->Size() == 0) {
    ec_ = RdbError(errc::empty_key);
    return;
  }

  std::move(cleanup).Cancel();

  // Learn a thread-local ZSTD dictionary from the loaded data and compress interior
  // nodes if the list is large and compressible. Controlled by
  // --list_compress_policy; a no-op when compression is disabled. Runs per
  // chunk for chunked lists, so newly appended interior nodes get compressed too.
  qlv2->CompressAfterLoad();

  if (!config_.append) {
    // Try to convert to listpack if it's a single-node quicklist, but only if there is no more data
    // to come. In case of a chunked list, there can be a single node with more to come in future
    // chunks.
    // chunked=true and append=false is the first chunk (append is updated after reading object)
    if (const auto list_ptr = config_.chunked ? nullptr : qlv2->TryExtractListpack()) {
      CompactObj::DeleteMR<QList>(qlv2);
      pv_->InitRobj(OBJ_LIST, kEncodingListPack, list_ptr);
    } else {
      pv_->InitRobj(OBJ_LIST, kEncodingQL2, qlv2);
    }
  }
}

void RdbLoaderBase::OpaqueObjLoader::CreateZSet(const LoadTrace* ltrace) {
  size_t zsetlen = ltrace->arr.size();

  unsigned encoding = OBJ_ENCODING_SKIPLIST;
  detail::SortedMap* zs;
  if (config_.append) {
    // Note we always use SortedMap when the object is being chunked.
    if (!EnsureObjEncoding(OBJ_ZSET, OBJ_ENCODING_SKIPLIST)) {
      return;
    }

    zs = static_cast<detail::SortedMap*>(pv_->RObjPtr());
  } else {
    zs = CompactObj::AllocateMR<detail::SortedMap>();

    size_t reserve = (config_.reserve > zsetlen) ? config_.reserve : zsetlen;
    if (reserve > 2 && !zs->Reserve(reserve)) {
      LOG(ERROR) << "OOM in dictTryExpand " << zsetlen;
      ec_ = RdbError(errc::out_of_memory);
      return;
    }
  }

  auto cleanup = absl::MakeCleanup([&] {
    if (!config_.append) {
      CompactObj::DeleteMR<detail::SortedMap>(zs);
    }
  });

  size_t maxelelen = 0, totelelen = 0;

  Iterate(*ltrace, [&](const LoadBlob& blob) {
    string_view sv = ToSV(blob.rdb_var, &buf1_);

    double score = blob.score;

    /* Don't care about integer-encoded strings. */
    if (sv.size() > maxelelen)
      maxelelen = sv.size();
    totelelen += sv.size();

    if (!zs->InsertNew(score, sv)) {
      LOG(ERROR) << "Duplicate zset fields detected";
      ec_ = RdbError(errc::rdb_file_corrupted);
      return false;
    }

    return true;
  });

  if (ec_)
    return;

  void* inner = zs;
  if (!config_.chunked && zs->Size() <= ZSET_MAX_LISTPACK_ENTRIES &&
      maxelelen <= ZSET_MAX_LISTPACK_VALUE && lpSafeToAdd(NULL, totelelen)) {
    encoding = OBJ_ENCODING_LISTPACK;
    inner = zs->ToListPack();
    CompactObj::DeleteMR<detail::SortedMap>(zs);
  }

  std::move(cleanup).Cancel();

  if (!config_.append) {
    pv_->InitRobj(OBJ_ZSET, encoding, inner);
  }
}

void RdbLoaderBase::OpaqueObjLoader::CreateStream(const LoadTrace* ltrace) {
  stream* s;
  StreamMemTracker mem_tracker;
  if (config_.append) {
    if (!EnsureObjEncoding(OBJ_STREAM, OBJ_ENCODING_STREAM)) {
      return;
    }

    s = static_cast<stream*>(pv_->RObjPtr());
  } else {
    s = streamNew();
  }

  auto cleanup = absl::Cleanup([&] {
    if (!config_.append) {
      freeStream(s);
    }
  });

  for (size_t i = 0; i < ltrace->arr.size(); i += 2) {
    string_view nodekey = ToSV(ltrace->arr[i].rdb_var, &buf1_);
    string_view data = ToSV(ltrace->arr[i + 1].rdb_var, &buf2_);

    uint8_t* lp = (uint8_t*)data.data();

    if (!StreamValidateListpackIntegrity(lp, data.size(), config_.deep_integrity ? 1 : 0)) {
      LOG(ERROR) << "Stream listpack integrity check failed.";
      ec_ = RdbError(errc::rdb_file_corrupted);
      return;
    }
    CHECK(lpFirst(lp) != NULL);
    uint8_t* copy_lp = (uint8_t*)zmalloc(data.size());
    ::memcpy(copy_lp, lp, data.size());
    /* Insert the key in the radix tree. */
    int retval =
        raxTryInsert(s->rax, (unsigned char*)nodekey.data(), nodekey.size(), copy_lp, NULL);
    if (!retval) {
      zfree(copy_lp);
      LOG(ERROR) << "Listpack re-added with existing key";
      ec_ = RdbError(errc::rdb_file_corrupted);
      return;
    }
  }

  // We only load the stream metadata and consumer groups (stream_trace) on
  // the final read (when reading the stream in increments). Therefore if
  // stream_trace is null add the partial stream, then stream_trace will be
  // loaded later.
  if (!ltrace->stream_trace) {
    if (!config_.append) {
      pv_->InitRobj(OBJ_STREAM, OBJ_ENCODING_STREAM, s);
    }
    std::move(cleanup).Cancel();
    return;
  }

  s->length = ltrace->stream_trace->stream_len;
  CopyStreamId(ltrace->stream_trace->last_id, &s->last_id);
  CopyStreamId(ltrace->stream_trace->first_id, &s->first_id);
  CopyStreamId(ltrace->stream_trace->max_deleted_entry_id, &s->max_deleted_entry_id);
  s->entries_added = ltrace->stream_trace->entries_added;

  if (rdb_type_ == RDB_TYPE_STREAM_LISTPACKS) {
    /* Since the rax is already loaded, we can find the first entry's
     * ID. */
    streamGetEdgeID(s, 1, 1, &s->first_id);
  }

  for (const auto& cg : ltrace->stream_trace->cgroup) {
    streamCG* cgroup = nullptr;
    {
      string_view cgname = ToSV(cg.name, &buf1_);
      streamID cg_id;
      cg_id.ms = cg.ms;
      cg_id.seq = cg.seq;

      uint64_t entries_read = cg.entries_read;
      if (rdb_type_ == RDB_TYPE_STREAM_LISTPACKS) {
        entries_read = streamEstimateDistanceFromFirstEverEntry(s, &cg_id);
      }

      cgroup = streamCreateCG(s, cgname.data(), cgname.size(), &cg_id, entries_read);
      if (cgroup == NULL) {
        LOG(ERROR) << "Duplicated consumer group name " << cgname;
        ec_ = RdbError(errc::duplicate_key);
        return;
      }
    }
    for (const auto& pel : cg.pel_arr) {
      streamNACK* nack = reinterpret_cast<streamNACK*>(zmalloc(sizeof(*nack)));
      nack->delivery_time = pel.delivery_time;
      nack->delivery_count = pel.delivery_count;
      nack->consumer = nullptr;

      if (!raxTryInsert(cgroup->pel, const_cast<uint8_t*>(pel.rawid.data()), pel.rawid.size(), nack,
                        NULL)) {
        LOG(ERROR) << "Duplicated global PEL entry loading stream consumer group";
        ec_ = RdbError(errc::duplicate_key);
        streamFreeNACK(nack);
        return;
      }
    }

    uint64_t assigned = 0;
    for (const auto& cons : cg.cons_arr) {
      streamConsumer* consumer = StreamCreateConsumer(
          cgroup, ToSV(cons.name, &buf1_), cons.seen_time, SCC_NO_NOTIFY | SCC_NO_DIRTIFY);
      if (!consumer) {
        LOG(ERROR) << "Duplicate stream consumer detected.";
        ec_ = RdbError(errc::duplicate_key);
        return;
      }

      consumer->active_time = cons.active_time;
      /* Create the PEL (pending entries list) about entries owned by this specific
       * consumer. */
      for (const auto& rawid : cons.nack_arr) {
        uint8_t* ptr = const_cast<uint8_t*>(rawid.data());
        streamNACK* nack = nullptr;
        int fres = raxFind(cgroup->pel, ptr, rawid.size(), (void**)&nack);
        if (fres == 0) {
          LOG(ERROR) << "Consumer entry not found in group global PEL";
          ec_ = RdbError(errc::rdb_file_corrupted);
          return;
        }

        // Each global PEL entry belongs to exactly one consumer; a second claim
        // would share the NACK across consumer PELs and double-free it on delete.
        if (nack->consumer != nullptr) {
          LOG(ERROR) << "Global PEL entry already assigned to a consumer";
          ec_ = RdbError(errc::rdb_file_corrupted);
          return;
        }

        /* Set the NACK consumer, that was left to NULL when
         * loading the global PEL. Then set the same shared
         * NACK structure also in the consumer-specific PEL. */
        nack->consumer = consumer;
        ++assigned;
        if (!raxTryInsert(consumer->pel, ptr, rawid.size(), nack, NULL)) {
          LOG(ERROR) << "Duplicated consumer PEL entry loading a stream consumer group";
          // nack is owned by cgroup->pel and freed once during stream teardown.
          ec_ = RdbError(errc::duplicate_key);
          return;
        }
      }
    }

    // Every global PEL entry must be claimed by exactly one consumer; an
    // unclaimed one leaves nack->consumer == nullptr for later dereference.
    if (assigned != raxSize(cgroup->pel)) {
      LOG(ERROR) << "Unclaimed global PEL entry loading a stream consumer group";
      ec_ = RdbError(errc::rdb_file_corrupted);
      return;
    }
  }

  std::move(cleanup).Cancel();
  if (!config_.append) {
    pv_->InitRobj(OBJ_STREAM, OBJ_ENCODING_STREAM, s);
  }
  mem_tracker.UpdateStreamSize(*pv_);
}

void RdbLoaderBase::OpaqueObjLoader::HandleBlob(string_view blob) {
  auto handle_load_result = [&](LoadBlobResult load_result) {
    switch (load_result) {
      case LoadBlobResult::kCorrupted:
        LOG(ERROR) << "Corrupted blob detected with size " << blob.size() << " for rdb type "
                   << rdb_type_;
        ec_ = RdbError(errc::rdb_file_corrupted);
        break;
      case LoadBlobResult::kOutOfMemory:
        LOG(ERROR) << "OOM in LoadBlob " << blob.size();
        ec_ = RdbError(errc::out_of_memory);
        break;
      case LoadBlobResult::kEmpty:
        ec_ = RdbError(errc::empty_key);
        break;
      default:
        break;
    }
  };

  if (rdb_type_ == RDB_TYPE_STRING) {
    if (config_.append) {
      pv_->AppendString(blob);
    } else if (config_.reserve) {
      pv_->ReserveString(config_.reserve);
      pv_->AppendString(blob);
    } else {
      pv_->SetString(blob);
    }
    return;
  }

  if (rdb_type_ == RDB_TYPE_SET_INTSET || rdb_type_ == RDB_TYPE_SET_LISTPACK) {
    LoadBlobResult load_result = rdb_type_ == RDB_TYPE_SET_INTSET
                                     ? SetFamily::LoadIntSetBlob(blob, config_.deep_integrity, pv_)
                                     : SetFamily::LoadLPSetBlob(blob, config_.deep_integrity, pv_);
    handle_load_result(load_result);
    return;
  }

  if (rdb_type_ == RDB_TYPE_HASH_ZIPLIST || rdb_type_ == RDB_TYPE_HASH_LISTPACK) {
    LoadBlobResult load_result =
        rdb_type_ == RDB_TYPE_HASH_ZIPLIST
            ? HSetFamily::LoadZiplistBlob(blob, pv_)
            : HSetFamily::LoadListpackBlob(blob, config_.deep_integrity, pv_);
    handle_load_result(load_result);
    return;
  }

  if (rdb_type_ == RDB_TYPE_ZSET_ZIPLIST || rdb_type_ == RDB_TYPE_ZSET_LISTPACK) {
    LoadBlobResult load_result =
        rdb_type_ == RDB_TYPE_ZSET_ZIPLIST
            ? ZSetFamily::LoadZiplistBlob(blob, pv_)
            : ZSetFamily::LoadListpackBlob(blob, config_.deep_integrity, pv_);
    handle_load_result(load_result);
    return;
  } else if (rdb_type_ == RDB_TYPE_JSON) {
    size_t start_size = static_cast<MiMemoryResource*>(CompactObj::memory_resource())->used();
    {
      if (auto json = ParseJsonUsingShardHeap(blob)) {
        pv_->SetJson(std::move(*json));
      } else {
        LOG(INFO) << "Invalid JSON string during rdb load of JSON object: " << blob;
        ec_ = RdbError(errc::bad_json_string);
        return;
      }
    }
    size_t end_size = static_cast<MiMemoryResource*>(CompactObj::memory_resource())->used();
    DCHECK(end_size > start_size);
    pv_->SetJsonSize(end_size - start_size);
  } else {
    LOG(FATAL) << "Unsupported rdb type " << rdb_type_;
  }
}

string_view RdbLoaderBase::OpaqueObjLoader::ToSV(const RdbVariant& obj, ScratchBuf* buf) {
  if (holds_alternative<long long>(obj)) {
    buf->resize(absl::numbers_internal::kFastToBufferSize);
    auto val = get<long long>(obj);
    char* next = absl::numbers_internal::FastIntToBuffer(val, buf->data());
    return string_view{buf->data(), size_t(next - buf->data())};
  }

  const base::PODArray<char>* ch_arr = get_if<base::PODArray<char>>(&obj);
  if (ch_arr) {
    // pass non-null pointer to avoid UB with lp API.
    return ch_arr->empty() ? ""sv : string_view{ch_arr->data(), ch_arr->size()};
  }

  const LzfString* lzf = get_if<LzfString>(&obj);
  if (lzf) {
    buf->resize(lzf->uncompressed_len);
    if (lzf_decompress(lzf->compressed_blob.data(), lzf->compressed_blob.size(), buf->data(),
                       lzf->uncompressed_len) == 0) {
      LOG(ERROR) << "Invalid LZF compressed string";
      ec_ = RdbError(errc::rdb_file_corrupted);
      return {buf->data(), 0};  // important to return non-null pointer to avoid UB with lp API.
    }
    return {buf->data(), buf->size()};
  }

  LOG(FATAL) << "Unexpected variant";
  return {};
}

bool RdbLoaderBase::OpaqueObjLoader::EnsureObjEncoding(CompactObjType type, unsigned encoding) {
  if (pv_->ObjType() != type) {
    LOG(DFATAL) << "Unexpected decoded object type " << pv_->ObjType() << "; expected " << type;
    // Reserve invalid_rdb_type for unsupported on-disk types.
    ec_ = RdbError(errc::invalid_encoding);
    return false;
  }
  if (pv_->Encoding() != encoding) {
    LOG(DFATAL) << "Invalid encoding " << pv_->Encoding() << "; expected " << encoding;
    ec_ = RdbError(errc::invalid_encoding);
    return false;
  }

  return true;
}

RdbLoaderBase::Error::Error(error_code ec, string ctx, source_location loc) : ec{ec} {
  if (ec)
    trace.push_back({loc, std::move(ctx)});
}

string RdbLoaderBase::Error::Format() const {
  string res = ec.message();
  for (size_t i = 0; i < trace.size(); ++i) {
    string_view fn = trace[i].loc.function_name();
    fn = fn.substr(0, fn.find('('));
    fn = fn.substr(fn.find_last_of(": ") + 1);
    string frame = absl::StrCat(fn, ":", trace[i].loc.line());
    absl::StrAppend(&res, "\n  #", i, "  ", frame);
    if (!trace[i].ctx.empty())
      absl::StrAppend(&res, string(std::max<int>(1, 30 - frame.size()), ' '), trace[i].ctx);
  }
  return res;
}

auto RdbLoaderBase::FetchBuf(size_t size, void* dest) -> Error {
  if (size == 0)
    return kOk;

  uint8_t* next = (uint8_t*)dest;
  size_t bytes_read;

  size_t to_copy = std::min(mem_buf_->InputLen(), size);
  DVLOG(3) << "Copying " << to_copy << " bytes";

  ::memcpy(next, mem_buf_->InputBuffer().data(), to_copy);
  RDB_TRY(ConsumeInput(to_copy));
  size -= to_copy;
  if (size == 0)
    return kOk;

  next += to_copy;

  if (mem_buf_ != &origin_mem_buf_)
    return RdbError(errc::rdb_file_corrupted);

  if (size + bytes_read_ > source_limit_) {
    return Fail(errc::rdb_file_corrupted)
           << "out of bound read " << size + bytes_read_ << " > " << source_limit_;
  }

  if (size > 512) {  // Worth reading directly into next.
    io::MutableBytes mb{next, size};

    RDB_TRY(ConsumeChunkBudget(size));
    RDB_TRY_SET(src_->Read(mb), bytes_read);
    if (bytes_read < size)
      return Fail(errc::rdb_file_corrupted) << EofCtx(bytes_read, size, bytes_read_);

    bytes_read_ += bytes_read;
    DCHECK_LE(bytes_read_, source_limit_);

    return kOk;
  }

  io::MutableBytes mb = mem_buf_->AppendBuffer();

  // Must be because mem_buf_ is be empty.
  DCHECK_GT(mb.size(), size);

  if (bytes_read_ + mb.size() > source_limit_) {
    mb = mb.subspan(0, source_limit_ - bytes_read_);
  }

  RDB_TRY_SET(src_->ReadAtLeast(mb, size), bytes_read);

  if (bytes_read < size)
    return Fail(errc::rdb_file_corrupted) << EofCtx(bytes_read, size, bytes_read_);
  bytes_read_ += bytes_read;

  DCHECK_LE(bytes_read_, source_limit_);

  mem_buf_->CommitWrite(bytes_read);
  ::memcpy(next, mem_buf_->InputBuffer().data(), size);
  RDB_TRY(ConsumeInput(size));

  return kOk;
}

size_t RdbLoaderBase::StrLen(const RdbVariant& tset) {
  const base::PODArray<char>* arr = get_if<base::PODArray<char>>(&tset);
  if (arr)
    return arr->size();

  if (holds_alternative<long long>(tset)) {
    auto val = get<long long>(tset);
    char buf[32];
    char* next = absl::numbers_internal::FastIntToBuffer(val, buf);
    return (next - buf);
  }

  const LzfString* lzf = get_if<LzfString>(&tset);
  if (lzf)
    return lzf->uncompressed_len;

  LOG(DFATAL) << "should not reach";
  return 0;
}

bool RdbLoaderBase::ExceedsRemainingInput(uint64_t n, std::string_view what,
                                          size_t min_entry_bytes) {
  DCHECK_GT(min_entry_bytes, 0u);
  size_t remaining = RemainingBytes();
  if (remaining == SIZE_MAX)
    return false;
  if (n > remaining / min_entry_bytes) {
    LOG(ERROR) << "Bad " << what << " " << n << ", exceeds remaining input " << remaining;
    return true;
  }
  return false;
}

auto RdbLoaderBase::FetchGenericString() -> io::Result<string> {
  bool isencoded;
  size_t len;

  SET_OR_UNEXPECT(LoadLen(&isencoded), len);

  if (isencoded) {
    switch (len) {
      case RDB_ENC_INT8:
      case RDB_ENC_INT16:
      case RDB_ENC_INT32:
        return FetchIntegerObject(len);
      case RDB_ENC_LZF:
        return FetchLzfStringObject();
      default:
        LOG(ERROR) << "Unknown RDB string encoding len " << len;
        return Unexpected(errc::rdb_file_corrupted);
    }
  }

  if (ExceedsRemainingInput(len, "string length")) {
    return Unexpected(errc::rdb_file_corrupted);
  }

  string res;

  if (len > 0) {
    res.resize(len);
    error_code ec = FetchBuf(len, res.data());
    if (ec) {
      return make_unexpected(ec);
    }
  }

  return res;
}

auto RdbLoaderBase::FetchLzfStringObject() -> io::Result<string> {
  bool zerocopy_decompress = true;

  const uint8_t* cbuf = NULL;
  uint64_t clen, len;

  SET_OR_UNEXPECT(LoadLen(NULL), clen);
  SET_OR_UNEXPECT(LoadLen(NULL), len);

  if (len <= clen || clen == 0) {
    LOG(ERROR) << "Bad compressed string";
    return Unexpected(rdb::rdb_file_corrupted);
  }
  constexpr uint64_t kMaxLzfExpansion = 128;
  if (len / kMaxLzfExpansion > clen) {
    LOG(ERROR) << "Bad uncompressed length " << len << " for compressed length " << clen;
    return Unexpected(errc::rdb_file_corrupted);
  }
  if (ExceedsRemainingInput(clen, "compressed length")) {
    return Unexpected(errc::rdb_file_corrupted);
  }

  if (mem_buf_->InputLen() >= clen) {
    cbuf = mem_buf_->InputBuffer().data();
  } else {
    compr_buf_.resize(clen);
    zerocopy_decompress = false;

    /* Load the compressed representation and uncompress it to target. */
    error_code ec = FetchBuf(clen, compr_buf_.data());
    if (ec) {
      return make_unexpected(ec);
    }
    cbuf = compr_buf_.data();
  }

  string res(len, 0);

  if (lzf_decompress(cbuf, clen, res.data(), len) == 0) {
    LOG(ERROR) << "Invalid LZF compressed string";
    return Unexpected(errc::rdb_file_corrupted);
  }

  // FetchBuf consumes the input but if we have not went through that path
  // we need to consume now.
  if (zerocopy_decompress) {
    if (auto ec = ConsumeInput(clen); ec) {
      return make_unexpected(ec);
    }
  }

  return res;
}

auto RdbLoaderBase::FetchIntegerObject(int enctype) -> io::Result<string> {
  io::Result<long long> val = ReadIntObj(enctype);

  if (!val.has_value()) {
    return val.get_unexpected();
  }

  char buf[32];
  absl::numbers_internal::FastIntToBuffer(*val, buf);

  return string(buf);
}

io::Result<double> RdbLoaderBase::FetchBinaryDouble() {
  if (auto ec = EnsureRead(8))
    return make_unexpected(ec);

  if (auto ec = ConsumeChunkBudget(8))
    return make_unexpected(ec);
  uint8_t buf[8];
  mem_buf_->ReadAndConsume(8, buf);
  const uint64_t val = base::LE::LoadT<uint64_t>(buf);
  return std::bit_cast<double>(val);
}

io::Result<double> RdbLoaderBase::FetchDouble() {
  uint8_t len;

  SET_OR_UNEXPECT(FetchInt<uint8_t>(), len);
  constexpr double kInf = std::numeric_limits<double>::infinity();
  switch (len) {
    case 255:
      return -kInf;
    case 254:
      return kInf;
    case 253:
      return std::numeric_limits<double>::quiet_NaN();
    default:;
  }
  char buf[256];
  error_code ec = FetchBuf(len, buf);
  if (ec)
    return make_unexpected(ec);
  buf[len] = '\0';
  double val;
  if (sscanf(buf, "%lg", &val) != 1)
    return Unexpected(errc::rdb_file_corrupted);
  return val;
}

auto RdbLoaderBase::ReadKey() -> io::Result<string> {
  return FetchGenericString();
}

auto RdbLoaderBase::ReadObj(int rdbtype, OpaqueObj* dest) -> Error {
  Result<OpaqueObj> iores;

  switch (rdbtype) {
    case RDB_TYPE_SET:
    case RDB_TYPE_SET_WITH_EXPIRY:
      iores = ReadSet(rdbtype);
      break;
    case RDB_TYPE_SET_INTSET:
      iores = ReadIntSet();
      break;
    case RDB_TYPE_HASH_ZIPLIST:
    case RDB_TYPE_HASH_LISTPACK:
    case RDB_TYPE_ZSET_LISTPACK:
    case RDB_TYPE_ZSET_ZIPLIST:
    case RDB_TYPE_STRING:
    case RDB_TYPE_JSON:
    case RDB_TYPE_SET_LISTPACK:
      iores = ReadGeneric(rdbtype);
      break;
    case RDB_TYPE_HASH_LISTPACK_EX:
      iores = ReadHashListpackEx();
      break;
    case RDB_TYPE_HASH:
    case RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED:
    case RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS:
    case RDB_TYPE_HASH_METADATA:
      iores = ReadHMap(rdbtype);
      break;
    case RDB_TYPE_ZSET:
    case RDB_TYPE_ZSET_2:
      iores = ReadZSet(rdbtype);
      break;
    case RDB_TYPE_LIST_QUICKLIST:
    case RDB_TYPE_LIST_QUICKLIST_2:
      iores = ReadListQuicklist(rdbtype);
      break;
    case RDB_TYPE_STREAM_LISTPACKS:
    case RDB_TYPE_STREAM_LISTPACKS_2:
    case RDB_TYPE_STREAM_LISTPACKS_3:
      iores = ReadStreams(rdbtype);
      break;
    case RDB_TYPE_MODULE_2:
      iores = ReadRedisModule2();
      break;
    case RDB_TYPE_SBF:
      iores = ReadSBF();
      break;
    case RDB_TYPE_SBF2:
      iores = ReadSBF2();
      break;
    case RDB_TYPE_TOPK:
      iores = ReadTOPK();
      break;
    case RDB_TYPE_CMS:
      iores = ReadCMS();
      break;
    case RDB_TYPE_CUCKOO:
      iores = ReadCuckoo();
      break;
    default:
      return Fail(errc::invalid_rdb_type) << "unsupported rdb type " << rdbtype;
  }

  RDB_TRY_SET(std::move(iores), *dest) << "rdb type " << rdbtype;
  return {};
}

static const size_t kMaxStringSize = 200_KB;

auto RdbLoaderBase::ReadStringObj(RdbVariant* dest, bool big_string_split) -> Error {
  bool isencoded = false;
  size_t len;
  RDB_TRY_SET(LoadLen(&isencoded), len);

  if (isencoded) {
    switch (len) {
      case RDB_ENC_INT8:
      case RDB_ENC_INT16:
      case RDB_ENC_INT32:
        RDB_TRY_SET(ReadIntObj(len), dest->emplace<long long>());
        return {};
      case RDB_ENC_LZF:
        RDB_TRY_SET(ReadLzf(), dest->emplace<LzfString>());
        return {};
      default:
        return Fail(errc::rdb_file_corrupted) << "unknown string encoding " << len;
    }
  }

  // Reject a length beyond the remaining input before allocating or reserving it.
  if (len > RemainingBytes())
    return Fail(errc::rdb_file_corrupted)
           << "string length " << len << " > remaining " << RemainingBytes();

  if (big_string_split && len > kMaxStringSize) {
    pending_read_.remaining = len - kMaxStringSize;
    pending_read_.reserve = len;
    len = kMaxStringSize;
  }

  auto& blob = dest->emplace<base::PODArray<char>>();
  blob.resize(len);
  RDB_TRY(FetchBuf(len, blob.data()));
  return {};
}

auto RdbLoaderBase::ReadRemainingString(RdbVariant* dest) -> Error {
  size_t read_len = std::min(pending_read_.remaining, kMaxStringSize);
  pending_read_.remaining = pending_read_.remaining - read_len;

  auto& blob = dest->emplace<base::PODArray<char>>();
  blob.resize(read_len);
  RDB_TRY(FetchBuf(read_len, blob.data()));
  return {};
}

io::Result<long long> RdbLoaderBase::ReadIntObj(int enctype) {
  long long val;

  if (enctype == RDB_ENC_INT8) {
    SET_OR_UNEXPECT(FetchInt<int8_t>(), val);
  } else if (enctype == RDB_ENC_INT16) {
    SET_OR_UNEXPECT(FetchInt<int16_t>(), val);
  } else if (enctype == RDB_ENC_INT32) {
    SET_OR_UNEXPECT(FetchInt<int32_t>(), val);
  } else {
    return Unexpected(errc::invalid_encoding);
  }
  return val;
}

auto RdbLoaderBase::ReadLzf() -> io::Result<LzfString> {
  uint64_t clen;
  LzfString res;

  SET_OR_UNEXPECT(LoadLen(NULL), clen);
  SET_OR_UNEXPECT(LoadLen(NULL), res.uncompressed_len);

  if (res.uncompressed_len > 1ULL << 29) {
    LOG(ERROR) << "Uncompressed length is too big " << res.uncompressed_len;
    return Unexpected(errc::rdb_file_corrupted);
  }

  // Reject a compressed length beyond the remaining input before allocating it.
  if (clen > RemainingBytes()) {
    LOG(ERROR) << "Bad compressed length " << clen;
    return Unexpected(errc::rdb_file_corrupted);
  }

  res.compressed_blob.resize(clen);
  /* Load the compressed representation and uncompress it to target. */
  error_code ec = FetchBuf(clen, res.compressed_blob.data());
  if (ec) {
    return make_unexpected(ec);
  }

  return res;
}

auto RdbLoaderBase::ReadSet(int rdbtype) -> Result<OpaqueObj> {
  size_t len;
  if (pending_read_.remaining > 0) {
    len = pending_read_.remaining;
  } else {
    RDB_TRY_SET(LoadLen(NULL), len);
    if (len == 0 && !RdbTypeAllowedEmpty(rdbtype))
      return Fail(errc::empty_key);
    const size_t increment = rdbtype == RDB_TYPE_SET_WITH_EXPIRY ? 2 : 1;
    if (ExceedsCollectionInput(len, increment))
      return Fail(errc::rdb_file_corrupted) << "set size " << len;
    len *= increment;
    pending_read_.reserve = ReserveHint(len);
  }

  // Limit each read to kMaxBlobLen elements.
  unique_ptr<LoadTrace> load_trace(new LoadTrace);
  size_t n = std::min(len, kMaxBlobLen);
  load_trace->arr.resize(n);
  size_t i = 0;
  for (; i < n && !ChunkBudgetExhausted(); i++)
    RDB_TRY(ReadStringObj(&load_trace->arr[i].rdb_var)) << "member " << i << "/" << len;
  // cut off extra elements we allocated but stopped short due to budget
  load_trace->arr.resize(i);

  // If there are still unread elements, cache the number of remaining
  // elements, or clear if the full object has been read.
  if (len > i) {
    pending_read_.remaining = len - i;
  } else if (pending_read_.remaining > 0) {
    pending_read_.remaining = 0;
  }

  return OpaqueObj{std::move(load_trace), rdbtype};
}

auto RdbLoaderBase::ReadIntSet() -> io::Result<OpaqueObj> {
  RdbVariant obj;
  error_code ec = ReadStringObj(&obj);
  if (ec) {
    return make_unexpected(ec);
  }

  const LzfString* lzf = get_if<LzfString>(&obj);
  const base::PODArray<char>* arr = get_if<base::PODArray<char>>(&obj);

  if (lzf) {
    if (lzf->uncompressed_len == 0 || lzf->compressed_blob.empty())
      return Unexpected(errc::rdb_file_corrupted);
  } else if (arr) {
    if (arr->empty())
      return Unexpected(errc::rdb_file_corrupted);
  } else {
    return Unexpected(errc::rdb_file_corrupted);
  }

  return OpaqueObj{std::move(obj), RDB_TYPE_SET_INTSET};
}

auto RdbLoaderBase::ReadGeneric(int rdbtype) -> Result<OpaqueObj> {
  bool is_string_type = RDB_TYPE_STRING == rdbtype;
  RdbVariant str_obj;
  RDB_TRY(pending_read_.remaining ? ReadRemainingString(&str_obj)
                                  : ReadStringObj(&str_obj, is_string_type));

  if (!is_string_type && StrLen(str_obj) == 0)
    return Fail(errc::rdb_file_corrupted) << "empty blob";

  return OpaqueObj{std::move(str_obj), rdbtype};
}

error_code RdbLoaderBase::ReadValkeyHashExpiry(RdbVariant* dest) {
  io::Result<int64_t> expiry_res = FetchInt<int64_t>();
  if (!expiry_res)
    return expiry_res.error();

  int64_t expiry_ms = *expiry_res;
  if (expiry_ms < -1)
    return RdbError(errc::rdb_file_corrupted);

  dest->emplace<long long>(MemberExpirySeconds(expiry_ms));
  return error_code{};
}

auto RdbLoaderBase::ReadHMap(int rdbtype) -> io::Result<OpaqueObj> {
  size_t len;
  if (pending_read_.remaining > 0) {
    len = pending_read_.remaining;
  } else {
    if (rdbtype == RDB_TYPE_HASH_METADATA) {
      SET_OR_UNEXPECT(FetchInt<uint64_t>(), pending_read_.hash_min_expiry_ms);
    }
    SET_OR_UNEXPECT(LoadLen(NULL), len);
    if (len == 0 && !RdbTypeAllowedEmpty(rdbtype))
      return Unexpected(errc::empty_key);

    const size_t increment = rdbtype == RDB_TYPE_HASH ? 2 : 3;
    if (ExceedsCollectionInput(len, increment))
      return Unexpected(errc::rdb_file_corrupted);

    len *= increment;
    pending_read_.reserve = ReserveHint(len);
  }

  // Limit each read to kMaxBlobLen elements.
  unique_ptr<LoadTrace> load_trace(new LoadTrace);
  size_t n = std::min<size_t>(len, kMaxBlobLen);
  load_trace->arr.resize(n);
  size_t i = 0;
  // Valkey and current Dragonfly versions encode expiry as a raw little-endian int64.
  // The deprecated Dragonfly type uses an RDB string. Fields and values use RDB strings in both.
  if (rdbtype == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS) {
    for (; i < n && !ChunkBudgetExhausted(); ++i) {
      auto* dest = &load_trace->arr[i].rdb_var;
      error_code ec = i % 3 == 2 ? ReadValkeyHashExpiry(dest) : error_code(ReadStringObj(dest));
      if (ec)
        return make_unexpected(ec);
    }
  } else if (rdbtype == RDB_TYPE_HASH_METADATA) {
    // Redis writes each field TTL first: 0 means none, otherwise the deadline is min + ttl - 1.
    // Saturate the sum so oversized deadlines reach the shared clamping conversion safely.
    const uint64_t min_ms = std::min<uint64_t>(pending_read_.hash_min_expiry_ms, INT64_MAX);
    for (; i < n && !ChunkBudgetExhausted(); i += 3) {
      uint64_t ttl;
      SET_OR_UNEXPECT(LoadLen(NULL), ttl);
      int64_t expiry_ms = -1;
      if (ttl != 0) {
        expiry_ms = min_ms + std::min<uint64_t>(ttl - 1, INT64_MAX - min_ms);
      }

      if (error_code ec = ReadStringObj(&load_trace->arr[i].rdb_var); ec)
        return make_unexpected(ec);
      if (error_code ec = ReadStringObj(&load_trace->arr[i + 1].rdb_var); ec)
        return make_unexpected(ec);
      load_trace->arr[i + 2].rdb_var.emplace<long long>(MemberExpirySeconds(expiry_ms));
    }
  } else {
    for (; i < n && !ChunkBudgetExhausted(); ++i) {
      if (error_code ec = ReadStringObj(&load_trace->arr[i].rdb_var); ec)
        return make_unexpected(ec);
    }
  }
  load_trace->arr.resize(i);

  // If there are still unread elements, cache the number of remaining
  // elements, or clear if the full object has been read.
  if (len > i) {
    pending_read_.remaining = len - i;
  } else if (pending_read_.remaining > 0) {
    pending_read_.remaining = 0;
  }

  // Redis hash metadata now has the Dragonfly/Valkey [field, value, expiry] layout.
  if (rdbtype == RDB_TYPE_HASH_METADATA)
    rdbtype = RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS;
  return OpaqueObj{std::move(load_trace), rdbtype};
}

// Converts a Redis listpack of [field, value, deadline] triples to the hash expiry layout of
// Dragonfly and Valkey.
auto RdbLoaderBase::ReadHashListpackEx() -> Result<OpaqueObj> {
  if (!pending_read_.hash_listpack) {
    // The listpack stores absolute deadlines, so the leading minimum deadline is redundant.
    RDB_TRY_SET(FetchInt<uint64_t>(), std::ignore);

    RdbVariant obj;
    RDB_TRY(ReadStringObj(&obj));
    PendingRead::HashListpackState state;
    if (const auto* lzf = get_if<LzfString>(&obj)) {
      if (lzf->uncompressed_len == 0 || lzf->compressed_blob.empty())
        return Fail(errc::rdb_file_corrupted) << "empty lzf string";
      state.data.resize(lzf->uncompressed_len);

      // PODArray is uninitialized, so decompression must fill the entire declared buffer.
      if (lzf_decompress(lzf->compressed_blob.data(), lzf->compressed_blob.size(),
                         state.data.data(), state.data.size()) != state.data.size())
        return Fail(errc::rdb_file_corrupted) << "invalid lzf string";
    } else if (auto* str = get_if<base::PODArray<char>>(&obj)) {
      state.data = std::move(*str);
    } else {
      return Fail(errc::rdb_file_corrupted) << "invalid listpack string encoding";
    }

    if (state.data.empty())
      return Fail(errc::rdb_file_corrupted) << "empty listpack";

    auto* lp = reinterpret_cast<uint8_t*>(state.data.data());
    if (!lpValidateIntegrity(lp, state.data.size(), /*deep=*/1, nullptr, nullptr))
      return Fail(errc::rdb_file_corrupted) << "invalid listpack";

    size_t len = lpLength(lp);
    if (len == 0)
      return Fail(errc::empty_key);
    if (len % 3 != 0)
      return Fail(errc::rdb_file_corrupted) << "listpack length " << len;

    pending_read_.remaining = len;
    pending_read_.reserve = len / 3;
    state.offset = lpFirst(lp) - lp;
    pending_read_.hash_listpack.emplace(std::move(state));
  }

  auto& state = *pending_read_.hash_listpack;
  DCHECK_EQ(pending_read_.remaining % 3, 0u);
  DCHECK_LT(state.offset, state.data.size());
  auto* lp = reinterpret_cast<uint8_t*>(state.data.data());

  // The packed payload is already consumed; only expand one batch of entries at a time.
  size_t len = std::min(pending_read_.remaining, kMaxBlobLen);
  auto load_trace = make_unique<LoadTrace>();
  load_trace->arr.resize(len);
  uint8_t* p = lp + state.offset;
  for (size_t i = 0; i < len; ++i, p = lpNext(lp, p)) {
    auto& dest = load_trace->arr[i].rdb_var;
    if (i % 3 < 2) {
      uint8_t intbuf[LP_INTBUF_SIZE];
      int64_t slen;
      const uint8_t* str = lpGet(p, &slen, intbuf);
      auto& buf = dest.emplace<base::PODArray<char>>();
      if (slen > 0)  // An empty PODArray has no buffer to memcpy into.
        buf.assign(str, str + slen);
      continue;
    }

    // Deadlines are absolute Unix times in milliseconds, where zero means no expiry.
    int64_t expiry_ms;
    if (!lpGetInteger(p, &expiry_ms) || expiry_ms < 0)
      return Fail(errc::rdb_file_corrupted) << "invalid field deadline";
    dest.emplace<long long>(MemberExpirySeconds(expiry_ms ? expiry_ms : -1));
  }

  pending_read_.remaining -= len;
  if (pending_read_.remaining > 0) {
    state.offset = p - lp;
  } else {
    pending_read_.hash_listpack.reset();
  }

  return OpaqueObj{std::move(load_trace), RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS};
}

auto RdbLoaderBase::ReadZSet(int rdbtype) -> io::Result<OpaqueObj> {
  uint64_t zsetlen;
  if (pending_read_.remaining > 0) {
    zsetlen = pending_read_.remaining;
  } else {
    SET_OR_UNEXPECT(LoadLen(nullptr), zsetlen);
    if (ExceedsCollectionInput(zsetlen))
      return Unexpected(errc::rdb_file_corrupted);
    pending_read_.reserve = ReserveHint(zsetlen);
  }

  if (zsetlen == 0)
    return Unexpected(errc::empty_key);

  double score;

  // Limit each read to kMaxBlobLen elements.
  unique_ptr<LoadTrace> load_trace(new LoadTrace);
  size_t n = std::min<size_t>(zsetlen, kMaxBlobLen);
  load_trace->arr.resize(n);
  size_t i = 0;
  for (; i < n && !ChunkBudgetExhausted(); ++i) {
    error_code ec = ReadStringObj(&load_trace->arr[i].rdb_var);
    if (ec)
      return make_unexpected(ec);
    if (rdbtype == RDB_TYPE_ZSET_2) {
      SET_OR_UNEXPECT(FetchBinaryDouble(), score);
    } else {
      SET_OR_UNEXPECT(FetchDouble(), score);
    }
    if (isnan(score)) {
      LOG(ERROR) << "Zset with NAN score detected";
      return Unexpected(errc::rdb_file_corrupted);
    }
    load_trace->arr[i].score = score;
  }
  load_trace->arr.resize(i);

  // If there are still unread elements, cache the number of remaining
  // elements, or clear if the full object has been read.
  if (zsetlen > i) {
    pending_read_.remaining = zsetlen - i;
  } else if (pending_read_.remaining > 0) {
    pending_read_.remaining = 0;
  }

  return OpaqueObj{std::move(load_trace), rdbtype};
}

auto RdbLoaderBase::ReadListQuicklist(int rdbtype) -> Result<OpaqueObj> {
  size_t len;
  if (pending_read_.remaining > 0) {
    len = pending_read_.remaining;
  } else {
    RDB_TRY_SET(LoadLen(NULL), len);
    pending_read_.reserve = len;
  }

  if (len == 0)
    return Fail(errc::empty_key);

  unique_ptr<LoadTrace> load_trace(new LoadTrace);
  // Lists pack multiple entries into each list node (8Kb by default),
  // therefore using a smaller segment length than kMaxBlobLen.
  size_t n = std::min<size_t>(len, 512);
  load_trace->arr.resize(n);
  size_t i = 0;
  for (; i < n && !ChunkBudgetExhausted(); ++i) {
    uint64_t container = QUICKLIST_NODE_CONTAINER_PACKED;
    if (rdbtype == RDB_TYPE_LIST_QUICKLIST_2) {
      RDB_TRY_SET(LoadLen(nullptr), container);

      if (container != QUICKLIST_NODE_CONTAINER_PACKED &&
          container != QUICKLIST_NODE_CONTAINER_PLAIN)
        return Fail(errc::rdb_file_corrupted) << "bad quicklist container " << container;
    }

    RdbVariant var;
    RDB_TRY(ReadStringObj(&var)) << "node " << i << "/" << len;

    if (StrLen(var) == 0)
      return Fail(errc::rdb_file_corrupted) << "empty quicklist node " << i;
    load_trace->arr[i].rdb_var = std::move(var);
    load_trace->arr[i].encoding = container;
  }
  load_trace->arr.resize(i);

  // If there are still unread elements, cache the number of remaining
  // elements, or clear if the full object has been read.
  if (len > i) {
    pending_read_.remaining = len - i;
  } else if (pending_read_.remaining > 0) {
    pending_read_.remaining = 0;
  }

  return OpaqueObj{std::move(load_trace), rdbtype};
}

auto RdbLoaderBase::ReadStreams(int rdbtype) -> io::Result<OpaqueObj> {
  size_t listpacks;
  if (pending_read_.remaining > 0) {
    listpacks = pending_read_.remaining;
  } else {
    SET_OR_UNEXPECT(LoadLen(NULL), listpacks);
  }

  unique_ptr<LoadTrace> load_trace(new LoadTrace);
  // Streams pack multiple entries into each stream node (4Kb or 100
  // entries), therefore using a smaller segment length than kMaxBlobLen.
  size_t n = std::min<size_t>(listpacks, 512);
  load_trace->arr.resize(n * 2);

  error_code ec;
  size_t i = 0;
  // The sender always sends stream id and blob together, there is no flush between. So the budget
  // check is not midway between the two entries.
  for (; i < n && !ChunkBudgetExhausted(); ++i) {
    /* Get the master ID, the one we'll use as key of the radix tree
     * node: the entries inside the listpack itself are delta-encoded
     * relatively to this ID. */
    RdbVariant stream_id, blob;
    ec = ReadStringObj(&stream_id);
    if (ec)
      return make_unexpected(ec);
    if (StrLen(stream_id) != sizeof(streamID)) {
      LOG(ERROR) << "Stream node key entry is not the size of a stream ID";

      return Unexpected(errc::rdb_file_corrupted);
    }

    ec = ReadStringObj(&blob);
    if (ec)
      return make_unexpected(ec);
    if (StrLen(blob) == 0) {
      LOG(ERROR) << "Stream listpacks loading failed";
      return Unexpected(errc::rdb_file_corrupted);
    }

    load_trace->arr[2 * i].rdb_var = std::move(stream_id);
    load_trace->arr[2 * i + 1].rdb_var = std::move(blob);
  }
  load_trace->arr.resize(2 * i);

  // If there are still unread elements, cache the number of remaining
  // elements, or clear if the full object has been read.
  //
  // We only load the stream metadata and consumer groups in the final read,
  // so if there are still unread elements return the partial stream.
  if (listpacks > i) {
    pending_read_.remaining = listpacks - i;
    return OpaqueObj{std::move(load_trace), rdbtype};
  }

  pending_read_.remaining = 0;

  // Load stream metadata.
  load_trace->stream_trace.reset(new StreamTrace);

  /* Load total number of items inside the stream. */
  SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->stream_len);

  /* Load the last entry ID. */
  SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->last_id.ms);
  SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->last_id.seq);

  if (rdbtype >= RDB_TYPE_STREAM_LISTPACKS_2) {
    /* Load the first entry ID. */
    SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->first_id.ms);
    SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->first_id.seq);

    /* Load the maximal deleted entry ID. */
    SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->max_deleted_entry_id.ms);
    SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->max_deleted_entry_id.seq);

    /* Load the offset. */
    SET_OR_UNEXPECT(LoadLen(nullptr), load_trace->stream_trace->entries_added);
  } else {
    /* During migration the offset can be initialized to the stream's
     * length. At this point, we also don't care about tombstones
     * because CG offsets will be later initialized as well. */
    load_trace->stream_trace->entries_added = load_trace->stream_trace->stream_len;
  }

  /* Consumer groups loading */
  constexpr size_t kMinCgroupWireBytes = 5;
  constexpr size_t kMinPelWireBytes = 25;
  constexpr size_t kMinConsumerWireBytes = 10;
  constexpr size_t kMinNackWireBytes = 16;

  uint64_t cgroups_count;
  SET_OR_UNEXPECT(LoadLen(nullptr), cgroups_count);
  if (ExceedsRemainingInput(cgroups_count, "stream cgroups count", kMinCgroupWireBytes)) {
    return Unexpected(errc::rdb_file_corrupted);
  }
  load_trace->stream_trace->cgroup.resize(cgroups_count);

  for (size_t i = 0; i < cgroups_count; ++i) {
    auto& cgroup = load_trace->stream_trace->cgroup[i];
    /* Get the consumer group name and ID. We can then create the
     * consumer group ASAP and populate its structure as
     * we read more data. */

    // sds cgname;
    RdbVariant cgname;
    ec = ReadStringObj(&cgname);
    if (ec)
      return make_unexpected(ec);
    cgroup.name = std::move(cgname);

    SET_OR_UNEXPECT(LoadLen(nullptr), cgroup.ms);
    SET_OR_UNEXPECT(LoadLen(nullptr), cgroup.seq);

    cgroup.entries_read = 0;
    if (rdbtype >= RDB_TYPE_STREAM_LISTPACKS_2) {
      SET_OR_UNEXPECT(LoadLen(nullptr), cgroup.entries_read);
    }

    /* Load the global PEL for this consumer group, however we'll
     * not yet populate the NACK structures with the message
     * owner, since consumers for this group and their messages will
     * be read as a next step. So for now leave them not resolved
     * and later populate it. */
    uint64_t pel_size;
    SET_OR_UNEXPECT(LoadLen(nullptr), pel_size);

    if (ExceedsRemainingInput(pel_size, "stream pel count", kMinPelWireBytes)) {
      return Unexpected(errc::rdb_file_corrupted);
    }
    cgroup.pel_arr.resize(pel_size);

    for (size_t j = 0; j < pel_size; ++j) {
      auto& pel = cgroup.pel_arr[j];
      error_code ec = FetchBuf(pel.rawid.size(), pel.rawid.data());
      if (ec) {
        LOG(ERROR) << "Stream PEL ID loading failed.";
        return make_unexpected(ec);
      }

      SET_OR_UNEXPECT(FetchInt<int64_t>(), pel.delivery_time);
      SET_OR_UNEXPECT(LoadLen(nullptr), pel.delivery_count);
    }

    /* Now that we loaded our global PEL, we need to load the
     * consumers and their local PELs. */
    uint64_t consumers_num;
    SET_OR_UNEXPECT(LoadLen(nullptr), consumers_num);
    if (ExceedsRemainingInput(consumers_num, "stream consumers count", kMinConsumerWireBytes)) {
      return Unexpected(errc::rdb_file_corrupted);
    }
    cgroup.cons_arr.resize(consumers_num);

    for (size_t j = 0; j < consumers_num; ++j) {
      auto& consumer = cgroup.cons_arr[j];
      ec = ReadStringObj(&consumer.name);
      if (ec)
        return make_unexpected(ec);

      SET_OR_UNEXPECT(FetchInt<int64_t>(), consumer.seen_time);

      if (rdbtype >= RDB_TYPE_STREAM_LISTPACKS_3) {
        SET_OR_UNEXPECT(FetchInt<int64_t>(), consumer.active_time);
      } else {
        /* That's the best estimate we got */
        consumer.active_time = consumer.seen_time;
      }

      /* Load the PEL about entries owned by this specific
       * consumer. */
      SET_OR_UNEXPECT(LoadLen(nullptr), pel_size);
      if (ExceedsRemainingInput(pel_size, "stream consumer pel count", kMinNackWireBytes)) {
        return Unexpected(errc::rdb_file_corrupted);
      }
      consumer.nack_arr.resize(pel_size);
      for (size_t k = 0; k < pel_size; ++k) {
        auto& nack = consumer.nack_arr[k];
        // unsigned char rawid[sizeof(streamID)];
        error_code ec = FetchBuf(nack.size(), nack.data());
        if (ec) {
          LOG(ERROR) << "Stream PEL ID loading failed.";
          return make_unexpected(ec);
        }
        /*streamNACK* nack = (streamNACK*)raxFind(cgroup->pel, rawid, sizeof(rawid));
        if (nack == raxNotFound) {
          LOG(ERROR) << "Consumer entry not found in group global PEL";
          return Unexpected(errc::rdb_file_corrupted);
        }*/

        /* Set the NACK consumer, that was left to NULL when
         * loading the global PEL. Then set the same shared
         * NACK structure also in the consumer-specific PEL. */
        /*
        nack->consumer = consumer;
        if (!raxTryInsert(consumer->pel, rawid, sizeof(rawid), nack, NULL)) {
          LOG(ERROR) << "Duplicated consumer PEL entry loading a stream consumer group";
          streamFreeNACK(nack);
          return Unexpected(errc::duplicate_key);
        }*/
      }
    }  // while (consumers_num)
  }    // while (cgroup_num)

  return OpaqueObj{std::move(load_trace), rdbtype};
}

auto RdbLoaderBase::ReadRedisModule2() -> io::Result<OpaqueObj> {
  auto module_id = LoadLen(nullptr);
  if (!module_id) {
    return Unexpected(errc::rdb_file_corrupted);
  }

  constexpr string_view kJsonModule = "ReJSON-RL"sv;
  string module_name = ModuleTypeName(*module_id);
  if (module_name != kJsonModule) {
    // We don't support any other module type except ReJSON, so we skip the key instead of
    // failing the load.
    LOG(WARNING) << "Skipping key with unsupported module type: " << module_name;
    if (error_code ec = SkipModuleKeyData(); ec) {
      return make_unexpected(ec);
    }
    return Unexpected(errc::feature_not_supported);
  }

  int encver = *module_id & 1023;
  if (encver != 3) {
    LOG(ERROR) << "Unsupported ReJSON version: " << encver;
    return Unexpected(errc::unsupported_operation);
  }

  auto opcode = FetchInt<uint8_t>();
  if (!opcode || *opcode != RDB_MODULE_OPCODE_STRING) {
    return Unexpected(errc::rdb_file_corrupted);
  }

  RdbVariant dest;
  error_code ec = ReadStringObj(&dest);
  if (ec) {
    return make_unexpected(ec);
  }

  opcode = FetchInt<uint8_t>();
  if (!opcode || *opcode != RDB_MODULE_OPCODE_EOF) {
    return Unexpected(errc::rdb_file_corrupted);
  }

  return OpaqueObj{std::move(dest), RDB_TYPE_JSON};
}

auto RdbLoaderBase::ReadSBFImpl(bool filter_is_chunked) -> io::Result<OpaqueObj> {
  RdbSBF res;
  auto is_power2 = [](size_t n) { return (n & (n - 1)) == 0; };

  unsigned num_filters = 0;

  // Only read SBF metadata if not continuing.
  if (!pending_read_.sbf_filter.has_value() && pending_read_.remaining == 0) {
    uint64_t options;
    SET_OR_UNEXPECT(LoadLen(nullptr), options);
    if (options != 0)
      return Unexpected(errc::rdb_file_corrupted);
    SET_OR_UNEXPECT(FetchBinaryDouble(), res.grow_factor);
    // A later expansion multiplies by grow_factor, so guard it as LoadSBFHeader does - RESTORE
    // and replicas reach this without going through that check.
    if (!std::isfinite(res.grow_factor) || res.grow_factor < 1.0)
      return Unexpected(errc::rdb_file_corrupted);
    SET_OR_UNEXPECT(FetchBinaryDouble(), res.fp_prob);
    SET_OR_UNEXPECT(LoadLen(nullptr), res.prev_size);
    SET_OR_UNEXPECT(LoadLen(nullptr), res.current_size);
    SET_OR_UNEXPECT(LoadLen(nullptr), res.max_capacity);

    SET_OR_UNEXPECT(LoadLen(nullptr), num_filters);

    // A filterless SBF is a BF.LOADCHUNK restore that stopped after the header: no probability
    // and no sizes yet. A populated one must satisfy the loader's fp_prob range.
    const bool state_ok = num_filters == 0 ? res.fp_prob == 0 && res.prev_size == 0 &&
                                                 res.current_size == 0 && res.max_capacity == 0
                                           : res.fp_prob > 0 && res.fp_prob <= kMaxSBFFpProb;
    if (!state_ok)
      return Unexpected(errc::rdb_file_corrupted);
  } else {
    num_filters = pending_read_.remaining;
    pending_read_.remaining = 0;
  }

  // Read one SBF filter encoded as [chunk_size][chunk_data][chunk_size][chunk_data] up to a total
  // size which is the size of the `data` string.
  // We may stop between chunks if the outer tagged chunk ends.
  auto read_filter_chunks = [&](string& data, size_t start_offset) -> io::Result<size_t> {
    // data size never changes after initial reserve, we memcpy directly into it in FetchBuf
    const size_t total = data.size();
    size_t curr_offset = start_offset;
    while (curr_offset < total && !ChunkBudgetExhausted()) {
      auto chunk_res = LoadLen(nullptr);
      if (!chunk_res)
        return make_unexpected(chunk_res.error());
      const size_t chunk_size = *chunk_res;
      if (chunk_size == 0 || chunk_size > total - curr_offset)
        return Unexpected(errc::rdb_file_corrupted);
      if (auto ec = FetchBuf(chunk_size, data.data() + curr_offset))
        return make_unexpected(ec);
      curr_offset += chunk_size;
    }
    return curr_offset;
  };

  // Adds a fully read filter into the SBF object after size validation
  auto append_filter = [&](unsigned hash_cnt, string filter_data) -> error_code {
    if (const size_t bit_len = filter_data.size() * 8; !is_power2(bit_len) || filter_data.empty())
      return RdbError(errc::rdb_file_corrupted);
    res.filters.emplace_back(hash_cnt, std::move(filter_data));
    return {};
  };

  // First, complete a partially read filter from the previous state if there is one
  // In this code path num_filters still includes the partially read filter. So num_filters is
  // decremented only once the current filter is fully read.
  if (pending_read_.sbf_filter) {
    auto& sf = *pending_read_.sbf_filter;

    SET_OR_UNEXPECT(read_filter_chunks(sf.filter_data, sf.offset), sf.offset);

    if (sf.offset < sf.filter_data.size()) {
      // restore pending_read_ as we did not finish the partially read filter. Also, do not
      // decrement num_filters. We still need to read the same number of filters next time.
      pending_read_.remaining = num_filters;
      return OpaqueObj{std::move(res), RDB_TYPE_SBF};
    }

    if (auto ec = append_filter(sf.hash_cnt, std::move(sf.filter_data)))
      return make_unexpected(ec);

    pending_read_.sbf_filter.reset();
    num_filters--;
  }

  unsigned filters_read = 0;
  for (; filters_read < num_filters && !ChunkBudgetExhausted(); ++filters_read) {
    unsigned hash_cnt;
    string filter_data;
    SET_OR_UNEXPECT(LoadLen(nullptr), hash_cnt);

    if (filter_is_chunked) {
      size_t total_size = 0;
      SET_OR_UNEXPECT(LoadLen(nullptr), total_size);
      if (total_size == 0)
        return Unexpected(errc::rdb_file_corrupted);
      if (ExceedsRemainingInput(total_size, "sbf filter size")) {
        return Unexpected(errc::rdb_file_corrupted);
      }

      // This size is fixed and never changes. It acts as a limit of how much to read.
      filter_data.resize(total_size);
      size_t offset = 0;
      SET_OR_UNEXPECT(read_filter_chunks(filter_data, 0), offset);

      if (offset < total_size) {
        DCHECK(ChunkBudgetExhausted()) << "chunk budget not exhausted but filter read ended early";
        pending_read_.sbf_filter = {std::move(filter_data), offset, hash_cnt};
        pending_read_.remaining = num_filters - filters_read;
        return OpaqueObj{std::move(res), RDB_TYPE_SBF};
      }
    } else {
      SET_OR_UNEXPECT(FetchGenericString(), filter_data);
    }

    if (auto ec = append_filter(hash_cnt, std::move(filter_data)))
      return make_unexpected(ec);
  }

  pending_read_.remaining = num_filters - filters_read;
  return OpaqueObj{std::move(res), RDB_TYPE_SBF};
}

auto RdbLoaderBase::ReadSBF() -> io::Result<OpaqueObj> {
  return ReadSBFImpl(false);
}

auto RdbLoaderBase::ReadSBF2() -> io::Result<OpaqueObj> {
  return ReadSBFImpl(true);
}

auto RdbLoaderBase::ReadTOPK() -> io::Result<OpaqueObj> {
  RdbTOPK res;
  uint64_t options;

  // Currently options is a reserved field and set to 0.
  SET_OR_UNEXPECT(LoadLen(nullptr), options);
  if (options != 0)
    return Unexpected(errc::rdb_file_corrupted);

  uint64_t k, width, depth;
  SET_OR_UNEXPECT(LoadLen(nullptr), k);
  SET_OR_UNEXPECT(LoadLen(nullptr), width);
  SET_OR_UNEXPECT(LoadLen(nullptr), depth);

  if ((k == 0) || (width == 0) || (depth == 0) || (k > UINT32_MAX) || (width > UINT32_MAX) ||
      (depth > UINT32_MAX)) {
    LOG(ERROR) << "Invalid TOPK parameters: k=" << k << ", width=" << width << ", depth=" << depth;
    return Unexpected(errc::rdb_file_corrupted);
  }

  // Safely check that width * depth * 4 (sizeof uint32_t) won't overflow size_t
  if (width > (SIZE_MAX / sizeof(uint32_t)) / depth) {
    LOG(ERROR) << "TOPK parameters too large: width=" << width << ", depth=" << depth;
    return Unexpected(errc::rdb_file_corrupted);
  }

  res.k = static_cast<uint32_t>(k);
  res.width = static_cast<uint32_t>(width);
  res.depth = static_cast<uint32_t>(depth);

  SET_OR_UNEXPECT(FetchBinaryDouble(), res.decay);
  if (!std::isfinite(res.decay) || res.decay < 0.0 || res.decay > 1.0) {
    LOG(ERROR) << "Invalid TOPK decay value: " << res.decay;
    return Unexpected(errc::rdb_file_corrupted);
  }

  // Load heap items
  uint64_t heap_size;
  SET_OR_UNEXPECT(LoadLen(nullptr), heap_size);

  // Validate heap size doesn't exceed k (max items we track)
  if (heap_size > k)
    return Unexpected(errc::rdb_file_corrupted);
  if (ExceedsRemainingInput(heap_size, "topk heap size", 2))
    return Unexpected(errc::rdb_file_corrupted);

  res.heap_items.reserve(heap_size);
  for (uint64_t i{}; i < heap_size; ++i) {
    std::string item;
    SET_OR_UNEXPECT(FetchGenericString(), item);
    uint64_t count;
    SET_OR_UNEXPECT(LoadLen(nullptr), count);

    // Validate count fits in uint32_t to prevent silent truncation
    if (count > UINT32_MAX)
      return Unexpected(errc::rdb_file_corrupted);

    res.heap_items.emplace_back(std::move(item), static_cast<uint32_t>(count));
  }

  // Load counter data
  SET_OR_UNEXPECT(FetchGenericString(), res.counters_buffer);

  // Validate counters blob length exactly matches width * depth * sizeof(uint32_t);
  // TOPK::Deserialize only DCHECKs this, so release builds would index past counters_ otherwise.
  if (res.counters_buffer.size() != static_cast<size_t>(res.width) * res.depth * sizeof(uint32_t))
    return Unexpected(errc::rdb_file_corrupted);

  return OpaqueObj{std::move(res), RDB_TYPE_TOPK};
}

io::Result<RdbLoaderBase::OpaqueObj> RdbLoaderBase::ReadCMS() {
  RdbCMS res;

  uint64_t width, depth;
  SET_OR_UNEXPECT(LoadLen(nullptr), width);
  SET_OR_UNEXPECT(LoadLen(nullptr), depth);

  // Validate parameters: must be positive and fit in uint32_t
  if ((width == 0) || (depth == 0) || (width > UINT32_MAX) || (depth > UINT32_MAX)) {
    LOG(ERROR) << "Invalid CMS parameters: width=" << width << ", depth=" << depth;
    return Unexpected(errc::rdb_file_corrupted);
  }

  SET_OR_UNEXPECT(LoadLen(nullptr), res.total_incr_count);

  // Reject dimensions whose counter buffer (num_counters * sizeof(int64_t)) would overflow size_t.
  if (width > (SIZE_MAX / sizeof(int64_t)) / depth)
    return Unexpected(errc::rdb_file_corrupted);

  res.width = static_cast<uint32_t>(width);
  res.depth = static_cast<uint32_t>(depth);
  const size_t num_counters = static_cast<size_t>(width) * depth;
  if (ExceedsRemainingInput(num_counters, "cms counter count", sizeof(int64_t)))
    return Unexpected(errc::rdb_file_corrupted);
  res.counters.resize(num_counters);
  for (size_t i = 0; i < num_counters; ++i) {
    uint64_t raw;
    auto ec = FetchBuf(sizeof(raw), &raw);
    if (ec)
      return make_unexpected(ec);
    res.counters[i] = static_cast<int64_t>(base::LE::LoadT<uint64_t>(&raw));
  }

  return OpaqueObj{std::move(res), RDB_TYPE_CMS};
}

io::Result<RdbLoaderBase::OpaqueObj> RdbLoaderBase::ReadCuckoo() {
  RdbCuckoo res;
  uint64_t num_filters = 0;

  if (!pending_read_.cf_filter.has_value() && pending_read_.remaining == 0) {
    uint64_t slots_per_bucket, max_iterations, expansion;
    SET_OR_UNEXPECT(LoadLen(nullptr), slots_per_bucket);
    SET_OR_UNEXPECT(LoadLen(nullptr), max_iterations);
    SET_OR_UNEXPECT(LoadLen(nullptr), expansion);

    if (slots_per_bucket == 0 || slots_per_bucket > UINT8_MAX || max_iterations == 0 ||
        max_iterations > UINT16_MAX || expansion > UINT16_MAX ||
        (expansion != 0 && !absl::has_single_bit(expansion))) {
      LOG(ERROR) << "Invalid Cuckoo filter parameters: slots_per_bucket=" << slots_per_bucket
                 << ", max_iterations=" << max_iterations << ", expansion=" << expansion;
      return Unexpected(errc::rdb_file_corrupted);
    }
    res.slots_per_bucket = static_cast<uint8_t>(slots_per_bucket);
    res.max_iterations = static_cast<uint16_t>(max_iterations);
    res.expansion = static_cast<uint16_t>(expansion);

    SET_OR_UNEXPECT(LoadLen(nullptr), res.num_buckets);
    if (!absl::has_single_bit(res.num_buckets))
      return Unexpected(errc::rdb_file_corrupted);

    SET_OR_UNEXPECT(LoadLen(nullptr), res.num_items);
    SET_OR_UNEXPECT(LoadLen(nullptr), res.num_deletes);

    SET_OR_UNEXPECT(LoadLen(nullptr), num_filters);
    if (num_filters == 0)
      return Unexpected(errc::rdb_file_corrupted);
    pending_read_.cf_slots_per_bucket = res.slots_per_bucket;
  } else {
    num_filters = pending_read_.remaining;
    pending_read_.remaining = 0;
  }

  auto read_cf_chunks = [&](std::string& data, size_t start_offset) -> io::Result<size_t> {
    const size_t total = data.size();
    size_t curr_offset = start_offset;
    while (curr_offset < total && !ChunkBudgetExhausted()) {
      uint64_t chunk_size;
      SET_OR_UNEXPECT(LoadLen(nullptr), chunk_size);
      if (chunk_size == 0 || chunk_size > total - curr_offset)
        return Unexpected(errc::rdb_file_corrupted);
      if (auto ec = FetchBuf(chunk_size, data.data() + curr_offset))
        return make_unexpected(ec);
      curr_offset += chunk_size;
    }
    return curr_offset;
  };

  if (pending_read_.cf_filter) {
    auto& cf_st = *pending_read_.cf_filter;
    SET_OR_UNEXPECT(read_cf_chunks(cf_st.filter_data, cf_st.offset), cf_st.offset);
    if (cf_st.offset < cf_st.filter_data.size()) {
      pending_read_.remaining = num_filters;
      return OpaqueObj{std::move(res), RDB_TYPE_CUCKOO};
    }
    if (cf_st.filter_data.empty() || cf_st.filter_data.size() % cf_st.slots_per_bucket != 0)
      return Unexpected(errc::rdb_file_corrupted);
    res.filters.push_back(std::move(cf_st.filter_data));
    pending_read_.cf_filter.reset();
    --num_filters;
  }

  // If the previous filter is complete and there are more start the next one
  const uint8_t spb = pending_read_.cf_slots_per_bucket;
  if (spb == 0)
    return Unexpected(errc::rdb_file_corrupted);
  if (ExceedsRemainingInput(num_filters, "cuckoo filter count", 2))
    return Unexpected(errc::rdb_file_corrupted);
  res.filters.reserve(num_filters);
  for (; num_filters > 0 && !ChunkBudgetExhausted(); --num_filters) {
    uint64_t total_size;
    SET_OR_UNEXPECT(LoadLen(nullptr), total_size);
    if (total_size == 0 || total_size % spb != 0)
      return Unexpected(errc::rdb_file_corrupted);
    if (ExceedsRemainingInput(total_size, "cuckoo filter size"))
      return Unexpected(errc::rdb_file_corrupted);

    std::string blob(total_size, '\0');
    size_t offset = 0;
    SET_OR_UNEXPECT(read_cf_chunks(blob, 0), offset);

    if (offset < total_size) {
      pending_read_.cf_filter = {std::move(blob), offset, spb};
      pending_read_.remaining = num_filters;
      return OpaqueObj{std::move(res), RDB_TYPE_CUCKOO};
    }
    res.filters.push_back(std::move(blob));
  }

  pending_read_.remaining = num_filters;
  return OpaqueObj{std::move(res), RDB_TYPE_CUCKOO};
}

template <typename T> auto RdbLoaderBase::FetchInt() -> Result<T> {
  RDB_TRY(EnsureRead(sizeof(T)));

  char buf[16];
  RDB_TRY(ConsumeChunkBudget(sizeof(T)));
  mem_buf_->ReadAndConsume(sizeof(T), buf);

  return base::LE::LoadT<std::make_unsigned_t<T>>(buf);
}

auto RdbLoaderBase::FetchType() -> Result<uint8_t> {
  return FetchInt<uint8_t>();
}

// -------------- RdbLoader   ----------------------------

struct RdbLoader::ObjSettings {
  long long now;           // current epoch time in ms.
  int64_t expiretime = 0;  // expire epoch time in ms
  uint32_t mc_flags = 0;

  bool has_expired = false;

  bool is_sticky = false;
  bool has_mc_flags = false;

  void Reset() {
    mc_flags = expiretime = 0;
    has_expired = false;
    is_sticky = false;
    has_mc_flags = false;
  }

  void SetExpire(int64_t val) {
    expiretime = val;
    has_expired = (val <= now);
  }

  ObjSettings() = default;
};

// State needed to resume loading a chunked value after the first tagged chunk.
// The first chunk carries the object type and key. Continuation chunks carry only payload,
// so we keep the object type, key, db, settings, and pending read.
struct RdbLoader::StreamState {
  std::string key;
  DbIndex db_index;
  int type;
  PendingRead pending_read;
  ObjSettings settings;
};

RdbLoader::RdbLoader(Service* service, RdbLoadContext* load_context, std::string snapshot_id)
    : service_{service},
      load_context_(load_context),
      snapshot_id_(std::move(snapshot_id)),
      rdb_ignore_expiry_{GetFlag(FLAGS_rdb_ignore_expiry)},
      deserialize_hnsw_index_{GetFlag(FLAGS_deserialize_hnsw_index)},
      script_mgr_{service == nullptr ? nullptr : service->script_mgr()},
      shard_buf_{shard_set->size()},
      expired_skipped_(shard_set->size(), 0) {
}

RdbLoader::~RdbLoader() {
  while (true) {
    Item* item = item_queue_.Pop();
    if (item == nullptr)
      break;
    delete item;
  }

  // Decommit local memory.
  // We create an RdbLoader for each thread, so each one will Decommit for itself after
  // full sync ends (since we explicitly reset the RdbLoader).
  auto* tlocal = ServerState::tlocal();
  tlocal->DecommitMemory(ServerState::kAllMemory);
}

error_code RdbLoader::Load(io::Source* src) {
  Error err = LoadImpl(src);
  if (!err)
    return kOk;
  // Cancel() shuts the socket after raising stop_early_: any read error is a consequence.
  if (stop_early_ && !*ec_) {
    err = Fail(std::move(err)) << "stop() requested";
    LOG(INFO) << "RDB load stopped: " << err.Format();
  } else {
    LOG(WARNING) << "RDB load failed: " << err.Format();
  }
  return err;
}

auto RdbLoader::LoadImpl(io::Source* src) -> Error {
  CHECK(!src_ && src);

  is_tiered_enabled_ =
      shard_set->Await(0, [] { return EngineShard::tlocal()->tiered_storage() != nullptr; });

  absl::Time start = absl::Now();
  src_ = src;

  IoBuf::Bytes bytes = mem_buf_->AppendBuffer();
  io::Result<size_t> read_sz = src_->ReadAtLeast(bytes, 9);
  if (!read_sz)
    return Fail(read_sz.error()) << "reading header";

  bytes_read_ = *read_sz;
  if (bytes_read_ < 9)
    return Fail(errc::wrong_signature) << "header too short: " << bytes_read_;

  mem_buf_->CommitWrite(bytes_read_);

  const bool is_valkey = memcmp(mem_buf_->InputBuffer().data(), "VALKEY", 6) == 0;
  {
    auto cb = mem_buf_->InputBuffer();

    const size_t magic_size = is_valkey ? 6 : 5;
    if (!is_valkey && memcmp(cb.data(), "REDIS", 5) != 0)
      return Fail(errc::wrong_signature)
             << "bad header '" << absl::CHexEscape(io::View(cb.first(9))) << "'";

    char buf[64] = {0};
    ::memcpy(buf, cb.data() + magic_size, 9 - magic_size);

    rdb_version_ = atoi(buf);
    // Accept newer versions when their types and opcodes are supported.
    if (rdb_version_ < (is_valkey ? RDB_VERSION_VALKEY : 5))
      return Fail(errc::bad_version)
             << (is_valkey ? "valkey" : "redis") << " version " << rdb_version_
             << ", minimum versions: redis 5, valkey " << RDB_VERSION_VALKEY;

    mem_buf_->ConsumeInput(9);
  }

  if (source_limit_ == SIZE_MAX && size_provider_) {
    if (size_t file_size = size_provider_(); file_size > 0) {
      source_limit_ = file_size;
    } else {
      LOG(ERROR) << "Source size unresolved after the first read";
      return std::make_error_code(std::errc::io_error);
    }
  }

  int type;

  /* Key-specific attributes, set by opcodes before the key type. */
  ObjSettings settings;
  settings.now = GetCurrentTimeMs();
  size_t keys_loaded = 0;
  bool expect_empty_chunks = false;
  bool had_pending_chunks_at_eof = false;

  auto cleanup = absl::Cleanup([&] { FinishLoad(start, &keys_loaded, expect_empty_chunks); });

  // Increment local one if it exists
  if (EngineShard* es = EngineShard::tlocal(); es) {
    GetCurrentDbSlice().IncrLoadInProgress();
  }

  auto unsupported_type_ctx = [&](int type) {
    return absl::StrCat("unsupported type or opcode ", type, " in ",
                        is_df_snapshot_ ? "dragonfly"
                        : is_valkey     ? "valkey"
                                        : "redis",
                        " version ", rdb_version_, " after key '",
                        absl::CHexEscape(last_key_loaded_), "'");
  };
  auto unsupported_type = [&](int type) -> Error {
    return Fail(errc::invalid_rdb_type) << unsupported_type_ctx(type);
  };

  // Dragonfly snapshots predating df-ver use version 9, before Redis reused our type IDs.
  bool allow_df_extensions = !is_valkey && rdb_version_ == 9;

  // With --aof, a shutdown stops the load as stop() does: the next start restores the AOF again.
  // Without it, shutdown waits, since its save writes the loaded dataset.
  const bool stop_on_shutdown = absl::GetFlag(FLAGS_aof);
  while (!stop_early_.load(memory_order_relaxed)) {
    if (stop_on_shutdown && ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN) {
      stop_early_ = true;
      break;
    }
    if (pause_) {
      ThisFiber::SleepFor(100ms);
      continue;
    }

    /* Read type. */
    RDB_TRY_SET(FetchType(), type) << "record boundary, offset " << bytes_read_;

    DVLOG(3) << "Opcode type: " << type;

    // Dragonfly reserves 200-240 for its own opcodes. Other producers may reuse these IDs.
    if (!allow_df_extensions && type >= 200 && type <= 240)
      return unsupported_type(type);

    /* Handle special types. */
    if (type == RDB_OPCODE_EXPIRETIME)
      return unsupported_type(type);

    if (type == RDB_OPCODE_EXPIRETIME_MS) {
      int64_t val;
      /* EXPIRETIME_MS: milliseconds precision expire times introduced
       * with RDB v3. Like EXPIRETIME but no with more precision. */
      RDB_TRY_SET(FetchInt<int64_t>(), val) << "EXPIRETIME_MS";
      if (!rdb_ignore_expiry_) {
        settings.SetExpire(val);
      }
      continue; /* Read next opcode. */
    }

    if (type == RDB_OPCODE_DF_MASK) {
      uint32_t mask;
      RDB_TRY_SET(FetchInt<uint32_t>(), mask) << "DF_MASK";
      settings.is_sticky = mask & DF_MASK_FLAG_STICKY;
      settings.has_mc_flags = mask & DF_MASK_FLAG_MC_FLAGS;
      if (settings.has_mc_flags) {
        RDB_TRY_SET(FetchInt<uint32_t>(), settings.mc_flags) << "DF_MASK mc_flags";
      }
      continue; /* Read next opcode. */
    }

    if (type == RDB_OPCODE_FREQ) {
      /* FREQ: LFU frequency. */
      FetchInt<uint8_t>();  // IGNORE
      continue;             /* Read next opcode. */
    }

    if (type == RDB_OPCODE_IDLE) {
      /* IDLE: LRU idle time. */
      uint64_t idle;
      RDB_TRY_SET(LoadLen(nullptr), idle) << "IDLE";
      (void)idle;
      continue; /* Read next opcode. */
    }

    if (type == RDB_OPCODE_EOF) {
      if (mem_buf_ != &origin_mem_buf_) {
        LOG(ERROR) << "eof inside a compressed blob";
        return RdbError(errc::rdb_file_corrupted);
      }
      if (current_chunk_state_)
        LOG(WARNING) << "eof seen while a previous chunk is not yet finished, stream id "
                     << current_chunk_state_->stream_id << ", remaining bytes "
                     << current_chunk_state_->remaining_payload_bytes
                     << ", pending stream states: " << stream_states_.size();

      if (!stream_states_.empty()) {
        LOG(WARNING) << "eof seen while pending stream states: " << stream_states_.size();
      }
      had_pending_chunks_at_eof = current_chunk_state_.has_value() || !stream_states_.empty();
      current_chunk_state_.reset();
      stream_states_.clear();
      /* EOF: End of file, exit the main loop. */
      break;
    }

    if (type == RDB_OPCODE_FULLSYNC_END) {
      VLOG(2) << "Read RDB_OPCODE_FULLSYNC_END rss="
              << strings::HumanReadableNumBytes(rss_mem_current.load(std::memory_order_relaxed));
      RDB_TRY(EnsureRead(8)) << "FULLSYNC_END";
      RDB_TRY(ConsumeInput(8)) << "FULLSYNC_END";  // ignore 8 bytes

      if (full_sync_cut_cb) {
        FlushAllShards();  // Flush as the handler awakes post load handlers
        full_sync_cut_cb();
      }
      continue;
    }

    if (type == RDB_OPCODE_JOURNAL_OFFSET) {
      VLOG(1) << "Read RDB_OPCODE_JOURNAL_OFFSET";
      uint64_t journal_offset;
      RDB_TRY_SET(FetchInt<uint64_t>(), journal_offset) << "JOURNAL_OFFSET";
      VLOG(1) << "Got offset " << journal_offset;
      journal_offset_ = journal_offset;
      continue;
    }

    if (type == RDB_OPCODE_SELECTDB) {
      unsigned dbid = 0;

      /* SELECTDB: Select the specified database. */
      RDB_TRY_SET(LoadLen(nullptr), dbid) << "SELECTDB";

      if (dbid > GetFlag(FLAGS_dbnum))
        return Fail(errc::bad_db_index) << "db " << dbid << " > --dbnum " << GetFlag(FLAGS_dbnum);

      DVLOG(2) << "Select DB: " << dbid;
      for (unsigned i = 0; i < shard_set->size(); ++i) {
        // we should flush pending items before switching dbid.
        FlushShardAsync(i);

        // Active database if not existed before.
        shard_set->Add(i, [dbid] { GetCurrentDbSlice().ActivateDb(dbid); });
      }

      cur_db_index_ = dbid;
      if (EngineShard::tlocal()) {  // because we sometimes create entries inline.
        GetCurrentDbSlice().ActivateDb(dbid);
      }
      continue; /* Read next opcode. */
    }

    if (type == RDB_OPCODE_RESIZEDB) {
      /* RESIZEDB: Hint about the size of the keys in the currently
       * selected data base, in order to avoid useless rehashing. */
      uint64_t db_size, expires_size;
      RDB_TRY_SET(LoadLen(nullptr), db_size) << "RESIZEDB";
      RDB_TRY_SET(LoadLen(nullptr), expires_size) << "RESIZEDB";

      VLOG(1) << "RESIZEDB: db_size=" << db_size << ", expires_size=" << expires_size;

      // We do not use this information because it is not possible to easily preallocate
      // dash tables based on this information. Moreover, number of shards can change
      // between the original shard set and the loading server.
      continue; /* Read next opcode. */
    }

    if (type == RDB_OPCODE_AUX) {
      RDB_TRY(HandleAux()) << "AUX";
      allow_df_extensions |= is_df_snapshot_;
      continue; /* Read type again. */
    }

    if (type == RDB_OPCODE_MODULE_AUX) {
      uint64_t module_id;
      RDB_TRY_SET(LoadLen(nullptr), module_id) << "MODULE_AUX";
      string module_name = ModuleTypeName(module_id);

      LOG(WARNING) << "WARNING: Skipping data for module " << module_name;
      RDB_TRY(SkipModuleAuxData()) << "MODULE_AUX " << module_name;
      continue;
    }

    if (type == RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START ||
        type == RDB_OPCODE_COMPRESSED_LZ4_BLOB_START) {
      if (mem_buf_ != &origin_mem_buf_) {
        LOG(ERROR) << "nested compressed blob";
        return RdbError(errc::rdb_file_corrupted);
      }
      RDB_TRY(HandleCompressedBlob(type)) << "COMPRESSED_BLOB_START";
      continue;
    }

    if (type == RDB_OPCODE_COMPRESSED_BLOB_END) {
      if (mem_buf_ == &origin_mem_buf_) {
        LOG(ERROR) << "compressed blob end without a blob";
        return RdbError(errc::rdb_file_corrupted);
      }
      RDB_TRY(HandleCompressedBlobFinish()) << "COMPRESSED_BLOB_END";
      continue;
    }

    if (type == RDB_OPCODE_JOURNAL_BLOB) {
      FlushAllShards();  // Always flush before applying incremental on top
      RDB_TRY(HandleJournalBlob(service_)) << "JOURNAL_BLOB";
      continue;
    }

    if (type == RDB_OPCODE_SLOT_INFO) {
      [[maybe_unused]] uint64_t slot_id;
      RDB_TRY_SET(LoadLen(nullptr), slot_id) << "SLOT_INFO";
      [[maybe_unused]] uint64_t slot_size;
      RDB_TRY_SET(LoadLen(nullptr), slot_size) << "SLOT_INFO";
      [[maybe_unused]] uint64_t expires_slot_size;
      RDB_TRY_SET(LoadLen(nullptr), expires_slot_size) << "SLOT_INFO";
      continue;
    }

    if (type == RDB_OPCODE_VECTOR_INDEX) {
      RDB_TRY(HandleVectorIndex()) << "VECTOR_INDEX";
      continue;
    }

    if (type == RDB_OPCODE_SHARD_DOC_INDEX) {
      RDB_TRY(HandleShardDocIndex()) << "SHARD_DOC_INDEX";
      continue;
    }

    if (type == RDB_OPCODE_TAGGED_CHUNK) {
      ActiveTaggedChunk state;
      RDB_TRY_SET(FetchInt<uint32_t>(), state.stream_id);
      RDB_TRY_SET(FetchInt<uint32_t>(), state.remaining_payload_bytes);
      if (state.stream_id == 0 || state.remaining_payload_bytes == 0)
        return Fail(errc::rdb_file_corrupted)
               << "bad chunk header " << state.stream_id << "/" << state.remaining_payload_bytes;

      current_chunk_state_ = state;

      // A known stream id means this is a continuation chunk containing payload only.
      // Otherwise this is the first chunk of a new object, and the normal object-loading
      // path below will read its type and key.
      if (stream_states_.contains(current_chunk_state_->stream_id)) {
        RDB_TRY(LoadValueChunk()) << "TAGGED_CHUNK stream " << state.stream_id;
        RDB_TRY(FinalizeCurrentChunkIfNeeded()) << "TAGGED_CHUNK stream " << state.stream_id;
      }
      continue;
    }

    // Redis uses some of the same IDs as Dragonfly and Valkey for different encodings.
    bool supported_type =
        is_valkey ? __rdbIsObjectType(type) || type == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS
        : allow_df_extensions ? rdbIsObjectTypeDF(type)
                              : rdbIsObjectTypeRedis(type);
    if (!supported_type)
      return unsupported_type(type);

    ++keys_loaded;
    if (auto err = LoadKeyValPair(type, &settings); err) {
      if (err.ec == RdbError(errc::invalid_rdb_type))
        return Fail(std::move(err)) << unsupported_type_ctx(type);
      if (err.ec != RdbError(errc::empty_key))
        return Fail(std::move(err)) << "keys loaded " << keys_loaded;
      // Nothing is left of the value to consume; skip the key and keep loading.
      LOG(WARNING) << "Skipping empty key: " << absl::CHexEscape(last_key_loaded_);
    }

    VLOG(2) << "LoadKeyValPair key=" << last_key_loaded_ << " rdb_type=" << type
            << " db= " << cur_db_index_;
    settings.Reset();
    RDB_TRY(FinalizeCurrentChunkIfNeeded())
        << "after key '" << absl::CHexEscape(last_key_loaded_) << "'";
  }  // main load loop

  DVLOG(1) << "RdbLoad loop finished";

  // Drain and wait so a corruption that sets stop_early_ surfaces here, not in the deferred flush.
  FlushAndWaitShards();

  if (stop_early_) {
    // stop()/Cancel() raises stop_early_ without an error; don't report an aborted load as success.
    if (std::error_code ec = *ec_)
      return Fail(ec) << "shard error";
    return Fail(std::make_error_code(std::errc::operation_canceled));
  }

  /* Verify the checksum if RDB version is >= 5 */
  RDB_TRY(VerifyChecksum()) << "checksum";

  expect_empty_chunks = !had_pending_chunks_at_eof;
  return kOk;
}

void RdbLoader::DiscardChunkedValuesOnFinish(bool expect_empty_chunks) {
  using Values = std::vector<std::unique_ptr<PrimeValue>>;
  std::vector<Values> by_shard(shard_set->size());
  {
    std::unique_lock l{now_chunked_mu_};
    for (auto& [key, pv] : now_chunked_)
      by_shard[Shard(std::get<string>(key), shard_set->size())].push_back(std::move(pv));
    now_chunked_.clear();
  }

  BlockingCounter bc{0};
  for (ShardId sid = 0; sid < by_shard.size(); ++sid) {
    auto& values = by_shard[sid];
    if (values.empty())
      continue;

    if (expect_empty_chunks) {
      LOG(ERROR) << "unexpected " << values.size()
                 << " values found in chunk map on RDB load finish";
    } else {
      LOG(INFO) << "discarding " << values.size()
                << " incomplete chunked values on RDB load finish";
    }
    bc->Add(1);
    shard_set->Add(sid, [values = std::move(values), bc]() mutable {
      values.clear();
      bc->Dec();
    });
  }

  bc->Wait();
}

void RdbLoader::FlushAndWaitShards() {
  BlockingCounter bc(shard_set->size());
  for (unsigned i = 0; i < shard_set->size(); ++i) {
    // Flush the remaining items.
    FlushShardAsync(i);

    // Send sentinel callbacks to ensure that all previous messages have been processed.
    shard_set->Add(i, [bc]() mutable { bc->Dec(); });
  }
  bc->Wait();  // wait for sentinels to report.
  shards_drained_ = true;
}

void RdbLoader::FinishLoad(absl::Time start_time, size_t* keys_loaded, bool expect_empty_chunks) {
  if (!shards_drained_)  // early-return paths skip the in-Load drain
    FlushAndWaitShards();
  // Decrement local one if it exists
  if (EngineShard* es = EngineShard::tlocal(); es) {
    GetCurrentDbSlice().DecrLoadInProgress();
  }

  DiscardChunkedValuesOnFinish(expect_empty_chunks);

  absl::Duration dur = absl::Now() - start_time;
  load_time_ = double(absl::ToInt64Milliseconds(dur)) / 1000;
  keys_loaded_ = *keys_loaded;

  for (unsigned i = 0; i < expired_skipped_.size(); ++i) {
    if (expired_skipped_[i] > 0)
      LOG(INFO) << "Shard " << i << " skipped " << expired_skipped_[i]
                << " sets/hashes whose members all expired";
  }
}

auto RdbLoaderBase::EnsureRead(size_t min_sz) -> Error {
  // In the flow of reading compressed data, we store the uncompressed data to in uncompressed
  // buffer. When parsing entries we call ensure read with 9 bytes to read the length of
  // key/value. If the key/value is very small (less than 9 bytes) the remainded data in
  // uncompressed buffer might contain less than 9 bytes. We need to make sure that we dont read
  // from sink to the uncompressed buffer and therefor in this flow we return here.
  if (mem_buf_ != &origin_mem_buf_) {
    if (mem_buf_->InputLen() < min_sz)
      return RdbError(errc::rdb_file_corrupted);
    return std::error_code{};
  }
  if (mem_buf_->InputLen() >= min_sz)
    return std::error_code{};
  return EnsureReadInternal(min_sz);
}

auto RdbLoaderBase::EnsureReadInternal(size_t min_to_read) -> Error {
  // We need to include what we already read inside Input buffer. Otherwise we might expect to read
  // more than the minimum
  const size_t min_sz = min_to_read - mem_buf_->InputLen();

  auto out_buf = mem_buf_->AppendBuffer();
  CHECK_GT(out_buf.size(), min_sz);

  // If limit was applied we do not want to read more than needed
  // important when reading from sockets.
  size_t avail = bytes_read_ <= source_limit_ ? source_limit_ - bytes_read_ : 0;
  if (out_buf.size() > avail) {
    out_buf = out_buf.subspan(0, avail);
    if (out_buf.size() < min_sz) {
      LOG(ERROR) << "Truncated source: need " << min_sz << " bytes, " << out_buf.size()
                 << " available";
      return RdbError(errc::rdb_file_corrupted);
    }
  }

  size_t res;
  RDB_TRY_SET(src_->ReadAtLeast(out_buf, min_sz), res) << "offset " << bytes_read_;
  if (res < min_sz)
    return Fail(errc::rdb_file_corrupted) << EofCtx(res, min_sz, bytes_read_);
  DVLOG(2) << "EnsureRead " << res << " bytes";
  bytes_read_ += res;

  DCHECK_LE(bytes_read_, source_limit_);
  mem_buf_->CommitWrite(res);

  return kOk;
}

auto RdbLoaderBase::ConsumeInput(size_t n) -> Error {
  RDB_TRY(ConsumeChunkBudget(n));
  mem_buf_->ConsumeInput(n);
  return kOk;
}

auto RdbLoaderBase::ConsumeChunkBudget(size_t n) -> Error {
  if (!current_chunk_state_)
    return kOk;

  if (n > current_chunk_state_->remaining_payload_bytes)
    return Fail(errc::rdb_chunk_budget_exceeded)
           << "requested " << n << " remaining " << current_chunk_state_->remaining_payload_bytes
           << " stream_id " << current_chunk_state_->stream_id << " offset " << bytes_read_;

  current_chunk_state_->remaining_payload_bytes -= n;
  return kOk;
}

auto RdbLoaderBase::LoadLen(bool* is_encoded) -> Result<uint64_t> {
  if (is_encoded)
    *is_encoded = false;

  RDB_TRY(EnsureRead(1));

  PackedUIntMeta meta{mem_buf_->InputBuffer()[0]};

  RDB_TRY(EnsureRead(1 + meta.ByteSize()));

  auto bytes = mem_buf_->InputBuffer();
  bytes.remove_prefix(1);

  // Read integer.
  uint64_t res;
  RDB_TRY_SET(ReadPackedUInt(meta, bytes), res);

  if (meta.Type() == RDB_ENCVAL && is_encoded)
    *is_encoded = true;

  RDB_TRY(ConsumeInput(1 + meta.ByteSize()));
  return res;
}

error_code RdbLoaderBase::AllocateDecompressOnce(int op_type) {
  if (decompress_impl_) {
    return {};
  }

  if (op_type == RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START) {
    decompress_impl_ = detail::DecompressImpl::CreateZstd();
  } else if (op_type == RDB_OPCODE_COMPRESSED_LZ4_BLOB_START) {
    decompress_impl_ = detail::DecompressImpl::CreateLZ4();
  } else {
    return RdbError(errc::unsupported_operation);
  }
  return {};
}

error_code RdbLoaderBase::SkipModuleAuxData() {
  uint64_t opcode;
  SET_OR_RETURN(LoadLen(nullptr), opcode);  // ignore field 'when_opcode'

  if (opcode != RDB_MODULE_OPCODE_UINT)
    return RdbError(errc::rdb_file_corrupted);

  SET_OR_RETURN(LoadLen(nullptr), opcode);  // ignore field 'when'

  return SkipModuleKeyData();
}

error_code RdbLoaderBase::SkipModuleKeyData() {
  uint64_t opcode;

  while (true) {
    SET_OR_RETURN(LoadLen(nullptr), opcode);

    switch (opcode) {
      case RDB_MODULE_OPCODE_EOF:
        return kOk;  // Module data end

      case RDB_MODULE_OPCODE_SINT:
      case RDB_MODULE_OPCODE_UINT: {
        [[maybe_unused]] uint64_t _;
        SET_OR_RETURN(LoadLen(nullptr), _);
        break;
      }

      case RDB_MODULE_OPCODE_STRING: {
        RdbVariant dest;
        error_code ec = ReadStringObj(&dest);
        if (ec) {
          return ec;
        }
        break;
      }

      case RDB_MODULE_OPCODE_DOUBLE: {
        [[maybe_unused]] double _;
        SET_OR_RETURN(FetchBinaryDouble(), _);
        break;
      }

      default:
        // TODO: handle RDB_MODULE_OPCODE_FLOAT
        LOG(ERROR) << "Unsupported module section: " << opcode;
        return RdbError(errc::rdb_file_corrupted);
    }
  }
}

error_code RdbLoaderBase::HandleCompressedBlob(int op_type) {
  DVLOG(2) << "HandleCompressedBlob: " << op_type;
  RETURN_ON_ERR(AllocateDecompressOnce(op_type));

  // Fetch uncompress blob
  string res;
  SET_OR_RETURN(FetchGenericString(), res);

  // Stop counting payload bytes on decompressed data. At this point the entire payload size must be
  // consumed as it was the compressed blob. We switch to another buffer and must be able to read
  // everything from it without any checks
  RETURN_ON_ERR(FinishCurrentChunk());

  // Decompress blob and switch membuf pointer
  // Last type in the compressed blob is RDB_OPCODE_COMPRESSED_BLOB_END
  // in which we will switch back to the origin membuf (HandleCompressedBlobFinish)
  SET_OR_RETURN(decompress_impl_->Decompress(res, kMaxCompressedBlobSize), mem_buf_);

  return kOk;
}

error_code RdbLoaderBase::HandleCompressedBlobFinish() {
  DVLOG(2) << "HandleCompressedBlobFinish";

  CHECK_NE(&origin_mem_buf_, mem_buf_);
  if (mem_buf_->InputLen() != 0)
    return RdbError(errc::rdb_file_corrupted);
  mem_buf_ = &origin_mem_buf_;
  return kOk;
}

error_code RdbLoaderBase::HandleJournalBlob(Service* service) {
  // Read the number of entries in the journal blob.
  size_t num_entries;
  bool _encoded;
  SET_OR_RETURN(LoadLen(&_encoded), num_entries);

  // Read the journal blob.
  string journal_blob;
  SET_OR_RETURN(FetchGenericString(), journal_blob);

  // Create reader & executor if needed
  if (!journal_reader_)
    journal_reader_ = std::make_unique<JournalReader>(nullptr, 0);

  if (!journal_executor_)
    journal_executor_ = std::make_unique<JournalExecutor>(service);

  io::BytesSource bs{io::Buffer(journal_blob)};
  journal_reader_->SetSource(&bs);

  // Parse and exectue in loop.
  size_t done = 0;
  while (done < num_entries) {
    journal::ParsedEntry entry;
    auto ec = journal_reader_->ReadEntry(&entry);
    if (ec)
      return ec;

    done++;

    if (entry.cmd.empty()) {
      if (entry.opcode == journal::Op::PING) {
        continue;
      }
      return RdbError(errc::rdb_file_corrupted);
    }

    if (absl::EqualsIgnoreCase(entry.cmd[0], "FLUSHALL") ||
        absl::EqualsIgnoreCase(entry.cmd[0], "FLUSHDB")) {
      // Applying a flush* operation in the middle of a load can cause out-of-sync deletions of
      // data that should not be deleted, see https://github.com/dragonflydb/dragonfly/issues/1231
      // By returning an error we are effectively restarting the replication.
      return RdbError(errc::unsupported_operation);
    }

    if (absl::EqualsIgnoreCase(entry.cmd[0], "FT.ALIASADD") ||
        absl::EqualsIgnoreCase(entry.cmd[0], "FT.ALIASUPDATE") ||
        absl::EqualsIgnoreCase(entry.cmd[0], "FT.ALIASDEL")) {
      return RdbError(errc::unsupported_operation);
    }

    DVLOG(2) << "Executing item: " << entry.ToString();
    auto result = journal_executor_->Execute(entry.dbid, entry.cmd);
    if (result != facade::DispatchResult::OK) {
      return RdbError(result == facade::DispatchResult::OOM ? errc::out_of_memory
                                                            : errc::rdb_file_corrupted);
    }
  }

  return std::error_code{};
}

error_code RdbLoader::HandleAux() {
  /* AUX: generic string-string fields. Use to add state to RDB
   * which is backward compatible. Implementations of RDB loading
   * are required to skip AUX fields they don't understand.
   *
   * An AUX field is composed of two strings: key and value. */
  string auxkey, auxval;

  SET_OR_RETURN(FetchGenericString(), auxkey);
  SET_OR_RETURN(FetchGenericString(), auxval);

  if (!auxkey.empty() && auxkey[0] == '%') {
    /* All the fields with a name staring with '%' are considered
     * information fields and are logged at startup with a log
     * level of NOTICE. */
    LOG(INFO) << "RDB '" << auxkey << "': " << auxval;
  } else if (auxkey == "snapshot-id") {
    if (snapshot_id_.empty()) {
      snapshot_id_ = auxval;
    } else if (snapshot_id_ != auxval) {
      return RdbError(errc::incorrect_snapshot_id);
    }
  } else if (auxkey == "repl-stream-db") {
    // TODO
  } else if (auxkey == "repl-id") {
    // TODO
  } else if (auxkey == "repl-offset") {
    // TODO
  } else if (auxkey == "lua") {
    LoadScriptFromAux(std::move(auxval));
  } else if (auxkey == "redis-ver") {
    VLOG(1) << "Loading RDB produced by Redis version " << auxval;
  } else if (auxkey == "df-ver") {
    is_df_snapshot_ = true;
    VLOG(1) << "Loading RDB produced by Dragonfly version " << auxval;
  } else if (auxkey == "ctime") {
    int64_t ctime;
    if (absl::SimpleAtoi(auxval, &ctime)) {
      time_t age = time(NULL) - ctime;
      if (age < 0)
        age = 0;
      VLOG(1) << "RDB age " << strings::HumanReadableElapsedTime(age);
    }
  } else if (auxkey == "used-mem") {
    int64_t usedmem;
    if (absl::SimpleAtoi(auxval, &usedmem)) {
      VLOG(1) << "RDB memory usage when created " << strings::HumanReadableNumBytes(usedmem);
      // We allow 5% tolerance for snapshot used memory
      if (usedmem > (max_memory_limit * 1.05)) {
        if (IsClusterEnabled()) {
          LOG(INFO) << "Allowing to load a snapshot of size " << usedmem
                    << ", despite memory limit of " << max_memory_limit << " due to cluster mode";
        } else if (is_tiered_enabled_) {
          LOG(INFO) << "Allowing to load a snapshot of size " << usedmem
                    << ", despite memory limit of " << max_memory_limit << " due to tiered storage";
        } else {
          LOG(WARNING) << "Could not load snapshot - its used memory is " << usedmem
                       << " but the limit is " << max_memory_limit;
          return RdbError(errc::out_of_memory);
        }
      }
    }
  } else if (auxkey == "aof-preamble") {
    long long haspreamble;
    if (absl::SimpleAtoi(auxval, &haspreamble) && haspreamble) {
      VLOG(1) << "RDB has an AOF tail";
    }
  } else if (auxkey == "redis-bits") {
    /* Just ignored. */
  } else if (auxkey == "search-index" || auxkey == "search-index-resp") {
    LoadSearchIndexDefFromAux(std::move(auxval));
  } else if (auxkey == "search-alias" || auxkey == "search-alias-resp") {
    LoadSearchCommandFromAux(service_, std::move(auxval), "FT.ALIASADD", "search alias");
  } else if (auxkey == "search-synonyms" || auxkey == "search-synonyms-resp") {
    LoadSearchSynonymsFromAux(std::move(auxval));
  } else if (auxkey == "shard-count") {
    uint32_t shard_count;
    if (absl::SimpleAtoi(auxval, &shard_count)) {
      shard_count_ = shard_count;
      load_context_->SetMasterShardCount(shard_count);
    }
  } else if (auxkey == "shard-id") {
    uint32_t shard_id;
    if (absl::SimpleAtoi(auxval, &shard_id)) {
      shard_id_ = shard_id;
    }
  } else if (auxkey == "table-mem") {
    // Recognized snapshot metadata; the loader does not use the table memory estimate.
  } else {
    /* We ignore fields we don't understand, as by AUX field
     * contract. */
    LOG(WARNING) << "Unrecognized RDB AUX field: '" << auxkey << "'";
  }

  return kOk;
}

error_code RdbLoader::VerifyChecksum() {
  uint64_t expected;

  SET_OR_RETURN(FetchInt<uint64_t>(), expected);

  io::Bytes cur_buf = mem_buf_->InputBuffer();

  VLOG(1) << "VerifyChecksum: input buffer len " << cur_buf.size() << ", expected " << expected;

  return kOk;
}

void RdbLoader::FlushShardAsync(ShardId sid) {
  auto& out_buf = shard_buf_[sid];
  if (out_buf.empty())
    return;

  auto cb = [this, ib = std::move(out_buf)] {
    auto& db_slice = GetCurrentDbSlice();

    // Before we start loading, increment LoadInProgress.
    // This is required because FlushShardAsync dispatches to multiple shards, and those shards
    // might have not yet have their state (load in progress) incremented.
    db_slice.IncrLoadInProgress();
    this->LoadItemsBuffer(ib);
    db_slice.DecrLoadInProgress();
  };

  bool preempted = shard_set->Add(sid, std::move(cb));
  VLOG_IF(2, preempted) << "FlushShardAsync was throttled";
}

void RdbLoader::FlushAllShards() {
  for (ShardId i = 0; i < shard_set->size(); i++)
    FlushShardAsync(i);
}

std::error_code RdbLoaderBase::FromOpaque(const OpaqueObj& opaque, LoadConfig config,
                                          PrimeValue* pv) {
  OpaqueObjLoader visitor(opaque.rdb_type, pv, config);
  std::visit(visitor, opaque.obj);

  return visitor.ec();
}

std::error_code RdbLoaderBase::FinishCurrentChunk() {
  if (!current_chunk_state_)
    return kOk;

  if (!ChunkBudgetExhausted()) {
    LOG(ERROR) << "chunk fully consumed but payload bytes remain "
               << current_chunk_state_->remaining_payload_bytes;
    return RdbError(errc::rdb_chunk_payload_remaining);
  }

  current_chunk_state_.reset();
  return kOk;
}

void RdbLoaderBase::CopyStreamId(const StreamID& src, struct streamID* dest) {
  dest->ms = src.ms;
  dest->seq = src.seq;
}

void RdbLoader::CreateObjectOnShard(const DbContext& db_cntx, const Item* item, DbSlice* db_slice) {
  PrimeValue pv;
  PrimeValue* pv_ptr = &pv;
  DbIndex db_ind = db_cntx.db_index;

  LoadConfig config_copy = item->load_config;
  ChunkedKey chunked_key{db_ind, item->key, item->stream_id};

  bool failed_should_cleanup = false;
  absl::Cleanup maybe_remove_chunk_entry = [&] {
    if (!failed_should_cleanup)
      return;
    std::unique_lock l{now_chunked_mu_};
    now_chunked_.erase(chunked_key);
  };

  auto error_msg = [](const auto* item, auto db_ind) {
    return absl::StrCat("Found empty key: ", item->key, " in DB ", db_ind, " rdb_type ",
                        item->val.rdb_type);
  };

  if (item->load_config.chunked && item->load_config.append) {
    std::unique_lock lk{now_chunked_mu_};
    if (auto it = now_chunked_.find(chunked_key); it != now_chunked_.end()) {
      pv_ptr = it->second.get();
    } else {
      // Sets and hashes are deleted when all their entries are expired.
      // If it's the case, set reset append flag and start from scratch.
      bool key_is_not_expired = item->expire_ms == 0 || db_cntx.time_now_ms < item->expire_ms;
      bool is_set_expiry_type = item->val.rdb_type == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS ||
                                item->val.rdb_type == RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED ||
                                item->val.rdb_type == RDB_TYPE_SET_WITH_EXPIRY;
      if (!is_set_expiry_type && key_is_not_expired) {
        LOG(ERROR) << "Count not to find append key '" << item->key << "' in DB " << db_ind;
        return;
      }
      config_copy.append = false;
    }
  }

  if (auto ec = FromOpaque(item->val, config_copy, pv_ptr); ec) {
    failed_should_cleanup = item->load_config.chunked;
    if (ec.value() == errc::value_expired) {
      // hmap and sset values can expire and we ok with it,
      // so we don't set ec_ in this case
      if (!item->load_config.chunked || item->load_config.finalize)
        ++expired_skipped_[db_slice->shard_id()];
      return;
    }
    if (ec.value() == errc::empty_key) {
      auto error = error_msg(item, db_ind);
      if (RdbTypeAllowedEmpty(item->val.rdb_type)) {
        LOG(WARNING) << error;
      } else {
        LOG(ERROR) << error;
      }
      return;
    }
    ec_ = ec;
    LOG(ERROR) << "Could not load value for key '" << absl::CHexEscape(item->key) << "' in DB "
               << db_ind << " " << item->load_config.chunked << " " << item->load_config.append
               << " " << item->val.rdb_type;
    stop_early_ = true;
    return;
  }

  if (item->load_config.chunked) {
    std::unique_lock lk{now_chunked_mu_};
    if (!now_chunked_.contains(chunked_key))
      now_chunked_.emplace(chunked_key, make_unique<PrimeValue>(std::move(pv)));

    if (!item->load_config.finalize)
      return;

    pv = std::move(*now_chunked_.extract(chunked_key).mapped());
  }

  // We need this extra check because we don't return empty_key
  if (!pv.TagAllowsEmptyValue() && pv.Size() == 0) {
    LOG(WARNING) << error_msg(item, db_ind);
    return;
  }

  if (item->expire_ms > 0 && db_cntx.time_now_ms >= item->expire_ms && !KeepExpired()) {
    VLOG(2) << "Expire key on load: " << item->key;
    return;
  }

  auto op_res = db_slice->AddOrUpdate(db_cntx, item->key, std::move(pv), item->expire_ms);
  if (!op_res) {
    LOG(ERROR) << "OOM failed to add key '" << item->key << "' in DB " << db_ind;
    ec_ = RdbError(errc::out_of_memory);
    stop_early_ = true;
    return;
  }

  DbSlice::ItAndUpdater& updater = *op_res;
  updater.it->first.SetSticky(item->is_sticky);
  if (item->has_mc_flags) {
    updater.it->second.SetFlag(true);
    db_slice->SetMCFlag(db_cntx.db_index, updater.it->first, item->mc_flags);
  }

  if (!override_existing_keys_ && !updater.is_new) {
    LOG(WARNING) << "RDB has duplicated key '" << item->key << "' in DB " << db_ind << " of type "
                 << updater.it->second.ObjType();
  }

  if (auto* ts = db_slice->shard_owner()->tiered_storage(); ts) {
    // Finalize the AutoUpdater before stashing. The stash callback may complete
    // (e.g. during the SleepFor yield below) and transform the PrimeValue to external,
    // changing MallocUsed(). If the AutoUpdater ran after that, it would compute a
    // bogus negative memory delta and crash in AccountObjectMemory.
    auto it = updater.it;
    updater.post_updater.Run();
    StashPrimeValue(db_cntx.db_index, item->key, it->first, &it->second, ts, nullptr);

    // Block, if tiered storage is active, but can't keep up
    while (db_slice->shard_owner()->ShouldThrottleForTiering())
      ThisFiber::SleepFor(100us);
  }
}

void RdbLoader::LoadItemsBuffer(const ItemsBuf& ib) {
  EngineShard* es = EngineShard::tlocal();
  const uint64_t now_ms = GetCurrentTimeMs();
  Namespace* ns = &namespaces->GetDefaultNamespace();

  DbSlice& db_slice = ns->GetDbSlice(es->shard_id());
  DCHECK(!db_slice.IsCacheMode());
  for (const auto* item : ib) {
    DbContext db_cntx{ns, item->db_index, now_ms};
    CreateObjectOnShard(db_cntx, item, &db_slice);
    if (stop_early_) {
      // force all items in ib to move into item_queue_ so they can be cleaned up later.
      break;
    }
  }

  // Inserts may garbage-collect expired keys. We run outside a transaction callback, so
  // OnCbFinishBlocking will not send their expired events.
  db_slice.SendQueuedExpiredKeyEvents();

  for (auto* item : ib) {
    item_queue_.Push(item);
  }
}

// Loads the next key/val pair.
//
// Huge objects may be loaded in parts, where only a subset of elements are
// loaded at a time. This reduces the memory required to load huge objects and
// prevents LoadItemsBuffer blocking.
auto RdbLoader::LoadKeyValPair(int type, ObjSettings* settings) -> Error {
  std::string key;
  int64_t start = absl::GetCurrentTimeNanos();

  RDB_TRY_SET(ReadKey(), key);
  last_key_loaded_ = key;

  bool finalized = false;
  do {
    RDB_TRY_SET(ReadAndDispatchObject(type, key, *settings, cur_db_index_), finalized)
        << "key '" << absl::CHexEscape(key.substr(0, 64)) << "' type " << type;
  } while (!finalized && CanReadObjectPart() && !stop_early_.load(memory_order_relaxed));

  // If the first tagged chunk did not finish the object, save enough state to resume it when
  // the next chunk with the same stream id arrives.
  if (!finalized && current_chunk_state_) {
    StreamState stream_state{
        .key = std::move(key),
        .db_index = cur_db_index_,
        .type = type,
        .pending_read = std::move(pending_read_),
        .settings = *settings,
    };
    const bool inserted =
        stream_states_.try_emplace(current_chunk_state_->stream_id, std::move(stream_state)).second;
    if (!inserted)
      return Fail(errc::rdb_file_corrupted)
             << "duplicate first chunk for stream " << current_chunk_state_->stream_id;
  }

  const int delta_ms = (absl::GetCurrentTimeNanos() - start) / 1000'000;
  LOG_IF(INFO, delta_ms > 1000) << "Took " << delta_ms << " ms to load rdb_type " << type;

  pending_read_ = {};
  return kOk;
}

auto RdbLoader::LoadValueChunk() -> Error {
  if (!current_chunk_state_.has_value())
    return Fail(errc::rdb_file_corrupted) << "chunk without state";

  const auto it = stream_states_.find(current_chunk_state_->stream_id);
  if (it == stream_states_.end())
    return Fail(errc::rdb_file_corrupted) << "missing stream " << current_chunk_state_->stream_id;

  StreamState& state = it->second;

  // Restore the state from the previous chunk
  pending_read_ = std::move(state.pending_read);

  bool finalized = false;
  do {
    RDB_TRY_SET(ReadAndDispatchObject(state.type, state.key, state.settings, state.db_index),
                finalized)
        << "stream " << current_chunk_state_->stream_id << " key '"
        << absl::CHexEscape(state.key.substr(0, 64)) << "'";
  } while (!finalized && CanReadObjectPart() && !stop_early_.load(memory_order_relaxed));

  if (finalized) {
    // done reading this object
    stream_states_.erase(current_chunk_state_->stream_id);
  } else {
    // only pending read changes from chunk -> chunk
    state.pending_read = std::move(pending_read_);
  }

  pending_read_ = {};
  return kOk;
}

auto RdbLoader::ReadAndDispatchObject(int object_type, std::string& key,
                                      const ObjSettings& obj_settings, DbIndex db_index)
    -> Result<bool> {
  const ShardId sid = Shard(key, shard_set->size());
  bool run_inlined = EngineShard::tlocal() && EngineShard::tlocal()->shard_id() == sid;
  Item local_item, *item = &local_item;

  // If we run non-inlined, take an item from the queue
  if (!run_inlined) {
    if (item = item_queue_.Pop(); item == nullptr)
      item = new Item;
  }

  auto cleanup = absl::Cleanup([item, run_inlined] {
    if (!run_inlined)
      delete item;
  });

  // The caller restores pending_read_ for continuation chunks.
  // If it is already non-empty, this call appends to an existing partially built object.
  const bool was_appending = pending_read_.remaining != 0;

  // Read a part of the object. Updates remaining items
  if (auto err = ReadObj(object_type, &item->val); err) {
    if (err.ec == RdbError(errc::feature_not_supported)) {
      LOG(WARNING) << "Skipping unsupported key: " << key;
      pending_read_ = {};
      return true;
    }
    return Fail(std::move(err));
  }

  const bool finalized = pending_read_.remaining == 0;

  if (ShouldDiscardKey(key, obj_settings)) {
    pending_read_.reserve = 0;
    return finalized;
  }

  if (GetFlag(FLAGS_rdb_load_dry_run)) {
    return finalized;
  }

  item->load_config = {
      .chunked = was_appending || !finalized,
      .reserve = pending_read_.reserve,
      // append drives create vs. append and stays true for all continuation chunks, including the
      // final one. It is always false for the first chunk.
      .append = was_appending,
      // finalize is the post-read state and tells the caller whether this call finished reading
      // the object or has remaining data to read.
      .finalize = finalized,
  };
  pending_read_.reserve = 0;

  if (finalized) {
    item->key = std::move(key);
  } else {
    item->key = key;
  }

  item->is_sticky = obj_settings.is_sticky;
  item->has_mc_flags = obj_settings.has_mc_flags;
  item->mc_flags = obj_settings.mc_flags;
  item->expire_ms = obj_settings.expiretime;
  item->db_index = db_index;
  item->stream_id = current_chunk_state_ ? current_chunk_state_->stream_id : 0;

  std::move(cleanup).Cancel();

  if (run_inlined) {
    const DbContext db_cntx{&namespaces->GetDefaultNamespace(), db_index, GetCurrentTimeMs()};
    DbSlice& db_slice = db_cntx.GetDbSlice(sid);
    CreateObjectOnShard(db_cntx, item, &db_slice);
    // See LoadItemsBuffer: no transaction callback will send GC expired events for us.
    db_slice.SendQueuedExpiredKeyEvents();
  } else {
    auto& out_buf = shard_buf_[sid];
    out_buf.emplace_back(item);
    constexpr size_t kBufSize = 64;
    if (out_buf.size() >= kBufSize) {
      FlushShardAsync(sid);
    }
  }

  return finalized;
}

bool RdbLoader::ShouldDiscardKey(std::string_view key, const ObjSettings& settings) const {
  if (!load_unowned_slots_ && IsClusterEnabled()) {
    const auto cluster_config = cluster::ClusterConfig::Current();
    if (cluster_config && !cluster_config->IsMySlot(key)) {
      return true;
    }
  }

  /* Check if the key already expired. This function is used when loading
   * an RDB file from disk, either at startup, or when an RDB was
   * received from the master. In the latter case, the master is
   * responsible for key expiry. If we would expire keys here, the
   * snapshot taken by the master may not be reflected on the slave.
   * Similarly if the RDB is the preamble of an AOF file, we want to
   * load all the keys as they are, since the log of operations later
   * assume to work in an exact keyspace state. */
  if (ServerState::tlocal()->is_master && settings.has_expired && !KeepExpired()) {
    VLOG(3) << "Expire key on read: " << key;
    return true;
  }

  return false;
}

void RdbLoader::LoadScriptFromAux(string&& body) {
  ServerState* ss = ServerState::tlocal();
  auto interpreter = ss->BorrowInterpreter();
  absl::Cleanup clean = [ss, interpreter] { ss->ReturnInterpreter(interpreter); };

  if (script_mgr_) {
    auto res = script_mgr_->Insert(body, interpreter);
    if (!res)
      LOG(ERROR) << "Error compiling script";
  }
}

void RdbLoader::LoadSearchIndexDefFromAux(string&& def) {
  LoadSearchCommandFromAux(service_, std::move(def), "FT.CREATE", "index definition", true);
}

error_code RdbLoader::HandleVectorIndex() {
  // HNSW vector index graph data.
  // Binary format: [index_key, enterpoint_node, elements_number,
  //   then for each node (little-endian, ascending internal_id 0..count-1):
  //     internal_id (4 bytes), global_id (8 bytes), level (4 bytes),
  //     for each level (0 to level): links_num (4 bytes) + links (4 bytes each)]
  string index_key;
  SET_OR_RETURN(FetchGenericString(), index_key);

  search::HnswIndexMetadata metadata;
  SET_OR_RETURN(LoadLen(nullptr), metadata.enterpoint_node);

  uint64_t elements_number;
  SET_OR_RETURN(LoadLen(nullptr), elements_number);

  if (!deserialize_hnsw_index_) {
    return SkipVectorIndex(index_key, elements_number);
  }

  DCHECK_GT(shard_count_, 0u);
  // Parse "index_name:field_name" from the composite key.
  size_t colon_pos = index_key.rfind(':');
  string_view index_name{index_key.data(),
                         colon_pos != string::npos ? colon_pos : index_key.size()};
  string_view field_name =
      colon_pos != string::npos ? string_view{index_key.data() + colon_pos + 1} : string_view{};

  if (shard_count_ == shard_set->size()) {
    // Same shard count: restore directly.
    return RestoreVectorIndex(index_key, index_name, field_name, elements_number, metadata);
  }

  // Different shard count: load nodes and defer restoration.
  // Global_ids will be remapped in PerformPostLoad after all key mappings are collected.
  PendingHnswNodes pending{std::string(index_name), std::string(field_name), metadata, {}};
  RETURN_ON_ERR(LoadVectorIndexNodes(elements_number, &pending.nodes));
  LOG(INFO) << "Deferred HNSW index restore for " << index_key << " with " << pending.nodes.size()
            << " nodes (shard count mismatch: " << shard_count_ << " vs " << shard_set->size()
            << ")";
  load_context_->AddPendingHnswNodes(std::move(pending));
  return kOk;
}

error_code RdbLoader::HandleShardDocIndex() {
  // Load ShardDocIndex key-to-DocId mapping.
  // Format: [shard_id, index_name, mapping_count, then for each mapping: key_string, doc_id]
  PendingIndexMapping pim;
  uint32_t shard_id;
  SET_OR_RETURN(LoadLen(nullptr), shard_id);

  SET_OR_RETURN(FetchGenericString(), pim.index_name);

  uint64_t mapping_count;
  SET_OR_RETURN(LoadLen(nullptr), mapping_count);
  if (ExceedsRemainingInput(mapping_count, "doc index mapping count", 2))
    return RdbError(errc::rdb_file_corrupted);
  pim.mappings.reserve(mapping_count);

  for (uint64_t i = 0; i < mapping_count; ++i) {
    string key;
    SET_OR_RETURN(FetchGenericString(), key);
    uint64_t doc_id;
    SET_OR_RETURN(LoadLen(nullptr), doc_id);
    pim.mappings.emplace_back(std::move(key), static_cast<search::DocId>(doc_id));
  }

  if (!deserialize_hnsw_index_) {
    return kOk;
  }
  DCHECK_GT(shard_count_, 0u);

  VLOG(2) << "Loaded index mapping for shard " << shard_id << " with " << mapping_count
          << " entries";

  // Always store mappings. When shard counts differ, PerformPostLoad will redistribute
  // keys to replica shards and remap global_ids accordingly.
  load_context_->AddPendingIndexMapping(shard_id, std::move(pim));
  return kOk;
}

std::error_code RdbLoader::FinalizeCurrentChunkIfNeeded() {
  if (stop_early_.load(memory_order_relaxed))
    return kOk;
  return FinishCurrentChunk();
}

error_code RdbLoader::LoadVectorIndexNodes(uint64_t elements_number,
                                           std::vector<search::HnswNodeData>* nodes) {
  if (ExceedsRemainingInput(elements_number, "vector index node count", 16))
    return RdbError(errc::rdb_file_corrupted);
  nodes->reserve(elements_number);
  for (uint64_t elem = 0; elem < elements_number; ++elem) {
    search::HnswNodeData node;
    SET_OR_RETURN(FetchInt<uint32_t>(), node.internal_id);
    SET_OR_RETURN(FetchInt<uint64_t>(), node.global_id);
    uint32_t raw_level;
    SET_OR_RETURN(FetchInt<uint32_t>(), raw_level);
    if (ExceedsRemainingInput(raw_level + 1ULL, "vector index level count", sizeof(uint32_t)))
      return RdbError(errc::rdb_file_corrupted);
    node.level = static_cast<int>(raw_level);

    node.levels_links.resize(node.level + 1);
    for (int lvl = 0; lvl <= node.level; ++lvl) {
      uint32_t links_num;
      SET_OR_RETURN(FetchInt<uint32_t>(), links_num);
      if (ExceedsRemainingInput(links_num, "vector index link count", sizeof(uint32_t)))
        return RdbError(errc::rdb_file_corrupted);
      node.levels_links[lvl].resize(links_num);
      for (uint32_t i = 0; i < links_num; ++i) {
        SET_OR_RETURN(FetchInt<uint32_t>(), node.levels_links[lvl][i]);
      }
    }
    nodes->push_back(std::move(node));
  }
  return {};
}

error_code RdbLoader::RestoreVectorIndex(string_view index_key, string_view index_name,
                                         string_view field_name, uint64_t elements_number,
                                         const search::HnswIndexMetadata& metadata) {
#ifdef WITH_SEARCH
  // Look up the HNSW index in the global registry. It should exist from FT.CREATE in aux.
  auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(index_name, field_name);
  if (!hnsw_index) {
    LOG(ERROR) << "HNSW index not found for restoration: " << index_key;
    return SkipVectorIndex(index_key, elements_number);
  }

  std::vector<search::HnswNodeData> nodes;
  RETURN_ON_ERR(LoadVectorIndexNodes(elements_number, &nodes));

  if (nodes.empty())
    return {};

  if (!hnsw_index->RestoreFromNodes(nodes, metadata)) {
    LOG(WARNING) << "HNSW graph restore rejected for " << index_key
                 << "; index will be rebuilt from keyspace";
    return {};
  }
  LOG(INFO) << "Restored HNSW index " << index_key << " with " << nodes.size() << " nodes";
  return {};
#else
  return SkipVectorIndex(index_key, elements_number);
#endif
}

error_code RdbLoader::SkipVectorIndex(string_view index_key, uint64_t elements_number) {
  for (uint64_t elem = 0; elem < elements_number; ++elem) {
    SET_OR_RETURN(FetchInt<uint32_t>(), std::ignore);  // internal_id
    SET_OR_RETURN(FetchInt<uint64_t>(), std::ignore);  // global_id
    uint32_t raw_level;
    SET_OR_RETURN(FetchInt<uint32_t>(), raw_level);
    int level = static_cast<int>(raw_level);

    for (int lvl = 0; lvl <= level; ++lvl) {
      uint32_t links_num;
      SET_OR_RETURN(FetchInt<uint32_t>(), links_num);
      for (uint32_t i = 0; i < links_num; ++i) {
        SET_OR_RETURN(FetchInt<uint32_t>(), std::ignore);
      }
    }
  }

  if (elements_number > 0) {
    LOG(INFO) << "Skipping HNSW vector index restore: " << index_key
              << " elements_number=" << elements_number << " shard_count_=" << shard_count_
              << " current_shards=" << shard_set->size() << ". Index will be rebuilt from data.";
  }
  return {};
}

void RdbLoader::LoadSearchSynonymsFromAux(string&& def) {
  load_context_->AddPendingSynonymCommand(std::move(def));
}

}  // namespace dfly
