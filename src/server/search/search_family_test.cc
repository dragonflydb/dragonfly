// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/search/search_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/types/span.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <map>
#include <set>
#include <string_view>

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/detail/gen_utils.h"
#include "facade/error.h"
#include "facade/facade_test.h"
#include "facade/resp_parser.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/journal/journal.h"
#include "server/search/doc_index.h"
#include "server/search/global_hnsw_index.h"
#include "server/test_utils.h"

using namespace testing;
using namespace std;
using namespace util;
using namespace facade;

ABSL_DECLARE_FLAG(bool, search_reject_legacy_field);
ABSL_DECLARE_FLAG(size_t, search_query_string_bytes);
ABSL_DECLARE_FLAG(bool, use_numeric_range_tree);

namespace {

// Verify and extract score field from vector search result
auto vector_score = [](std::string_view score_name, const RespExpr::Vec& score_field) -> float {
  EXPECT_THAT(score_field.size(), 2);
  EXPECT_THAT(score_field[0].GetString(), score_name);
  float score;
  bool success = absl::SimpleAtof(score_field[1].GetView(), &score);
  EXPECT_TRUE(success);
  return score;
};

auto map_score = [](std::string_view score_name, const RespExpr::Vec& fields) -> float {
  for (size_t i = 0; i + 1 < fields.size(); i += 2) {
    if (fields[i].GetString() == score_name) {
      if (float score = 0.0f; absl::SimpleAtof(fields[i + 1].GetView(), &score)) {
        return score;
      } else {
        ADD_FAILURE() << "Could not parse score field: " << score_name;
        return 0.0f;
      }
    }
  }
  ADD_FAILURE() << "Score field not found: " << score_name;
  return -1.0f;
};

auto map_string = [](std::string_view field_name, const RespExpr::Vec& fields) -> std::string {
  for (size_t i = 0; i + 1 < fields.size(); i += 2) {
    if (fields[i].GetString() == field_name)
      return std::string{fields[i + 1].GetView()};
  }
  ADD_FAILURE() << "Field not found: " << field_name;
  return {};
};

// Helper to convert float arrays to binary format.
auto FloatVec = []<typename... Args>(Args... args) -> string {
  string result;
  result.reserve(sizeof(float) * sizeof...(args));
  auto append = [&result](float value) {
    result.append(reinterpret_cast<const char*>(&value), sizeof(value));
  };
  (append(static_cast<float>(args)), ...);
  return result;
};
auto Vec3ToBytes = FloatVec;

// Helpers shared by FT.HYBRID tests.
// FT.HYBRID response layout: {total_results: N, results: [...], warnings: [], execution_time: "X"}
// In RESP2 the map is flattened to an array of 8 elements.
auto FloatVec1 = FloatVec;

auto HybridTotal = [](const RespExpr& resp) -> int64_t {
  if (resp.type != RespExpr::ARRAY || resp.GetVec().size() < 2)
    return -1;
  return resp.GetVec()[1].GetInt().value_or(-1);
};

auto HybridDocs = [](const RespExpr& resp) -> const RespExpr::Vec* {
  if (resp.type != RespExpr::ARRAY || resp.GetVec().size() < 4)
    return nullptr;
  if (resp.GetVec()[3].type != RespExpr::ARRAY)
    return nullptr;
  return &resp.GetVec()[3].GetVec();
};

auto HybridKeys = [](const RespExpr& resp) -> vector<string> {
  const auto* docs = HybridDocs(resp);
  if (!docs)
    return {};
  vector<string> keys;
  for (const auto& doc : *docs) {
    if (doc.type != RespExpr::ARRAY)
      continue;
    const auto& dv = doc.GetVec();
    for (size_t i = 0; i + 1 < dv.size(); i += 2) {
      if (dv[i].GetString() == "__key") {
        keys.push_back(string{dv[i + 1].GetString()});
        break;
      }
    }
  }
  return keys;
};

auto HybridScore = [](const RespExpr& resp, size_t doc_idx,
                      string_view alias = "__score") -> float {
  const auto* docs = HybridDocs(resp);
  if (!docs || doc_idx >= docs->size())
    return -1.f;
  const auto& dv = (*docs)[doc_idx].GetVec();
  for (size_t i = 0; i + 1 < dv.size(); i += 2) {
    if (dv[i].GetString() == alias) {
      float s = 0.f;
      (void)absl::SimpleAtof(dv[i + 1].GetView(), &s);
      return s;
    }
  }
  return -1.f;
};

auto HybridDocFieldNames = [](const RespExpr& resp, size_t doc_idx) -> set<string> {
  const auto* docs = HybridDocs(resp);
  if (!docs || doc_idx >= docs->size())
    return {};
  set<string> names;
  const auto& dv = (*docs)[doc_idx].GetVec();
  for (size_t i = 0; i + 1 < dv.size(); i += 2)
    names.insert(string{dv[i].GetString()});
  return names;
};

#define ASSERT_HYBRID_RESP(resp)             \
  do {                                       \
    ASSERT_EQ((resp).type, RespExpr::ARRAY); \
    ASSERT_EQ((resp).GetVec().size(), 8u);   \
  } while (false)

}  // namespace

namespace dfly {

class SearchFamilyTest : public BaseFamilyTest {
 protected:
  void CreateFlatHashIdx() {
    Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "d:",
         "SCHEMA",    "title",   "TEXT", "vec",  "VECTOR",          "FLAT", "6",
         "TYPE",      "FLOAT32", "DIM",  "1",    "DISTANCE_METRIC", "L2"});
  }
  void CreateFlatHashIdx3() {
    Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "d:",
         "SCHEMA",    "title",   "TEXT", "vec",  "VECTOR",          "FLAT", "6",
         "TYPE",      "FLOAT32", "DIM",  "3",    "DISTANCE_METRIC", "L2"});
  }
  void CreateHnswHashIdx() {
    Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "h:",
         "SCHEMA",    "title",   "TEXT", "vec",  "VECTOR",          "HNSW", "8",
         "TYPE",      "FLOAT32", "DIM",  "1",    "DISTANCE_METRIC", "L2",   "M",
         "16"});
  }
  // FT.CREATE and FT.ALTER return before IndexBuilder finishes ingesting
  // existing docs, so a follow-up FT.SEARCH can race with it. Poll FT.INFO
  // until ready.
  void WaitForIndexReady(std::string_view name, absl::Duration timeout = absl::Seconds(10)) {
    absl::Time deadline = absl::Now() + timeout;
    while (true) {
      auto resp = Run({"ft.info", name});
      auto arr = resp.GetVec();
      auto it = std::find_if(arr.begin(), arr.end(), [](const auto& e) { return e == "indexing"; });
      ASSERT_NE(it, arr.end()) << "ft.info missing 'indexing' field";
      auto next = it + 1;
      ASSERT_NE(next, arr.end());
      if (next->GetInt() == 0)
        return;
      ASSERT_LE(absl::Now(), deadline) << "Index " << name << " not ready in time";
      ThisFiber::SleepFor(std::chrono::milliseconds(5));
    }
  }

  // d:1..d:4 hold "example" and "com" in email, d:5 and d:6 only outside email, d:7 neither.
  void CreateGluedWordIndex(bool json) {
    const pair<string, string> docs[] = {
        {"jane@example.com", ""}, {"example@com.org", ""},          {"com@example.org", ""},
        {"example-x@y.com", ""},  {"jane@mail.net", "example com"}, {"example", "com"},
        {"john.doe@acme.io", ""},
    };
    string schema = json ? "$.email AS email TEXT NOSTEM $.note AS note TEXT NOSTEM $.vec AS vec"
                         : "email TEXT NOSTEM note TEXT NOSTEM vec";
    EXPECT_EQ(Run(absl::StrCat("FT.CREATE idx ON ", json ? "JSON" : "HASH", " PREFIX 1 d: SCHEMA ",
                               schema, " VECTOR ", json ? "HNSW" : "FLAT",
                               " 6 TYPE FLOAT32 DIM 1 DISTANCE_METRIC L2")),
              "OK");
    for (size_t i = 0; i < std::size(docs); ++i) {
      const auto& [email, note] = docs[i];
      string key = absl::StrCat("d:", i + 1);
      if (json) {
        string note_json = note.empty() ? "" : absl::StrCat(R"(,"note":")", note, R"(")");
        Run({"JSON.SET", key, "$",
             absl::StrCat(R"({"email":")", email, R"(")", note_json, R"(,"vec":[)", i + 1, "]}")});
      } else if (note.empty()) {
        Run({"HSET", key, "email", email, "vec", FloatVec1(i + 1)});
      } else {
        Run({"HSET", key, "email", email, "note", note, "vec", FloatVec1(i + 1)});
      }
    }
    WaitForIndexReady("idx");
  }

  void CheckGluedWordCommands();

  // Logs in on a connection named by the rules; unlike test connections, it checks them.
  string_view Login(string_view rules) {
    EXPECT_EQ(Run(absl::StrCat("ACL SETUSER u on >MKPASS1 resetkeys +@all ", rules)), "OK");
    EXPECT_EQ(Run(rules, {"AUTH", "u", "MKPASS1"}), "OK");
    pp_->at(0)->Await([&] {
      static_cast<ConnectionContext*>(GetConnection(rules)->cntx())->skip_acl_validation = false;
    });
    return rules;
  }
};

const auto kNoResults = RespElementsAre(IntArg(0));

/* Asserts that response is array of two arrays. Used to test FT.PROFILE response */
::testing::AssertionResult AssertArrayOfTwoArrays(const RespExpr& resp) {
  if (resp.GetVec().size() != 2) {
    return ::testing::AssertionFailure()
           << "Expected response array length to be 2, but was " << resp.GetVec().size();
  }

  const auto& vec = resp.GetVec();
  if (vec[0].type != RespExpr::ARRAY) {
    return ::testing::AssertionFailure()
           << "Expected resp[0] to be an array, but was " << vec[0].type;
  }
  if (vec[1].type != RespExpr::ARRAY) {
    return ::testing::AssertionFailure()
           << "Expected resp[1] to be an array, but was " << vec[1].type;
  }
  return ::testing::AssertionSuccess();
}

#define ASSERT_ARRAY_OF_TWO_ARRAYS(resp) ASSERT_PRED1(AssertArrayOfTwoArrays, resp)

MATCHER_P2(DocIds, total, arg_ids, "") {
  if (arg.type != RespExpr::ARRAY) {
    *result_listener << "Wrong response type: " << int(arg.type);
    return false;
  }

  auto results = arg.GetVec();

  if (arg_ids.empty()) {
    if (results.size() != 1 || !results[0].GetInt() || *results[0].GetInt() != 0) {
      *result_listener << "Expected single zero";
      return false;
    }
    return true;
  }

  if (results.size() != arg_ids.size() * 2 + 1) {
    *result_listener << "Wrong resp vec size: " << results.size();
    return false;
  }

  if (auto num_results = results[0].GetInt(); !num_results || size_t(*num_results) != total) {
    *result_listener << "Bad total count in reply: " << num_results.value_or(-1);
    return false;
  }

  vector<string> received_ids;
  for (size_t i = 1; i < results.size(); i += 2)
    received_ids.push_back(results[i].GetString());

  vector<string> expected_ids = arg_ids;
  sort(received_ids.begin(), received_ids.end());
  sort(expected_ids.begin(), expected_ids.end());

  return expected_ids == received_ids;
}

template <typename... Args> auto AreDocIds(Args... args) {
  return DocIds(sizeof...(args), vector<string>{args...});
}

template <typename... Args> auto IsArray(Args... args) {
  return RespArray(ElementsAre(std::forward<Args>(args)...));
}

template <typename... Args> auto IsUnordArray(Args... args) {
  return RespArray(UnorderedElementsAre(std::forward<Args>(args)...));
}
template <typename Expected, size_t... Is>
void BuildKvMatchers(std::vector<Matcher<std::pair<std::string, RespExpr>>>& kv_matchers,
                     const Expected& expected, std::index_sequence<Is...>) {
  (kv_matchers.emplace_back(Pair(std::get<Is * 2>(expected), std::get<Is * 2 + 1>(expected))), ...);
}

MATCHER_P(IsMapMatcher, expected, "") {
  if (arg.type != RespExpr::ARRAY) {
    *result_listener << "Wrong response type: " << arg.type;
    return false;
  }

  constexpr size_t expected_size = std::tuple_size<decltype(expected)>::value;
  constexpr size_t exprected_pairs_number = expected_size / 2;

  auto result = arg.GetVec();
  if (result.size() != expected_size) {
    *result_listener << "Wrong resp array size: " << result.size();
    return false;
  }

  std::vector<std::pair<std::string, RespExpr>> received_pairs;
  for (size_t i = 0; i < result.size(); i += 2) {
    received_pairs.emplace_back(result[i].GetString(), result[i + 1]);
  }

  std::vector<Matcher<std::pair<std::string, RespExpr>>> kv_matchers;
  BuildKvMatchers(kv_matchers, expected, std::make_index_sequence<exprected_pairs_number>{});

  return ExplainMatchResult(UnorderedElementsAreArray(kv_matchers), received_pairs,
                            result_listener);
}

template <typename... Args> auto IsMap(Args... args) {
  return IsMapMatcher(std::make_tuple(args...));
}

template <typename... Args> auto IsResp3Array(Args... args) {
  return AllOf(IsResp3ArrayKind(), IsArray(args...));
}

template <typename... Args> auto IsResp3Map(Args... args) {
  return AllOf(IsResp3MapKind(), IsMap(args...));
}

template <typename... Args> auto IsResp3Set(Args... args) {
  return AllOf(IsResp3SetKind(), IsUnordArray(args...));
}

// The RESP3 envelope of FT.SEARCH and FT.AGGREGATE replies.
template <typename Results> auto IsResp3Reply(Results results, int64_t total) {
  return IsResp3Map("attributes", IsResp3Array(), "format", "STRING", "results", results,
                    "total_results", IntArg(total), "warning", IsResp3Array());
}

MATCHER_P(IsMapWithSizeMatcher, expected, "") {
  if (arg.type != RespExpr::ARRAY) {
    *result_listener << "Wrong response type: " << arg.type;
    return false;
  }
  constexpr size_t expected_size = std::tuple_size<decltype(expected)>::value;
  constexpr size_t exprected_pairs_number = expected_size / 2;

  auto result = arg.GetVec();
  if (result.size() != expected_size + 1 || result.size() % 2 != 1) {
    *result_listener << "Wrong resp array size: " << result.size();
    return false;
  }

  if (result[0].GetInt() != exprected_pairs_number) {
    *result_listener << "Wrong pairs count: " << result[0].GetInt().value_or(-1);
    return false;
  }

  std::vector<std::pair<std::string, RespExpr>> received_pairs;
  for (size_t i = 1; i < result.size(); i += 2) {
    received_pairs.emplace_back(result[i].GetString(), result[i + 1]);
  }

  std::vector<Matcher<std::pair<std::string, RespExpr>>> kv_matchers;
  BuildKvMatchers(kv_matchers, expected, std::make_index_sequence<exprected_pairs_number>{});

  return ExplainMatchResult(UnorderedElementsAreArray(kv_matchers), received_pairs,
                            result_listener);
}

template <typename... Args> auto IsMapWithSize(Args... args) {
  return IsMapWithSizeMatcher(std::make_tuple(args...));
}

MATCHER_P(IsUnordArrayWithSizeMatcher, expected, "") {
  if (arg.type != RespExpr::ARRAY) {
    *result_listener << "Wrong response type: " << arg.type;
    return false;
  }

  auto result = arg.GetVec();
  size_t expected_size = std::tuple_size<decltype(expected)>::value;
  if (result.size() != expected_size + 1) {
    *result_listener << "Wrong resp array size: " << result.size();
    return false;
  }

  if (result[0].GetInt() != expected_size) {
    *result_listener << "Wrong elements count: " << result[0].GetInt().value_or(-1);
    return false;
  }

  std::vector<RespExpr> received_elements(result.begin() + 1, result.end());

  // Create a vector of matchers from the tuple
  std::vector<Matcher<RespExpr>> matchers;
  std::apply([&matchers](auto&&... args) { ((matchers.push_back(args)), ...); }, expected);

  return ExplainMatchResult(UnorderedElementsAreArray(matchers), received_elements,
                            result_listener);
}

template <typename... Matchers> auto IsUnordArrayWithSize(Matchers... matchers) {
  return IsUnordArrayWithSizeMatcher(std::make_tuple(matchers...));
}

// Ids of a NOCONTENT reply ([total, id, id, ...]), in any order.
template <typename... Args> auto AreNoContentDocIds(Args... args) {
  return IsUnordArrayWithSize(Eq(args)...);
}

TEST_F(SearchFamilyTest, CreateDropListIndex) {
  EXPECT_EQ(
      Run({"ft.create", "idx-1", "ON", "HASH", "PREFIX", "1", "prefix-1", "SCHEMA", "f", "TEXT"}),
      "OK");
  EXPECT_EQ(
      Run({"ft.create", "idx-2", "ON", "JSON", "PREFIX", "1", "prefix-2", "SCHEMA", "f", "TEXT"}),
      "OK");
  EXPECT_EQ(
      Run({"ft.create", "idx-3", "ON", "JSON", "PREFIX", "1", "prefix-3", "SCHEMA", "f", "TEXT"}),
      "OK");

  EXPECT_THAT(Run({"ft._list"}).GetVec(), testing::UnorderedElementsAre("idx-1", "idx-2", "idx-3"));

  EXPECT_EQ(Run({"ft.dropindex", "idx-2"}), "OK");
  EXPECT_THAT(Run({"ft._list"}).GetVec(), testing::UnorderedElementsAre("idx-1", "idx-3"));

  EXPECT_THAT(Run({"ft.create", "idx-1", "ON", "HASH", "SCHEMA", "f", "TEXT"}),
              ErrArg("Index already exists"));

  EXPECT_THAT(Run({"ft.dropindex", "idx-100"}), ErrArg("idx-100: no such index"));

  EXPECT_EQ(Run({"ft.dropindex", "idx-1"}), "OK");
  EXPECT_THAT(Run({"ft._list"}), RespElementsAre("idx-3"));
}

TEST_F(SearchFamilyTest, AliasCommandsLifecycle) {
  ASSERT_EQ(Run({"FT.CREATE", "idx-a", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.CREATE", "idx-b", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");

  EXPECT_EQ(Run({"FT.ALIASADD", "live", "idx-a"}), "OK");
  EXPECT_EQ(Run({"FT.ALIASUPDATE", "live", "idx-b"}), "OK");
  EXPECT_EQ(Run({"FT.ALIASDEL", "live"}), "OK");
  EXPECT_EQ(Run({"FT.ALIASADD", "live", "idx-a"}), "OK");
  EXPECT_EQ(Run({"FT.ALIASDEL", "live"}), "OK");

  EXPECT_EQ(Run({"FT.ALIASUPDATE", "upserted", "idx-b"}), "OK");
  EXPECT_THAT(Run({"FT.ALIASADD", "upserted", "idx-a"}), ErrArg("Alias already exists"));
  EXPECT_EQ(Run({"FT.ALIASDEL", "upserted"}), "OK");
}

TEST_F(SearchFamilyTest, AliasResolvesInInfoAndSearch) {
  ASSERT_THAT(Run({"HSET", "a:1", "title", "first"}), IntArg(1));
  ASSERT_THAT(Run({"HSET", "b:1", "title", "second"}), IntArg(1));
  ASSERT_EQ(
      Run({"FT.CREATE", "idx-a", "ON", "HASH", "PREFIX", "1", "a:", "SCHEMA", "title", "TEXT"}),
      "OK");
  ASSERT_EQ(
      Run({"FT.CREATE", "idx-b", "ON", "HASH", "PREFIX", "1", "b:", "SCHEMA", "title", "TEXT"}),
      "OK");
  WaitForIndexReady("idx-a");
  WaitForIndexReady("idx-b");

  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx-a"}), "OK");
  EXPECT_EQ(map_string("index_name", Run({"FT.INFO", "live"}).GetVec()), "idx-a");
  EXPECT_THAT(Run({"FT.SEARCH", "live", "*"}), AreDocIds("a:1"));

  ASSERT_EQ(Run({"FT.ALIASUPDATE", "live", "idx-b"}), "OK");
  EXPECT_EQ(map_string("index_name", Run({"FT.INFO", "live"}).GetVec()), "idx-b");
  EXPECT_THAT(Run({"FT.SEARCH", "live", "*"}), AreDocIds("b:1"));

  ASSERT_EQ(Run({"FT.ALIASDEL", "live"}), "OK");
  EXPECT_THAT(Run({"FT.INFO", "live"}), ErrArg("live: no such index"));
  EXPECT_THAT(Run({"FT.SEARCH", "live", "*"}), ErrArg("live: no such index"));
}

TEST_F(SearchFamilyTest, CreateRejectsAliasName) {
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  EXPECT_THAT(Run({"FT.CREATE", "live", "ON", "HASH", "SCHEMA", "title", "TEXT"}),
              ErrArg("Index already exists"));
  EXPECT_THAT(Run({"FT.CREATE", "live", "NX", "ON", "HASH", "SCHEMA", "title", "TEXT"}),
              ErrArg("Index already exists"));
  EXPECT_EQ(Run({"FT.CREATE", "idx", "NX", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
}

TEST_F(SearchFamilyTest, DropIndexRemovesIndexAndAlias) {
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  ASSERT_EQ(Run({"FT.DROPINDEX", "idx"}), "OK");
  EXPECT_THAT(Run({"FT.INFO", "idx"}), ErrArg("idx: no such index"));
  EXPECT_THAT(Run({"FT.ALIASDEL", "live"}), ErrArg("Alias does not exist"));
}

TEST_F(SearchFamilyTest, DropIndexResolvesAlias) {
  for (bool delete_docs : {false, true}) {
    ASSERT_THAT(Run({"HSET", "d:1", "title", "hello"}), IntArg(delete_docs ? 0 : 1));
    ASSERT_EQ(
        Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
        "OK");
    WaitForIndexReady("idx");
    ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");
    ASSERT_EQ(Run({"FT.ALIASADD", "other", "idx"}), "OK");

    ASSERT_EQ(delete_docs ? Run({"FT.DROPINDEX", "live", "DD"}) : Run({"FT.DROPINDEX", "live"}),
              "OK");
    EXPECT_THAT(Run({"FT.INFO", "idx"}), ErrArg("idx: no such index"));
    EXPECT_THAT(Run({"FT.ALIASDEL", "live"}), ErrArg("Alias does not exist"));
    EXPECT_THAT(Run({"FT.ALIASDEL", "other"}), ErrArg("Alias does not exist"));
    EXPECT_THAT(Run({"EXISTS", "d:1"}), IntArg(delete_docs ? 0 : 1));
    EXPECT_THAT(Run({"FT.DROPINDEX", "live"}), ErrArg("live: no such index"));
  }
}

TEST_F(SearchFamilyTest, AlterResolvesAndPreservesAlias) {
  ASSERT_THAT(Run({"HSET", "d:1", "color", "red"}), IntArg(1));
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");
  WaitForIndexReady("idx");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  ASSERT_EQ(Run({"FT.ALTER", "live", "SCHEMA", "ADD", "color", "TAG"}), "OK");
  WaitForIndexReady("idx");
  EXPECT_EQ(map_string("index_name", Run({"FT.INFO", "live"}).GetVec()), "idx");
  EXPECT_THAT(Run({"FT.SEARCH", "live", "@color:{red}"}), AreDocIds("d:1"));
}

TEST_F(SearchFamilyTest, AlterAndDropAliasWithHnsw) {
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "title", "TEXT"}),
            "OK");
  WaitForIndexReady("idx");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");
  ASSERT_THAT(Run({"HSET", "h:1", "vec", FloatVec1(1)}), IntArg(1));
  ASSERT_EQ(Run("FT.ALTER live SCHEMA ADD vec VECTOR HNSW 6 TYPE FLOAT32 DIM 1 "
                "DISTANCE_METRIC L2"),
            "OK");
  WaitForIndexReady("idx");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*=>[KNN 1 @vec $q]", "PARAMS", "2", "q", FloatVec1(1),
                   "NOCONTENT"}),
              IsArray(IntArg(1), "h:1"));

  ASSERT_EQ(Run({"FT.DROPINDEX", "live"}), "OK");

  // Reusing the canonical name and vector field requires the old registry entry to be removed.
  EXPECT_EQ(Run("FT.CREATE idx ON HASH SCHEMA vec VECTOR HNSW 6 TYPE FLOAT32 DIM 1 "
                "DISTANCE_METRIC L2"),
            "OK");
}

TEST_F(SearchFamilyTest, TagValsResolvesAlias) {
  ASSERT_THAT(Run({"HSET", "a:1", "color", "red"}), IntArg(1));
  ASSERT_THAT(Run({"HSET", "b:1", "color", "blue"}), IntArg(1));
  for (string_view prefix : {"a:", "b:"}) {
    ASSERT_EQ(
        Run({"FT.CREATE", prefix, "ON", "HASH", "PREFIX", "1", prefix, "SCHEMA", "color", "TAG"}),
        "OK");
    WaitForIndexReady(prefix);
  }
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "a:"}), "OK");
  EXPECT_THAT(Run({"FT.TAGVALS", "live", "color"}), IsUnordArray("red"));
  ASSERT_EQ(Run({"FT.ALIASUPDATE", "live", "b:"}), "OK");
  EXPECT_THAT(Run({"FT.TAGVALS", "live", "color"}), IsUnordArray("blue"));
  ASSERT_EQ(Run({"FT.ALIASDEL", "live"}), "OK");
  EXPECT_THAT(Run({"FT.TAGVALS", "live", "color"}), ErrArg("live: no such index"));
}

// FT.TAGVALS merges the sorted values of the shards, also of an odd number of them.
TEST_F(SearchFamilyTest, TagValsOfOddShardCount) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "3");
  ResetService();

  Run("FT.CREATE idx ON HASH SCHEMA t TAG");
  for (int i = 0; i < 9; i++)
    Run({"HSET", absl::StrCat("doc:", i), "t", absl::StrCat("common,v", i)});
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "t"}),
              IsArray("common", "v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8"));
}

// FT.TAGVALS merges the sorted tag lists of the shards. With 5 shards the merge takes 3 rounds and
// carries the odd list over in the first two.
TEST_F(SearchFamilyTest, TagValsMergesShardLists) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "5");
  num_threads_ = 5;
  ResetService();

  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "tag", "TAG"}), "OK");

  // Each document adds a run of up to 13 consecutive values to the list of its shard, long enough
  // for the merge to gallop. A run starts with the last value of the previous one, so the same
  // value can come from two shards.
  vector<string> expected = {"v0000"};
  for (size_t doc = 0; doc < 100; doc++) {
    string tags = expected.back();
    for (size_t i = 0; i <= doc % 12; i++) {
      expected.push_back(absl::StrFormat("v%04d", expected.size()));
      absl::StrAppend(&tags, ",", expected.back());
    }
    Run({"HSET", absl::StrCat("doc:", doc), "tag", tags});
  }
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "tag"}), RespArray(ElementsAreArray(expected)));
}

TEST_F(SearchFamilyTest, AliasNameResolutionWithoutIndex) {
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  WaitForIndexReady("idx");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  pp_->at(0)->Await([] {
    auto* indices = EngineShard::tlocal()->search_indices();
    // Reproduce the gap in FT.ALTER: the local index is removed, but its aliases remain.
    auto index = indices->ExtractIndex("idx");
    ASSERT_NE(index, nullptr);
    ASSERT_EQ(indices->GetIndex("idx"), nullptr);

    EXPECT_EQ(indices->ResolveIndexName("idx"), "idx");
    EXPECT_EQ(indices->ResolveIndexName("live"), "idx");
    EXPECT_EQ(indices->ResolveIndexName("missing"), "missing");
  });
}

TEST_F(SearchFamilyTest, HnswSearchMissingShardIndex) {
  CreateHnswHashIdx();
  ASSERT_THAT(Run({"HSET", "h:1", "title", "hello", "vec", FloatVec1(1)}), IntArg(2));
  WaitForIndexReady("idx");
  const string query_vec = FloatVec1(1);
  ASSERT_THAT(Run({"FT.SEARCH", "idx", "*=>[KNN 1 @vec $v]", "PARAMS", "2", "v", query_vec}),
              AreDocIds("h:1"));

  // Reproduce DROPINDEX's intermediate state: local indices are gone, but the global graph remains.
  shard_set->RunBlockingInParallel([](EngineShard* shard) {
    auto index = shard->search_indices()->DropIndex("idx");
    ASSERT_NE(index, nullptr);
  });
  ASSERT_TRUE(GlobalHnswIndexRegistry::Instance().Exist("idx", "vec"));

  for (string_view expr : {"*=>[KNN 1 @vec $v]", "@vec:[VECTOR_RANGE 0.5 $v]"}) {
    EXPECT_THAT(Run({"FT.SEARCH", "idx", expr, "PARAMS", "2", "v", query_vec}),
                ErrArg("idx: no such index"));
    EXPECT_THAT(Run({"FT.PROFILE", "idx", "SEARCH", "QUERY", expr, "PARAMS", "2", "v", query_vec}),
                ErrArg("idx: no such index"));
    EXPECT_THAT(Run({"FT.AGGREGATE", "idx", expr, "PARAMS", "2", "v", query_vec}),
                ErrArg("idx: no such index"));
  }
}

TEST_F(SearchFamilyTest, HnswAliasConcludesTransactions) {
  CreateHnswHashIdx();
  const string query = FloatVec1(1.0f);
  ASSERT_THAT(Run({"HSET", "h:1", "title", "hello", "vec", query}), IntArg(2));
  ASSERT_THAT(Run({"HSET", "h:2", "title", "other", "vec", FloatVec1(2.0f)}), IntArg(2));
  WaitForIndexReady("idx");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  // Each error is followed by an HSET, which would block if the transaction was left open.

  // FT.SEARCH
  auto search = [&](string_view q, string_view v) {
    return Run({"FT.SEARCH", "live", q, "PARAMS", "2", "v", v});
  };
  EXPECT_THAT(search("* => [KNN 1 @vec $v]", query), AreDocIds("h:1"));
  EXPECT_THAT(search("@title:hello => [KNN 1 @vec $v]", query), AreDocIds("h:1"));
  EXPECT_THAT(search("@title:missing => [KNN 1 @vec $v]", query), kNoResults);
  EXPECT_THAT(search("@vec:[VECTOR_RANGE 0.5 $v]", query), AreDocIds("h:1"));
  EXPECT_THAT(search("(@vec:[VECTOR_RANGE 0.5 $v] @title:hello)", query), AreDocIds("h:1"));
  EXPECT_THAT(search("@title:hello => [KNN 1 @vec $v]", "bad"),
              ErrArg("Parse error of vector parameters"));
  EXPECT_THAT(Run({"HSET", "h:1", "search", "after-error"}), IntArg(1));

  // FT.AGGREGATE
  EXPECT_THAT(Run({"FT.AGGREGATE", "live", "hello", "LOAD", "1", "@title"}),
              IsUnordArrayWithSize(IsMap("title", "hello")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "missing_alias", "*"}), ErrArg("missing_alias: no such index"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "live", "*=>[KNN 1 @vec $v AS dist]", "PARAMS", "2", "v", query,
                   "DIALECT", "2", "LOAD", "1", "@title"}),
              IsUnordArrayWithSize(IsMap("title", "hello")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "live", "@vec:[VECTOR_RANGE 0.5 $v]", "PARAMS", "2", "v", query,
                   "LOAD", "1", "@title"}),
              IsUnordArrayWithSize(IsMap("title", "hello")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "live", "*=>[KNN 1 @vec $v AS dist]", "PARAMS", "2", "v",
                   query + query, "DIALECT", "2"}),
              ErrArg("Wrong vector index dimensions"));
  EXPECT_THAT(Run({"HSET", "h:1", "aggregate", "after-error"}), IntArg(1));

  // FT.PROFILE SEARCH
  auto text_resp = Run({"FT.PROFILE", "live", "SEARCH", "QUERY", "hello", "NOCONTENT"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(text_resp);
  EXPECT_THAT(text_resp.GetVec()[0], AreNoContentDocIds("h:1"));
  auto vector_resp = Run({"FT.PROFILE", "live", "SEARCH", "QUERY", "*=>[KNN 1 @vec $v]",
                          "NOCONTENT", "PARAMS", "2", "v", query});
  ASSERT_ARRAY_OF_TWO_ARRAYS(vector_resp);
  EXPECT_THAT(vector_resp.GetVec()[0], AreNoContentDocIds("h:1"));

  // FT.HYBRID
  auto hybrid = Run({"FT.HYBRID", "live", "SEARCH", "hello", "VSIM", "@vec", "$v", "KNN", "1",
                     "PARAMS", "2", "v", query});
  ASSERT_HYBRID_RESP(hybrid);
  EXPECT_THAT(HybridKeys(hybrid), ElementsAre("h:1"));
  EXPECT_THAT(Run({"FT.HYBRID", "live", "SEARCH", "hello", "VSIM", "@vec", "$v", "KNN", "1",
                   "PARAMS", "2", "v", "bad"}),
              ErrArg("does not match index's expected size"));
  EXPECT_THAT(Run({"HSET", "h:1", "hybrid", "after-error"}), IntArg(1));

  // FT.PROFILE HYBRID
  auto profile = Run({"FT.PROFILE", "live", "HYBRID", "QUERY", "SEARCH", "hello", "VSIM", "@vec",
                      "$v", "KNN", "1", "PARAMS", "2", "v", query});
  ASSERT_ARRAY_OF_TWO_ARRAYS(profile);
  ASSERT_HYBRID_RESP(profile.GetVec()[0]);
  EXPECT_THAT(HybridKeys(profile.GetVec()[0]), ElementsAre("h:1"));
  EXPECT_THAT(Run({"FT.PROFILE", "live", "HYBRID", "QUERY", "SEARCH", "hello", "VSIM", "@vec", "$v",
                   "KNN", "1", "PARAMS", "2", "v", "bad"}),
              ErrArg("does not match index's expected size"));
  EXPECT_THAT(Run({"HSET", "h:1", "profile", "after-error"}), IntArg(1));
}

TEST_F(SearchFamilyTest, FtAggregateJoinResolvesAliases) {
  ASSERT_EQ(
      Run({"FT.CREATE", "main_idx", "ON", "HASH", "PREFIX", "1", "main:", "SCHEMA", "key", "TAG"}),
      "OK");
  ASSERT_EQ(Run({"FT.CREATE", "foreign_idx", "ON", "HASH", "PREFIX", "1", "foreign:", "SCHEMA",
                 "key", "TAG", "value", "TEXT"}),
            "OK");
  ASSERT_THAT(Run({"HSET", "main:1", "key", "same"}), IntArg(1));
  ASSERT_THAT(Run({"HSET", "foreign:1", "key", "same", "value", "matched"}), IntArg(2));
  WaitForIndexReady("main_idx");
  WaitForIndexReady("foreign_idx");
  ASSERT_EQ(Run({"FT.ALIASADD", "main_live", "main_idx"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "foreign_live", "foreign_idx"}), "OK");

  EXPECT_THAT(Run({"FT.AGGREGATE", "main_live", "*", "LOAD", "2", "main_live.key", "other.value",
                   "LOAD_FROM", "foreign_live", "AS", "other", "1", "other.key=main_live.key"}),
              IsUnordArrayWithSize(IsMap("main_live.key", "same", "other.value", "matched")));
}

TEST_F(SearchFamilyTest, AliasCommandsErrors) {
  ASSERT_EQ(Run({"FT.CREATE", "idx-a", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.CREATE", "idx-b", "ON", "HASH", "SCHEMA", "title", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx-a"}), "OK");

  EXPECT_THAT(Run({"FT.ALIASADD", "live", "idx-b"}), ErrArg("Alias already exists"));
  EXPECT_THAT(Run({"FT.ALIASADD", "bad", "missing"}),
              ErrArg("Unknown index name or name is alias"));
  EXPECT_THAT(Run({"FT.ALIASUPDATE", "live", "missing"}),
              ErrArg("Unknown index name or name is alias"));
  EXPECT_THAT(Run({"FT.ALIASADD", "alias-target", "live"}),
              ErrArg("Unknown index name or name is alias"));
  EXPECT_THAT(Run({"FT.ALIASUPDATE", "live", "live"}),
              ErrArg("Unknown index name or name is alias"));
  EXPECT_THAT(Run({"FT.ALIASADD", "idx-a", "idx-b"}),
              ErrArg("Alias name conflicts with an existing index"));
  EXPECT_THAT(Run({"FT.ALIASUPDATE", "idx-a", "idx-b"}),
              ErrArg("Alias name conflicts with an existing index"));
  EXPECT_THAT(Run({"FT.ALIASDEL", "missing"}), ErrArg("Alias does not exist"));
}

TEST_F(SearchFamilyTest, InfoMissingIndexUsesRedisCompatibleError) {
  EXPECT_THAT(Run({"FT.INFO", "missing-index"}), ErrArg("missing-index: no such index"));
}

// A tenant reads indexes of keys it may read and changes only indexes of keys it may also write.
TEST_F(SearchFamilyTest, AclKeyPatternsLimitIndexAccess) {
  const string schema = " SCHEMA k TAG v VECTOR HNSW 6 TYPE FLOAT32 DIM 1 DISTANCE_METRIC L2";
  for (string_view t : {"a PREFIX 1 tenant_a:", "b PREFIX 2 tenant_a: tenant_b:", "all"})
    ASSERT_EQ(Run(absl::StrCat("FT.CREATE ", t, schema)), "OK");
  ASSERT_EQ(Run("FT.ALIASADD b_live b"), "OK");
  Run({"HSET", "tenant_c:1", "k", "MKSECRET1"});

  const string_view tenant = Login("~tenant_a:* %R~tenant_b:* $0");  // reads tenant_b's keys
  auto expect = [&](const vector<vector<string_view>>& cmds, const auto& reply) {
    for (const auto& cmd : cmds)
      EXPECT_THAT(Run(tenant, cmd), reply) << cmd[0] << " " << cmd[1];
  };

  auto queries = [vec = FloatVec1(1)](string_view idx) -> vector<vector<string_view>> {
    return {{"FT.SEARCH", idx, "*"},
            {"FT.AGGREGATE", idx, "*"},
            {"FT.AGGREGATE", "a", "*", "LOAD_FROM", idx, "AS", "j", "1", "j.k=a.k"},
            {"FT.PROFILE", idx, "SEARCH", "QUERY", "*"},
            {"FT.HYBRID", idx, "SEARCH", "*", "VSIM", "@v", "$q", "PARAMS", "2", "q", vec},
            {"FT.INFO", idx},
            {"FT.TAGVALS", idx, "k"},
            {"FT.SYNDUMP", idx}};
  };
  expect(queries("b_live"), Not(ArgType(RespExpr::ERROR)));
  auto denied = ErrArg("NOPERM User does not have the required permissions to query the index");
  expect(queries("all"), denied);  // all has no PREFIX, so it holds every key
  EXPECT_THAT(Run("ACL LOG 1"), RespElementsAre(RespArray(IsSupersetOf({"KEY", "FT.SYNDUMP"}))));
  expect(queries("c"), ErrArg("c: no such index"));
  expect({{"FT.TAGVALS", "all", "v"}}, denied);  // a field error would reveal a foreign schema

  // The check runs when the command executes, also inside a transaction and a script.
  Run(tenant, {"MULTI"});
  Run(tenant, {"FT.SEARCH", "all", "*"});
  EXPECT_THAT(Run(tenant, {"EXEC"}), RespElementsAre(denied));
  const auto* script = "--!df flags=disable-atomicity\nreturn redis.pcall('FT.SEARCH', 'all', '*')";
  EXPECT_THAT(Run(tenant, {"EVAL", script, "0"}), denied);

  expect({{"FT.ALIASUPDATE", "a_live", "a"},
          {"FT.SYNUPDATE", "a", "g", "x"},
          {"FT.ALTER", "a", "SCHEMA", "ADD", "n", "NUMERIC"},
          {"FT.ALIASADD", "x", "a"},
          {"FT.ALIASDEL", "x"},
          {"FT.CREATE", "a2", "PREFIX", "1", "tenant_a:", "SCHEMA", "k", "TAG"},
          {"FT.ALIASUPDATE", "a_live", "a2"},
          {"FT.DROPINDEX", "a"}},
         "OK");

  // A denied change or an unknown index schedules no transaction, so nothing reaches the journal.
  const uint64_t txs = GetMetrics().coordinator_stats.tx_global_cnt;
  expect({{"FT.CREATE", "x", "PREFIX", "2", "tenant_a:", "tenant_b:", "SCHEMA", "k", "TAG"},
          {"FT.ALTER", "b", "SCHEMA", "ADD", "n", "NUMERIC"},
          {"FT.SYNUPDATE", "b", "g", "x"},
          {"FT.ALIASADD", "x", "b"},
          {"FT.ALIASUPDATE", "a_live", "b"},
          {"FT.ALIASUPDATE", "b_live", "a2"},
          {"FT.ALIASDEL", "b_live"},
          {"FT.DROPINDEX", "b"}},
         denied);
  expect({{"FT.DROPINDEX", "c"}}, ErrArg("c: no such index"));
  EXPECT_EQ(GetMetrics().coordinator_stats.tx_global_cnt, txs);

  // One hop may see an alias moved or deleted on one shard but not yet on another.
  pp_->at(1)->Await([] { EngineShard::tlocal()->search_indices()->UpdateAlias("b_live", "all"); });
  expect({{"FT.TAGVALS", "b_live", "k"}, {"FT.SYNDUMP", "b_live"}, {"FT.INFO", "b_live"}}, denied);
  pp_->at(1)->Await([] { EngineShard::tlocal()->search_indices()->DeleteAlias("b_live"); });
  expect({{"FT.SYNDUMP", "b_live"}}, Not(ArgType(RespExpr::ERROR)));
  pp_->at(0)->Await([] { EngineShard::tlocal()->search_indices()->UpdateAlias("b_live", "all"); });
  expect({{"FT.TAGVALS", "b_live", "k"}, {"FT.SYNDUMP", "b_live"}}, denied);
}

// Reading an index needs read access to all its keys; changing it, read and write from one pattern.
TEST_F(SearchFamilyTest, AclKeyPatternsPermissionKinds) {
  ASSERT_EQ(Run("FT.CREATE a PREFIX 1 tenant_a: SCHEMA k TAG"), "OK");
  ASSERT_EQ(Run("FT.CREATE all SCHEMA k TAG"), "OK");

  const tuple<string_view, vector<string_view>, bool> cases[] = {
      {"%W~tenant_a:*", {"FT.SEARCH", "a", "*"}, false},
      {"%R~tenant_a* %W~tenant_a:*", {"FT.SYNUPDATE", "a", "g", "x"}, false},
      {"~tenant_a[:* ~tenant_*:", {"FT.SEARCH", "a", "*"}, false},  // a * in a class or not last
      {"~TENANT_A:*", {"FT.SEARCH", "a", "*"}, false},
      {"%R~*", {"FT.SEARCH", "a", "*"}, true},
      {"%RW~*", {"FT.SEARCH", "all", "*"}, false},  // the pattern * misses the empty key name
      {"-@all +@read ~*", {"FT.SEARCH", "all", "*"}, true},  // queries are in @read
      {"-@dangerous ~tenant_a:*", {"FT.TAGVALS", "a", "k"}, false},
      {"-@dangerous ~tenant_a:*", {"FT.DROPINDEX", "a"}, false}};
  for (const auto& [rules, cmd, allowed] : cases)
    EXPECT_NE(Matches(ErrArg("NOPERM"))(Run(Login(rules), cmd)), allowed) << rules << " " << cmd[0];

  // As in the reference, these are neither @slow, @write nor @dangerous.
  Login("-@slow -@write -@dangerous");
  for (string_view cmd : {"FT.CREATE", "FT.ALTER", "FT.ALIASADD", "FT.ALIASUPDATE", "FT.ALIASDEL",
                          "FT.SYNUPDATE", "FT.SYNDUMP", "FT.INFO", "FT.SEARCH", "FT.AGGREGATE",
                          "FT.PROFILE", "FT.HYBRID", "FT.CONFIG"})
    EXPECT_EQ(Run({"ACL", "DRYRUN", "u", cmd}), "OK") << cmd;

  // Indexes hold keys of database 0.
  Run(Login("~* $3"), {"SELECT", "3"});
  EXPECT_THAT(Run("~* $3", {"FT.SEARCH", "a", "*"}), ErrArg("NOPERM"));
}

// A replica replays every journaled index change, so only the ones that succeeded are journaled.
TEST_F(SearchFamilyTest, IndexChangeJournaledOnlyOnSuccess) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");  // where an atomic script runs commands in stub transactions
  ResetService();
  struct Recorder : journal::JournalConsumerInterface {
    void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
      cmds.emplace_back(item.cmd);
      data += item.journal_item.data;
    }
    void ThrottleIfNeeded() override {
    }
    vector<string> cmds;
    string data;
  } recorder;
  const uint32_t id = StartJournalWithConsumer(&recorder, 0);
  absl::Cleanup stop = [&] { pp_->at(0)->Await([&] { journal::UnregisterConsumer(id); }); };

  ASSERT_EQ(Run("FT.CREATE a SCHEMA k TAG"), "OK");
  for (string_view cmd : {"FT.CREATE a SCHEMA k TAG", "FT.ALTER x SCHEMA ADD n NUMERIC",
                          "FT.SYNUPDATE x g y", "FT.DROPINDEX x"})
    EXPECT_THAT(Run(cmd), ArgType(RespExpr::ERROR)) << cmd;
  for (string_view cmd :
       {"FT.SYNUPDATE a g MKTERM1", "FT.ALTER a SCHEMA ADD n NUMERIC", "FT.DROPINDEX a"})
    EXPECT_EQ(Run(cmd), "OK") << cmd;
  const auto* script = R"(--!df flags=allow-undeclared-keys
redis.call('FT.CREATE', 'c', 'SCHEMA', 'k', 'TAG')
redis.call('FT.ALTER', 'c', 'SCHEMA', 'ADD', 'n', 'NUMERIC')
redis.call('FT.SYNUPDATE', 'c', 'g', 'w')
return redis.call('FT.DROPINDEX', 'c'))";
  EXPECT_EQ(Run({"EVAL", script, "0"}), "OK");
  EXPECT_THAT(pp_->at(0)->Await([&] { return recorder.cmds; }),
              ElementsAre("FT.CREATE", "FT.SYNUPDATE", "FT.ALTER", "FT.DROPINDEX", "FT.CREATE",
                          "FT.ALTER", "FT.SYNUPDATE", "FT.DROPINDEX"));
  EXPECT_THAT(pp_->at(0)->Await([&] { return recorder.data; }), HasSubstr("MKTERM1"));
}

// Regression for #7953: a zero-field index is a broken state (FT.INFO says "not found" while
// FT._LIST lists it, and it doesn't survive serialization), so SCHEMA with at least one field
// must be required unconditionally - not inferred from a heuristic over the skipped tokens.
TEST_F(SearchFamilyTest, SchemaRejectsEmptyFieldName) {
  const auto kEmptyName = "Empty field name in schema";
  const auto kEmptyAlias = "Empty field alias in schema";

  EXPECT_THAT(Run({"ft.create", "i1", "ON", "HASH", "SCHEMA", "", "NUMERIC"}), ErrArg(kEmptyName));
  EXPECT_THAT(Run({"ft.create", "i1", "ON", "HASH", "SCHEMA", "age", "AS", "", "NUMERIC"}),
              ErrArg(kEmptyAlias));
  EXPECT_THAT(Run({"ft.create", "i1", "ON", "JSON", "SCHEMA", "", "NUMERIC"}), ErrArg(kEmptyName));
  EXPECT_THAT(Run({"ft._list"}).GetVec(), testing::IsEmpty());

  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "SCHEMA", "age", "NUMERIC"}), "OK");
  EXPECT_THAT(Run({"ft.alter", "i1", "SCHEMA", "ADD", "", "NUMERIC"}), ErrArg(kEmptyName));
  EXPECT_THAT(Run({"ft.alter", "i1", "SCHEMA", "ADD", "h", "AS", "", "NUMERIC"}),
              ErrArg(kEmptyAlias));
  EXPECT_THAT(Run({"ft._list"}), RespElementsAre("i1"));
}

TEST_F(SearchFamilyTest, CreateWithoutSchemaKeywordIsError) {
  const auto kMissingSchema = "Missing required SCHEMA clause with at least one field";

  // Forgotten SCHEMA keyword before field definitions.
  EXPECT_THAT(Run({"ft.create", "idx_ts_test", "ON", "HASH", "PREFIX", "1", "ot:foo", "name",
                   "TEXT", "timestamp", "NUMERIC", "SORTABLE"}),
              ErrArg(kMissingSchema));
  EXPECT_THAT(Run({"ft._list"}).GetVec(), testing::IsEmpty());
  EXPECT_THAT(Run({"ft.info", "idx_ts_test"}), ErrArg("idx_ts_test: no such index"));

  // No SCHEMA clause at all, and no field-like tokens either - still rejected, since the
  // resulting index would be just as unusable regardless of how it ended up with zero fields.
  EXPECT_THAT(Run({"ft.create", "idx_empty", "ON", "HASH"}), ErrArg(kMissingSchema));
  EXPECT_THAT(Run({"ft.create", "idx_skip_scan", "ON", "HASH", "SKIPINITIALSCAN"}),
              ErrArg(kMissingSchema));

  // SCHEMA keyword present but with no fields after it.
  EXPECT_THAT(Run({"ft.create", "idx_bare_schema", "ON", "HASH", "SCHEMA"}),
              ErrArg("Fields arguments are missing"));

  EXPECT_THAT(Run({"ft._list"}).GetVec(), testing::IsEmpty());
}

TEST_F(SearchFamilyTest, CreateDropDifferentDatabases) {
  // Create index on db 0
  auto resp =
      Run({"ft.create", "idx-1", "ON", "HASH", "PREFIX", "1", "doc-", "SCHEMA", "name", "TEXT"});
  EXPECT_EQ(resp, "OK");

  // Add some data on database 0 (only db 0 is indexed)
  Run({"hset", "doc-0", "name", "Name of 0"});

  // Verify search works on db 0
  resp = Run({"ft.search", "idx-1", "*"});
  EXPECT_THAT(resp, IsMapWithSize("doc-0", IsMap("name", "Name of 0")));

  EXPECT_EQ(Run({"select", "1"}), "OK");  // change database

  // Creating an index on non zero database must fail
  resp = Run({"ft.create", "idx-2", "ON", "JSON", "PREFIX", "1", "prefix-2"});
  EXPECT_THAT(resp, ErrArg("ERR Cannot create index on db != 0"));

  // Search from db 1 should return 0 results (only db 0 is indexed)
  resp = Run({"ft.search", "idx-1", "*"});
  EXPECT_THAT(resp, kNoResults);

  // ft.dropindex must work from another database
  EXPECT_EQ(Run({"ft.dropindex", "idx-1"}), "OK");
  EXPECT_THAT(Run({"ft.info", "idx-1"}), ErrArg("idx-1: no such index"));
}

TEST_F(SearchFamilyTest, AlterIndex) {
  Run({"hset", "d:1", "color", "blue", "cost", "150"});
  Run({"hset", "d:2", "color", "green", "cost", "200"});

  Run({"ft.create", "idx-1", "ON", "HASH", "SCHEMA", "unused", "TAG"});

  EXPECT_EQ(Run({"ft.alter", "idx-1", "schema", "add", "color", "tag"}), "OK");
  WaitForIndexReady("idx-1");
  EXPECT_THAT(Run({"ft.search", "idx-1", "@color:{blue}"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"ft.search", "idx-1", "@color:{green}"}), AreDocIds("d:2"));

  EXPECT_EQ(Run({"ft.alter", "idx-1", "schema", "add", "cost", "numeric"}), "OK");
  WaitForIndexReady("idx-1");
  EXPECT_THAT(Run({"ft.search", "idx-1", "@cost:[0 100]"}), kNoResults);
  EXPECT_THAT(Run({"ft.search", "idx-1", "@cost:[100 300]"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"ft.search", "idx-1", "@cost:[$lo $hi]", "PARAMS", "4", "lo", "-5000000000",
                   "hi", "5000000000"}),
              AreDocIds("d:1", "d:2"));
  EXPECT_THAT(
      Run({"ft.search", "idx-1", "@cost:[$lo $hi]", "PARAMS", "4", "lo", "-5", "hi", "100"}),
      kNoResults);

  EXPECT_EQ(Run({"ft.alter", "idx-1", "schema", "add", "size", "numeric", "INDEXMISSING"}), "OK");
  WaitForIndexReady("idx-1");
  EXPECT_THAT(Run({"ft.search", "idx-1", "ismissing(@size)"}), AreDocIds("d:1", "d:2"));

  EXPECT_THAT(Run({"ft.alter", "idx-2", "schema", "add", "price", "numeric"}),
              ErrArg("idx-2: no such index"));
}

TEST_F(SearchFamilyTest, SuffixPrefixSearch) {
  Run({"ft.create", "idx", "SCHEMA", "name", "TEXT"});
  Run({"hset", "d:1", "name", "apple"});
  Run({"hset", "d:2", "name", "carrot"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "app*"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@name:app*"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*le"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@name:*le"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*pl*"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@name:*pl*"}), AreDocIds("d:1"));
}

TEST_F(SearchFamilyTest, InfoIndex) {
  EXPECT_EQ(
      Run({"ft.create", "idx-1", "ON", "HASH", "PREFIX", "1", "doc-", "SCHEMA", "name", "TEXT"}),
      "OK");

  for (size_t i = 0; i < 15; i++) {
    Run({"hset", absl::StrCat("doc-", i), "name", absl::StrCat("Name of", i)});
  }

  auto info = Run({"ft.info", "idx-1"});

  auto descriptor_matcher =
      IsArray("key_type", "HASH", "prefixes", IsArray("doc-"), "default_score", 1);
  auto schema_matcher =
      IsArray(IsArray("identifier", "name", "attribute", "name", "type", "TEXT", "WEIGHT", "1"));

  EXPECT_THAT(info, IsArray(_, _, _, descriptor_matcher, "index_options", RespArray(IsEmpty()),
                            "attributes", schema_matcher, "num_docs", IntArg(15), "indexing",
                            IntArg(0), "percent_indexed", "1"));
}

TEST_F(SearchFamilyTest, Stats) {
  EXPECT_EQ(
      Run({"ft.create", "idx-1", "ON", "HASH", "PREFIX", "1", "doc1-", "SCHEMA", "name", "TEXT"}),
      "OK");

  EXPECT_EQ(
      Run({"ft.create", "idx-2", "ON", "HASH", "PREFIX", "1", "doc2-", "SCHEMA", "name", "TEXT"}),
      "OK");

  for (size_t i = 0; i < 50; i++) {
    Run({"hset", absl::StrCat("doc1-", i), "name", absl::StrCat("Name of", i)});
    Run({"hset", absl::StrCat("doc2-", i), "name", absl::StrCat("Name of", i)});
  }

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.search_stats.num_indices, 2);
  EXPECT_EQ(metrics.search_stats.num_entries, 50 * 2);

  // Per-entry overhead includes: rax nodes, block list headers, CSS varint-encoded diffs + freqs,
  // and per-field BM25 stats (field_doc_lengths_ vector, counters).
  size_t expected_usage = 2 * (50 + 3 /* number of distinct words*/) * (24 + 48 /* kv size */) +
                          50 * 2 * 1 /* posting list entries */;
  EXPECT_GE(metrics.search_stats.used_memory, expected_usage);
  EXPECT_LE(metrics.search_stats.used_memory, 4 * expected_usage);
}

// Verify that search memory tracking accounts for DocKeyIndex and FieldIndices allocations
TEST_F(SearchFamilyTest, MemoryTrackingDocKeyIndex) {
  constexpr size_t kNumDocs = 500;
  // "doc-0000-padding-padding-pad" = 28 chars, above SSO threshold so heap-allocated
  constexpr size_t kKeyLen = 28;

  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "doc-", "SCHEMA", "name", "TAG"}),
            "OK");

  size_t mem_before = GetMetrics().search_stats.used_memory;

  for (size_t i = 0; i < kNumDocs; i++) {
    Run({"hset", absl::StrCat("doc-", absl::Dec(i, absl::kZeroPad4), "-padding-padding-pad"),
         "name", absl::StrCat("tag", i % 10)});
  }

  size_t mem_after = GetMetrics().search_stats.used_memory;
  ASSERT_GE(mem_after, mem_before) << "Memory should not decrease after adding documents";
  size_t mem_delta = mem_after - mem_before;

  // Per document, tracked allocations via local_mr_:
  //   keys_ vector:  StatelessString object (sizeof(string)=32) + heap chars (~kKeyLen)
  //   ids_ map:      StatelessString key (32 + kKeyLen heap) + DocId + slot/control overhead
  //   all_ids_:      one DocId (4 bytes) via GetNonPmrMemoryUsage
  // Lower bound: just the string heap data (stored twice) + DocId.
  // Upper bound: generous per-doc estimate covering allocator rounding and index metadata.
  constexpr size_t kMinPerDoc = 2 * kKeyLen + sizeof(search::DocId);
  constexpr size_t kMaxPerDoc = 2 * (sizeof(std::string) + kKeyLen + 16 /*allocator rounding*/) +
                                sizeof(search::DocId) + 64 /*tag index + map slot overhead*/;
  EXPECT_GE(mem_delta, kNumDocs * kMinPerDoc)
      << "Memory tracking should account for DocKeyIndex and FieldIndices storage";
  EXPECT_LE(mem_delta, kNumDocs * kMaxPerDoc)
      << "Memory tracking should not over-count (possible double tracking)";

  // Delete half the documents and verify memory decreases proportionally
  for (size_t i = 0; i < kNumDocs / 2; i++) {
    Run({"del", absl::StrCat("doc-", absl::Dec(i, absl::kZeroPad4), "-padding-padding-pad")});
  }

  size_t mem_after_delete = GetMetrics().search_stats.used_memory;
  EXPECT_LT(mem_after_delete, mem_after) << "Memory should decrease after removing documents";
  EXPECT_GE(mem_after_delete - mem_before, (kNumDocs / 2) * kMinPerDoc)
      << "Remaining half should still be tracked";
}

// Verify that HNSW index memory is accounted for in both search_stats.used_memory
// (surfaced as search_used class of dragonfly_memory_by_class_bytes) and in
// heap_used_bytes (surfaced as dragonfly_memory_used_bytes). See issue #7110.
TEST_F(SearchFamilyTest, MemoryTrackingHnsw) {
  constexpr size_t kDim = 16;
  constexpr size_t kCapacity = 1024;

  size_t search_mem_before = GetMetrics().search_stats.used_memory;
  size_t heap_mem_before = GetMetrics().heap_used_bytes;

  EXPECT_EQ(Run({"FT.CREATE", "hnsw_idx", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                 "TYPE", "FLOAT32", "DIM", absl::StrCat(kDim), "DISTANCE_METRIC", "L2",
                 "INITIAL_CAP", absl::StrCat(kCapacity)}),
            "OK");

  auto metrics = GetMetrics();
  // Guard against unsigned underflow if a gauge somehow ticks down between snapshots.
  ASSERT_GE(metrics.search_stats.used_memory, search_mem_before);
  ASSERT_GE(metrics.heap_used_bytes, heap_mem_before);
  size_t search_delta = metrics.search_stats.used_memory - search_mem_before;
  size_t heap_delta = metrics.heap_used_bytes - heap_mem_before;

  // The level-0 block alone allocates capacity * size_data_per_element_ bytes.
  // With M=16 (default), maxM0_ = 32, size_data_per_element_ >= 32*4 + 8 = 136 bytes,
  // so 1024 * 100 is a safe lower bound.
  constexpr size_t kMinLevel0Bytes = kCapacity * 100;
  EXPECT_GE(search_delta, kMinLevel0Bytes) << "HNSW index creation must bump search_used memory";
  EXPECT_GE(heap_delta, kMinLevel0Bytes) << "HNSW index creation must bump heap_used_bytes";
  // The HNSW contribution is added to both gauges. heap_used_bytes also rolls up
  // other shard-local state (ShardDocIndices::GetUsedMemory, mimalloc heap, etc.),
  // so it can grow strictly more than search_used; exact equality is too strict.
  EXPECT_GE(heap_delta, search_delta)
      << "heap_used_bytes must include the HNSW contribution counted in search_used";
}

// Test how asynchronous indexing indexes documents and reports its progress
TEST_F(SearchFamilyTest, Indexing) {
  // Create documents
#ifdef NDEBUG
  constexpr size_t kNumDocs = 10'000;
#else
  constexpr size_t kNumDocs = 1'000;
#endif

  for (size_t i = 0; i < kNumDocs; i++) {
    Run({"hset", absl::StrCat("doc-", i), "t", absl::StrCat("some long text at ", i), "v1",
         absl::StrCat(i / 10), "v2", absl::StrCat(i / 1000)});
  }

  string_view create_cmd[] = {"ft.create", "i1", "schema", "v1", "numeric", "t", "text"};

  // Drop immediately to check cancel
  {
    Run(create_cmd);
    for (size_t i = 0; i < 3; i++)
      ThisFiber::Yield();
    Run({"ft.dropindex", "i1"});
  }

  // Update with ft.alter to check restart
  {
    Run(create_cmd);
    for (size_t i = 0; i < 5; i++)
      ThisFiber::Yield();
    Run({"ft.alter", "i1", "schema", "add", "v2", "numeric"});
  }

  // loop and wait for index construction
  absl::Time deadline = absl::Now() + absl::Seconds(10);
  size_t iterations = 0;
  bool seen_full = false;
  double prev_percent = 0;
  while (true) {
    auto resp = Run({"ft.info", "i1"});
    auto arr = resp.GetVec();

    auto find_field = [&arr](string_view field) {
      return ++std::find_if(arr.begin(), arr.end(), [field](const auto& i) { return i == field; });
    };

    auto num_docs = find_field("num_docs");
    auto indexing = find_field("indexing");
    auto percent_indexed = find_field("percent_indexed");

    if (indexing->GetInt() == 0) {
      EXPECT_THAT(*num_docs, IntArg(kNumDocs));
      EXPECT_EQ(*percent_indexed, "1");
      break;
    }

    // Check basic invariants
    EXPECT_FALSE(seen_full);
    seen_full |= num_docs->GetInt() == kNumDocs;
    EXPECT_THAT(*indexing, IntArg(1));

    // Progress is past 0, only grows, stays below 1 and has at most 4 decimals ("0.xxxx")
    double percent = 0;
    ASSERT_TRUE(absl::SimpleAtod(percent_indexed->GetView(), &percent)) << *percent_indexed;
    EXPECT_GT(percent, 0);
    EXPECT_GE(percent, prev_percent);
    EXPECT_LT(percent, 1);
    EXPECT_LE(percent_indexed->GetView().size(), 6u) << *percent_indexed;
    prev_percent = percent;

    // Check search doesn't return any errors
    resp = Run({"ft.search", "i1", "@v1:[10 20]"});
    EXPECT_THAT(resp, Not(ErrArg("")));

    iterations++;
    ASSERT_LE(absl::Now(), deadline);
  }

  EXPECT_GT(iterations, 0u);  // ensure we observed indexing-in-progress state at least once

  auto resp = Run({"ft.search", "i1", "@v1:[10 20]", "LIMIT", "0", "0"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(110)));

  // check added with alter field v2 is fully indexed
  resp = Run({"ft.search", "i1", "@v2:[0 10000]", "LIMIT", "0", "0"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(kNumDocs)));
}

namespace {

struct BuildSample {
  double percent;
  size_t num_docs;
};

// Runs `start` and samples build progress of `index` on every shard between builder steps.
vector<vector<BuildSample>> SampleBuildProgress(string_view index,
                                                absl::FunctionRef<void()> start) {
  vector<vector<BuildSample>> samples(shard_set->size());
  vector<fb2::Fiber> samplers;
  for (unsigned sid = 0; sid < shard_set->size(); sid++) {
    samplers.push_back(shard_set->pool()->at(sid)->LaunchFiber([&samples, index, sid] {
      auto* indices = EngineShard::tlocal()->search_indices();
      auto building = [&] {
        auto* shard_index = indices->GetIndex(index);
        return shard_index && shard_index->GetInfo().indexing;
      };
      absl::Time deadline = absl::Now() + absl::Seconds(10);
      while (!building() && absl::Now() < deadline)
        ThisFiber::Yield();

      while (auto* shard_index = indices->GetIndex(index)) {
        DocIndexInfo info = shard_index->GetInfo();
        samples[sid].push_back({info.percent_indexed, info.num_docs});
        if (!info.indexing)
          break;
        ThisFiber::Yield();
      }
    }));
  }
  start();
  for (auto& sampler : samplers)
    sampler.Join();
  return samples;
}

// Checks the progress contract per shard; `scan_end` bounds the scan share from both sides
void ExpectBuildProgress(string_view label, const vector<vector<BuildSample>>& samples,
                         double scan_end, double last_above) {
  SCOPED_TRACE(label);
  bool scan_sampled = false;
  double last_building = 0;
  for (size_t sid = 0; sid < samples.size(); sid++) {
    const auto& shard = samples[sid];
    ASSERT_GE(shard.size(), 4u) << "shard " << sid;
    EXPECT_EQ(shard.back().percent, 1.0) << "shard " << sid;

    auto building = absl::MakeConstSpan(shard).first(shard.size() - 1);
    set<double> distinct;
    for (size_t i = 0; i < building.size(); i++) {
      const auto& [percent, num_docs] = building[i];
      EXPECT_LT(percent, 1) << "shard " << sid << " sample " << i;
      if (i > 0) {
        EXPECT_GE(percent, building[i - 1].percent) << "shard " << sid << " sample " << i;
      }
      if (num_docs < shard.back().num_docs) {
        scan_sampled = true;
        EXPECT_LE(percent, scan_end) << "shard " << sid << " sample " << i;
      } else if (scan_end < 1) {
        EXPECT_GE(percent, 0.9 * scan_end) << "shard " << sid << " sample " << i;
      }
      distinct.insert(percent);
    }
    EXPECT_GE(distinct.size(), 3u) << "shard " << sid;
    last_building = max(last_building, building.back().percent);
  }
  EXPECT_TRUE(scan_sampled);
  // Some shard was sampled in its last phase past `last_above`
  EXPECT_GT(last_building, last_above);
}

}  // namespace

TEST_F(SearchFamilyTest, IndexingProgress) {
#ifdef NDEBUG
  constexpr size_t kNumDocs = 100'000, kNumVectors = 5'000;
#else
  constexpr size_t kNumDocs = 20'000, kNumVectors = 2'000;
#endif
  constexpr size_t kNumCapped = 20'000;  // docs with the `c` field

  // Lua fills the keyspace much faster than separate commands
  const char* kFillScript = R"(
    --!df flags=allow-undeclared-keys
    for i = 0, tonumber(ARGV[1]) - 1 do
      redis.call('HSET', 'doc-' .. i, 't', 'text ' .. i, 'n', i)
      if i < tonumber(ARGV[2]) then
        redis.call('HSET', 'doc-' .. i, 'v', struct.pack('ffff', i, i % 7, i % 11, 1))
      end
      if i < tonumber(ARGV[3]) then
        redis.call('HSET', 'doc-' .. i, 'c', i)
      end
    end
  )";
  Run({"eval", kFillScript, "0", absl::StrCat(kNumDocs), absl::StrCat(kNumVectors),
       absl::StrCat(kNumCapped)});
  ASSERT_THAT(Run({"dbsize"}), IntArg(kNumDocs));

  auto build = [this](string_view index, vector<string_view> cmd) {
    return SampleBuildProgress(index, [&] { ASSERT_EQ(Run(absl::MakeConstSpan(cmd)), "OK"); });
  };

  // Key scan only
  ExpectBuildProgress(
      "text", build("text", {"ft.create", "text", "prefix", "1", "doc-", "schema", "t", "text"}), 1,
      0.9);

  // Sortable only numeric fields leave nothing to sort after the key scan
  ExpectBuildProgress("sort",
                      build("sort", {"ft.create", "sort", "prefix", "1", "doc-", "schema", "n",
                                     "numeric", "sortable", "noindex"}),
                      1, 0.9);

  // Key scan, then numeric sort (half each when sorted); small blocks make sorting yield often
  const bool sorts_numeric = absl::GetFlag(FLAGS_use_numeric_range_tree);
  const double numeric_scan_end = sorts_numeric ? 0.5 : 1;
  const double numeric_last_above = sorts_numeric ? 0.5 : 0.9;
  ExpectBuildProgress("num",
                      build("num", {"ft.create", "num", "prefix", "1", "doc-", "schema", "n",
                                    "numeric", "blocksize", "100"}),
                      numeric_scan_end, numeric_last_above);

  // One block: no yield while inserting, so the next sample has all values in and is capped
  auto cap_samples = build("cap", {"ft.create", "cap", "prefix", "1", "doc-", "schema", "c",
                                   "numeric", "blocksize", "1000000"});
  ExpectBuildProgress("cap", cap_samples, numeric_scan_end, numeric_last_above);
  if (sorts_numeric) {
    EXPECT_TRUE(std::ranges::any_of(cap_samples, [](const auto& shard) {
      return std::ranges::any_of(shard, [](const BuildSample& s) { return s.percent == 0.9999; });
    }));
  }

  // Key scan, then filling the HNSW graph: 1/9 and 8/9 of the build. FT.INFO follows it too.
  vector<double> ft_info;
  auto vec_samples = SampleBuildProgress("vec", [&] {
    ASSERT_EQ(Run({"ft.create", "vec", "prefix", "1", "doc-", "schema", "t", "text", "v", "vector",
                   "hnsw", "6", "type", "float32", "dim", "4", "distance_metric", "l2"}),
              "OK");
    for (auto info = Run({"ft.info", "vec"}).GetVec(); info[info.size() - 3].GetInt() != 0;
         info = Run({"ft.info", "vec"}).GetVec()) {
      ASSERT_TRUE(absl::SimpleAtod(info.back().GetView(), &ft_info.emplace_back()));
    }
  });
  ExpectBuildProgress("vec", vec_samples, 1.0 / 9, 0.9);
  EXPECT_TRUE(std::ranges::is_sorted(ft_info));
  EXPECT_GE(set<double>(ft_info.begin(), ft_info.end()).size(), 2u);

  // FT.ALTER rebuilds the index from the start
  ExpectBuildProgress(
      "text after alter",
      build("text", {"ft.alter", "text", "schema", "add", "n", "numeric", "blocksize", "100"}),
      numeric_scan_end, numeric_last_above);
}

TEST_F(SearchFamilyTest, Simple) {
  Run({"hset", "d:1", "foo", "baz", "k", "v"});
  Run({"hset", "d:2", "foo", "bar", "k", "v"});
  Run({"hset", "d:3", "foo", "bad", "k", "v"});

  EXPECT_EQ(Run({"ft.create", "i1", "PREFIX", "1", "d:", "SCHEMA", "foo", "TEXT", "k", "TEXT"}),
            "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "@foo:bar"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@foo:bar | @foo:baz"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@foo:(bar|baz|bad)"}), AreDocIds("d:1", "d:2", "d:3"));

  EXPECT_THAT(Run({"ft.search", "i1", "@foo:none"}), kNoResults);

  EXPECT_THAT(Run({"ft.search", "iNone", "@foo:bar"}), ErrArg("iNone: no such index"));
  EXPECT_THAT(Run({"ft.search", "i1", "@@NOTAQUERY@@"}), ErrArg("Query syntax error"));

  // w: prefix is not part of index
  Run({"hset", "w:2", "foo", "this", "k", "v"});
  EXPECT_THAT(Run({"ft.search", "i1", "@foo:this"}), kNoResults);
}

TEST_F(SearchFamilyTest, Errors) {
  Run({"ft.create", "i1", "PREFIX", "1", "d:", "SCHEMA", "foo", "TAG", "bar", "TEXT"});

  // Wrong field
  EXPECT_THAT(Run({"ft.search", "i1", "@whoami:lol"}), ErrArg("Invalid field: whoami"));

  // Wrong field type
  EXPECT_THAT(Run({"ft.search", "i1", "@foo:lol"}), ErrArg("Wrong access type for field: foo"));

  // ft.create index on json schema $.sometag AS sometag TAG SEPARATOR
  EXPECT_THAT(Run({"ft.create", "i2", "ON", "JSON", "SCHEMA", "$.sometag", "AS", "sometag", "TAG",
                   "SEPARATOR"}),
              ErrArg("Tag separator must be a single character. Got ``"));
}

// Regression test: FT.CREATE with a huge PREFIX/STOPWORDS count must not OOM-crash the server.
// Previously, ParsePrefix called index->prefixes.reserve(count) with a user-supplied count,
// causing a 3.2 TB allocation for count=99999999999.
// ParseStopwords had the same unbounded-loop issue.
TEST_F(SearchFamilyTest, HugeCountNoOOM) {
  // PREFIX: 99999999999 * sizeof(std::string) = ~3.2 TB — must return syntax error, not crash
  EXPECT_THAT(Run({"ft.create", "idx1", "ON", "HASH", "PREFIX", "99999999999", "doc:", "SCHEMA",
                   "content", "TEXT"}),
              ErrArg(kSyntaxErr));
  EXPECT_THAT(Run({"ft.info", "idx1"}), ErrArg(""));  // index must not have been created

  // STOPWORDS: same unbounded-loop protection
  EXPECT_THAT(Run({"ft.create", "idx2", "ON", "HASH", "STOPWORDS", "99999999999", "the", "a", "an",
                   "SCHEMA", "content", "TEXT"}),
              ErrArg(kSyntaxErr));
  EXPECT_THAT(Run({"ft.info", "idx2"}), ErrArg(""));

  // Verify the server is still alive
  EXPECT_EQ(Run({"ping"}), "PONG");
}

// A deeply nested query must not overflow the small fiber stack. The query tree is walked during
// evaluation, scoring-stats collection, profiling and destruction; those walks are iterative.
TEST_F(SearchFamilyTest, DeeplyNestedQueryNoStackOverflow) {
  // `~` (TILDE/optional) is right-recursive, so `~~~...hello` builds a tree one level per char.
  const string deep = string(2000, '~') + "hello";
  ASSERT_LT(deep.size(), 10240u) << "query must stay under the length limit";

  EXPECT_EQ(Run({"FT.CREATE", "i1", "SCHEMA", "t", "TEXT"}), "OK");
  EXPECT_EQ(Run({"FT.CREATE", "vidx", "ON", "HASH", "SCHEMA", "t", "TEXT", "v", "VECTOR", "FLAT",
                 "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"}),
            "OK");
  Run({"HSET", "doc1", "t", "hello"});

  // SEARCH/AGGREGATE/HYBRID evaluate the query; the server must survive and return correct results.
  // The ~-chain never filters, so it matches the indexed doc.
  EXPECT_THAT(Run({"FT.SEARCH", "i1", deep}), AreDocIds("doc1"));
  Run({"FT.AGGREGATE", "i1", deep});
  Run({"FT.HYBRID", "vidx", "SEARCH", deep, "VSIM", "@v", "$b", "KNN", "5", "PARAMS", "2", "b",
       FloatVec(1.0f, 0.0f)});

  // LIMITED keeps the reply shallow while still profiling the deep tree.
  Run({"FT.PROFILE", "i1", "SEARCH", "LIMITED", "QUERY", deep});

  // FILTER and APPLY expressions are walked iteratively too, also when parsing fails.
  string sum = "1", power = "1", ors = "0", calls;
  for (int i = 1; i < 5000; ++i) {
    sum += "+1";
    power += "^1";
  }
  for (int i = 0; i < 3000; ++i)
    ors += "||0";
  ors += "||1";
  for (int i = 0; i < 2000; ++i)
    calls += "abs(";
  calls += "1" + string(2000, ')');
  const string negs = string(10000, '-') + "1", nots = string(10000, '!') + "1";

  EXPECT_THAT(Run({"FT.AGGREGATE", "i1", "*", "FILTER", "(" + nots + ")+"}),
              ErrArg("FILTER expression error"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "i1", "*", "APPLY", sum, "AS", "x", "APPLY", power, "AS", "y",
                   "APPLY", negs, "AS", "z", "APPLY", calls, "AS", "w"}),
              IsUnordArrayWithSize(IsMap("x", "5000", "y", "1", "z", "1", "w", "1")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "@t", "FILTER", nots, "FILTER", ors}),
              IsUnordArrayWithSize(IsMap("t", "hello")));

  EXPECT_EQ(Run({"PING"}), "PONG");
}

TEST_F(SearchFamilyTest, NoPrefix) {
  Run({"hset", "d:1", "a", "one", "k", "v"});
  Run({"hset", "d:2", "a", "two", "k", "v"});
  Run({"hset", "d:3", "a", "three", "k", "v"});

  EXPECT_EQ(Run({"ft.create", "i1", "schema", "a", "text", "k", "text"}), "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "one | three"}), AreDocIds("d:1", "d:3"));
}

TEST_F(SearchFamilyTest, Json) {
  Run({"json.set", "k1", ".", R"({"a": "small test", "b": "some details"})"});
  Run({"json.set", "k2", ".", R"({"a": "another test", "b": "more details"})"});
  Run({"json.set", "k3", ".", R"({"a": "last test", "b": "secret details"})"});

  EXPECT_EQ(Run({"ft.create", "i1", "on", "json", "schema", "$.a", "as", "a", "text", "$.b", "as",
                 "b", "text"}),
            "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "some|more"}), AreDocIds("k1", "k2"));
  EXPECT_THAT(Run({"ft.search", "i1", "some|more|secret"}), AreDocIds("k1", "k2", "k3"));

  EXPECT_THAT(Run({"ft.search", "i1", "@a:last @b:details"}), AreDocIds("k3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@a:(another|small)"}), AreDocIds("k1", "k2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@a:(another|small|secret)"}), AreDocIds("k1", "k2"));

  EXPECT_THAT(Run({"ft.search", "i1", "none"}), kNoResults);
  EXPECT_THAT(Run({"ft.search", "i1", "@a:small @b:secret"}), kNoResults);
}

TEST_F(SearchFamilyTest, JsonAttributesPaths) {
  Run({"json.set", "k1", ".", R"(   {"nested": {"value": "no"}} )"});
  Run({"json.set", "k2", ".", R"(   {"nested": {"value": "yes"}} )"});
  Run({"json.set", "k3", ".", R"(   {"nested": {"value": "maybe"}} )"});

  EXPECT_EQ(
      Run({"ft.create", "i1", "on", "json", "schema", "$.nested.value", "as", "value", "text"}),
      "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "yes"}), AreDocIds("k2"));
}

TEST_F(SearchFamilyTest, JsonIdentifierWithBrackets) {
  Run({"json.set", "k1", ".", R"({"name":"London","population":8.8,"continent":"Europe"})"});
  Run({"json.set", "k2", ".", R"({"name":"Athens","population":3.1,"continent":"Europe"})"});
  Run({"json.set", "k3", ".", R"({"name":"Tel-Aviv","population":1.3,"continent":"Asia"})"});
  Run({"json.set", "k4", ".", R"({"name":"Hyderabad","population":9.8,"continent":"Asia"})"});

  EXPECT_EQ(Run({"ft.create", "i1", "on", "json", "schema", "$[\"name\"]", "as", "name", "tag",
                 "$[\"population\"]", "as", "population", "numeric", "sortable", "$[\"continent\"]",
                 "as", "continent", "tag"}),
            "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "(@continent:{Europe})"}), AreDocIds("k1", "k2"));
}

TEST_F(SearchFamilyTest, JsonArrayValues) {
  string_view D1 = R"(
{
  "name": "Alex",
  "plays" : [
    {"game": "Pacman", "score": 10},
    {"game": "Tetris", "score": 15}
  ],
  "areas": ["EU-west", "EU-central"]
}
)";
  string_view D2 = R"(
{
  "name": "Bob",
  "plays" : [
    {"game": "Pacman", "score": 15},
    {"game": "Mario", "score": 7}
  ],
  "areas": ["US-central"]
}
)";
  string_view D3 = R"(
{
  "name": "Caren",
  "plays" : [
    {"game": "Doom", "score": 20},
    {"game": "Mario", "score": 9},
    {"game": "Doom", "score": 20}
  ],
  "areas": ["EU-central", "EU-east"]
}
)";

  Run({"json.set", "k1", ".", D1});
  Run({"json.set", "k2", ".", D2});
  Run({"json.set", "k3", ".", D3});

  Run({"ft.create", "i1",
       "on",        "json",
       "schema",    "$.name",
       "as",        "name",
       "text",      "$.plays[*].game",
       "as",        "games",
       "tag",       "$.plays[*].score",
       "as",        "scores",
       "numeric",   "$.areas[*]",
       "as",        "areas",
       "tag"});
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "*"}), AreDocIds("k1", "k2", "k3"));

  // Find players by games
  EXPECT_THAT(Run({"ft.search", "i1", "@games:{Tetris | Mario | Doom}"}),
              AreDocIds("k1", "k2", "k3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@games:{Pacman}"}), AreDocIds("k1", "k2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@games:{Mario}"}), AreDocIds("k2", "k3"));

  // Find players by scores
  EXPECT_THAT(Run({"ft.search", "i1", "@scores:[15 15]"}), AreDocIds("k1", "k2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@scores:[0 (10]"}), AreDocIds("k2", "k3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@scores:[(15 20]"}), AreDocIds("k3"));

  // Find platers by areas
  EXPECT_THAT(Run({"ft.search", "i1", "@areas:{'EU-central'}"}), AreDocIds("k1", "k3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@areas:{'US-central'}"}), AreDocIds("k2"));

  // Test complicated RETURN expression
  auto res = Run(
      {"ft.search", "i1", "@name:bob", "return", "3", "max($.plays[*].score)", "as", "max-score"});
  EXPECT_THAT(res, IsMapWithSize("k2", IsMap("max-score", "15")));

  // Test invalid json path expression omits that field
  res = Run({"ft.search", "i1", "@name:alex", "return", "3", "::??INVALID??::", "as", "retval"});
  EXPECT_THAT(res, IsMapWithSize("k1", IsMap()));
}

// Removing WaitForIndexReady here makes FT.SEARCH see only a small fraction
// of the documents, as IndexBuilder is still running.
TEST_F(SearchFamilyTest, FtSearchWaitsForInitialIndexing) {
  constexpr int kDocs = 5000;
  for (int i = 0; i < kDocs; i++) {
    Run({"json.set", absl::StrCat("k", i), ".",
         R"({"name":"x","plays":[{"game":"Pacman","score":1}]})"});
  }

  Run({"ft.create", "i1", "on", "json", "schema", "$.name", "as", "name", "text"});
  WaitForIndexReady("i1", absl::Seconds(60));

  auto resp = Run({"ft.search", "i1", "*", "LIMIT", "0", "0"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(kDocs)));
}

TEST_F(SearchFamilyTest, Tags) {
  Run({"hset", "d:1", "color", "red, green"});
  Run({"hset", "d:2", "color", "green, blue"});
  Run({"hset", "d:3", "color", "blue, red"});
  Run({"hset", "d:4", "color", "red"});
  Run({"hset", "d:5", "color", "green"});
  Run({"hset", "d:6", "color", "blue"});

  EXPECT_EQ(Run({"ft.create", "i1", "on", "hash", "schema", "color", "tag", "dummy", "numeric"}),
            "OK");
  WaitForIndexReady("i1");
  EXPECT_THAT(Run({"ft.tagvals", "i2", "color"}), ErrArg("i2: no such index"));
  EXPECT_THAT(Run({"ft.tagvals", "i1", "foo"}), ErrArg("No such field"));
  EXPECT_THAT(Run({"ft.tagvals", "i1", "dummy"}), ErrArg("Not a tag field"));
  auto resp = Run({"ft.tagvals", "i1", "color"});
  ASSERT_THAT(resp, IsArray("blue", "green", "red"));

  // Tags don't participate in full text search
  EXPECT_THAT(Run({"ft.search", "i1", "red"}), kNoResults);

  EXPECT_THAT(Run({"ft.search", "i1", "@color:{ red }"}), AreDocIds("d:1", "d:3", "d:4"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{green}"}), AreDocIds("d:1", "d:2", "d:5"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), AreDocIds("d:2", "d:3", "d:6"));

  EXPECT_THAT(Run({"ft.search", "i1", "@color:{red | green}"}),
              AreDocIds("d:1", "d:2", "d:3", "d:4", "d:5"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue | green}"}),
              AreDocIds("d:1", "d:2", "d:3", "d:5", "d:6"));

  EXPECT_EQ(Run({"ft.create", "i2", "on", "hash", "schema", "c1", "as", "c2", "tag"}), "OK");

  EXPECT_THAT(Run({"ft.tagvals", "i2", "c1"}), ErrArg("No such field"));
  EXPECT_THAT(Run({"ft.tagvals", "i2", "c2"}), ArrLen(0));
}

TEST_F(SearchFamilyTest, TagOptions) {
  Run({"hset", "d:1", "color", "    red/   green // bLUe   "});
  Run({"hset", "d:2", "color", "blue   /// GReeN   "});
  Run({"hset", "d:3", "color", "grEEn // yellow   //"});
  Run({"hset", "d:4", "color", "  /blue/green/  "});

  EXPECT_EQ(Run({"ft.create", "i1", "on", "hash", "schema", "color", "tag", "casesensitive",
                 "separator", "/"}),
            "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "@color:{green}"}), AreDocIds("d:1", "d:4"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{GReeN}"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), AreDocIds("d:2", "d:4"));
}

TEST_F(SearchFamilyTest, SymbolsInTag) {
  Run({"FT.CREATE", "demo_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "tags", "TAG"});
  Run({"HSET", "doc:1", "name", "First Item", "tags", "@first"});
  Run({"HSET", "doc:2", "name", "Second Item", "tags", "?second"});
  Run({"HSET", "doc:3", "name", "Third Item", "tags", ":third"});
  Run({"HSET", "doc:4", "name", "Fourth Item", "tags", "\"fourth"});
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{\?second})"}), AreDocIds("doc:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{\@first})"}), AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{\:third})"}), AreDocIds("doc:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{\"fourth})"}), AreDocIds("doc:4"));
}

TEST_F(SearchFamilyTest, QuotedTagEscapes) {
  Run({"FT.CREATE", "demo_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "tags", "TAG"});
  Run({"HSET", "doc:1", "tags", R"(tnt\backslash)"});
  Run({"HSET", "doc:2", "tags", "tnt\"quote"});
  Run({"HSET", "doc:3", "tags", "plain-value"});
  Run({"HSET", "doc:4", "tags", "foo bar"});
  Run({"HSET", "doc:5", "tags", R"(a\b)"});
  Run({"HSET", "doc:6", "tags", "c"});
  Run({"HSET", "doc:7", "tags", R"(C:\)"});
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"tnt\\backslash"})", "DIALECT", "2"}),
              AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"tnt\"quote"})", "DIALECT", "2"}),
              AreDocIds("doc:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"plain-value"})", "DIALECT", "2"}),
              AreDocIds("doc:3"));

  // A quoted value may contain spaces, which the bare {foo bar} form cannot express.
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"foo bar"})", "DIALECT", "2"}),
              AreDocIds("doc:4"));

  // OR-list of quoted members, each unescaped independently.
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"a\\b"|"c"})", "DIALECT", "2"}),
              AreDocIds("doc:5", "doc:6"));

  // Value ending in a backslash: the doubled query matches the stored `C:\`, and the lone-backslash
  // query must not abort the server (it unescapes to `C:`, which matches nothing here).
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"C:\\"})", "DIALECT", "2"}),
              AreDocIds("doc:7"));
  EXPECT_THAT(Run({"FT.SEARCH", "demo_idx", R"(@tags:{"C:\"})", "DIALECT", "2"}), kNoResults);
  EXPECT_EQ(Run({"PING"}), "PONG");
}

TEST_F(SearchFamilyTest, QuotedTagEscapesJson) {
  Run({"FT.CREATE", "json_idx", "ON", "JSON", "PREFIX", "1", "jdoc:", "SCHEMA", "$.tag", "AS",
       "tag", "TAG"});
  // JSON unescapes "a\\b" to the stored tag value a\b.
  Run({"JSON.SET", "jdoc:1", "$", R"({"tag":"a\\b"})"});
  EXPECT_THAT(Run({"FT.SEARCH", "json_idx", R"(@tag:{"a\\b"})", "DIALECT", "2"}),
              AreDocIds("jdoc:1"));
}

TEST_F(SearchFamilyTest, QuotedTagEscapesCaseSensitive) {
  Run({"FT.CREATE", "cs_idx", "ON", "HASH", "PREFIX", "1", "cs:", "SCHEMA", "tags", "TAG",
       "CASESENSITIVE"});
  Run({"HSET", "cs:1", "tags", R"(ACME\Admin)"});
  // Exact case matches; wrong case does not.
  EXPECT_THAT(Run({"FT.SEARCH", "cs_idx", R"(@tags:{"ACME\\Admin"})", "DIALECT", "2"}),
              AreDocIds("cs:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "cs_idx", R"(@tags:{"acme\\admin"})", "DIALECT", "2"}), kNoResults);
}

// The quoted (UnescapeTerm) and unquoted (make_Tag) tag paths share one unescape helper, so an
// escaped value must be found identically by both query forms. Guards the make_Tag/UnescapeTerm
// dedup: any divergence between the two paths would surface here. The colon steers the unquoted
// form through make_Tag (TAG_VAL) rather than the TERM rule.
TEST_F(SearchFamilyTest, QuotedUnquotedTagEscapeEquivalence) {
  Run({"FT.CREATE", "eqv_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "tags", "TAG"});
  Run({"HSET", "doc:1", "tags", R"(a:b\c)"});  // stored value: a:b\c

  EXPECT_THAT(Run({"FT.SEARCH", "eqv_idx", R"(@tags:{a:b\\c})", "DIALECT", "2"}),
              AreDocIds("doc:1"));  // unquoted -> make_Tag
  EXPECT_THAT(Run({"FT.SEARCH", "eqv_idx", R"(@tags:{"a:b\\c"})", "DIALECT", "2"}),
              AreDocIds("doc:1"));  // quoted -> UnescapeTerm
  EXPECT_THAT(Run({"FT.SEARCH", "eqv_idx", R"(@tags:{a:b\\c*})", "DIALECT", "2"}),
              AreDocIds("doc:1"));  // prefix glob -> make_Tag marker-trim branch
}

TEST_F(SearchFamilyTest, TagNumbers) {
  Run({"hset", "d:1", "number", "1"});
  Run({"hset", "d:2", "number", "2"});
  Run({"hset", "d:3", "number", "3"});

  EXPECT_EQ(Run({"ft.create", "i1", "on", "hash", "schema", "number", "tag"}), "OK");
  WaitForIndexReady("i1");

  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1}"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1|2}"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1|2|3}"}), AreDocIds("d:1", "d:2", "d:3"));

  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1.0|2|3.0}"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1|2|3.0}"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "@number:{1|hello|2}"}), AreDocIds("d:1", "d:2"));
}

TEST_F(SearchFamilyTest, ReturnEmptyFieldValue) {
  EXPECT_EQ(Run({"ft.create", "probe", "ON", "JSON", "PREFIX", "1", "probe:", "SCHEMA", "$.parent",
                 "AS", "parent", "TAG", "$.body", "AS", "body", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"json.set", "probe:1", "$", R"({"parent":"","body":""})"}), "OK");
  EXPECT_EQ(Run({"json.set", "probe:2", "$", R"({"parent":"a","body":"hello"})"}), "OK");

  auto resp = Run({"ft.search", "probe", "*", "RETURN", "2", "parent", "body", "SORTBY", "parent"});
  EXPECT_THAT(resp, IsMapWithSize("probe:1", IsMap("parent", "", "body", ""), "probe:2",
                                  IsMap("parent", "a", "body", "hello")));

  EXPECT_EQ(Run({"ft.create", "hprobe", "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "parent",
                 "TAG", "body", "TEXT"}),
            "OK");
  Run({"hset", "h:1", "parent", "", "body", ""});
  Run({"hset", "h:2", "parent", "a", "body", "hello"});

  resp = Run({"ft.search", "hprobe", "*", "RETURN", "2", "parent", "body", "SORTBY", "parent"});
  EXPECT_THAT(resp, IsMapWithSize("h:1", IsMap("parent", "", "body", ""), "h:2",
                                  IsMap("parent", "a", "body", "hello")));
}

TEST_F(SearchFamilyTest, TagEscapeCharacters) {
  EXPECT_EQ(Run({"ft.create", "item_idx", "ON", "JSON", "PREFIX", "1", "p", "SCHEMA", "$.name",
                 "AS", "name", "TAG"}),
            "OK");
  EXPECT_EQ(Run({"json.set", "p:1", "$", "{\"name\":\"escape-error\"}"}), "OK");

  auto resp = Run({"ft.search", "item_idx", "@name:{escape\\-err*}"});
  EXPECT_THAT(resp, AreDocIds("p:1"));
}

TEST_F(SearchFamilyTest, Numbers) {
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "i", "numeric", "j", "numeric"}), "OK");

  for (unsigned i = 0; i <= 10; i++) {
    for (unsigned j = 0; j <= 10; j++) {
      auto key = absl::StrCat("i", i, "j", j);
      Run({"hset", key, "i", absl::StrCat(i), "j", absl::StrCat(j)});
    }
  }

  // Test simple ranges:
  EXPECT_THAT(Run({"ft.search", "i1", "@i:[5 5] @j:[5 5]"}), AreDocIds("i5j5"));

  EXPECT_THAT(Run({"ft.search", "i1", "@i:[0 1] @j:[9 10]"}),
              AreDocIds("i0j9", "i0j10", "i1j9", "i1j10"));

  EXPECT_THAT(Run({"ft.search", "i1", "@i:[7 8] @j:[2 3]"}),
              AreDocIds("i7j2", "i7j3", "i8j2", "i8j3"));

  // Test union of ranges:
  EXPECT_THAT(Run({"ft.search", "i1", "(@i:[1 2] | @i:[6 6]) @j:[7 7]"}),
              AreDocIds("i1j7", "i2j7", "i6j7"));

  EXPECT_THAT(Run({"ft.search", "i1", "(@i:[1 5] | @i:[1 3] | @i:[3 5]) @j:[7 7]"}),
              AreDocIds("i1j7", "i2j7", "i3j7", "i4j7", "i5j7"));

  // Test intersection of ranges:
  EXPECT_THAT(Run({"ft.search", "i1", "(@i:[9 9]) (@j:[5 7] @j:[6 8])"}),
              AreDocIds("i9j6", "i9j7"));

  EXPECT_THAT(Run({"ft.search", "i1", "@i:[9 9] (@j:[4 6] @j:[1 5] @j:[5 10])"}),
              AreDocIds("i9j5"));

  EXPECT_THAT(Run({"ft.search", "i1", "@i:[9 9] (@j:[4 6] @j:[1 5] @j:[5 10])"}),
              AreDocIds("i9j5"));

  // Test negation of ranges:
  EXPECT_THAT(Run({"ft.search", "i1", "@i:[9 9] -@j:[1 10]"}), AreDocIds("i9j0"));
  EXPECT_THAT(Run({"ft.search", "i1", "-@i:[0 9] -@j:[1 10]"}), AreDocIds("i10j0"));

  // Test empty range
  EXPECT_THAT(Run({"ft.search", "i1", "@i:[9 1]"}), AreDocIds());
  EXPECT_THAT(Run({"ft.search", "i1", "@j:[5 0]"}), AreDocIds());
  EXPECT_THAT(Run({"ft.search", "i1", "@i:[7 1] @j:[6 2]"}), AreDocIds());
}

TEST_F(SearchFamilyTest, TestLimit) {
  Run({"ft.create", "i1", "SCHEMA", "match", "text"});

  for (unsigned i = 0; i < 20; i++)
    Run({"hset", to_string(i), "match", "all"});

  // Default limit is 10
  auto resp = Run({"ft.search", "i1", "all"});
  EXPECT_THAT(resp, ArrLen(10 * 2 + 1));

  resp = Run({"ft.search", "i1", "all", "limit", "0", "0"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(20)));

  resp = Run({"ft.search", "i1", "all", "limit", "0", "5"});
  EXPECT_THAT(resp, ArrLen(5 * 2 + 1));

  resp = Run({"ft.search", "i1", "all", "limit", "17", "5"});
  EXPECT_THAT(resp, ArrLen(3 * 2 + 1));
}

string_view FloatSV(const float* f) {
  return {reinterpret_cast<const char*>(f), sizeof(float)};
}

auto MatchEntry = [](string key, auto... fields) { return IsMapWithSize(key, IsMap(fields...)); };

TEST_F(SearchFamilyTest, ReturnOption) {
  for (unsigned i = 0; i < 20; i++) {
    const float score = i;
    Run({"hset", "k"s + to_string(i), "longA", to_string(i), "longB", to_string(i + 1), "longC",
         to_string(i + 2), "secret", to_string(i + 3), "vector", FloatSV(&score)});
  }

  Run({"ft.create", "i1",     "SCHEMA", "longA",   "AS",    "justA", "TEXT",
       "longB",     "AS",     "justB",  "NUMERIC", "longC", "AS",    "justC",
       "NUMERIC",   "vector", "VECTOR", "FLAT",    "2",     "DIM",   "1"});
  WaitForIndexReady("i1");

  // Check all fields are returned
  auto resp = Run({"ft.search", "i1", "@justA:0"});
  EXPECT_THAT(resp, MatchEntry("k0", "longA", "0", "longB", "1", "longC", "2", "secret", "3",
                               "vector", FloatVec1(0.0f)));

  // Check no fields are returned
  resp = Run({"ft.search", "i1", "@justA:0", "return", "0"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "k0"));

  resp = Run({"ft.search", "i1", "@justA:0", "nocontent"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "k0"));

  // Check only one field is returned (and with original identifier)
  resp = Run({"ft.search", "i1", "@justA:0", "return", "1", "longA"});
  EXPECT_THAT(resp, MatchEntry("k0", "longA", "0"));

  // Check only one field is returned with right alias
  resp = Run({"ft.search", "i1", "@justA:0", "return", "3", "longB", "as", "madeupname"});
  EXPECT_THAT(resp, MatchEntry("k0", "madeupname", "1"));

  // Check two fields
  resp = Run({"ft.search", "i1", "@justA:0", "return", "4", "longB", "as", "madeupname", "longC"});
  EXPECT_THAT(resp, MatchEntry("k0", "madeupname", "1", "longC", "2"));

  // Check non-existing field
  resp = Run({"ft.search", "i1", "@justA:0", "return", "1", "nothere"});
  EXPECT_THAT(resp, MatchEntry("k0"));

  // Checl implcit __vector_score is provided
  float score = 20;
  resp = Run({"ft.search", "i1", "@justA:0 => [KNN 20 @vector $vector]", "SORTBY", "__vector_score",
              "DESC", "RETURN", "1", "longA", "PARAMS", "2", "vector", FloatSV(&score)});
  EXPECT_THAT(resp, MatchEntry("k0", "longA", "0"));

  // Check sort doesn't shadow knn return alias
  score = 20;
  resp = Run({"ft.search", "i1", "@justA:0 => [KNN 20 @vector $vector AS vec_return]", "SORTBY",
              "vec_return", "DESC", "RETURN", "1", "vec_return", "PARAMS", "2", "vector",
              FloatSV(&score)});
  EXPECT_THAT(resp, MatchEntry("k0", "vec_return", "20"));
}

TEST_F(SearchFamilyTest, ReturnOptionJson) {
  const string_view j =
      R"({"actions":["fly","sleep"],"name":"dragon","not_indexed":true,"size":3})";
  Run({"json.set", "k1", ".", j});
  Run({"ft.create", "i1", "on", "json", "schema", "$.name", "as", "name", "text", "$.actions[0]",
       "as", "primary_action", "tag", "$.size", "as", "size", "numeric"});
  WaitForIndexReady("i1");

  // Return whole document as a single field by default
  EXPECT_THAT(Run({"ft.search", "i1", "*"}), MatchEntry("k1", "$", j));

  // RETURN 0
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "0"}), IsArray(IntArg(1), "k1"));

  // RETURN by full path
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "1", "$.name"}),
              MatchEntry("k1", "$.name", "dragon"));
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "1", "$.actions"}),
              MatchEntry("k1", "$.actions", "[\"fly\",\"sleep\"]"));

  // RETURN by full path with alias
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "3", "$.name", "as", "n"}),
              MatchEntry("k1", "n", "dragon"));

  // RETURN by schema alias
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "1", "name"}),
              MatchEntry("k1", "name", "dragon"));
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "1", "primary_action"}),
              MatchEntry("k1", "primary_action", "fly"));

  // RETURN by schema alias with new alias
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "3", "name", "as", "n"}),
              MatchEntry("k1", "n", "dragon"));
  EXPECT_THAT(Run({"ft.search", "i1", "*", "return", "3", "primary_action", "as", "pa"}),
              MatchEntry("k1", "pa", "fly"));

  // Whole document with SORTBY includes sortable field as return field
  EXPECT_THAT(Run({"ft.search", "i1", "*", "sortby", "size"}),
              MatchEntry("k1", "$", j, "size", "3"));

  // RETURN with SORTBY doesn't include sortable field
  EXPECT_THAT(Run({"ft.search", "i1", "*", "sortby", "size", "return", "1", "name"}),
              MatchEntry("k1", "name", "dragon"));
}

// A returned HASH vector field echoes the raw stored binary buffer.
TEST_F(SearchFamilyTest, VectorReturnRawBytesHash) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  const string vec = Vec3ToBytes(1.0f, 2.0f, 3.0f);  // 12 raw bytes
  Run({"HSET", "d:a", "v", vec});

  // Explicit RETURN of the vector field.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "RETURN", "1", "v"}), MatchEntry("d:a", "v", vec));

  // Default serialization (no RETURN) echoes the same raw buffer.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*"}), MatchEntry("d:a", "v", vec));
}

// A JSON vector field is returned as its array text, not omitted.
TEST_F(SearchFamilyTest, VectorReturnJson) {
  Run({"FT.CREATE", "idx",     "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",     "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT32", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"v": [1, 2, 3]})"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "RETURN", "1", "v"}),
              MatchEntry("d:a", "v", "[1,2,3]"));
}

// A KNN query that also returns the candidate vectors: score numeric, vector raw.
TEST_F(SearchFamilyTest, VectorReturnWithKnn) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  const string va = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  Run({"HSET", "d:a", "v", va});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "* => [KNN 1 @v $q AS dist]", "RETURN", "2", "v", "dist",
                   "PARAMS", "2", "q", q, "DIALECT", "2"}),
              MatchEntry("d:a", "v", va, "dist", "0"));
}

TEST_F(SearchFamilyTest, JsonKnnImplicitVectorScore) {
  Run({"FT.CREATE",
       "idx",
       "ON",
       "JSON",
       "PREFIX",
       "1",
       "d:",
       "SCHEMA",
       "$.content",
       "AS",
       "content",
       "TEXT",
       "$.v",
       "AS",
       "v",
       "VECTOR",
       "FLAT",
       "6",
       "TYPE",
       "FLOAT32",
       "DIM",
       "3",
       "DISTANCE_METRIC",
       "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"content":"a","v":[1,0,0]})"});
  Run({"JSON.SET", "d:b", "$", R"({"content":"b","v":[2,0,0]})"});
  Run({"JSON.SET", "d:c", "$", R"({"content":"c","v":[4,0,0]})"});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 3 @v $q]", "RETURN", "2", "content", "__v_score",
                   "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, IsArray(IntArg(3), "d:a", IsMap("content", "a", "__v_score", "0"), "d:b",
                            IsMap("content", "b", "__v_score", "1"), "d:c",
                            IsMap("content", "c", "__v_score", "3")));
}

TEST_F(SearchFamilyTest, JsonKnnImplicitVectorScoreSortBy) {
  Run({"FT.CREATE", "idx",     "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",     "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT32", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"v":[1,0,0]})"});
  Run({"JSON.SET", "d:b", "$", R"({"v":[2,0,0]})"});
  Run({"JSON.SET", "d:c", "$", R"({"v":[4,0,0]})"});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 2 @v $q]", "SORTBY", "__v_score", "RETURN", "1",
                   "__v_score", "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp,
              IsArray(IntArg(2), "d:a", IsMap("__v_score", "0"), "d:b", IsMap("__v_score", "1")));
}

TEST_F(SearchFamilyTest, JsonHnswKnnImplicitVectorScore) {
  Run({"FT.CREATE",
       "idx",
       "ON",
       "JSON",
       "PREFIX",
       "1",
       "d:",
       "SCHEMA",
       "$.content",
       "AS",
       "content",
       "TEXT",
       "$.v",
       "AS",
       "v",
       "VECTOR",
       "HNSW",
       "8",
       "TYPE",
       "FLOAT32",
       "DIM",
       "3",
       "DISTANCE_METRIC",
       "L2",
       "M",
       "16"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"content":"a","v":[1,0,0]})"});
  Run({"JSON.SET", "d:b", "$", R"({"content":"b","v":[2,0,0]})"});
  Run({"JSON.SET", "d:c", "$", R"({"content":"c","v":[4,0,0]})"});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 2 @v $q]", "RETURN", "2", "content", "__v_score",
                   "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, IsArray(IntArg(2), "d:a", IsMap("content", "a", "__v_score", "0"), "d:b",
                            IsMap("content", "b", "__v_score", "1")));
}

TEST_F(SearchFamilyTest, JsonKnnExplicitAliasDoesNotReturnImplicitVectorScore) {
  Run({"FT.CREATE", "idx",     "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",     "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT32", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"v":[1,0,0]})"});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS myscore]", "RETURN", "2", "myscore",
                   "__v_score", "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "myscore", "0"));
}

TEST_F(SearchFamilyTest, HashKnnReturnsImplicitVectorScore) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  const string va = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  Run({"HSET", "d:a", "v", va});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q]", "RETURN", "1", "__v_score", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "__v_score", "0"));

  resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q]", "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "__v_score", "0", "v", va));
}

TEST_F(SearchFamilyTest, HashKnnInt8) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "INT8", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto Int8Vec = [](std::initializer_list<int> vals) {
    string s;
    for (int v : vals)
      s.push_back(static_cast<char>(static_cast<int8_t>(v)));
    return s;
  };
  Run({"HSET", "d:a", "v", Int8Vec({1, 2, 3})});
  Run({"HSET", "d:b", "v", Int8Vec({40, 50, 60})});

  const string q = Int8Vec({1, 2, 3});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, HashKnnFloat64) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "FLOAT64", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto F64 = [](std::initializer_list<double> vals) {
    string s;
    for (double v : vals)
      s.append(reinterpret_cast<const char*>(&v), sizeof(v));
    return s;
  };
  Run({"HSET", "d:a", "v", F64({1.5, 2.5, 3.5})});
  Run({"HSET", "d:b", "v", F64({-1.0, -2.0, -3.0})});

  const string q = F64({1.5, 2.5, 3.5});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, HashKnnFloat16) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
       "TYPE", "FLOAT16", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto F16 = [](std::initializer_list<uint16_t> vals) {
    string s;
    for (uint16_t v : vals)
      s.append(reinterpret_cast<const char*>(&v), sizeof(v));
    return s;
  };
  Run({"HSET", "d:a", "v", F16({0x3C00, 0x4000, 0x4200})});  // 1, 2, 3
  Run({"HSET", "d:b", "v", F16({0x4400, 0x4500, 0x4600})});  // 4, 5, 6

  const string q = F16({0x3C00, 0x4000, 0x4200});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, HnswKnnInt8) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "HNSW", "6",
       "TYPE", "INT8", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto Int8Vec = [](std::initializer_list<int> vals) {
    string s;
    for (int v : vals)
      s.push_back(static_cast<char>(static_cast<int8_t>(v)));
    return s;
  };
  Run({"HSET", "d:a", "v", Int8Vec({1, 2, 3})});
  Run({"HSET", "d:b", "v", Int8Vec({40, 50, 60})});

  const string q = Int8Vec({1, 2, 3});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, HnswKnnFloat16) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT16", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto F16 = [](std::initializer_list<uint16_t> vals) {
    string s;
    for (uint16_t v : vals)
      s.append(reinterpret_cast<const char*>(&v), sizeof(v));
    return s;
  };
  Run({"HSET", "d:a", "v", F16({0x3C00, 0x4000, 0x4200})});
  Run({"HSET", "d:b", "v", F16({0x4400, 0x4500, 0x4600})});

  const string q = F16({0x3C00, 0x4000, 0x4200});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, JsonKnnInt8) {
  Run({"FT.CREATE", "idx",  "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",  "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "INT8", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"v":[1,2,3]})"});
  Run({"JSON.SET", "d:b", "$", R"({"v":[40,50,60]})"});

  auto Int8Vec = [](std::initializer_list<int> vals) {
    string s;
    for (int v : vals)
      s.push_back(static_cast<char>(static_cast<int8_t>(v)));
    return s;
  };
  const string q = Int8Vec({1, 2, 3});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, JsonKnnFloat16) {
  Run({"FT.CREATE", "idx",     "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",     "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT16", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"v":[1,2,3]})"});
  Run({"JSON.SET", "d:b", "$", R"({"v":[4,5,6]})"});

  auto F16 = [](std::initializer_list<uint16_t> vals) {
    string s;
    for (uint16_t v : vals)
      s.append(reinterpret_cast<const char*>(&v), sizeof(v));
    return s;
  };
  const string q = F16({0x3C00, 0x4000, 0x4200});  // 1, 2, 3
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, HnswKnnWrongDimReturnsError) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto F32 = [](std::initializer_list<float> vals) {
    string s;
    for (float v : vals)
      s.append(reinterpret_cast<const char*>(&v), sizeof(v));
    return s;
  };
  Run({"HSET", "d:a", "v", F32({1, 2, 3})});

  // Query blob carries 2 elements, index expects 3 -> explicit error, not a silent empty result.
  const string q = F32({1, 2});
  auto resp =
      Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, ErrArg("Wrong vector index dimensions"));
}

TEST_F(SearchFamilyTest, HnswKnnNonMultipleBlobReturnsError) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  // Blob size (5 bytes) is not a whole number of float32 elements -> parse error, and the reported
  // dimension must not be a truncated size / width.
  const string q = "abcde";
  auto resp =
      Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "PARAMS", "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, ErrArg("Parse error of vector parameters"));
}

TEST_F(SearchFamilyTest, JsonKnnInt8OutOfRange) {
  Run({"FT.CREATE", "idx",  "ON",  "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",  "AS",  "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "INT8", "DIM", "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:ok", "$", R"({"v":[1,2,3]})"});
  Run({"JSON.SET", "d:round", "$", R"({"v":[1,2,3.4]})"});  // 3.4 rounds to 3
  Run({"JSON.SET", "d:hi", "$", R"({"v":[1,2,999]})"});     // out of int8 range -> doc skipped
  Run({"JSON.SET", "d:lo", "$", R"({"v":[1,2,-200]})"});    // out of int8 range -> doc skipped

  // Only the two in-range docs are indexed; the out-of-range ones are dropped (not wrapped).
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*"}), AreDocIds("d:ok", "d:round"));

  // 3.4 rounded to 3, so d:round matches the [1,2,3] query exactly (distance 0).
  Run({"JSON.DEL", "d:ok"});
  auto Int8Vec = [](std::initializer_list<int> vals) {
    string s;
    for (int v : vals)
      s.push_back(static_cast<char>(static_cast<int8_t>(v)));
    return s;
  };
  const string q = Int8Vec({1, 2, 3});
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:round", "dist", "0"));
}

TEST_F(SearchFamilyTest, HnswKnnFloat64LargeDim) {
  // dim*8 = 2048 bytes exceeds the listpack threshold -> borrowed keyspace storage, here
  // single-field listpacks, whose vector data is unaligned. Exercises the memcpy-based FLOAT64
  // reader (would trip -fsanitize=alignment before the byte-safe-load fix).
  const int kDim = 256;
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "v", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT64", "DIM", absl::StrCat(kDim), "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  auto F64 = [](double fill, int dim) {
    string s;
    for (int i = 0; i < dim; i++)
      s.append(reinterpret_cast<const char*>(&fill), sizeof(fill));
    return s;
  };
  Run({"HSET", "d:a", "v", F64(1.0, kDim)});
  Run({"HSET", "d:b", "v", F64(5.0, kDim)});

  const string q = F64(1.0, kDim);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 1 @v $q AS dist]", "RETURN", "1", "dist", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp, MatchEntry("d:a", "dist", "0"));
}

TEST_F(SearchFamilyTest, VectorUnknownTypeRejected) {
  // A non-standard TYPE is rejected on a normal FT.CREATE (the replay-only coerce does not apply).
  for (string_view bogus : {"BOGUS", "FP32", "FLOAT8", ""}) {
    EXPECT_THAT(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE",
                     bogus, "DIM", "3", "DISTANCE_METRIC", "L2"}),
                ErrArg("Parse error of vector parameters"))
        << "TYPE=" << bogus;
  }
}

TEST_F(SearchFamilyTest, HnswVectorRangeInt8) {
  // VECTOR_RANGE on a non-float dtype: exercises the width-aware range validation/decode seam.
  auto Int8Bytes = [](int v) { return string(1, static_cast<char>(static_cast<int8_t>(v))); };
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "INT8",
       "DIM", "1", "DISTANCE_METRIC", "L2"});
  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrFormat("k%d", i), "pos", Int8Bytes(i)});

  const string q = Int8Bytes(5);
  auto resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
                   "PARAMS", "2", "vec", q, "LIMIT", "0", "10"});
  EXPECT_THAT(resp, AreDocIds("k4", "k5", "k6"));
}

TEST_F(SearchFamilyTest, FtHybridInt8) {
  // FT.HYBRID has its own vector-width validation, separate from the plain KNN path.
  auto Int8Vec = [](std::initializer_list<int> vals) {
    string s;
    for (int v : vals)
      s.push_back(static_cast<char>(static_cast<int8_t>(v)));
    return s;
  };
  EXPECT_EQ(Run({"FT.CREATE", "vidx", "ON", "HASH", "SCHEMA", "t", "TEXT", "v", "VECTOR", "FLAT",
                 "6", "TYPE", "INT8", "DIM", "3", "DISTANCE_METRIC", "L2"}),
            "OK");
  Run({"HSET", "d:a", "t", "hello world", "v", Int8Vec({1, 2, 3})});
  Run({"HSET", "d:b", "t", "hello there", "v", Int8Vec({40, 50, 60})});

  auto resp = Run({"FT.HYBRID", "vidx", "SEARCH", "hello", "VSIM", "@v", "$b", "KNN", "5", "PARAMS",
                   "2", "b", Int8Vec({1, 2, 3})});
  ASSERT_HYBRID_RESP(resp);
  EXPECT_EQ(HybridTotal(resp), 2);
  EXPECT_THAT(HybridKeys(resp), UnorderedElementsAre("d:a", "d:b"));
}

TEST_F(SearchFamilyTest, HashHnswKnnReturnsImplicitVectorScore) {
  Run({"FT.CREATE", "idx",  "ON", "HASH", "PREFIX",  "1",   "d:", "SCHEMA",          "v",
       "VECTOR",    "HNSW", "8",  "TYPE", "FLOAT32", "DIM", "3",  "DISTANCE_METRIC", "L2",
       "M",         "16"});
  WaitForIndexReady("idx");

  Run({"HSET", "d:a", "v", Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:b", "v", Vec3ToBytes(2.0f, 0.0f, 0.0f)});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  auto resp = Run({"FT.SEARCH", "idx", "*=>[KNN 2 @v $q]", "RETURN", "1", "__v_score", "PARAMS",
                   "2", "q", q, "DIALECT", "2"});
  EXPECT_THAT(resp,
              IsArray(IntArg(2), "d:a", IsMap("__v_score", "0"), "d:b", IsMap("__v_score", "1")));
}

TEST_F(SearchFamilyTest, TestStopWords) {
  Run({"ft.create", "i1", "STOPWORDS", "3", "red", "green", "blue", "SCHEMA", "title", "TEXT"});

  Run({"hset", "d:1", "title", "ReD? parrot flies away"});
  Run({"hset", "d:2", "title", "GrEEn crocodile eats you"});
  Run({"hset", "d:3", "title", "BLUe. Whale surfes the sea"});

  EXPECT_THAT(Run({"ft.search", "i1", "red"}), kNoResults);
  EXPECT_THAT(Run({"ft.search", "i1", "green"}), kNoResults);
  EXPECT_THAT(Run({"ft.search", "i1", "blue"}), kNoResults);

  EXPECT_THAT(Run({"ft.search", "i1", "parrot"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"ft.search", "i1", "crocodile"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "whale"}), AreDocIds("d:3"));
}

// A default stopword (the, and, or, ...) appearing in a query must be dropped rather than kept
// as a required term, otherwise the implicit-AND query silently returns no results. This unblocks
// query builders that join clauses with the literal word " AND " (relying on it being a stopword).
TEST_F(SearchFamilyTest, StopWordsInQueryAreDropped) {
  Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT",
       "user_id", "TAG"});

  Run({"hset", "d:1", "content", "python", "user_id", "u1"});
  Run({"hset", "d:2", "content", "rust", "user_id", "u2"});

  // Trailing default stopword must be dropped (issue #7556 reproduction).
  EXPECT_THAT(Run({"ft.search", "idx", "@content:(python) and"}), AreDocIds("d:1"));

  // Case-insensitive: an uppercased stopword is recognized too.
  EXPECT_THAT(Run({"ft.search", "idx", "@content:(python) AND"}), AreDocIds("d:1"));

  // Query-builder style join: text clause AND tag filter glued by the literal " AND ".
  EXPECT_THAT(Run({"ft.search", "idx", "@content:(python) AND @user_id:{u1}"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"ft.search", "idx", "@content:(python) AND @user_id:{u2}"}), kNoResults);

  // A non-stopword tail still constrains and yields no match.
  EXPECT_THAT(Run({"ft.search", "idx", "@content:(python) xyzzy"}), kNoResults);

  // STOPWORDS 0 disables the default list, so the same term is required again and matches nothing.
  Run({"ft.create", "idx0", "ON", "HASH", "PREFIX", "1", "d:", "STOPWORDS", "0", "SCHEMA",
       "content", "TEXT"});
  EXPECT_THAT(Run({"ft.search", "idx0", "@content:(python) and"}), kNoResults);
}

TEST_F(SearchFamilyTest, SimpleUpdates) {
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "title", "text", "visits", "numeric"}), "OK");

  Run({"hset", "d:1", "title", "Dragonfly article", "visits", "100"});
  Run({"hset", "d:2", "title", "Butterfly observations", "visits", "50"});
  Run({"hset", "d:3", "title", "Bumblebee studies", "visits", "30"});

  // Check values above were added to the index
  EXPECT_THAT(Run({"ft.search", "i1", "article | observations | studies"}),
              AreDocIds("d:1", "d:2", "d:3"));

  // Update title - text value
  {
    Run({"hset", "d:2", "title", "Butterfly studies"});
    EXPECT_THAT(Run({"ft.search", "i1", "observations"}), kNoResults);
    EXPECT_THAT(Run({"ft.search", "i1", "studies"}), AreDocIds("d:2", "d:3"));

    Run({"hset", "d:1", "title", "Upcoming Dragonfly presentation"});
    EXPECT_THAT(Run({"ft.search", "i1", "article"}), kNoResults);
    EXPECT_THAT(Run({"ft.search", "i1", "upcoming presentation"}), AreDocIds("d:1"));

    Run({"hset", "d:3", "title", "Secret bumblebee research"});
    EXPECT_THAT(Run({"ft.search", "i1", "studies"}), AreDocIds("d:2"));
    EXPECT_THAT(Run({"ft.search", "i1", "secret research"}), AreDocIds("d:3"));
  }

  // Update visits - numeric value
  {
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[50 1000]"}), AreDocIds("d:1", "d:2"));

    Run({"hset", "d:3", "visits", "75"});
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[0 49]"}), kNoResults);
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[50 1000]"}), AreDocIds("d:1", "d:2", "d:3"));

    Run({"hset", "d:1", "visits", "125"});
    Run({"hset", "d:2", "visits", "150"});
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[100 1000]"}), AreDocIds("d:1", "d:2"));

    Run({"hset", "d:3", "visits", "175"});
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[0 100]"}), kNoResults);
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[150 1000]"}), AreDocIds("d:2", "d:3"));

    // A failed increment must leave the document indexed.
    EXPECT_THAT(Run({"hincrby", "d:3", "title", "1"}), ErrArg("hash value is not an integer"));
    EXPECT_THAT(Run({"ft.search", "i1", "@visits:[150 1000]"}), AreDocIds("d:2", "d:3"));
  }

  // Delete documents
  {
    Run({"del", "d:2", "d:3"});
    EXPECT_THAT(Run({"ft.search", "i1", "dragonfly"}), AreDocIds("d:1"));
    EXPECT_THAT(Run({"ft.search", "i1", "butterfly | bumblebee"}), kNoResults);
  }
}

TEST_F(SearchFamilyTest, Unicode) {
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "title", "text", "visits", "numeric"}), "OK");

  // Explicitly using screaming uppercase to check utf-8 to lowercase functionality
  Run({"hset", "d:1", "title", "Веселая СТРЕКОЗА Иван", "visits", "400"});
  Run({"hset", "d:2", "title", "Die fröhliche Libelle Günther", "visits", "300"});
  Run({"hset", "d:3", "title", "השפירית המהירה יעקב", "visits", "200"});
  Run({"hset", "d:4", "title", "πανίσχυρη ΛΙΒΕΛΛΟΎΛΗ Δίας", "visits", "100"});

  // Check we find our dragonfly in all languages
  EXPECT_THAT(Run({"ft.search", "i1", "стРекоЗа|liBellE|השפירית|λΙβελλοΎλη"}),
              AreDocIds("d:1", "d:2", "d:3", "d:4"));

  // Check the result is valid
  auto resp = Run({"ft.search", "i1", "λιβελλούλη"});
  EXPECT_THAT(resp,
              IsMapWithSize("d:4", IsMap("visits", "100", "title", "πανίσχυρη ΛΙΒΕΛΛΟΎΛΗ Δίας")));

  // Repeat with tags
  Run({"ft.create", "i2", "schema", "color", "tag", "separator", "/"});

  Run({"hset", "d:5", "color", "зеЛеный/żółtY"});
  Run({"hset", "d:6", "color", "κόκκινος/Білий"});

  auto tagvals = Run({"ft.tagvals", "i2", "color"});
  EXPECT_THAT(tagvals.GetVec(), UnorderedElementsAre("зеленый", "żółty", "κόκκινος", "білий"));
  EXPECT_THAT(Run({"ft.search", "i2", "@color:{зеленый|білий}"}), AreDocIds("d:5", "d:6"));
}

TEST_F(SearchFamilyTest, UnicodeWords) {
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "title", "text"}), "OK");

  Run({"hset", "d:1", "title",
       "WORD!!! Одно слово? Zwei Wörter. Comma before ,sentence, "
       "Τρεις λέξεις: χελώνα-σκύλου-γάτας. !זה עובד",
       "visits", "400"});

  // Make sure it includes ALL those words
  EXPECT_THAT(Run({"ft.search", "i1", "word слово wörter sentence λέξεις γάτας עובד"}),
              AreDocIds("d:1"));
}

TEST_F(SearchFamilyTest, PrefixSuffixInfixTrie) {
  Run({"ft.create", "i1", "schema", "title", "text", "withsuffixtrie"});

  Run({"hset", "d:1", "title", "CaspIAn SeA"});
  Run({"hset", "d:2", "title", "GreAt LakEs"});
  Run({"hset", "d:3", "title", "Lake VictorIA"});
  Run({"hset", "d:4", "title", "LaKE Como"});

  EXPECT_THAT(Run({"ft.search", "i1", "*ea*"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"ft.search", "i1", "*ia*"}), AreDocIds("d:1", "d:3"));
  EXPECT_THAT(Run({"ft.search", "i1", "lake*"}), AreDocIds("d:2", "d:3", "d:4"));
  // d:2 ("LakEs") matches via the stem "lake" stored alongside the raw "lakes".
  EXPECT_THAT(Run({"ft.search", "i1", "*lake"}), AreDocIds("d:2", "d:3", "d:4"));
}

struct SortTest : SearchFamilyTest, public testing::WithParamInterface<bool /* sortable */> {};

TEST_P(SortTest, BasicSort) {
  auto AreRange = [](size_t total, size_t l, size_t r, string_view prefix) {
    vector<string> out;
    for (size_t i = min(l, r); i < max(l, r); i++)
      out.push_back(absl::StrCat(prefix, i));
    if (l > r)
      reverse(out.begin(), out.end());
    return DocIds(total, out);
  };

  vector<string_view> params{"ft.create", "i1", "prefix", "1", "d:", "schema", "ord", "numeric"};
  if (GetParam())
    params.emplace_back("sortable");
  Run(params);

  size_t num_docs = 100;
  for (size_t i = 0; i < num_docs; i++)
    Run({"hset", absl::StrCat("d:", i), "ord", absl::StrCat(i)});

  // Check SORTBY in ASC and DESC mode with different LIMIT parameters
  for (int take = 17; take < 35; take += 7) {
    for (size_t i = 0; i < num_docs - take; i++)
      EXPECT_THAT(
          Run({"ft.search", "i1", "*", "SORTBY", "ord", "LIMIT", to_string(i), to_string(take)}),
          AreRange(num_docs, i, i + take, "d:"));

    for (size_t i = 0; i < num_docs - take; i++)
      EXPECT_THAT(Run({"ft.search", "i1", "*", "SORTBY", "ord", "DESC", "LIMIT", to_string(i),
                       to_string(take)}),
                  AreRange(num_docs, num_docs - i, num_docs - i - take, "d:"));
  }

  params = {"ft.create", "i2", "prefix", "1", "d2:", "schema", "name", "text"};
  if (GetParam())
    params.emplace_back("sortable");
  Run(params);

  absl::InsecureBitGen gen;
  vector<string> random_strs;
  for (size_t i = 0; i < 10; i++)
    random_strs.emplace_back(GetRandomHex(gen, 7));
  sort(random_strs.begin(), random_strs.end());

  for (size_t i = 0; i < 10; i++)
    Run({"hset", absl::StrCat("d2:", i), "name", random_strs[i]});

  for (size_t i = 0; i < 7; i++)
    EXPECT_THAT(Run({"ft.search", "i2", "*", "SORTBY", "name", "DESC", "LIMIT", to_string(i), "3"}),
                AreRange(10, 10 - i, 10 - i - 3, "d2:"));
}

INSTANTIATE_TEST_SUITE_P(Sortable, SortTest, testing::Values(true));
INSTANTIATE_TEST_SUITE_P(NotSortable, SortTest, testing::Values(false));

TEST_F(SearchFamilyTest, FuzzySearch) {
  Run("FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA email TEXT NOSTEM rcv NUMERIC rtv NUMERIC "
      "e TEXT INDEXEMPTY vec VECTOR FLAT 6 TYPE FLOAT32 DIM 1 DISTANCE_METRIC L2");
  Run({"HSET", "d:1", "email", "jane@example.com", "rcv", "10", "rtv", "50", "vec", FloatVec(1)});
  Run({"HSET", "d:2", "email", "jayne@example.com", "rcv", "90", "rtv", "50"});
  Run({"HSET", "d:3", "email", "dev@test.dev", "rcv", "10", "rtv", "50"});
  Run({"HSET", "d:4", "e", "", "rcv", "10"});

  // A page of a fuzzy e-mail word within numeric ranges: jayne is out of the range, and every word
  // of d:3 is four edits away.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@email:%%%jane%%% @rcv:[-inf 42] @rtv:[(42 +inf]",
                   "NOCONTENT", "LIMIT", "0", "25"}),
              AreNoContentDocIds("d:1"));

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "%$p%", "NOCONTENT", "PARAMS", "2", "p", "JANE"}),
              AreNoContentDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "%jane%", "LOAD", "1", "@rcv"}),
              IsUnordArrayWithSize(IsMap("rcv", "10"), IsMap("rcv", "90")));
  // Only d:1 has a vector, so d:2 comes from the fuzzy text query.
  auto hybrid = Run({"FT.HYBRID", "idx", "SEARCH", "%jane%", "VSIM", "@vec", "$v", "KNN", "1",
                     "PARAMS", "2", "v", FloatVec(1)});
  ASSERT_HYBRID_RESP(hybrid);
  EXPECT_THAT(HybridKeys(hybrid), UnorderedElementsAre("d:1", "d:2"));

  // An empty value is as many edits away as the lowercase word has letters (İ gives two).
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e:%%ab%%", "NOCONTENT"}), AreNoContentDocIds("d:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e:%ab%", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e:%İ%", "NOCONTENT"}), kNoResults);

  // A fuzzy match scores as the same word found by prefix, also through a synonym group.
  auto d1_score = [this](string_view query) {
    auto resp = Run({"FT.SEARCH", "idx", query, "WITHSCORES", "NOCONTENT"});
    const auto& v = resp.GetVec();
    for (size_t i = 1; i + 1 < v.size(); i += 2) {
      if (v[i].GetString() == "d:1")
        return stod(string{v[i + 1].GetString()});
    }
    return 0.0;
  };
  EXPECT_GT(d1_score("@email:%jane%"), 0);
  EXPECT_EQ(d1_score("@email:%jane%"), d1_score("@email:jane*"));
  Run({"FT.SYNUPDATE", "idx", "g1", "jane", "joanna"});
  EXPECT_GT(d1_score("@email:%jane%"), 0);
  EXPECT_EQ(d1_score("@email:%jane%"), d1_score("@email:jane*"));

  // A typo reaches the synonym group of the word it is an edit away from.
  EXPECT_EQ(d1_score("@email:%jand%"), d1_score("@email:%jane%"));

  // The key of a synonym group is no word to match.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "%g1%", "NOCONTENT"}), kNoResults);

  // A group name that is not text does not hang the search.
  Run({"FT.SYNUPDATE", "idx", "\xff", "jane"});
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "%jane%", "NOCONTENT"}), AreNoContentDocIds("d:1", "d:2"));
}

TEST_F(SearchFamilyTest, FtProfile) {
  Run({"ft.create", "i1", "schema", "name", "text"});

  auto resp = Run({"ft.profile", "i1", "search", "query", "(a | b) c d"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  const auto& top_level = resp.GetVec();
  EXPECT_THAT(top_level[0], IsMapWithSize());

  const auto& profile_result = top_level[1].GetVec();
  EXPECT_EQ(profile_result.size(), shard_set->size() + 1);

  EXPECT_THAT(profile_result[0].GetVec(), ElementsAre("took", _, "hits", _, "serialized", _));

  for (size_t sid = 0; sid < shard_set->size(); sid++) {
    const auto& shard_resp = profile_result[sid + 1].GetVec();
    EXPECT_THAT(shard_resp, ElementsAre("took", _, "tree", _));

    const auto& tree = shard_resp[3].GetVec();
    EXPECT_EQ(tree[3].GetString() /* operation */, "Logical{n=3,o=and}"s);
    EXPECT_GE(tree[1].GetInt() /* total time*/, tree[5].GetInt() /* self time */);
    EXPECT_EQ(tree[7].GetInt() /* processed */, 0);
  }

  // Test LIMITED throws no errors
  resp = Run({"ft.profile", "i1", "search", "limited", "query", "(a | b) c d"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  // RESP3 names both parts, and the results are a search reply map.
  Run({"HELLO", "3"});
  EXPECT_THAT(Run({"ft.profile", "i1", "search", "query", "(a | b) c d"}),
              IsResp3Map("Results", IsResp3Reply(IsResp3Array(), 0), "Profile",
                         AllOf(IsResp3ArrayKind(), ArrLen(shard_set->size() + 1))));
}

TEST_F(SearchFamilyTest, FtProfileInvalidQuery) {
  Run({"json.set", "j1", ".", R"({"id":"1"})"});
  Run({"ft.create", "i1", "on", "json", "schema", "$.id", "as", "id", "tag"});
  WaitForIndexReady("i1");

  // Shard-side errors must surface exactly as FT.SEARCH reports them, not as an empty result.
  auto resp = Run({"ft.profile", "i1", "search", "query", "@id:[1 1]"});
  EXPECT_THAT(resp, ErrArg("Wrong access type for field: id"));
  EXPECT_THAT(Run({"ft.search", "i1", "@id:[1 1]"}), ErrArg("Wrong access type for field: id"));

  resp = Run({"ft.profile", "i1", "search", "limited", "query", "@id:[1 1]"});
  EXPECT_THAT(resp, ErrArg("Wrong access type for field: id"));

  resp = Run({"ft.profile", "i1", "search", "query", "*", "FILTER", "nosuch", "1", "2"});
  EXPECT_THAT(resp, ErrArg("Invalid field: nosuch"));

  resp = Run({"ft.profile", "i1", "search", "query", "@{invalid13289}"});
  EXPECT_THAT(resp, ErrArg("query syntax error"));
}

TEST_F(SearchFamilyTest, FtProfileSearchFilterParam) {
  Run({"ft.create", "i1", "schema", "title", "text", "n", "numeric"});

  Run({"hset", "doc1", "title", "hello", "n", "1"});
  Run({"hset", "doc2", "title", "hello", "n", "2"});
  Run({"hset", "doc3", "title", "hello", "n", "3"});

  auto resp = Run({"ft.profile", "i1", "search", "query", "hello", "FILTER", "n", "2", "3"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  EXPECT_THAT(resp.GetVec()[0], AreDocIds("doc2", "doc3"));
}

TEST_F(SearchFamilyTest, FtProfileErrorReply) {
  Run({"ft.create", "i1", "schema", "name", "text"});

  auto resp = Run({"ft.profile", "i1", "not_search", "query", "(a | b) c d"});
  EXPECT_THAT(resp, ErrArg("no `SEARCH`, `AGGREGATE` or `HYBRID` provided"));

  resp = Run({"ft.profile", "i1", "search", "not_query", "(a | b) c d"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  resp = Run({"ft.profile", "non_existent_key", "search", "query", "(a | b) c d"});
  EXPECT_THAT(resp, ErrArg("non_existent_key: no such index"));
}

TEST_F(SearchFamilyTest, SimpleExpiry) {
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "title", "text", "expires-in", "numeric"}), "OK");

  Run({"hset", "d:1", "title", "never to expire", "expires-in", "100500"});

  Run({"hset", "d:2", "title", "first to expire", "expires-in", "50"});
  Run({"pexpire", "d:2", "50"});

  Run({"hset", "d:3", "title", "second to expire", "expires-in", "100"});
  Run({"pexpire", "d:3", "100"});

  EXPECT_THAT(Run({"ft.search", "i1", "*"}), AreDocIds("d:1", "d:2", "d:3"));

  AdvanceTime(60);
  ThisFiber::SleepFor(5ms);  // Give heartbeat time to delete expired doc
  EXPECT_THAT(Run({"ft.search", "i1", "*"}), AreDocIds("d:1", "d:3"));

  AdvanceTime(60);
  Run({"HGETALL", "d:3"});  // Trigger expiry by access
  EXPECT_THAT(Run({"ft.search", "i1", "*"}), AreDocIds("d:1"));

  Run({"flushall"});
}

TEST_F(SearchFamilyTest, DocsEditing) {
  auto resp = Run({"JSON.SET", "k1", ".", R"({"a":"1"})"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.a", "AS", "a", "TEXT"});
  EXPECT_EQ(resp, "OK");
  WaitForIndexReady("index");

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, IsMapWithSize("k1", IsMap("$", R"({"a":"1"})")));

  // Test dump and restore
  resp = Run({"DUMP", "k1"});
  auto dump = resp.GetBuf();

  resp = Run({"DEL", "k1"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"RESTORE", "k1", "0", ToSV(dump)});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, IsMapWithSize("k1", IsMap("$", R"({"a":"1"})")));

  // Test renaming a key
  EXPECT_EQ(Run({"RENAME", "k1", "new_k1"}), "OK");

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, IsMapWithSize("new_k1", IsMap("$", R"({"a":"1"})")));

  EXPECT_EQ(Run({"RENAME", "new_k1", "k1"}), "OK");

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, IsMapWithSize("k1", IsMap("$", R"({"a":"1"})")));
}

TEST_F(SearchFamilyTest, AggregateGroupBy) {
  auto resp = Run(
      {"ft.create", "i1", "ON", "HASH", "SCHEMA", "word", "TAG", "foo", "NUMERIC", "text", "TEXT"});
  EXPECT_EQ(resp, "OK");

  Run({"hset", "key:1", "word", "item1", "foo", "10", "text", "\"first key\"", "non_indexed_value",
       "1"});
  Run({"hset", "key:2", "word", "item2", "foo", "20", "text", "\"second key\"", "non_indexed_value",
       "2"});
  Run({"hset", "key:3", "word", "item1", "foo", "40", "text", "\"third key\"", "non_indexed_value",
       "3"});

  resp = Run(
      {"ft.aggregate", "i1", "*", "GROUPBY", "1", "@word", "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("count", "2", "word", "item1"),
                                         IsMap("word", "item2", "count", "1")));

  resp = Run({"ft.aggregate", "i1", "*", "GROUPBY", "1", "@word", "REDUCE", "SUM", "1", "@foo",
              "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("foo_total", "50", "word", "item1"),
                                         IsMap("foo_total", "20", "word", "item2")));

  resp = Run({"ft.aggregate", "i1", "*", "GROUPBY", "1", "@word", "REDUCE", "AVG", "1", "@foo",
              "AS", "foo_average"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("foo_average", "20", "word", "item2"),
                                         IsMap("foo_average", "25", "word", "item1")));

  resp = Run({"ft.aggregate", "i1", "*", "GROUPBY", "2", "@word", "@text", "REDUCE", "SUM", "1",
              "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("foo_total", "10", "word", "item1", "text", "\"first key\""),
                        IsMap("foo_total", "40", "word", "item1", "text", "\"third key\""),
                        IsMap("foo_total", "20", "word", "item2", "text", "\"second key\"")));

  resp = Run({"ft.aggregate", "i1", "*", "LOAD", "2", "foo", "word", "GROUPBY", "1", "@word",
              "REDUCE", "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("foo_total", "20", "word", "item2"),
                                         IsMap("foo_total", "50", "word", "item1")));

  resp = Run({"ft.aggregate", "i1", "*", "LOAD", "2", "foo", "text", "GROUPBY", "2", "@word",
              "@text", "REDUCE", "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("foo_total", "40", "word", "item1", "text", "\"third key\""),
                        IsMap("foo_total", "20", "word", "item2", "text", "\"second key\""),
                        IsMap("foo_total", "10", "word", "item1", "text", "\"first key\"")));

  // A group without numbers: SUM and AVG are nan, MIN is inf and MAX is -inf.
  Run({"hset", "key:4", "word", "item3"});
  resp = Run({"ft.aggregate", "i1",  "@word:{item3}",
              "GROUPBY",      "1",   "@word",
              "REDUCE",       "SUM", "1",
              "@foo",         "AS",  "s",
              "REDUCE",       "AVG", "1",
              "@foo",         "AS",  "a",
              "REDUCE",       "MIN", "1",
              "@foo",         "AS",  "mn",
              "REDUCE",       "MAX", "1",
              "@foo",         "AS",  "mx"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("word", "item3", "s", "nan", "a", "nan", "mn", "inf", "mx", "-inf")));
}

TEST_F(SearchFamilyTest, JsonAggregateGroupBy) {
  auto resp =
      Run({"FT.CREATE", "json_index", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT",
           "$.price", "AS", "price", "NUMERIC", "$.quantity", "AS", "quantity", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  Run({"JSON.SET", "product:1", "$", R"({"name": "Product A", "price": 10, "quantity": 2})"});
  Run({"JSON.SET", "product:2", "$", R"({"name": "Product B", "price": 20, "quantity": 3})"});
  Run({"JSON.SET", "product:3", "$", R"({"name": "Product C", "price": 30, "quantity": 5})"});

  resp = Run({"FT.AGGREGATE", "json_index", "*", "GROUPBY", "0", "REDUCE", "SUM", "1", "price",
              "AS", "total_price"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("total_price", "60")));

  resp = Run({"FT.AGGREGATE", "json_index", "*", "GROUPBY", "0", "REDUCE", "AVG", "1", "price",
              "AS", "avg_price"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("avg_price", "20")));
}

TEST_F(SearchFamilyTest, JsonAggregateGroupByWithoutAtSign) {
  auto resp =
      Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "group", "TAG", "value", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  absl::FlagSaver fs;
  Run({"HSET", "h1", "group", "first", "value", "1"});
  Run({"HSET", "h2", "group", "second", "value", "2"});
  Run({"HSET", "h3", "group", "first", "value", "3"});

  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  resp = Run({"FT.AGGREGATE", "index", "*", "GROUPBY", "1", "group", "REDUCE", "COUNT", "0", "AS",
              "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("count", "2", "group", "first"),
                                         IsMap("group", "second", "count", "1")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);
  resp = Run({"FT.AGGREGATE", "index", "*", "GROUPBY", "1", "group", "REDUCE", "COUNT", "0", "AS",
              "count"});
  EXPECT_THAT(resp, ErrArg("bad arguments: Field name should start with '@'"));
}

TEST_F(SearchFamilyTest, AggregateGroupByReduceSort) {
  Run({"ft.create", "i1", "schema", "even", "tag", "sortable", "value", "numeric", "sortable"});
  for (size_t i = 0; i < 101; i++) {  // 51 even, 50 odd
    Run({"hset", absl::StrCat("k", i), "even", (i % 2 == 0) ? "true" : "false", "value",
         absl::StrCat(i)});
  }

  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  // clang-format off
  auto resp = Run({"ft.aggregate", "i1", "*",
                  "GROUPBY", "1", "@even",
                      "REDUCE", "count", "0", "as", "count",
                      "REDUCE", "count_distinct", "1", "even", "as", "distinct_tags",
                      "REDUCE", "count_distinct", "1", "value", "as", "distinct_vals",
                      "REDUCE", "max", "1", "value", "as", "max_val",
                      "REDUCE", "min", "1", "value", "as", "min_val",
                  "SORTBY", "1", "count"});
  // clang-format on

  EXPECT_THAT(resp,
              IsUnordArrayWithSize(IsMap("even", "false", "count", "50", "distinct_tags", "1",
                                         "distinct_vals", "50", "max_val", "99", "min_val", "1"),
                                   IsMap("even", "true", "count", "51", "distinct_tags", "1",
                                         "distinct_vals", "51", "max_val", "100", "min_val", "0")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);
  // clang-format off
  resp = Run({"ft.aggregate", "i1", "*",
                  "GROUPBY", "1", "@even",
                      "REDUCE", "count", "0", "as", "count",
                      "REDUCE", "count_distinct", "1", "even", "as", "distinct_tags",
                      "REDUCE", "count_distinct", "1", "value", "as", "distinct_vals",
                      "REDUCE", "max", "1", "value", "as", "max_val",
                      "REDUCE", "min", "1", "value", "as", "min_val",
                  "SORTBY", "1", "count"});
  // clang-format on

  EXPECT_THAT(resp, ErrArg("SORTBY field name 'count' must start with '@'"));
}

TEST_F(SearchFamilyTest, AggregateLoadGroupBy) {
  for (size_t i = 0; i < 101; i++) {  // 51 even, 50 odd
    Run({"hset", absl::StrCat("k", i), "even", (i % 2 == 0) ? "true" : "false", "value",
         absl::StrCat(i)});
  }
  Run({"ft.create", "i1", "schema", "value", "numeric", "sortable"});
  WaitForIndexReady("i1");

  // clang-format off
  auto resp = Run({"ft.aggregate", "i1", "*",
                  "LOAD", "1", "even",
                  "GROUPBY", "1", "@even"});
  // clang-format on

  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("even", "false"), IsMap("even", "true")));
}

TEST_F(SearchFamilyTest, AggregateLoad) {
  Run({"hset", "key:1", "word", "item1", "foo", "10"});
  Run({"hset", "key:2", "word", "item2", "foo", "20"});
  Run({"hset", "key:3", "word", "item1", "foo", "30"});

  auto resp = Run({"ft.create", "index", "ON", "HASH", "SCHEMA", "word", "TAG", "foo", "NUMERIC"});
  EXPECT_EQ(resp, "OK");
  WaitForIndexReady("index");

  // ft.aggregate index "*" LOAD 1 @word LOAD 1 @foo
  resp = Run({"ft.aggregate", "index", "*", "LOAD", "1", "@word", "LOAD", "1", "@foo"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("word", "item1", "foo", "30"),
                                         IsMap("word", "item2", "foo", "20"),
                                         IsMap("word", "item1", "foo", "10")));

  // ft.aggregate index "*" GROUPBY 1 @word REDUCE SUM 1 @foo AS foo_total LOAD 1 foo_total
  resp = Run({"ft.aggregate", "index", "*", "GROUPBY", "1", "@word", "REDUCE", "SUM", "1", "@foo",
              "AS", "foo_total", "LOAD", "1", "foo_total"});
  EXPECT_THAT(resp, ErrArg("LOAD cannot be applied after projectors or reducers"));
}

TEST_F(SearchFamilyTest, Vector) {
  auto resp = Run({"ft.create", "ann", "ON", "HASH", "SCHEMA", "vector", "VECTOR", "HNSW", "8",
                   "TYPE", "FLOAT32", "DIM", "100", "distance_metric", "cosine", "M", "64"});
  EXPECT_EQ(resp, "OK");
}

TEST_F(SearchFamilyTest, EscapedSymbols) {
  Run({"ft.create", "i1", "ON", "HASH", "SCHEMA", "color", "tag"});

  // TODO ',' is separator, we need to check should next request work or not
  // In redis it works for JSON but not for HASH
  // Run({"hset", "i1", "color", R"(blue,1\$+)"});
  // EXPECT_THAT(Run({"ft.search", "i1", R"(@color:{blue\,1\\\$\+})"}), AreDocIds("i1"));
  // EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue.1\"%="});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\.1\\\"\\%\\=}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue<1'^~"});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\<1\\'\\^\\~}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue>1:&/"});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\>1\\:\\&\\/}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue{1;* "});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\{1\\;\\*\\ }"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue}1!("});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\}1\\!\\(}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue[1@)"});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\[1\\@\\)}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);

  Run({"hset", "i1", "color", "blue]1#-"});
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue\\]1\\#\\-}"}), AreDocIds("i1"));
  EXPECT_THAT(Run({"ft.search", "i1", "@color:{blue}"}), kNoResults);
}

// Issue #7432: TEXT tokenization must honor backslash escapes symmetrically through
// INDEX + QUERY for `\.`, `\-`, `\:` etc.
TEST_F(SearchFamilyTest, TextEscapedPrefixCaseAJson) {
  EXPECT_EQ(Run({"FT.CREATE", "probe", "ON", "JSON", "PREFIX", "1", "probe:", "SCHEMA", "$.prefix",
                 "AS", "prefix", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"JSON.SET", "probe:1", "$", R"({"prefix":"u123\\.documents"})"}), "OK");

  EXPECT_THAT(Run({"FT.SEARCH", "probe", "@prefix:u123\\.documents*", "DIALECT", "2"}),
              AreDocIds("probe:1"));
}

TEST_F(SearchFamilyTest, TextEscapedPrefixCaseAHash) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val", "u123\\.documents"});
  Run({"HSET", "t:2", "val", "u123.documents"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:u123\\.documents*", "DIALECT", "2"}), AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:u123*", "DIALECT", "2"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:documents", "DIALECT", "2"}), AreDocIds("t:2"));
}

TEST_F(SearchFamilyTest, TextEscapedHybridKnn) {
  EXPECT_EQ(
      Run({"FT.CREATE", "probe2",          "ON",    "JSON",   "PREFIX", "1",           "probe2:",
           "SCHEMA",    "$.prefix",        "AS",    "prefix", "TEXT",   "$.embedding", "AS",
           "embedding", "VECTOR",          "FLAT",  "6",      "TYPE",   "FLOAT32",     "DIM",
           "4",         "DISTANCE_METRIC", "COSINE"}),
      "OK");

  EXPECT_EQ(Run({"JSON.SET", "probe2:a", "$", R"({"prefix":"ns\\.x","embedding":[1,0,0,0]})"}),
            "OK");
  EXPECT_EQ(Run({"JSON.SET", "probe2:b", "$", R"({"prefix":"ns\\.x","embedding":[0,1,0,0]})"}),
            "OK");
  EXPECT_EQ(Run({"JSON.SET", "probe2:c", "$", R"({"prefix":"ns\\.y","embedding":[0,0,1,0]})"}),
            "OK");

  const float vec[4] = {1.0f, 0.0f, 0.0f, 0.0f};
  std::string vec_bytes(reinterpret_cast<const char*>(vec), sizeof(vec));
  auto resp = Run({"FT.SEARCH", "probe2", "@prefix:ns\\.x*=>[KNN 2 @embedding $v AS d]", "SORTBY",
                   "d", "ASC", "DIALECT", "2", "PARAMS", "2", "v", vec_bytes});
  EXPECT_THAT(resp, AreDocIds("probe2:a", "probe2:b"));
}

TEST_F(SearchFamilyTest, TextEscapedRoundTripDotDashColon) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val", "foo\\.bar"});
  Run({"HSET", "t:2", "val", "foo\\-bar"});
  Run({"HSET", "t:3", "val", "foo\\:bar"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo\\.bar", "DIALECT", "2"}), AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo\\-bar", "DIALECT", "2"}), AreDocIds("t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo\\:bar", "DIALECT", "2"}), AreDocIds("t:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:bar", "DIALECT", "2"}), kNoResults);
}

TEST_F(SearchFamilyTest, TextEscapedSuffixAndInfix) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT",
                 "WITHSUFFIXTRIE"}),
            "OK");
  Run({"HSET", "t:1", "val", "foo\\.bar"});
  Run({"HSET", "t:2", "val", "xxfoo\\.barxx"});
  Run({"HSET", "t:3", "val", "foo.bar"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:*\\.bar", "DIALECT", "2"}), AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:*\\.b*", "DIALECT", "2"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:*foo*", "DIALECT", "2"}),
              AreDocIds("t:1", "t:2", "t:3"));
}

TEST_F(SearchFamilyTest, TextEscapedPhrase) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "p:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "p:1", "val", "foo\\.bar baz"});
  Run({"HSET", "p:2", "val", "foo.bar baz"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:\"foo\\.bar\"", "DIALECT", "2"}), AreDocIds("p:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:\"foo.bar\"", "DIALECT", "2"}), AreDocIds("p:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:\"foo\\.bar baz\"", "DIALECT", "2"}), AreDocIds("p:1"));
}

TEST_F(SearchFamilyTest, TextPunctuationSeparators) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val", "foo.bar"});
  Run({"HSET", "t:2", "val", "foo:bar"});
  Run({"HSET", "t:3", "val", "don't"});
  Run({"HSET", "t:4", "val", "3.14"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo", "DIALECT", "2"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:bar", "DIALECT", "2"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:don", "DIALECT", "2"}), AreDocIds("t:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:t", "DIALECT", "2"}), AreDocIds("t:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:14", "DIALECT", "2"}), AreDocIds("t:4"));
}

// d:5 and d:6 are the binding decoys.
void SearchFamilyTest::CheckGluedWordCommands() {
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@email:*example.com*"}),
              AreDocIds("d:1", "d:2", "d:3", "d:4"));

  EXPECT_THAT(
      Run({"FT.AGGREGATE", "idx", "@email:*example.com*", "LOAD", "1", "@email"}),
      IsUnordArrayWithSize(IsMap("email", "jane@example.com"), IsMap("email", "example@com.org"),
                           IsMap("email", "com@example.org"), IsMap("email", "example-x@y.com")));

  // SEARCH matches nothing, so the reply is exactly the FILTER set (K 10 covers all docs).
  auto hybrid = [this](string_view filter) {
    return Run({"FT.HYBRID", "idx",   "SEARCH", "@email:zzznomatch",
                "VSIM",      "@vec",  "$v",     "KNN",
                "2",         "K",     "10",     "FILTER",
                filter,      "LIMIT", "0",      "100",
                "PARAMS",    "2",     "v",      FloatVec1(1.0f)});
  };
  auto resp = hybrid("@email:*example.com*");
  EXPECT_EQ(resp.type, RespExpr::ARRAY) << resp;
  EXPECT_THAT(HybridKeys(resp), UnorderedElementsAre("d:1", "d:2", "d:3", "d:4"));

  // A trailing separator in FILTER must not swallow the "=>" that FLAT appends.
  resp = hybrid("@email:*example.com*.");
  EXPECT_EQ(resp.type, RespExpr::ARRAY) << resp;
  EXPECT_THAT(HybridKeys(resp), UnorderedElementsAre("d:1", "d:2", "d:3", "d:4"));
}

// FLAT: FT.HYBRID builds a "<filter>=>[KNN ...]" query.
TEST_F(SearchFamilyTest, GluedWordHash) {
  CreateGluedWordIndex(false);
  CheckGluedWordCommands();
}

// HNSW: FT.HYBRID parses FILTER on its own.
TEST_F(SearchFamilyTest, GluedWordJson) {
  CreateGluedWordIndex(true);
  CheckGluedWordCommands();
}

TEST_F(SearchFamilyTest, TextEscapedSpaceJoinsTokens) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val", "foo\\ bar"});
  Run({"HSET", "t:2", "val", "foo bar"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo\\ bar", "DIALECT", "2"}), AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo", "DIALECT", "2"}), AreDocIds("t:2"));
}

TEST_F(SearchFamilyTest, TextTrailingBackslashDropped) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val", "foo\\"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo", "DIALECT", "2"}), AreDocIds("t:1"));
}

TEST_F(SearchFamilyTest, TextEscapedSpaceDoesNotForgeSynonymSentinel) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "val", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "i", "sg", "word1", "word2"}), "OK");
  Run({"HSET", "d:1", "val", "word1"});
  Run({"HSET", "d:2", "val", "\\ sg"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "word1", "DIALECT", "2"}), AreDocIds("d:1"));
}

TEST_F(SearchFamilyTest, TextMalformedUtf8AfterEscapeIsSingleByte) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "val", "TEXT"}),
            "OK");
  // Backslash followed by an invalid lead byte; the escape consumes exactly one byte
  // (matching the query lexer), so the token is `foo<byte>` not `foo`.
  Run({"HSET", "d:1", "val", "foo\\\xc2"});
  // Backslash + bad lead + ASCII separator: the bad lead is consumed by the escape,
  // then `.` splits, leaving two tokens; `bar` is searchable on its own.
  Run({"HSET", "d:2", "val", "foo\\\xc2.bar"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo\\\xc2", "DIALECT", "2"}), AreDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:bar", "DIALECT", "2"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:foo", "DIALECT", "2"}), kNoResults);
}

TEST_F(SearchFamilyTest, TextNonAsciiBytesArePartOfWord) {
  EXPECT_EQ(Run({"FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "t:", "SCHEMA", "val", "TEXT"}),
            "OK");
  Run({"HSET", "t:1", "val",
       "\xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd1\x96\xd1\x82.\xd1\x81\xd0\xb2\xd1\x96\xd1\x82"});
  Run({"HSET", "t:2", "val",
       "\xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd1\x96\xd1\x82_\xd1\x81\xd0\xb2\xd1\x96\xd1\x82"});
  Run({"HSET", "t:3", "val",
       "foo\xe2\x82\xac"
       "bar"});

  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:\xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd1\x96\xd1\x82",
                   "DIALECT", "2"}),
              AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@val:\xd1\x81\xd0\xb2\xd1\x96\xd1\x82", "DIALECT", "2"}),
              AreDocIds("t:1"));
  EXPECT_THAT(
      Run({"FT.SEARCH", "i",
           "@val:\xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd1\x96\xd1\x82_\xd1\x81\xd0\xb2\xd1\x96\xd1\x82",
           "DIALECT", "2"}),
      AreDocIds("t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "i",
                   "@val:foo\xe2\x82\xac"
                   "bar",
                   "DIALECT", "2"}),
              AreDocIds("t:3"));
}

TEST_F(SearchFamilyTest, FlushSearchIndices) {
  auto resp =
      Run({"FT.CREATE", "json", "ON", "JSON", "SCHEMA", "$.nested.value", "AS", "value", "TEXT"});
  EXPECT_EQ(resp, "OK");

  EXPECT_EQ(Run({"FLUSHALL"}), "OK");

  // Test that the index was removed
  resp = Run({"FT.CREATE", "json", "ON", "JSON", "SCHEMA", "$.another.nested.value", "AS", "value",
              "TEXT"});
  EXPECT_EQ(resp, "OK");

  EXPECT_EQ(Run({"FLUSHDB"}), "OK");

  // Test that the index was removed
  resp = Run({"FT.CREATE", "json", "ON", "JSON", "SCHEMA", "$.another.nested.value", "AS", "value",
              "TEXT"});
  EXPECT_EQ(resp, "OK");

  EXPECT_EQ(Run({"select", "1"}), "OK");
  EXPECT_EQ(Run({"FLUSHDB"}), "OK");
  EXPECT_EQ(Run({"select", "0"}), "OK");

  // Test that index was not removed
  resp = Run({"FT.CREATE", "json", "ON", "JSON", "SCHEMA", "$.another.nested.value", "AS", "value",
              "TEXT"});
  EXPECT_THAT(resp, ErrArg("ERR Index already exists"));
}

TEST_F(SearchFamilyTest, AggregateWithLoadOptionHard) {
  // Test HASH
  Run({"HSET", "h1", "word", "item1", "foo", "10", "text", "first key"});
  Run({"HSET", "h2", "word", "item2", "foo", "20", "text", "second key"});

  auto resp = Run(
      {"FT.CREATE", "i1", "ON", "HASH", "SCHEMA", "word", "TAG", "foo", "NUMERIC", "text", "TEXT"});
  EXPECT_EQ(resp, "OK");
  WaitForIndexReady("i1");

  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "2", "foo", "text", "GROUPBY", "2", "@word",
              "@text", "REDUCE", "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp,
              IsUnordArrayWithSize(IsMap("foo_total", "20", "word", "item2", "text", "second key"),
                                   IsMap("foo_total", "10", "word", "item1", "text", "first key")));

  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "@word", "GROUPBY", "1", "@word", "REDUCE",
              "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("foo_total", "20", "word", "item2"),
                                         IsMap("foo_total", "10", "word", "item1")));

  resp = Run({"FT.CREATE", "i2", "ON", "JSON", "SCHEMA", "$.word", "AS", "word", "TAG", "$.foo",
              "AS", "foo", "NUMERIC", "$.text", "AS", "text", "TEXT"});
  EXPECT_EQ(resp, "OK");

  // Test JSON
  Run({"JSON.SET", "j1", ".", R"({"word":"item1","foo":10,"text":"first key"})"});
  Run({"JSON.SET", "j2", ".", R"({"word":"item2","foo":20,"text":"second key"})"});

  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "2", "foo", "text", "GROUPBY", "2", "@word",
              "@text", "REDUCE", "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp,
              IsUnordArrayWithSize(IsMap("foo_total", "20", "word", "item2", "text", "second key"),
                                   IsMap("foo_total", "10", "word", "item1", "text", "first key")));

  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "1", "@word", "GROUPBY", "1", "@word", "REDUCE",
              "SUM", "1", "@foo", "AS", "foo_total"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("foo_total", "20", "word", "item2"),
                                         IsMap("foo_total", "10", "word", "item1")));
}

TEST_F(SearchFamilyTest, WrongFieldTypeJson) {
  EXPECT_EQ(Run({"FT.CREATE", "i1", "ON", "JSON", "SCHEMA", "$.value", "AS", "value", "NUMERIC",
                 "SORTABLE"}),
            "OK");

  EXPECT_EQ(Run({"FT.CREATE", "i2", "ON", "JSON", "SCHEMA", "$.value", "AS", "value", "NUMERIC"}),
            "OK");

  auto resp =
      Run({"FT.CREATE", "i3", "ON", "JSON", "SCHEMA", "$.arr[*].id", "AS", "id", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i4", "ON", "JSON", "SCHEMA", "$.arr[*].id", "AS", "id", "NUMERIC",
              "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  // Test simple
  Run({"JSON.SET", "j1", ".", R"({"value":"one"})"});
  Run({"JSON.SET", "j2", ".", R"({"value":1})"});

  resp = Run({"FT.SEARCH", "i1", "*"});
  EXPECT_THAT(resp, AreDocIds("j2"));

  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "$.value"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("$.value", "1")));

  // Test with two fields. One is loading
  Run({"JSON.SET", "j3", ".", R"({"value":"two","another_value":1})"});
  Run({"JSON.SET", "j4", ".", R"({"value":2,"another_value":2})"});

  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "2", "$.value", "$.another_value", "GROUPBY", "2",
              "$.value", "$.another_value", "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp,
              IsUnordArrayWithSize(
                  IsMap("$.value", "1", "$.another_value", ArgType(RespExpr::NIL), "count", "1"),
                  IsMap("$.value", "2", "$.another_value", "2", "count", "1")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);

  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "2", "$.value", "$.another_value", "GROUPBY", "2",
              "$.value", "$.another_value", "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, ErrArg("bad arguments: Field name should start with '@'"));

  // Test multiple field values
  Run({"JSON.SET", "j5", ".", R"({"arr":[{"id":1},{"id":"two"}]})"});
  Run({"JSON.SET", "j6", ".", R"({"arr":[{"id":1},{"id":2}]})"});
  Run({"JSON.SET", "j7", ".", R"({"arr":[]})"});

  resp = Run({"FT.SEARCH", "i3", "*"});
  EXPECT_THAT(resp, AreDocIds("j1", "j2", "j3", "j4", "j6", "j7"));  // Only j5 fails

  resp = Run({"FT.SEARCH", "i4", "*"});
  EXPECT_THAT(resp, AreDocIds("j1", "j2", "j3", "j4", "j6", "j7"));  // Only j5 fails
}

TEST_F(SearchFamilyTest, WrongFieldTypeHash) {
  EXPECT_EQ(Run({"FT.CREATE", "i1", "ON", "HASH", "SCHEMA", "value", "NUMERIC", "SORTABLE"}), "OK");
  EXPECT_EQ(Run({"FT.CREATE", "i2", "ON", "HASH", "SCHEMA", "value", "NUMERIC"}), "OK");

  // Test simple
  Run({"HSET", "h1", "value", "one"});
  Run({"HSET", "h2", "value", "1"});

  auto resp = Run({"FT.SEARCH", "i1", "*"});
  EXPECT_THAT(resp, IsMapWithSize("h2", IsMap("value", "1")));

  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "@value"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("value", "1")));

  // Test with two fields. One is loading
  Run({"HSET", "h3", "value", "two", "another_value", "1"});
  Run({"HSET", "h4", "value", "2", "another_value", "2"});

  resp = Run({"FT.SEARCH", "i2", "*", "LOAD", "1", "@another_value"});
  EXPECT_THAT(resp, IsMapWithSize("h2", IsMap("value", "1"), "h4",
                                  IsMap("value", "2", "another_value", "2")));

  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "2", "@value", "@another_value", "GROUPBY", "2",
              "@value", "@another_value", "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("value", "1", "another_value", ArgType(RespExpr::NIL), "count", "1"),
                        IsMap("value", "2", "another_value", "2", "count", "1")));
}

TEST_F(SearchFamilyTest, WrongFieldTypeHardJson) {
  auto resp = Run({"FT.CREATE", "i1", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  resp = Run(
      {"FT.CREATE", "i2", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "NUMERIC", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i3", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "TAG"});
  EXPECT_EQ(resp, "OK");

  resp =
      Run({"FT.CREATE", "i4", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "TAG", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i5", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "TEXT"});
  EXPECT_EQ(resp, "OK");

  resp =
      Run({"FT.CREATE", "i6", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "TEXT", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i7", "ON", "JSON", "SCHEMA", "$.data", "AS", "data", "VECTOR", "FLAT",
              "6", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  Run({"JSON.SET", "j1", ".", R"({"data":1,"name":"doc_with_int"})"});
  Run({"JSON.SET", "j2", ".", R"({"data":"1","name":"doc_with_int_as_string"})"});
  Run({"JSON.SET", "j3", ".", R"({"data":"string","name":"doc_with_string"})"});
  Run({"JSON.SET", "j4", ".",
       R"({"data":["first", "second", "third"],"name":"doc_with_strings"})"});
  Run({"JSON.SET", "j5", ".", R"({"name":"no_data"})"});
  Run({"JSON.SET", "j6", ".", R"({"data":[5,4,3],"name":"doc_with_vector"})"});
  Run({"JSON.SET", "j7", ".", R"({"data":"[5,4,3]","name":"doc_with_vector_as_string"})"});
  Run({"JSON.SET", "j8", ".", R"({"data":null,"name":"doc_with_null"})"});
  Run({"JSON.SET", "j9", ".", R"({"data":[null, null, null],"name":"doc_with_nulls"})"});
  Run({"JSON.SET", "j10", ".", R"({"data":true,"name":"doc_with_boolean"})"});
  Run({"JSON.SET", "j11", ".", R"({"data":[true, false, true],"name":"doc_with_booleans"})"});

  resp = Run({"FT.SEARCH", "i1", "*"});
  EXPECT_THAT(resp, AreDocIds("j1", "j5", "j6", "j8", "j9"));

  resp = Run({"FT.SEARCH", "i2", "*"});
  EXPECT_THAT(resp, AreDocIds("j1", "j5", "j6", "j8", "j9"));

  resp = Run({"FT.SEARCH", "i3", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j3", "j4", "j5", "j7", "j8", "j9", "j10", "j11"));

  resp = Run({"FT.SEARCH", "i4", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j3", "j4", "j5", "j7", "j8", "j9", "j10", "j11"));

  resp = Run({"FT.SEARCH", "i5", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j3", "j4", "j5", "j7", "j8", "j9"));

  resp = Run({"FT.SEARCH", "i6", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j3", "j4", "j5", "j7", "j8", "j9"));

  resp = Run({"FT.SEARCH", "i7", "*"});
  EXPECT_THAT(resp, AreDocIds("j5", "j6", "j8"));
}

TEST_F(SearchFamilyTest, WrongFieldTypeHardHash) {
  auto resp = Run({"FT.CREATE", "i1", "ON", "HASH", "SCHEMA", "data", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i2", "ON", "HASH", "SCHEMA", "data", "NUMERIC", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i3", "ON", "HASH", "SCHEMA", "data", "TAG"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i4", "ON", "HASH", "SCHEMA", "data", "TAG", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i5", "ON", "HASH", "SCHEMA", "data", "TEXT"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i6", "ON", "HASH", "SCHEMA", "data", "TEXT", "SORTABLE"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i7", "ON", "HASH", "SCHEMA", "data", "VECTOR", "FLAT", "6", "TYPE",
              "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  Run({"HSET", "j1", "data", "1", "name", "doc_with_int"});
  Run({"HSET", "j2", "data", "1", "name", "doc_with_int_as_string"});
  Run({"HSET", "j3", "data", "string", "name", "doc_with_string"});
  Run({"HSET", "j4", "name", "no_data"});
  Run({"HSET", "j5", "data", "5,4,3", "name", "doc_with_fake_vector"});
  Run({"HSET", "j6", "data", "[5,4,3]", "name", "doc_with_fake_vector_as_string"});

  // Vector [1, 2, 3]
  std::string vector = std::string("\x3f\x80\x00\x00\x40\x00\x00\x00\x40\x40\x00\x00", 12);
  Run({"HSET", "j7", "data", vector, "name", "doc_with_vector [1, 2, 3]"});

  resp = Run({"FT.SEARCH", "i1", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j1", "j4"));

  resp = Run({"FT.SEARCH", "i2", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j1", "j4"));

  resp = Run({"FT.SEARCH", "i3", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j7", "j3", "j6", "j1", "j4", "j5"));

  resp = Run({"FT.SEARCH", "i4", "*"});
  EXPECT_THAT(resp, AreDocIds("j2", "j7", "j3", "j6", "j1", "j4", "j5"));

  resp = Run({"FT.SEARCH", "i5", "*"});
  EXPECT_THAT(resp, AreDocIds("j4", "j2", "j7", "j3", "j6", "j1", "j5"));

  resp = Run({"FT.SEARCH", "i6", "*"});
  EXPECT_THAT(resp, AreDocIds("j4", "j2", "j7", "j3", "j6", "j1", "j5"));

  resp = Run({"FT.SEARCH", "i7", "*"});
  EXPECT_THAT(resp, AreDocIds("j4", "j7"));
}

TEST_F(SearchFamilyTest, WrongVectorFieldType) {
  auto resp =
      Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.vector_field", "AS", "vector_field",
           "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  Run({"JSON.SET", "j1", ".",
       R"({"vector_field": [0.1, 0.2, 0.3], "name": "doc_with_correct_dim"})"});
  Run({"JSON.SET", "j2", ".", R"({"vector_field": [0.1, 0.2], "name": "doc_with_small_dim"})"});
  Run({"JSON.SET", "j3", ".",
       R"({"vector_field": [0.1, 0.2, 0.3, 0.4], "name": "doc_with_large_dim"})"});
  Run({"JSON.SET", "j4", ".", R"({"vector_field": [1, 2, 3], "name": "doc_with_int_values"})"});
  Run({"JSON.SET", "j5", ".",
       R"({"vector_field":"not_vector", "name":"doc_with_incorrect_field_type"})"});
  Run({"JSON.SET", "j6", ".", R"({"name":"doc_with_no_field"})"});
  Run({"JSON.SET", "j7", ".",
       R"({"vector_field": [999999999999999999999999999999999999999, -999999999999999999999999999999999999999, 500000000000000000000000000000000000000], "name": "doc_with_out_of_range_values"})"});
  Run({"JSON.SET", "j8", ".", R"({"vector_field":null, "name": "doc_with_null"})"});
  Run({"JSON.SET", "j9", ".", R"({"vector_field":[null, null, null], "name": "doc_with_nulls"})"});
  Run({"JSON.SET", "j10", ".", R"({"vector_field":true, "name": "doc_with_boolean"})"});
  Run({"JSON.SET", "j11", ".",
       R"({"vector_field":[true, false, true], "name": "doc_with_booleans"})"});
  Run({"JSON.SET", "j12", ".", R"({"vector_field":1, "name": "doc_with_int"})"});

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, AreDocIds("j6", "j7", "j1", "j4", "j8"));
}

// Test that FT.AGGREGATE prints only needed fields
TEST_F(SearchFamilyTest, AggregateResultFields) {
  auto resp = Run({"FT.CREATE", "i1", "ON", "JSON", "SCHEMA", "$.a", "AS", "a", "TEXT", "SORTABLE",
                   "$.b", "AS", "b", "TEXT", "$.c", "AS", "c", "TEXT"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.CREATE", "i2", "ON", "JSON", "SCHEMA", "$.id", "AS", "id", "NUMERIC", "$.number",
              "AS", "number", "NUMERIC"});
  EXPECT_EQ(resp, "OK");

  Run({"JSON.SET", "j1", ".", R"({"a":"1","b":"2","c":"3"})"});
  Run({"JSON.SET", "j2", ".", R"({"a":"4","b":"5","c":"6"})"});
  Run({"JSON.SET", "j3", ".", R"({"a":"7","b":"8","c":"9"})"});

  resp = Run({"FT.AGGREGATE", "i1", "*"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap(), IsMap(), IsMap()));

  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  resp = Run({"FT.AGGREGATE", "i1", "*", "SORTBY", "1", "a"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("a", "1"), IsMap("a", "4"), IsMap("a", "7")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);
  resp = Run({"FT.AGGREGATE", "i1", "*", "SORTBY", "1", "a"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'a' must start with '@'"));

  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "@b", "SORTBY", "1", "a"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("b", "2", "a", "1"), IsMap("b", "5", "a", "4"),
                                         IsMap("b", "8", "a", "7")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);
  resp = Run({"FT.AGGREGATE", "i1", "*", "LOAD", "1", "@b", "SORTBY", "1", "a"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'a' must start with '@'"));

  absl::SetFlag(&FLAGS_search_reject_legacy_field, false);
  resp = Run({"FT.AGGREGATE", "i1", "*", "SORTBY", "1", "a", "GROUPBY", "2", "@b", "@a", "REDUCE",
              "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("b", "8", "a", "7", "count", "1"),
                                         IsMap("b", "2", "a", "1", "count", "1"),
                                         IsMap("b", "5", "a", "4", "count", "1")));
  absl::SetFlag(&FLAGS_search_reject_legacy_field, true);
  resp = Run({"FT.AGGREGATE", "i1", "*", "SORTBY", "1", "a", "GROUPBY", "2", "@b", "@a", "REDUCE",
              "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'a' must start with '@'"));

  Run({"JSON.SET", "j4", ".", R"({"id":1, "number":4})"});
  Run({"JSON.SET", "j5", ".", R"({"id":2})"});

  resp = Run({"FT.AGGREGATE", "i2", "*", "LOAD", "2", "@id", "@number"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("id", "1", "number", "4"), IsMap("id", "2"), IsMap(),
                                         IsMap(), IsMap()));
}

TEST_F(SearchFamilyTest, AggregateSortByJson) {
  Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT", "$.number",
       "AS", "number", "NUMERIC", "$.group", "AS", "group", "TAG"});
  Run({"JSON.SET", "j1", "$", R"({"name": "first", "number": 1200, "group": "first"})"});
  Run({"JSON.SET", "j2", "$", R"({"name": "second", "number": 800, "group": "first"})"});
  Run({"JSON.SET", "j3", "$", R"({"name": "third", "number": 300, "group": "first"})"});
  Run({"JSON.SET", "j4", "$", R"({"name": "fourth", "number": 400, "group": "second"})"});
  Run({"JSON.SET", "j5", "$", R"({"name": "fifth", "number": 900, "group": "second"})"});
  Run({"JSON.SET", "j6", "$", R"({"name": "sixth", "number": 300, "group": "first"})"});
  Run({"JSON.SET", "j7", "$", R"({"name": "seventh", "number": 400, "group": "second"})"});
  Run({"JSON.SET", "j8", "$", R"({"name": "eighth", "group": "first"})"});
  Run({"JSON.SET", "j9", "$", R"({"name": "ninth", "group": "second"})"});

  // Test sorting by name (DESC) and number (ASC)
  auto resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "4", "@name", "DESC", "@number", "ASC"});
  EXPECT_THAT(
      resp, IsUnordArrayWithSize(
                IsMap("name", "third", "number", "300"), IsMap("name", "sixth", "number", "300"),
                IsMap("name", "seventh", "number", "400"), IsMap("name", "second", "number", "800"),
                IsMap("name", "ninth"), IsMap("name", "fourth", "number", "400"),
                IsMap("name", "first", "number", "1200"), IsMap("name", "fifth", "number", "900"),
                IsMap("name", "eighth")));

  // Test sorting by name (ASC) and number (DESC)
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "4", "@name", "ASC", "@number", "DESC"});
  EXPECT_THAT(
      resp, IsUnordArrayWithSize(
                IsMap("name", "eighth"), IsMap("name", "fifth", "number", "900"),
                IsMap("name", "first", "number", "1200"), IsMap("name", "fourth", "number", "400"),
                IsMap("name", "ninth"), IsMap("name", "second", "number", "800"),
                IsMap("name", "seventh", "number", "400"), IsMap("name", "sixth", "number", "300"),
                IsMap("name", "third", "number", "300")));

  // Test sorting by group (ASC), number (DESC), and name
  resp = Run(
      {"FT.AGGREGATE", "index", "*", "SORTBY", "5", "@group", "ASC", "@number", "DESC", "@name"});
  EXPECT_THAT(resp,
              IsUnordArrayWithSize(IsMap("group", "first", "number", "1200", "name", "first"),
                                   IsMap("group", "first", "number", "800", "name", "second"),
                                   IsMap("group", "first", "number", "300", "name", "sixth"),
                                   IsMap("group", "first", "number", "300", "name", "third"),
                                   IsMap("group", "first", "name", "eighth"),
                                   IsMap("group", "second", "number", "900", "name", "fifth"),
                                   IsMap("group", "second", "number", "400", "name", "fourth"),
                                   IsMap("group", "second", "number", "400", "name", "seventh"),
                                   IsMap("group", "second", "name", "ninth")));

  // Test sorting by number (ASC), group (DESC), and name
  resp = Run(
      {"FT.AGGREGATE", "index", "*", "SORTBY", "5", "@number", "ASC", "@group", "DESC", "@name"});
  EXPECT_THAT(resp,
              IsUnordArrayWithSize(IsMap("number", "300", "group", "first", "name", "sixth"),
                                   IsMap("number", "300", "group", "first", "name", "third"),
                                   IsMap("number", "400", "group", "second", "name", "fourth"),
                                   IsMap("number", "400", "group", "second", "name", "seventh"),
                                   IsMap("number", "800", "group", "first", "name", "second"),
                                   IsMap("number", "900", "group", "second", "name", "fifth"),
                                   IsMap("number", "1200", "group", "first", "name", "first"),
                                   IsMap("group", "second", "name", "ninth"),
                                   IsMap("group", "first", "name", "eighth")));

  // Test sorting with MAX 3
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@number", "MAX", "3"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("number", "300"), IsMap("number", "300"),
                                         IsMap("number", "400")));

  // Test sorting with MAX 3
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "2", "@number", "DESC", "MAX", "3"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("number", "1200"), IsMap("number", "900"),
                                         IsMap("number", "800")));

  // Test sorting by number (ASC) with MAX 999
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@number", "MAX", "999"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("number", "300"), IsMap("number", "300"),
                                         IsMap("number", "400"), IsMap("number", "400"),
                                         IsMap("number", "800"), IsMap("number", "900"),
                                         IsMap("number", "1200"), IsMap(), IsMap()));

  // Test sorting by name and number (DESC)
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "3", "@name", "@number", "DESC"});
  EXPECT_THAT(
      resp, IsUnordArrayWithSize(
                IsMap("name", "eighth"), IsMap("name", "fifth", "number", "900"),
                IsMap("name", "first", "number", "1200"), IsMap("name", "fourth", "number", "400"),
                IsMap("name", "ninth"), IsMap("name", "second", "number", "800"),
                IsMap("name", "seventh", "number", "400"), IsMap("name", "sixth", "number", "300"),
                IsMap("name", "third", "number", "300")));

  // Test SORTBY with MAX, GROUPBY, and REDUCE COUNT
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@name", "MAX", "3", "GROUPBY", "1",
              "@number", "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("number", "900", "count", "1"),
                                         IsMap("number", ArgType(RespExpr::NIL), "count", "1"),
                                         IsMap("number", "1200", "count", "1")));

  // Test SORTBY with MAX, GROUPBY (0 fields), and REDUCE COUNT
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@name", "MAX", "3", "GROUPBY", "0",
              "REDUCE", "COUNT", "0", "AS", "count"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("count", "3")));
}

TEST_F(SearchFamilyTest, AggregateSortByParsingErrors) {
  Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT", "$.number",
       "AS", "number", "NUMERIC", "$.group", "AS", "group", "TAG"});
  Run({"JSON.SET", "j1", "$", R"({"name": "first", "number": 1200, "group": "first"})"});
  Run({"JSON.SET", "j2", "$", R"({"name": "second", "number": 800, "group": "first"})"});
  Run({"JSON.SET", "j3", "$", R"({"name": "third", "number": 300, "group": "first"})"});
  Run({"JSON.SET", "j4", "$", R"({"name": "fourth", "number": 400, "group": "second"})"});
  Run({"JSON.SET", "j5", "$", R"({"name": "fifth", "number": 900, "group": "second"})"});
  Run({"JSON.SET", "j6", "$", R"({"name": "sixth", "number": 300, "group": "first"})"});
  Run({"JSON.SET", "j7", "$", R"({"name": "seventh", "number": 400, "group": "second"})"});
  Run({"JSON.SET", "j8", "$", R"({"name": "eighth", "group": "first"})"});
  Run({"JSON.SET", "j9", "$", R"({"name": "ninth", "group": "second"})"});

  // Test SORTBY with invalid argument count
  auto resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "999", "@name", "@number", "DESC"});
  EXPECT_THAT(resp, ErrArg("bad arguments for SORTBY: specified invalid number of strings"));

  // Test SORTBY with negative argument count
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "-3", "@name", "@number", "DESC"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test MAX with invalid value
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@name", "MAX", "-10"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test MAX without a value
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@name", "MAX"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  // Test SORTBY with a non-existing field
  /* Temporary unsupported
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "@nonexistingfield"});
  EXPECT_THAT(resp, ErrArg("Property `nonexistingfield` not loaded nor in schema")); */

  // Test SORTBY with an invalid value
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "notvalue", "@name"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test SORTBY with a huge nargs value that exceeds available arguments
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "19999999999600", "@name"});
  EXPECT_THAT(resp, ErrArg("bad arguments for SORTBY: specified invalid number of strings"));
}

TEST_F(SearchFamilyTest, AggregateSortByParsingErrorsWithoutAt) {
  Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT", "$.number",
       "AS", "number", "NUMERIC", "$.group", "AS", "group", "TAG"});

  Run({"JSON.SET", "j1", "$", R"({"name": "first", "number": 1200, "group": "first"})"});

  // Test SORTBY with field name without '@'
  auto resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "name"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'name' must start with '@'"));

  // Test SORTBY with field name without '@' and multiple sort fields
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "3", "name", "@number", "DESC"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'name' must start with '@'"));

  // Test SORTBY with field name without '@' and MAX option
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "1", "name", "MAX", "1"});
  EXPECT_THAT(resp, ErrArg("SORTBY field name 'name' must start with '@'"));

  // Check that the old error still works for wrong number of args
  resp = Run({"FT.AGGREGATE", "index", "*", "SORTBY", "2", "@name"});
  EXPECT_THAT(resp, ErrArg("bad arguments for SORTBY: specified invalid number of strings"));
}

TEST_F(SearchFamilyTest, InvalidSearchOptions) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "SCHEMA", "$.field1", "AS", "field1", "TEXT", "$.field2",
       "AS", "field2", "TEXT"});

  Run({"JSON.SET", "j1", ".", R"({"field1":"first","field2":"second"})"});

  /* Test with an empty query and LOAD. TODO: Add separate test for query syntax
  auto resp = Run({"FT.SEARCH", "idx", "", "LOAD", "1", "@field1"});
  EXPECT_THAT(resp, IsMapWithSize()); */

  // Test with LIMIT missing arguments
  auto resp = Run({"FT.SEARCH", "idx", "*", "LIMIT", "0"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  // Test with LIMIT exceeding the maximum allowed value
  resp = Run({"FT.SEARCH", "idx", "*", "LIMIT", "0", "100000000000000000000"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test with LIMIT and negative arguments
  resp = Run({"FT.SEARCH", "idx", "*", "LIMIT", "-1", "10"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test with LIMIT and invalid argument types
  resp = Run({"FT.SEARCH", "idx", "*", "LIMIT", "start", "count"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test with invalid RETURN syntax (missing count)
  resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "@field1", "@field2"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test with RETURN having duplicate fields
  resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "4", "field1", "field1", "field2", "field2"});
  EXPECT_THAT(resp, IsMapWithSize("j1", IsMap("field1", "first", "field2", "second")));

  // Test with RETURN exceeding maximum allowed count
  resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "100000000000000000000", "@field1", "@field2"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test with NOCONTENT and RETURN
  resp = Run({"FT.SEARCH", "idx", "*", "NOCONTENT", "RETURN", "2", "@field1", "@field2"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "j1"));
}

TEST_F(SearchFamilyTest, ReturnWithAliasAndKnn) {
  Run({"FT.CREATE",       "kx",     "ON",     "JSON",    "PREFIX", "1",  "kx:", "SCHEMA",
       "$.vector",        "AS",     "vector", "VECTOR",  "HNSW",   "6",  "DIM", "8",
       "DISTANCE_METRIC", "COSINE", "TYPE",   "FLOAT32", "$.cat",  "AS", "cat", "TAG"});

  Run({"JSON.SET", "kx:1", "$", R"({"vector":[0.1,0.1,0.1,0.1,0.1,0.1,0.1,0.1],"cat":"tech"})"});

  std::string qv(32, '\0');
  for (int i = 0; i < 8; ++i) {
    float v = 0.1f;
    memcpy(qv.data() + i * 4, &v, 4);
  }

  auto resp = Run({"FT.SEARCH", "kx", "*=>[KNN 3 @vector $qv]", "RETURN", "3", "$.cat", "AS",
                   "catalias", "PARAMS", "2", "qv", qv, "DIALECT", "2"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "kx:1", IsArray("catalias", "tech")));

  resp = Run({"FT.SEARCH", "kx", "@cat:{tech}=>[KNN 3 @vector $qv]", "RETURN", "3", "$.cat", "AS",
              "catalias", "PARAMS", "2", "qv", qv, "DIALECT", "2"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "kx:1", IsArray("catalias", "tech")));

  resp = Run({"FT.SEARCH", "kx", "@cat:{tech}", "RETURN", "3", "$.cat", "AS", "catalias"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "kx:1", IsArray("catalias", "tech")));
}

TEST_F(SearchFamilyTest, ReturnMixedAliasedAndBare) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "SCHEMA", "$.a", "AS", "a", "TEXT", "$.b", "AS", "b",
       "TEXT"});
  Run({"JSON.SET", "j1", ".", R"({"a":"alpha","b":"beta"})"});

  auto resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "4", "$.a", "AS", "aliased_a", "$.b"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "j1", IsUnordArray("aliased_a", "alpha", "$.b", "beta")));
}

TEST_F(SearchFamilyTest, BareIdentifierOnJsonExpandsToJsonPath) {
  EXPECT_EQ(Run({"FT.CREATE",       "bx",     "ON",     "JSON",    "PREFIX", "1",   "bx:",
                 "SCHEMA",          "vector", "VECTOR", "HNSW",    "6",      "DIM", "8",
                 "DISTANCE_METRIC", "COSINE", "TYPE",   "FLOAT32", "cat",    "TAG"}),
            "OK");
  Run({"JSON.SET", "bx:1", "$", R"({"vector":[0.1,0.1,0.1,0.1,0.1,0.1,0.1,0.1],"cat":"tech"})"});

  std::string qv(32, '\0');
  for (int i = 0; i < 8; ++i) {
    float v = 0.1f;
    memcpy(qv.data() + i * 4, &v, 4);
  }

  auto resp = Run({"FT.SEARCH", "bx", "*=>[KNN 3 @vector $qv]", "RETURN", "3", "$.cat", "AS",
                   "catalias", "PARAMS", "2", "qv", qv, "DIALECT", "2"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "bx:1", IsArray("catalias", "tech")));

  resp = Run({"FT.SEARCH", "bx", "@cat:{tech}", "RETURN", "1", "$.cat"});
  EXPECT_THAT(resp, IsArray(IntArg(1), "bx:1", IsArray("$.cat", "tech")));
}

TEST_F(SearchFamilyTest, BareIdentifierWithExplicitAlias) {
  EXPECT_EQ(Run({"FT.CREATE", "bx", "ON", "JSON", "PREFIX", "1", "bx:", "SCHEMA", "name", "AS",
                 "person_name", "TEXT"}),
            "OK");
  Run({"JSON.SET", "bx:1", "$", R"({"name":"alpha"})"});
  EXPECT_THAT(Run({"FT.SEARCH", "bx", "@person_name:alpha"}),
              IsArray(IntArg(1), "bx:1", IsArray("$", R"({"name":"alpha"})")));
}

TEST_F(SearchFamilyTest, BareIdentifierCollisionRejected) {
  EXPECT_THAT(Run({"FT.CREATE", "bx",   "ON",      "JSON",        "PREFIX",
                   "1",         "bx:",  "SCHEMA",  "vector",      "VECTOR",
                   "HNSW",      "6",    "DIM",     "4",           "DISTANCE_METRIC",
                   "COSINE",    "TYPE", "FLOAT32", "$.something", "AS",
                   "vector",    "TAG"}),
              ErrArg("Duplicate field in schema"));
}

// A bare identifier and its explicit path name one JSON path; twins on it are accepted.
TEST_F(SearchFamilyTest, SameIdentifierTwiceAllowed) {
  EXPECT_EQ(Run({"FT.CREATE", "bx",   "ON",      "JSON",     "PREFIX",
                 "1",         "bx:",  "SCHEMA",  "vector",   "VECTOR",
                 "HNSW",      "6",    "DIM",     "4",        "DISTANCE_METRIC",
                 "COSINE",    "TYPE", "FLOAT32", "$.vector", "AS",
                 "other",     "TAG"}),
            "OK");

  EXPECT_EQ(
      Run({"FT.CREATE",       "by",     "ON",    "JSON",    "PREFIX", "1",  "by:",    "SCHEMA",
           "$.vec",           "AS",     "first", "VECTOR",  "HNSW",   "6",  "DIM",    "4",
           "DISTANCE_METRIC", "COSINE", "TYPE",  "FLOAT32", "$.vec",  "AS", "second", "TAG"}),
      "OK");
}

TEST_F(SearchFamilyTest, BareIdentifierOnHashUnchanged) {
  EXPECT_EQ(Run({"FT.CREATE", "hx", "ON", "HASH", "PREFIX", "1", "hx:", "SCHEMA", "title", "TEXT"}),
            "OK");
  Run({"HSET", "hx:1", "title", "alpha"});
  EXPECT_THAT(Run({"FT.SEARCH", "hx", "@title:alpha"}),
              IsArray(IntArg(1), "hx:1", IsArray("title", "alpha")));
}

TEST_F(SearchFamilyTest, HashAllowsSameIdentifierWithDifferentAliases) {
  // redis-om's HashModel emits this shape for fields marked full_text_search=True:
  //   description TAG SEPARATOR | description AS description_fts TEXT
  // Same identifier, two aliases — must be accepted on HASH indexes.
  EXPECT_EQ(Run({"FT.CREATE", "hx", "ON", "HASH", "PREFIX", "1", "hx:", "SCHEMA", "description",
                 "TAG", "SEPARATOR", "|", "description", "AS", "description_fts", "TEXT"}),
            "OK");
  Run({"HSET", "hx:1", "description", "very fast and elegant"});
  EXPECT_THAT(Run({"FT.SEARCH", "hx", "@description_fts:fast"}),
              IsArray(IntArg(1), "hx:1", IsArray("description", "very fast and elegant")));
  EXPECT_THAT(Run({"FT.SEARCH", "hx", "@description:{very\\ fast\\ and\\ elegant}"}),
              IsArray(IntArg(1), "hx:1", IsArray("description", "very fast and elegant")));
  EXPECT_THAT(Run({"FT.INFO", "hx"}),
              IsArray(_, _, _, _, _, _, "attributes",
                      IsArray(IsArray("identifier", "description", "attribute", "description",
                                      "type", "TAG", "SEPARATOR", "|"),
                              IsArray("identifier", "description", "attribute", "description_fts",
                                      "type", "TEXT", "WEIGHT", "1")),
                      "num_docs", IntArg(1), _, _, _, _));
  Run({"HSET", "hx:1", "description", "slow"});  // the old value leaves both twins
  EXPECT_THAT(Run({"FT.SEARCH", "hx", "@description_fts:fast"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "hx", "@description:{very\\ fast\\ and\\ elegant}"}), kNoResults);
}

// An alias equal to another attribute's identifier must not redirect lookups: the index, the sort
// index and the TEXT WEIGHT follow the alias, and a bare identifier is no query field.
TEST_F(SearchFamilyTest, SortByAliasEqualToOtherIdentifier) {
  EXPECT_EQ(Run({"FT.CREATE", "sx", "ON",   "HASH",     "PREFIX", "1",        "sx:",
                 "SCHEMA",    "a",  "AS",   "b",        "TEXT",   "SORTABLE", "b",
                 "AS",        "c",  "TEXT", "SORTABLE", "WEIGHT", "5"}),
            "OK");
  Run({"HSET", "sx:1", "a", "zzz", "b", "aaa"});
  Run({"HSET", "sx:2", "a", "aaa", "b", "zzz"});
  EXPECT_THAT(Run({"FT.SEARCH", "sx", "*", "SORTBY", "c", "NOCONTENT"}),
              IsArray(IntArg(2), "sx:1", "sx:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "sx", "*", "SORTBY", "b", "NOCONTENT"}),
              IsArray(IntArg(2), "sx:2", "sx:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "sx", "@c:aaa"}), AreDocIds("sx:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "sx", "@b:aaa"}), AreDocIds("sx:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "sx", "@a:aaa"}), ErrArg("Invalid field: a"));
  auto score = [&](string_view query) {
    auto resp = Run({"FT.SEARCH", "sx", query, "NOCONTENT", "WITHSCORES"});
    return std::stod(resp.GetVec()[2].GetString());
  };
  EXPECT_GT(score("@c:aaa"), score("@b:aaa"));
}

// A raw identifier in a projection resolves to its SORTABLE attribute first.
TEST_F(SearchFamilyTest, NumericTwinResolvesTypeBySortableFirst) {
  EXPECT_EQ(Run({"FT.CREATE", "px", "ON", "HASH", "PREFIX", "1", "px:", "SCHEMA", "price", "AS",
                 "p_tag", "TAG", "price", "AS", "p_num", "NUMERIC", "SORTABLE"}),
            "OK");
  Run({"HSET", "px:1", "price", "10"});
  Run({"HSET", "px:2", "price", "9"});
  EXPECT_THAT(Run({"FT.SEARCH", "px", "*", "SORTBY", "price", "NOCONTENT"}),
              IsArray(IntArg(2), "px:2", "px:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "px", "*", "SORTBY", "p_tag", "NOCONTENT"}),
              IsArray(IntArg(2), "px:1", "px:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "px", "*", "SORTBY", "price", "RETURN", "1", "price"}),
              IsArray(IntArg(2), "px:2", IsArray("price", "9"), "px:1", IsArray("price", "10")));

  // The whole document keeps the stored text.
  Run({"HSET", "px:3", "price", "10.50"});
  EXPECT_THAT(Run({"FT.SEARCH", "px", "@p_num:[10.5 10.5]"}),
              IsArray(IntArg(1), "px:3", IsArray("price", "10.50")));
}

TEST_F(SearchFamilyTest, TwoSortableTwins) {
  EXPECT_EQ(Run({"FT.CREATE", "cx", "ON", "HASH", "PREFIX", "1", "cx:", "SCHEMA", "city", "AS",
                 "c_text", "TEXT", "SORTABLE", "city", "AS", "c_tag", "TAG", "SORTABLE"}),
            "OK");
  Run({"HSET", "cx:1", "city", "Boston"});
  Run({"HSET", "cx:2", "city", "Austin"});
  for (string_view field : {"c_text", "c_tag", "city"})
    EXPECT_THAT(Run({"FT.SEARCH", "cx", "*", "SORTBY", field, "DESC", "NOCONTENT"}),
                IsArray(IntArg(2), "cx:1", "cx:2"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "cx", "*", "GROUPBY", "2", "@c_text", "@c_tag"}),
              IsUnordArrayWithSize(IsMap("c_text", "Boston", "c_tag", "Boston"),
                                   IsMap("c_text", "Austin", "c_tag", "Austin")));
}

// SORTABLE on GEO builds no sort index, so such an attribute is read from the document.
TEST_F(SearchFamilyTest, GeoSortableTwinReadsDocument) {
  EXPECT_EQ(Run({"FT.CREATE", "gx", "ON", "HASH", "PREFIX", "1", "g:", "SCHEMA", "loc", "AS",
                 "l_geo", "GEO", "SORTABLE", "loc", "AS", "l_tag", "TAG"}),
            "OK");
  Run({"HSET", "g:1", "loc", "1.5,2.5"});
  for (string_view field : {"loc", "l_geo"})
    EXPECT_THAT(Run({"FT.SEARCH", "gx", "*", "SORTBY", field, "NOCONTENT"}),
                IsArray(IntArg(1), "g:1"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "gx", "*", "GROUPBY", "1", "@l_geo"}),
              IsUnordArrayWithSize(IsMap("l_geo", "1.5,2.5")));
}

// Twins on the text field and on the vector field (FLAT and HNSW) all take part in FT.HYBRID.
TEST_F(SearchFamilyTest, HybridWithTwinAttributes) {
  Run("FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA content AS c_text TEXT content AS c_tag TAG "
      "v AS v_flat VECTOR FLAT 6 TYPE FLOAT32 DIM 3 DISTANCE_METRIC L2 "
      "v AS v_hnsw VECTOR HNSW 6 TYPE FLOAT32 DIM 3 DISTANCE_METRIC L2");
  WaitForIndexReady("idx");
  Run({"HSET", "d:a", "content", "alpha", "v", Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:b", "content", "beta", "v", Vec3ToBytes(2.0f, 0.0f, 0.0f)});

  const string q = Vec3ToBytes(1.0f, 0.0f, 0.0f);
  for (string_view vsim : {"@v_flat", "@v_hnsw"}) {
    auto resp =
        Run({"FT.HYBRID", "idx", "SEARCH", "alpha", "VSIM", vsim, "$q", "PARAMS", "2", "q", q});
    const vector<string> expected{"d:a", "d:b"};
    EXPECT_EQ(HybridKeys(resp), expected) << vsim;
  }
}

// JSON twins: TEXT and TAG on one path, FLAT and HNSW on another; a raw path in RETURN resolves
// to the first declared twin.
TEST_F(SearchFamilyTest, JsonTwinAttributes) {
  Run("FT.CREATE idx ON JSON PREFIX 1 d: SCHEMA $.email AS e_text TEXT $.email AS e_tag TAG "
      "$.city AS city TEXT SORTABLE $.city AS city_tag TAG "
      "$.v AS v_flat VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 "
      "$.v AS v_hnsw VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2");
  WaitForIndexReady("idx");
  Run({"JSON.SET", "d:1", "$", R"({"email":"jane@example.com","city":"Boston","v":[1,0]})"});
  Run({"JSON.SET", "d:2", "$", R"({"email":"bob@test.org","city":"Austin","v":[2,0]})"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e_text:jane"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e_tag:{jane\\@example\\.com}"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "city_tag", "RETURN", "1", "$.email"}),
              IsArray(IntArg(2), "d:2", IsArray("$.email", "bob@test.org"), "d:1",
                      IsArray("$.email", "jane@example.com")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "2", "@city_tag", "@e_tag"}),
              IsUnordArrayWithSize(IsMap("city_tag", "Boston", "e_tag", "jane@example.com"),
                                   IsMap("city_tag", "Austin", "e_tag", "bob@test.org")));
  const string q = FloatVec(1, 0);
  for (string_view vsim : {"@v_flat", "@v_hnsw"}) {
    auto resp =
        Run({"FT.HYBRID", "idx", "SEARCH", "jane", "VSIM", vsim, "$q", "PARAMS", "2", "q", q});
    const vector<string> expected{"d:1", "d:2"};
    EXPECT_EQ(HybridKeys(resp), expected) << vsim;
  }
  Run({"JSON.SET", "d:1", "$.city", R"("Chicago")"});
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@city_tag:{Chicago}"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@city_tag:{Boston}"}), kNoResults);
}

// LOAD ... AS may move a SORTABLE field's output name to another field.
TEST_F(SearchFamilyTest, AggregateLoadAliasReplacesSortableField) {
  EXPECT_EQ(
      Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "NUMERIC", "SORTABLE", "b", "NUMERIC"}),
      "OK");
  Run({"HSET", "doc", "a", "10", "b", "20"});
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*", "LOAD", "6", "a", "AS", "moved", "b", "AS", "a"}),
              IsUnordArrayWithSize(IsMap("moved", "10", "a", "20")));
}

// An alias wins over a document field spelled the same, in RETURN, LOAD and GROUPBY alike.
TEST_F(SearchFamilyTest, AliasBeatsSameSpelledPath) {
  Run({"FT.CREATE", "jx", "ON", "JSON", "PREFIX", "1", "j:", "SCHEMA", "$.a", "AS", "$.b", "TEXT",
       "$.b", "AS", "c", "TEXT"});
  Run({"JSON.SET", "j:1", "$", R"({"a":"alpha","b":"bravo"})"});
  EXPECT_THAT(Run({"FT.SEARCH", "jx", "*", "RETURN", "1", "$.b"}),
              IsArray(IntArg(1), "j:1", IsArray("$.b", "alpha")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "jx", "*", "LOAD", "1", "$.b"}),
              IsUnordArrayWithSize(IsMap("$.b", "alpha")));
  EXPECT_THAT(Run({"FT.AGGREGATE", "jx", "*", "GROUPBY", "1", "@$.b"}),
              IsUnordArrayWithSize(IsMap("$.b", "alpha")));
}

// A vector query sorted by a document field keeps the reply shape RETURN asks for, on HASH and
// JSON; the sort value comes from the SORTBY attribute.
TEST_F(SearchFamilyTest, HnswSortByKeepsReturnShape) {
  Run({"FT.CREATE", "hx",      "ON",  "HASH",  "PREFIX",          "1",        "h:",
       "SCHEMA",    "price",   "AS",  "p_num", "NUMERIC",         "SORTABLE", "price",
       "TAG",       "qty",     "TAG", "v",     "VECTOR",          "HNSW",     "6",
       "TYPE",      "FLOAT32", "DIM", "2",     "DISTANCE_METRIC", "L2"});
  Run({"FT.CREATE", "jx",   "ON",    "JSON", "PREFIX",   "1",   "j:",  "SCHEMA",
       "$.price",   "AS",   "price", "TAG",  "$.qty",    "AS",  "qty", "TAG",
       "$.flag",    "AS",   "flag",  "TAG",  "SORTABLE", "$.v", "AS",  "v",
       "VECTOR",    "HNSW", "6",     "TYPE", "FLOAT32",  "DIM", "2",   "DISTANCE_METRIC",
       "L2"});
  WaitForIndexReady("hx");
  WaitForIndexReady("jx");
  Run({"HSET", "h:1", "price", "10", "qty", "7", "v", FloatVec(1, 0)});
  Run({"HSET", "h:2", "price", "9", "qty", "8", "v", FloatVec(2, 0)});
  Run({"JSON.SET", "j:1", "$", R"({"price":"10","qty":"7","flag":true,"v":[1,0]})"});
  Run({"JSON.SET", "j:2", "$", R"({"price":"9","qty":"8","flag":false,"v":[2,0]})"});
  const string q = FloatVec(2, 0);  // nearest is doc 2, SORTBY price puts doc 1 first ("10" < "9")
  auto check = [&](string_view index, const vector<string>& tail, const auto& content) {
    for (string_view query : {"*=>[KNN 2 @v $q]", "@v:[VECTOR_RANGE 5 $q]"}) {
      vector<string_view> cmd{"FT.SEARCH", index,    query,   "PARAMS",  "2", "q",
                              q,           "SORTBY", "price", "DIALECT", "2"};
      cmd.insert(cmd.end(), tail.begin(), tail.end());
      auto resp = Run(ArgSlice{cmd});
      ASSERT_THAT(resp, ArgType(RespExpr::ARRAY)) << index << " " << query;
      const auto& v = resp.GetVec();
      ASSERT_GE(v.size(), 3u);
      EXPECT_THAT(v[1], AnyOf("h:1", "j:1")) << index << " " << query;
      EXPECT_THAT(v[2], content) << index << " " << query;
    }
  };
  check("hx", {},
        AnyOf(IsMap("price", "10", "qty", "7", "v", _),
              IsMap("price", "10", "qty", "7", "v", _, "__v_score", _)));
  check("jx", {},
        AnyOf(IsMap("price", "10", "$", _), IsMap("price", "10", "$", _, "__v_score", _)));
  for (string_view index : {"hx", "jx"}) {
    check(index, {"NOCONTENT"}, _);
    check(index, {"RETURN", "1", "price"}, IsMap("price", "10"));
    check(index, {"RETURN", "3", "qty", "AS", "price"}, IsMap("price", "7"));
    check(index, {"RETURN", "6", "price", "AS", "moved", "qty", "AS", "price"},
          IsMap("moved", "10", "price", "7"));
  }

  // Sorting by a SORTABLE field uses and shows its sort-index value; RETURN reads the document.
  for (string_view query : {"*=>[KNN 2 @v $q]", "@v:[VECTOR_RANGE 5 $q]"}) {
    EXPECT_THAT(
        Run({"FT.SEARCH", "jx", query, "PARAMS", "2", "q", q, "SORTBY", "flag", "DESC", "DIALECT",
             "2"}),
        IsArray(
            IntArg(2), "j:1",
            AnyOf(IsMap("flag", "true", "$", _), IsMap("flag", "true", "$", _, "__v_score", _)),
            "j:2",
            AnyOf(IsMap("flag", "false", "$", _), IsMap("flag", "false", "$", _, "__v_score", _))))
        << query;
    EXPECT_THAT(Run({"FT.SEARCH", "jx", query, "PARAMS", "2", "q", q, "SORTBY", "flag", "DESC",
                     "RETURN", "1", "flag", "DIALECT", "2"}),
                IsArray(IntArg(2), "j:1", IsMap("flag", "1"), "j:2", IsMap("flag", "0")))
        << query;
  }
}

TEST_F(SearchFamilyTest, ReturnTrailingAsRejected) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "SCHEMA", "$.a", "AS", "a", "TEXT"});
  Run({"JSON.SET", "j1", ".", R"({"a":"alpha"})"});

  auto resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "1", "$.a", "AS", "aliased"});
  EXPECT_THAT(resp, ErrArg("Unexpected parameter `AS`"));

  resp = Run({"FT.SEARCH", "idx", "*", "RETURN", "0", "AS", "aliased"});
  EXPECT_THAT(resp, ErrArg("Unexpected parameter `AS`"));
}

TEST_F(SearchFamilyTest, KnnSearchOptions) {
  auto resp = Run({"FT.CREATE", "my_index", "ON",  "JSON",   "PREFIX",          "1",     "doc:",
                   "SCHEMA",    "$.vector", "AS",  "vector", "VECTOR",          "FLAT",  "6",
                   "TYPE",      "FLOAT32",  "DIM", "4",      "DISTANCE_METRIC", "COSINE"});
  EXPECT_EQ(resp, "OK");

  Run({"JSON.SET", "doc:1", ".", R"({"vector": [0.1, 0.2, 0.3, 0.4]})"});
  Run({"JSON.SET", "doc:2", ".", R"({"vector": [0.5, 0.6, 0.7, 0.8]})"});
  Run({"JSON.SET", "doc:3", ".", R"({"vector": [0.9, 0.1, 0.4, 0.3]})"});

  std::string query_vector("\x00\x00\x00\x3f\x00\x00\x00\x40\x00\x00\x00\x41\x00\x00\x80\x42", 16);

  // KNN 2
  resp = Run({"FT.SEARCH", "my_index", "*=>[KNN 2 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // KNN 11929939
  resp = Run({"FT.SEARCH", "my_index", "*=>[KNN 11929939 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));

  // KNN 11929939, LIMIT 4 2
  resp = Run({"FT.SEARCH", "my_index", "*=>[KNN 11929939 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector, "LIMIT", "4", "2"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(3)));

  // KNN 11929939, LIMIT 0 10
  resp = Run({"FT.SEARCH", "my_index", "*=>[KNN 11929939 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector, "LIMIT", "0", "10"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));

  // KNN 1, LIMIT 0 2
  resp = Run({"FT.SEARCH", "my_index", "*=>[KNN 1 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector, "LIMIT", "0", "2"});
  EXPECT_THAT(resp, AreDocIds("doc:1"));

  // Parenthesized star - used by LangChain for KNN queries (issue #6342)
  resp = Run({"FT.SEARCH", "my_index", "(*)=>[KNN 2 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // Double parenthesized star
  resp = Run({"FT.SEARCH", "my_index", "((*))=>[KNN 2 @vector $query_vector]", "PARAMS", "2",
              "query_vector", query_vector});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));
}

TEST_F(SearchFamilyTest, KnnWithSortBy) {
  Run({"FT.CREATE", "i1",      "ON",     "JSON", "PREFIX",          "1",    "d:",
       "SCHEMA",    "$.v",     "AS",     "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT32", "DIM",    "1",    "DISTANCE_METRIC", "L2",   "$.d",
       "AS",        "d",       "NUMERIC"});

  vector<string> doc_ids(100);
  for (size_t i = 0; i < doc_ids.size(); i++) {
    doc_ids[i] = absl::StrCat("d:", i);
    auto v = absl::StrFormat(R"({"v": [%d.0], "d": %d})", i, i);
    Run({"JSON.SET", doc_ids[i], ".", v});
  }

  // We first select knn_limit closest values and then sort in REVERSE by distance
  // on a non-sortable field. The result should be first cut off by knn_limit and then sorted
  for (size_t knn_limit = 8; knn_limit < 47; knn_limit += 3) {
    vector<string> expect_ids(doc_ids.begin() + knn_limit - min<size_t>(knn_limit, 10u),
                              doc_ids.begin() + knn_limit);
    reverse(expect_ids.begin(), expect_ids.end());

    const float qpoint = 0.0f;
    std::string q = absl::StrFormat("*=>[KNN %d @v $query_vector]", knn_limit);
    auto resp = Run({"ft.search", "i1", q, "SORTBY", "d", "DESC", "PARAMS", "2", "query_vector",
                     FloatSV(&qpoint), "LIMIT", "0", "10", "RETURN", "1", "d"});
    EXPECT_THAT(resp, DocIds(knn_limit, expect_ids)) << knn_limit;
  }
}

TEST_F(SearchFamilyTest, InvalidAggregateOptions) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "SCHEMA", "$.field1", "AS", "field1", "TEXT", "$.field2",
       "AS", "field2", "TEXT"});

  Run({"JSON.SET", "j1", ".", R"({"field1":"first","field2":"second"})"});

  // Test GROUPBY with no arguments
  auto resp = Run({"FT.AGGREGATE", "idx", "*", "GROUPBY"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  // Test GROUPBY with invalid count
  resp = Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "-1", "@field1"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp =
      Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "100000000000000000000", "@field1", "@field2"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test REDUCE with no REDUCE function
  resp = Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "1", "@field1", "REDUCE"});
  EXPECT_THAT(resp, ErrArg("reducer function  not found"));

  /* // Test REDUCE with COUNT function
  resp = Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "1", "@field1", "REDUCE", "COUNT", "0"});
  EXPECT_THAT(resp, IsMapWithSize("__generated_aliascount", "1", "field1", "first")); */

  // Test REDUCE with invalid function
  resp = Run({"FT.AGGREGATE", "idx", "*", "GROUPBY", "1", "@field1", "REDUCE", "INVALIDFUNC", "0",
              "AS", "result"});
  EXPECT_THAT(resp, ErrArg("reducer function INVALIDFUNC not found"));

  // Test SORTBY with no arguments
  resp = Run({"FT.AGGREGATE", "idx", "*", "SORTBY"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  // Test SORTBY with invalid count
  resp = Run({"FT.AGGREGATE", "idx", "*", "SORTBY", "-1", "@field1"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.AGGREGATE", "idx", "*", "SORTBY", "100000000000000000000", "@field1"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test LIMIT with invalid arguments
  resp = Run({"FT.AGGREGATE", "idx", "*", "LIMIT", "0"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  resp = Run({"FT.AGGREGATE", "idx", "*", "LIMIT", "-1", "10"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.AGGREGATE", "idx", "*", "LIMIT", "0", "100000000000000000000"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // Test LOAD with invalid arguments
  resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "@field1", "@field2"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "-1", "@field1"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "100000000000000000000", "@field1", "@field2"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));
}

TEST_F(SearchFamilyTest, InvalidCreateOptions) {
  // Test with a duplicate field in the schema
  auto resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "title", "TEXT", "title", "TEXT"});
  EXPECT_THAT(resp, ErrArg("Duplicate field in schema - title"));

  // Test with no fields in the schema
  resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA"});
  EXPECT_THAT(resp, ErrArg("Fields arguments are missing"));

  // Test with an invalid field type
  resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "title", "UNKNOWN_TYPE"});
  EXPECT_THAT(resp, ErrArg("Field type UNKNOWN_TYPE is not supported"));

  // Test with an invalid STOPWORDS argument
  resp = Run({"FT.CREATE", "index", "ON", "HASH", "STOPWORDS", "10", "the", "and", "of", "SCHEMA",
              "title", "TEXT"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  resp = Run({"FT.CREATE", "index", "ON", "HASH", "STOPWORDS", "99999999999999999999", "the", "and",
              "of", "SCHEMA", "title", "TEXT"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.CREATE", "index", "ON", "HASH", "STOPWORDS", "-1", "the", "and", "of", "SCHEMA",
              "title", "TEXT"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"FT.CREATE", "index", "ON", "HASH", "STOPWORDS", "not_a_number", "the", "and", "of",
              "SCHEMA", "title", "TEXT"});
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));
}

TEST_F(SearchFamilyTest, SynonymManagement) {
  // Create index with prefix
  EXPECT_EQ(
      Run({"FT.CREATE", "my_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"}),
      "OK");

  // Add first group of synonyms
  EXPECT_EQ(Run({"FT.SYNUPDATE", "my_idx", "1", "cat", "feline", "kitty"}), "OK");

  // Add second group of synonyms
  EXPECT_EQ(Run({"FT.SYNUPDATE", "my_idx", "2", "kitty", "cute", "adorable"}), "OK");

  // Add third group of synonyms
  EXPECT_EQ(Run({"FT.SYNUPDATE", "my_idx", "3", "kitty", "tiger", "cub"}), "OK");

  // Check the dump output
  auto resp = Run({"FT.SYNDUMP", "my_idx"});
  EXPECT_THAT(resp, IsUnordArray("cub", IsArray("3"), "cute", IsArray("2"), "adorable",
                                 IsArray("2"), "kitty", IsArray("1", "2", "3"), "feline",
                                 IsArray("1"), "tiger", IsArray("3"), "cat", IsArray("1")));

  // RESP3 maps each term to its groups.
  Run({"HELLO", "3"});
  EXPECT_THAT(Run({"FT.SYNDUMP", "my_idx"}),
              IsResp3Map("cub", IsResp3Array("3"), "cute", IsResp3Array("2"), "adorable",
                         IsResp3Array("2"), "kitty", IsResp3Array("1", "2", "3"), "feline",
                         IsResp3Array("1"), "tiger", IsResp3Array("3"), "cat", IsResp3Array("1")));
}

TEST_F(SearchFamilyTest, SynonymCommandsResolveAliases) {
  ASSERT_EQ(
      Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"}),
      "OK");
  WaitForIndexReady("idx");
  ASSERT_THAT(Run({"HSET", "doc:1", "title", "cat"}), IntArg(1));
  ASSERT_EQ(Run({"FT.ALIASADD", "live", "idx"}), "OK");

  EXPECT_EQ(Run({"FT.SYNUPDATE", "live", "animals", "cat", "feline"}), "OK");
  EXPECT_THAT(Run({"FT.SYNDUMP", "live"}),
              IsUnordArray("cat", IsArray("animals"), "feline", IsArray("animals")));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "feline"}), AreDocIds("doc:1"));
  ASSERT_EQ(Run({"FT.ALIASDEL", "live"}), "OK");
  EXPECT_THAT(Run({"FT.SYNDUMP", "live"}), ErrArg("live: no such index"));
}

TEST_F(SearchFamilyTest, SynonymsSearch) {
  // Create search index
  auto resp =
      Run({"FT.CREATE", "myIndex", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"});
  EXPECT_EQ(resp, "OK");

  // Add documents
  EXPECT_THAT(Run({"HSET", "doc:1", "title", "car"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:2", "title", "automobile"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:3", "title", "vehicle"}), IntArg(1));

  // Add synonyms "car" and "automobile" to group 1
  resp = Run({"FT.SYNUPDATE", "myIndex", "1", "car", "automobile"});
  EXPECT_EQ(resp, "OK");

  // Check synonyms list
  resp = Run({"FT.SYNDUMP", "myIndex"});
  ASSERT_THAT(resp, ArrLen(4));

  // Search for "car" (should find both "car" and "automobile")
  resp = Run({"FT.SEARCH", "myIndex", "car"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // Search for "automobile" (should find both "car" and "automobile")
  resp = Run({"FT.SEARCH", "myIndex", "automobile"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // Add "vehicle" to the synonym group
  resp = Run({"FT.SYNUPDATE", "myIndex", "1", "vehicle"});
  EXPECT_EQ(resp, "OK");

  // Search for "vehicle" (should find all three documents)
  resp = Run({"FT.SEARCH", "myIndex", "vehicle"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));
}

// Test for case-insensitive synonyms
TEST_F(SearchFamilyTest, CaseInsensitiveSynonyms) {
  // Create an index
  EXPECT_EQ(Run({"FT.CREATE", "case_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title",
                 "TEXT"}),
            "OK");

  // Add documents with different case words
  EXPECT_THAT(Run({"HSET", "doc:1", "title", "The cat is sleeping"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:2", "title", "A feline hunter"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:3", "title", "The dog is barking"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:4", "title", "A Canine friend"}), IntArg(1));

  // Add synonym groups with text IDs
  EXPECT_EQ(Run({"FT.SYNUPDATE", "case_idx", "my_synonyms_group0", "cat", "feline"}), "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "case_idx", "my_synonyms_group1", "dog", "canine"}), "OK");

  // Check synonym output
  auto resp = Run({"FT.SYNDUMP", "case_idx"});
  EXPECT_THAT(resp, ArrLen(8));  // 4 terms, each with a list of groups

  // Synonym search is case-insensitive
  // Search for "cat" should find "cat" and "feline"
  resp = Run({"FT.SEARCH", "case_idx", "cat"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // Search for "feline" should find "feline" and "cat"
  resp = Run({"FT.SEARCH", "case_idx", "feline"});
  EXPECT_THAT(resp, AreDocIds("doc:2", "doc:1"));

  // Search for "dog" should find "dog" and "canine"
  resp = Run({"FT.SEARCH", "case_idx", "dog"});
  EXPECT_THAT(resp, AreDocIds("doc:3", "doc:4"));

  // Search for "canine" should find "canine" and "dog"
  resp = Run({"FT.SEARCH", "case_idx", "canine"});
  EXPECT_THAT(resp, AreDocIds("doc:4", "doc:3"));

  // Search with different case
  // Search for "Cat" (uppercase) should find "cat" and "feline"
  resp = Run({"FT.SEARCH", "case_idx", "Cat"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));

  // Search for "FELINE" (uppercase) should find "feline" and "cat"
  resp = Run({"FT.SEARCH", "case_idx", "FELINE"});
  EXPECT_THAT(resp, AreDocIds("doc:2", "doc:1"));

  // Search for "DoG" (mixed case) should find "dog" and "canine"
  resp = Run({"FT.SEARCH", "case_idx", "DoG"});
  EXPECT_THAT(resp, AreDocIds("doc:3", "doc:4"));

  // Search for "cAnInE" (mixed case) should find "canine" and "dog"
  resp = Run({"FT.SEARCH", "case_idx", "cAnInE"});
  EXPECT_THAT(resp, AreDocIds("doc:4", "doc:3"));
}

TEST_F(SearchFamilyTest, SynonymsWithSpaces) {
  EXPECT_EQ(Run({"FT.CREATE", "my_index", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "field",
                 "TEXT"}),
            "OK");

  EXPECT_EQ(Run({"FT.SYNUPDATE", "my_index", "syn_group", "word1", "word2"}), "OK");

  EXPECT_THAT(Run({"HSET", "doc:1", "field", " syn_group"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:2", "field", "syn_group"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:3", "field", "word1"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:4", "field", "word2"}), IntArg(1));

  auto resp = Run({"FT.SEARCH", "my_index", "word1"});
  EXPECT_THAT(resp, AreDocIds("doc:3", "doc:4"));

  resp = Run({"FT.SEARCH", "my_index", "word2"});
  EXPECT_THAT(resp, AreDocIds("doc:4", "doc:3"));

  resp = Run({"FT.SEARCH", "my_index", "syn_group"});
  EXPECT_THAT(resp, AreDocIds("doc:2", "doc:1"));

  resp = Run({"FT.SEARCH", "my_index", " syn_group"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2"));
}

TEST_F(SearchFamilyTest, SynonymsWithLeadingSpaces) {
  EXPECT_EQ(Run({"FT.CREATE", "my_index", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title",
                 "TEXT"}),
            "OK");

  EXPECT_EQ(Run({"FT.SYNUPDATE", "my_index", "group1", "word", "    several_spaces_synonym"}),
            "OK");

  auto resp = Run({"FT.SYNDUMP", "my_index"});
  EXPECT_THAT(resp, IsUnordArray("    several_spaces_synonym", IsArray("group1"), "word",
                                 IsArray("group1")));

  EXPECT_THAT(Run({"HSET", "doc:1", "title", "word"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:2", "title", "several_spaces_synonym"}), IntArg(1));

  resp = Run({"FT.SEARCH", "my_index", "word"});
  EXPECT_THAT(resp, AreDocIds("doc:1"));

  resp = Run({"FT.SEARCH", "my_index", "several_spaces_synonym"});
  EXPECT_THAT(resp, AreDocIds("doc:2"));

  EXPECT_THAT(Run({"HSET", "doc:3", "title", "    several_spaces_synonym"}), IntArg(1));

  resp = Run({"FT.SEARCH", "my_index", "word"});
  EXPECT_THAT(resp, AreDocIds("doc:1"));
}

// Test to verify prefix search works correctly with synonyms
TEST_F(SearchFamilyTest, PrefixSearchWithSynonyms) {
  // Create search index
  EXPECT_EQ(Run({"FT.CREATE", "prefix_index", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA",
                 "title", "TEXT"}),
            "OK");

  // Add documents with words that start with the same prefix
  EXPECT_THAT(Run({"HSET", "doc:1", "title", "apple"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:2", "title", "application"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:3", "title", "banana"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:4", "title", "appetizer"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:5", "title", "pineapple"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "doc:6", "title", "macintosh"}), IntArg(1));

  // Check prefix search before adding synonyms
  auto resp = Run({"FT.SEARCH", "prefix_index", "app*"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:4"));

  // Add synonym: apple <-> macintosh
  EXPECT_EQ(Run({"FT.SYNUPDATE", "prefix_index", "1", "apple", "macintosh"}), "OK");

  // Verify prefix search still works after adding synonyms
  resp = Run({"FT.SEARCH", "prefix_index", "app*"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:4"));

  // Check exact term search for terms that are now synonyms
  resp = Run({"FT.SEARCH", "prefix_index", "apple"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:6"));  // Should find both apple and macintosh

  resp = Run({"FT.SEARCH", "prefix_index", "macintosh"});
  EXPECT_THAT(resp, AreDocIds("doc:6", "doc:1"));  // Should find both macintosh and apple

  // Check that prefix search for mac* only finds macintosh, not apple
  resp = Run({"FT.SEARCH", "prefix_index", "mac*"});
  EXPECT_THAT(resp, AreDocIds("doc:6"));  // Should only find macintosh
}

// A term in several synonym groups must be reachable through every group. Deleting the document
// after the group map was re-laid out (many new groups) must leave no posting behind: a stale
// DocId used to reach DocKeyIndex::Get on the WITHSCORES and NOCONTENT paths.
TEST_F(SearchFamilyTest, SynonymTermInSeveralGroupsDeleteAfterRehash) {
  EXPECT_EQ(
      Run({"FT.CREATE", "sidx", "ON", "HASH", "PREFIX", "1", "sd", "SCHEMA", "title", "TEXT"}),
      "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "sidx", "syn1", "100", "hi", "hey"}), "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "sidx", "syn2", "100", "world", "earth"}), "OK");
  EXPECT_THAT(Run({"HSET", "sd1", "title", "100"}), IntArg(1));

  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hi", "NOCONTENT"}), AreNoContentDocIds("sd1"));
  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "world", "NOCONTENT"}), AreNoContentDocIds("sd1"));
  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hey", "WITHSCORES", "NOCONTENT"}),
              RespElementsAre(IntArg(1), "sd1", testing::_));
  EXPECT_THAT(Run({"FT.SYNDUMP", "sidx"}),
              IsUnordArray("100", IsArray("syn1", "syn2"), "hi", IsArray("syn1"), "hey",
                           IsArray("syn1"), "world", IsArray("syn2"), "earth", IsArray("syn2")));

  for (int i = 0; i < 300; i++) {
    EXPECT_EQ(Run({"FT.SYNUPDATE", "sidx", absl::StrCat("g", i), absl::StrCat("term", i)}), "OK");
    if (i % 25 == 24) {
      EXPECT_THAT(Run({"DEL", "sd1"}), IntArg(1));
      EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hi", "WITHSCORES"}), kNoResults);
      EXPECT_THAT(Run({"FT.SEARCH", "sidx", "world", "NOCONTENT"}), kNoResults);
      EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hey", "WITHSCORES", "NOCONTENT"}), kNoResults);
      EXPECT_THAT(Run({"HSET", "sd1", "title", "100"}), IntArg(1));
      EXPECT_THAT(Run({"FT.SEARCH", "sidx", "earth", "NOCONTENT"}), AreNoContentDocIds("sd1"));
    }
  }
  EXPECT_THAT(Run({"DEL", "sd1"}), IntArg(1));
  // The freed DocId is reused by the next document; it must not surface for the old terms.
  EXPECT_THAT(Run({"HSET", "sd2", "title", "unrelated"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hi", "WITHSCORES"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "earth", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "sidx", "unrelated", "NOCONTENT"}), AreNoContentDocIds("sd2"));
}

// Every shard must reach its documents through every group of a multi-group term (group ids keep
// their case), also after the index and its synonyms were reloaded from a snapshot.
TEST_F(SearchFamilyTest, SynonymMultiGroupTermAcrossShardsAndReload) {
  InitWithDbFilename();
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "G1", "shared", "one"}), "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g2", "shared", "two"}), "OK");
  for (int i = 0; i < 12; i++)
    EXPECT_THAT(Run({"HSET", absl::StrCat("d:", i), "title", "shared"}), IntArg(1));

  auto check = [this] {
    for (string_view query : {"one", "two", "shared"})
      EXPECT_THAT(Run({"FT.SEARCH", "idx", query, "NOCONTENT", "LIMIT", "0", "100"}),
                  AreNoContentDocIds("d:0", "d:1", "d:2", "d:3", "d:4", "d:5", "d:6", "d:7", "d:8",
                                     "d:9", "d:10", "d:11"))
          << query;
    EXPECT_THAT(Run({"FT.SYNDUMP", "idx"}), IsUnordArray("shared", IsArray("G1", "g2"), "one",
                                                         IsArray("G1"), "two", IsArray("g2")));
  };
  check();

  EXPECT_EQ(Run({"SAVE", "DF"}), "OK");
  EXPECT_EQ(Run({"DEBUG", "RELOAD"}), "OK");
  WaitForIndexReady("idx");
  check();
}

// BM25 scores must not depend on the shard count: every shard opens the same cursors and records
// their stats, including the synonym group tokens of affix queries and phrase terms. Optional
// affix queries also score documents that only contain another term of a matched group.
TEST_F(SearchFamilyTest, SynonymScoringMatchesSingleShard) {
  absl::FlagSaver fs;
  auto scores = [this] {
    EXPECT_EQ(
        Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
        "OK");
    EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g1", "shared", "one"}), "OK");
    EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g2", "shared", "two", "it"}), "OK");
    const vector<string> titles{"one",          "shared",     "hello world", "hello there world",
                                "two",          "one shared", "world",       "two words",
                                "running fast", "runs fast",  "fast",        "run fast",
                                "run slow"};
    for (size_t i = 0; i < titles.size(); i++)
      EXPECT_THAT(Run({"HSET", absl::StrCat("d:", i), "title", titles[i]}), IntArg(1));

    // Stopwords in synonym groups ("it") still score through the group token when the term is not
    // an AND/OR operand, and the stats must follow.
    const vector<string_view> queries{"on*",
                                      "*ne",
                                      "*e",
                                      "*har*",
                                      "~*ne*",
                                      "one",
                                      "shared",
                                      "two",
                                      "\"hello world\"",
                                      "one | two",
                                      "@title:(one shared)",
                                      "\"running fast\"",
                                      "running | \"running fast\"",
                                      "\"running fast\" | running",
                                      "runn*",
                                      "runn* | \"running fast\"",
                                      "\"running fast\" | runn*",
                                      "~ON*",
                                      "w'*HAR*'",
                                      "~w'tw?'",
                                      "w'sh?red'",
                                      "it",
                                      "~it",
                                      "@title:it",
                                      "\"\\ g1\" | one",
                                      "one | \"\\ g1\""};
    std::map<string, double> out;
    for (string_view query : queries) {
      auto resp = Run({"FT.SEARCH", "idx", query, "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD",
                       "LIMIT", "0", "20"});
      const auto& vals = resp.GetVec();
      for (size_t i = 1; i + 1 < vals.size(); i += 2)
        out[absl::StrCat(query, " ", vals[i].GetString())] = std::stod(vals[i + 1].GetString());
    }
    return out;
  };

  auto multi_shard = scores();  // the fixture runs 2 shards by default
  SetTestFlag("num_shards", "1");
  ResetService();
  auto single_shard = scores();

  ASSERT_EQ(multi_shard.size(), single_shard.size());
  EXPECT_GT(single_shard.size(), 15u);
  for (const auto& [key, score] : single_shard) {
    ASSERT_TRUE(multi_shard.count(key)) << key;
    EXPECT_NEAR(multi_shard[key], score, 1e-4) << key;
  }

  // The pattern is case folded before it is matched against the synonym terms; a fold shared by
  // the cursors and the stats is invisible to the comparison above, so compare equal cursor sets.
  EXPECT_NEAR(single_shard.at("~ON* d:0"), single_shard.at("on* d:0"), 1e-4);
  EXPECT_NEAR(single_shard.at("w'*HAR*' d:1"), single_shard.at("*har* d:1"), 1e-4);
  EXPECT_GT(single_shard.at("it d:4"), 0.0);
  // A phrase that would hit a group token matches nothing and must not disturb the group's cursor.
  for (const char* key : {"\"\\ g1\" | one d:0", "one | \"\\ g1\" d:0"})
    EXPECT_NEAR(single_shard.at(key), single_shard.at("one d:0"), 1e-4) << key;
}

// Equal scores are tie-broken by key and LIMIT returns a prefix of the same ordering, also when the
// only text term of a query is absent from the index or there is none, and with a vector range.
TEST_F(SearchFamilyTest, AbsentTermKeepsScoreOrder) {
  EXPECT_EQ(Run("FT.CREATE idx ON HASH PREFIX 1 t: SCHEMA title TEXT v VECTOR FLAT 6 TYPE FLOAT32 "
                "DIM 1 DISTANCE_METRIC L2"),
            "OK");
  const string vec = FloatVec(1);
  EXPECT_THAT(Run({"HSET", "t:z", "title", "last", "v", vec}), IntArg(2));
  EXPECT_THAT(Run({"HSET", "t:a", "title", "first", "v", vec}), IntArg(2));
  for (string_view query : {"~absent", "-absent", "*", "@v:[VECTOR_RANGE 1 $q]",
                            "(first | last) @v:[VECTOR_RANGE 1 $q]"}) {
    EXPECT_THAT(Run({"FT.SEARCH", "idx", query, "NOCONTENT", "WITHSCORES", "LIMIT", "0", "1",
                     "PARAMS", "2", "q", vec}),
                RespElementsAre(IntArg(2), "t:a", testing::_))
        << query;
    EXPECT_THAT(Run({"FT.SEARCH", "idx", query, "NOCONTENT", "WITHSCORES", "LIMIT", "0", "2",
                     "PARAMS", "2", "q", vec}),
                RespElementsAre(IntArg(2), "t:a", testing::_, "t:z", testing::_))
        << query;
  }
}

// A hash field with a TTL expires lazily without re-indexing the document. Removing the document
// must still drop what the field was indexed with, so a reused DocId inherits nothing.
TEST_F(SearchFamilyTest, FieldExpiryStalePostingIsSkipped) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  EXPECT_THAT(Run({"HSET", "d:1", "title", "hello"}), IntArg(1));
  EXPECT_THAT(Run({"FIELDEXPIRE", "d:1", "1", "title"}), RespElementsAre(IntArg(1)));
  AdvanceTime(2000);
  EXPECT_THAT(Run({"HGET", "d:1", "title"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"EXISTS", "d:1"}), IntArg(0));

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "WITHSCORES"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "LIMIT", "0", "0"}), kNoResults);

  EXPECT_THAT(Run({"HSET", "d:2", "title", "other"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "other", "NOCONTENT"}), AreNoContentDocIds("d:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "NOCONTENT"}), kNoResults);
}

// The kept values go with the document: a hash without TTLs that reuses its DocId is removed by
// its own content.
TEST_F(SearchFamilyTest, FieldExpiryValuesGoWithDoc) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  EXPECT_THAT(Run({"HSETEX", "d:1", "100", "title", "hello"}), IntArg(1));
  EXPECT_THAT(Run({"DEL", "d:1"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "d:2", "title", "other"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "d:2", "title", "again"}), IntArg(0));

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "other", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "again", "NOCONTENT"}), AreNoContentDocIds("d:2"));
}

// Removal still expires the fields it takes from the kept values, so deleting the last live field
// deletes the key.
TEST_F(SearchFamilyTest, FieldExpiryLastFieldDeleteRemovesKey) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  EXPECT_THAT(Run({"HSETEX", "d:1", "1", "title", "hello"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "d:1", "keep", "x"}), IntArg(1));
  AdvanceTime(2000);

  EXPECT_THAT(Run({"HDEL", "d:1", "keep"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "d:1"}), IntArg(0));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "LIMIT", "0", "0"}), kNoResults);
}

// A document that stays alive keeps its DocId across the HSET bracket.
TEST_F(SearchFamilyTest, FieldExpiryLiveDocDropsExpiredValues) {
  EXPECT_EQ(
      Run({"FT.CREATE", "idx",          "ON",     "HASH",    "PREFIX", "1",         "d:",  "SCHEMA",
           "title",     "TEXT",         "NOSTEM", "title",   "AS",     "title_tag", "TAG", "t",
           "TAG",       "INDEXMISSING", "n",      "NUMERIC", "g",      "GEO"}),
      "OK");
  Run({"HSETEX", "d:1", "1", "title", "hello", "t", "red", "n", "5", "g", "13.4,52.5"});
  AdvanceTime(2000);

  // An expired field nobody touched stays indexed until the next write.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "ismissing(@t)", "NOCONTENT"}), kNoResults);
  Run({"HSET", "d:1", "title", "world"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@title_tag:{hello}", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@t:{red}", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@n:[5 5]", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@g:[13.4 52.5 10 km]", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "t"}), ArrLen(0));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "world", "NOCONTENT"}), AreNoContentDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "ismissing(@t)", "NOCONTENT"}), AreNoContentDocIds("d:1"));
}

// Removal stems with the language the document was indexed with, even after it expired.
TEST_F(SearchFamilyTest, FieldExpiryLanguageFieldStems) {
  Run({"FT.CREATE", "lf_idx", "LANGUAGE", "english", "LANGUAGE_FIELD", "lang", "SCHEMA", "body",
       "TEXT"});
  Run({"HSET", "d:de", "body", "wir laufen", "lang", "german"});
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "@body:(lauf)", "NOCONTENT"}),
              AreNoContentDocIds("d:de"));

  EXPECT_THAT(Run({"FIELDEXPIRE", "d:de", "1", "lang"}), RespElementsAre(IntArg(1)));
  AdvanceTime(2000);
  Run({"HSET", "d:de", "body", "nichts"});
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "@body:(lauf)", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, FieldExpiryIndexBuiltAfterTtl) {
  Run({"HSETEX", "d:1", "1", "title", "hello"});
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  WaitForIndexReady("idx");
  AdvanceTime(2000);
  Run({"HSET", "d:1", "title", "world"});
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, FieldExpirySynUpdateDropsExpiredTerm) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  Run({"HSET", "d:1", "keep", "x"});
  Run({"HSETEX", "d:1", "1", "title", "hello"});
  AdvanceTime(2000);

  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g", "hello", "hi"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hi", "NOCONTENT"}), kNoResults);
}

// The kept values release their memory once the documents are gone.
TEST_F(SearchFamilyTest, FieldExpiryValuesReleaseMemory) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "NOSTEM"}),
            "OK");
  auto add_and_delete = [&](bool with_ttl) {
    constexpr int kNumDocs = 500;
    for (int i = 0; i < kNumDocs; i++) {
      if (with_ttl)
        Run({"HSETEX", absl::StrCat("d:", i), "100", "title", "hello"});
      else
        Run({"HSET", absl::StrCat("d:", i), "title", "hello"});
    }
    for (int i = 0; i < kNumDocs; i++)
      Run({"DEL", absl::StrCat("d:", i)});
    return GetMetrics().search_stats.used_memory;
  };

  size_t without_ttl = add_and_delete(false);
  EXPECT_EQ(add_and_delete(true), without_ttl);
}

TEST_F(SearchFamilyTest, FtAlterKeepsSynonyms) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g1", "car", "automobile"}), "OK");
  EXPECT_THAT(Run({"HSET", "d:1", "title", "car"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "d:2", "title", "automobile"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "car", "NOCONTENT"}), AreNoContentDocIds("d:1", "d:2"));

  EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", "extra", "TEXT"}), "OK");
  WaitForIndexReady("idx");

  EXPECT_THAT(Run({"FT.SYNDUMP", "idx"}),
              IsUnordArray("car", IsArray("g1"), "automobile", IsArray("g1")));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "car", "NOCONTENT"}), AreNoContentDocIds("d:1", "d:2"));
  EXPECT_THAT(Run({"HSET", "d:3", "title", "automobile"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "car", "NOCONTENT"}),
              AreNoContentDocIds("d:1", "d:2", "d:3"));

  // The copied groups stay the live state of the index: a later update is seen by indexing.
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g1", "vehicle"}), "OK");
  EXPECT_THAT(Run({"HSET", "d:4", "title", "vehicle"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "car", "NOCONTENT"}),
              AreNoContentDocIds("d:1", "d:2", "d:3", "d:4"));
  EXPECT_THAT(Run({"FT.SYNDUMP", "idx"}), IsUnordArray("car", IsArray("g1"), "automobile",
                                                       IsArray("g1"), "vehicle", IsArray("g1")));
}

// A second FT.ALTER stops the rebuild of the first one wherever it is; the final index must be
// complete and keep the synonyms whatever the interleaving.
TEST_F(SearchFamilyTest, FtAlterWhileBuilding) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g1", "car", "automobile"}), "OK");
  for (int i = 0; i < 500; i++)
    EXPECT_THAT(Run({"HSET", absl::StrCat("d:", i), "title", i % 2 ? "car" : "automobile"}),
                IntArg(1));

  EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", "extra", "TEXT"}), "OK");
  EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", "more", "TEXT"}), "OK");
  WaitForIndexReady("idx");

  for (string_view query : {"car", "automobile", "@extra:x | car"})
    EXPECT_THAT(Run({"FT.SEARCH", "idx", query, "LIMIT", "0", "0"}), RespElementsAre(IntArg(500)))
        << query;
  EXPECT_THAT(Run({"FT.SYNDUMP", "idx"}),
              IsUnordArray("car", IsArray("g1"), "automobile", IsArray("g1")));
}

// FT.SYNUPDATE must rebuild every document containing the term, including documents stemmed by
// a per-document LANGUAGE_FIELD stemmer whose stem differs from the index default stem.
TEST_F(SearchFamilyTest, SynonymRebuildFindsPerDocStemmedDocs) {
  EXPECT_EQ(Run({"FT.CREATE", "lf_idx", "ON", "HASH", "LANGUAGE", "english", "LANGUAGE_FIELD",
                 "lang", "SCHEMA", "body", "TEXT", "lang", "TEXT", "NOSTEM"}),
            "OK");
  // English stems "running" to "run"; the German stemmer leaves it unchanged.
  EXPECT_THAT(Run({"HSET", "d:de", "body", "running", "lang", "german"}), IntArg(2));
  EXPECT_EQ(Run({"FT.SYNUPDATE", "lf_idx", "g1", "running", "sprint"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "sprint", "NOCONTENT"}), AreNoContentDocIds("d:de"));
  EXPECT_THAT(Run({"DEL", "d:de"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "sprint", "NOCONTENT"}), kNoResults);
}

// Synonym group sentinels are internal tokens: affix and phrase queries must never match them.
TEST_F(SearchFamilyTest, SynonymSentinelNotMatchedByQueries) {
  for (bool with_trie : {false, true}) {
    vector<string> create{"FT.CREATE", "sidx", "ON",     "HASH",  "PREFIX",
                          "1",         "d:",   "SCHEMA", "title", "TEXT"};
    if (with_trie)
      create.push_back("WITHSUFFIXTRIE");
    EXPECT_EQ(Run(absl::MakeSpan(create)), "OK");
    EXPECT_EQ(Run({"FT.SYNUPDATE", "sidx", "syn1", "hello", "hi"}), "OK");
    EXPECT_THAT(Run({"HSET", "d:1", "title", "hello"}), IntArg(1));

    // An escaped leading space reaches the dictionary walks and phrase lookups directly.
    for (string_view query : {"*n1", "*yn*", "w'*n1'", "\\ syn*", "\\ *", "\"\\ syn1\""})
      EXPECT_THAT(Run({"FT.SEARCH", "sidx", query, "NOCONTENT"}), kNoResults) << query;
    EXPECT_THAT(Run({"FT.SEARCH", "sidx", "hi", "NOCONTENT"}), AreNoContentDocIds("d:1"));

    EXPECT_EQ(Run({"FT.DROPINDEX", "sidx"}), "OK");
    EXPECT_THAT(Run({"DEL", "d:1"}), IntArg(1));
  }

  // Not even a custom stopword that starts with a space lets such a phrase match.
  EXPECT_EQ(Run({"FT.CREATE", "widx", "ON", "HASH", "PREFIX", "1", "w:", "STOPWORDS", "1", " syn1",
                 "SCHEMA", "title", "TEXT"}),
            "OK");
  EXPECT_THAT(Run({"HSET", "w:1", "title", "hello"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "widx", "\"\\ syn1 hello\"", "NOCONTENT"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "widx", "\"hello\"", "NOCONTENT"}), AreNoContentDocIds("w:1"));
}

TEST_F(SearchFamilyTest, SearchSortByOptionNonSortableFieldJson) {
  Run({"JSON.SET", "json1", "$", R"({"text":"2"})"});
  Run({"JSON.SET", "json2", "$", R"({"text":"1"})"});

  auto resp = Run({"FT.CREATE", "index", "ON", "JSON", "SCHEMA", "$.text", "AS", "text", "TEXT"});
  EXPECT_EQ(resp, "OK");
  WaitForIndexReady("index");

  auto expect_expr = [](std::string_view text_field) {
    return IsArray(2, "json2", IsMap(text_field, "1", "$", R"({"text":"1"})"), "json1",
                   IsMap(text_field, "2", "$", R"({"text":"2"})"));
  };

  resp = Run({"FT.SEARCH", "index", "*", "SORTBY", "text"});
  EXPECT_THAT(resp, expect_expr("text"sv));
}

TEST_F(SearchFamilyTest, SearchNonNullFields) {
  // Basic schema with text, tag, and numeric fields
  EXPECT_EQ(Run({"ft.create", "i1", "schema", "title", "text", "tags", "tag", "score", "numeric",
                 "sortable"}),
            "OK");

  EXPECT_EQ(Run({"ft.create", "i2", "on", "json", "schema", "$.title", "as", "title", "text",
                 "$.meta.tags", "as", "tags", "tag", "$.meta.score", "as", "score", "numeric"}),
            "OK");

  EXPECT_EQ(Run({"ft.create", "text_idx", "ON", "HASH", "PREFIX", "1", "text:", "SCHEMA", "content",
                 "TEXT"}),
            "OK");

  EXPECT_EQ(Run({"ft.create", "tag_idx", "ON", "HASH", "PREFIX", "1", "tag:", "SCHEMA",
                 "categories", "TAG", "SEPARATOR", ","}),
            "OK");

  EXPECT_EQ(Run({"ft.create", "num_idx", "ON", "HASH", "PREFIX", "1", "num:", "SCHEMA", "price",
                 "NUMERIC", "SORTABLE"}),
            "OK");

  Run({"hset", "d:1", "title", "Document with title and tags", "tags", "tag1,tag2"});
  Run({"hset", "d:2", "title", "Document with title and score", "score", "75"});
  Run({"hset", "d:3", "title", "Document with all fields", "tags", "tag2,tag3", "score", "100"});
  Run({"hset", "d:4", "tags", "Document with only tags", "score", "50"});

  // Testing non-null field searches with @field:* syntax
  EXPECT_THAT(Run({"ft.search", "i1", "@title:*"}), AreDocIds("d:1", "d:2", "d:3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@tags:*"}), AreDocIds("d:1", "d:3", "d:4"));
  EXPECT_THAT(Run({"ft.search", "i1", "@score:*"}), AreDocIds("d:2", "d:3", "d:4"));

  // Testing combinations of non-null field searches
  EXPECT_THAT(Run({"ft.search", "i1", "@title:* @tags:*"}), AreDocIds("d:1", "d:3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@title:* @score:*"}), AreDocIds("d:2", "d:3"));
  EXPECT_THAT(Run({"ft.search", "i1", "@tags:* @score:*"}), AreDocIds("d:3", "d:4"));
  EXPECT_THAT(Run({"ft.search", "i1", "@title:* @tags:* @score:*"}), AreDocIds("d:3"));

  // Testing non-null field searches with sorting
  auto result = Run({"ft.search", "i1", "@score:*", "SORTBY", "score", "DESC"});
  ASSERT_EQ(result.GetVec().size(), 7);
  EXPECT_EQ(result.GetVec()[1].GetString(), "d:3");  // Highest score (100) first
  EXPECT_EQ(result.GetVec()[3].GetString(), "d:2");  // Middle score (75)
  EXPECT_EQ(result.GetVec()[5].GetString(), "d:4");  // Lowest score (50) last

  // Testing non-null field searches with JSON
  Run({"json.set", "j:1", ".",
       R"({"title": "JSON document", "meta": {"tags": ["tag1", "tag2"]}})"});
  Run({"json.set", "j:2", ".", R"({"meta": {"score": 100}})"});
  Run({"json.set", "j:3", ".",
       R"({"title": "Full JSON", "meta": {"tags": ["tag3"], "score": 80}})"});

  EXPECT_THAT(Run({"ft.search", "i2", "@title:*"}), AreDocIds("j:1", "j:3"));
  EXPECT_THAT(Run({"ft.search", "i2", "@tags:*"}), AreDocIds("j:1", "j:3"));
  EXPECT_THAT(Run({"ft.search", "i2", "@score:*"}), AreDocIds("j:2", "j:3"));
  EXPECT_THAT(Run({"ft.search", "i2", "@title:* @tags:* @score:*"}), AreDocIds("j:3"));

  // Testing text indices with star query
  Run({"hset", "text:1", "content", "apple banana"});
  Run({"hset", "text:2", "content", "cherry date"});
  Run({"hset", "text:3", "content", "elephant fig"});

  EXPECT_THAT(Run({"ft.search", "text_idx", "*"}), AreDocIds("text:1", "text:2", "text:3"));

  // Testing tag indices with star query
  Run({"hset", "tag:1", "categories", "fruit,food"});
  Run({"hset", "tag:2", "categories", "drink,beverage"});
  Run({"hset", "tag:3", "categories", "tech,gadget"});

  EXPECT_THAT(Run({"ft.search", "tag_idx", "*"}), AreDocIds("tag:1", "tag:2", "tag:3"));

  // Testing numeric indices with star query
  Run({"hset", "num:1", "price", "10.5"});
  Run({"hset", "num:2", "price", "20.75"});
  Run({"hset", "num:3", "price", "30.99"});

  EXPECT_THAT(Run({"ft.search", "num_idx", "*"}), AreDocIds("num:1", "num:2", "num:3"));

  // Testing vector indices with star query
  string vector1 = R"(\x00\x00\x80\x3f\x00\x00\x00\x00\x00\x00\x00\x00)";  // [1,0,0]
  string vector2 = R"(\x00\x00\x00\x00\x00\x00\x80\x3f\x00\x00\x00\x00)";  // [0,1,0]
  string vector3 = R"(\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x80\x3f)";  // [0,0,1]

  Run({"hset", "vec:1", "embedding", vector1});
  Run({"hset", "vec:2", "embedding", vector2});
  Run({"hset", "vec:3", "embedding", vector3});

  // Testing star query with result limit
  auto limit_result = Run({"ft.search", "text_idx", "*", "LIMIT", "0", "2"});

  // No sorting, so results returned are in random order (implementation-dependent).
  EXPECT_THAT(limit_result, RespElementsAre(IntArg(3), _, _, _, _));

  // Testing star query with sorting
  auto price_desc_result = Run({"ft.search", "num_idx", "*", "SORTBY", "price", "DESC"});
  ASSERT_EQ(price_desc_result.GetVec().size(), 7);
  EXPECT_EQ(price_desc_result.GetVec()[1].GetString(), "num:3");  // Most expensive item first
  EXPECT_EQ(price_desc_result.GetVec()[3].GetString(), "num:2");
  EXPECT_EQ(price_desc_result.GetVec()[5].GetString(), "num:1");  // Cheapest item last

  auto price_asc_result = Run({"ft.search", "num_idx", "*", "SORTBY", "price", "ASC"});
  ASSERT_EQ(price_asc_result.GetVec().size(), 7);
  EXPECT_EQ(price_asc_result.GetVec()[1].GetString(), "num:1");  // Cheapest item first
  EXPECT_EQ(price_asc_result.GetVec()[3].GetString(), "num:2");
  EXPECT_EQ(price_asc_result.GetVec()[5].GetString(), "num:3");  // Most expensive item last
}

TEST_F(SearchFamilyTest, SortIndexBasicOperations) {
  // Create an index with a numeric field and a text field, both SORTABLE
  EXPECT_EQ(Run({"ft.create", "sort_idx", "SCHEMA", "num_field", "NUMERIC", "SORTABLE", "str_field",
                 "TEXT", "SORTABLE"}),
            "OK");

  // Add documents with different field values - only with both fields for test simplification
  Run({"hset", "doc:1", "num_field", "10", "str_field", "apple"});
  Run({"hset", "doc:2", "num_field", "20", "str_field", "banana"});
  Run({"hset", "doc:3", "num_field", "5", "str_field", "cherry"});
  Run({"hset", "doc:4", "num_field", "15", "str_field", "date"});

  // Test search with star (* - all documents)
  EXPECT_THAT(Run({"ft.search", "sort_idx", "*"}), AreDocIds("doc:1", "doc:2", "doc:3", "doc:4"));

  // Test search by field presence
  EXPECT_THAT(Run({"ft.search", "sort_idx", "@num_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:3", "doc:4"));
  EXPECT_THAT(Run({"ft.search", "sort_idx", "@str_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:3", "doc:4"));

  // Test sorting by numeric field (ascending)
  auto num_asc_result = Run({"ft.search", "sort_idx", "*", "SORTBY", "num_field", "ASC"});

  // Check the overall order, not specific indices
  ASSERT_GE(num_asc_result.GetVec().size(), 9);  // 4 documents * 2 + 1

  // Collect document IDs in the order they appear in the result
  std::vector<std::string> sorted_ids;
  for (size_t i = 1; i < num_asc_result.GetVec().size(); i += 2) {
    sorted_ids.push_back(num_asc_result.GetVec()[i].GetString());
  }

  // Verify that the numeric field sorting order is correct
  ASSERT_EQ(sorted_ids.size(), 4);
  EXPECT_EQ(sorted_ids[0], "doc:3");  // 5
  EXPECT_EQ(sorted_ids[1], "doc:1");  // 10
  EXPECT_EQ(sorted_ids[2], "doc:4");  // 15
  EXPECT_EQ(sorted_ids[3], "doc:2");  // 20

  // Sorting by text field (descending)
  auto str_desc_result = Run({"ft.search", "sort_idx", "*", "SORTBY", "str_field", "DESC"});

  // Check the overall order of text sorting
  sorted_ids.clear();
  for (size_t i = 1; i < str_desc_result.GetVec().size(); i += 2) {
    sorted_ids.push_back(str_desc_result.GetVec()[i].GetString());
  }

  ASSERT_EQ(sorted_ids.size(), 4);
  EXPECT_EQ(sorted_ids[0], "doc:4");  // date
  EXPECT_EQ(sorted_ids[1], "doc:3");  // cherry
  EXPECT_EQ(sorted_ids[2], "doc:2");  // banana
  EXPECT_EQ(sorted_ids[3], "doc:1");  // apple

  // Update a document
  Run({"hset", "doc:3", "num_field", "30"});  // 5 -> 30

  // Check the updated sorting
  auto updated_result = Run({"ft.search", "sort_idx", "*", "SORTBY", "num_field", "ASC"});
  sorted_ids.clear();
  for (size_t i = 1; i < updated_result.GetVec().size(); i += 2) {
    sorted_ids.push_back(updated_result.GetVec()[i].GetString());
  }

  ASSERT_EQ(sorted_ids.size(), 4);
  EXPECT_EQ(sorted_ids[0], "doc:1");  // 10
  EXPECT_EQ(sorted_ids[1], "doc:4");  // 15
  EXPECT_EQ(sorted_ids[2], "doc:2");  // 20
  EXPECT_EQ(sorted_ids[3], "doc:3");  // 30

  // Test document deletion
  Run({"del", "doc:2"});
  auto after_delete_result = Run({"ft.search", "sort_idx", "*"});
  EXPECT_THAT(after_delete_result, AreDocIds("doc:1", "doc:3", "doc:4"));
}

// Separate test for documents with missing fields during sorting
TEST_F(SearchFamilyTest, SortIndexWithNullFields) {
  EXPECT_EQ(Run({"ft.create", "null_sort_idx", "SCHEMA", "num_field", "NUMERIC", "SORTABLE"}),
            "OK");

  // Documents with and without numeric field
  Run({"hset", "doc:1", "num_field", "10"});
  Run({"hset", "doc:2", "num_field", "20"});
  Run({"hset", "doc:3", "other_field", "value"});  // no numeric field

  // Verify that all documents are indexed
  EXPECT_THAT(Run({"ft.search", "null_sort_idx", "*"}), AreDocIds("doc:1", "doc:2", "doc:3"));

  // Verify that only documents with numeric field are found by @num_field:* query
  EXPECT_THAT(Run({"ft.search", "null_sort_idx", "@num_field:*"}), AreDocIds("doc:1", "doc:2"));

  // When sorting, documents without the field should be at the end (but exact order may vary)
  auto sort_result = Run({"ft.search", "null_sort_idx", "*", "SORTBY", "num_field", "ASC"});

  // Collect results
  std::vector<std::string> sorted_ids;
  for (size_t i = 1; i < sort_result.GetVec().size(); i += 2) {
    sorted_ids.push_back(sort_result.GetVec()[i].GetString());
  }

  // Verify that documents with numeric fields are in the correct order,
  // and the document without a numeric field is either at the end or not included (depends on
  // implementation)
  ASSERT_GE(sorted_ids.size(), 2);

  // Check only documents with known field values
  auto doc1_pos = std::find(sorted_ids.begin(), sorted_ids.end(), "doc:1");
  auto doc2_pos = std::find(sorted_ids.begin(), sorted_ids.end(), "doc:2");

  ASSERT_NE(doc1_pos, sorted_ids.end());
  ASSERT_NE(doc2_pos, sorted_ids.end());

  // doc:1 (10) should be before doc:2 (20) in ascending sort
  EXPECT_LT(std::distance(sorted_ids.begin(), doc1_pos),
            std::distance(sorted_ids.begin(), doc2_pos));
}

TEST_F(SearchFamilyTest, VectorIndexOperations) {
  // Create an index with a vector field
  EXPECT_EQ(Run({"ft.create", "vector_idx", "SCHEMA", "vec", "VECTOR", "FLAT", "6", "TYPE",
                 "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2", "name", "TEXT"}),
            "OK");

  // Function to convert float vectors to binary representation
  auto FloatsToBytes = [](const std::vector<float>& floats) -> std::string {
    return std::string(reinterpret_cast<const char*>(floats.data()), floats.size() * sizeof(float));
  };

  // Prepare vector data in binary format
  std::string vec1 = FloatsToBytes({1.0f, 0.0f, 0.0f});
  std::string vec2 = FloatsToBytes({0.0f, 1.0f, 0.0f});
  std::string vec3 = FloatsToBytes({0.0f, 0.0f, 1.0f});
  std::string vec4 = FloatsToBytes({0.5f, 0.5f, 0.0f});
  std::string vec5 = FloatsToBytes({0.3f, 0.3f, 0.3f});

  // Add documents with vector data in binary format
  Run({"hset", "vec:1", "vec", vec1, "name", "vector1"});
  Run({"hset", "vec:2", "vec", vec2, "name", "vector2"});
  Run({"hset", "vec:3", "vec", vec3, "name", "vector3"});
  Run({"hset", "vec:4", "vec", vec4, "name", "vector4"});
  Run({"hset", "vec:5", "vec", vec5, "name", "vector5"});

  // Basic star search
  auto star_search = Run({"ft.search", "vector_idx", "*"});
  EXPECT_THAT(star_search, AreDocIds("vec:1", "vec:2", "vec:3", "vec:4", "vec:5"));

  // Search by vector field presence
  auto vec_field_search = Run({"ft.search", "vector_idx", "@vec:*"});
  EXPECT_THAT(vec_field_search, AreDocIds("vec:1", "vec:2", "vec:3", "vec:4", "vec:5"));
}

// Test to verify that @field:* syntax works with sortable fields
TEST_F(SearchFamilyTest, SortIndexGetAllResults) {
  // Create an index with a numeric field that is SORTABLE but not indexed as a regular field
  EXPECT_EQ(Run({"ft.create", "sort_only_idx", "SCHEMA", "sort_field", "NUMERIC", "SORTABLE"}),
            "OK");

  // Add documents with and without the sortable field
  Run({"hset", "doc:1", "sort_field", "10", "other_field", "value1"});
  Run({"hset", "doc:2", "sort_field", "20", "other_field", "value2"});
  Run({"hset", "doc:3", "sort_field", "30", "other_field", "value3"});
  Run({"hset", "doc:4", "other_field", "value4"});  // no sort_field
  Run({"hset", "doc:5", "other_field", "value5"});  // no sort_field

  // Test that all documents are indexed
  EXPECT_THAT(Run({"ft.search", "sort_only_idx", "*"}),
              AreDocIds("doc:1", "doc:2", "doc:3", "doc:4", "doc:5"));

  // Test that @field:* search works for sortable field
  // This should only return documents that have the sort_field
  EXPECT_THAT(Run({"ft.search", "sort_only_idx", "@sort_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:3"));

  // Test sorting with @field:* query
  auto sort_result =
      Run({"ft.search", "sort_only_idx", "@sort_field:*", "SORTBY", "sort_field", "DESC"});

  // Collect document IDs in order
  std::vector<std::string> sorted_ids;
  for (size_t i = 1; i < sort_result.GetVec().size(); i += 2) {
    sorted_ids.push_back(sort_result.GetVec()[i].GetString());
  }

  // Verify correct order
  ASSERT_EQ(sorted_ids.size(), 3);
  EXPECT_EQ(sorted_ids[0], "doc:3");  // 30
  EXPECT_EQ(sorted_ids[1], "doc:2");  // 20
  EXPECT_EQ(sorted_ids[2], "doc:1");  // 10
}

TEST_F(SearchFamilyTest, JsonWithNullFields) {
  // Create indices for text, tag, and numeric fields (non-sortable)
  EXPECT_EQ(Run({"FT.CREATE", "idx:regular", "ON", "JSON", "SCHEMA", "$.text_field", "AS",
                 "text_field", "TEXT", "$.tag_field", "AS", "tag_field", "TAG", "$.num_field", "AS",
                 "num_field", "NUMERIC"}),
            "OK");

  // Create indices for text, tag, and numeric fields (sortable)
  EXPECT_EQ(Run({"FT.CREATE",    "idx:sortable", "ON",         "JSON",    "SCHEMA",
                 "$.text_field", "AS",           "text_field", "TEXT",    "SORTABLE",
                 "$.tag_field",  "AS",           "tag_field",  "TAG",     "SORTABLE",
                 "$.num_field",  "AS",           "num_field",  "NUMERIC", "SORTABLE"}),
            "OK");

  // Create JSON documents with null values in different field types
  Run({"JSON.SET", "doc:1", ".",
       R"({"text_field": "sample text", "tag_field": "tag1,tag2", "num_field": 100})"});
  Run({"JSON.SET", "doc:2", ".", R"({"text_field": null, "tag_field": "tag3", "num_field": 200})"});
  Run({"JSON.SET", "doc:3", ".",
       R"({"text_field": "another text", "tag_field": null, "num_field": 300})"});
  Run({"JSON.SET", "doc:4", ".",
       R"({"text_field": "more text", "tag_field": "tag4,tag5", "num_field": null})"});
  Run({"JSON.SET", "doc:5", ".", R"({"text_field": null, "tag_field": null, "num_field": null})"});
  Run({"JSON.SET", "doc:6", ".", R"({"other_field": "not indexed field"})"});

  // Test @field:* searches on non-sortable index
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@text_field:*"}),
              AreDocIds("doc:1", "doc:3", "doc:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@tag_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@num_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:3"));

  // Test @field:* searches on sortable index
  EXPECT_THAT(Run({"FT.SEARCH", "idx:sortable", "@text_field:*"}),
              AreDocIds("doc:1", "doc:3", "doc:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:sortable", "@tag_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:sortable", "@num_field:*"}),
              AreDocIds("doc:1", "doc:2", "doc:3"));

  // Test search for documents with non-null values for all fields
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@text_field:* @tag_field:* @num_field:*"}),
              AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:sortable", "@text_field:* @tag_field:* @num_field:*"}),
              AreDocIds("doc:1"));

  // Test combined queries
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@text_field:* @tag_field:*"}),
              AreDocIds("doc:1", "doc:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@text_field:* @num_field:*"}),
              AreDocIds("doc:1", "doc:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx:regular", "@tag_field:* @num_field:*"}),
              AreDocIds("doc:1", "doc:2"));
}

TEST_F(SearchFamilyTest, TestHsetDeleteDocumentHnswSchemaCrash) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "SCHEMA", "n", "NUMERIC", "v", "VECTOR", "HNSW", "8", "TYPE",
                 "FLOAT16", "DIM", "4", "DISTANCE_METRIC", "L2", "M", "65536"}),
            "OK");

  auto res = Run({"HSET", "doc", "n", "0"});
  EXPECT_EQ(res, 1);

  res = Run({"DEL", "doc"});
  EXPECT_EQ(res, 1);
}

TEST_F(SearchFamilyTest, RenameDocumentBetweenIndices) {
  absl::FlagSaver fs;

  SetTestFlag("cluster_mode", "emulated");
  ResetService();

  EXPECT_EQ(Run({"ft.create", "idx1", "prefix", "1", "idx1", "filter", "@index==\"yes\"", "schema",
                 "t", "text"}),
            "OK");
  EXPECT_EQ(Run({"ft.create", "idx2", "prefix", "1", "idx2", "filter", "@index==\"yes\"", "schema",
                 "t", "text"}),
            "OK");

  Run({"hset", "idx1:{doc}1", "t", "foo1", "index", "yes"});

  EXPECT_EQ(Run({"rename", "idx1:{doc}1", "idx2:{doc}1"}), "OK");
  EXPECT_EQ(Run({"rename", "idx2:{doc}1", "idx1:{doc}1"}), "OK");
}

TEST_F(SearchFamilyTest, JsonSetIndexesBug) {
  auto resp = Run(
      {"FT.CREATE", "index", "ON", "json", "SCHEMA", "$.text", "AS", "text", "TEXT", "SORTABLE"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"JSON.SET", "j1", "$", R"({"text":"some text"})"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"JSON.SET", "j1", "$", R"({"asd}"})"});
  EXPECT_THAT(resp, ErrArg("ERR failed to parse JSON"));

  resp = Run({"FT.AGGREGATE", "index", "*", "GROUPBY", "1", "@text"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("text", "some text")));
}

TEST_F(SearchFamilyTest, SearchReindexWriteSearchRace) {
  const std::string kIndexName = "myRaceIdx";
  const int kWriterOps = 200;
  const int kSearcherOps = 200;
  const int kReindexerOps = 200;

  auto writer_fiber = pp_->at(0)->LaunchFiber([&] {
    for (int i = 1; i <= kWriterOps; ++i) {
      std::string doc_key = absl::StrCat("doc:", i);
      std::string content = absl::StrCat("text data item ", i, " for race condition test");
      std::string tags_val = absl::StrCat("tagA,tagB,", (i % 10));
      std::string numeric_field_val = std::to_string(i);
      Run({"hset", doc_key, "content", content, "tags", tags_val, "numeric_field",
           numeric_field_val});
    }
  });

  auto searcher_fiber = pp_->at(1)->LaunchFiber([&] {
    for (int i = 1; i <= kSearcherOps; ++i) {
      int random_val_content = 1 + (i % kWriterOps);
      std::string query_content = absl::StrCat("@content:item", random_val_content);
      Run({"ft.search", kIndexName, query_content});
    }
  });

  auto reindexer_fiber = pp_->at(2)->LaunchFiber([&] {
    for (int i = 1; i <= kReindexerOps; ++i) {
      Run({"ft.create", kIndexName, "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "content",
           "TEXT", "SORTABLE", "tags", "TAG", "SORTABLE", "numeric_field", "NUMERIC", "SORTABLE"});
      Run({"ft.dropindex", kIndexName});
    }
  });

  // Join fibers
  writer_fiber.Join();
  searcher_fiber.Join();
  reindexer_fiber.Join();

  ASSERT_FALSE(service_->IsShardSetLocked());
}

TEST_F(SearchFamilyTest, IgnoredOptionsInFtCreate) {
  // Supported text params (WITHSUFFIXTRIE/NOSTEM/WEIGHT) must precede flags and ignored options.
  auto resp =
      Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "WITHSUFFIXTRIE", "NOSTEM",
           "WEIGHT", "2", "SORTABLE", "UNF", "INDEXMISSING", "INDEXEMPTY", "PHONETIC", "dm:en"});

  // Check that the response is OK, indicating the index was created successfully
  EXPECT_THAT(resp, "OK");

  Run({"HSET", "doc:1", "title", "Test Document"});

  // Verify that the index was created correctly
  resp = Run({"FT.SEARCH", "idx", "*"});
  EXPECT_THAT(resp, AreDocIds("doc:1"));
}

// Covers the rules documented on ParseFieldOptions; lower-case option words here name fields.
TEST_F(SearchFamilyTest, SchemaOptionOrders) {
  ASSERT_EQ(Run("FT.CREATE i ON HASH SCHEMA a TEXT UNF SORTABLE INDEXEMPTY INDEXMISSING NOSTEM "
                "weight NUMERIC INDEXEMPTY SORTABLE b TEXT INDEXEMPTY nostem WITHSUFFIXTRIE "
                "NOINDEX SORTABLE WEIGHT 2 phonetic dm:en nostem TAG INDEXEMPTY CASESENSITIVE "
                "PHONETIC x SORTABLE separator TEXT unf TEXT indexmissing TEXT indexempty TEXT "
                "phonetic TEXT"),
            "OK");
  EXPECT_THAT(
      Run({"FT.INFO", "i"}),
      IsArray(_, _, _, _, _, _, "attributes",
              IsArray(IsArray("identifier", "a", "attribute", "a", "type", "TEXT", "WEIGHT", "1",
                              "SORTABLE", "UNF", "NOSTEM", "INDEXEMPTY", "INDEXMISSING"),
                      IsArray("identifier", "weight", "attribute", "weight", "type", "NUMERIC",
                              "blocksize", IntArg(10000), "SORTABLE", "UNF"),
                      IsArray("identifier", "b", "attribute", "b", "type", "TEXT", "WEIGHT", "2",
                              "SORTABLE", "NOSTEM", "NOINDEX", "WITHSUFFIXTRIE", "INDEXEMPTY"),
                      IsArray("identifier", "nostem", "attribute", "nostem", "type", "TAG",
                              "SEPARATOR", ",", "CASESENSITIVE", "SORTABLE", "UNF", "INDEXEMPTY"),
                      _, _, _, _, _),
              _, _, _, _, _, _));
  auto stored = pp_->at(0)->Await([] {
    return EngineShard::tlocal()->search_indices()->GetIndex("i")->GetInfo().BuildRestoreCommand();
  });
  EXPECT_THAT(stored, HasSubstr("NOSTEM INDEXEMPTY INDEXMISSING SORTABLE UNF weight"));

  auto create = [&](string_view schema) {
    return Run(absl::StrCat("FT.CREATE f ON HASH SCHEMA ", schema));
  };
  EXPECT_THAT(create("a\r\nb"), ErrArg("Field `a  b` does not have a type"));
  EXPECT_THAT(create("a\nb TEXT INDEXMISSING NOINDEX"),
              ErrArg("both `NOINDEX` and `INDEXMISSING` `a b`"));
  EXPECT_THAT(create("a TEXT UNf"), ErrArg("Field `UNf` does not have a type"));
  EXPECT_THAT(create("a TEXT PHONETIC"), ErrArg("Field `PHONETIC` does not have a type"));
  EXPECT_THAT(create("a TAG phonetic dm:en"), ErrArg("Field type dm:en is not supported"));
  EXPECT_THAT(create("a TEXT SORTABLE WEIGHT -1"), ErrArg("Field type -1 is not supported"));
}

// Every schema that FT.CREATE accepts reads back unchanged from the definition stored for it.
TEST_F(SearchFamilyTest, EveryAcceptedSchemaRestores) {
  const vector<string> options = {
      "SORTABLE", "NOINDEX",        "UNF",      "INDEXMISSING",   "INDEXEMPTY",
      "NOSTEM",   "WITHSUFFIXTRIE", "WEIGHT 2", "PHONETIC dm:en", "SEPARATOR ;"};
  vector<string> sequences = {""};
  for (const string& first : options) {
    sequences.push_back(" " + first);
    for (const string& second : options)
      sequences.push_back(absl::StrCat(" ", first, " ", second));
  }
  for (string_view type : {"TEXT", "TAG", "NUMERIC"}) {
    for (const string& sequence : sequences) {
      for (string_view name : {"UNF", "unf", "SORTABLE", "INDEXMISSING", "indexempty", "WEIGHT",
                               "PHONETIC", "NOSTEM", "SEPARATOR", "AS", "TEXT"}) {
        const string cmd =
            absl::StrCat("FT.CREATE a ON HASH SCHEMA t ", type, sequence, " ", name, " TEXT");
        if (Run(cmd) != "OK")
          continue;

        const string before = testing::PrintToString(Run({"FT.INFO", "a"}).GetVec()[7]);
        const string restore = pp_->at(0)->Await([] {
          auto* indices = EngineShard::tlocal()->search_indices();
          return indices->GetIndex("a")->GetInfo().BuildRestoreCommand();
        });
        Run({"FT.DROPINDEX", "a"});
        ASSERT_EQ(Run(absl::StrCat("FT.CREATE a ", restore)), "OK") << cmd;
        EXPECT_EQ(testing::PrintToString(Run({"FT.INFO", "a"}).GetVec()[7]), before) << cmd;
        Run({"FT.DROPINDEX", "a"});
      }
    }
  }
}

// FT.INFO: a non-default language, CR/LF names as bulk strings, shortest doubles, UNF on JSON.
TEST_F(SearchFamilyTest, FtInfoRendering) {
  ASSERT_EQ(Run({"FT.CREATE", "a\r\nb", "ON", "JSON", "LANGUAGE", "german", "LANGUAGE_FIELD",
                 "l\nm", "SCHEMA", "$.t", "AS", "p\nq", "TEXT", "WEIGHT", "0.0000004", "SORTABLE"}),
            "OK");
  EXPECT_THAT(
      Run({"FT.INFO", "a\r\nb"}),
      IsArray("index_name", "a\r\nb", "index_definition",
              IsArray("key_type", "JSON", "prefixes", RespArray(IsEmpty()), "default_language",
                      "german", "language_field", "l\nm", "default_score", 1),
              "index_options", RespArray(IsEmpty()), "attributes",
              IsArray(IsArray("identifier", "$.t", "attribute", "p\nq", "type", "TEXT", "WEIGHT",
                              "4e-7", "SORTABLE", "UNF")),
              _, _, _, _, _, _));
}

TEST_F(SearchFamilyTest, JsonDelIndexesBug) {
  auto resp = Run(
      {"FT.CREATE", "index", "ON", "json", "SCHEMA", "$.text", "AS", "text", "TEXT", "SORTABLE"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"JSON.SET", "j1", "$", R"({"text":"some text"})"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"JSON.DEL", "j1", "$.text"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"FT.AGGREGATE", "index", "*", "GROUPBY", "1", "@text"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("text", ArgType(RespExpr::NIL))));
}

TEST_F(SearchFamilyTest, SearchStatsInfoRace) {
  auto index_ops_fiber = pp_->at(0)->LaunchFiber([&] {
    for (int i = 1; i <= 5; ++i) {
      std::string idx_name = absl::StrCat("idx", i);
      std::string prefix = absl::StrCat("prefix", i, ":");
      Run({"FT.CREATE", idx_name, "ON", "HASH", "PREFIX", "1", prefix, "SCHEMA", "f", "TEXT"});
      Run({"FT.DROPINDEX", idx_name});
    }
  });

  auto info_ops_fiber = pp_->at(1)->LaunchFiber([&] {
    for (int i = 1; i <= 10; ++i) {
      Run({"INFO"});
    }
  });

  index_ops_fiber.Join();
  info_ops_fiber.Join();

  ASSERT_FALSE(service_->IsShardSetLocked());
}

TEST_F(SearchFamilyTest, EmptyKeyBug) {
  auto resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "field", "TEXT"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"HSET", "", "field", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, AreDocIds(""));
}

TEST_F(SearchFamilyTest, SetDoesNotUpdateIndexesBug) {
  auto resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "field", "TEXT"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"HSET", "k1", "field", "value"});
  EXPECT_THAT(resp, IntArg(1));

  // Here we are changing the type of k1 from HASH to STRING.
  // This should affect the index, the hset value should not be indexed anymore.
  resp = Run({"SET", "k1", "anothervalue"});
  EXPECT_EQ(resp, "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "index", "value", "NOCONTENT"}), kNoResults);

  resp = Run({"RENAME", "k1", "anotherkey"});
  EXPECT_EQ(resp, "OK");

  /* Here we should see that the value is indexed again.
     We have checks in indexes that prove that the key was not present in the index.
     The bug was, that this check was failing for this operation because it was not removed from the
     index during the SET operation */
  resp = Run({"HSET", "k1", "field", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, AreDocIds("k1"));

  // BITOP overwrites the indexed hash the same way.
  Run({"SET", "src", "abc"});
  EXPECT_THAT(Run({"BITOP", "OR", "k1", "src"}), IntArg(3));
  EXPECT_THAT(Run({"FT.SEARCH", "index", "value", "NOCONTENT"}), kNoResults);

  Run({"DEL", "k1"});
  Run({"HSET", "k1", "field", "fresh"});
  EXPECT_THAT(Run({"FT.SEARCH", "index", "fresh"}), AreDocIds("k1"));

  // So does BF.LOADCHUNK.
  Run({"BF.RESERVE", "bf", "0.01", "100"});
  const string header = Run({"BF.SCANDUMP", "bf", "0"}).GetVec()[1].GetString();
  EXPECT_EQ(Run({"BF.LOADCHUNK", "k1", "1", header}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "index", "fresh", "NOCONTENT"}), kNoResults);

  // And RENAME from the same shard, which overwrites the value in place.
  Run({"DEL", "k1"});
  Run({"HSET", "k1", "field", "other"});
  string src = "src";
  while (Shard(src, shard_set->size()) != Shard("k1", shard_set->size()))
    src += "1";
  Run({"SET", src, "abc"});
  EXPECT_EQ(Run({"RENAME", src, "k1"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "index", "other", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, SortStoreDoesNotUpdateIndexesBug) {
  // Create an index over HASH
  auto resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "field", "TEXT"});
  EXPECT_THAT(resp, "OK");

  // Index a HASH document under k1
  resp = Run({"HSET", "k1", "field", "value"});
  EXPECT_THAT(resp, IntArg(1));

  // Prepare a source list to sort and store into k1 (overwriting k1 to LIST)
  EXPECT_THAT(Run({"RPUSH", "lst", "b", "a"}), IntArg(2));
  // SORT lst STORE k1 -> changes type of k1 from HASH to LIST
  Run({"SORT", "lst", "ALPHA", "STORE", "k1"});
  EXPECT_THAT(Run({"FT.SEARCH", "index", "value", "NOCONTENT"}), kNoResults);

  // Rename away and recreate k1 as HASH again
  EXPECT_EQ(Run({"RENAME", "k1", "anotherkey"}), "OK");
  EXPECT_THAT(Run({"HSET", "k1", "field", "value"}), IntArg(1));

  // If SORT/STORE failed to remove k1 from indexes, the re-index here should crash.
  // Successful run should contain only the new k1 document in the index.
  resp = Run({"FT.SEARCH", "index", "*"});
  EXPECT_THAT(resp, AreDocIds("k1"));
}

TEST_F(SearchFamilyTest, BlockSizeOptionFtCreate) {
  // Create an index with a block size option
  auto resp = Run({"FT.CREATE", "index", "ON", "HASH", "SCHEMA", "number1", "NUMERIC", "BLOCKSIZE",
                   "2", "number2", "NUMERIC", "BLOCKSIZE", "1024"});
  EXPECT_THAT(resp, "OK");

  // Verify that the index was created successfully
  resp = Run({"FT.INFO", "index"});
  EXPECT_THAT(resp, IsArray(_, _, _, _, _, _, "attributes",
                            IsUnordArray(IsArray("identifier", "number1", "attribute", "number1",
                                                 "type", "NUMERIC", "blocksize", IntArg(2)),
                                         IsArray("identifier", "number2", "attribute", "number2",
                                                 "type", "NUMERIC", "blocksize", IntArg(1024))),
                            "num_docs", IntArg(0), _, _, _, _));

  // Add a document to the index
  for (int i = 1; i <= 5; ++i) {
    Run({"HSET", absl::StrCat("doc:", i), "number1", std::to_string(i), "number2",
         std::to_string(i * 10)});
  }

  // Search the index
  resp = Run({"FT.SEARCH", "index", "@number1:[1 3] @number2:[10 30]", "SORTBY", "number1", "ASC"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));
}

TEST_F(SearchFamilyTest, BlockSizeZeroRejected) {
  Run({"HSET", "doc:a", "n", "7"});

  EXPECT_THAT(Run({"FT.CREATE", "idx0", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "n",
                   "NUMERIC", "BLOCKSIZE", "0"}),
              ErrArg("BLOCKSIZE"));

  EXPECT_THAT(Run({"FT.CREATE", "idx1", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "n",
                   "NUMERIC", "BLOCKSIZE", "1"}),
              "OK");
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromJoinSimple) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "num2", "NUMERIC"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "num4", "NUMERIC"});

  Run({"hset", "k1", "num1", "0", "num2", "1"});
  Run({"hset", "k2", "num1", "1", "num2", "2"});

  Run({"hset", "k3", "num3", "0", "num4", "3"});
  Run({"hset", "k4", "num3", "1", "num4", "4"});

  auto resp = Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.num2", "idx2.num3",
                   "idx2.num4", "LOAD_FROM", "idx2", "1", "idx2.num3=idx1.num1"});

  EXPECT_THAT(resp,
              IsUnordArrayWithSize(
                  IsMap("idx1.num1", "1", "idx1.num2", "2", "idx2.num3", "1", "idx2.num4", "4"),
                  IsMap("idx1.num1", "0", "idx1.num2", "1", "idx2.num3", "0", "idx2.num4", "3")));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromJoinMultipleJoins) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TAG"});
  Run({"ft.create", "idx3", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "str3", "TAG"});
  Run({"ft.create", "idx4", "ON", "HASH", "SCHEMA", "num4", "NUMERIC", "str4", "TEXT"});

  Run({"hset", "k1", "num1", "0", "str1", "value1"});
  Run({"hset", "k2", "num1", "1", "str1", "value2"});

  Run({"hset", "k3", "num2", "0", "str2", "value3"});
  Run({"hset", "k4", "num2", "1", "str2", "value4"});

  Run({"hset", "k5", "num3", "2", "str3", "value1"});
  Run({"hset", "k6", "num3", "3", "str3", "value2"});

  Run({"hset", "k7", "num4", "2", "str4", "value3"});
  Run({"hset", "k8", "num4", "3", "str4", "value4"});

  auto resp = Run({"ft.aggregate",
                   "idx1",
                   "*",
                   "LOAD",
                   "8",
                   "idx1.num1",
                   "idx1.str1",
                   "idx2.num2",
                   "idx2.str2",
                   "idx3.num3",
                   "idx3.str3",
                   "idx4.num4",
                   "idx4.str4",
                   "LOAD_FROM",
                   "idx2",
                   "1",
                   "idx2.num2=idx1.num1",
                   "LOAD_FROM",
                   "idx3",
                   "1",
                   "idx3.str3=idx1.str1",
                   "LOAD_FROM",
                   "idx4",
                   "1",
                   "idx4.str4=idx2.str2"});

  EXPECT_THAT(
      resp,
      IsUnordArrayWithSize(
          IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx2.num2", "1", "idx2.str2", "value4",
                "idx3.num3", "3", "idx3.str3", "value2", "idx4.num4", "3", "idx4.str4", "value4"),
          IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx2.num2", "0", "idx2.str2", "value3",
                "idx3.num3", "2", "idx3.str3", "value1", "idx4.num4", "2", "idx4.str4", "value3")));

  // Simple requests
  resp = Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "idx2.num2",
              "idx2.str2", "LOAD_FROM", "idx2", "1", "idx2.num2=idx1.num1"});
  EXPECT_THAT(
      resp,
      IsUnordArrayWithSize(
          IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx2.num2", "1", "idx2.str2", "value4"),
          IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx2.num2", "0", "idx2.str2", "value3")));

  resp = Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "idx3.num3",
              "idx3.str3", "LOAD_FROM", "idx3", "1", "idx3.str3=idx1.str1"});
  EXPECT_THAT(
      resp,
      IsUnordArrayWithSize(
          IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx3.num3", "3", "idx3.str3", "value2"),
          IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx3.num3", "2", "idx3.str3", "value1")));

  resp = Run({"ft.aggregate", "idx2", "*", "LOAD", "4", "idx2.num2", "idx2.str2", "idx4.num4",
              "idx4.str4", "LOAD_FROM", "idx4", "1", "idx4.str4=idx2.str2"});
  EXPECT_THAT(
      resp,
      IsUnordArrayWithSize(
          IsMap("idx2.num2", "1", "idx2.str2", "value4", "idx4.num4", "3", "idx4.str4", "value4"),
          IsMap("idx2.num2", "0", "idx2.str2", "value3", "idx4.num4", "2", "idx4.str4", "value3")));

  resp = Run({"ft.aggregate", "idx3", "*", "LOAD", "4", "idx3.num3", "idx3.str3", "idx4.num4",
              "idx4.str4", "LOAD_FROM", "idx4", "1", "idx3.num3=idx4.num4"});
  EXPECT_THAT(
      resp,
      IsUnordArrayWithSize(
          IsMap("idx3.num3", "3", "idx3.str3", "value2", "idx4.num4", "3", "idx4.str4", "value4"),
          IsMap("idx3.num3", "2", "idx3.str3", "value1", "idx4.num4", "2", "idx4.str4", "value3")));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromMultipleFields) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT", "num2",
       "NUMERIC"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TAG", "num3",
       "NUMERIC"});
  Run({"ft.create", "idx3", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "str3", "TEXT", "num4",
       "NUMERIC"});

  Run({"hset", "k1", "num1", "0", "str1", "value1", "num2", "5"});
  Run({"hset", "k2", "num1", "1", "str1", "value2", "num2", "10"});

  Run({"hset", "k3", "num2", "1", "str2", "value3", "num3", "10"});
  Run({"hset", "k4", "num2", "0", "str2", "value4", "num3", "5"});

  Run({"hset", "k5", "num3", "2", "str3", "value4", "num4", "5"});
  Run({"hset", "k6", "num3", "3", "str3", "value3", "num4", "10"});

  auto resp = Run({"ft.aggregate",
                   "idx1",
                   "*",
                   "LOAD",
                   "9",
                   "idx1.num1",
                   "idx1.str1",
                   "idx1.num2",
                   "idx2.num2",
                   "idx2.str2",
                   "idx2.num3",
                   "idx3.num3",
                   "idx3.str3",
                   "idx3.num4",
                   "LOAD_FROM",
                   "idx2",
                   "2",
                   "idx1.num1=idx2.num2",
                   "idx1.num2=idx2.num3",
                   "LOAD_FROM",
                   "idx3",
                   "3",
                   "idx1.num2=idx3.num4",
                   "idx2.num3=idx3.num4",
                   "idx2.str2=idx3.str3"});

  EXPECT_THAT(
      resp, IsUnordArrayWithSize(IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx1.num2", "10",
                                       "idx2.num2", "1", "idx2.str2", "value3", "idx2.num3", "10",
                                       "idx3.num3", "3", "idx3.str3", "value3", "idx3.num4", "10"),
                                 IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx1.num2", "5",
                                       "idx2.num2", "0", "idx2.str2", "value4", "idx2.num3", "5",
                                       "idx3.num3", "2", "idx3.str3", "value4", "idx3.num4", "5")));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromSeveralCopiesOfSameKey) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT", "num2",
       "NUMERIC"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TAG", "num3",
       "NUMERIC"});
  Run({"ft.create", "idx3", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "str3", "TEXT", "num4",
       "NUMERIC"});

  Run({"hset", "k1", "num1", "0", "str1", "value1", "num2", "5"});
  Run({"hset", "k2", "num1", "1", "str1", "value2", "num2", "10"});

  Run({"hset", "k3", "num2", "1", "str2", "value3", "num3", "10"});
  Run({"hset", "k4", "num2", "0", "str2", "value4", "num3", "5"});

  Run({"hset", "k5", "num3", "2", "str3", "value1", "num4", "15"});
  Run({"hset", "k6", "num3", "3", "str3", "value1", "num4", "20"});
  Run({"hset", "k7", "num3", "4", "str3", "value2", "num4", "25"});
  Run({"hset", "k8", "num3", "5", "str3", "value2", "num4", "30"});

  auto resp = Run({"ft.aggregate",
                   "idx1",
                   "*",
                   "LOAD",
                   "9",
                   "idx1.num1",
                   "idx1.str1",
                   "idx1.num2",
                   "idx2.num2",
                   "idx2.str2",
                   "idx2.num3",
                   "idx3.num3",
                   "idx3.str3",
                   "idx3.num4",
                   "LOAD_FROM",
                   "idx2",
                   "2",
                   "idx1.num1=idx2.num2",
                   "idx1.num2=idx2.num3",
                   "LOAD_FROM",
                   "idx3",
                   "1",  // Multiple copies of the same key
                   "idx1.str1=idx3.str3"});

  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx1.num2", "5",
                              "idx2.num2", "0", "idx2.str2", "value4", "idx2.num3", "5",
                              "idx3.num3", "2", "idx3.str3", "value1", "idx3.num4", "15"),
                        IsMap("idx1.num1", "0", "idx1.str1", "value1", "idx1.num2", "5",
                              "idx2.num2", "0", "idx2.str2", "value4", "idx2.num3", "5",
                              "idx3.num3", "3", "idx3.str3", "value1", "idx3.num4", "20"),
                        IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx1.num2", "10",
                              "idx2.num2", "1", "idx2.str2", "value3", "idx2.num3", "10",
                              "idx3.num3", "4", "idx3.str3", "value2", "idx3.num4", "25"),
                        IsMap("idx1.num1", "1", "idx1.str1", "value2", "idx1.num2", "10",
                              "idx2.num2", "1", "idx2.str2", "value3", "idx2.num3", "10",
                              "idx3.num3", "5", "idx3.str3", "value2", "idx3.num4", "30")));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromNoMatches) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TEXT"});

  Run({"hset", "k1", "num1", "0", "str1", "value1"});
  Run({"hset", "k2", "num1", "1", "str1", "value2"});

  Run({"hset", "k3", "num2", "0", "str2", "value3"});
  Run({"hset", "k4", "num2", "1", "str2", "value4"});

  auto resp =
      Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "idx2.num2",
           "idx2.str2", "LOAD_FROM", "idx2", "2", "idx2.num2=idx1.num1", "idx2.str2=idx1.str1"});

  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));  // No matches, so result should be empty
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromQueries) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TAG"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TEXT"});

  // Another case
  Run({"ft.create", "idx3", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "str3", "TAG"});
  Run({"ft.create", "idx4", "ON", "HASH", "SCHEMA", "num4", "NUMERIC", "str4", "TAG"});

  std::vector<::testing::Matcher<RespExpr>> matchers;
  for (int i = 0; i < 100; ++i) {
    // For even i str1 and str2 should match, for odd i they should not
    std::string str1 = absl::StrCat("tag", i);
    std::string str2 = i % 2 == 0 ? str1 : absl::StrCat("text", i);
    Run({"hset", absl::StrCat("k1:", i), "num1", std::to_string(i), "str1", str1});
    Run({"hset", absl::StrCat("k2:", i), "num2", std::to_string(i), "str2", str2});

    if (i % 2 == 0 && i >= 35 && i <= 57) {
      matchers.emplace_back(IsMap("idx1.num1", std::to_string(i), "idx1.str1", str1, "idx2.num2",
                                  std::to_string(i), "idx2.str2", str2));
    }
  }
  matchers.insert(matchers.begin(), IntArg(matchers.size()));

  auto resp = Run({"ft.aggregate", "idx1", "@num1:[35 57]", "LOAD", "4", "idx1.num1", "idx1.str1",
                   "idx2.num2", "idx2.str2", "LOAD_FROM", "idx2", "1", "idx2.str2=idx1.str1",
                   "QUERY", "@num2:[35 57]"});

  EXPECT_THAT(resp.GetVec(), UnorderedElementsAreArray(matchers));

  size_t num3 = 1;
  size_t num4 = 5;

  std::vector<std::string> tag_values = {"tag1", "tag2", "tag3", "tag4"};
  matchers.clear();
  for (size_t i = 0; i < 100; ++i) {
    std::string str = tag_values[i % tag_values.size()];
    const size_t num3_actual = i * 100 + num3;
    const size_t num4_actual = i * 100 + num4;

    Run({"hset", absl::StrCat("k3:", i), "num3", std::to_string(num3_actual), "str3", str});
    Run({"hset", absl::StrCat("k4:", i), "num4", std::to_string(num4_actual), "str4", str});

    if ((str == "tag1" || str == "tag4") && num3 == num4) {
      matchers.emplace_back(IsMap("idx3.num3", std::to_string(num3_actual), "idx3.str3", str,
                                  "idx4.num4", std::to_string(num4_actual), "idx4.str4", str));
    }

    num3 = (num3 + 3) % 12;
    num4 = (num4 + 7) % 12;
  }
  DCHECK(!matchers.empty());
  matchers.insert(matchers.begin(), IntArg(matchers.size()));

  resp = Run({"ft.aggregate", "idx3", "@str3:{tag1|tag4}", "LOAD", "4", "idx3.num3", "idx3.str3",
              "idx4.num4", "idx4.str4", "LOAD_FROM", "idx4", "1", "idx4.num4=idx3.num3", "QUERY",
              "@str4:{tag1|tag4}"});
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAreArray(matchers));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromSyntaxErrors) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TEXT"});
  Run({"ft.create", "idx3", "ON", "HASH", "SCHEMA", "num3", "NUMERIC", "str3", "TEXT"});

  Run({"hset", "k1", "num1", "0", "str1", "str"});
  Run({"hset", "k2", "num2", "0", "str2", "str"});
  Run({"hset", "k3", "num3", "0", "str3", "str"});

  // Test when index does not exist
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM",
                   "idx4", "1", "idx4.num2=idx1.num1"}),
              ErrArg("idx4: no such index"));

  // Test when index exists but no LOAD_FROM is specified
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM",
                   "idx3", "1", "idx3.num3=idx2.num2"}),
              ErrArg("bad arguments for LOAD_FROM: unknown index 'idx2'"));

  // Test when index exists but was specified after it was used
  EXPECT_THAT(
      Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM", "idx2",
           "1", "idx2.num2=idx3.num3", "LOAD_FROM", "idx3", "1", "idx3.str3=idx1.str1"}),
      ErrArg("bad arguments for LOAD_FROM: unknown index 'idx3'"));

  // Test when LOAD_FROM is not using fields of current index
  EXPECT_THAT(
      Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM", "idx2",
           "1", "idx2.str2=idx1.str1", "LOAD_FROM", "idx3", "1", "idx2.str2=idx1.str1"}),
      ErrArg("bad arguments for LOAD_FROM: one of the field must be from the current index 'idx3'. "
             "Got 'idx2.str2' and 'idx1.str1'"));

  // Test when both fields are from the same index
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD_FROM", "idx2", "1", "idx2.num2=idx2.str2"}),
              ErrArg("bad arguments for LOAD_FROM: fields must be from different indexes. "
                     "Got 'idx2.num2' and 'idx2.str2'"));

  // Test when field of index does not exist
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM",
                   "idx2", "1", "idx2.num2=idx1.nonexistent_field"}),
              RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM",
                   "idx2", "1", "idx2.nonexistent_field=idx1.num1"}),
              RespElementsAre(IntArg(0)));

  // Test when field in QUERY does not exist in index
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.str1", "LOAD_FROM",
                   "idx2", "1", "idx2.num2=idx1.num1", "QUERY", "@nonexistent_tag:{tag1|tag2}"}),
              ErrArg("Invalid field: nonexistent_tag"));

  // Test when field in LOAD does not exist in index
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "2", "idx1.num1", "idx1.non_existent_field",
                   "LOAD_FROM", "idx2", "1", "idx2.num2=idx1.num1"}),
              IsUnordArrayWithSize(
                  IsMap("idx1.num1", "0", "idx1.non_existent_field", ArgType(RespExpr::NIL))));

  // Test index aliases
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "alias.num2",
                   "alias.str2", "LOAD_FROM", "idx2", "AS", "alias", "1", "alias.num2=idx1.num1"}),
              IsUnordArrayWithSize(IsMap("idx1.num1", "0", "idx1.str1", "str", "alias.num2", "0",
                                         "alias.str2", "str")));
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "idx2.num2",
                   "idx2.str2", "LOAD_FROM", "idx2", "AS", "alias", "1", "alias.num2=idx1.num1"}),
              ErrArg("Unknown index alias 'idx2' in the LOAD option. Field: 'num2'"));

  // Test same index used multiple times
  EXPECT_THAT(Run({"ft.aggregate", "idx1", "*", "LOAD", "4", "idx1.num1", "idx1.str1", "idx2.num2",
                   "idx2.str2", "LOAD_FROM", "idx2", "1", "idx2.num2=idx1.num1", "LOAD_FROM",
                   "idx2", "1", "idx2.str2=idx1.str1"}),
              ErrArg("Duplicate index alias in LOAD_FROM: 'idx2'"));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromSortingAndLimiting) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TEXT"});

  std::vector<::testing::Matcher<RespExpr>> matchers;
  for (int i = 0; i < 100; ++i) {
    const std::string num_value = std::to_string(i);
    const std::string str_value = absl::StrCat("value", i);
    Run({"hset", absl::StrCat("k1:", i), "num1", num_value, "str1", str_value});
    Run({"hset", absl::StrCat("k2:", i), "num2", num_value, "str2", str_value});

    if (i > 79 && i <= 89) {
      // Insert to beginning because we will sort DESCENDING
      matchers.emplace(matchers.begin(), IsMap("idx1.num1", num_value, "idx1.str1", str_value,
                                               "idx2.num2", num_value, "idx2.str2", str_value));
    }
  }
  DCHECK_EQ(matchers.size(), 10u);
  matchers.insert(matchers.begin(), IntArg(10));

  auto resp = Run({"ft.aggregate",
                   "idx1",
                   "*",
                   "LOAD",
                   "4",
                   "idx1.num1",
                   "idx1.str1",
                   "idx2.num2",
                   "idx2.str2",
                   "LOAD_FROM",
                   "idx2",
                   "1",
                   "idx2.num2=idx1.num1",
                   "SORTBY",
                   "2",
                   "@idx1.num1",
                   "DESC",
                   "LIMIT",
                   "10",
                   "10"});

  EXPECT_THAT(resp.GetVec(), ElementsAreArray(matchers));
}

TEST_F(SearchFamilyTest, AggregateWithLoadFromSortBySeveralFields) {
  Run({"ft.create", "idx1", "ON", "HASH", "SCHEMA", "num1", "NUMERIC", "str1", "TEXT", "num3",
       "NUMERIC"});
  Run({"ft.create", "idx2", "ON", "HASH", "SCHEMA", "num2", "NUMERIC", "str2", "TEXT", "num4",
       "NUMERIC"});

  std::vector<std::pair<int, std::string>> expected;
  for (int i = 0; i < 100; ++i) {
    const std::string num_value = std::to_string(i % 10);  // Only 10 distinct values
    const std::string str_value = absl::StrCat("value", i);
    Run({"hset", absl::StrCat("k1:", i), "num1", num_value, "str1", str_value, "num3",
         std::to_string(i)});
    Run({"hset", absl::StrCat("k2:", i), "num2", num_value, "str2", str_value, "num4",
         std::to_string(i)});

    expected.emplace_back(i % 10, str_value);
  }

  // Sort by num1 ASC, str1 DESC
  std::sort(expected.begin(), expected.end(), [](const auto& a, const auto& b) {
    if (a.first != b.first) {
      return a.first < b.first;  // Ascending order for num1
    }
    return a.second > b.second;  // Descending order for str1
  });

  std::vector<::testing::Matcher<RespExpr>> matchers;
  matchers.push_back(IntArg(20));
  for (size_t i = 50; i < 70; ++i) {
    const auto& [num, str] = expected[i];
    matchers.emplace_back(IsMap("idx1.num1", std::to_string(num), "idx1.str1", str, "idx2.num2",
                                std::to_string(num), "idx2.str2", str));
  }

  auto resp = Run({"ft.aggregate",
                   "idx1",
                   "*",
                   "LOAD",
                   "4",
                   "idx1.num1",
                   "idx1.str1",
                   "idx2.num2",
                   "idx2.str2",
                   "LOAD_FROM",
                   "idx2",
                   "1",
                   "idx2.num4=idx1.num3",
                   "SORTBY",
                   "4",
                   "@idx1.num1",
                   "ASC",
                   "@idx1.str1",
                   "DESC",
                   "LIMIT",
                   "50",
                   "20"});

  EXPECT_THAT(resp.GetVec(), ElementsAreArray(matchers));
}

TEST_F(SearchFamilyTest, NumericFilter) {
  // Index name, age, height
  Run({"FT.CREATE", "i1", "ON", "HASH", "SCHEMA", "name", "TEXT", "age", "NUMERIC", "height",
       "NUMERIC"});

  // Index name, age
  Run({"FT.CREATE", "i2", "ON", "HASH", "SCHEMA", "name", "TEXT", "age", "NUMERIC"});

  Run({"HSET", "id:1", "name", "John", "age", "28", "height", "184"});
  Run({"HSET", "id:2", "name", "Ivan", "age", "30", "height", "180"});
  Run({"HSET", "id:3", "name", "Jon", "age", "25", "height", "182"});
  Run({"HSET", "id:4", "name", "Juan", "age", "32", "height", "186"});
  Run({"HSET", "id:5", "name", "Ioan", "age", "35", "height", "181"});

  // Filter with non-star query
  auto res = Run({"FT.SEARCH", "i1", "I*", "FILTER", "age", "31", "40"});
  EXPECT_THAT(res, AreDocIds("id:5"));

  // Filter on ONE NUMERIC index
  res = Run({"FT.SEARCH", "i1", "*", "FILTER", "age", "25", "28"});
  EXPECT_THAT(res, AreDocIds("id:1", "id:3"));

  // Filter on TWO NUMERIC indexes
  res =
      Run({"FT.SEARCH", "i1", "*", "FILTER", "age", "25", "28", "FILTER", "height", "180", "182"});
  EXPECT_THAT(res, AreDocIds("id:3"));

  // Filter on TWO NUMERIC indexes where second filtering produce empty result
  res =
      Run({"FT.SEARCH", "i1", "*", "FILTER", "age", "25", "28", "FILTER", "height", "200", "300"});
  EXPECT_THAT(res, AreDocIds());

  // Filter on index which doesn't exists
  res = Run({"FT.SEARCH", "i2", "*", "FILTER", "height", "180", "190"});
  EXPECT_THAT(res, ErrArg("Invalid field: height"));

  // Two filters on same field
  res = Run({"FT.SEARCH", "i1", "J*", "FILTER", "age", "25", "30", "FILTER", "age", "28", "32"});
  EXPECT_THAT(res, AreDocIds("id:1"));

  Run({"FLUSHALL"});
}

TEST_F(SearchFamilyTest, NumericFilterRejectsEmptyField) {
  const auto kEmptyField = "bad arguments for FILTER: empty field name";
  Run({"FT.CREATE", "i1", "ON", "HASH", "SCHEMA", "age", "NUMERIC"});
  Run({"HSET", "d1", "age", "1"});

  EXPECT_THAT(Run({"FT.SEARCH", "i1", "*", "FILTER", "", "0", "10"}), ErrArg(kEmptyField));
  EXPECT_THAT(Run({"FT.SEARCH", "i1", "*", "FILTER", "@", "0", "10"}), ErrArg(kEmptyField));
  EXPECT_THAT(Run({"FT.SEARCH", "i1", "*", "FILTER", "age", "0", "10", "FILTER", "", "0", "1"}),
              ErrArg(kEmptyField));
  EXPECT_THAT(Run({"FT.PROFILE", "i1", "SEARCH", "QUERY", "*", "FILTER", "", "0", "10"}),
              ErrArg(kEmptyField));

  EXPECT_THAT(Run({"FT.SEARCH", "i1", "*", "FILTER", "age", "0", "10"}), AreDocIds("d1"));
}

TEST_F(SearchFamilyTest, MAXSEARCHRESULTS) {
  EXPECT_EQ(Run({"HSET", "s1", "phrase", "hello world"}), 1);
  EXPECT_EQ(Run({"HSET", "s2", "phrase", "hello simple world"}), 1);
  EXPECT_EQ(Run({"HSET", "s3", "phrase", "hello somewhat less simple world"}), 1);
  EXPECT_EQ(Run({"FT.CREATE", "memes", "SCHEMA", "phrase", "TEXT"}), "OK");
  WaitForIndexReady("memes");

  auto resp = Run({"FT.CONFIG", "GET", "MAXSEARCHRESULTS"});
  EXPECT_THAT(resp, IsArray(IsArray("MAXSEARCHRESULTS", "1000000")));

  resp = Run({"FT.SEARCH", "memes", "@phrase:(hello world)", "NOCONTENT"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(3), _, _, _));

  resp = Run({"FT.CONFIG", "SET", "MAXSEARCHRESULTS", "1"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"FT.SEARCH", "memes", "@phrase:(hello world)", "NOCONTENT"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(3), _));

  resp = Run({"FT.SEARCH", "memes", "@phrase:(hello world)", "NOCONTENT", "LIMIT", "0", "1"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(3), _));

  resp = Run({"FT.SEARCH", "memes", "@phrase:(hello world)", "NOCONTENT", "LIMIT", "0", "3"});
  EXPECT_THAT(resp, ErrArg("LIMIT exceeds maximum of 1"));

  resp = Run({"FT.CONFIG", "GET", "MAXSEARCHRESULTS"});
  EXPECT_THAT(resp, IsArray(IsArray("MAXSEARCHRESULTS", "1")));

  resp = Run({"FT.CONFIG", "HELP", "MAXSEARCHRESULTS"});
  EXPECT_THAT(resp, RespElementsAre(IsArray("MAXSEARCHRESULTS", "Description",
                                            "Maximum number of results from ft.search command",
                                            "Value", "1")));

  resp = Run({"FT.CONFIG", "GET", "*"});
  // Should contain MAXSEARCHRESULTS among other search config parameters
  EXPECT_THAT(resp, RespArray(Contains(IsArray("MAXSEARCHRESULTS", "1"))));

  resp = Run({"FT.CONFIG", "HELP", "*"});
  // Should contain MAXSEARCHRESULTS description among other search configs
  EXPECT_THAT(resp.GetVec(),
              Contains(IsArray("MAXSEARCHRESULTS", "Description",
                               "Maximum number of results from ft.search command", "Value", "1")));

  // RESP3 replies with maps.
  Run({"HELLO", "3"});
  EXPECT_THAT(Run({"FT.CONFIG", "GET", "MAXSEARCHRESULTS"}), IsResp3Map("MAXSEARCHRESULTS", "1"));
  EXPECT_THAT(
      Run({"FT.CONFIG", "HELP", "MAXSEARCHRESULTS"}),
      IsResp3Map("MAXSEARCHRESULTS",
                 IsResp3Map("Description", "Maximum number of results from ft.search command",
                            "Value", "1")));

  // restore normal value for other tests
  Run({"FT.CONFIG", "SET", "MAXSEARCHRESULTS", "1000000"});
}

TEST_F(SearchFamilyTest, InvalidConfigOptions) {
  // Test with an invalid argument
  auto resp = Run({"FT.CONFIG", "INVALIDARG", "INVLIDARG"});
  EXPECT_THAT(resp, ErrArg("Unknown subcommand"));

  // Test with an invalid argument
  resp = Run({"FT.CONFIG", "GET", "INVALIDARG"});
  EXPECT_THAT(resp, IsArray());

  // Test with an invalid argument
  resp = Run({"FT.CONFIG", "SET", "INVALIDARG"});
  EXPECT_THAT(resp, ErrArg(kSyntaxErr));

  // Test with an invalid argument
  resp = Run({"FT.CONFIG", "SET", "INVALIDARG", "5"});
  EXPECT_THAT(resp, ErrArg("Invalid option"));

  // Test with an invalid value
  resp = Run({"FT.CONFIG", "SET", "MAXSEARCHRESULTS", "not_a_number"});
  EXPECT_THAT(resp, ErrArg("ERR FT.CONFIG SET failed (possibly related to argument "
                           "'MAXSEARCHRESULTS') - argument can not be set"));

  // Test with an invalid argument
  resp = Run({"FT.CONFIG", "HELP", "INVALIDARG"});
  EXPECT_THAT(resp, IsArray());
}

TEST_F(SearchFamilyTest, DropIndexWithDD) {
  // Create an index on HASH documents
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "name", "TEXT"});

  // Add some documents
  Run({"HSET", "doc:1", "name", "Alice"});
  Run({"HSET", "doc:2", "name", "Bob"});
  Run({"HSET", "doc:3", "name", "Charlie"});

  // Verify documents exist
  auto resp = Run({"EXISTS", "doc:1", "doc:2", "doc:3"});
  EXPECT_THAT(resp, IntArg(3));

  // Verify index works
  resp = Run({"FT.SEARCH", "idx", "*"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));

  // Drop index WITHOUT DD - documents should remain
  Run({"FT.DROPINDEX", "idx"});
  resp = Run({"EXISTS", "doc:1", "doc:2", "doc:3"});
  EXPECT_THAT(resp, IntArg(3));

  // Create index again
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "name", "TEXT"});
  WaitForIndexReady("idx");

  // Verify index works again
  resp = Run({"FT.SEARCH", "idx", "*"});
  EXPECT_THAT(resp, AreDocIds("doc:1", "doc:2", "doc:3"));

  // Drop index WITH DD - documents should be deleted
  Run({"FT.DROPINDEX", "idx", "DD"});
  resp = Run({"EXISTS", "doc:1", "doc:2", "doc:3"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(SearchFamilyTest, DropIndexWithDDJson) {
  // Create an index on JSON documents
  Run({"FT.CREATE", "jidx", "ON", "JSON", "PREFIX", "1", "jdoc:", "SCHEMA", "$.name", "AS", "name",
       "TEXT"});

  // Add some JSON documents
  Run({"JSON.SET", "jdoc:1", "$", R"({"name": "Alice"})"});
  Run({"JSON.SET", "jdoc:2", "$", R"({"name": "Bob"})"});
  Run({"JSON.SET", "jdoc:3", "$", R"({"name": "Charlie"})"});

  // Verify documents exist
  auto resp = Run({"EXISTS", "jdoc:1", "jdoc:2", "jdoc:3"});
  EXPECT_THAT(resp, IntArg(3));

  // Verify index works
  resp = Run({"FT.SEARCH", "jidx", "*"});
  EXPECT_THAT(resp, AreDocIds("jdoc:1", "jdoc:2", "jdoc:3"));

  // Drop index WITH DD - documents should be deleted
  Run({"FT.DROPINDEX", "jidx", "DD"});
  resp = Run({"EXISTS", "jdoc:1", "jdoc:2", "jdoc:3"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(SearchFamilyTest, DropIndexWithInvalidOption) {
  // Create an index
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "name", "TEXT"});
  Run({"HSET", "doc:1", "name", "test"});

  // Drop with unrecognized option (should be ignored, index dropped but documents remain)
  auto resp = Run({"FT.DROPINDEX", "idx", "INVALID"});
  EXPECT_THAT(resp, "OK");

  // Document should still exist
  resp = Run({"EXISTS", "doc:1"});
  EXPECT_THAT(resp, IntArg(1));

  // Clean up
  Run({"DEL", "doc:1"});
}

TEST_F(SearchFamilyTest, ZsetStoreCommandsOverwriteIndexedHash) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field", "TEXT"});
  EXPECT_THAT(Run({"ZADD", "zset1", "1", "a", "2", "b"}), IntArg(2));
  EXPECT_THAT(Run({"ZADD", "zset2", "1.5", "a", "3", "c"}), IntArg(2));

  // Test ZINTERSTORE
  EXPECT_THAT(Run({"HSET", "dest", "field", "value"}), IntArg(1));
  EXPECT_THAT(Run({"ZINTERSTORE", "dest", "2", "zset1", "zset2"}), IntArg(1));
  EXPECT_EQ(Run({"RENAME", "dest", "x"}), "OK");

  // Test ZUNIONSTORE
  EXPECT_THAT(Run({"HSET", "dest", "field", "value"}), IntArg(1));
  EXPECT_THAT(Run({"ZUNIONSTORE", "dest", "2", "zset1", "zset2"}), IntArg(3));
  EXPECT_EQ(Run({"RENAME", "dest", "y"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, SetStoreCommandsOverwriteIndexedHash) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field", "TEXT"});
  EXPECT_THAT(Run({"SADD", "set1", "a", "b", "c"}), IntArg(3));
  EXPECT_THAT(Run({"SADD", "set2", "b", "c", "d"}), IntArg(3));

  // Test SINTERSTORE
  EXPECT_THAT(Run({"HSET", "dest", "field", "value"}), IntArg(1));
  EXPECT_THAT(Run({"SINTERSTORE", "dest", "set1", "set2"}), IntArg(2));
  EXPECT_EQ(Run({"RENAME", "dest", "x"}), "OK");

  // Test SUNIONSTORE
  EXPECT_THAT(Run({"HSET", "dest", "field", "value"}), IntArg(1));
  EXPECT_THAT(Run({"SUNIONSTORE", "dest", "set1", "set2"}), IntArg(4));
  EXPECT_EQ(Run({"RENAME", "dest", "y"}), "OK");

  // Test SDIFFSTORE
  EXPECT_THAT(Run({"HSET", "dest", "field", "value"}), IntArg(1));
  EXPECT_THAT(Run({"SDIFFSTORE", "dest", "set1", "set2"}), IntArg(1));
  EXPECT_EQ(Run({"RENAME", "dest", "z"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, HsetOnDifferentDatabasesCrash) {
  // This test verifies that creating documents with the same key on different databases
  // doesn't crash. Only database 0 is indexed.
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field1", "TEXT"});

  // Create document on database 0 - should be indexed
  EXPECT_THAT(Run({"HSET", "hash1", "field1", "value1"}), IntArg(1));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value1"}), AreDocIds("hash1"));

  // Switch to database 1
  EXPECT_THAT(Run({"SELECT", "1"}), "OK");

  // Create document with same key on database 1 - should NOT crash
  EXPECT_THAT(Run({"HSET", "hash1", "field1", "another_value"}), IntArg(1));

  // Search on database 1 should return no results (only db 0 is indexed)
  auto resp = Run({"FT.SEARCH", "idx", "another_value"});
  EXPECT_THAT(resp, kNoResults);

  // Switch back to database 0
  EXPECT_THAT(Run({"SELECT", "0"}), "OK");

  // Search on database 0 should still find the original document
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value1"}), AreDocIds("hash1"));
}

TEST_F(SearchFamilyTest, QueryStringBytesLimit) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "SCHEMA", "name", "TEXT", "age", "NUMERIC"}),
            "OK");

  Run({"hset", "doc1", "name", "alice", "age", "30"});
  Run({"hset", "doc2", "name", "bob", "age", "25"});

  absl::FlagSaver fs;

  string query = "@name:alice @age:[25 30]";
  size_t query_len = query.size();

  // Set limit to query_len - 1 (just below query length)
  absl::SetFlag(&FLAGS_search_query_string_bytes, query_len - 1);

  auto resp = Run({"ft.search", "idx", query});
  EXPECT_THAT(resp, ErrArg(absl::StrCat("Query string is too long, max length is ", query_len - 1,
                                        " bytes")));

  absl::SetFlag(&FLAGS_search_query_string_bytes, query_len);

  resp = Run({"ft.search", "idx", query});
  EXPECT_THAT(resp, AreDocIds("doc1"));

  // Test FT.AGGREGATE with same query
  absl::SetFlag(&FLAGS_search_query_string_bytes, query_len - 1);

  resp = Run({"ft.aggregate", "idx", query, "LOAD", "1", "name"});
  EXPECT_THAT(resp, ErrArg(absl::StrCat("Query string is too long, max length is ", query_len - 1,
                                        " bytes")));

  absl::SetFlag(&FLAGS_search_query_string_bytes, query_len);

  resp = Run({"ft.aggregate", "idx", query, "LOAD", "1", "name"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "alice")));

  // FT.PROFILE and both FT.HYBRID query clauses are bounded by the same limit.
  absl::SetFlag(&FLAGS_search_query_string_bytes, query_len - 1);
  const auto too_long =
      ErrArg(absl::StrCat("Query string is too long, max length is ", query_len - 1, " bytes"));
  EXPECT_THAT(Run({"ft.profile", "idx", "search", "query", query}), too_long);
  EXPECT_EQ(Run({"FT.CREATE", "vidx", "ON", "HASH", "SCHEMA", "name", "TEXT", "v", "VECTOR", "FLAT",
                 "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"}),
            "OK");
  EXPECT_THAT(Run({"FT.HYBRID", "vidx", "SEARCH", query, "VSIM", "@v", "$b", "KNN", "1", "PARAMS",
                   "2", "b", FloatVec(1.0f, 0.0f)}),
              too_long);
  EXPECT_THAT(Run({"FT.HYBRID", "vidx", "SEARCH", "*", "VSIM", "@v", "$b", "KNN", "1", "FILTER",
                   query, "PARAMS", "2", "b", FloatVec(1.0f, 0.0f)}),
              too_long);
}

TEST_F(SearchFamilyTest, KnnHnsw) {
  // Create an index with a vector field using HASH documents
  auto resp = Run({"FT.CREATE", "knn_idx", "ON", "HASH", "SCHEMA", "even", "TAG", "pos", "VECTOR",
                   "HNSW", "6", "TYPE", "FLOAT32", "DIM", "1", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  // Helper to convert float to binary format
  auto FloatToBytes = [](float f) -> string {
    return string(reinterpret_cast<const char*>(&f), sizeof(float));
  };

  // Add some test documents with vector data
  Run({"HSET", "doc1", "even", "yes", "pos", FloatToBytes(1.0f)});
  Run({"HSET", "doc2", "even", "no", "pos", FloatToBytes(2.0f)});
  Run({"HSET", "doc3", "even", "yes", "pos", FloatToBytes(3.0f)});

  // Add documents without the vector field
  Run({"HSET", "doc4", "even", "yes"});
  Run({"HSET", "doc5", "even", "maybe"});

  // Query vector (2.0f - should find doc2 closest, but filtered to "yes" docs)
  string query_vec = FloatToBytes(2.0f);

  // Perform KNN search with tag filter
  resp = Run({"FT.SEARCH", "knn_idx", "@even:{yes} => [KNN 3 @pos $vec]", "PARAMS", "2", "vec",
              query_vec});
  // Should return documents with "even": "yes" sorted by vector distance to 2.0
  EXPECT_THAT(resp, AreDocIds("doc3", "doc1"));

  // Verify that document without field is added to tag but not in hnsw vector index
  resp = Run({"FT.SEARCH", "knn_idx", "@even:{maybe}"});
  EXPECT_THAT(resp, AreDocIds("doc5"));

  resp = Run({"FT.SEARCH", "knn_idx", "@even:{maybe} => [KNN 3 @pos $vec]", "PARAMS", "2", "vec",
              query_vec});
  EXPECT_THAT(resp, kNoResults);

  // Verify that empty prefilter return zero results
  resp = Run({"FT.SEARCH", "knn_idx", "@even:{non_existing} => [KNN 3 @pos $vec]", "PARAMS", "2",
              "vec", query_vec});
  EXPECT_THAT(resp, kNoResults);
}

// While indices serialize, their graphs keep borrowing the old listpack vectors until each one
// drains. Both indices borrow from the same listpacks and share the preserved originals. Later, a
// search holding a graph defers the updates instead, and the searches that start after them wait.
TEST_F(SearchFamilyTest, HnswListpackUpdatesWhileGraphBusy) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");
  ResetService();

  auto vec = [](float x) {
    vector<float> values(512, 0.0f);
    values[0] = x;
    return string(reinterpret_cast<const char*>(values.data()), values.size() * sizeof(float));
  };
  for (string_view name : {"hx", "hy"}) {
    EXPECT_EQ(Run({"FT.CREATE", name, "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "v", "VECTOR",
                   "HNSW", "6", "TYPE", "FLOAT32", "DIM", "512", "DISTANCE_METRIC", "L2"}),
              "OK");
    WaitForIndexReady(name);
  }
  for (unsigned i = 1; i <= 4; ++i)
    EXPECT_THAT(Run({"HSET", absl::StrCat("h:", i), "v", vec(i)}), IntArg(1));

  // HSETNX reserves room for the skipped value, leaving h:4's listpack over-allocated.
  EXPECT_THAT(Run({"HSETNX", "h:4", "v", string(8192, 'x')}), IntArg(0));
  ASSERT_THAT(Run({"DEBUG", "OBJECT", "h:1"}).GetString(), HasSubstr("encoding:listpack"));
  ASSERT_FALSE(GlobalHnswIndexRegistry::Instance().Get("hx", "v")->IsVectorCopied());

  auto index = [](string_view name) {
    return EngineShard::tlocal()->search_indices()->GetIndex(name);
  };
  pp_->at(0)->Await([&] {
    index("hx")->SetHnswSerializing();
    index("hy")->SetHnswSerializing();
  });

  // Convert a listpack via an unrelated field, replace a vector, and reuse a deleted DocId.
  EXPECT_THAT(Run({"HSET", "h:1", "other", string(4096, 'x')}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "h:2", "v", vec(20)}), IntArg(0));
  EXPECT_THAT(Run({"DEL", "h:3"}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "h:5", "v", vec(5)}), IntArg(1));
  EXPECT_THAT(Run({"DEL", "h:4"}), IntArg(1));

  // h:6 expires inside the drain's FindMutable, which frees its DocId before the drain does.
  EXPECT_THAT(Run({"HSET", "h:6", "v", vec(6)}), IntArg(1));
  EXPECT_THAT(Run({"PEXPIRE", "h:6", "100"}), IntArg(1));

  string query = vec(0);
  auto distances = [&](string_view name) {
    vector<long> out;
    auto graph = GlobalHnswIndexRegistry::Instance().Get(name, "v");
    for (const auto& result : graph->Knn(query.data(), 4, nullopt))
      out.push_back(lround(result.first));
    return out;
  };
  auto drain = [&](string_view name) {
    pp_->at(0)->Await([&] {
      AdvanceTime(200);
      auto* shard = EngineShard::tlocal();
      DbContext db_cntx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
      index(name)->DrainSerializationUpdates(OpArgs{shard, nullptr, db_cntx});
    });
  };

  EXPECT_THAT(distances("hx"), ElementsAre(1, 2, 3, 4));
  drain("hx");
  EXPECT_THAT(distances("hx"), ElementsAre(1, 5, 20));
  EXPECT_THAT(distances("hy"), ElementsAre(1, 2, 3, 4));
  drain("hy");
  EXPECT_THAT(distances("hy"), ElementsAre(1, 5, 20));
  for (string_view name : {"hx", "hy"}) {
    EXPECT_THAT(
        Run({"FT.SEARCH", name, "*=>[KNN 4 @v $q]", "PARAMS", "2", "q", query, "NOCONTENT"}),
        AreNoContentDocIds("h:1", "h:2", "h:5"));
  }

  // The expired DocId must be free once, so the next two documents get distinct ids.
  EXPECT_THAT(Run({"HSET", "h:7", "v", vec(7)}), IntArg(1));
  EXPECT_THAT(Run({"HSET", "h:8", "v", vec(8)}), IntArg(1));
  for (string_view name : {"hx", "hy"}) {
    EXPECT_THAT(Run({"FT.SEARCH", name, "*", "NOCONTENT"}),
                AreNoContentDocIds("h:1", "h:2", "h:5", "h:7", "h:8"));
  }
  EXPECT_THAT(Run({"DEL", "h:7", "h:8"}), IntArg(2));

  // Update a listpack and delete a converted hash while a search holds hx.
  Fiber searcher;
  {
    auto lock = GlobalHnswIndexRegistry::Instance().Get("hx", "v")->GetReadLock();
    EXPECT_THAT(Run({"HSET", "h:2", "v", vec(2)}), IntArg(0));
    EXPECT_THAT(Run({"DEL", "h:1"}), IntArg(1));
    searcher = pp_->at(1)->LaunchFiber([&] { EXPECT_THAT(distances("hx"), ElementsAre(2, 5)); });
    ThisFiber::SleepFor(20ms);
  }
  searcher.Join();

  // DEL accounts for the copy swapped in, so it must keep the original's allocation size.
  EXPECT_THAT(Run({"DEL", "h:2", "h:5"}), IntArg(2));
  EXPECT_EQ(GetMetrics().db_stats[0].obj_memory_usage, 0u);
}

// The deferred updates re-read the documents from the namespaces that changed them.
TEST_F(SearchFamilyTest, HnswDeferredUpdateInNamespace) {
  namespace_ = "ns1";
  CreateHnswHashIdx();
  WaitForIndexReady("idx");
  {
    auto lock = GlobalHnswIndexRegistry::Instance().Get("idx", "vec")->GetReadLock();
    EXPECT_THAT(Run({"HSET", "h:1", "vec", FloatVec(1)}), IntArg(1));
  }
  EXPECT_THAT(
      Run({"FT.SEARCH", "idx", "*=>[KNN 1 @vec $q]", "PARAMS", "2", "q", FloatVec(0), "NOCONTENT"}),
      AreNoContentDocIds("h:1"));
}

TEST_F(SearchFamilyTest, RestoreHnswVectorsWithConcurrentDeletion) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");
  ResetService();

  CreateHnswHashIdx();
  constexpr size_t kNumDocs = 1000;
  for (size_t i = 0; i < kNumDocs; ++i) {
    EXPECT_THAT(Run({"HSET", absl::StrCat("h:", i), "title", "document", "vec", FloatVec(i)}),
                IntArg(2));
  }
  WaitForIndexReady("idx");

  pp_->at(0)->Await([&] {
    auto* shard = EngineShard::tlocal();
    auto* index = shard->search_indices()->GetIndex("idx");
    ASSERT_NE(index, nullptr);
    ASSERT_EQ(index->key_index().Size(), kNumDocs);
    DbContext db_cntx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    auto& db_slice = db_cntx.GetDbSlice(shard->shard_id());

    // The posted fiber runs at restoration's periodic yield. Delete every document so the
    // current document is removed regardless of the key snapshot's iteration order.
    bool deleted = false;
    Fiber deleter{[&] {
      for (size_t i = 0; i < kNumDocs; ++i) {
        string key = absl::StrCat("h:", i);
        auto it = db_slice.FindMutable(db_cntx, key, OBJ_HASH);
        ASSERT_TRUE(it.ok());
        it->post_updater.Run();
        db_slice.DelAtomic(db_cntx, it->it.GetInnerIt());
      }
      deleted = true;
    }};

    index->RestoreGlobalVectorIndices("idx", OpArgs{shard, nullptr, db_cntx});
    EXPECT_TRUE(deleted);
    deleter.Join();
    EXPECT_EQ(index->key_index().Size(), 0u);
  });

  EXPECT_THAT(Run({"DBSIZE"}), IntArg(0));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*=>[KNN 1 @vec $vec]", "PARAMS", "2", "vec", FloatVec(0)}),
              kNoResults);
}

// EF_RUNTIME widens the HNSW candidate list at query time: a large value explores enough of the
// graph to return the exact nearest neighbor, while ef=1 is greedy and provably misses many. The
// gap proves the per-query EF_RUNTIME override actually reaches and steers the search instead of
// being parsed and dropped. Dataset, seed and shard count are fixed, so the recall counts below are
// deterministic.
TEST_F(SearchFamilyTest, KnnHnswEfRuntimeWidensSearch) {
  auto pack = [](const std::vector<float>& v) {
    return string(reinterpret_cast<const char*>(v.data()), v.size() * sizeof(float));
  };
  constexpr int kDim = 8;
  auto gen_vec = [](uint32_t seed) {
    std::vector<float> v(kDim);
    uint32_t s = seed * 2654435761u + 1013904223u;
    for (int d = 0; d < kDim; d++) {
      s = s * 1103515245u + 12345u;
      v[d] = static_cast<float>((s >> 16) & 0x3ff) / 100.0f;
    }
    return v;
  };

  // A sparse graph (small M / EF_CONSTRUCTION) makes greedy search easy to trap in a local minimum.
  Run({"FT.CREATE", "ef_idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "10", "TYPE",
       "FLOAT32", "DIM", std::to_string(kDim), "DISTANCE_METRIC", "L2", "M", "4", "EF_CONSTRUCTION",
       "20"});

  constexpr int kPoints = 400;
  std::vector<std::vector<float>> pts(kPoints);
  for (int i = 0; i < kPoints; i++) {
    pts[i] = gen_vec(static_cast<uint32_t>(i));
    Run({"HSET", absl::StrCat("doc", i), "pos", pack(pts[i])});
  }
  WaitForIndexReady("ef_idx");

  auto knn_top1 = [&](const std::vector<float>& qv, int ef) -> int {
    auto resp = Run({"FT.SEARCH", "ef_idx", "*=>[KNN 1 @pos $v EF_RUNTIME $e]", "PARAMS", "4", "v",
                     pack(qv), "e", std::to_string(ef), "NOCONTENT", "DIALECT", "2"});
    auto vec = resp.GetVec();
    if (vec.size() < 2)
      return -1;
    return std::stoi(string{vec[1].GetString()}.substr(3));  // "docN" -> N
  };

  constexpr int kQueries = 60;
  int wide_hits = 0, greedy_hits = 0;
  for (int q = 0; q < kQueries; q++) {
    auto qv = gen_vec(static_cast<uint32_t>(100000 + q));

    // Exact nearest neighbor by brute force.
    int exact = -1;
    float best = 1e30f;
    for (int i = 0; i < kPoints; i++) {
      float dist = 0;
      for (int d = 0; d < kDim; d++) {
        float diff = qv[d] - pts[i][d];
        dist += diff * diff;
      }
      if (dist < best) {
        best = dist;
        exact = i;
      }
    }

    wide_hits += (knn_top1(qv, 500) == exact);
    greedy_hits += (knn_top1(qv, 1) == exact);
  }

  EXPECT_GE(wide_hits, kQueries - 2);     // wide search ~ exhaustive -> exact recall
  EXPECT_LT(greedy_hits + 5, wide_hits);  // ef=1 greedy provably misses several of them
}

TEST_F(SearchFamilyTest, KnnHnswQueryAttributesEfRuntime) {
  auto resp = Run({"FT.CREATE", "attr_idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "8",
                   "TYPE", "FLOAT32", "DIM", "1", "DISTANCE_METRIC", "L2", "EF_RUNTIME", "11"});
  EXPECT_EQ(resp, "OK");

  Run({"HSET", "doc1", "pos", FloatVec1(1.0f)});
  Run({"HSET", "doc2", "pos", FloatVec1(2.0f)});
  Run({"HSET", "doc3", "pos", FloatVec1(3.0f)});

  // Each query must return the single nearest doc (doc2) and yield its distance under alias "dist".
  auto expect_nearest_doc2 = [&](const RespExpr& resp) {
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    auto results = resp.GetVec();
    ASSERT_EQ(results.size(), 3);
    EXPECT_THAT(results[0], IntArg(1));
    EXPECT_EQ(results[1].GetString(), "doc2");
    EXPECT_LT(map_score("dist", results[2].GetVec()), 0.01);
  };

  // Attribute block overrides the inline alias ("inline" -> "dist") and passes EF_RUNTIME via
  // param.
  resp = Run({"FT.SEARCH", "attr_idx",
              "*=>[KNN $k @pos $vec AS inline]=>{$EF_RUNTIME: $ef; $YIELD_DISTANCE_AS: dist}",
              "PARAMS", "6", "k", "1", "vec", FloatVec1(2.0f), "ef", "30", "RETURN", "1", "dist",
              "SORTBY", "dist", "DIALECT", "2"});
  expect_nearest_doc2(resp);

  // Attribute block with only EF_RUNTIME and a trailing ';'; the inline AS alias is kept.
  resp =
      Run({"FT.SEARCH", "attr_idx", "*=>[KNN 1 @pos $vec AS dist]=>{$EF_RUNTIME: 7;}", "PARAMS",
           "2", "vec", FloatVec1(2.0f), "RETURN", "1", "dist", "SORTBY", "dist", "DIALECT", "2"});
  expect_nearest_doc2(resp);

  // No EF_RUNTIME given anywhere -> the index-level default (11) is used for the search.
  resp =
      Run({"FT.SEARCH", "attr_idx", "*=>[KNN 1 @pos $vec]=>{$YIELD_DISTANCE_AS: dist}", "PARAMS",
           "2", "vec", FloatVec1(2.0f), "RETURN", "1", "dist", "SORTBY", "dist", "DIALECT", "2"});
  expect_nearest_doc2(resp);
}

TEST_F(SearchFamilyTest, FilteredKnnHnswSearchLoadsOnlyWinners) {
  auto resp = Run({"FT.CREATE", "knn_idx", "ON",     "HASH",    "SCHEMA",
                   "grp",       "TAG",     "rank",   "NUMERIC", "payload",
                   "TEXT",      "pos",     "VECTOR", "HNSW",    "6",
                   "TYPE",      "FLOAT32", "DIM",    "1",       "DISTANCE_METRIC",
                   "L2"});
  EXPECT_EQ(resp, "OK");

  for (int i = 0; i < 20; i++) {
    string group = i < 15 ? "yes" : "no";
    Run({"HSET", absl::StrCat("doc", i), "grp", group, "rank", absl::StrCat(100 - i), "payload",
         absl::StrCat("value", i), "pos", FloatVec1(static_cast<float>(i))});
  }

  string query_vec = FloatVec1(8.0f);

  resp = Run({"FT.SEARCH", "knn_idx", "@grp:{yes}=>[KNN 3 @pos $vec AS dist]", "PARAMS", "2", "vec",
              query_vec, "NOCONTENT", "SORTBY", "dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_EQ(results.size(), 4);
  EXPECT_THAT(results[0], IntArg(3));
  EXPECT_EQ(results[1].GetString(), "doc8");
  vector<string> tied_docs{string{results[2].GetString()}, string{results[3].GetString()}};
  EXPECT_THAT(tied_docs, UnorderedElementsAre("doc7", "doc9"));

  resp = Run({"FT.SEARCH", "knn_idx", "@grp:{yes}=>[KNN 3 @pos $vec AS dist]", "PARAMS", "2", "vec",
              query_vec, "RETURN", "2", "payload", "dist", "SORTBY", "dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  results = resp.GetVec();
  ASSERT_EQ(results.size(), 7);
  EXPECT_EQ(results[1].GetString(), "doc8");
  EXPECT_EQ(map_string("payload", results[2].GetVec()), "value8");
  EXPECT_LT(map_score("dist", results[2].GetVec()), 0.01);

  resp = Run({"FT.SEARCH", "knn_idx", "@grp:{yes}=>[KNN 3 @pos $vec AS dist]", "PARAMS", "2", "vec",
              query_vec, "RETURN", "1", "rank", "SORTBY", "rank"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  results = resp.GetVec();
  ASSERT_EQ(results.size(), 7);
  vector<string> sorted_docs{string{results[1].GetString()}, string{results[3].GetString()},
                             string{results[5].GetString()}};
  EXPECT_THAT(sorted_docs, ElementsAre("doc9", "doc8", "doc7"));

  resp = Run({"FT.SEARCH", "knn_idx", "@grp:{yes}=>[KNN 3 @pos $vec AS dist]", "PARAMS", "2", "vec",
              query_vec, "RETURN", "3", "rank", "AS", "r", "SORTBY", "rank"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  results = resp.GetVec();
  ASSERT_EQ(results.size(), 7);
  sorted_docs = {string{results[1].GetString()}, string{results[3].GetString()},
                 string{results[5].GetString()}};
  EXPECT_THAT(sorted_docs, ElementsAre("doc9", "doc8", "doc7"));
  EXPECT_THAT(map_string("r", results[2].GetVec()), "91");
}

// A filter-matched doc that is the vector-nearest neighbor must stay a KNN candidate even when it
// lacks the (non-sortable) SORTBY field; the pre-fix code dropped it from the candidate set.
TEST_F(SearchFamilyTest, FilteredKnnHnswKeepsDocMissingSortField) {
  auto resp =
      Run({"FT.CREATE", "ms_idx", "ON", "HASH", "SCHEMA", "n", "NUMERIC", "s", "NUMERIC", "pos",
           "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "1", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  for (int i = 0; i < 10; i++) {
    if (i == 5)  // doc5 is the nearest to the query vector but deliberately has no 's'
      Run({"HSET", "doc5", "n", "50", "pos", FloatVec1(5.0f)});
    else
      Run({"HSET", absl::StrCat("doc", i), "n", "50", "s", absl::StrCat(i), "pos",
           FloatVec1(static_cast<float>(i))});
  }

  string query_vec = FloatVec1(5.0f);
  resp = Run({"FT.SEARCH", "ms_idx", "@n:[0 100]=>[KNN 3 @pos $vec AS dist]", "PARAMS", "2", "vec",
              query_vec, "NOCONTENT", "SORTBY", "s", "ASC"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_EQ(results.size(), 4);
  EXPECT_THAT(results[0], IntArg(3));
  // The 3 vector-nearest to 5.0 are doc5 (missing 's'), doc4 and doc6 — doc5 must not be dropped.
  vector<string> ids{string{results[1].GetString()}, string{results[2].GetString()},
                     string{results[3].GetString()}};
  EXPECT_THAT(ids, UnorderedElementsAre("doc4", "doc5", "doc6"));
}

// WITHSCORES on a filtered KNN must carry the prefilter BM25 text score onto the KNN winners.
// Exercises the multi-shard global-scoring two-hop path that other KNN tests don't cover.
TEST_F(SearchFamilyTest, FilteredKnnHnswWithScores) {
  auto resp = Run({"FT.CREATE", "ws_idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "pos", "VECTOR",
                   "HNSW", "6", "TYPE", "FLOAT32", "DIM", "1", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  // h2 has the highest term frequency for "hello", so it must get the highest BM25 score.
  Run({"HSET", "h0", "title", "hello", "pos", FloatVec1(0.0f)});
  Run({"HSET", "h1", "title", "hello world", "pos", FloatVec1(1.0f)});
  Run({"HSET", "h2", "title", "hello hello hello", "pos", FloatVec1(2.0f)});
  Run({"HSET", "h3", "title", "hello", "pos", FloatVec1(3.0f)});
  Run({"HSET", "n0", "title", "goodbye", "pos", FloatVec1(2.0f)});  // does not match the filter

  string query_vec = FloatVec1(2.0f);
  resp = Run({"FT.SEARCH", "ws_idx", "@title:hello=>[KNN 3 @pos $vec]", "PARAMS", "2", "vec",
              query_vec, "WITHSCORES", "NOCONTENT", "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_EQ(results.size(), 7);  // count + 3 * (id, score)
  EXPECT_THAT(results[0], IntArg(3));

  absl::flat_hash_map<string, float> scores;
  for (size_t i = 1; i + 1 < results.size(); i += 2) {
    float s = -1.0f;
    ASSERT_TRUE(absl::SimpleAtof(results[i + 1].GetView(), &s));
    scores[string{results[i].GetString()}] = s;
  }
  // The 3 nearest "hello" docs to pos=2.0 are h2, h1, h3; n0 is filtered out before KNN.
  ASSERT_EQ(scores.size(), 3);
  EXPECT_TRUE(scores.contains("h1") && scores.contains("h2") && scores.contains("h3"));
  for (const auto& [k, s] : scores)
    EXPECT_GT(s, 0.0f) << "score for " << k;
  EXPECT_GT(scores["h2"], scores["h1"]);
  EXPECT_GT(scores["h2"], scores["h3"]);
}

TEST_F(SearchFamilyTest, FtProfileSearchFilteredKnnHnsw) {
  auto resp = Run({"FT.CREATE", "knn_idx", "ON", "HASH", "SCHEMA", "grp", "TAG", "pos", "VECTOR",
                   "HNSW", "6", "TYPE", "FLOAT32", "DIM", "1", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  for (int i = 0; i < 20; i++) {
    string group = i < 15 ? "yes" : "no";
    Run({"HSET", absl::StrCat("doc", i), "grp", group, "pos", FloatVec1(static_cast<float>(i))});
  }

  string query_vec = FloatVec1(8.0f);
  resp = Run({"FT.PROFILE", "knn_idx", "SEARCH", "QUERY", "@grp:{yes}=>[KNN 3 @pos $vec AS dist]",
              "NOCONTENT", "SORTBY", "dist", "PARAMS", "2", "vec", query_vec});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  const auto& search_result = resp.GetVec()[0].GetVec();
  ASSERT_EQ(search_result.size(), 4);
  EXPECT_THAT(search_result[0], IntArg(3));
  EXPECT_EQ(search_result[1].GetString(), "doc8");
  vector<string> tied_docs{string{search_result[2].GetString()},
                           string{search_result[3].GetString()}};
  EXPECT_THAT(tied_docs, UnorderedElementsAre("doc7", "doc9"));

  const auto& stats = resp.GetVec()[1].GetVec()[0].GetVec();
  EXPECT_THAT(stats, ElementsAre("took", _, "hits", IntArg(3), "serialized", IntArg(3)));
}

TEST_F(SearchFamilyTest, FtProfileSearchHnswVectorRange) {
  auto FloatToBytes = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(f)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});

  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrFormat("k%d", i), "pos", FloatToBytes(static_cast<float>(i))});

  string query_vec = FloatToBytes(5.0f);
  auto resp = Run({"FT.PROFILE", "idx", "SEARCH", "QUERY",
                   "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}", "PARAMS", "2", "vec",
                   query_vec, "LIMIT", "0", "10"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  EXPECT_THAT(resp.GetVec()[0], AreDocIds("k4", "k5", "k6"));
}

TEST_F(SearchFamilyTest, FtProfileSearchFlatVectorRangeDistanceAlias) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "a", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "a", "vec", FloatVec1(1.2f)});
  Run({"HSET", "d:3", "title", "a", "vec", FloatVec1(5.0f)});

  string query_vec = FloatVec1(1.0f);
  auto resp = Run({"FT.PROFILE", "idx", "SEARCH", "QUERY",
                   "@vec:[VECTOR_RANGE 0.5 $vec]=>{$YIELD_DISTANCE_AS: dist}", "PARAMS", "2", "vec",
                   query_vec, "RETURN", "1", "dist", "SORTBY", "dist"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  const auto& search_result = resp.GetVec()[0].GetVec();
  ASSERT_EQ(search_result.size(), 5);
  EXPECT_THAT(search_result[0], IntArg(2));
  EXPECT_EQ(search_result[1].GetString(), "d:1");
  EXPECT_LT(map_score("dist", search_result[2].GetVec()), 0.01);
}

TEST_F(SearchFamilyTest, KnnHnswCosineDistanceCalculation) {
  // Create index with 3D vectors using COSINE distance metric with HNSW
  auto resp = Run({"FT.CREATE", "cosine_idx", "ON", "HASH", "SCHEMA", "vec", "VECTOR", "HNSW", "6",
                   "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "COSINE"});
  EXPECT_EQ(resp, "OK");

  // Query vector will be [1, 0, 0]
  // Cosine distance = 1 - cosine_similarity = 1 - (dot_product / (norm1 * norm2))

  // doc1: [1, 0, 0] - identical to query, distance = 0
  Run({"HSET", "doc1", "vec", Vec3ToBytes(1.0f, 0.0f, 0.0f)});

  // doc2: [0, 1, 0] - orthogonal (y-axis), distance = 1
  Run({"HSET", "doc2", "vec", Vec3ToBytes(0.0f, 1.0f, 0.0f)});

  // doc3: [0, 0, 1] - orthogonal (z-axis), distance = 1
  Run({"HSET", "doc3", "vec", Vec3ToBytes(0.0f, 0.0f, 1.0f)});

  // doc4: [-1, 0, 0] - opposite direction, distance = 2
  Run({"HSET", "doc4", "vec", Vec3ToBytes(-1.0f, 0.0f, 0.0f)});

  // doc5: [2, 0, 0] - same direction, 2x magnitude, distance = 0 (cosine is magnitude-invariant)
  Run({"HSET", "doc5", "vec", Vec3ToBytes(2.0f, 0.0f, 0.0f)});

  // doc6: [0, 0, 0] - EDGE CASE: zero vector (undefined cosine, implementation-dependent)
  Run({"HSET", "doc6", "vec", Vec3ToBytes(0.0f, 0.0f, 0.0f)});

  // doc7: [1, 1, 0] - 45° angle in xy-plane, cos_sim = 1/√2 ≈ 0.707, distance ≈ 0.293
  Run({"HSET", "doc7", "vec", Vec3ToBytes(1.0f, 1.0f, 0.0f)});

  // doc8: [1, 1, 1] - equal components, cos_sim = 1/√3 ≈ 0.577, distance ≈ 0.423
  Run({"HSET", "doc8", "vec", Vec3ToBytes(1.0f, 1.0f, 1.0f)});

  // doc9: [0.1, 0, 0] - EDGE CASE: very small magnitude, same direction, distance = 0
  Run({"HSET", "doc9", "vec", Vec3ToBytes(0.1f, 0.0f, 0.0f)});

  // doc10: [10, 0, 0] - EDGE CASE: very large magnitude, same direction, distance = 0
  Run({"HSET", "doc10", "vec", Vec3ToBytes(10.0f, 0.0f, 0.0f)});

  // Query with [1, 0, 0]
  string query_vec = Vec3ToBytes(1.0f, 0.0f, 0.0f);

  // Test: Verify all distance scores
  resp = Run({"FT.SEARCH", "cosine_idx", "*=>[KNN 10 @vec $query_vec AS score]", "PARAMS", "2",
              "query_vec", query_vec, "RETURN", "1", "score", "SORTBY", "score"});

  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 3);  // At least count + 1 doc

  // Gather all scores
  std::map<string, double> doc_scores;
  for (size_t i = 1; i < results.size(); i += 2) {
    string doc_id = results[i].GetString();
    double score = vector_score("score", results[i + 1].GetVec());
    doc_scores[doc_id] = score;
  }

  // Verify expected distances (with tolerance for floating-point)
  // doc1, doc5, doc9, doc10 should all have distance ≈ 0 (same direction, magnitude-invariant)
  if (doc_scores.contains("doc1")) {
    EXPECT_LT(doc_scores["doc1"], 0.01);
  }

  if (doc_scores.contains("doc5")) {
    EXPECT_LT(doc_scores["doc5"], 0.01);
  }

  if (doc_scores.contains("doc9")) {
    EXPECT_LT(doc_scores["doc9"], 0.01);
  }

  if (doc_scores.contains("doc10")) {
    EXPECT_LT(doc_scores["doc10"], 0.01);
  }

  // doc7: 45° angle, distance ≈ 1 - 1/√2 ≈ 0.293
  if (doc_scores.contains("doc7")) {
    EXPECT_GT(doc_scores["doc7"], 0.25);
    EXPECT_LT(doc_scores["doc7"], 0.35);
  }

  // doc8: distance ≈ 1 - 1/√3 ≈ 0.423
  if (doc_scores.contains("doc8")) {
    EXPECT_GT(doc_scores["doc8"], 0.38);
    EXPECT_LT(doc_scores["doc8"], 0.47);
  }

  // doc2, doc3: orthogonal, distance = 1
  if (doc_scores.contains("doc2")) {
    EXPECT_GT(doc_scores["doc2"], 0.95);
    EXPECT_LT(doc_scores["doc2"], 1.05);
  }

  if (doc_scores.contains("doc3")) {
    EXPECT_GT(doc_scores["doc3"], 0.95);
    EXPECT_LT(doc_scores["doc3"], 1.05);
  }

  // doc4: opposite direction, distance = 2
  if (doc_scores.contains("doc4")) {
    EXPECT_GT(doc_scores["doc4"], 1.95);
    EXPECT_LT(doc_scores["doc4"], 2.05);
  }

  // doc6: zero vector - EDGE CASE, behavior is implementation-dependent
  // Most implementations treat it as maximum distance or handle specially
}

TEST_F(SearchFamilyTest, KnnHnswL2DistanceCalculation) {
  // Create index with 3D vectors using L2 (Euclidean) distance metric with HNSW
  auto resp = Run({"FT.CREATE", "l2_idx", "ON", "HASH", "SCHEMA", "vec", "VECTOR", "HNSW", "6",
                   "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"});
  EXPECT_EQ(resp, "OK");

  // Query vector will be [1, 0, 0]
  // L2_distance = sqrt(sum((a[i] - b[i])^2))

  // doc1: [1, 0, 0] - identical to query, distance = 0
  Run({"HSET", "doc1", "vec", Vec3ToBytes(1.0f, 0.0f, 0.0f)});

  // doc2: [0, 1, 0] - orthogonal, distance = sqrt(1 + 1 + 0) = √2 ≈ 1.414
  Run({"HSET", "doc2", "vec", Vec3ToBytes(0.0f, 1.0f, 0.0f)});

  // doc3: [0, 0, 1] - orthogonal, distance = sqrt(1 + 0 + 1) = √2 ≈ 1.414
  Run({"HSET", "doc3", "vec", Vec3ToBytes(0.0f, 0.0f, 1.0f)});

  // doc4: [-1, 0, 0] - opposite direction, distance = sqrt(4 + 0 + 0) = 2
  Run({"HSET", "doc4", "vec", Vec3ToBytes(-1.0f, 0.0f, 0.0f)});

  // doc5: [2, 0, 0] - same direction, 2x magnitude, distance = sqrt(1 + 0 + 0) = 1
  Run({"HSET", "doc5", "vec", Vec3ToBytes(2.0f, 0.0f, 0.0f)});

  // doc6: [0, 0, 0] - EDGE CASE: zero vector, distance = sqrt(1 + 0 + 0) = 1
  Run({"HSET", "doc6", "vec", Vec3ToBytes(0.0f, 0.0f, 0.0f)});

  // doc7: [1, 1, 0] - distance = sqrt(0 + 1 + 0) = 1
  Run({"HSET", "doc7", "vec", Vec3ToBytes(1.0f, 1.0f, 0.0f)});

  // doc8: [1, 1, 1] - distance = sqrt(0 + 1 + 1) = √2 ≈ 1.414
  Run({"HSET", "doc8", "vec", Vec3ToBytes(1.0f, 1.0f, 1.0f)});

  // doc9: [0.1, 0, 0] - EDGE CASE: very small magnitude, distance = sqrt(0.81 + 0 + 0) = 0.9
  Run({"HSET", "doc9", "vec", Vec3ToBytes(0.1f, 0.0f, 0.0f)});

  // doc10: [10, 0, 0] - EDGE CASE: very large magnitude, distance = sqrt(81 + 0 + 0) = 9
  Run({"HSET", "doc10", "vec", Vec3ToBytes(10.0f, 0.0f, 0.0f)});

  // Query with [1, 0, 0]
  string query_vec = Vec3ToBytes(1.0f, 0.0f, 0.0f);

  // Test: Verify all distance scores
  resp = Run({"FT.SEARCH", "l2_idx", "*=>[KNN 10 @vec $query_vec AS score]", "PARAMS", "2",
              "query_vec", query_vec, "RETURN", "1", "score", "SORTBY", "score"});

  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 3);  // At least count + 1 doc

  // Gather all scores
  std::map<string, double> doc_scores;
  for (size_t i = 1; i < results.size(); i += 2) {
    string doc_id = results[i].GetString();
    double score = vector_score("score", results[i + 1].GetVec());
    doc_scores[doc_id] = score;
  }

  // Verify expected distances (with tolerance for floating-point)
  // doc1: distance = 0 (identical)
  if (doc_scores.contains("doc1")) {
    EXPECT_LT(doc_scores["doc1"], 0.01);
  }

  // doc9: distance = 0.9 (small magnitude, same direction)
  if (doc_scores.contains("doc9")) {
    EXPECT_GT(doc_scores["doc9"], 0.85);
    EXPECT_LT(doc_scores["doc9"], 0.95);
  }

  // doc5, doc6, doc7: distance = 1
  if (doc_scores.contains("doc5")) {
    EXPECT_GT(doc_scores["doc5"], 0.95);
    EXPECT_LT(doc_scores["doc5"], 1.05);
  }

  if (doc_scores.contains("doc6")) {
    EXPECT_GT(doc_scores["doc6"], 0.95);
    EXPECT_LT(doc_scores["doc6"], 1.05);
  }

  if (doc_scores.contains("doc7")) {
    EXPECT_GT(doc_scores["doc7"], 0.95);
    EXPECT_LT(doc_scores["doc7"], 1.05);
  }

  // doc2, doc3, doc8: distance = √2 ≈ 1.414
  if (doc_scores.contains("doc2")) {
    EXPECT_GT(doc_scores["doc2"], 1.37);
    EXPECT_LT(doc_scores["doc2"], 1.46);
  }

  if (doc_scores.contains("doc3")) {
    EXPECT_GT(doc_scores["doc3"], 1.37);
    EXPECT_LT(doc_scores["doc3"], 1.46);
  }

  if (doc_scores.contains("doc8")) {
    EXPECT_GT(doc_scores["doc8"], 1.37);
    EXPECT_LT(doc_scores["doc8"], 1.46);
  }

  // doc4: distance = 2 (opposite direction)
  if (doc_scores.contains("doc4")) {
    EXPECT_GT(doc_scores["doc4"], 1.95);
    EXPECT_LT(doc_scores["doc4"], 2.05);
  }

  // doc10: distance = 9 (large magnitude, same direction)
  if (doc_scores.contains("doc10")) {
    EXPECT_GT(doc_scores["doc10"], 8.95);
    EXPECT_LT(doc_scores["doc10"], 9.05);
  }
}

TEST_F(SearchFamilyTest, KnnHnswIPDistanceCalculation) {
  // Create index with 3D vectors using IP (Inner Product) distance metric with HNSW
  auto resp = Run({"FT.CREATE", "ip_idx", "ON", "HASH", "SCHEMA", "vec", "VECTOR", "HNSW", "6",
                   "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "IP"});
  EXPECT_EQ(resp, "OK");

  // Comprehensive test cases with edge cases - SAME VECTORS as other tests
  // Query vector will be [1, 0, 0]
  // IP_distance = 1 - dot_product(a, b)

  // doc1: [1, 0, 0] - dot = 1, distance = 0
  Run({"HSET", "doc1", "vec", Vec3ToBytes(1.0f, 0.0f, 0.0f)});

  // doc2: [0, 1, 0] - dot = 0, distance = 1
  Run({"HSET", "doc2", "vec", Vec3ToBytes(0.0f, 1.0f, 0.0f)});

  // doc3: [0, 0, 1] - dot = 0, distance = 1
  Run({"HSET", "doc3", "vec", Vec3ToBytes(0.0f, 0.0f, 1.0f)});

  // doc4: [-1, 0, 0] - dot = -1, distance = 2
  Run({"HSET", "doc4", "vec", Vec3ToBytes(-1.0f, 0.0f, 0.0f)});

  // doc5: [2, 0, 0] - dot = 2, distance = -1 (NOT magnitude-invariant like cosine)
  Run({"HSET", "doc5", "vec", Vec3ToBytes(2.0f, 0.0f, 0.0f)});

  // doc6: [0, 0, 0] - EDGE CASE: zero vector, dot = 0, distance = 1
  Run({"HSET", "doc6", "vec", Vec3ToBytes(0.0f, 0.0f, 0.0f)});

  // doc7: [1, 1, 0] - dot = 1, distance = 0
  Run({"HSET", "doc7", "vec", Vec3ToBytes(1.0f, 1.0f, 0.0f)});

  // doc8: [1, 1, 1] - dot = 1, distance = 0
  Run({"HSET", "doc8", "vec", Vec3ToBytes(1.0f, 1.0f, 1.0f)});

  // doc9: [0.1, 0, 0] - EDGE CASE: dot = 0.1, distance = 0.9
  Run({"HSET", "doc9", "vec", Vec3ToBytes(0.1f, 0.0f, 0.0f)});

  // doc10: [10, 0, 0] - EDGE CASE: dot = 10, distance = -9
  Run({"HSET", "doc10", "vec", Vec3ToBytes(10.0f, 0.0f, 0.0f)});

  // Query with [1, 0, 0]
  string query_vec = Vec3ToBytes(1.0f, 0.0f, 0.0f);

  // Test: Verify all distance scores
  // For IP, lower distance means higher dot product (better match)
  resp = Run({"FT.SEARCH", "ip_idx", "*=>[KNN 10 @vec $query_vec AS score]", "PARAMS", "2",
              "query_vec", query_vec, "RETURN", "1", "score", "SORTBY", "score"});

  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 3);  // At least count + 1 doc

  // Gather all scores
  std::map<string, double> doc_scores;
  for (size_t i = 1; i < results.size(); i += 2) {
    string doc_id = results[i].GetString();
    double score = vector_score("score", results[i + 1].GetVec());
    doc_scores[doc_id] = score;
  }

  // Verify expected distances (with tolerance for floating-point)
  // doc10: distance = -9 (dot = 10, EDGE CASE: large magnitude advantage)
  if (doc_scores.contains("doc10")) {
    EXPECT_GT(doc_scores["doc10"], -9.05);
    EXPECT_LT(doc_scores["doc10"], -8.95);
  }

  // doc5: distance = -1 (dot = 2, shows magnitude matters for IP unlike cosine)
  if (doc_scores.contains("doc5")) {
    EXPECT_GT(doc_scores["doc5"], -1.05);
    EXPECT_LT(doc_scores["doc5"], -0.95);
  }

  // doc1, doc7, doc8: distance = 0 (dot = 1)
  if (doc_scores.contains("doc1")) {
    EXPECT_GT(doc_scores["doc1"], -0.05);
    EXPECT_LT(doc_scores["doc1"], 0.05);
  }

  if (doc_scores.contains("doc7")) {
    EXPECT_GT(doc_scores["doc7"], -0.05);
    EXPECT_LT(doc_scores["doc7"], 0.05);
  }

  if (doc_scores.contains("doc8")) {
    EXPECT_GT(doc_scores["doc8"], -0.05);
    EXPECT_LT(doc_scores["doc8"], 0.05);
  }

  // doc9: distance = 0.9 (dot = 0.1, EDGE CASE: small magnitude penalty)
  if (doc_scores.contains("doc9")) {
    EXPECT_GT(doc_scores["doc9"], 0.85);
    EXPECT_LT(doc_scores["doc9"], 0.95);
  }

  // doc2, doc3, doc6: distance = 1 (dot = 0)
  if (doc_scores.contains("doc2")) {
    EXPECT_GT(doc_scores["doc2"], 0.95);
    EXPECT_LT(doc_scores["doc2"], 1.05);
  }

  if (doc_scores.contains("doc3")) {
    EXPECT_GT(doc_scores["doc3"], 0.95);
    EXPECT_LT(doc_scores["doc3"], 1.05);
  }

  if (doc_scores.contains("doc6")) {
    EXPECT_GT(doc_scores["doc6"], 0.95);
    EXPECT_LT(doc_scores["doc6"], 1.05);
  }

  // doc4: distance = 2 (dot = -1, opposite direction is worst)
  if (doc_scores.contains("doc4")) {
    EXPECT_GT(doc_scores["doc4"], 1.95);
    EXPECT_LT(doc_scores["doc4"], 2.05);
  }
}

TEST_F(SearchFamilyTest, ParseCSSResponse) {
  using Fields = std::map<std::string, std::string>;
  using Docs = std::map<std::string, Fields>;

  std::string msg1 =
      "*17\r\n:8\r\n$2\r\ns0\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "0\r\n$2\r\ns3\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "3\r\n$2\r\ns7\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "7\r\n$2\r\ns8\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "8\r\n$2\r\ns4\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "4\r\n$2\r\ns9\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest 9\r\n";

  std::string msg2 =
      "$2\r\ns1\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest "
      "1\r\n$2\r\ns5\r\n*2\r\n$5\r\ntitle\r\n$6\r\ntest 5\r\n";

  RESPParser reader;
  auto reply = reader.Feed(msg1.c_str(), msg1.size());
  ASSERT_TRUE(reply->Empty());

  reply = reader.Feed(msg2.c_str(), msg2.size());
  ASSERT_FALSE(reply->Empty());

  EXPECT_EQ(reply->GetType(), RESPObj::Type::ARRAY);
  auto array = *reply->As<RESPArray>();
  EXPECT_GE(array.Size(), 1);
  EXPECT_EQ(array[0].GetType(), RESPObj::Type::INTEGER);

  Docs search_results;
  for (size_t i = 1; i < array.Size(); i += 2) {
    auto& fields = search_results[*array[i].As<std::string>()];

    auto field_array = *array[i + 1].As<RESPArray>();

    for (size_t j = 0; j < field_array.Size(); j += 2) {
      std::string field_name = *field_array[j].As<std::string>();
      std::string field_value = *field_array[j + 1].As<std::string>();

      fields[field_name] = field_value;
    }
  }

  EXPECT_EQ(search_results.size(), 8);

  EXPECT_EQ(search_results["s0"]["title"], "test 0");
  EXPECT_EQ(search_results["s1"]["title"], "test 1");
  EXPECT_EQ(search_results["s3"]["title"], "test 3");
  EXPECT_EQ(search_results["s4"]["title"], "test 4");
  EXPECT_EQ(search_results["s5"]["title"], "test 5");
  EXPECT_EQ(search_results["s7"]["title"], "test 7");
  EXPECT_EQ(search_results["s8"]["title"], "test 8");
  EXPECT_EQ(search_results["s9"]["title"], "test 9");
}

TEST_F(SearchFamilyTest, WithSortKeysOption) {
  EXPECT_EQ(Run({"ft.create", "users", "SCHEMA", "first_name", "TEXT", "SORTABLE", "last_name",
                 "TEXT", "age", "NUMERIC", "SORTABLE"}),
            "OK");

  Run({"HSET", "user1", "first_name", "alice", "last_name", "jones", "age", "35"});
  Run({"HSET", "user2", "first_name", "bob", "last_name", "jones", "age", "36"});

  EXPECT_THAT(Run({"FT.SEARCH", "users", "jones", "SORTBY", "age", "WITHSORTKEYS", "NOCONTENT"}),
              IsArray(IntArg(2), "user1", "#35", "user2", "#36"));

  EXPECT_THAT(
      Run({"FT.SEARCH", "users", "jones", "SORTBY", "first_name", "WITHSORTKEYS", "NOCONTENT"}),
      IsArray(IntArg(2), "user1", "$alice", "user2", "$bob"));

  EXPECT_THAT(
      Run({"FT.SEARCH", "users", "jones", "WITHSORTKEYS", "NOCONTENT"}),
      AnyOf(IsArray(IntArg(2), "user1", ArgType(RespExpr::NIL), "user2", ArgType(RespExpr::NIL)),
            IsArray(IntArg(2), "user2", ArgType(RespExpr::NIL), "user1", ArgType(RespExpr::NIL))));

  EXPECT_THAT(
      Run({"FT.SEARCH", "users", "jones", "SORTBY", "last_name", "WITHSORTKEYS"}),
      IsUnordArray(IntArg(2),

                   "user2", "$jones", IsMap("last_name", "jones", "first_name", "bob", "age", "36"),
                   "user1", "$jones",
                   IsMap("last_name", "jones", "first_name", "alice", "age", "35")));

  // Numeric sort keys keep full precision, and WITHPAYLOADS reserves an empty payload slot after
  // the id and score.
  Run({"HSET", "user3", "first_name", "carol", "last_name", "smith", "age", "123456789"});
  EXPECT_THAT(Run({"FT.SEARCH", "users", "smith", "SORTBY", "age", "WITHSORTKEYS", "NOCONTENT"}),
              IsArray(IntArg(1), "user3", "#123456789"));
  EXPECT_THAT(Run({"FT.SEARCH", "users", "jones", "SORTBY", "age", "WITHPAYLOADS", "WITHSORTKEYS",
                   "NOCONTENT"}),
              IsArray(IntArg(2), "user1", ArgType(RespExpr::NIL), "#35", "user2",
                      ArgType(RespExpr::NIL), "#36"));
  EXPECT_THAT(
      Run({"FT.SEARCH", "users", "smith", "WITHSCORES", "WITHPAYLOADS", "RETURN", "1", "age"}),
      IsArray(IntArg(1), "user3", _, ArgType(RespExpr::NIL), IsMap("age", "123456789")));

  // RESP3 wraps the reply in a map and names each part of a result; the score is a double.
  Run({"HELLO", "3"});
  EXPECT_THAT(Run({"FT.SEARCH", "users", "smith", "WITHSCORES", "WITHPAYLOADS", "SORTBY", "age",
                   "WITHSORTKEYS", "RETURN", "1", "age"}),
              IsResp3Reply(IsResp3Array(IsResp3Map(
                               "id", "user3", "score", ArgType(RespExpr::DOUBLE), "payload",
                               ArgType(RespExpr::NIL), "sortkey", "#123456789", "extra_attributes",
                               IsResp3Map("age", "123456789"), "values", IsResp3Array())),
                           1));
  EXPECT_THAT(Run({"FT.SEARCH", "users", "jones", "SORTBY", "age", "NOCONTENT"}),
              IsResp3Reply(IsResp3Array(IsResp3Map("id", "user1", "values", IsResp3Array()),
                                        IsResp3Map("id", "user2", "values", IsResp3Array())),
                           2));
}

TEST_F(SearchFamilyTest, WithSortKeysLongValue) {
  // Regression: a WITHSORTKEYS string sortkey whose "$"-prefixed form exceeds kMaxInlineSize was
  // garbled when read back — the "$" + s temporary was enqueued into the reply by reference past
  // its lifetime (use-after-free). Derive the length from the constant so the test keeps exercising
  // the non-inlined (WriteRef) path even if kMaxInlineSize changes.
  EXPECT_EQ(Run({"ft.create", "idx", "SCHEMA", "txt", "TEXT", "SORTABLE"}), "OK");
  const string long_val(RedisReplyBuilder::kMaxInlineSize + 8, 'a');
  Run({"HSET", "doc1", "txt", long_val});
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "txt", "WITHSORTKEYS", "NOCONTENT"}),
              IsArray(IntArg(1), "doc1", "$" + long_val));
}

TEST_F(SearchFamilyTest, ReplyFieldValues) {
  Run({"FT.CREATE", "h", "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "n", "NUMERIC", "SORTABLE",
       "t", "TAG"});
  Run({"FT.CREATE", "j", "ON", "JSON", "PREFIX", "1", "j:", "SCHEMA", "$.price", "AS", "price",
       "NUMERIC", "SORTABLE", "$.flag", "AS", "flag", "TAG", "SORTABLE"});
  Run({"HSET", "h:1", "n", "10.50", "t", "a"});
  Run({"HSET", "h:2", "n", "007", "t", "a"});
  Run({"HSET", "h:3", "t", "b"});
  Run({"JSON.SET", "j:1", "$", R"({"price":10.5,"flag":true})"});
  Run({"JSON.SET", "j:2", "$", R"({"price":7,"flag":false})"});

  // Full documents keep the stored text; returned fields are normalized numbers.
  EXPECT_THAT(
      Run({"FT.SEARCH", "h", "@t:{a}", "SORTBY", "n"}),
      IsArray(IntArg(2), "h:2", IsMap("n", "007", "t", "a"), "h:1", IsMap("n", "10.50", "t", "a")));
  EXPECT_THAT(Run({"FT.SEARCH", "h", "@t:{a}", "SORTBY", "n", "RETURN", "1", "n"}),
              IsArray(IntArg(2), "h:2", IsMap("n", "7"), "h:1", IsMap("n", "10.5")));

  // A full JSON document carries the SORTBY field, and JSON booleans come back as 1 and 0.
  EXPECT_THAT(Run({"FT.SEARCH", "j", "*", "SORTBY", "price"}),
              IsArray(IntArg(2), "j:2", IsMap("price", "7", "$", R"({"flag":false,"price":7})"),
                      "j:1", IsMap("price", "10.5", "$", R"({"flag":true,"price":10.5})")));
  EXPECT_THAT(Run({"FT.SEARCH", "j", "*", "SORTBY", "price", "RETURN", "1", "flag"}),
              IsArray(IntArg(2), "j:2", IsMap("flag", "0"), "j:1", IsMap("flag", "1")));

  // The sort field of a full document comes from the sort index; RETURN reads the document.
  EXPECT_THAT(Run({"FT.SEARCH", "j", "*", "SORTBY", "flag"}),
              IsArray(IntArg(2), "j:2", IsMap("flag", "false", "$", R"({"flag":false,"price":7})"),
                      "j:1", IsMap("flag", "true", "$", R"({"flag":true,"price":10.5})")));

  // A document without a sortable field gets no entry for it.
  EXPECT_THAT(Run({"FT.AGGREGATE", "h", "@t:{b}", "LOAD", "1", "@n"}),
              IsArray(IntArg(1), IsArray()));

  // RESP3 sends numbers in rows as strings too.
  Run({"HELLO", "3"});
  EXPECT_THAT(
      Run({"FT.AGGREGATE", "h", "@t:{a}", "GROUPBY", "1", "@t", "REDUCE", "COUNT", "0", "AS", "c"}),
      IsResp3Reply(IsResp3Array(IsResp3Map("extra_attributes", IsResp3Map("t", "a", "c", "2"),
                                           "values", IsResp3Array())),
                   1));
}

// GEO index tests for FT.SEARCH with HASH and JSON documents

TEST_F(SearchFamilyTest, GeoSearchHash) {
  auto resp =
      Run({"FT.CREATE", "geo_idx", "ON", "HASH", "SCHEMA", "name", "TEXT", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Add documents with geo coordinates as "lon,lat" or "lon lat" format
  Run({"HSET", "city:1", "name", "Mountain View", "location", "-122.08, 37.386"});
  Run({"HSET", "city:2", "name", "Palo Alto", "location", "-122.143, 37.444"});
  Run({"HSET", "city:3", "name", "San Jose", "location", "-121.886, 37.338"});
  Run({"HSET", "city:4", "name", "San Francisco", "location", "-122.419, 37.774"});
  Run({"HSET", "city:5", "name", "Shoreline", "location", "-122.08, 37.389"});

  // Search within 30 miles of Mountain View - should find nearby cities
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 30 mi]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3", "city:5"));

  // Search within 50 miles - should include San Francisco
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 50 mi]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3", "city:4", "city:5"));

  // Search within 1 km - should include the nearby point.
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 1 km]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:5"));

  // Fractional radii should not be truncated before unit conversion.
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 0.5 km]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:5"));

  // Search with wildcard - return all geo indexed docs
  resp = Run({"FT.SEARCH", "geo_idx", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3", "city:4", "city:5"));

  // Combine geo search with text search
  resp = Run({"FT.SEARCH", "geo_idx", "San* @location:[-122.08 37.386 50 mi]"});
  EXPECT_THAT(resp, AreDocIds("city:3", "city:4"));
}

TEST_F(SearchFamilyTest, GeoSearchJson) {
  auto resp = Run({"FT.CREATE", "geo_idx", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT",
                   "$.location", "AS", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Add JSON documents with geo coordinates
  Run({"JSON.SET", "city:1", ".", R"({"name":"Mountain View","location":"-122.08, 37.386"})"});
  Run({"JSON.SET", "city:2", ".", R"({"name":"Palo Alto","location":"-122.143, 37.444"})"});
  Run({"JSON.SET", "city:3", ".", R"({"name":"San Jose","location":"-121.886, 37.338"})"});
  Run({"JSON.SET", "city:4", ".", R"({"name":"San Francisco","location":"-122.419, 37.774"})"});

  // Search within 30 miles of Mountain View
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 30 mi]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3"));

  // Search within 50 miles - should include San Francisco
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 50 mi]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3", "city:4"));

  // Search with kilometers
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 50 km]"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3"));

  // Search with wildcard
  resp = Run({"FT.SEARCH", "geo_idx", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("city:1", "city:2", "city:3", "city:4"));
}

TEST_F(SearchFamilyTest, GeoSearchInvalidValues) {
  auto resp =
      Run({"FT.CREATE", "geo_idx", "ON", "HASH", "SCHEMA", "name", "TEXT", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Test documents with invalid geo values are excluded from index
  Run({"HSET", "d:1", "name", "valid", "location", "-122.08, 37.386"});
  Run({"HSET", "d:2", "name", "invalid_text", "location", "not a coordinate"});
  Run({"HSET", "d:3", "name", "missing_lon", "location", ", 37.386"});
  Run({"HSET", "d:4", "name", "missing_lat", "location", "-122.08,"});
  Run({"HSET", "d:7", "name", "empty", "location", ""});
  Run({"HSET", "d:8", "name", "no_location"});
  Run({"HSET", "d:9", "name", "space_format", "location", "-122.08,  37.386"});

  // Only valid coordinates should be indexed (d:1 and d:9)
  resp = Run({"FT.SEARCH", "geo_idx", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("d:1", "d:9"));

  // Search should only find valid documents
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[-122.08 37.386 100 mi]"});
  EXPECT_THAT(resp, AreDocIds("d:1", "d:9"));

  // All documents should still be searchable by other fields
  // TODO: failed to add - silent skip?
  // resp = Run({"FT.SEARCH", "geo_idx", "*"});
  // EXPECT_THAT(resp, AreDocIds("d:1", "d:2", "d:3", "d:4", "d:5", "d:6", "d:7", "d:8", "d:9"));
}

TEST_F(SearchFamilyTest, GeoSearchInvalidValuesJson) {
  auto resp = Run({"FT.CREATE", "geo_idx", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT",
                   "$.location", "AS", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Test JSON documents with various invalid geo values
  Run({"JSON.SET", "j:1", ".", R"({"name":"valid","location":"-122.08, 37.386"})"});
  Run({"JSON.SET", "j:2", ".", R"({"name":"invalid_text","location":"not a coordinate"})"});
  Run({"JSON.SET", "j:3", ".", R"({"name":"number","location":12345})"});
  Run({"JSON.SET", "j:4", ".", R"({"name":"null_value","location":null})"});
  Run({"JSON.SET", "j:5", ".", R"({"name":"array","location":["-122.08", "37.386"]})"});
  Run({"JSON.SET", "j:6", ".", R"({"name":"no_location"})"});
  Run({"JSON.SET", "j:7", ".", R"({"name":"empty_string","location":""})"});
  Run({"JSON.SET", "j:8", ".", R"({"name":"valid 2","location":"-122.08, 37.386"})"});

  // Only valid coordinates should be indexed
  resp = Run({"FT.SEARCH", "geo_idx", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:8"));

  // All documents should still be searchable via full-text
  // TODO: failed to add - silent skip?
  // resp = Run({"FT.SEARCH", "geo_idx", "*"});
  // EXPECT_THAT(resp, AreDocIds("j:1", "j:2", "j:3", "j:4", "j:5", "j:6", "j:7", "j:8"));
}

TEST_F(SearchFamilyTest, GeoSearchUnits) {
  auto resp = Run({"FT.CREATE", "geo_idx", "ON", "HASH", "SCHEMA", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Test different distance units: m, km, mi, ft
  // TODO: support lowercase
  // TODO: support query with without dot for coord (i.e.) 0.0 0.0
  Run({"HSET", "p:1", "location", "0, 0"});      // Origin
  Run({"HSET", "p:2", "location", "0.001, 0"});  // ~111 meters east
  Run({"HSET", "p:3", "location", "0.01, 0"});   // ~1.11 km east
  Run({"HSET", "p:4", "location", "0.1, 0"});    // ~11.1 km east

  // Test meters
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[0.0 0.0 200 M]"});
  EXPECT_THAT(resp, AreDocIds("p:1", "p:2"));

  // Test kilometers
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[0.0 0.0 2 KM]"});
  EXPECT_THAT(resp, AreDocIds("p:1", "p:2", "p:3"));

  // Test miles
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[0.0 0.0 10 MI]"});
  EXPECT_THAT(resp, AreDocIds("p:1", "p:2", "p:3", "p:4"));

  // Test feet
  resp = Run({"FT.SEARCH", "geo_idx", "@location:[0.0 0.0 500 FT]"});
  EXPECT_THAT(resp, AreDocIds("p:1", "p:2"));
}

TEST_F(SearchFamilyTest, HnswVectorRange) {
  auto FloatToBytes = [](float f) -> string {
    return string(reinterpret_cast<const char*>(&f), sizeof(float));
  };

  // 1-D HNSW index with an extra numeric field for SORTBY testing
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "val", "NUMERIC"});

  // 10 docs at positions 0..9, val = i*10
  for (int i = 0; i < 10; i++) {
    Run({"HSET", absl::StrFormat("k%d", i), "pos", FloatToBytes(static_cast<float>(i)), "val",
         absl::StrFormat("%d", i * 10)});
  }

  string query_vec = FloatToBytes(5.0f);

  // Basic range: query at 5.0, radius 1.5 → k4 (dist=1), k5 (dist=0), k6 (dist=1)
  auto resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
                   "PARAMS", "2", "vec", query_vec, "LIMIT", "0", "10"});
  EXPECT_THAT(resp, AreDocIds("k4", "k5", "k6"));

  resp = Run({"FT.SEARCH", "idx",
              "@pos:[VECTOR_RANGE 1.5 $vec]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: dist}", "PARAMS",
              "2", "vec", query_vec, "LIMIT", "0", "10"});
  EXPECT_THAT(resp, AreDocIds("k4", "k5", "k6"));

  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE inf $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec});
  EXPECT_THAT(resp, ErrArg("radius"));

  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$EPSILON: 2000000}", "PARAMS",
              "2", "vec", query_vec});
  EXPECT_THAT(resp, ErrArg("Query syntax error"));

  // Score alias is returned in each document by default
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "RETURN", "1", "dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  // Response: [total, key1, [field, val, ...], ...]
  // Each doc should have "dist" in its fields
  auto& arr = resp.GetVec();
  ASSERT_GE(arr.size(), 3u);
  for (size_t i = 2; i < arr.size(); i += 2) {
    auto fields = arr[i].GetVec();
    ASSERT_GE(fields.size(), 2u);
    EXPECT_EQ(fields[0].GetString(), "dist");
  }

  // Large radius — all 10 docs returned
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 100 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "LIMIT", "0", "20"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 10);

  // SORTBY val ASC — tests that sort_score is populated for non-score SORTBY
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "SORTBY", "val", "ASC", "RETURN", "1", "val",
              "LIMIT", "0", "10"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto& asc_arr = resp.GetVec();
  // Extract val values from response: [total, key, [val, v1], key, [val, v2], ...]
  vector<int> vals_asc;
  for (size_t i = 2; i < asc_arr.size(); i += 2) {
    auto fields = asc_arr[i].GetVec();
    ASSERT_GE(fields.size(), 2u);
    vals_asc.push_back(stoi(fields[1].GetString()));
  }
  EXPECT_THAT(vals_asc, ElementsAre(40, 50, 60));

  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "SORTBY", "val", "ASC", "RETURN", "3", "val", "AS",
              "v", "LIMIT", "0", "10"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto& asc_alias_arr = resp.GetVec();
  vector<int> vals_asc_alias;
  for (size_t i = 2; i < asc_alias_arr.size(); i += 2)
    vals_asc_alias.push_back(stoi(map_string("v", asc_alias_arr[i].GetVec())));
  EXPECT_THAT(vals_asc_alias, ElementsAre(40, 50, 60));

  // SORTBY val DESC
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "SORTBY", "val", "DESC", "RETURN", "1", "val",
              "LIMIT", "0", "10"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto& desc_arr = resp.GetVec();
  vector<int> vals_desc;
  for (size_t i = 2; i < desc_arr.size(); i += 2) {
    auto fields = desc_arr[i].GetVec();
    ASSERT_GE(fields.size(), 2u);
    vals_desc.push_back(stoi(fields[1].GetString()));
  }
  EXPECT_THAT(vals_desc, ElementsAre(60, 50, 40));
}

TEST_F(SearchFamilyTest, HnswVectorRangeWithoutYieldDistanceAs) {
  auto FloatToBytes = [](float f) -> string {
    return string(reinterpret_cast<const char*>(&f), sizeof(float));
  };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});

  for (int i = 0; i < 10; i++) {
    Run({"HSET", absl::StrFormat("k%d", i), "pos", FloatToBytes(static_cast<float>(i))});
  }

  string query_vec = FloatToBytes(5.0f);

  // VECTOR_RANGE without =>{$YIELD_DISTANCE_AS: ...} — must work like Redis Stack
  auto resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $vec]", "PARAMS", "2", "vec",
                   query_vec, "LIMIT", "0", "10"});
  EXPECT_THAT(resp, AreDocIds("k4", "k5", "k6"));
}

// Regression: FLAT VECTOR_RANGE must inject the YIELD_DISTANCE_AS alias into FT.SEARCH
// replies. Default order is unchanged (no implicit reorder by distance — matches Redis
// Stack); SORTBY <alias> opts in to distance ordering.
TEST_F(SearchFamilyTest, FlatVectorRangeYieldDistanceAs) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});
  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrFormat("k%d", i), "pos", F(static_cast<float>(i))});

  string vec = F(5.0f);

  auto extract = [](const RespExpr& resp) {
    std::map<string, double> out;
    auto& arr = resp.GetVec();
    for (size_t i = 1; i + 1 < arr.size(); i += 2) {
      auto& flds = arr[i + 1].GetVec();
      for (size_t j = 0; j + 1 < flds.size(); j += 2) {
        if (flds[j].GetString() == "dist")
          out[arr[i].GetString()] = std::stod(flds[j + 1].GetString());
      }
    }
    return out;
  };

  // Default RETURN: alias must be present alongside the indexed field.
  auto resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist}",
                   "PARAMS", "2", "v", vec});
  ASSERT_EQ(resp.GetVec()[0].GetInt(), 3);
  auto d = extract(resp);
  EXPECT_DOUBLE_EQ(d["k4"], 1.0);
  EXPECT_DOUBLE_EQ(d["k5"], 0.0);
  EXPECT_DOUBLE_EQ(d["k6"], 1.0);

  // Explicit RETURN of the alias.
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "v", vec, "RETURN", "1", "dist"});
  EXPECT_EQ(extract(resp).size(), 3u);

  // SORTBY on the alias yields distance ASC (k5 closest).
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "v", vec, "SORTBY", "dist", "ASC", "RETURN", "1", "dist"});
  EXPECT_EQ(resp.GetVec()[1].GetString(), "k5");

  resp = Run({"FT.SEARCH", "idx",
              "@pos:[VECTOR_RANGE 1.5 $v]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: dist}", "PARAMS",
              "2", "v", vec});
  EXPECT_THAT(resp, ErrArg("EPSILON"));
}

TEST_F(SearchFamilyTest, FlatVectorRangeWithFilter) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "route", "TAG"});
  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrFormat("k%d", i), "pos", F(static_cast<float>(i)), "route",
         (i % 2 == 0) ? "a" : "b"});

  string vec = F(5.0f);

  auto extract = [](const RespExpr& resp) {
    std::map<string, double> out;
    auto& arr = resp.GetVec();
    for (size_t i = 1; i + 1 < arr.size(); i += 2) {
      auto& flds = arr[i + 1].GetVec();
      for (size_t j = 0; j + 1 < flds.size(); j += 2) {
        if (flds[j].GetString() == "dist")
          out[arr[i].GetString()] = std::stod(flds[j + 1].GetString());
      }
    }
    return out;
  };

  // Parenthesized VECTOR_RANGE AND-ed with a filter: pos 4,5,6 within radius 1.5 of 5.0,
  // route "a" keeps k4 and k6 (dist 1).
  auto resp = Run({"FT.SEARCH", "idx",
                   "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{a})", "PARAMS",
                   "2", "v", vec, "SORTBY", "dist", "ASC", "RETURN", "1", "dist"});
  ASSERT_EQ(resp.GetVec()[0].GetInt(), 2);
  auto d = extract(resp);
  EXPECT_EQ(d.size(), 2u);
  EXPECT_DOUBLE_EQ(d["k4"], 1.0);
  EXPECT_DOUBLE_EQ(d["k6"], 1.0);

  // Parens without a filter == bare range: all of k4,k5,k6.
  resp = Run({"FT.SEARCH", "idx", "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist})",
              "PARAMS", "2", "v", vec, "RETURN", "1", "dist"});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 3);

  // Only k5 (pos 5, route "b") is within radius 0.4; filtering route "a" excludes it -> empty.
  resp = Run({"FT.SEARCH", "idx",
              "(@pos:[VECTOR_RANGE 0.4 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{a})", "PARAMS", "2",
              "v", vec});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 0);

  // Same result (k4, k6) regardless of order or parentheses.
  for (const char* q : {
           "(@route:{a} @pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist})",  // filter first
           "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{a}",    // no parens
       }) {
    resp = Run({"FT.SEARCH", "idx", q, "PARAMS", "2", "v", vec, "RETURN", "1", "dist"});
    ASSERT_EQ(resp.GetVec()[0].GetInt(), 2) << q;
    d = extract(resp);
    EXPECT_DOUBLE_EQ(d["k4"], 1.0) << q;
    EXPECT_DOUBLE_EQ(d["k6"], 1.0) << q;
  }

  // Multiple VECTOR_RANGE clauses are allowed on FLAT (intersected natively): radius 1.5 ->
  // k4,k5,k6 AND radius 2.5 -> k3..k7 = k4,k5,k6.
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v] @pos:[VECTOR_RANGE 2.5 $v]", "PARAMS",
              "2", "v", vec, "NOCONTENT"});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 3);
}

TEST_F(SearchFamilyTest, HnswVectorRangeWithFilter) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "route", "TAG"});
  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrFormat("k%d", i), "pos", F(static_cast<float>(i)), "route",
         (i % 2 == 0) ? "a" : "b"});

  string vec = F(5.0f);

  auto extract = [](const RespExpr& resp) {
    std::map<string, double> out;
    auto& arr = resp.GetVec();
    for (size_t i = 1; i + 1 < arr.size(); i += 2) {
      auto& flds = arr[i + 1].GetVec();
      for (size_t j = 0; j + 1 < flds.size(); j += 2) {
        if (flds[j].GetString() == "dist")
          out[arr[i].GetString()] = std::stod(flds[j + 1].GetString());
      }
    }
    return out;
  };

  // Bare range on HNSW still works (k4, k5, k6 within radius 1.5).
  auto resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist}",
                   "PARAMS", "2", "v", vec});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 3);

  // Range AND-ed with a filter: RangeQuery results intersected with route "a" keep k4, k6.
  resp = Run({"FT.SEARCH", "idx",
              "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{a})", "PARAMS", "2",
              "v", vec, "SORTBY", "dist", "ASC", "RETURN", "1", "dist"});
  ASSERT_EQ(resp.GetVec()[0].GetInt(), 2);
  auto d = extract(resp);
  EXPECT_DOUBLE_EQ(d["k4"], 1.0);
  EXPECT_DOUBLE_EQ(d["k6"], 1.0);

  // In-range docs all excluded by the filter -> empty.
  resp = Run({"FT.SEARCH", "idx",
              "(@pos:[VECTOR_RANGE 0.4 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{a})", "PARAMS", "2",
              "v", vec});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 0);

  // Pre-filter matches nothing -> empty.
  resp = Run({"FT.SEARCH", "idx",
              "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{zzz})", "PARAMS",
              "2", "v", vec});
  EXPECT_EQ(resp.GetVec()[0].GetInt(), 0);

  // OR with range -> unsupported on HNSW.
  resp = Run({"FT.SEARCH", "idx",
              "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} | @route:{a}", "PARAMS", "2",
              "v", vec});
  EXPECT_THAT(resp, ErrArg("not supported"));

  // Multiple VECTOR_RANGE clauses on HNSW -> rejected (would otherwise be silently mishandled).
  resp = Run({"FT.SEARCH", "idx", "@pos:[VECTOR_RANGE 1.5 $v] @pos:[VECTOR_RANGE 2.5 $v]", "PARAMS",
              "2", "v", vec});
  EXPECT_THAT(resp, ErrArg("not supported"));
}

TEST_F(SearchFamilyTest, HnswVectorRangeWithFilterScores) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "title", "TEXT"});
  for (int i = 1; i <= 3; i++)
    Run({"HSET", absl::StrFormat("d%d", i), "pos", F(static_cast<float>(i)), "title",
         "hello world"});

  string v = F(2.0f);

  // WITHSCORES on a range AND-ed with a text filter must return BM25 scores from the prefilter
  // search, like the KNN-with-prefilter path. Format: [total, key, score, fields, ...].
  auto resp = Run({"FT.SEARCH", "idx", "@title:hello @pos:[VECTOR_RANGE 1.5 $v]", "PARAMS", "2",
                   "v", v, "WITHSCORES"});
  auto arr = resp.GetVec();
  ASSERT_EQ(arr[0].GetInt(), 3);
  for (size_t i = 1; i + 1 < arr.size(); i += 3)
    EXPECT_GT(std::stod(arr[i + 1].GetString()), 0.0) << arr[i].GetString();
}

TEST_F(SearchFamilyTest, VectorRangeAggregate) {
  auto FloatToBytes = [](float f) -> string {
    return string(reinterpret_cast<const char*>(&f), sizeof(float));
  };

  // 1-D FLAT index with a TAG field — mirrors semantic routing use case from issue #6802
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "vec", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "route", "TAG"});

  // Two routes: "tech" at positions 1,2,3 and "sports" at positions 7,8,9
  for (int i : {1, 2, 3}) {
    Run({"HSET", absl::StrFormat("t%d", i), "vec", FloatToBytes(static_cast<float>(i)), "route",
         "tech"});
  }
  for (int i : {7, 8, 9}) {
    Run({"HSET", absl::StrFormat("s%d", i), "vec", FloatToBytes(static_cast<float>(i)), "route",
         "sports"});
  }

  string query_vec = FloatToBytes(2.0f);  // near "tech" docs (positions 1,2,3)

  // GROUPBY route, REDUCE SUM of distances.
  // radius=2.5 from pos=2.0 hits t1(dist=1), t2(dist=0), t3(dist=1) — all "tech"
  // sum of distances = 1+0+1 = 2
  auto resp =
      Run({"FT.AGGREGATE", "idx", "@vec:[VECTOR_RANGE 2.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
           "PARAMS", "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "SUM", "1", "@dist",
           "AS", "sum_dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "sum_dist", "2")));

  resp = Run({"FT.AGGREGATE", "idx",
              "@vec:[VECTOR_RANGE 2.5 $vec]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: dist}", "PARAMS",
              "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "SUM", "1", "@dist", "AS",
              "sum_dist"});
  EXPECT_THAT(resp, ErrArg("EPSILON"));

  // Large radius — both routes captured; each route has 3 docs
  resp = Run({"FT.AGGREGATE", "idx", "@vec:[VECTOR_RANGE 10 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0",
              "AS", "cnt"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "cnt", "3"),
                                         IsMap("route", "sports", "cnt", "3")));

  // Zero radius — only exact match (dist=0) is t2
  resp =
      Run({"FT.AGGREGATE", "idx", "@vec:[VECTOR_RANGE 0 $vec]=>{$YIELD_DISTANCE_AS: dist}",
           "PARAMS", "2", "vec", query_vec, "GROUPBY", "0", "REDUCE", "COUNT", "0", "AS", "cnt"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("cnt", "1")));

  // No docs in range — FT.AGGREGATE returns 0
  string far_vec = FloatToBytes(100.0f);
  resp = Run({"FT.AGGREGATE", "idx", "@vec:[VECTOR_RANGE 0.1 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", far_vec, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS",
              "cnt"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));
}

TEST_F(SearchFamilyTest, HnswVectorRangeAggregate) {
  auto FloatToBytes = [](float f) -> string {
    return string(reinterpret_cast<const char*>(&f), sizeof(float));
  };

  // 1-D HNSW index with a TAG field — same semantic routing use case but with HNSW index
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "route", "TAG"});

  for (int i : {1, 2, 3}) {
    Run({"HSET", absl::StrFormat("t%d", i), "pos", FloatToBytes(static_cast<float>(i)), "route",
         "tech"});
  }
  for (int i : {7, 8, 9}) {
    Run({"HSET", absl::StrFormat("s%d", i), "pos", FloatToBytes(static_cast<float>(i)), "route",
         "sports"});
  }

  string query_vec = FloatToBytes(2.0f);

  // radius=2.5 from pos=2.0 hits t1(dist=1), t2(dist=0), t3(dist=1) → only "tech"
  // sum of distances = 2
  auto resp =
      Run({"FT.AGGREGATE", "idx", "@pos:[VECTOR_RANGE 2.5 $vec]=>{$YIELD_DISTANCE_AS: dist}",
           "PARAMS", "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "SUM", "1", "@dist",
           "AS", "sum_dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "sum_dist", "2")));

  resp = Run({"FT.AGGREGATE", "idx",
              "@pos:[VECTOR_RANGE 2.5 $vec]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: dist}", "PARAMS",
              "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "SUM", "1", "@dist", "AS",
              "sum_dist"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "sum_dist", "2")));

  // Large radius — both routes; each has 3 docs
  resp = Run({"FT.AGGREGATE", "idx", "@pos:[VECTOR_RANGE 10 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", query_vec, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0",
              "AS", "cnt"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "cnt", "3"),
                                         IsMap("route", "sports", "cnt", "3")));

  // Zero radius — only exact match (dist=0) is t2
  resp =
      Run({"FT.AGGREGATE", "idx", "@pos:[VECTOR_RANGE 0 $vec]=>{$YIELD_DISTANCE_AS: dist}",
           "PARAMS", "2", "vec", query_vec, "GROUPBY", "0", "REDUCE", "COUNT", "0", "AS", "cnt"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("cnt", "1")));

  // No docs in range — FT.AGGREGATE returns 0
  string far_vec = FloatToBytes(100.0f);
  resp = Run({"FT.AGGREGATE", "idx", "@pos:[VECTOR_RANGE 0.1 $vec]=>{$YIELD_DISTANCE_AS: dist}",
              "PARAMS", "2", "vec", far_vec, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS",
              "cnt"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));
}

TEST_F(SearchFamilyTest, HnswVectorRangeAggregateWithFilter) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "route", "TAG"});
  // Both routes share positions, so the filter narrows the range result.
  for (int i : {1, 2, 3})
    Run({"HSET", absl::StrFormat("t%d", i), "pos", F(static_cast<float>(i)), "route", "tech"});
  for (int i : {1, 2, 3})
    Run({"HSET", absl::StrFormat("s%d", i), "pos", F(static_cast<float>(i)), "route", "sports"});

  string q = F(2.0f);

  // radius 1.5 from 2.0 -> pos 1,2,3 -> t1..t3,s1..s3; pre-filter route tech keeps 3.
  auto resp =
      Run({"FT.AGGREGATE", "idx",
           "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{tech})", "PARAMS", "2",
           "v", q, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS", "cnt"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route", "tech", "cnt", "3")));

  // Pre-filter matches nothing -> empty.
  resp = Run({"FT.AGGREGATE", "idx",
              "(@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} @route:{none})", "PARAMS",
              "2", "v", q, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS", "cnt"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));

  // OR with range has no HNSW execution path -> explicit error.
  resp = Run({"FT.AGGREGATE", "idx",
              "@pos:[VECTOR_RANGE 1.5 $v]=>{$YIELD_DISTANCE_AS: dist} | @route:{tech}", "PARAMS",
              "2", "v", q, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS", "cnt"});
  EXPECT_THAT(resp, ErrArg("not supported"));

  // Multiple VECTOR_RANGE clauses on HNSW -> rejected.
  resp =
      Run({"FT.AGGREGATE", "idx", "@pos:[VECTOR_RANGE 1.5 $v] @pos:[VECTOR_RANGE 2.5 $v]", "PARAMS",
           "2", "v", q, "GROUPBY", "1", "@route", "REDUCE", "COUNT", "0", "AS", "cnt"});
  EXPECT_THAT(resp, ErrArg("not supported"));
}

TEST_F(SearchFamilyTest, HnswVectorRangeAggregateAddScores) {
  auto F = [](float f) { return string(reinterpret_cast<const char*>(&f), sizeof(float)); };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2", "title", "TEXT"});
  for (int i = 1; i <= 3; i++)
    Run({"HSET", absl::StrFormat("d%d", i), "pos", F(static_cast<float>(i)), "title",
         "hello world"});

  string v = F(2.0f);

  // ADDSCORES on a range AND-ed with a text filter must inject __score (the filter's text score),
  // not silently drop it.
  auto resp = Run({"FT.AGGREGATE", "idx", "(@title:hello @pos:[VECTOR_RANGE 1.5 $v])", "PARAMS",
                   "2", "v", v, "ADDSCORES"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto rows = resp.GetVec();
  ASSERT_GE(rows.size(), 2u);
  bool found = false;
  for (size_t r = 1; r < rows.size(); r++) {
    auto row = rows[r].GetVec();
    for (size_t j = 0; j + 1 < row.size(); j += 2) {
      if (row[j].GetString() == "__score") {
        found = true;
        EXPECT_GT(std::stod(row[j + 1].GetString()), 0.0);
      }
    }
  }
  EXPECT_TRUE(found) << "__score should be injected for ADDSCORES range+filter aggregate";
}

TEST_F(SearchFamilyTest, GeoIndexFieldValidation) {
  // Test 1: Correct geo field definition and usage with HASH
  auto resp =
      Run({"FT.CREATE", "idx_hash", "ON", "HASH", "SCHEMA", "name", "TEXT", "coords", "GEO"});
  EXPECT_EQ(resp, "OK");

  // Documents with correct geo fields
  Run({"HSET", "h:1", "name", "Location_A", "coords", "-122.4194, 37.7749"});
  Run({"HSET", "h:2", "name", "Location_B", "coords", "-118.2437, 34.0522"});

  // Verify correct geo fields are indexed properly
  resp = Run({"FT.SEARCH", "idx_hash", "@coords:*"});
  EXPECT_THAT(resp, AreDocIds("h:1", "h:2"));

  // Test geo search with correct fields
  resp = Run({"FT.SEARCH", "idx_hash", "@coords:[-122.4194 37.7749 50 mi]"});
  EXPECT_THAT(resp, AreDocIds("h:1"));

  // Test 2: Missing geo fields
  Run({"HSET", "h:3", "name", "No_Coords"});  // Missing coords field entirely

  // Documents with missing geo fields should not appear in geo queries
  resp = Run({"FT.SEARCH", "idx_hash", "@coords:*"});
  EXPECT_THAT(resp, AreDocIds("h:1", "h:2"));

  // But should still be searchable by text fields
  resp = Run({"FT.SEARCH", "idx_hash", "@name:No_Coords"});
  EXPECT_THAT(resp, AreDocIds("h:3"));

  // Test 3: Incorrect geo field formats
  Run({"HSET", "h:4", "name", "Empty_Coords", "coords", ""});  // Empty coords field
  Run({"HSET", "h:5", "name", "Invalid_Text", "coords", "not a coordinate"});
  Run({"HSET", "h:6", "name", "Out_of_Range_Lat", "coords", "-122.0, 91.0"});  // Lat > 90
  Run({"HSET", "h:7", "name", "Out_of_Range_Lon", "coords", "181.0, 45.0"});   // Lon > 180
  Run({"HSET", "h:8", "name", "Missing_Lon", "coords", ", 37.7749"});
  Run({"HSET", "h:9", "name", "Missing_Lat", "coords", "-122.4194,"});
  Run({"HSET", "h:10", "name", "Single_Value", "coords", "-122.4194"});
  Run({"HSET", "h:11", "name", "Too_Many_Values", "coords", "-122.4194, 37.7749, 100"});
  Run({"HSET", "h:12", "name", "Special_Chars", "coords", "abc#@!, xyz!@#"});

  // Verify incorrect formats are not indexed in geo field
  resp = Run({"FT.SEARCH", "idx_hash", "@coords:*"});
  EXPECT_THAT(resp, AreDocIds("h:1", "h:2"));

  // Verify incorrect formats are not indexed at all
  resp = Run({"FT.SEARCH", "idx_hash", "*"});
  EXPECT_THAT(resp, AreDocIds("h:1", "h:2", "h:3"));

  // Test 4: Correct geo field definition with JSON
  resp = Run({"FT.CREATE", "idx_json", "ON", "JSON", "SCHEMA", "$.name", "AS", "name", "TEXT",
              "$.location", "AS", "location", "GEO"});
  EXPECT_EQ(resp, "OK");

  // JSON documents with correct geo fields
  Run({"JSON.SET", "j:1", ".", R"({"name":"City_A","location":"-122.4194, 37.7749"})"});
  Run({"JSON.SET", "j:2", ".", R"({"name":"City_B","location":"-118.2437, 34.0522"})"});

  // Verify correct geo fields are indexed
  resp = Run({"FT.SEARCH", "idx_json", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2"));

  // Test 5: JSON documents with missing geo fields
  Run({"JSON.SET", "j:3", ".", R"({"name":"No_Location"})"});  // Missing location field
  Run({"JSON.SET", "j:4", ".", R"({"name":"Null_Location","location":null})"});  // Null value

  // Missing/null geo fields should not appear in geo queries
  resp = Run({"FT.SEARCH", "idx_json", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2"));

  // But should be searchable by text
  resp = Run({"FT.SEARCH", "idx_json", "@name:*Location"});
  EXPECT_THAT(resp, AreDocIds("j:3", "j:4"));

  // Test 6: JSON documents with incorrect geo field types/formats
  Run({"JSON.SET", "j:5", ".", R"({"name":"Empty_Location","location":""})"});  // Empty string
  Run({"JSON.SET", "j:6", ".", R"({"name":"Number_Type","location":12345})"});
  Run({"JSON.SET", "j:7", ".", R"({"name":"Boolean_Type","location":true})"});
  Run({"JSON.SET", "j:8", ".", R"({"name":"Array_Type","location":["-122.4", "37.7"]})"});
  Run({"JSON.SET", "j:9", ".", R"({"name":"Object_Type","location":{"lon":-122.4,"lat":37.7}})"});
  Run({"JSON.SET", "j:10", ".", R"({"name":"Invalid_Format","location":"invalid coords"})"});
  Run({"JSON.SET", "j:11", ".", R"({"name":"Out_of_Range","location":"200, 100"})"});

  // Verify incorrect types/formats are not indexed as geo
  resp = Run({"FT.SEARCH", "idx_json", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2"));

  // Documents with incorrect geo formats should still be searchable by text
  resp = Run({"FT.SEARCH", "idx_json", "@name:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2", "j:3", "j:4"));

  // Test 7: Adding multiple locations for same document should index all locations
  Run({"JSON.SET", "j:12", ".",
       R"({"name":"Multi_Locations","location":["-123.00, 12.00", "-124.0, 12.0"]})"});

  resp = Run({"FT.SEARCH", "idx_json", "@location:[-123.00 12.00 1 m]"});
  EXPECT_THAT(resp, AreDocIds("j:12"));

  resp = Run({"FT.SEARCH", "idx_json", "@location:[-124.00 12.00 1 m]"});
  EXPECT_THAT(resp, AreDocIds("j:12"));

  // Check that we return only one document even if multiple locations match
  resp = Run({"FT.SEARCH", "idx_json", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2", "j:12"));

  resp = Run({"FT.SEARCH", "idx_json", "@location:[-124.00 12.00 1000 km]"});
  EXPECT_THAT(resp, AreDocIds("j:12"));

  // Deleting multi location document should remove all locations
  Run({"JSON.DEL", "j:12"});
  resp = Run({"FT.SEARCH", "idx_json", "@location:*"});
  EXPECT_THAT(resp, AreDocIds("j:1", "j:2"));
}

TEST_F(SearchFamilyTest, VectorFieldWrongSizeDoesNotCrash) {
  // DIM=1 FLOAT32 expects exactly 4 bytes per value.
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "pos", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});

  // Insert values with wrong byte lengths (6 and 7 bytes instead of 4).
  Run({"HSET", "k1", "pos", "AAAAAAA"});  // 7 bytes
  Run({"HSET", "k2", "pos", "AQAAAA"});   // 6 bytes
  Run({"HSET", "k3", "pos", "AgAAAA"});   // 6 bytes

  // FT.SEARCH must not crash when serializing the wrong-sized vector fields.
  auto resp = Run({"FT.SEARCH", "idx", "*", "PARAMS", "2", "vec", "AQAAAA", "LIMIT", "0", "10"});
  EXPECT_THAT(resp, Not(ErrArg("")));

  // Same scenario with 10-byte values and multiple keys.
  Run({"FT.CREATE", "idx2", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx2");
  Run({"HSET", "a1", "v", "aaaaaaaaaa"});  // 10 bytes
  Run({"HSET", "a2", "v", "bbbbbbbbbb"});
  Run({"HSET", "a3", "v", "cccccccccc"});
  Run({"HSET", "a4", "v", "dddddddddd"});
  Run({"HSET", "a5", "v", "eeeeeeeeee"});

  resp = Run({"FT.SEARCH", "idx2", "*", "PARAMS", "2", "vec", "aaaaaaaaaa", "LIMIT", "0", "100"});
  EXPECT_THAT(resp, Not(ErrArg("")));
}

TEST_F(SearchFamilyTest, SortByKeepsDocsWithoutSortFieldLast) {
  // Docs missing the SORTBY field are kept and ranked last, not dropped. Also guards the historical
  // out-of-bounds crash: KeepTopKSorted must emit one sort score per kept id.
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "val", "NUMERIC"});

  Run({"HSET", "valid:1", "val", "123"});
  Run({"HSET", "valid:2", "val", "456"});
  Run({"HSET", "valid:3", "val", "789"});

  // These docs are indexed (no prefix restriction) but lack the sort field.
  for (int i = 0; i < 97; i++)
    Run({"HSET", absl::StrCat("nofield:", i), "txt", "garbage"});

  auto resp = Run({"FT.SEARCH", "idx", "*", "NOCONTENT", "SORTBY", "val", "LIMIT", "0", "100"});
  auto vec = resp.GetVec();

  ASSERT_THAT(vec[0], IntArg(100));
  vector<string> keys;
  for (size_t i = 1; i < vec.size(); i++)
    keys.push_back(string{vec[i].GetString()});
  ASSERT_EQ(keys.size(), 100u);

  // Docs with the field sort first by value; the 97 field-less docs follow (in any order).
  EXPECT_THAT((vector<string>{keys[0], keys[1], keys[2]}),
              ElementsAre("valid:1", "valid:2", "valid:3"));
  size_t nofield = 0;
  for (const auto& k : keys)
    nofield += (k.rfind("nofield:", 0) == 0);
  EXPECT_EQ(nofield, 97u);
}

TEST_F(SearchFamilyTest, SortByNonSortableFieldNullsLast) {
  // Missing-field docs rank last in both directions and never steal a top-K slot.
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "n", "NUMERIC", "s", "NUMERIC"});
  for (int i = 0; i < 5; i++) {
    if (i == 2)
      Run({"HSET", "d2", "n", "50"});  // deliberately lacks 's'
    else
      Run({"HSET", absl::StrCat("d", i), "n", "50", "s", absl::StrCat(i)});
  }

  auto ids = [](const RespExpr& r) {
    vector<string> v;
    for (size_t i = 1; i < r.GetVec().size(); i++)
      v.push_back(string{r.GetVec()[i].GetString()});
    return v;
  };

  EXPECT_THAT(ids(Run({"FT.SEARCH", "idx", "@n:[0 100]", "NOCONTENT", "SORTBY", "s", "ASC", "LIMIT",
                       "0", "10"})),
              ElementsAre("d0", "d1", "d3", "d4", "d2"));
  EXPECT_THAT(ids(Run({"FT.SEARCH", "idx", "@n:[0 100]", "NOCONTENT", "SORTBY", "s", "DESC",
                       "LIMIT", "0", "10"})),
              ElementsAre("d4", "d3", "d1", "d0", "d2"));
  // The field-less doc must not occupy a top-2 slot.
  EXPECT_THAT(ids(Run({"FT.SEARCH", "idx", "@n:[0 100]", "NOCONTENT", "SORTBY", "s", "ASC", "LIMIT",
                       "0", "2"})),
              ElementsAre("d0", "d1"));
}

// Equal sort values are ordered by key on every shard and on the coordinator, so pages see each
// document once and DESC is the exact reverse of ASC; SORTABLE and loaded fields alike.
TEST_F(SearchFamilyTest, SortByPagingWithTiesIsStable) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "s", "NUMERIC", "SORTABLE",
       "n", "NUMERIC"});
  vector<string> expected;  // value 0 first, then value 1; keys ascending within a value
  for (int v = 0; v < 2; v++)
    for (int i = 0; i < 12; i++)
      if (i % 2 == v)
        expected.push_back(absl::StrCat("d:", i));
  for (int v = 0; v < 2; v++)
    sort(expected.begin() + v * 6, expected.begin() + v * 6 + 6);
  for (int i = 0; i < 12; i++)
    Run({"HSET", absl::StrCat("d:", i), "s", absl::StrCat(i % 2), "n", absl::StrCat(i % 2)});

  for (string_view field : {"s", "n"}) {
    for (string_view order : {"ASC", "DESC"}) {
      vector<string> paged;
      for (int offset = 0; offset < 12; offset += 5) {
        auto resp = Run({"FT.SEARCH", "idx", "*", "SORTBY", field, order, "NOCONTENT", "LIMIT",
                         absl::StrCat(offset), "5"});
        const auto& v = resp.GetVec();
        for (size_t i = 1; i < v.size(); i++)
          paged.push_back(string{v[i].GetString()});
      }
      vector<string> want = expected;
      if (order == "DESC")
        reverse(want.begin(), want.end());
      EXPECT_EQ(paged, want) << field << " " << order;
    }
  }

  // WITHSCORES keeps the SORTBY order.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "s", "DESC", "WITHSCORES", "NOCONTENT",
                   "LIMIT", "0", "3"}),
              RespElementsAre(IntArg(12), "d:9", _, "d:7", _, "d:5", _));
}

// Docs without a value in the SORTABLE field (absent or null) rank last in both directions, carry
// a nil sort key and never take a top-K slot.
TEST_F(SearchFamilyTest, SortBySortableFieldMissingLast) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "PREFIX", "1", "j:", "SCHEMA", "$.n", "AS", "n", "NUMERIC",
       "SORTABLE"});
  Run({"JSON.SET", "j:1", "$", R"({"n":10})"});
  Run({"JSON.SET", "j:2", "$", R"({"n":20})"});
  Run({"JSON.SET", "j:3", "$", R"({})"});
  Run({"JSON.SET", "j:4", "$", R"({"n":null})"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "n", "ASC", "WITHSORTKEYS", "NOCONTENT"}),
              IsArray(IntArg(4), "j:1", "#10", "j:2", "#20", "j:3", ArgType(RespExpr::NIL), "j:4",
                      ArgType(RespExpr::NIL)));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "n", "DESC", "WITHSORTKEYS", "NOCONTENT"}),
              IsArray(IntArg(4), "j:2", "#20", "j:1", "#10", "j:4", ArgType(RespExpr::NIL), "j:3",
                      ArgType(RespExpr::NIL)));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*", "SORTBY", "n", "DESC", "NOCONTENT", "LIMIT", "0", "2"}),
              IsArray(IntArg(4), "j:2", "j:1"));
}

// Postings may still hold DocIds freed by lazy field expiry; SORTBY must rank them without touching
// their keys and the reply must skip them.
TEST_F(SearchFamilyTest, SortByOverStalePostingsAfterFieldExpiry) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT", "NOSTEM",
       "n", "NUMERIC", "SORTABLE"});
  for (string_view key : {"d:1", "d:2"}) {
    Run({"HSET", key, "title", "hello"});
    Run({"FIELDEXPIRE", key, "1", "title"});
  }
  AdvanceTime(2000);
  EXPECT_THAT(Run({"HGET", "d:1", "title"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"HGET", "d:2", "title"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "SORTBY", "n", "NOCONTENT"}), kNoResults);
}

TEST_F(SearchFamilyTest, NumericIndexRejectsNonFiniteValues) {
  // Regression test: HSET with inf/nan values on a NUMERIC field used to crash with
  // DCHECK(std::isfinite(value)) in RangeTree::Add, because absl::SimpleAtod accepts
  // "inf", "-inf", "nan" etc. as valid doubles.
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "val", "NUMERIC"});

  Run({"HSET", "doc:1", "val", "inf"});
  Run({"HSET", "doc:2", "val", "-inf"});
  Run({"HSET", "doc:3", "val", "+inf"});
  Run({"HSET", "doc:4", "val", "nan"});
  Run({"HSET", "doc:5", "val", "42"});  // finite — must still be indexed

  // Non-finite docs are not in the numeric index; only doc:5 should match the range query.
  auto resp = Run({"FT.SEARCH", "idx", "@val:[-inf +inf]"});
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(1), "doc:5", _)));

  // JSON follows the same rule; 1e400 does not fit a double and is stored as inf.
  Run({"FT.CREATE", "jidx", "ON", "JSON", "PREFIX", "1", "j:", "SCHEMA", "$.val[*]", "AS", "val",
       "NUMERIC"});
  Run({"JSON.SET", "j:1", "$", R"({"val": [7, 1e400]})"});
  Run({"JSON.SET", "j:2", "$", R"({"val": [42]})"});
  EXPECT_THAT(Run({"FT.SEARCH", "jidx", "@val:[-inf +inf]"}), AreDocIds("j:2"));
}

class HnswRaceTest : public BaseFamilyTest {
 protected:
  HnswRaceTest() {
    num_threads_ = 4;
  }
};

TEST_F(HnswRaceTest, HnswKnnDeleteRaceCrash) {
  constexpr int kDim = 128;
  constexpr int kNumDocs = 5000;
  // Only delete the K nearest docs to the query: these are guaranteed to appear
  // in every KNN result, so every deletion is a potential crash trigger.
  constexpr int kK = 200;

  auto make_vec = [&](float seed) -> std::string {
    std::string s(kDim * sizeof(float), '\0');
    for (int j = 0; j < kDim; ++j) {
      float v = seed + static_cast<float>(j) * 0.001f;
      memcpy(s.data() + j * sizeof(float), &v, sizeof(float));
    }
    return s;
  };

  Run({"FT.CREATE",
       "hnsw_race_idx",
       "ON",
       "HASH",
       "PREFIX",
       "1",
       "doc:",
       "SCHEMA",
       "vec",
       "VECTOR",
       "HNSW",
       "10",
       "TYPE",
       "FLOAT32",
       "DIM",
       absl::StrCat(kDim),
       "DISTANCE_METRIC",
       "L2",
       "M",
       "16",
       "EF_CONSTRUCTION",
       "200"});

  for (int i = 0; i < kNumDocs; ++i)
    Run({"HSET", absl::StrCat("doc:", i), "vec", make_vec(static_cast<float>(i))});

  const std::string kQueryVec = make_vec(0.0f);
  std::atomic<bool> done{false};

  auto search_fiber = pp_->at(3)->LaunchFiber([&] {
    for (int i = 0; i < 50 && !done.load(); ++i) {
      auto resp = Run({"FT.SEARCH", "hnsw_race_idx",
                       absl::StrCat("*=>[KNN ", kK, " @vec $vec EF_RUNTIME 50000]"), "PARAMS", "2",
                       "vec", kQueryVec, "DIALECT", "2"});
      EXPECT_NE(resp.type, RespExpr::ERROR);
    }
    done.store(true);
  });

  auto make_del_fiber = [&](int thread_idx) {
    return pp_->at(thread_idx)->LaunchFiber([&, thread_idx] {
      while (!done.load()) {
        for (int i = 0; i < kK && !done.load(); ++i) {
          Run({"DEL", absl::StrCat("doc:", i)});
          Run({"HSET", absl::StrCat("doc:", i), "vec", make_vec(static_cast<float>(i))});
        }
      }
    });
  };

  auto del0 = make_del_fiber(0);
  auto del1 = make_del_fiber(1);
  auto del2 = make_del_fiber(2);

  search_fiber.Join();
  del0.Join();
  del1.Join();
  del2.Join();
}

TEST_F(SearchFamilyTest, AggregateGroupByHugeNargsDoesNotCrash) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "vec", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
       "DIM", "1", "DISTANCE_METRIC", "L2"});

  // Intentionally invalid float32 value (1 byte instead of 4).
  Run({"HSET", "d", "vec", "x"});

  // GROUPBY 9999999999999 — after the reserve() cap, the parser sees "REDUCE" where it
  // expects a field name starting with '@', and returns a syntax error.  Must not crash.
  auto resp = Run({"FT.AGGREGATE", "idx",
                   "@vec:[VECTOR_RANGE 0.01 $vec]=>{$YIELD_DISTANCE_AS: dist}", "PARAMS", "2",
                   "vec", "far", "GROUPBY", "9999999999999", "REDUCE", "COUNT", "0", "AS", "cnt"});
  EXPECT_THAT(resp, ErrArg("bad arguments: Field name should start with '@'"));

  // Server must still be alive and respond correctly after the oversized GROUPBY.
  EXPECT_THAT(Run({"PING"}), "PONG");
}

TEST_F(SearchFamilyTest, FtAggregateFilterStringEq) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "sports", "value", "10"});
  Run({"HSET", "h2", "name", "technology", "value", "20"});
  Run({"HSET", "h3", "name", "cooking", "value", "30"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "SUM", "1", "@value", "AS", "total",
                   "FILTER", "@name == 'sports'"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "sports", "total", "10")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterNumericLt) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "a", "value", "0.5"});
  Run({"HSET", "h2", "name", "b", "value", "0.9"});
  Run({"HSET", "h3", "name", "c", "value", "0.3"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "AVG", "1", "@value", "AS", "distance",
                   "FILTER", "@distance < 0.8"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "a", "distance", "0.5"),
                                         IsMap("name", "c", "distance", "0.3")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterCompound) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "sports", "value", "0.5"});
  Run({"HSET", "h2", "name", "technology", "value", "0.9"});
  Run({"HSET", "h3", "name", "cooking", "value", "0.3"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "AVG", "1", "@value", "AS", "distance",
                   "FILTER", "(@name == 'sports' && @distance < 0.8) || @name == 'cooking'"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "sports", "distance", "0.5"),
                                         IsMap("name", "cooking", "distance", "0.3")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterEmptyResult) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "a", "value", "10"});
  Run({"HSET", "h2", "name", "b", "value", "20"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "SUM", "1", "@value", "AS", "total",
                   "FILTER", "@total > 100"});
  // clang-format on
  // When all rows are filtered out, FT.AGGREGATE returns integer 0
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));
}

TEST_F(SearchFamilyTest, FtAggregateFilterPipelineOrder) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "a", "value", "10"});
  Run({"HSET", "h2", "name", "b", "value", "20"});
  Run({"HSET", "h3", "name", "c", "value", "30"});

  // FILTER between GROUPBY and SORTBY
  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "SUM", "1", "@value", "AS", "total",
                   "FILTER", "@total >= 20",
                   "SORTBY", "1", "@total"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "b", "total", "20"),
                                         IsMap("name", "c", "total", "30")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterInvalidExpr) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG"});
  Run({"HSET", "h1", "name", "a"});

  auto resp = Run({"FT.AGGREGATE", "idx", "*", "FILTER", "@a =="});
  EXPECT_THAT(resp, ErrArg("FILTER expression error"));

  // Missing FILTER argument
  resp = Run({"FT.AGGREGATE", "idx", "*", "FILTER"});
  EXPECT_THAT(resp, ErrArg("ERR"));
}

TEST_F(SearchFamilyTest, FtAggregateFilterMultiple) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "a", "value", "10"});
  Run({"HSET", "h2", "name", "b", "value", "20"});
  Run({"HSET", "h3", "name", "c", "value", "30"});

  // Two FILTER steps applied sequentially
  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "SUM", "1", "@value", "AS", "total",
                   "FILTER", "@total >= 10",
                   "FILTER", "@total <= 20"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "a", "total", "10"),
                                         IsMap("name", "b", "total", "20")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterOnly) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "sports", "value", "10"});
  Run({"HSET", "h2", "name", "tech", "value", "20"});

  // FILTER as the only pipeline step (no GROUPBY)
  auto resp = Run(
      {"FT.AGGREGATE", "idx", "*", "LOAD", "2", "@name", "@value", "FILTER", "@name == 'sports'"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "sports", "value", "10")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterFuncLower) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "Sports", "value", "10"});
  Run({"HSET", "h2", "name", "TECH", "value", "20"});
  Run({"HSET", "h3", "name", "cooking", "value", "30"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@name",
                     "REDUCE", "SUM", "1", "@value", "AS", "total",
                   "FILTER", "lower(@name) == 'sports'"});
  // clang-format on
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("name", "Sports", "total", "10")));
}

TEST_F(SearchFamilyTest, FtAggregateFilterAfterLimit) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "name", "TAG", "value", "NUMERIC"});
  Run({"HSET", "h1", "name", "a", "value", "10"});
  Run({"HSET", "h2", "name", "b", "value", "20"});
  Run({"HSET", "h3", "name", "c", "value", "30"});

  // SORTBY -> LIMIT 0 2 -> FILTER: filter applies on the limited set
  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "SORTBY", "1", "@value",
                   "LIMIT", "0", "2",
                   "FILTER", "@value > 15"});
  // clang-format on
  // After SORTBY + LIMIT 0 2 we have the 2 smallest values (10, 20); FILTER keeps only 20
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("value", "20")));
}

TEST_F(SearchFamilyTest, FtAggregateSortBySparseFieldsReturnsRows) {
  Run({"FT.CREATE", "idx_sparse", "ON", "HASH", "PREFIX", "1", "sp:", "SCHEMA", "name", "TEXT",
       "SORTABLE", "price", "NUMERIC", "SORTABLE"});
  Run({"HSET", "sp:1", "name", "foo"});
  Run({"HSET", "sp:2", "name", "bar"});

  auto resp = Run(
      {"FT.AGGREGATE", "idx_sparse", "*", "LOAD", "2", "@name", "@price", "SORTBY", "1", "@price"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  ASSERT_EQ(resp.GetVec()[0].GetInt().value_or(-1), 2);

  std::set<std::string> names;
  for (size_t i = 1; i < resp.GetVec().size(); ++i) {
    names.insert(map_string("name", resp.GetVec()[i].GetVec()));
  }
  EXPECT_THAT(names, UnorderedElementsAre("bar", "foo"));

  Run({"FT.CREATE", "idx_tiebreak", "ON", "HASH", "PREFIX", "1", "tb:", "SCHEMA", "a", "NUMERIC",
       "SORTABLE", "b", "NUMERIC", "SORTABLE"});
  Run({"HSET", "tb:1", "a", "2"});
  Run({"HSET", "tb:2", "a", "1"});

  resp = Run({"FT.AGGREGATE", "idx_tiebreak", "*", "LOAD", "2", "@a", "@b", "SORTBY", "4", "@a",
              "ASC", "@b", "ASC"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  ASSERT_EQ(resp.GetVec()[0].GetInt().value_or(-1), 2);
  ASSERT_EQ(resp.GetVec().size(), 3u);
  EXPECT_FLOAT_EQ(map_score("a", resp.GetVec()[1].GetVec()), 1.0f);
  EXPECT_FLOAT_EQ(map_score("a", resp.GetVec()[2].GetVec()), 2.0f);
}

TEST_F(SearchFamilyTest, AggregateHashFlatKnnExplicitAlias) {
  Run({"FT.CREATE", "tri",     "ON",   "HASH",      "PREFIX",          "1",     "tri:",
       "SCHEMA",    "content", "TEXT", "embedding", "VECTOR",          "FLAT",  "6",
       "TYPE",      "FLOAT32", "DIM",  "4",         "DISTANCE_METRIC", "COSINE"});
  WaitForIndexReady("tri");

  Run({"HSET", "tri:a", "content", "doc a", "embedding", FloatVec(1.0f, 0.0f, 0.0f, 0.0f)});
  Run({"HSET", "tri:b", "content", "doc b", "embedding", FloatVec(0.0f, 1.0f, 0.0f, 0.0f)});
  Run({"HSET", "tri:c", "content", "doc c", "embedding", FloatVec(0.7f, 0.7f, 0.0f, 0.0f)});

  auto aggregate_knn_args = [](string query_vec) {
    return vector<string>{"FT.AGGREGATE",
                          "tri",
                          "*=>[KNN 3 @embedding $v AS vector_distance]",
                          "LOAD",
                          "2",
                          "content",
                          "vector_distance",
                          "APPLY",
                          "(2 - @vector_distance)/2",
                          "AS",
                          "sim",
                          "SORTBY",
                          "2",
                          "@vector_distance",
                          "ASC",
                          "PARAMS",
                          "2",
                          "v",
                          std::move(query_vec),
                          "DIALECT",
                          "2"};
  };

  auto resp = Run(aggregate_knn_args(FloatVec(1.0f, 0.0f, 0.0f, 0.0f)));

  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& results = resp.GetVec();
  ASSERT_EQ(results[0].GetInt().value_or(-1), 3);
  ASSERT_EQ(results.size(), 4u);

  EXPECT_EQ(map_string("content", results[1].GetVec()), "doc a");
  EXPECT_NEAR(map_score("vector_distance", results[1].GetVec()), 0.0f, 1e-6);
  EXPECT_NEAR(map_score("sim", results[1].GetVec()), 1.0f, 1e-6);

  EXPECT_EQ(map_string("content", results[2].GetVec()), "doc c");
  EXPECT_NEAR(map_score("vector_distance", results[2].GetVec()), 0.29289323f, 1e-6);
  EXPECT_NEAR(map_score("sim", results[2].GetVec()), 0.8535534f, 1e-6);

  EXPECT_EQ(map_string("content", results[3].GetVec()), "doc b");
  EXPECT_NEAR(map_score("vector_distance", results[3].GetVec()), 1.0f, 1e-6);
  EXPECT_NEAR(map_score("sim", results[3].GetVec()), 0.5f, 1e-6);
}

TEST_F(SearchFamilyTest, AggregateHashFlatKnnImplicitVectorScore) {
  Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "d:",
       "SCHEMA",    "content", "TEXT", "v",    "VECTOR",          "FLAT", "6",
       "TYPE",      "FLOAT32", "DIM",  "3",    "DISTANCE_METRIC", "L2"});
  WaitForIndexReady("idx");

  Run({"HSET", "d:a", "content", "a", "v", Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:b", "content", "b", "v", Vec3ToBytes(2.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:c", "content", "c", "v", Vec3ToBytes(4.0f, 0.0f, 0.0f)});

  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @v $q]", "LOAD", "2", "@content", "@__v_score",
                   "PARAMS", "2", "q", Vec3ToBytes(1.0f, 0.0f, 0.0f), "SORTBY", "2", "@__v_score",
                   "ASC", "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& results = resp.GetVec();
  ASSERT_GE(results.size(), 3u);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[1].GetVec()), 0.0f);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[2].GetVec()), 1.0f);
}

TEST_F(SearchFamilyTest, AggregateHashHnswKnnImplicitVectorScore) {
  Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "d:",
       "SCHEMA",    "content", "TEXT", "v",    "VECTOR",          "HNSW", "8",
       "TYPE",      "FLOAT32", "DIM",  "3",    "DISTANCE_METRIC", "L2",   "M",
       "16"});
  WaitForIndexReady("idx");

  Run({"HSET", "d:a", "content", "a", "v", Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:b", "content", "b", "v", Vec3ToBytes(2.0f, 0.0f, 0.0f)});
  Run({"HSET", "d:c", "content", "c", "v", Vec3ToBytes(4.0f, 0.0f, 0.0f)});

  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @v $q]", "LOAD", "2", "@content", "@__v_score",
                   "PARAMS", "2", "q", Vec3ToBytes(1.0f, 0.0f, 0.0f), "SORTBY", "2", "@__v_score",
                   "ASC", "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& results = resp.GetVec();
  ASSERT_EQ(results[0].GetInt().value_or(-1), 2);
  ASSERT_GE(results.size(), 3u);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[1].GetVec()), 0.0f);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[2].GetVec()), 1.0f);
}

TEST_F(SearchFamilyTest, AggregateJsonFlatKnnImplicitVectorScore) {
  Run({"FT.CREATE",
       "idx",
       "ON",
       "JSON",
       "PREFIX",
       "1",
       "d:",
       "SCHEMA",
       "$.content",
       "AS",
       "content",
       "TEXT",
       "$.v",
       "AS",
       "v",
       "VECTOR",
       "FLAT",
       "6",
       "TYPE",
       "FLOAT32",
       "DIM",
       "3",
       "DISTANCE_METRIC",
       "L2"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"content":"a","v":[1,0,0]})"});
  Run({"JSON.SET", "d:b", "$", R"({"content":"b","v":[2,0,0]})"});
  Run({"JSON.SET", "d:c", "$", R"({"content":"c","v":[4,0,0]})"});

  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @v $q]", "LOAD", "2", "@content", "@__v_score",
                   "PARAMS", "2", "q", Vec3ToBytes(1.0f, 0.0f, 0.0f), "SORTBY", "2", "@__v_score",
                   "ASC", "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& results = resp.GetVec();
  ASSERT_GE(results.size(), 3u);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[1].GetVec()), 0.0f);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[2].GetVec()), 1.0f);
}

TEST_F(SearchFamilyTest, AggregateJsonHnswKnnImplicitVectorScore) {
  Run({"FT.CREATE",
       "idx",
       "ON",
       "JSON",
       "PREFIX",
       "1",
       "d:",
       "SCHEMA",
       "$.content",
       "AS",
       "content",
       "TEXT",
       "$.v",
       "AS",
       "v",
       "VECTOR",
       "HNSW",
       "8",
       "TYPE",
       "FLOAT32",
       "DIM",
       "3",
       "DISTANCE_METRIC",
       "L2",
       "M",
       "16"});
  WaitForIndexReady("idx");

  Run({"JSON.SET", "d:a", "$", R"({"content":"a","v":[1,0,0]})"});
  Run({"JSON.SET", "d:b", "$", R"({"content":"b","v":[2,0,0]})"});
  Run({"JSON.SET", "d:c", "$", R"({"content":"c","v":[4,0,0]})"});

  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @v $q]", "LOAD", "2", "@content", "@__v_score",
                   "PARAMS", "2", "q", Vec3ToBytes(1.0f, 0.0f, 0.0f), "SORTBY", "2", "@__v_score",
                   "ASC", "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& results = resp.GetVec();
  ASSERT_EQ(results[0].GetInt().value_or(-1), 2);
  ASSERT_GE(results.size(), 3u);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[1].GetVec()), 0.0f);
  EXPECT_FLOAT_EQ(map_score("__v_score", results[2].GetVec()), 1.0f);
}

TEST_F(SearchFamilyTest, FtAggregateFilterSemanticRouting) {
  // Simulates the redisvl semantic routing query pattern:
  // GROUPBY -> REDUCE AVG -> SORTBY -> FILTER with compound expression
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "route_name", "TAG", "distance", "NUMERIC"});
  Run({"HSET", "h1", "route_name", "technology", "distance", "0.5"});
  Run({"HSET", "h2", "route_name", "technology", "distance", "0.7"});
  Run({"HSET", "h3", "route_name", "sports", "distance", "0.3"});
  Run({"HSET", "h4", "route_name", "sports", "distance", "0.9"});
  Run({"HSET", "h5", "route_name", "cooking", "distance", "0.2"});

  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx", "*",
                   "GROUPBY", "1", "@route_name",
                     "REDUCE", "AVG", "1", "@distance", "AS", "avg_dist",
                   "SORTBY", "1", "@avg_dist",
                   "FILTER",
                     "(@route_name == 'technology' && @avg_dist < 0.8) || "
                     "(@route_name == 'sports' && @avg_dist < 0.8) || "
                     "(@route_name == 'cooking' && @avg_dist < 0.8)"});
  // clang-format on

  // technology: avg(0.5, 0.7)=0.6 < 0.8
  // sports: avg(0.3, 0.9)=0.6 < 0.8
  // cooking: avg(0.2)=0.2 < 0.8
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("route_name", "cooking", "avg_dist", "0.2"),
                                         IsMap("route_name", "technology", "avg_dist", "0.6"),
                                         IsMap("route_name", "sports", "avg_dist", "0.6")));
}

TEST_F(SearchFamilyTest, AggregateDialect) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "price", "NUMERIC"});
  Run({"HSET", "d1", "title", "hello world", "price", "10"});
  Run({"HSET", "d2", "title", "goodbye world", "price", "20"});

  // DIALECT 2 should be accepted and ignored (DF always behaves as dialect 2)
  auto resp =
      Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@price", "LIMIT", "0", "10", "DIALECT", "2"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("price", "10"), IsMap("price", "20")));
}

TEST_F(SearchFamilyTest, AggregateDialectWithParams) {
  auto MakeVec = [](float x, float y) -> string {
    string s(2 * sizeof(float), '\0');
    memcpy(s.data(), &x, sizeof(float));
    memcpy(s.data() + sizeof(float), &y, sizeof(float));
    return s;
  };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "price", "NUMERIC", "vec",
       "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"});

  Run({"HSET", "d1", "title", "machine learning", "price", "10", "vec", MakeVec(1.0f, 1.0f)});
  Run({"HSET", "d2", "title", "deep learning", "price", "20", "vec", MakeVec(2.0f, 2.0f)});

  // DIALECT 2 enables parameterized queries with PARAMS
  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @vec $vector AS dist]", "LOAD", "1", "@title",
                   "PARAMS", "2", "vector", MakeVec(1.0f, 1.0f), "SORTBY", "2", "@dist", "ASC",
                   "DIALECT", "2"});
  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(2u));
}

TEST_F(SearchFamilyTest, AggregateApplySimple) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "price", "NUMERIC"});
  Run({"HSET", "d1", "price", "100"});
  Run({"HSET", "d2", "price", "200"});

  // APPLY creates a new computed field
  auto resp = Run(
      {"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@price", "APPLY", "@price * 1.2", "AS", "taxed"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("price", "100", "taxed", "120"),
                                         IsMap("price", "200", "taxed", "240")));
}

TEST_F(SearchFamilyTest, AggregateApplyFieldRename) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "rating", "NUMERIC"});
  Run({"HSET", "d1", "rating", "4.5"});

  // APPLY can rename a field
  auto resp =
      Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@rating", "APPLY", "@rating", "AS", "score"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("rating", "4.5", "score", "4.5")));
}

TEST_F(SearchFamilyTest, AggregateApplyArithmetic) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "NUMERIC", "b", "NUMERIC"});
  Run({"HSET", "d1", "a", "10", "b", "3"});

  // APPLY with multi-field arithmetic
  auto resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "2", "@a", "@b", "APPLY", "(@a - @b) / 2",
                   "AS", "result"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("a", "10", "b", "3", "result", "3.5")));

  // Division by zero gives inf or nan (never -nan), and fractions keep 12 significant digits.
  resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD",  "2",       "@a", "@b", "APPLY",
              "@a / 0",       "AS",  "x", "APPLY", "@a % 0",  "AS", "y",  "APPLY",
              "-(@a % 0)",    "AS",  "w", "APPLY", "@a / @b", "AS", "z"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("a", "10", "b", "3", "x", "inf", "y", "nan", "w",
                                               "nan", "z", "3.33333333333")));

  // Integers print in full across the int64 range.
  resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@a", "APPLY", "-(2 ^ 63)", "AS", "lo",
              "APPLY", "2 ^ 63", "AS", "hi"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(
                        IsMap("a", "10", "lo", "-9223372036854775808", "hi", "9.22337203685e+18")));
}

TEST_F(SearchFamilyTest, AggregateApplyChained) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "distance", "NUMERIC"});
  Run({"HSET", "d1", "distance", "0.4"});
  Run({"HSET", "d2", "distance", "1.2"});

  // Multiple APPLY steps chained (redisvl HybridQuery pattern)
  auto resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@distance", "APPLY",
                   "(2 - @distance) / 2", "AS", "similarity", "APPLY", "@similarity * 0.7", "AS",
                   "weighted", "SORTBY", "2", "@weighted", "DESC"});
  // d1: similarity = (2-0.4)/2 = 0.8, weighted = 0.56
  // d2: similarity = (2-1.2)/2 = 0.4, weighted = 0.28
  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(2u));
}

TEST_F(SearchFamilyTest, AggregateApplyWithSortBy) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "price", "NUMERIC"});
  Run({"HSET", "d1", "price", "100"});
  Run({"HSET", "d2", "price", "200"});
  Run({"HSET", "d3", "price", "50"});

  // APPLY + SORTBY on computed field
  auto resp = Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "@price", "APPLY", "@price * 2", "AS",
                   "doubled", "SORTBY", "2", "@doubled", "DESC", "LIMIT", "0", "2"});
  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(2u));
}

TEST_F(SearchFamilyTest, AggregateApplyMissingSyntax) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "NUMERIC"});
  Run({"HSET", "d1", "a", "1"});

  // APPLY without AS
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*", "APPLY", "@a * 2"}), ErrArg("syntax"));

  // APPLY without expression
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*", "APPLY"}), ErrArg(""));
}

TEST_F(SearchFamilyTest, AggregateKnn) {
  auto MakeVec = [](float x, float y) -> string {
    string s(2 * sizeof(float), '\0');
    memcpy(s.data(), &x, sizeof(float));
    memcpy(s.data() + sizeof(float), &y, sizeof(float));
    return s;
  };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "vec", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"});

  Run({"HSET", "d1", "title", "first", "vec", MakeVec(1.0f, 1.0f)});
  Run({"HSET", "d2", "title", "second", "vec", MakeVec(2.0f, 2.0f)});
  Run({"HSET", "d3", "title", "third", "vec", MakeVec(3.0f, 3.0f)});

  // KNN in FT.AGGREGATE should return results with distance
  // LOAD must come before pipeline steps (SORTBY)
  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @vec $vector AS dist]", "LOAD", "1", "@title",
                   "PARAMS", "2", "vector", MakeVec(1.0f, 1.0f), "SORTBY", "2", "@dist", "ASC",
                   "DIALECT", "2"});
  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  // Should return 2 closest docs (d1 is exact match = distance 0)
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(2u));
}

TEST_F(SearchFamilyTest, AggregateKnnWithFilter) {
  auto MakeVec = [](float x, float y) -> string {
    string s(2 * sizeof(float), '\0');
    memcpy(s.data(), &x, sizeof(float));
    memcpy(s.data() + sizeof(float), &y, sizeof(float));
    return s;
  };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "category", "TAG", "vec", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"});

  Run({"HSET", "d1", "category", "science", "vec", MakeVec(1.0f, 1.0f)});
  Run({"HSET", "d2", "category", "science", "vec", MakeVec(2.0f, 2.0f)});
  Run({"HSET", "d3", "category", "cooking", "vec", MakeVec(3.0f, 3.0f)});

  // KNN with tag filter in FT.AGGREGATE
  auto resp = Run({"FT.AGGREGATE", "idx", "(@category:{science})=>[KNN 2 @vec $vector AS dist]",
                   "LOAD", "1", "@category", "PARAMS", "2", "vector", MakeVec(1.0f, 1.0f), "SORTBY",
                   "2", "@dist", "ASC", "DIALECT", "2"});
  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(1u));
}

TEST_F(SearchFamilyTest, AggregateKnnWithApply) {
  // KNN in FT.AGGREGATE combined with APPLY — core use case for redisvl
  auto MakeVec = [](float x, float y) -> string {
    string s(2 * sizeof(float), '\0');
    memcpy(s.data(), &x, sizeof(float));
    memcpy(s.data() + sizeof(float), &y, sizeof(float));
    return s;
  };

  Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "vec", "VECTOR", "HNSW", "6",
       "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"});

  Run({"HSET", "d1", "title", "first", "vec", MakeVec(1.0f, 1.0f)});
  Run({"HSET", "d2", "title", "second", "vec", MakeVec(2.0f, 2.0f)});
  Run({"HSET", "d3", "title", "third", "vec", MakeVec(3.0f, 3.0f)});

  // KNN + APPLY to compute normalized similarity from distance
  // clang-format off
  auto resp = Run({"FT.AGGREGATE", "idx",
                    "*=>[KNN 3 @vec $vector AS vector_distance]",
                    "LOAD", "1", "@title",
                    "APPLY", "(2 - @vector_distance) / 2", "AS", "similarity",
                    "SORTBY", "2", "@similarity", "DESC", "MAX", "3",
                    "DIALECT", "2",
                    "PARAMS", "2", "vector", MakeVec(1.0f, 1.0f)});
  // clang-format on

  ASSERT_THAT(resp.type, facade::RespExpr::ARRAY);
  // d1 is exact match (distance=0, similarity=1.0), should be first
  EXPECT_THAT(resp.GetVec().size(), testing::Ge(3u));
}

// Verify that BuildRestoreCommand round-trips all HNSW vector parameters
// including TYPE, M, EF_CONSTRUCTION and EF_RUNTIME.
TEST(BuildRestoreCommandTest, HnswVectorPreservesAllParams) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;
  using dfly::search::VectorSimilarity;

  SchemaField field;
  field.type = SchemaField::VECTOR;
  field.flags = 0;
  field.identifier = "embedding";

  SchemaField::VectorParams vparams;
  vparams.use_hnsw = true;
  vparams.dim = 4;
  vparams.sim = VectorSimilarity::COSINE;
  vparams.capacity = 500;
  vparams.hnsw_m = 32;
  vparams.hnsw_ef_construction = 400;
  vparams.hnsw_ef_runtime = 75;
  vparams.hnsw_epsilon = 0.07;
  field.special_params = vparams;

  DocIndex base;
  base.type = DocIndex::HASH;
  base.prefixes = {"doc:"};
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["embedding"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  std::string cmd = info.BuildRestoreCommand();

  // HNSW 16 = 8 key-value pairs:
  // TYPE, DIM, DISTANCE_METRIC, INITIAL_CAP, M, EF_CONSTRUCTION, EF_RUNTIME, EPSILON.
  EXPECT_THAT(cmd, HasSubstr("HNSW 16"));
  EXPECT_THAT(cmd, HasSubstr("TYPE FLOAT32"));
  EXPECT_THAT(cmd, HasSubstr("DIM 4"));
  EXPECT_THAT(cmd, HasSubstr("DISTANCE_METRIC COSINE"));
  EXPECT_THAT(cmd, HasSubstr("INITIAL_CAP 500"));
  EXPECT_THAT(cmd, HasSubstr("M 32"));
  EXPECT_THAT(cmd, HasSubstr("EF_CONSTRUCTION 400"));
  EXPECT_THAT(cmd, HasSubstr("EF_RUNTIME 75"));
  EXPECT_THAT(cmd, HasSubstr("EPSILON 0.07"));
}

// Builds the FT.CREATE restore command for a single vector field of the given algorithm, dtype and
// storage — the shared setup for the data_type round-trip tests below.
static std::string BuildVectorRestoreCommand(bool use_hnsw, dfly::search::VectorDataType dt,
                                             dfly::DocIndex::DataType storage) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;
  using dfly::search::VectorSimilarity;

  SchemaField field;
  field.type = SchemaField::VECTOR;
  field.flags = 0;
  field.identifier = "embedding";

  SchemaField::VectorParams vparams;
  vparams.use_hnsw = use_hnsw;
  vparams.dim = 4;
  vparams.sim = VectorSimilarity::COSINE;
  vparams.data_type = dt;
  vparams.capacity = 500;
  vparams.hnsw_m = 32;
  vparams.hnsw_ef_construction = 400;
  vparams.hnsw_ef_runtime = 75;
  vparams.hnsw_epsilon = 0.07;
  field.special_params = vparams;

  DocIndex base;
  base.type = storage;
  base.prefixes = {"doc:"};
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["embedding"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);
  return info.BuildRestoreCommand();
}

// A FLAT index restores its non-float32 TYPE (and stays FLAT).
TEST(BuildRestoreCommandTest, FlatVectorPreservesDataType) {
  std::string cmd =
      BuildVectorRestoreCommand(false, dfly::search::VectorDataType::INT8, dfly::DocIndex::HASH);
  EXPECT_THAT(cmd, HasSubstr("FLAT"));
  EXPECT_THAT(cmd, HasSubstr("TYPE INT8"));
  EXPECT_THAT(cmd, HasSubstr("DIM 4"));
  EXPECT_THAT(cmd, HasSubstr("DISTANCE_METRIC COSINE"));
}

// An HNSW index restores a non-float32 TYPE.
TEST(BuildRestoreCommandTest, HnswVectorPreservesNonFloat32DataType) {
  std::string cmd =
      BuildVectorRestoreCommand(true, dfly::search::VectorDataType::FLOAT16, dfly::DocIndex::HASH);
  EXPECT_THAT(cmd, HasSubstr("HNSW"));
  EXPECT_THAT(cmd, HasSubstr("TYPE FLOAT16"));
  EXPECT_THAT(cmd, HasSubstr("DIM 4"));
}

// FT.CREATE with a VECTOR FLAT field whose DIM is enormous (e.g. 99999999999)
// used to cause std::bad_alloc inside FlatVectorIndex, leaving a broken
// ShardDocIndex registered.  A subsequent FT.SEARCH would dereference the empty
// optional<FieldIndices> and crash (Abseil: "Use of destroyed hash table.").
//
// The fix rejects the index at parse time when dim * capacity overflows.
TEST_F(SearchFamilyTest, SearchOnIndexWithHugeVectorDim) {
  auto resp = Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "title", "TEXT", "v", "VECTOR",
                   "FLAT", "6", "TYPE", "FLOAT32", "DIM", "99999999999", "DISTANCE_METRIC", "L2"});
  EXPECT_THAT(resp, ErrArg("Vector index initial allocation is too large"));

  // Index must not be registered — FT.SEARCH must report "no such index".
  resp = Run({"FT.SEARCH", "idx", "hello"});
  EXPECT_THAT(resp, ErrArg("idx: no such index"));
}

// The allocation guard must account for the element width, not a fixed float32 layout.
// dim=1000 / capacity=1e6 slips under the old "capacity * (dim+1) floats" bound, yet allocates
// ~8 GiB as FLOAT64 — which used to throw std::bad_alloc and leave a broken ShardDocIndex.
TEST_F(SearchFamilyTest, FlatWideDtypeAllocationGuard) {
  auto resp = Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "v", "VECTOR", "FLAT", "8", "TYPE",
                   "FLOAT64", "DIM", "1000", "INITIAL_CAP", "1000000", "DISTANCE_METRIC", "L2"});
  EXPECT_THAT(resp, ErrArg("Vector index initial allocation is too large"));

  resp = Run({"FT.SEARCH", "idx", "*"});
  EXPECT_THAT(resp, ErrArg("idx: no such index"));
}

// Verify that BuildRestoreCommand preserves WITHSUFFIXTRIE for TEXT fields.
TEST(BuildRestoreCommandTest, TextWithSuffixTriePreserved) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;

  SchemaField field;
  field.type = SchemaField::TEXT;
  field.flags = 0;
  field.identifier = "title";
  field.special_params = SchemaField::TextParams{.with_suffixtrie = true};

  DocIndex base;
  base.type = DocIndex::HASH;
  base.prefixes = {"doc:"};
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["title"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  EXPECT_THAT(info.BuildRestoreCommand(), HasSubstr("WITHSUFFIXTRIE"));
}

// Verify that BuildRestoreCommand preserves TEXT stemming options.
TEST(BuildRestoreCommandTest, TextNoStemPreserved) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;

  SchemaField field;
  field.type = SchemaField::TEXT;
  field.flags = 0;
  field.identifier = "title";
  field.special_params = SchemaField::TextParams{.no_stem = true};

  DocIndex base;
  base.type = DocIndex::HASH;
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["title"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  EXPECT_THAT(info.BuildRestoreCommand(), HasSubstr("NOSTEM"));
}

TEST(BuildRestoreCommandTest, TextWeightPreserved) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::SchemaField;

  SchemaField field;
  field.type = SchemaField::TEXT;
  field.flags = 0;
  field.identifier = "title";
  field.special_params = SchemaField::TextParams{.weight = 3.5};

  DocIndex base;
  base.type = DocIndex::HASH;
  base.schema.fields["title"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  EXPECT_THAT(info.BuildRestoreCommand(), HasSubstr("WEIGHT 3.500000"));
}

// Doubles that the six-digit forms would round are written so that they read back exactly.
TEST(BuildRestoreCommandTest, DoublesReadBackExactly) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;

  SchemaField::TextParams tparams;
  tparams.weight = 0.0000004;
  SchemaField::VectorParams vparams;
  vparams.use_hnsw = true;
  vparams.dim = 2;
  vparams.hnsw_epsilon = 0.0123456789;

  DocIndex base;
  base.type = DocIndex::HASH;
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["t"] = {SchemaField::TEXT, 0, "t", tparams};
  base.schema.fields["v"] = {SchemaField::VECTOR, 0, "v", vparams, 1};

  DocIndexInfo info;
  info.base_index = std::move(base);
  std::string cmd = info.BuildRestoreCommand();
  EXPECT_THAT(cmd, HasSubstr("WEIGHT 4e-7"));
  EXPECT_THAT(cmd, HasSubstr("EPSILON 0.0123456789"));
}

// Verify that BuildRestoreCommand preserves WITHSUFFIXTRIE for TAG fields.
TEST(BuildRestoreCommandTest, TagWithSuffixTriePreserved) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;

  SchemaField field;
  field.type = SchemaField::TAG;
  field.flags = 0;
  field.identifier = "tags";
  field.special_params = SchemaField::TagParams{.separator = ',', .with_suffixtrie = true};

  DocIndex base;
  base.type = DocIndex::HASH;
  base.prefixes = {"doc:"};
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.schema.fields["tags"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  std::string cmd = info.BuildRestoreCommand();
  EXPECT_THAT(cmd, HasSubstr("WITHSUFFIXTRIE"));
  EXPECT_THAT(cmd, HasSubstr("SEPARATOR"));
}

// Verify that BuildRestoreCommand preserves index-level search options.
TEST(BuildRestoreCommandTest, IndexOptionsPreserved) {
  using dfly::DocIndex;
  using dfly::DocIndexInfo;
  using dfly::search::IndicesOptions;
  using dfly::search::SchemaField;

  SchemaField field;
  field.type = SchemaField::TEXT;
  field.flags = 0;
  field.identifier = "title";

  DocIndex base;
  base.type = DocIndex::HASH;
  base.options = IndicesOptions(absl::flat_hash_set<std::string>{});
  base.options.no_offsets = true;
  base.schema.default_language = "german";
  base.schema.language_field = "lang";
  base.schema.fields["title"] = std::move(field);

  DocIndexInfo info;
  info.base_index = std::move(base);

  std::string cmd = info.BuildRestoreCommand();
  EXPECT_THAT(cmd, HasSubstr("NOOFFSETS"));
  EXPECT_THAT(cmd, HasSubstr("LANGUAGE german"));
  EXPECT_THAT(cmd, HasSubstr("LANGUAGE_FIELD lang"));
}

// Verify that FT.INFO returns all VECTOR field parameters.
TEST_F(SearchFamilyTest, InfoIndexVectorParams) {
  EXPECT_EQ(Run({"ft.create",
                 "idx",
                 "ON",
                 "HASH",
                 "PREFIX",
                 "1",
                 "doc:",
                 "SCHEMA",
                 "embedding",
                 "VECTOR",
                 "HNSW",
                 "16",
                 "TYPE",
                 "FLOAT32",
                 "DIM",
                 "4",
                 "DISTANCE_METRIC",
                 "COSINE",
                 "M",
                 "16",
                 "EF_CONSTRUCTION",
                 "200",
                 "EF_RUNTIME",
                 "150",
                 "INITIAL_CAP",
                 "500",
                 "EPSILON",
                 "0.07"}),
            "OK");

  auto info = Run({"ft.info", "idx"});

  auto vector_field_matcher =
      IsArray("identifier", "embedding", "attribute", "embedding", "type", "VECTOR", "algorithm",
              "HNSW", "data_type", "FLOAT32", "dim", IntArg(4), "distance_metric", "COSINE",
              "initial_cap", IntArg(500), "M", IntArg(16), "ef_construction", IntArg(200),
              "ef_runtime", IntArg(150), "epsilon", "0.07");

  EXPECT_THAT(info, IsArray(_, _, _, _, _, _, "attributes", IsArray(vector_field_matcher), _, _, _,
                            _, _, _));

  // RESP3 makes the attribute a map with a flags list, and epsilon a double.
  Run({"HELLO", "3"});
  auto vector_field_map = IsResp3Map(
      "identifier", "embedding", "attribute", "embedding", "type", "VECTOR", "algorithm", "HNSW",
      "data_type", "FLOAT32", "dim", IntArg(4), "distance_metric", "COSINE", "initial_cap",
      IntArg(500), "M", IntArg(16), "ef_construction", IntArg(200), "ef_runtime", IntArg(150),
      "epsilon", AllOf(ArgType(RespExpr::DOUBLE), DoubleArg(0.07)), "flags", IsResp3Array());
  EXPECT_THAT(Run({"ft.info", "idx"}),
              IsResp3Map("index_name", _, "index_definition", _, "index_options", _, "attributes",
                         IsResp3Array(vector_field_map), "num_docs", _, "indexing", _,
                         "percent_indexed", _));
}

TEST_F(SearchFamilyTest, VectorEpsilonValidation) {
  EXPECT_EQ(Run({"FT.CREATE", "idx_hnsw_zero", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                 "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "0"}),
            "OK");
  EXPECT_THAT(Run({"FT.CREATE", "idx_hnsw_neg", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                   "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "-0.1"}),
              ErrArg("Parse error"));
  EXPECT_EQ(Run({"FT.CREATE", "idx_hnsw_5000", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                 "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "5000"}),
            "OK");
  EXPECT_THAT(Run({"FT.CREATE", "idx_hnsw_big", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                   "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "2000000"}),
              ErrArg("Parse error"));
  EXPECT_THAT(Run({"FT.CREATE", "idx_flat_eps", "ON", "HASH", "SCHEMA", "v", "VECTOR", "FLAT", "8",
                   "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "0.1"}),
              ErrArg("Parse error"));
  EXPECT_THAT(Run({"FT.CREATE", "idx_hnsw_inf", "ON", "HASH", "SCHEMA", "v", "VECTOR", "HNSW", "8",
                   "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "EPSILON", "inf"}),
              ErrArg("Parse error"));
}

// Verify that FT.INFO returns TAG field parameters: SEPARATOR and CASESENSITIVE.
TEST_F(SearchFamilyTest, InfoIndexTagParams) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "tags", "TAG",
                 "SEPARATOR", "|", "CASESENSITIVE", "WITHSUFFIXTRIE"}),
            "OK");

  auto info = Run({"ft.info", "idx"});

  auto tag_field_matcher = IsArray("identifier", "tags", "attribute", "tags", "type", "TAG",
                                   "SEPARATOR", "|", "CASESENSITIVE", "WITHSUFFIXTRIE");

  EXPECT_THAT(
      info, IsArray(_, _, _, _, _, _, "attributes", IsArray(tag_field_matcher), _, _, _, _, _, _));
}

// Verify that FT.INFO returns TEXT field parameter: WITHSUFFIXTRIE.
TEST_F(SearchFamilyTest, InfoIndexTextParams) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT",
                 "WITHSUFFIXTRIE"}),
            "OK");

  auto info = Run({"ft.info", "idx"});

  auto text_field_matcher = IsArray("identifier", "title", "attribute", "title", "type", "TEXT",
                                    "WEIGHT", "1", "WITHSUFFIXTRIE");

  EXPECT_THAT(
      info, IsArray(_, _, _, _, _, _, "attributes", IsArray(text_field_matcher), _, _, _, _, _, _));
}

// Verify that FT.INFO returns stopwords_list as top-level field when explicitly set.
TEST_F(SearchFamilyTest, InfoIndexStopwords) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "STOPWORDS", "2", "the",
                 "a", "SCHEMA", "title", "TEXT"}),
            "OK");

  auto info = Run({"ft.info", "idx"});

  EXPECT_THAT(info, IsArray(_, _, _, _, _, _, _, _, "num_docs", _, "stopwords_list",
                            IsUnordArray("the", "a"), _, _, _, _));
}

// Verify that stopwords_list is absent when STOPWORDS was not explicitly set.
TEST_F(SearchFamilyTest, InfoIndexDefaultStopwordsOmitted) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"}),
      "OK");

  auto info = Run({"ft.info", "idx"});

  // Collection size is 7 (no stopwords_list field).
  EXPECT_THAT(info, IsArray(_, _, _, _, _, _, _, _, "num_docs", _, "indexing", _, _, _));
}

// TEXT fields stem by default; any morphological form matches the full set.
TEST_F(SearchFamilyTest, StemmingDefault) {
  Run({"FT.CREATE", "idx", "SCHEMA", "text", "TEXT"});
  Run({"HSET", "t:n0", "text", "machine learning fundamentals"});
  Run({"HSET", "t:n1", "text", "deep learning advanced"});
  Run({"HSET", "t:n2", "text", "I will learn tomorrow"});
  Run({"HSET", "t:n3", "text", "she learned yesterday"});

  for (auto q : {"learn", "learning", "learns", "learned", "LEARNING"}) {
    EXPECT_THAT(Run({"FT.SEARCH", "idx", absl::StrCat("@text:(", q, ")")}),
                AreDocIds("t:n0", "t:n1", "t:n2", "t:n3"))
        << "query: " << q;
  }
}

// NOSTEM disables stemming for the field; queries match literal tokens only.
TEST_F(SearchFamilyTest, StemmingNoStemAttribute) {
  Run({"FT.CREATE", "idx", "SCHEMA", "text", "TEXT", "NOSTEM"});
  Run({"HSET", "d:1", "text", "machine learning"});
  Run({"HSET", "d:2", "text", "I will learn"});
  Run({"HSET", "d:3", "text", "she learned yesterday"});

  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@text:(learn)"}), AreDocIds("d:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@text:(learning)"}), AreDocIds("d:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@text:(learned)"}), AreDocIds("d:3"));
}

// FT.AGGREGATE reuses the FT.SEARCH query path, so the initial filter stems.
TEST_F(SearchFamilyTest, StemmingAggregateQueryFilter) {
  Run({"FT.CREATE", "agg_idx", "SCHEMA", "text", "TEXT"});
  Run({"HSET", "a:0", "text", "machine learning fundamentals"});
  Run({"HSET", "a:1", "text", "deep learning advanced"});
  Run({"HSET", "a:2", "text", "I will learn tomorrow"});
  Run({"HSET", "a:3", "text", "she learned yesterday"});
  Run({"HSET", "a:4", "text", "totally unrelated"});

  auto resp = Run({"FT.AGGREGATE", "agg_idx", "@text:(learning)", "GROUPBY", "0", "REDUCE", "COUNT",
                   "0", "AS", "cnt"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("cnt", "4")));
}

// GROUPBY operates on raw field values; morphological variants stay distinct.
TEST_F(SearchFamilyTest, StemmingAggregateGroupbyKeepsRaw) {
  Run({"FT.CREATE", "agg_grp_idx", "SCHEMA", "tag", "TAG", "text", "TEXT"});
  Run({"HSET", "g:1", "tag", "learning", "text", "irrelevant"});
  Run({"HSET", "g:2", "tag", "learn", "text", "irrelevant"});
  Run({"HSET", "g:3", "tag", "learned", "text", "irrelevant"});

  auto resp = Run({"FT.AGGREGATE", "agg_grp_idx", "*", "GROUPBY", "1", "@tag", "REDUCE", "COUNT",
                   "0", "AS", "n"});
  EXPECT_THAT(resp, IsUnordArrayWithSize(IsMap("tag", "learning", "n", "1"),
                                         IsMap("tag", "learn", "n", "1"),
                                         IsMap("tag", "learned", "n", "1")));
}

// End-to-end reproduction of issue #7294: FT.SEARCH with a quoted phrase enforces adjacency.
TEST_F(SearchFamilyTest, PhraseQueryIssue7294) {
  Run({"FT.CREATE", "idx_phrase", "SCHEMA", "t", "TEXT", "NOSTEM"});

  Run({"HSET", "p:1", "t", "machine learning algorithm"});  // adjacent, in order
  Run({"HSET", "p:2", "t", "learning machine works"});      // reversed order
  Run({"HSET", "p:3", "t", "machine learning"});            // adjacent, exact

  // Bare terms: AND-match, all three docs.
  EXPECT_THAT(Run({"FT.SEARCH", "idx_phrase", "machine learning"}), AreDocIds("p:1", "p:2", "p:3"));

  // Quoted phrase: only adjacent, in-order matches.
  EXPECT_THAT(Run({"FT.SEARCH", "idx_phrase", "\"machine learning\""}), AreDocIds("p:1", "p:3"));
}

// A parenthesized field condition must accept the same atoms as the bare `@field:...` form
// (quoted phrase, prefix/suffix/infix affix), including when combined with other clauses.
TEST_F(SearchFamilyTest, ParenthesizedFieldCondition) {
  Run({"FT.CREATE", "idx_paren", "SCHEMA", "prefix", "TEXT", "NOSTEM", "key", "TAG"});

  Run({"HSET", "doc:1", "prefix", "hello world", "key", "doc1"});
  Run({"HSET", "doc:2", "prefix", "goodbye", "key", "doc2"});

  // Bare and parenthesized phrase forms return identical results.
  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", R"(@prefix:"hello")"}), AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", R"(@prefix:("hello"))"}), AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", R"((@prefix:("hello")))"}), AreDocIds("doc:1"));

  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", "@prefix:(hel*)"}), AreDocIds("doc:1"));

  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", R"((@prefix:("hello") @key:{doc1}))"}),
              AreDocIds("doc:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx_paren", R"((@prefix:("hello") @key:{doc2}))"}), kNoResults);
}

// Glob wildcards via `w'...'`: `*` matches any run of characters, `?` exactly one. Supported on
// TEXT fields, globally, and inside tag braces.
TEST_F(SearchFamilyTest, WildcardQuery) {
  Run({"FT.CREATE", "wq", "SCHEMA", "t", "TEXT", "NOSTEM", "tag", "TAG"});
  Run({"HSET", "t:1", "t", "hello", "tag", "hello"});
  Run({"HSET", "t:2", "t", "help", "tag", "help"});
  Run({"HSET", "t:3", "t", "hero", "tag", "hero"});
  Run({"HSET", "t:4", "t", "shell", "tag", "shell"});

  EXPECT_THAT(Run({"FT.SEARCH", "wq", "w'hel*'"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "w'*llo'"}), AreDocIds("t:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "w'*ell*'"}), AreDocIds("t:1", "t:4"));
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "w'h?llo'"}), AreDocIds("t:1"));
  // he?? is two single-char wildcards; raw string keeps it literal without a ??' trigraph.
  EXPECT_THAT(Run({"FT.SEARCH", "wq", R"(@t:w'he??')"}), AreDocIds("t:2", "t:3"));

  // The pattern is case-insensitive; the marker is not -- an uppercase W is a plain term.
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "w'HEL*'"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "W'hel*'"}), kNoResults);

  EXPECT_THAT(Run({"FT.SEARCH", "wq", "@tag:{w'hel*'}"}), AreDocIds("t:1", "t:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "wq", "@tag:{w'*ell*'}"}), AreDocIds("t:1", "t:4"));
}

// `?` matches a whole UTF-8 codepoint (not a single byte), and results are identical with a suffix
// trie present (which adds an early-exit path to wildcard matching).
TEST_F(SearchFamilyTest, WildcardUnicode) {
  Run({"FT.CREATE", "wu", "SCHEMA", "t", "TEXT", "NOSTEM", "WITHSUFFIXTRIE", "tag", "TAG",
       "WITHSUFFIXTRIE"});
  Run({"HSET", "u:1", "t", "кіт", "tag", "кіт"});  // 3 codepoints, 6 bytes
  Run({"HSET", "u:2", "t", "кит", "tag", "кит"});  // differs in the middle codepoint
  Run({"HSET", "u:3", "t", "café", "tag", "café"});

  // `?` spans one codepoint: к?т matches both к_т words, ?іт only the one ending in іт.
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'к?т'"}), AreDocIds("u:1", "u:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'?іт'"}), AreDocIds("u:1"));
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'caf?'"}), AreDocIds("u:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'кіт'"}), AreDocIds("u:1"));

  // `*` runs and the tag-brace form behave the same with the suffix trie.
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'к*т'"}), AreDocIds("u:1", "u:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "@tag:{w'к?т'}"}), AreDocIds("u:1", "u:2"));

  // Early-exit: a literal segment absent from every term yields no match.
  EXPECT_THAT(Run({"FT.SEARCH", "wu", "w'*xyz*'"}), kNoResults);
}

// NOOFFSETS index-level flag is accepted by FT.CREATE and round-trips through FT.INFO.
TEST_F(SearchFamilyTest, NoOffsetsFlagSurface) {
  Run({"FT.CREATE", "no_off_idx", "NOOFFSETS", "SCHEMA", "body", "TEXT", "title", "TEXT"});

  auto info = Run({"FT.INFO", "no_off_idx"});
  EXPECT_THAT(info,
              IsArray(_, _, _, _, "index_options", IsArray("NOOFFSETS"), _, _, _, _, _, _, _, _));

  // Ordinary AND queries don't need offsets and must still work.
  Run({"HSET", "h:1", "body", "machine learning algorithm"});
  Run({"HSET", "h:2", "body", "learning machine works"});
  EXPECT_THAT(Run({"FT.SEARCH", "no_off_idx", "machine learning"}), AreDocIds("h:1", "h:2"));

  // Without positions a phrase matches its words in any order, and a bare one across fields.
  Run({"HSET", "h:3", "title", "machine", "body", "learning"});
  EXPECT_THAT(Run({"FT.SEARCH", "no_off_idx", R"("learning machine")"}),
              AreDocIds("h:1", "h:2", "h:3"));
  EXPECT_THAT(Run({"FT.SEARCH", "no_off_idx", R"(@body:"learning machine")"}),
              AreDocIds("h:1", "h:2"));

  // Its words are taken as written, and WITHSCORES ranks the matches.
  EXPECT_THAT(Run({"FT.SEARCH", "no_off_idx", R"("learning machines")"}), kNoResults);
  EXPECT_THAT(Run({"FT.SEARCH", "no_off_idx", R"("learning machine")", "NOCONTENT", "WITHSCORES",
                   "LIMIT", "0", "1"}),
              RespElementsAre(IntArg(3), "h:3", _));
}

// Default index (no NOOFFSETS) has an empty index_options array.
TEST_F(SearchFamilyTest, NoOffsetsAbsentByDefault) {
  Run({"FT.CREATE", "default_idx", "SCHEMA", "body", "TEXT"});
  auto info = Run({"FT.INFO", "default_idx"});
  EXPECT_THAT(info,
              IsArray(_, _, _, _, "index_options", RespArray(IsEmpty()), _, _, _, _, _, _, _, _));
}

// FT.INFO replies with a flat array under RESP2 and with a map under RESP3; FT._LIST with a set.
TEST_F(SearchFamilyTest, FtInfoResp2AndResp3) {
  Run({"FT.CREATE", "idx", "ON", "JSON", "PREFIX", "1", "d:", "SCHEMA", "$.id", "AS", "id", "TAG",
       "$.t", "AS", "t", "TEXT", "WEIGHT", "2.5", "SORTABLE"});

  EXPECT_THAT(Run({"FT.INFO", "idx"}),
              IsArray("index_name", "idx", "index_definition",
                      IsArray("key_type", "JSON", "prefixes", IsArray("d:"), "default_score", 1),
                      "index_options", RespArray(IsEmpty()), "attributes",
                      IsArray(IsArray("identifier", "$.id", "attribute", "id", "type", "TAG",
                                      "SEPARATOR", ""),
                              IsArray("identifier", "$.t", "attribute", "t", "type", "TEXT",
                                      "WEIGHT", "2.5", "SORTABLE", "UNF")),
                      "num_docs", _, "indexing", IntArg(0), "percent_indexed", "1"));

  // Each attribute is a map too, with its flags in a list.
  Run({"HELLO", "3"});
  auto is_double = [](double d) { return AllOf(ArgType(RespExpr::DOUBLE), DoubleArg(d)); };
  EXPECT_THAT(
      Run({"FT.INFO", "idx"}),
      IsResp3Map(
          "index_name", "idx", "index_definition",
          IsResp3Map("key_type", "JSON", "prefixes", IsResp3Array("d:"), "default_score", 1),
          "index_options", IsResp3Array(), "attributes",
          IsResp3Array(IsResp3Map("identifier", "$.id", "attribute", "id", "type", "TAG",
                                  "SEPARATOR", "", "flags", IsResp3Array()),
                       IsResp3Map("identifier", "$.t", "attribute", "t", "type", "TEXT", "WEIGHT",
                                  is_double(2.5), "flags", IsResp3Array("SORTABLE", "UNF"))),
          "num_docs", _, "indexing", IntArg(0), "percent_indexed", is_double(1)));
  EXPECT_THAT(Run({"FT._LIST"}), IsResp3Set("idx"));
}

// FT.INFO surfaces NOSTEM per-attribute and language in index_definition.
TEST_F(SearchFamilyTest, StemmingInfoSurface) {
  Run({"FT.CREATE", "info_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT",
       "body", "TEXT", "NOSTEM"});

  auto info = Run({"FT.INFO", "info_idx"});
  auto title_matcher =
      IsArray("identifier", "title", "attribute", "title", "type", "TEXT", "WEIGHT", "1");
  auto body_matcher =
      IsArray("identifier", "body", "attribute", "body", "type", "TEXT", "WEIGHT", "1", "NOSTEM");
  auto definition = IsArray("key_type", "HASH", "prefixes", IsArray("doc:"), "default_score", 1);
  EXPECT_THAT(info, IsArray(_, _, _, definition, _, _, "attributes",
                            IsUnordArray(title_matcher, body_matcher), _, _, _, _, _, _));
}

// LANGUAGE selects the algorithm; German Porter unifies Haus / Häuser / Hauses.
TEST_F(SearchFamilyTest, StemmingMultilang) {
  Run({"FT.CREATE", "de_idx", "LANGUAGE", "german", "SCHEMA", "body", "TEXT"});
  Run({"HSET", "d:1", "body", "viele Häuser hier"});
  Run({"HSET", "d:2", "body", "ein altes Haus"});
  Run({"HSET", "d:3", "body", "des Hauses Wert"});
  Run({"HSET", "d:4", "body", "etwas anderes"});

  for (auto q : {"Haus", "Häuser", "Hauses"}) {
    EXPECT_THAT(Run({"FT.SEARCH", "de_idx", absl::StrCat("@body:(", q, ")")}),
                AreDocIds("d:1", "d:2", "d:3"))
        << "query: " << q;
  }

  // Unsupported language is rejected at FT.CREATE.
  EXPECT_THAT(Run({"FT.CREATE", "bad", "LANGUAGE", "klingon", "SCHEMA", "t", "TEXT"}),
              ErrArg("Unsupported language"));
}

// LANGUAGE_FIELD selects the stemmer per-doc from a hash attribute.
TEST_F(SearchFamilyTest, StemmingLanguageFieldPerDoc) {
  Run({"FT.CREATE", "lf_idx", "LANGUAGE", "english", "LANGUAGE_FIELD", "lang", "SCHEMA", "body",
       "TEXT", "lang", "TEXT", "NOSTEM"});

  Run({"HSET", "d:en", "body", "machine learning", "lang", "english"});
  Run({"HSET", "d:de", "body", "viele Häuser", "lang", "german"});
  Run({"HSET", "d:fallback", "body", "she learned"});  // no lang -> schema default

  // English Porter stems "learning" and "learned" to "learn".
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "@body:(learn)"}), AreDocIds("d:en", "d:fallback"));

  // German Porter stems "Häuser" to "Haus" for d:de.
  EXPECT_THAT(Run({"FT.SEARCH", "lf_idx", "@body:(Haus)"}), AreDocIds("d:de"));

  // FT.INFO exposes language_field.
  auto info = Run({"FT.INFO", "lf_idx"});
  auto definition = IsArray("key_type", "HASH", "prefixes", RespArray(IsEmpty()), "language_field",
                            "lang", "default_score", 1);
  EXPECT_THAT(info, IsArray(_, _, _, definition, _, _, _, _, _, _, _, _, _, _));
}

// Verify that BM25 text scores survive document expiration correctly:
// expired docs must not cause score injection into wrong documents.
TEST_F(SearchFamilyTest, SearchWithScoresExpiredDoc) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");

  Run({"hset", "d:1", "title", "hello world hello"});
  Run({"hset", "d:2", "title", "hello there"});
  Run({"hset", "d:3", "title", "hello universe"});
  Run({"pexpire", "d:2", "50"});

  // All 3 docs match before expiry
  auto resp = Run({"ft.search", "i1", "hello", "WITHSCORES"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  // With WITHSCORES: [total, key, score, fields, key, score, fields, ...]
  // Each doc takes 3 slots (key + score + field-array), plus 1 for total
  EXPECT_GE(results.size(), 1 + 3 * 3u);

  // Wait for d:2 to expire
  AdvanceTime(60);
  ThisFiber::SleepFor(5ms);

  // Now only d:1 and d:3 should match; scores must be positive and assigned to correct docs
  resp = Run({"ft.search", "i1", "hello", "WITHSCORES"});
  results = resp.GetVec();
  ASSERT_GE(results.size(), 1 + 3 * 2u);

  // First element is total hits count
  EXPECT_THAT(results[0], IntArg(2));

  // Verify each returned doc has a positive score (not 0, not misassigned)
  for (size_t i = 1; i < results.size(); i += 3) {
    std::string key = results[i].GetString();
    std::string score_str = results[i + 1].GetString();
    double score = std::stod(score_str);
    EXPECT_GT(score, 0.0) << "Doc " << key << " should have positive BM25 score";
    EXPECT_TRUE(key == "d:1" || key == "d:3") << "Unexpected key: " << key;
  }

  Run({"flushall"});
}

// Verify ADDSCORES injects __score in FT.AGGREGATE and survives GROUPBY + REDUCE SUM
TEST_F(SearchFamilyTest, AggregateAddScoresGroupBy) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "category", "TAG"}),
            "OK");

  // Two docs in category "a", one in "b" — all match "hello"
  Run({"hset", "d:1", "title", "hello world hello", "category", "a"});
  Run({"hset", "d:2", "title", "hello there", "category", "a"});
  Run({"hset", "d:3", "title", "hello universe", "category", "b"});

  // ADDSCORES should inject __score, then GROUPBY + REDUCE SUM aggregates them
  auto resp = Run({"ft.aggregate", "i1", "hello", "ADDSCORES", "GROUPBY", "1", "@category",
                   "REDUCE", "SUM", "1", "@__score", "AS", "total_score"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();

  // FT.AGGREGATE returns [count, group1, group2, ...] — skip element [0]
  ASSERT_GE(results.size(), 3u);  // count + 2 groups

  // Parse groups: extract (category -> total_score)
  std::map<std::string, double> group_scores;
  for (size_t g = 1; g < results.size(); g++) {
    auto group_vec = results[g].GetVec();
    std::string cat;
    double total = 0;
    for (size_t j = 0; j < group_vec.size(); j += 2) {
      auto key = group_vec[j].GetString();
      if (key == "category")
        cat = group_vec[j + 1].GetString();
      else if (key == "total_score")
        total = std::stod(group_vec[j + 1].GetString());
    }
    ASSERT_FALSE(cat.empty());
    group_scores[cat] = total;
  }

  ASSERT_EQ(group_scores.size(), 2u);
  EXPECT_GT(group_scores["a"], 0.0) << "Group 'a' should have positive total score";
  EXPECT_GT(group_scores["b"], 0.0) << "Group 'b' should have positive total score";
  // Group "a" has 2 docs matching "hello", group "b" has 1 — sum should be higher
  EXPECT_GT(group_scores["a"], group_scores["b"])
      << "Group with more matching docs should have higher total score";
}

// Verify WITHSCORES returns positive BM25 scores for basic text search
TEST_F(SearchFamilyTest, SearchWithScoresBasic) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");

  Run({"hset", "d:1", "title", "hello world hello hello"});  // TF=3
  Run({"hset", "d:2", "title", "hello there"});              // TF=1

  auto resp = Run({"ft.search", "i1", "hello", "WITHSCORES"});
  auto results = resp.GetVec();
  // [total_hits, key, score, fields, key, score, fields]
  ASSERT_GE(results.size(), 1 + 3 * 2u);
  EXPECT_THAT(results[0], IntArg(2));

  // Collect (key -> score)
  std::map<std::string, double> scores;
  for (size_t i = 1; i < results.size(); i += 3) {
    scores[results[i].GetString()] = std::stod(results[i + 1].GetString());
  }

  EXPECT_GT(scores["d:1"], 0.0);
  EXPECT_GT(scores["d:2"], 0.0);
  // d:1 has higher TF -> should score higher
  EXPECT_GT(scores["d:1"], scores["d:2"]) << "Doc with higher TF should score higher";
}

// A per-term weight inside a field group must parse, stay scoped to the field, and boost the
// score of docs matching the weighted term (the shape emitted when weighting individual words).
TEST_F(SearchFamilyTest, SearchPerTermWeightInFieldGroup) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "body", "TEXT"}),
            "OK");
  Run({"hset", "d:1", "title", "machine", "body", "z"});
  Run({"hset", "d:2", "title", "learning", "body", "z"});
  Run({"hset", "d:3", "title", "unrelated", "body", "machine learning"});

  auto collect = [&](std::string_view query) {
    auto resp = Run({"ft.search", "i1", query, "NOCONTENT", "WITHSCORES", "DIALECT", "2"});
    std::map<std::string, double> scores;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      scores[vals[i].GetString()] = std::stod(vals[i + 1].GetString());
    return scores;
  };

  auto scores = collect("@title:(machine=>{$weight:3.0} | learning)");
  // d:1 and d:2 match via title; d:3 has the words only in body -> field scoping excludes it.
  ASSERT_EQ(scores.size(), 2u);
  EXPECT_FALSE(scores.contains("d:3"));
  ASSERT_TRUE(scores.contains("d:1") && scores.contains("d:2"));
  // Weighting "machine" 3x boosts the otherwise-symmetric d:1 above d:2. Use at() so a missing
  // key fails loudly instead of operator[] inserting a default score.
  EXPECT_GT(scores.at("d:1"), scores.at("d:2"));
}

// Verify ADDSCORES injects __score for simple (non-KNN) FT.AGGREGATE
TEST_F(SearchFamilyTest, AggregateAddScoresSimple) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");

  Run({"hset", "d:1", "title", "hello world hello hello"});  // TF=3
  Run({"hset", "d:2", "title", "hello there"});              // TF=1
  Run({"hset", "d:3", "title", "goodbye world"});            // no match

  auto resp = Run({"ft.aggregate", "i1", "hello", "ADDSCORES", "SORTBY", "2", "@__score", "DESC"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();

  // FT.AGGREGATE returns [count, result1, result2, ...] — skip element [0]
  ASSERT_GE(results.size(), 3u);  // count + 2 results

  // Results should be sorted descending by __score
  auto first = results[1].GetVec();
  auto second = results[2].GetVec();

  // Find __score values
  double score1 = 0, score2 = 0;
  for (size_t j = 0; j < first.size(); j += 2) {
    if (first[j].GetString() == "__score")
      score1 = std::stod(first[j + 1].GetString());
  }
  for (size_t j = 0; j < second.size(); j += 2) {
    if (second[j].GetString() == "__score")
      score2 = std::stod(second[j + 1].GetString());
  }

  EXPECT_GT(score1, 0.0) << "First result should have positive score";
  EXPECT_GT(score2, 0.0) << "Second result should have positive score";
  EXPECT_GE(score1, score2) << "Results should be sorted by score DESC";
}

TEST_F(SearchFamilyTest, FtSearchScorerBM25StdTanh) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto search_scores = [&](std::initializer_list<std::string_view> extra_args) {
    std::vector<std::string> cmd{"ft.search", "idx", "hello", "NOCONTENT", "WITHSCORES"};
    for (std::string_view arg : extra_args)
      cmd.emplace_back(arg);

    auto resp = Run(absl::Span<const std::string>(cmd));
    EXPECT_THAT(resp, ArgType(RespExpr::ARRAY));

    std::map<std::string, double> scores;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      scores[vals[i].GetString()] = std::stod(vals[i + 1].GetString());
    return scores;
  };

  auto raw = search_scores({"SCORER", "BM25STD"});
  auto tanh_default = search_scores({"SCORER", "BM25STD.TANH"});
  auto tanh_custom = search_scores({"SCORER", "BM25STD.TANH", "BM25STD_TANH_FACTOR", "20"});
  auto factor_ignored = search_scores({"SCORER", "BM25STD", "BM25STD_TANH_FACTOR", "20"});

  ASSERT_EQ(raw.size(), 2u);
  EXPECT_EQ(raw, factor_ignored);
  for (const auto& [key, score] : raw) {
    EXPECT_NEAR(tanh_default[key], std::tanh(score / 4), 1e-6);
    EXPECT_NEAR(tanh_custom[key], std::tanh(score / 20), 1e-6);
  }
  EXPECT_GT(tanh_default["d:1"], tanh_default["d:2"]);
}

TEST_F(SearchFamilyTest, FtSearchScorerBM25StdNorm) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto search_scores = [&](std::initializer_list<std::string_view> extra_args) {
    std::vector<std::string> cmd{"ft.search", "idx", "hello", "NOCONTENT", "WITHSCORES"};
    for (std::string_view arg : extra_args)
      cmd.emplace_back(arg);

    auto resp = Run(absl::Span<const std::string>(cmd));
    EXPECT_THAT(resp, ArgType(RespExpr::ARRAY));

    std::map<std::string, double> scores;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      scores[vals[i].GetString()] = std::stod(vals[i + 1].GetString());
    return scores;
  };

  auto raw = search_scores({"SCORER", "BM25STD"});
  auto norm = search_scores({"SCORER", "BM25STD.NORM"});

  ASSERT_EQ(raw.size(), 2u);
  ASSERT_EQ(norm.size(), raw.size());
  double max_raw = std::max_element(raw.begin(), raw.end(), [](const auto& a, const auto& b) {
                     return a.second < b.second;
                   })->second;
  for (const auto& [key, score] : raw)
    EXPECT_NEAR(norm[key], score / max_raw, 1e-5);
  EXPECT_DOUBLE_EQ(norm["d:1"], 1.0);
  EXPECT_GT(norm["d:2"], 0.0);
}

TEST_F(SearchFamilyTest, FtSearchBM25StdNormLimitStable) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto full =
      Run({"ft.search", "idx", "hello", "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD.NORM"});
  auto limited = Run({"ft.search", "idx", "hello", "NOCONTENT", "WITHSCORES", "SCORER",
                      "BM25STD.NORM", "LIMIT", "0", "1"});
  ASSERT_THAT(full, ArgType(RespExpr::ARRAY));
  ASSERT_THAT(limited, ArgType(RespExpr::ARRAY));
  ASSERT_GE(full.GetVec().size(), 3u);
  ASSERT_GE(limited.GetVec().size(), 3u);

  EXPECT_EQ(full.GetVec()[1].GetString(), limited.GetVec()[1].GetString());
  EXPECT_DOUBLE_EQ(std::stod(full.GetVec()[2].GetString()),
                   std::stod(limited.GetVec()[2].GetString()));
}

TEST_F(SearchFamilyTest, FtSearchBM25StdTanhFactorValidation) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "SCHEMA", "content", "TEXT"}), "OK");
  Run({"hset", "d:1", "content", "hello"});

  auto resp = Run({"ft.search", "idx", "hello", "WITHSCORES", "SCORER", "BM25STD.TANH",
                   "BM25STD_TANH_FACTOR", "0"});
  ASSERT_EQ(resp.type, RespExpr::ERROR);
  EXPECT_THAT(string{resp.GetString()},
              HasSubstr("BM25STD_TANH_FACTOR must be a positive integer"));

  // A non-integer factor is rejected with the same message.
  resp = Run({"ft.search", "idx", "hello", "WITHSCORES", "SCORER", "BM25STD.TANH",
              "BM25STD_TANH_FACTOR", "abc"});
  ASSERT_EQ(resp.type, RespExpr::ERROR);
  EXPECT_THAT(string{resp.GetString()},
              HasSubstr("BM25STD_TANH_FACTOR must be a positive integer"));

  // No upper bound (matches the reference engine's >= 1 rule).
  resp = Run({"ft.search", "idx", "hello", "WITHSCORES", "SCORER", "BM25STD.TANH",
              "BM25STD_TANH_FACTOR", "10001"});
  EXPECT_NE(resp.type, RespExpr::ERROR);
}

// Runs with the default multi-shard fixture (num_shards == 2). BM25STD.NORM must use ONE
// global max across shards: only the single global best document gets 1.0. A per-shard
// normalization bug would make one document per shard reach 1.0.
TEST_F(SearchFamilyTest, FtSearchBM25StdNormMultiShard) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  // Distinct "hello" frequencies -> distinct scores; several keys spread across shards.
  Run({"hset", "d:1", "content", "hello"});
  Run({"hset", "d:2", "content", "hello hello"});
  Run({"hset", "d:3", "content", "hello hello hello"});
  Run({"hset", "d:4", "content", "hello hello hello hello"});
  Run({"hset", "d:5", "content", "hello hello hello hello hello"});
  Run({"hset", "d:6", "content", "hello hello hello hello hello hello"});

  auto scores = [&](std::string_view scorer) {
    std::vector<std::string> cmd{"ft.search", "idx",          "hello", "NOCONTENT", "WITHSCORES",
                                 "SCORER",    string{scorer}, "LIMIT", "0",         "100"};
    auto resp = Run(absl::Span<const std::string>(cmd));
    EXPECT_THAT(resp, ArgType(RespExpr::ARRAY));
    std::map<std::string, double> out;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      out[string{vals[i].GetString()}] = std::stod(string{vals[i + 1].GetString()});
    return out;
  };

  auto raw = scores("BM25STD");
  auto norm = scores("BM25STD.NORM");
  ASSERT_EQ(raw.size(), 6u);
  ASSERT_EQ(norm.size(), 6u);

  double max_raw = 0;
  for (const auto& [key, score] : raw)
    max_raw = std::max(max_raw, score);

  int winners = 0;
  for (const auto& [key, score] : norm) {
    EXPECT_NEAR(score, raw[key] / max_raw, 1e-5) << "key=" << key;
    EXPECT_LE(score, 1.0 + 1e-9);
    if (std::abs(score - 1.0) < 1e-9)
      winners++;
  }
  EXPECT_EQ(winners, 1) << "exactly one global winner should reach 1.0";
}

// FT.PROFILE SEARCH must not change score semantics: BM25STD.NORM through profile yields the
// same normalized scores as a plain FT.SEARCH.
TEST_F(SearchFamilyTest, FtProfileSearchBM25StdNorm) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto parse_scores = [](const RespExpr::Vec& vals) {
    std::map<std::string, double> out;
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      out[string{vals[i].GetString()}] = std::stod(string{vals[i + 1].GetString()});
    return out;
  };

  auto search =
      Run({"ft.search", "idx", "hello", "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD.NORM"});
  ASSERT_THAT(search, ArgType(RespExpr::ARRAY));
  auto search_scores = parse_scores(search.GetVec());

  auto profile = Run({"ft.profile", "idx", "SEARCH", "QUERY", "hello", "NOCONTENT", "WITHSCORES",
                      "SCORER", "BM25STD.NORM"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(profile);
  auto profile_scores = parse_scores(profile.GetVec()[0].GetVec());

  ASSERT_EQ(search_scores.size(), 2u);
  EXPECT_EQ(profile_scores.size(), search_scores.size());
  EXPECT_DOUBLE_EQ(search_scores["d:1"], 1.0);
  for (const auto& [key, score] : search_scores)
    EXPECT_NEAR(profile_scores[key], score, 1e-6) << "key=" << key;
}

// FT.SEARCH with a KNN vector query + text prefilter: BM25STD.NORM normalizes the per-doc
// text prefilter score (returned via WITHSCORES) by the max over the KNN-selected docs.
TEST_F(SearchFamilyTest, FtSearchKnnPrefilterBM25StdNorm) {
  CreateFlatHashIdx();  // title TEXT + vec FLAT DIM 1 L2, prefix "d:"
  Run({"HSET", "d:1", "title", "apple apple apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "vec", FloatVec1(2.0f)});
  Run({"HSET", "d:3", "title", "apple apple", "vec", FloatVec1(3.0f)});

  auto scores = [&](std::string_view scorer) {
    std::vector<std::string> cmd{"FT.SEARCH",
                                 "idx",
                                 "(@title:apple)=>[KNN 3 @vec $q]",
                                 "NOCONTENT",
                                 "WITHSCORES",
                                 "SCORER",
                                 string{scorer},
                                 "PARAMS",
                                 "2",
                                 "q",
                                 FloatVec1(1.0f),
                                 "DIALECT",
                                 "2"};
    auto resp = Run(absl::Span<const std::string>(cmd));
    EXPECT_THAT(resp, ArgType(RespExpr::ARRAY));
    std::map<std::string, double> out;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      out[string{vals[i].GetString()}] = std::stod(string{vals[i + 1].GetString()});
    return out;
  };

  auto raw = scores("BM25STD");
  auto norm = scores("BM25STD.NORM");
  ASSERT_EQ(raw.size(), 3u);
  ASSERT_EQ(norm.size(), 3u);

  double max_raw = 0;
  for (const auto& [key, score] : raw)
    max_raw = std::max(max_raw, score);
  int winners = 0;
  for (const auto& [key, score] : norm) {
    EXPECT_NEAR(score, raw[key] / max_raw, 1e-5) << "key=" << key;
    if (std::abs(score - 1.0) < 1e-9)
      winners++;
  }
  EXPECT_EQ(winners, 1);
}

TEST_F(SearchFamilyTest, FtAggregateBM25StdTanhAddScores) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto resp = Run({"ft.aggregate", "idx", "hello", "ADDSCORES", "SCORER", "BM25STD.TANH",
                   "BM25STD_TANH_FACTOR", "20", "SORTBY", "2", "@__score", "DESC"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));

  const auto& results = resp.GetVec();
  ASSERT_GE(results.size(), 3u);
  double first_score = map_score("__score", results[1].GetVec());
  double second_score = map_score("__score", results[2].GetVec());
  EXPECT_GT(first_score, 0.0);
  EXPECT_GT(second_score, 0.0);
  EXPECT_GT(first_score, second_score);
}

TEST_F(SearchFamilyTest, FtAggregateBM25StdNormAddScores) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");
  Run({"hset", "d:1", "content", "hello world hello hello"});
  Run({"hset", "d:2", "content", "hello there"});

  auto raw = Run({"ft.aggregate", "idx", "hello", "ADDSCORES", "SCORER", "BM25STD", "LOAD", "2",
                  "__key", "__score", "SORTBY", "2", "@__score", "DESC"});
  auto norm = Run({"ft.aggregate", "idx", "hello", "ADDSCORES", "SCORER", "BM25STD.NORM", "LOAD",
                   "2", "__key", "__score", "SORTBY", "2", "@__score", "DESC", "APPLY",
                   "@__score + 1", "AS", "boosted"});
  ASSERT_THAT(raw, ArgType(RespExpr::ARRAY));
  ASSERT_THAT(norm, ArgType(RespExpr::ARRAY));
  ASSERT_GE(raw.GetVec().size(), 3u);
  ASSERT_GE(norm.GetVec().size(), 3u);

  double max_raw = map_score("__score", raw.GetVec()[1].GetVec());
  EXPECT_DOUBLE_EQ(map_score("__score", norm.GetVec()[1].GetVec()), 1.0);
  EXPECT_NEAR(map_score("__score", norm.GetVec()[2].GetVec()),
              map_score("__score", raw.GetVec()[2].GetVec()) / max_raw, 1e-5);
  EXPECT_NEAR(map_score("boosted", norm.GetVec()[1].GetVec()), 2.0, 1e-6);
}

TEST_F(SearchFamilyTest, FtAggregateBM25StdNormVectorFinalStream) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "apple apple apple apple apple", "vec", FloatVec1(100.0f)});
  Run({"HSET", "h:2", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "h:3", "title", "apple apple", "vec", FloatVec1(2.0f)});

  auto resp = Run({"FT.AGGREGATE",
                   "idx",
                   "(@title:apple)=>[KNN 2 @vec $v AS dist]",
                   "ADDSCORES",
                   "SCORER",
                   "BM25STD.NORM",
                   "LOAD",
                   "3",
                   "__key",
                   "__score",
                   "dist",
                   "SORTBY",
                   "2",
                   "@__score",
                   "DESC",
                   "PARAMS",
                   "2",
                   "v",
                   FloatVec1(1.0f),
                   "DIALECT",
                   "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& rows = resp.GetVec();
  ASSERT_GE(rows.size(), 3u);

  EXPECT_EQ(map_string("__key", rows[1].GetVec()), "h:3");
  EXPECT_EQ(map_string("__key", rows[2].GetVec()), "h:2");
  EXPECT_DOUBLE_EQ(map_score("__score", rows[1].GetVec()), 1.0);
  EXPECT_GT(map_score("__score", rows[2].GetVec()), 0.0);
  EXPECT_LT(map_score("__score", rows[2].GetVec()), 1.0);
}

TEST_F(SearchFamilyTest, FtAggregateBM25StdNormVectorOnlyScoreZero) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "h:2", "title", "banana", "vec", FloatVec1(2.0f)});

  auto resp = Run({"FT.AGGREGATE", "idx", "*=>[KNN 1 @vec $v AS dist]", "ADDSCORES", "SCORER",
                   "BM25STD.NORM", "LOAD", "3", "__key", "__score", "dist", "PARAMS", "2", "v",
                   FloatVec1(1.0f), "DIALECT", "2"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& rows = resp.GetVec();
  ASSERT_GE(rows.size(), 2u);

  EXPECT_EQ(map_string("__key", rows[1].GetVec()), "h:1");
  EXPECT_DOUBLE_EQ(map_score("__score", rows[1].GetVec()), 0.0);
}

// Verify per-field BM25 scoring: a long "body" field shouldn't penalize a short "title" match
TEST_F(SearchFamilyTest, SearchWithScoresPerField) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "body", "TEXT"}),
            "OK");

  // d:1 — short title match, very long body (unrelated)
  Run({"hset", "d:1", "title", "hello", "body",
       "the quick brown fox jumps over the lazy dog and many other words here to make body long"});
  // d:2 — short title match, short body
  Run({"hset", "d:2", "title", "hello", "body", "short"});

  auto resp = Run({"ft.search", "i1", "@title:hello", "WITHSCORES"});
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 1 + 3 * 2u);

  // Collect scores
  std::map<std::string, double> scores;
  for (size_t i = 1; i < results.size(); i += 3) {
    scores[results[i].GetString()] = std::stod(results[i + 1].GetString());
  }

  EXPECT_GT(scores["d:1"], 0.0);
  EXPECT_GT(scores["d:2"], 0.0);
  // With per-field scoring, both docs have the same title field content ("hello", TF=1)
  // and same title field length (1), so scores should be equal regardless of body length.
  EXPECT_DOUBLE_EQ(scores["d:1"], scores["d:2"])
      << "Per-field scoring: body length should not affect title-only query score";
}

TEST_F(SearchFamilyTest, TextWeightsInfoAndScoring) {
  EXPECT_THAT(Run({"FT.CREATE", "bad_weight", "SCHEMA", "title", "TEXT", "WEIGHT", "-1"}),
              ErrArg("Invalid WEIGHT value"));
  // Above the sanity cap (TextParams::kMaxWeight) so the folded weight cannot overflow BM25.
  EXPECT_THAT(Run({"FT.CREATE", "huge_weight", "SCHEMA", "title", "TEXT", "WEIGHT", "1e7"}),
              ErrArg("Invalid WEIGHT value"));

  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT",
                 "WEIGHT", "5", "body", "TEXT", "tag", "TAG"}),
            "OK");

  auto info = Run({"FT.INFO", "idx"});
  auto title = IsArray("identifier", "title", "attribute", "title", "type", "TEXT", "WEIGHT", "5");
  auto body = IsArray("identifier", "body", "attribute", "body", "type", "TEXT", "WEIGHT", "1");
  auto tag = IsArray("identifier", "tag", "attribute", "tag", "type", "TAG", "SEPARATOR", ",");
  EXPECT_THAT(info, IsArray(_, _, _, _, _, _, "attributes", IsUnordArray(title, body, tag), _, _, _,
                            _, _, _));

  Run({"HSET", "d:1", "title", "hello", "body", "other", "tag", "yes"});
  Run({"HSET", "d:2", "title", "other", "body", "hello", "tag", "yes"});

  auto resp = Run({"FT.SEARCH", "idx", "hello", "NOCONTENT", "WITHSCORES", "LIMIT", "0", "10"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  const auto& vals = resp.GetVec();
  ASSERT_EQ(vals.size(), 5u);
  EXPECT_EQ(vals[1].GetString(), "d:1");
  EXPECT_EQ(vals[3].GetString(), "d:2");
  EXPECT_GT(std::stod(vals[2].GetString()), std::stod(vals[4].GetString()));
}

// FT.INFO lists attributes in declaration order and FT.ALTER appends to it, twins included; an
// alias that already exists is rejected before any rebuild.
TEST_F(SearchFamilyTest, AlterKeepsDeclarationOrder) {
  EXPECT_EQ(Run({"FT.CREATE", "ox", "ON", "HASH", "SCHEMA", "zeta", "TEXT", "zeta", "AS", "z2",
                 "TAG", "alpha", "NUMERIC"}),
            "OK");
  EXPECT_EQ(Run({"FT.ALTER", "ox", "SCHEMA", "ADD", "beta", "TEXT"}), "OK");
  EXPECT_THAT(Run({"FT.ALTER", "ox", "SCHEMA", "ADD", "other", "AS", "alpha", "TEXT"}),
              ErrArg("Duplicate field in schema - alpha"));
  EXPECT_EQ(Run({"FT.ALTER", "ox", "SCHEMA", "ADD", "zeta", "AS", "z3", "TEXT"}), "OK");
  auto attributes = [&] {
    vector<string> out;
    auto info = Run({"FT.INFO", "ox"});
    for (const auto& attr : info.GetVec()[7].GetVec())
      out.push_back(string{attr.GetVec()[3].GetString()});
    return out;
  };
  EXPECT_EQ(attributes(), (vector<string>{"zeta", "z2", "alpha", "beta", "z3"}));
}

// FT.ALTER registers the vector index of an added HNSW attribute, also of a twin on an indexed
// field.
TEST_F(SearchFamilyTest, AlterAddsHnswAttributes) {
  Run("FT.CREATE hx ON HASH PREFIX 1 h: SCHEMA v AS h1 VECTOR HNSW 6 TYPE FLOAT32 DIM 2 "
      "DISTANCE_METRIC L2");
  Run({"HSET", "h:1", "v", FloatVec(1, 0), "w", FloatVec(0, 1)});
  EXPECT_EQ(
      Run("FT.ALTER hx SCHEMA ADD v AS h2 VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 "
          "w VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2"),
      "OK");
  WaitForIndexReady("hx");
  for (string_view field : {"h2", "w"})
    EXPECT_THAT(Run({"FT.SEARCH", "hx", absl::StrCat("*=>[KNN 1 @", field, " $q]"), "PARAMS", "2",
                     "q", FloatVec(1, 0), "NOCONTENT"}),
                IsArray(IntArg(1), "h:1"))
        << field;
}

// FT.ALTER numbers the documents anew, so the graph of an existing HNSW attribute must not keep
// nodes under the old numbers.
TEST_F(SearchFamilyTest, AlterRebuildsHnswGraph) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");
  ResetService();

  Run("FT.CREATE hx ON HASH PREFIX 1 h: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 "
      "DISTANCE_METRIC L2");
  for (int i = 0; i < 10; i++)
    Run({"HSET", absl::StrCat("h:", i), "v", FloatVec(i, 0)});
  for (int i = 0; i < 5; i++)
    Run({"DEL", absl::StrCat("h:", i)});

  EXPECT_EQ(Run("FT.ALTER hx SCHEMA ADD t TEXT"), "OK");
  WaitForIndexReady("hx");
  EXPECT_THAT(
      Run({"FT.SEARCH", "hx", "*=>[KNN 5 @v $q]", "PARAMS", "2", "q", FloatVec(5, 0), "NOCONTENT"}),
      AreNoContentDocIds("h:5", "h:6", "h:7", "h:8", "h:9"));
}

// FT.ALTER through an alias must replace the graph of the index, not one under the alias name.
TEST_F(SearchFamilyTest, AlterThroughAliasRebuildsHnswGraph) {
  Run("FT.CREATE hx ON HASH PREFIX 1 h: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 "
      "DISTANCE_METRIC L2");
  EXPECT_EQ(Run({"FT.ALIASADD", "hx-alias", "hx"}), "OK");
  Run({"HSET", "h:1", "v", FloatVec(1, 0)});

  EXPECT_EQ(Run("FT.ALTER hx-alias SCHEMA ADD t TEXT"), "OK");
  WaitForIndexReady("hx");
  Run({"HSET", "h:2", "v", FloatVec(0, 1)});
  for (string_view index : {"hx", "hx-alias"})
    EXPECT_THAT(Run({"FT.SEARCH", index, "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", FloatVec(1, 0),
                     "NOCONTENT"}),
                AreNoContentDocIds("h:1", "h:2"))
        << index;
}

// A search that took a graph before FT.ALTER, FT.DROPINDEX or FLUSHALL must not read the vectors
// the graph borrows from documents, which the shards may free afterwards.
TEST_F(SearchFamilyTest, DroppedHnswGraphIsRetired) {
  const string vec(512 * sizeof(float), '\0');
  for (string_view cmd :
       {"FT.ALTER hx SCHEMA ADD t TEXT", "FT.DROPINDEX hx", "FT.DROPINDEX hx DD", "FLUSHALL"}) {
    SCOPED_TRACE(cmd);
    Run({"FLUSHALL"});
    Run("FT.CREATE hx ON HASH PREFIX 1 h: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 512 "
        "DISTANCE_METRIC L2");
    WaitForIndexReady("hx");
    for (int i = 0; i < 5; i++)
      Run({"HSET", absl::StrCat("h:", i), "v", vec});
    auto graph = GlobalHnswIndexRegistry::Instance().Get("hx", "v");
    ASSERT_TRUE(graph);
    ASSERT_EQ(graph->Knn(vec.data(), 5, nullopt).size(), 5u);

    EXPECT_EQ(Run(cmd), "OK");
    EXPECT_THAT(graph->Knn(vec.data(), 5, nullopt), IsEmpty());
  }
}

// The index stays registered while dropping it waits for a search on its graph, so the deletions
// in between still go through the index.
TEST_F(SearchFamilyTest, DropIndexRetiresWhileRegistered) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");
  ResetService();

  Run("FT.CREATE hx ON HASH PREFIX 1 h: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 512 "
      "DISTANCE_METRIC L2");
  WaitForIndexReady("hx");
  Fiber dropper;
  {
    auto search = GlobalHnswIndexRegistry::Instance().Get("hx", "v")->GetReadLock();
    dropper = pp_->at(1)->LaunchFiber([&] { EXPECT_EQ(Run({"FT.DROPINDEX", "hx"}), "OK"); });
    ThisFiber::SleepFor(20ms);
    pp_->at(0)->Await(
        [] { EXPECT_NE(EngineShard::tlocal()->search_indices()->GetIndex("hx"), nullptr); });
  }
  dropper.Join();
  EXPECT_THAT(Run({"FT._LIST"}).GetVec(), testing::IsEmpty());
}

TEST_F(SearchFamilyTest, AlterTextWeight) {
  Run({"HSET", "d:1", "title", "hello", "body", "weighted"});
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");

  EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", "body", "TEXT", "WEIGHT", "4"}), "OK");
  WaitForIndexReady("idx");

  auto info = Run({"FT.INFO", "idx"});
  auto title = IsArray("identifier", "title", "attribute", "title", "type", "TEXT", "WEIGHT", "1");
  auto body = IsArray("identifier", "body", "attribute", "body", "type", "TEXT", "WEIGHT", "4");
  EXPECT_THAT(info,
              IsArray(_, _, _, _, _, _, "attributes", IsUnordArray(title, body), _, _, _, _, _, _));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@body:weighted"}), AreDocIds("d:1"));
}

TEST_F(SearchFamilyTest, QueryWeightsScaleScores) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "text", "TEXT",
                 "tag", "TAG"}),
            "OK");
  Run({"HSET", "d:1", "text", "hello", "tag", "yes"});

  auto score = [this](std::string_view query) {
    auto resp = Run({"FT.SEARCH", "idx", query, "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD",
                     "PARAMS", "2", "w", "4"});
    const auto& vals = resp.GetVec();
    EXPECT_EQ(vals.size(), 3u);
    return std::stod(vals[2].GetString());
  };

  double raw = score("hello");
  EXPECT_NEAR(score("hello=>{$weight:5}"), raw * 5, 1e-6);
  EXPECT_NEAR(score("hello=>{$weight:5} hello=>{$weight:3}"), raw * 8, 1e-5);
  EXPECT_NEAR(score("hello=>{$weight:$w}"), raw * 4, 1e-5);

  auto tag_resp = Run({"FT.SEARCH", "idx", "@tag:{yes}=>{$weight:2}", "NOCONTENT", "WITHSCORES"});
  EXPECT_THAT(tag_resp, RespElementsAre(IntArg(1), "d:1", "0"));

  // Query-time weight above the sanity cap is rejected by the parser.
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello=>{$weight:1e7}"}), ErrArg("Query syntax error"));
}

TEST_F(SearchFamilyTest, AggregateAddScoresUsesQueryWeights) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "text", "TEXT"}),
            "OK");
  Run({"HSET", "d:1", "text", "hello"});

  auto score = [this](std::string_view query) {
    auto resp = Run({"FT.AGGREGATE", "idx", query, "ADDSCORES", "LOAD", "1", "@__score"});
    const auto& vals = resp.GetVec();
    EXPECT_EQ(vals.size(), 2u);
    return map_score("__score", vals[1].GetVec());
  };

  double raw = score("hello");
  EXPECT_NEAR(score("hello=>{$weight:3}"), raw * 3, 1e-6);
}

TEST_F(SearchFamilyTest, SynonymQueryWeightScaling) {
  EXPECT_EQ(Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "t", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "g1", "car", "automobile"}), "OK");
  Run({"HSET", "d:1", "t", "car"});
  Run({"HSET", "d:2", "t", "automobile"});

  // id -> score from a WITHSCORES NOCONTENT reply.
  auto scores = [this](std::string_view query) {
    auto resp = Run({"FT.SEARCH", "idx", query, "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD",
                     "LIMIT", "0", "10"});
    std::map<std::string, double> out;
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      out[vals[i].GetString()] = std::stod(vals[i + 1].GetString());
    return out;
  };

  auto raw = scores("car");
  auto weighted = scores("car=>{$weight:2}");
  ASSERT_EQ(raw.size(), 2u);
  ASSERT_EQ(weighted.size(), 2u);
  // Weight scales each score uniformly (incl. the synonym-matched d:2); the synonym group token
  // is not double-counted, so every score is exactly 2x its unweighted value.
  for (const auto& [id, raw_score] : raw) {
    ASSERT_TRUE(weighted.count(id));
    EXPECT_GT(raw_score, 0.0);
    EXPECT_NEAR(weighted[id], raw_score * 2.0, 1e-4);
  }
}

TEST_F(SearchFamilyTest, SchemaWeightFoldsIntoTermFrequency) {
  // Schema TEXT WEIGHT is folded into the effective term frequency before BM25 saturation: a
  // high-weight field saturates instead of scaling the score linearly. The weighted scores below
  // are reference values captured from redis:8.6 (FT.SEARCH ... SCORER BM25STD) - both engines
  // agree to 6 significant digits on this index.
  EXPECT_EQ(Run({"FT.CREATE", "w", "ON", "HASH", "PREFIX", "1", "w:", "SCHEMA", "name", "TEXT",
                 "WEIGHT", "5"}),
            "OK");
  EXPECT_EQ(Run({"FT.CREATE", "nw", "ON", "HASH", "PREFIX", "1", "n:", "SCHEMA", "name", "TEXT"}),
            "OK");
  for (std::string_view p : {"w:", "n:"}) {
    Run({"HSET", absl::StrCat(p, "1"), "name", "mal premium"});  // f=1
    Run({"HSET", absl::StrCat(p, "2"), "name", "mal mal mal"});  // f=3
    Run({"HSET", absl::StrCat(p, "3"), "name", "other thing"});  // no match
  }

  auto score = [this](std::string_view index, std::string_view id) {
    auto resp = Run({"FT.SEARCH", index, "mal", "NOCONTENT", "WITHSCORES", "SCORER", "BM25STD",
                     "LIMIT", "0", "10"});
    const auto& vals = resp.GetVec();
    for (size_t i = 1; i + 1 < vals.size(); i += 2)
      if (vals[i].GetString() == id)
        return std::stod(vals[i + 1].GetString());
    return -1.0;
  };

  double nw1 = score("nw", "n:1"), nw2 = score("nw", "n:2");
  double w1 = score("w", "w:1"), w2 = score("w", "w:2");

  // Exact match to redis:8.6.
  EXPECT_NEAR(w1, 0.851536, 1e-4);
  EXPECT_NEAR(w2, 0.942455, 1e-4);

  // Saturation signature: the boost is sub-linear (not a flat x5) and larger for the low-tf doc.
  EXPECT_LT(w1, nw1 * 5.0);
  EXPECT_GT(w1 / nw1, w2 / nw2);
}

// Verify ADDSCORES makes __score visible even without explicit LOAD or pipeline steps
TEST_F(SearchFamilyTest, AggregateAddScoresAutoVisible) {
  EXPECT_EQ(Run({"ft.create", "i1", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "title", "TEXT"}),
            "OK");

  Run({"hset", "d:1", "title", "hello world"});

  // ADDSCORES with no LOAD, no SORTBY, no GROUPBY — __score should still be visible
  auto resp = Run({"ft.aggregate", "i1", "hello", "ADDSCORES"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 2u);  // count + at least 1 result

  auto row = results[1].GetVec();
  bool found_score = false;
  for (size_t j = 0; j < row.size(); j += 2) {
    if (row[j].GetString() == "__score") {
      double score = std::stod(row[j + 1].GetString());
      EXPECT_GT(score, 0.0);
      found_score = true;
    }
  }
  EXPECT_TRUE(found_score) << "__score should be visible with ADDSCORES even without LOAD/pipeline";
}

// LOAD after SCORER/ADDSCORES must be accepted (rejected only after a projector or
// reducer), and ADDSCORES must populate @__score for a downstream APPLY.
TEST_F(SearchFamilyTest, AggregateLoadAfterScorer) {
  EXPECT_EQ(
      Run({"ft.create", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "content", "TEXT"}),
      "OK");

  Run({"hset", "d:1", "content", "python tutorial"});
  Run({"hset", "d:2", "content", "python python advanced"});

  auto resp = Run({"ft.aggregate", "idx", "@content:(python)", "SCORER", "BM25STD", "ADDSCORES",
                   "LOAD", "1", "content"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto results = resp.GetVec();
  ASSERT_GE(results.size(), 3u);  // count + 2 results
  for (size_t i = 1; i < results.size(); ++i) {
    auto row = results[i].GetVec();
    bool has_content = false, has_score = false;
    for (size_t j = 0; j + 1 < row.size(); j += 2) {
      if (row[j].GetString() == "content")
        has_content = true;
      if (row[j].GetString() == "__score")
        has_score = true;
    }
    EXPECT_TRUE(has_content) << "LOAD after SCORER/ADDSCORES should load 'content'";
    EXPECT_TRUE(has_score) << "ADDSCORES should inject '__score'";
  }

  // @__score from ADDSCORES must be usable by a downstream APPLY.
  resp = Run({"ft.aggregate", "idx", "@content:(python)", "SCORER", "BM25STD", "ADDSCORES", "LOAD",
              "1", "content", "APPLY", "@__score + 100", "AS", "boosted"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  results = resp.GetVec();
  ASSERT_GE(results.size(), 2u);
  for (size_t i = 1; i < results.size(); ++i) {
    auto row = results[i].GetVec();
    double score = 0, boosted = 0;
    for (size_t j = 0; j + 1 < row.size(); j += 2) {
      if (row[j].GetString() == "__score")
        score = std::stod(row[j + 1].GetString());
      if (row[j].GetString() == "boosted")
        boosted = std::stod(row[j + 1].GetString());
    }
    EXPECT_GT(score, 0.0);
    EXPECT_NEAR(boosted, score + 100, 1e-6) << "APPLY should read @__score injected by ADDSCORES";
  }

  // LOAD after a real projector/reducer is still rejected.
  resp = Run({"ft.aggregate", "idx", "@content:(python)", "APPLY", "1 + 1", "AS", "two", "LOAD",
              "1", "content"});
  EXPECT_THAT(resp, ErrArg("LOAD cannot be applied after projectors or reducers"));
}

// DocKeyIndex: empty-key documents must survive Serialize/Restore and not be
// confused with freed slots (which also have keys_[id] == "").

class DocKeyIndexTest : public ::testing::Test {
 protected:
  void SetUp() override {
    InitTLSearchMR(PMR_NS::get_default_resource());
  }
  void TearDown() override {
    InitTLSearchMR(nullptr);
  }
};

TEST_F(DocKeyIndexTest, SerializeDistinguishesEmptyKeyFromFreedSlot) {
  ShardDocIndex::DocKeyIndex index;
  auto id0 = index.Add("doc1");
  auto id1 = index.Add("");  // valid empty-key document
  auto id2 = index.Add("doc2");
  index.Remove(id0);  // freed slot, also keys_[id0] == ""

  auto serialized = index.Serialize();
  ASSERT_EQ(serialized.size(), 2u);  // id1 + id2, not the freed id0

  sort(serialized.begin(), serialized.end(),
       [](const auto& a, const auto& b) { return a.second < b.second; });
  EXPECT_EQ(serialized[0], make_pair(string(""), id1));
  EXPECT_EQ(serialized[1], make_pair(string("doc2"), id2));
}

TEST_F(DocKeyIndexTest, RestoreRoundTripsEmptyKey) {
  ShardDocIndex::DocKeyIndex index;
  auto id0 = index.Add("doc1");
  auto id1 = index.Add("");
  auto id2 = index.Add("doc2");
  index.Remove(id0);

  ShardDocIndex::DocKeyIndex restored;
  restored.Restore(index.Serialize());

  EXPECT_FALSE(restored.IsValid(id0));  // gap slot stays free
  EXPECT_TRUE(restored.IsValid(id1));   // empty-key doc survives
  EXPECT_TRUE(restored.IsValid(id2));
  EXPECT_EQ(restored.Get(id1), "");
  EXPECT_EQ(restored.Add("doc3"), id0);  // freed slot is reused
}

// FT.SEARCH loads documents via GetAccessor → GetStringMap (set_time) → Serialize
// which iterates the StringMap triggering lazy field expiry.  If all fields expired,
// the hash must be cleaned up — not left as a zombie that crashes SAVE.
TEST_F(SearchFamilyTest, SearchDeletesEmptyHash) {
  Run({"ft.create", "idx", "PREFIX", "1", "d:", "SCHEMA", "foo", "TEXT"});

  // Create documents with field-level TTL.
  for (int i = 0; i < 10; ++i) {
    Run({"HSETEX", absl::StrCat("d:", i), "1", "foo", absl::StrCat("bar", i)});
  }

  AdvanceTime(2000);

  // FT.SEARCH triggers GetStringMap(set_time) + Serialize which iterates all fields.
  // Lazy expiry deletes them.  Without fix, empty hashes remain as zombies.
  Run({"ft.search", "idx", "*"});

  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(0, CheckedInt({"EXISTS", absl::StrCat("d:", i)}));
  }
  EXPECT_THAT(Run({"ft.search", "idx", "bar0", "LIMIT", "0", "0"}), kNoResults);
}

TEST_F(SearchFamilyTest, SynUpdateExpiredDocCrash) {
  Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"});
  Run({"HSET", "doc:1", "title", "cat"});

  // Set a short TTL. The key remains in the prime table until lazily expired.
  Run({"EXPIRE", "doc:1", "1"});
  AdvanceTime(2000);  // TTL is now past; lazy expiry will fire on next lookup.

  // Without the fix, RebuildForGroup's second update_indices pass calls
  // key_index_.Get(DocId=0) after the first pass's FindReadOnly already triggered
  // ExpireIfNeeded which freed DocId=0 — crashing on the DCHECK.
  EXPECT_EQ(Run({"FT.SYNUPDATE", "idx", "group1", "cat"}), "OK");
}

// --- FT.HYBRID tests ---------------------------------------------------------

TEST_F(SearchFamilyTest, FtHybridStaleDocIdAfterMoveAndHashRewrite) {
  const string vec = FloatVec(1.0f, 1.0f);

  EXPECT_EQ(Run({"FT.CREATE", "vidx", "ON", "HASH", "SCHEMA", "t", "TEXT", "v", "VECTOR", "FLAT",
                 "6", "DIM", "2", "DISTANCE_METRIC", "L2", "TYPE", "FLOAT32"}),
            "OK");
  EXPECT_EQ(Run({"HSET", "1", "t", "hello", "v", vec}), 2);
  EXPECT_EQ(Run({"MOVE", "1", "1"}), 1);
  EXPECT_EQ(Run({"HMSET", "1", "100", "RIGHT", "src", "v", "hello", ""}), "OK");
  EXPECT_EQ(Run({"DEL", "1", "v", "BYSCORE", "FIELDS", "WITHVALUES", "*0\r\n"}), 1);

  auto resp = Run({"FT.HYBRID", "vidx", "SEARCH", "hello", "VSIM", "@v", "$b", "KNN", "5", "PARAMS",
                   "2", "b", vec});
  ASSERT_HYBRID_RESP(resp);
  EXPECT_EQ(HybridTotal(resp), 0);
}

TEST_F(SearchFamilyTest, MoveFromIndexedDbRemovesSearchDocument) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
  EXPECT_EQ(Run({"HSET", "doc", "field", "value"}), 1);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value"}), AreDocIds("doc"));

  EXPECT_EQ(Run({"MOVE", "doc", "1"}), 1);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value"}), kNoResults);

  EXPECT_EQ(Run({"SELECT", "1"}), "OK");
  EXPECT_EQ(Run({"EXISTS", "doc"}), 1);
  EXPECT_EQ(Run({"SELECT", "0"}), "OK");
}

TEST_F(SearchFamilyTest, MoveIntoIndexedDbAddsSearchDocument) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
  EXPECT_EQ(Run({"SELECT", "1"}), "OK");
  EXPECT_EQ(Run({"HSET", "doc", "field", "value"}), 1);

  EXPECT_EQ(Run({"MOVE", "doc", "0"}), 1);
  EXPECT_EQ(Run({"SELECT", "0"}), "OK");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "value"}), AreDocIds("doc"));
}

TEST_F(SearchFamilyTest, FtHybridUnknownIndex) {
  auto resp =
      Run({"FT.HYBRID", "no_such_idx", "SEARCH", "hello",  "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR",      "4",      "ALPHA",  "0.5",  "BETA", "0.5",
           "LIMIT",     "0",           "10",     "PARAMS", "2",    "v",    Vec3ToBytes(1, 0, 0)});
  EXPECT_THAT(resp, ErrArg("no such index"));
}

// Query errors reach the client in every command, also from the multi-hop flows (KNN prefilter,
// scoring, JOIN), which leave no transaction behind. A clause on a NOINDEX field is no error: it
// matches nothing, while its type is still checked.
TEST_F(SearchFamilyTest, QueryErrorsReachAllCommands) {
  const string vec = FloatVec(1, 0);
  ASSERT_EQ(
      Run("FT.CREATE i ON HASH PREFIX 1 d: SCHEMA t TEXT ni TEXT NOINDEX ng TAG NOINDEX nn "
          "NUMERIC NOINDEX ge GEO NOINDEX nv VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC "
          "L2 NOINDEX v VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2"),
      "OK");
  ASSERT_EQ(Run("FT.CREATE h ON HASH PREFIX 1 d: SCHEMA t TEXT ni TEXT NOINDEX v VECTOR HNSW 6 "
                "TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 ng TAG NOINDEX"),
            "OK");
  Run({"HSET", "d:1", "t", "hello web", "ni", "hello", "ng", "red", "nn", "5", "v", vec});
  Run({"HSET", "d:2", "t", "world", "v", FloatVec(0, 1)});

  // A hop left open after an error stays on every shard as its continuation transaction; the next
  // command on the same connection would silently continue it, so the shards are inspected
  // right after each multi-hop command.
  auto open_txs = [&] {
    std::atomic<size_t> open = 0;
    pp_->at(0)->Await([&] {
      shard_set->RunBriefInParallel([&](EngineShard* es) { open += es->GetContTx() != nullptr; });
    });
    return open.load();
  };

  for (string_view idx : {"i", "h"}) {
    for (auto [q, err] :
         {pair{"@zz:x", "Invalid field: zz"}, pair{"@ni:[1 2]", "Wrong access type for field: ni"},
          pair{"ismissing(@zz)", "Invalid field: zz"},
          pair{R"(@ng:{""})", "Use `INDEXEMPTY` in field creation"},
          pair{R"(@ni:"")", "Use `INDEXEMPTY` in field creation"},
          pair{R"(@zz:"")", "Invalid field: zz"},
          pair{"ismissing(@ni)", "with 'INDEXMISSING': ni"}}) {
      EXPECT_THAT(Run({"FT.AGGREGATE", idx, q}), ErrArg(err));
      const string knn = absl::StrCat(q, "=>[KNN 1 @v $vec]");
      EXPECT_THAT(Run({"FT.AGGREGATE", idx, knn, "PARAMS", "2", "vec", vec}), ErrArg(err));
      EXPECT_EQ(open_txs(), 0u);
      EXPECT_THAT(Run({"FT.SEARCH", idx, knn, "PARAMS", "2", "vec", vec}), ErrArg(err));
      EXPECT_EQ(open_txs(), 0u);
      EXPECT_THAT(Run({"FT.PROFILE", idx, "SEARCH", "QUERY", knn, "PARAMS", "2", "vec", vec}),
                  ErrArg(err));
      EXPECT_EQ(open_txs(), 0u);
      EXPECT_THAT(Run({"FT.AGGREGATE", idx, absl::StrCat("(", q, " @v:[VECTOR_RANGE 0.5 $vec])"),
                       "PARAMS", "2", "vec", vec}),
                  ErrArg(err));
      EXPECT_EQ(open_txs(), 0u);
      EXPECT_THAT(
          Run({"FT.HYBRID", idx, "SEARCH", q, "VSIM", "@v", "$vec", "PARAMS", "2", "vec", vec}),
          ErrArg(err));
      EXPECT_THAT(Run({"FT.HYBRID", idx, "SEARCH", "hello", "VSIM", "@v", "$vec", "FILTER", q,
                       "PARAMS", "2", "vec", vec}),
                  ErrArg(err));
      EXPECT_THAT(Run({"FT.PROFILE", idx, "HYBRID", "QUERY", "SEARCH", q, "VSIM", "@v", "$vec",
                       "PARAMS", "2", "vec", vec}),
                  ErrArg(err));
    }
    EXPECT_THAT(Run({"FT.HYBRID", idx, "SEARCH", "@zz:x", "VSIM", "@v", "$vec", "FILTER",
                     "@ni:[1 2]", "PARAMS", "2", "vec", vec}),
                ErrArg("Invalid field: zz"));  // the SEARCH clause is reported first
    for (string_view cmd : {"FT.SEARCH", "FT.AGGREGATE"})
      for (string_view q : {"@t:nomatch=>[KNN 1 @v $e]", "@t:nomatch @v:[VECTOR_RANGE 1 $e]"})
        EXPECT_THAT(Run({cmd, idx, q, "PARAMS", "2", "e", ""}), ErrArg("syntax error")) << q;
  }

  EXPECT_THAT(Run({"FT.AGGREGATE", "nope", "*", "SCORER", "BM25STD"}),
              ErrArg("nope: no such index"));
  EXPECT_EQ(open_txs(), 0u);
  EXPECT_THAT(Run({"FT.HYBRID", "nope", "SEARCH", "hello", "VSIM", "@v", "$vec", "PARAMS", "2",
                   "vec", vec}),
              ErrArg("nope: no such index"));
  EXPECT_EQ(open_txs(), 0u);
  EXPECT_THAT(
      Run({"FT.AGGREGATE", "i", "*", "LOAD", "1", "i.t", "LOAD_FROM", "nope", "1", "nope.t=i.t"}),
      ErrArg("nope: no such index"));
  EXPECT_EQ(open_txs(), 0u);
  EXPECT_THAT(Run({"FT.AGGREGATE", "i", "*", "LOAD", "1", "i.t", "LOAD_FROM", "h", "1", "h.t=i.t",
                   "QUERY", "@zz:x"}),
              ErrArg("Invalid field: zz"));
  EXPECT_EQ(open_txs(), 0u);
  EXPECT_THAT(Run({"EVAL", "--!df flags=disable-atomicity\nreturn redis.pcall(unpack(ARGV))", "0",
                   "FT.SEARCH", "h", "@zz:x=>[KNN 1 @v $vec]", "PARAMS", "2", "vec", vec}),
              ErrArg("Invalid field: zz"));
  EXPECT_EQ(open_txs(), 0u);  // a non-atomic script concludes each command

  for (string_view q : {"@ni:hello", "@ng:{red}", "@nn:[1 10]", "@ge:[13.4 52.5 10 km]"})
    EXPECT_THAT(Run({"FT.SEARCH", "i", q}), kNoResults) << q;
  EXPECT_THAT(Run({"FT.SEARCH", "i", "@ni:hello | @t:web"}), AreDocIds("d:1"));
  EXPECT_THAT(
      Run({"FT.HYBRID", "i", "SEARCH", "hello", "VSIM", "@nv", "$vec", "PARAMS", "2", "vec", vec}),
      ErrArg("Invalid field: nv"));  // a vector without an index has nothing to search
  EXPECT_THAT(Run({"FT.TAGVALS", "i", "ng"}), ArrLen(0));
  EXPECT_THAT(Run({"FT.TAGVALS", "i", "ni"}), ErrArg("Not a tag field"));
}

// ismissing(@f) in the query shapes clients send, in FT.SEARCH, FT.AGGREGATE and FT.HYBRID.
TEST_F(SearchFamilyTest, IsMissing) {
  ASSERT_EQ(Run("FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA brand TAG INDEXMISSING title TEXT "
                "INDEXMISSING price NUMERIC INDEXMISSING SORTABLE color TAG user.name TAG "
                "INDEXMISSING emb VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC COSINE "
                "INDEXMISSING"),
            "OK");
  Run({"HSET", "doc:1", "brand", "nike", "title", "running shoes", "price", "50", "color", "red",
       "user.name", "ann", "emb", FloatVec(0.1, 0.2)});
  Run({"HSET", "doc:2", "title", "running shirt", "price", "150", "emb", FloatVec(0.2, 0.1)});
  Run({"HSET", "doc:3", "brand", "adidas", "title", "", "user.name", "", "emb",
       FloatVec(0.3, 0.3)});
  Run({"HSET", "doc:4", "brand", "puma", "price", "20"});
  Run({"HSET", "doc:5", "title", "broken", "price", "unknown"});  // fails indexing

  auto search = [&](string_view query) { return Run({"FT.SEARCH", "idx", query, "NOCONTENT"}); };
  EXPECT_THAT(search("ismissing(@brand)"), AreNoContentDocIds("doc:2"));
  EXPECT_THAT(search("ismissing(@title)"), AreNoContentDocIds("doc:4"));
  EXPECT_THAT(search(R"(ismissing(@user\.name))"), AreNoContentDocIds("doc:2", "doc:4"));
  EXPECT_THAT(search("ismissing(@emb)"), AreNoContentDocIds("doc:4"));
  EXPECT_THAT(search("-ismissing(@brand)"), AreNoContentDocIds("doc:1", "doc:3", "doc:4"));
  EXPECT_THAT(search("(@brand:{nike} | ismissing(@brand))"), AreNoContentDocIds("doc:1", "doc:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "(-(ismissing(@price)))", "NOCONTENT", "SORTBY", "price"}),
              IsArray(IntArg(3), "doc:4", "doc:1", "doc:2"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "(ismissing(@price))=>[KNN 3 @emb $vec AS dist]",
                   "NOCONTENT", "PARAMS", "2", "vec", FloatVec(0.3, 0.3)}),
              AreNoContentDocIds("doc:3"));
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "ismissing(@price)", "LOAD", "1", "@brand", "GROUPBY",
                   "1", "@brand", "REDUCE", "COUNT", "0", "AS", "n"}),
              IsUnordArrayWithSize(IsMap("brand", "adidas", "n", "1")));
  auto hybrid = Run({"FT.HYBRID", "idx", "SEARCH", "@title:zzz", "VSIM", "@emb", "$vec", "FILTER",
                     "ismissing(@brand)", "PARAMS", "2", "vec", FloatVec(0.3, 0.3)});
  ASSERT_HYBRID_RESP(hybrid);
  EXPECT_THAT(HybridKeys(hybrid), ElementsAre("doc:2"));
  EXPECT_THAT(search("@brand:{nike} | ismissing(@color)"),
              ErrArg("'ismissing' requires defining the field with 'INDEXMISSING': color"));

  Run({"HDEL", "doc:1", "brand"});
  Run({"HSET", "doc:2", "brand", "acme", "user.name", "bob"});
  Run({"HSET", "doc:5", "brand", "acme", "price", "30"});  // fixes the failed document
  EXPECT_THAT(search("ismissing(@brand)"), AreNoContentDocIds("doc:1"));
  EXPECT_THAT(search(R"(ismissing(@user\.name))"), AreNoContentDocIds("doc:4", "doc:5"));

  // Spans several blocks of 64 documents on each shard.
  for (int i = 0; i < 300; i++) {
    string key = absl::StrCat("doc:import:", i);
    if (i % 4 == 0)
      Run({"HSET", key, "title", "imported"});
    else
      Run({"HSET", key, "title", "imported", "brand", "acme"});
  }
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "ismissing(@brand) @title:imported", "LIMIT", "0", "0"}),
              RespElementsAre(IntArg(75)));
  EXPECT_THAT(search("ismissing(@brand) @title:shoes"), AreNoContentDocIds("doc:1"));
}

// On JSON null and "" are values; a path that selects nothing (no key, [*] over []) is missing.
TEST_F(SearchFamilyTest, IsMissingJson) {
  ASSERT_EQ(Run("FT.CREATE j ON JSON PREFIX 1 j: SCHEMA $.lock AS lock TAG INDEXMISSING $.year AS "
                "year NUMERIC INDEXMISSING $.tags[*] AS tags TAG INDEXMISSING $.owner.first AS "
                "first TEXT INDEXMISSING $.embedding AS embedding VECTOR HNSW 6 TYPE FLOAT32 DIM 2 "
                "DISTANCE_METRIC COSINE INDEXMISSING"),
            "OK");
  Run({"JSON.SET", "j:1", "$",
       R"({"lock":"u1","year":2020,"tags":["x"],"owner":{"first":"ann"},"embedding":[0.1,0.2]})"});
  Run({"JSON.SET", "j:2", "$", R"({"lock":null,"year":null,"tags":[],"embedding":null})"});
  Run({"JSON.SET", "j:3", "$", R"({"lock":"","owner":{}})"});
  Run({"JSON.SET", "j:4", "$", "{}"});

  auto search = [&](string_view query) { return Run({"FT.SEARCH", "j", query, "NOCONTENT"}); };
  EXPECT_THAT(search("ismissing(@lock)"), AreNoContentDocIds("j:4"));
  EXPECT_THAT(search("ismissing(@tags)"), AreNoContentDocIds("j:2", "j:3", "j:4"));
  EXPECT_THAT(search("ismissing(@first)"), AreNoContentDocIds("j:2", "j:3", "j:4"));
  EXPECT_THAT(search("ismissing(@embedding)"), AreNoContentDocIds("j:3", "j:4"));
  EXPECT_THAT(search("-ismissing(@year) -@year:[-inf +inf]"), AreNoContentDocIds("j:2"));

  Run({"JSON.DEL", "j:1", "$.lock"});
  EXPECT_THAT(search("ismissing(@lock)"), AreNoContentDocIds("j:1", "j:4"));
}

// With INDEXEMPTY, empty or blank values and empty list items are the tag ""; else "" is an error.
TEST_F(SearchFamilyTest, IndexEmptyTag) {
  Run({"FT.CREATE",       "idx", "ON",     "HASH", "SCHEMA", "sizes", "TAG",       "SEPARATOR", " ",
       "INDEXEMPTY",      "emb", "VECTOR", "FLAT", "6",      "TYPE",  "FLOAT32",   "DIM",       "2",
       "DISTANCE_METRIC", "L2",  "brand",  "TAG",  "color",  "TAG",   "INDEXEMPTY"});
  Run({"HSET", "p:1", "color", "red", "sizes", "s  m", "emb", FloatVec(0.1, 0.1)});
  Run({"HSET", "p:2", "color", "", "sizes", "  ", "brand", " ", "emb", FloatVec(0.2, 0.2)});
  Run({"HSET", "p:3", "color", "black,,blue", "emb", FloatVec(0.3, 0.3)});
  Run({"HSET", "p:4", "color", " ", "emb", FloatVec(0.4, 0.4)});

  auto search = [&](string_view query) { return Run({"FT.SEARCH", "idx", query, "NOCONTENT"}); };
  for (string_view query : {R"(@color:{""})", R"(@color:{\ })"})
    EXPECT_THAT(search(query), AreNoContentDocIds("p:2", "p:3", "p:4")) << query;
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "@color:{$c}", "PARAMS", "2", "c", ""}),
              RespElementsAre(IntArg(3), _, _, _));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "-$c", "PARAMS", "2", "c", "", "NOCONTENT"}),
              AreNoContentDocIds("p:1", "p:2", "p:3", "p:4"));
  EXPECT_THAT(search(R"(@sizes:{""})"), AreNoContentDocIds("p:2"));
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "color"}), IsArray("", "black", "blue", "red"));
  EXPECT_THAT(HybridKeys(Run({"FT.HYBRID", "idx", "SEARCH", "@brand:{zzz}", "VSIM", "@emb", "$v",
                              "FILTER", R"(@color:{""})", "PARAMS", "2", "v", FloatVec(0.2, 0.2)})),
              UnorderedElementsAre("p:2", "p:3", "p:4"));
  EXPECT_THAT(search(R"(@brand:{\ })"), kNoResults);
  EXPECT_THAT(search(R"(@brand:{""})"), ErrArg("Use `INDEXEMPTY` in field creation in order to "
                                               "index and query for empty strings"));
}

// With INDEXEMPTY a TEXT value "" is found by "", an empty parameter and @f:*; else @f:"" fails.
TEST_F(SearchFamilyTest, IndexEmptyText) {
  Run("FT.CREATE idx ON HASH PREFIX 1 p: SCHEMA title TEXT INDEXEMPTY notes TEXT INDEXEMPTY "
      "brand TEXT");
  Run({"HSET", "p:1", "title", "red shoes", "notes", ""});
  Run({"HSET", "p:2", "title", "", "notes", "the", "brand", "acme"});
  Run({"HSET", "p:3", "title", "blue shoes", "notes", " "});
  Run({"HSET", "p:4", "brand", ""});

  auto search = [&](string_view query) { return Run({"FT.SEARCH", "idx", query, "NOCONTENT"}); };
  for (string_view query : {R"(@title:"" | @title:shoes)", "@title:*"})
    EXPECT_THAT(search(query), AreNoContentDocIds("p:1", "p:2", "p:3")) << query;
  EXPECT_THAT(search("-@title:*"), AreNoContentDocIds("p:4"));
  EXPECT_THAT(search("-@notes:''"), AreNoContentDocIds("p:2", "p:3", "p:4"));
  EXPECT_THAT(search(R"("")"), AreNoContentDocIds("p:1", "p:2"));
  for (auto [p, n] : {pair{"", 1}, pair{" ", 0}})
    EXPECT_THAT(Run({"FT.SEARCH", "idx", "@notes:$p", "PARAMS", "2", "p", p, "LIMIT", "0", "0"}),
                RespElementsAre(IntArg(n)));
  EXPECT_THAT(search(R"(@brand:"")"), ErrArg("Use `INDEXEMPTY` in field creation in order to "
                                             "index and query for empty strings"));
  Run({"HSET", "p:2", "title", "green hat"});
  EXPECT_THAT(search(R"(@title:"")"), kNoResults);

  Run("FT.CREATE j ON JSON PREFIX 1 j: SCHEMA $.reviews[*] AS reviews TEXT INDEXEMPTY");
  Run({"JSON.SET", "j:1", "$", R"({"reviews":["late delivery", ""]})"});
  for (string_view query : {R"(@reviews:"" @reviews:late)", "@reviews:*"})
    EXPECT_THAT(Run({"FT.SEARCH", "j", query, "NOCONTENT"}), AreNoContentDocIds("j:1")) << query;
}

// On JSON a TAG without SEPARATOR takes every string whole, as is; with SEPARATOR it splits.
TEST_F(SearchFamilyTest, JsonTagWithoutSeparator) {
  Run("FT.CREATE j ON JSON PREFIX 1 c: SCHEMA $.city AS city TAG INDEXEMPTY WITHSUFFIXTRIE "
      "$.city AS parts TAG SEPARATOR , $.labels[*] AS labels TAG");
  Run({"JSON.SET", "c:1", "$", R"({"city":"New York, NY","labels":["a,b","c"]})"});
  Run({"JSON.SET", "c:2", "$", R"({"city":" Austin "})"});
  Run({"JSON.SET", "c:3", "$", R"({"city":"NY"})"});
  Run({"JSON.SET", "c:4", "$", R"({"city":""})"});

  auto search = [&](string_view query) { return Run({"FT.SEARCH", "j", query, "NOCONTENT"}); };
  EXPECT_THAT(search(R"(@city:{"New York, NY"})"), AreNoContentDocIds("c:1"));
  EXPECT_THAT(search("@city:{\n  ny\n}"), AreNoContentDocIds("c:3"));
  EXPECT_THAT(search("@parts:{ny}"), AreNoContentDocIds("c:1", "c:3"));
  EXPECT_THAT(search(R"(@city:{" Austin "})"), AreNoContentDocIds("c:2"));
  EXPECT_THAT(search("@city:{austin}"), kNoResults);
  EXPECT_THAT(search("@city:{*austin*}"), AreNoContentDocIds("c:2"));
  EXPECT_THAT(search(R"(@city:{""})"), AreNoContentDocIds("c:4"));
  EXPECT_THAT(search(R"(@labels:{a\,b})"), AreNoContentDocIds("c:1"));
}

TEST_F(SearchFamilyTest, FtHybridSyntaxErrors) {
  CreateFlatHashIdx3();

  // Missing SEARCH keyword
  EXPECT_THAT(Run({"FT.HYBRID", "idx", "VSIM", "@vec", "$v", "COMBINE", "LINEAR", "4", "ALPHA",
                   "0.5", "BETA", "0.5", "LIMIT", "0", "10"}),
              ErrArg("expected SEARCH keyword"));

  // Missing @ in field
  EXPECT_THAT(
      Run({"FT.HYBRID", "idx",    "SEARCH", "hi",     "VSIM", "vec",  "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
           "LIMIT",     "0",      "10",     "PARAMS", "2",    "v",    Vec3ToBytes(1, 0, 0)}),
      ErrArg("must start with @"));

  // Missing $ in param
  EXPECT_THAT(
      Run({"FT.HYBRID", "idx",    "SEARCH", "hi",     "VSIM", "@vec", "v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
           "LIMIT",     "0",      "10",     "PARAMS", "2",    "v",    Vec3ToBytes(1, 0, 0)}),
      ErrArg("must start with $"));

  // Unknown COMBINE method
  EXPECT_THAT(Run({"FT.HYBRID", "idx", "SEARCH", "hi", "VSIM", "@vec", "$v", "COMBINE", "UNKNOWN",
                   "4", "LIMIT", "0", "10", "PARAMS", "2", "v", Vec3ToBytes(1, 0, 0)}),
              ErrArg("unsupported COMBINE method"));

  // Bad FILTER on a FLAT index, as on an HNSW one
  EXPECT_THAT(Run({"FT.HYBRID", "idx", "SEARCH", "hi", "VSIM", "@vec", "$v", "FILTER", "@title:(hi",
                   "PARAMS", "2", "v", Vec3ToBytes(1, 0, 0)}),
              ErrArg("Query syntax error in VSIM FILTER clause"));

  // Vector of a wrong size, reported in bytes
  EXPECT_THAT(
      Run({"FT.HYBRID", "idx", "SEARCH", "hi", "VSIM", "@vec", "$v", "PARAMS", "2", "v", "abc"}),
      ErrArg("Query vector blob size (3) does not match index's expected size (12)"));
}

TEST_F(SearchFamilyTest, FtHybridFlatBasic) {
  CreateFlatHashIdx3();
  Run({"HSET", "d:1", "title", "apple fruit", "vec", Vec3ToBytes(1, 0, 0)});
  Run({"HSET", "d:2", "title", "banana fruit", "vec", Vec3ToBytes(0, 1, 0)});
  Run({"HSET", "d:3", "title", "cherry", "vec", Vec3ToBytes(0, 0, 1)});

  auto resp =
      Run({"FT.HYBRID", "idx",    "SEARCH", "fruit",  "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.7",  "BETA", "0.3",
           "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    Vec3ToBytes(1, 0, 0)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_EQ(HybridTotal(resp), 3);
  // d:1 scores in both text and KNN -> first
  auto keys = HybridKeys(resp);
  ASSERT_FALSE(keys.empty());
  EXPECT_EQ(keys[0], "d:1");
  EXPECT_GT(HybridScore(resp, 0), 0.f);

  // RESP3: each result is a map, and execution_time is a double.
  Run({"HELLO", "3"});
  auto result = IsResp3Map("__key", _, "__score", _);
  EXPECT_THAT(Run({"FT.HYBRID", "idx", "SEARCH", "fruit", "VSIM", "@vec", "$v", "PARAMS", "2", "v",
                   Vec3ToBytes(1, 0, 0)}),
              IsResp3Map("total_results", IntArg(3), "results",
                         IsResp3Array(IsResp3Map("__key", "d:1", "__score", _), result, result),
                         "warnings", IsResp3Array(), "execution_time", ArgType(RespExpr::DOUBLE)));
}

TEST_F(SearchFamilyTest, FtHybridFlatRrf) {
  CreateFlatHashIdx3();
  Run({"HSET", "d:1", "title", "apple", "vec", Vec3ToBytes(1, 0, 0)});
  Run({"HSET", "d:2", "title", "apple pie", "vec", Vec3ToBytes(0, 1, 0)});
  Run({"HSET", "d:3", "title", "cherry", "vec", Vec3ToBytes(0.9f, 0.1f, 0)});

  auto resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM", "@vec", "$v", "COMBINE", "RRF",
                   "0", "LIMIT", "0", "3", "PARAMS", "2", "v", Vec3ToBytes(1, 0, 0)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 2);
  EXPECT_GT(HybridScore(resp, 0), 0.f);
  // Scores must be in descending order
  auto docs = HybridDocs(resp);
  ASSERT_NE(docs, nullptr);
  if (docs->size() >= 2) {
    EXPECT_GE(HybridScore(resp, 0), HybridScore(resp, 1));
  }
}

TEST_F(SearchFamilyTest, FtHybridScoreAlias) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello world", "vec", FloatVec1(1.0f)});

  // YIELD_SCORE_AS is part of COMBINE clause: COMBINE LINEAR 6 ALPHA 0.5 BETA 0.5 YIELD_SCORE_AS
  // my_score
  auto resp = Run({"FT.HYBRID", "idx",          "SEARCH",
                   "hello",     "VSIM",         "@vec",
                   "$v",        "COMBINE",      "LINEAR",
                   "6",         "ALPHA",        "0.5",
                   "BETA",      "0.5",          "YIELD_SCORE_AS",
                   "my_score",  "LIMIT",        "0",
                   "5",         "PARAMS",       "2",
                   "v",         FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 1);
  // Custom alias "my_score" present, default "__score" absent
  EXPECT_GT(HybridScore(resp, 0, "my_score"), 0.f);
  EXPECT_LT(HybridScore(resp, 0, "__score"), 0.f);  // -1 means not found
}

TEST_F(SearchFamilyTest, FtHybridLimit) {
  CreateFlatHashIdx();
  for (int i = 1; i <= 5; i++)
    Run({"HSET", absl::StrCat("d:", i), "title", "foo", "vec", FloatVec1(static_cast<float>(i))});

  // LIMIT 0 2: return 2 docs, total reflects full union
  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
                   "LIMIT",     "0",      "2",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 2);
  const auto* docs = HybridDocs(resp);
  ASSERT_NE(docs, nullptr);
  EXPECT_EQ(docs->size(), 2u);  // only 2 docs returned

  // LIMIT 0 0: 0 docs returned, total still in response
  resp = Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
              "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
              "LIMIT",     "0",      "0",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 1);
  docs = HybridDocs(resp);
  ASSERT_NE(docs, nullptr);
  EXPECT_EQ(docs->size(), 0u);
}

TEST_F(SearchFamilyTest, FtHybridTextNoResults) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(2.0f)});

  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "zzznomatch", "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",      "1.0",  "BETA", "0.0",
                   "LIMIT",     "0",      "5",      "PARAMS",     "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 1);
  auto keys = HybridKeys(resp);
  ASSERT_FALSE(keys.empty());
  EXPECT_THAT(keys[0], StartsWith("d:"));
}

TEST_F(SearchFamilyTest, FtHybridProfileStructure) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello world", "vec", FloatVec1(1.0f)});

  auto resp =
      Run({"FT.PROFILE", "idx",     "HYBRID", "QUERY",  "SEARCH", "hello", "VSIM",         "@vec",
           "$v",         "COMBINE", "LINEAR", "4",      "ALPHA",  "0.5",   "BETA",         "0.5",
           "LIMIT",      "0",       "5",      "PARAMS", "2",      "v",     FloatVec1(1.0f)});

  // FT.PROFILE returns [search_result, profile_info]
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  // search_result is the 8-element hybrid response
  const auto& sr = resp.GetVec()[0];
  ASSERT_HYBRID_RESP(sr);
  EXPECT_GE(sr.GetVec()[1].GetInt().value_or(-1), 0);  // total_results >= 0

  // profile_info: array of [general_stats, shard0, ...]
  const auto& profile = resp.GetVec()[1].GetVec();
  ASSERT_GE(profile.size(), 1u);
  EXPECT_EQ(profile[0].type, RespExpr::ARRAY);
  const auto& stats = profile[0].GetVec();
  bool found_took = false;
  for (size_t i = 0; i + 1 < stats.size(); i += 2) {
    if (stats[i].GetString() == "took") {
      found_took = true;
      EXPECT_GE(stats[i + 1].GetInt().value_or(-1), 0);
    }
  }
  EXPECT_TRUE(found_took) << "Profile stats missing 'took' field";
}

TEST_F(SearchFamilyTest, FtHybridProfilePhases) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello", "vec", FloatVec1(1.0f)});

  auto resp = Run({"FT.PROFILE", "idx", "HYBRID", "QUERY", "SEARCH", "hello", "VSIM", "@vec", "$v",
                   "COMBINE", "RRF", "0", "LIMIT", "0", "5", "PARAMS", "2", "v", FloatVec1(1.0f)});

  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  const auto& stats = resp.GetVec()[1].GetVec()[0].GetVec();

  const RespExpr* phases_val = nullptr;
  for (size_t i = 0; i + 1 < stats.size(); i += 2) {
    if (stats[i].GetString() == "phases") {
      phases_val = &stats[i + 1];
      break;
    }
  }
  ASSERT_NE(phases_val, nullptr) << "'phases' key not found in profile stats";

  const auto& phases = phases_val->GetVec();
  bool found_text = false, found_knn = false, found_combine = false;
  for (size_t i = 0; i + 1 < phases.size(); i += 2) {
    string k = phases[i].GetString();
    if (k == "text_search")
      found_text = true;
    if (k == "knn_search")
      found_knn = true;
    if (k == "combine")
      found_combine = true;
  }
  EXPECT_TRUE(found_text) << "phases missing text_search";
  EXPECT_TRUE(found_knn) << "phases missing knn_search";
  EXPECT_TRUE(found_combine) << "phases missing combine";
}

TEST_F(SearchFamilyTest, FtHybridLinearOrdering) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "banana", "vec", FloatVec1(1.0f)});    // closest vector
  Run({"HSET", "d:2", "title", "cherry", "vec", FloatVec1(100.0f)});  // only text match

  // ALPHA=0 BETA=1 -> pure KNN (BETA=vector weight): d:1 (closest) first
  auto resp_knn = Run({"FT.HYBRID", "idx",    "SEARCH", "cherry", "VSIM", "@vec", "$v",
                       "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.0",  "BETA", "1.0",
                       "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_knn.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp_knn)[0], "d:1");

  // ALPHA=1 BETA=0 -> pure text (ALPHA=text weight): d:2 (only text match) first
  auto resp_text =
      Run({"FT.HYBRID", "idx",    "SEARCH", "cherry", "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "1.0",  "BETA", "0.0",
           "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_text.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp_text)[0], "d:2");
}

TEST_F(SearchFamilyTest, FtHybridLinearNoTextRescale) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple apple apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "vec", FloatVec1(2.0f)});

  auto agg = Run({"FT.AGGREGATE", "idx", "apple", "ADDSCORES", "SCORER", "BM25STD", "LOAD", "2",
                  "__key", "__score", "SORTBY", "2", "@__score", "DESC"});
  ASSERT_THAT(agg, ArgType(RespExpr::ARRAY));
  ASSERT_GE(agg.GetVec().size(), 3u);

  auto hybrid =
      Run({"FT.HYBRID", "idx",     "SEARCH", "apple",  "SCORER", "BM25STD", "VSIM",         "@vec",
           "$v",        "COMBINE", "LINEAR", "4",      "ALPHA",  "1.0",     "BETA",         "0.0",
           "LIMIT",     "0",       "2",      "PARAMS", "2",      "v",       FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(hybrid);
  ASSERT_EQ(HybridKeys(hybrid).size(), 2u);

  EXPECT_EQ(HybridKeys(hybrid)[0], map_string("__key", agg.GetVec()[1].GetVec()));
  EXPECT_EQ(HybridKeys(hybrid)[1], map_string("__key", agg.GetVec()[2].GetVec()));
  EXPECT_NEAR(HybridScore(hybrid, 0), map_score("__score", agg.GetVec()[1].GetVec()), 1e-6);
  EXPECT_NEAR(HybridScore(hybrid, 1), map_score("__score", agg.GetVec()[2].GetVec()), 1e-6);
}

TEST_F(SearchFamilyTest, FtHybridScorerBM25StdNorm) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple apple apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "vec", FloatVec1(2.0f)});

  auto search = Run({"FT.SEARCH", "idx", "apple", "NOCONTENT", "WITHSCORES", "SCORER",
                     "BM25STD.NORM", "LIMIT", "0", "2"});
  ASSERT_THAT(search, ArgType(RespExpr::ARRAY));
  ASSERT_GE(search.GetVec().size(), 5u);

  auto hybrid = Run({"FT.HYBRID", "idx",    "SEARCH", "apple",   "SCORER",       "BM25STD.NORM",
                     "VSIM",      "@vec",   "$v",     "COMBINE", "LINEAR",       "4",
                     "ALPHA",     "1.0",    "BETA",   "0.0",     "LIMIT",        "0",
                     "2",         "PARAMS", "2",      "v",       FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(hybrid);
  ASSERT_EQ(HybridKeys(hybrid).size(), 2u);

  EXPECT_EQ(HybridKeys(hybrid)[0], search.GetVec()[1].GetString());
  EXPECT_EQ(HybridKeys(hybrid)[1], search.GetVec()[3].GetString());
  EXPECT_NEAR(HybridScore(hybrid, 0), std::stod(search.GetVec()[2].GetString()), 1e-6);
  EXPECT_NEAR(HybridScore(hybrid, 1), std::stod(search.GetVec()[4].GetString()), 1e-6);
}

TEST_F(SearchFamilyTest, FtHybridScorerBM25StdTanh) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple apple apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "vec", FloatVec1(2.0f)});

  auto agg = Run({"FT.AGGREGATE", "idx", "apple", "ADDSCORES", "SCORER", "BM25STD.TANH",
                  "BM25STD_TANH_FACTOR", "20", "LOAD", "2", "__key", "__score", "SORTBY", "2",
                  "@__score", "DESC"});
  ASSERT_THAT(agg, ArgType(RespExpr::ARRAY));
  ASSERT_GE(agg.GetVec().size(), 3u);

  auto hybrid = Run({"FT.HYBRID",
                     "idx",
                     "SEARCH",
                     "apple",
                     "SCORER",
                     "BM25STD.TANH",
                     "BM25STD_TANH_FACTOR",
                     "20",
                     "VSIM",
                     "@vec",
                     "$v",
                     "COMBINE",
                     "LINEAR",
                     "4",
                     "ALPHA",
                     "1.0",
                     "BETA",
                     "0.0",
                     "LIMIT",
                     "0",
                     "2",
                     "PARAMS",
                     "2",
                     "v",
                     FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(hybrid);
  ASSERT_EQ(HybridKeys(hybrid).size(), 2u);

  EXPECT_EQ(HybridKeys(hybrid)[0], map_string("__key", agg.GetVec()[1].GetVec()));
  EXPECT_EQ(HybridKeys(hybrid)[1], map_string("__key", agg.GetVec()[2].GetVec()));
  EXPECT_NEAR(HybridScore(hybrid, 0), map_score("__score", agg.GetVec()[1].GetVec()), 1e-6);
  EXPECT_NEAR(HybridScore(hybrid, 1), map_score("__score", agg.GetVec()[2].GetVec()), 1e-6);
}

TEST_F(SearchFamilyTest, FtHybridLinearVectorSimilarity) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "foo", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "foo", "vec", FloatVec1(2.0f)});
  Run({"HSET", "d:3", "title", "foo", "vec", FloatVec1(3.0f)});

  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.0",  "BETA", "1.0",
                   "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);
  ASSERT_EQ(HybridKeys(resp), (vector<string>{"d:1", "d:2", "d:3"}));

  EXPECT_NEAR(HybridScore(resp, 0), 1.0, 1e-6);
  EXPECT_NEAR(HybridScore(resp, 1), 0.5, 1e-6);
  EXPECT_NEAR(HybridScore(resp, 2), 0.2, 1e-6);
}

TEST_F(SearchFamilyTest, FtHybridRrfDocInBothRanksHigher) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});                // in both
  Run({"HSET", "d:2", "title", "apple apple apple", "vec", FloatVec1(100.0f)});  // text only
  Run({"HSET", "d:3", "title", "cherry", "vec", FloatVec1(1.1f)});               // KNN only

  auto resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM", "@vec", "$v", "COMBINE", "RRF",
                   "0", "LIMIT", "0", "3", "PARAMS", "2", "v", FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 2);
  // d:1 in both lists -> highest RRF score
  EXPECT_EQ(HybridKeys(resp)[0], "d:1");
}

TEST_F(SearchFamilyTest, FtHybridRangeFilterRejected) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});

  // VSIM RANGE combined with FILTER would be silently ignored otherwise.
  auto resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM", "@vec", "$v", "RANGE", "0.5",
                   "FILTER", "apple", "LIMIT", "0", "5", "PARAMS", "2", "v", FloatVec1(1.0f)});
  ASSERT_EQ(resp.type, RespExpr::ERROR);
  EXPECT_THAT(string{resp.GetString()}, testing::HasSubstr("RANGE"));
}

TEST_F(SearchFamilyTest, FtHybridLoadWithYieldCombinedScore) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello world", "vec", FloatVec1(1.0f)});

  // LOAD suppresses default __score, but YIELD_SCORE_AS must still surface the combined score.
  auto resp = Run({"FT.HYBRID", "idx",          "SEARCH",
                   "hello",     "VSIM",         "@vec",
                   "$v",        "COMBINE",      "LINEAR",
                   "6",         "ALPHA",        "0.5",
                   "BETA",      "0.5",          "YIELD_SCORE_AS",
                   "my_score",  "LOAD",         "1",
                   "@title",    "LIMIT",        "0",
                   "5",         "PARAMS",       "2",
                   "v",         FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);
  ASSERT_GE(HybridTotal(resp), 1);
  const auto field_names = HybridDocFieldNames(resp, 0);
  EXPECT_TRUE(field_names.count("title"));
  EXPECT_TRUE(field_names.count("my_score")) << "YIELD_SCORE_AS must surface under LOAD";
  EXPECT_FALSE(field_names.count("__score"));
}

TEST_F(SearchFamilyTest, FtHybridLargeOffsetReturnsAllPages) {
  CreateFlatHashIdx();
  for (int i = 1; i <= 12; i++) {
    Run({"HSET", absl::StrCat("d:", i), "title", "foo bar", "vec",
         FloatVec1(static_cast<float>(i))});
  }

  // num_candidates default must scale with offset+limit -- otherwise paging starves.
  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
                   "LIMIT",     "8",      "4",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  const auto* docs = HybridDocs(resp);
  ASSERT_NE(docs, nullptr);
  EXPECT_EQ(docs->size(), 4u);
}

TEST_F(SearchFamilyTest, FtHybridReturnFields) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "body",    "TEXT",   "vec", "VECTOR",
       "FLAT",      "6",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2"});
  Run({"HSET", "d:1", "title", "hello world", "body", "some content", "vec", FloatVec1(1.0f)});

  // LOAD 1 @title: only "title" and "__score" should be present
  auto resp =
      Run({"FT.HYBRID", "idx",   "SEARCH", "hello", "VSIM",   "@vec", "$v",   "COMBINE",
           "LINEAR",    "4",     "ALPHA",  "0.5",   "BETA",   "0.5",  "LOAD", "1",
           "@title",    "LIMIT", "0",      "5",     "PARAMS", "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  ASSERT_GE(HybridTotal(resp), 1);
  auto field_names = HybridDocFieldNames(resp, 0);
  EXPECT_TRUE(field_names.count("title")) << "LOAD should include 'title'";
  EXPECT_FALSE(field_names.count("__key")) << "LOAD suppresses __key";
  EXPECT_FALSE(field_names.count("__score")) << "LOAD suppresses __score";
  EXPECT_FALSE(field_names.count("body")) << "LOAD should exclude 'body'";
  EXPECT_FALSE(field_names.count("vec")) << "LOAD should exclude 'vec'";
}

TEST_F(SearchFamilyTest, FtHybridLoadAll) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "body",    "TEXT",   "vec", "VECTOR",
       "FLAT",      "6",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2"});
  Run({"HSET", "d:1", "title", "hello world", "body", "some content", "vec", FloatVec1(1.0f)});

  // LOAD * surfaces every stored field on the doc; __key/__score are suppressed.
  auto resp =
      Run({"FT.HYBRID", "idx", "SEARCH", "hello",  "VSIM", "@vec", "$v",           "COMBINE",
           "LINEAR",    "4",   "ALPHA",  "0.5",    "BETA", "0.5",  "LOAD",         "*",
           "LIMIT",     "0",   "5",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  ASSERT_GE(HybridTotal(resp), 1);
  const auto field_names = HybridDocFieldNames(resp, 0);
  EXPECT_TRUE(field_names.count("title")) << "LOAD * must include 'title'";
  EXPECT_TRUE(field_names.count("body")) << "LOAD * must include 'body'";
  EXPECT_FALSE(field_names.count("__key")) << "LOAD suppresses __key";
  EXPECT_FALSE(field_names.count("__score")) << "LOAD suppresses __score";
}

TEST_F(SearchFamilyTest, FtHybridScorerTfidf) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello world", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "hello earth", "vec", FloatVec1(2.0f)});

  // SCORER in SEARCH clause (primary position).
  auto resp =
      Run({"FT.HYBRID", "idx",     "SEARCH", "hello",  "SCORER", "TFIDF", "VSIM",         "@vec",
           "$v",        "COMBINE", "LINEAR", "4",      "ALPHA",  "0.5",   "BETA",         "0.5",
           "LIMIT",     "0",       "5",      "PARAMS", "2",      "v",     FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 1);

  // SCORER also accepted after VSIM (legacy position)
  resp =
      Run({"FT.HYBRID", "idx", "SEARCH", "hello",  "VSIM", "@vec", "$v",           "COMBINE",
           "LINEAR",    "4",   "ALPHA",  "0.5",    "BETA", "0.5",  "SCORER",       "TFIDF.DOCNORM",
           "LIMIT",     "0",   "5",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  EXPECT_GE(HybridTotal(resp), 1);
}

TEST_F(SearchFamilyTest, FtHybridLimitOffset) {
  CreateFlatHashIdx();
  for (int i = 1; i <= 4; i++)
    Run({"HSET", absl::StrCat("d:", i), "title", "foo bar", "vec",
         FloatVec1(static_cast<float>(i))});

  // LIMIT 0 4: all 4 docs
  auto resp_full =
      Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
           "LIMIT",     "0",      "4",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_full.type, RespExpr::ARRAY);
  const int64_t total = HybridTotal(resp_full);
  EXPECT_GE(total, 4);
  const auto* docs_full = HybridDocs(resp_full);
  ASSERT_NE(docs_full, nullptr);
  EXPECT_EQ(docs_full->size(), 4u);

  // LIMIT 2 2: same total, 2 docs returned
  auto resp_slice =
      Run({"FT.HYBRID", "idx",    "SEARCH", "foo",    "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
           "LIMIT",     "2",      "2",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_slice.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridTotal(resp_slice), total);
  const auto* docs_slice = HybridDocs(resp_slice);
  ASSERT_NE(docs_slice, nullptr);
  EXPECT_EQ(docs_slice->size(), 2u);
}

TEST_F(SearchFamilyTest, FtHybridMissingVectorParam) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "hello", "vec", FloatVec1(1.0f)});

  // No PARAMS -> $v not found
  auto resp = Run({"FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec", "$v", "COMBINE", "LINEAR",
                   "4", "ALPHA", "0.5", "BETA", "0.5", "LIMIT", "0", "5"});
  EXPECT_THAT(resp, ErrArg("Vector parameter not found"));
}

TEST_F(SearchFamilyTest, FtHybridHnswBasic) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "apple fruit", "vec", FloatVec1(1.0f)});
  Run({"HSET", "h:2", "title", "banana fruit", "vec", FloatVec1(2.0f)});
  Run({"HSET", "h:3", "title", "cherry", "vec", FloatVec1(3.0f)});

  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "fruit",  "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
                   "LIMIT",     "0",      "5",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 2);
  EXPECT_EQ(HybridKeys(resp)[0], "h:1");  // closest vector + text match
  EXPECT_GT(HybridScore(resp, 0), 0.f);
}

TEST_F(SearchFamilyTest, FtHybridHnswScorePresent) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "hello world", "vec", FloatVec1(1.0f)});
  Run({"HSET", "h:2", "title", "hello earth", "vec", FloatVec1(5.0f)});

  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "hello",  "VSIM", "@vec", "$v",
                   "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.5",  "BETA", "0.5",
                   "LIMIT",     "0",      "5",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  const auto* docs = HybridDocs(resp);
  ASSERT_NE(docs, nullptr);
  for (size_t i = 0; i < docs->size(); i++)
    EXPECT_GT(HybridScore(resp, i), 0.f) << "doc " << i << " missing score";
}

TEST_F(SearchFamilyTest, FtHybridHnswRrf) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "apple fruit", "vec", FloatVec1(1.0f)});
  Run({"HSET", "h:2", "title", "banana fruit", "vec", FloatVec1(2.0f)});
  Run({"HSET", "h:3", "title", "cherry", "vec", FloatVec1(3.0f)});

  auto resp = Run({"FT.HYBRID", "idx", "SEARCH", "fruit", "VSIM", "@vec", "$v", "COMBINE", "RRF",
                   "0", "LIMIT", "0", "5", "PARAMS", "2", "v", FloatVec1(1.0f)});

  ASSERT_HYBRID_RESP(resp);
  EXPECT_GE(HybridTotal(resp), 2);
  EXPECT_EQ(HybridKeys(resp)[0], "h:1");  // in both text and KNN -> highest RRF
}

TEST_F(SearchFamilyTest, FtHybridHnswOrdering) {
  CreateHnswHashIdx();
  Run({"HSET", "h:1", "title", "banana", "vec", FloatVec1(1.0f)});    // closest vector
  Run({"HSET", "h:2", "title", "cherry", "vec", FloatVec1(100.0f)});  // only text match

  // ALPHA=0 BETA=1 -> pure KNN (BETA=vector weight): h:1 first
  auto resp_knn = Run({"FT.HYBRID", "idx",    "SEARCH", "cherry", "VSIM", "@vec", "$v",
                       "COMBINE",   "LINEAR", "4",      "ALPHA",  "0.0",  "BETA", "1.0",
                       "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_knn.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp_knn)[0], "h:1");

  // ALPHA=1 BETA=0 -> pure text (ALPHA=text weight): h:2 first
  auto resp_text =
      Run({"FT.HYBRID", "idx",    "SEARCH", "cherry", "VSIM", "@vec", "$v",
           "COMBINE",   "LINEAR", "4",      "ALPHA",  "1.0",  "BETA", "0.0",
           "LIMIT",     "0",      "3",      "PARAMS", "2",    "v",    FloatVec1(1.0f)});
  ASSERT_EQ(resp_text.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp_text)[0], "h:2");
}

TEST_F(SearchFamilyTest, FtHybridYieldTextScore) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple fruit", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(2.0f)});

  // YIELD_SCORE_AS in SEARCH clause adds text_score field before __key
  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "apple",   "YIELD_SCORE_AS", "text_s",
                   "VSIM",      "@vec",   "$v",     "COMBINE", "LINEAR",         "4",
                   "ALPHA",     "0.5",    "BETA",   "0.5",     "LIMIT",          "0",
                   "3",         "PARAMS", "2",      "v",       FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  const auto* doc_list = HybridDocs(resp);
  ASSERT_NE(doc_list, nullptr);
  ASSERT_GE(doc_list->size(), 1u);

  // First field pair must be "text_s" (before __key)
  const auto& first_doc = (*doc_list)[0].GetVec();
  EXPECT_EQ(first_doc[0].GetString(), "text_s");
  float ts = 0.f;
  EXPECT_TRUE(absl::SimpleAtof(first_doc[1].GetView(), &ts));
  EXPECT_GE(ts, 0.f);
  // __key follows text_s
  EXPECT_EQ(first_doc[2].GetString(), "__key");
}

TEST_F(SearchFamilyTest, FtHybridYieldVsimScore) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});

  // YIELD_SCORE_AS in VSIM clause emits the vsim alias after __score.
  auto resp = Run({"FT.HYBRID",
                   "idx",
                   "SEARCH",
                   "apple",
                   "VSIM",
                   "@vec",
                   "$v",
                   "YIELD_SCORE_AS",
                   "vsim_s",
                   "COMBINE",
                   "LINEAR",
                   "4",
                   "ALPHA",
                   "0.5",
                   "BETA",
                   "0.5",
                   "LIMIT",
                   "0",
                   "3",
                   "PARAMS",
                   "2",
                   "v",
                   FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  const auto* doc_list = HybridDocs(resp);
  ASSERT_NE(doc_list, nullptr);
  ASSERT_GE(doc_list->size(), 1u);

  const auto& fields = (*doc_list)[0].GetVec();
  // Find vsim_s position -- should be after __score
  int score_pos = -1, vsim_pos = -1;
  for (size_t i = 0; i + 1 < fields.size(); i += 2) {
    if (fields[i].GetString() == "__score")
      score_pos = static_cast<int>(i);
    if (fields[i].GetString() == "vsim_s")
      vsim_pos = static_cast<int>(i);
  }
  ASSERT_GE(score_pos, 0) << "__score not found";
  ASSERT_GE(vsim_pos, 0) << "vsim_s not found";
  EXPECT_LT(score_pos, vsim_pos) << "__score should appear before vsim_s";

  float vs = 0.f;
  EXPECT_TRUE(absl::SimpleAtof(fields[vsim_pos + 1].GetView(), &vs));
  // d:1 has distance=0 from query -> vsim = 1/(1+0*0) = 1.0
  EXPECT_FLOAT_EQ(vs, 1.0f);
}

TEST_F(SearchFamilyTest, FtHybridFilterFlat) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "tag",     "TAG",    "vec", "VECTOR",
       "FLAT",      "6",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2"});
  Run({"HSET", "d:1", "title", "apple", "tag", "red", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "tag", "blue", "vec", FloatVec1(0.9f)});
  Run({"HSET", "d:3", "title", "cherry", "tag", "red", "vec", FloatVec1(0.5f)});

  // FILTER @tag:{red} restricts KNN candidates to d:1 and d:3
  auto resp =
      Run({"FT.HYBRID",  "idx",     "SEARCH", "apple",  "VSIM",  "@vec", "$v",           "FILTER",
           "@tag:{red}", "COMBINE", "LINEAR", "4",      "ALPHA", "0.5",  "BETA",         "0.5",
           "LIMIT",      "0",       "5",      "PARAMS", "2",     "v",    FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  auto rkeys = HybridKeys(resp);
  // d:1 matches both text AND is in FILTER -> highest combined score.
  // d:2 (blue) may still appear via text path but with has_knn=false (lower combined score).
  ASSERT_FALSE(rkeys.empty());
  EXPECT_EQ(rkeys[0], "d:1");
}

TEST_F(SearchFamilyTest, FtHybridFilterHnsw) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "tag",     "TAG",    "vec", "VECTOR",
       "HNSW",      "8",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2",        "M",     "16"});
  Run({"HSET", "d:1", "title", "apple", "tag", "red", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "tag", "blue", "vec", FloatVec1(0.9f)});
  Run({"HSET", "d:3", "title", "cherry", "tag", "red", "vec", FloatVec1(0.5f)});

  // FILTER restricts HNSW KNN to tag=red docs only
  auto resp =
      Run({"FT.HYBRID",  "idx",     "SEARCH", "apple",  "VSIM",  "@vec", "$v",           "FILTER",
           "@tag:{red}", "COMBINE", "LINEAR", "4",      "ALPHA", "0.5",  "BETA",         "0.5",
           "LIMIT",      "0",       "5",      "PARAMS", "2",     "v",    FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  auto rkeys = HybridKeys(resp);
  ASSERT_FALSE(rkeys.empty());
  EXPECT_EQ(rkeys[0], "d:1");  // best text + closest vector in filter

  // d:2 (blue) should NOT be in KNN results (excluded by filter)
  // It may appear via text only with lower score
  const auto* doc_list = HybridDocs(resp);
  if (doc_list && !rkeys.empty()) {
    // d:1 (in both text and filtered-KNN) ranks above d:3 (only filtered-KNN)
    auto it1 = std::find(rkeys.begin(), rkeys.end(), "d:1");
    auto it3 = std::find(rkeys.begin(), rkeys.end(), "d:3");
    if (it1 != rkeys.end() && it3 != rkeys.end()) {
      EXPECT_LT(it1 - rkeys.begin(), it3 - rkeys.begin());
    }
  }
}

TEST_F(SearchFamilyTest, FtHybridRangeFlat) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(1.3f)});  // dist=0.3 from query
  Run({"HSET", "d:3", "title", "cherry", "vec", FloatVec1(5.0f)});  // dist=4.0 from query

  // RANGE 0.5: only d:1 (dist=0) and d:2 (dist=0.3) within radius, d:3 (dist=4.0) excluded
  auto resp =
      Run({"FT.HYBRID", "idx",     "SEARCH", "apple",  "VSIM",  "@vec", "$v",           "RANGE",
           "0.5",       "COMBINE", "LINEAR", "4",      "ALPHA", "0.5",  "BETA",         "0.5",
           "LIMIT",     "0",       "5",      "PARAMS", "2",     "v",    FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  auto rkeys = HybridKeys(resp);

  // d:3 is outside radius -> should NOT be in KNN candidates
  // It may appear via text path but with low combined score
  // d:1 (closest + text match) should rank first
  ASSERT_FALSE(rkeys.empty());
  EXPECT_EQ(rkeys[0], "d:1");

  resp =
      Run({"FT.HYBRID", "idx", "SEARCH",  "apple",  "VSIM", "@vec",  "$v",           "RANGE", "0.5",
           "EPSILON",   "0.1", "COMBINE", "LINEAR", "4",    "ALPHA", "0.5",          "BETA",  "0.5",
           "LIMIT",     "0",   "5",       "PARAMS", "2",    "v",     FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("EPSILON"));
}

TEST_F(SearchFamilyTest, FtHybridRangeHnsw) {
  Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",    "d:",
       "SCHEMA",    "title",   "TEXT", "vec",  "VECTOR",          "HNSW", "8",
       "TYPE",      "FLOAT32", "DIM",  "1",    "DISTANCE_METRIC", "L2",   "M",
       "16"});
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(1.2f)});  // dist=0.2
  Run({"HSET", "d:3", "title", "cherry", "vec", FloatVec1(5.0f)});  // dist=4.0

  // RANGE 0.5: d:3 far outside radius
  auto resp =
      Run({"FT.HYBRID", "idx",     "SEARCH", "apple",  "VSIM",  "@vec", "$v",           "RANGE",
           "0.5",       "COMBINE", "LINEAR", "4",      "ALPHA", "0.5",  "BETA",         "0.5",
           "LIMIT",     "0",       "5",      "PARAMS", "2",     "v",    FloatVec1(1.0f)});

  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  auto rkeys = HybridKeys(resp);
  ASSERT_FALSE(rkeys.empty());
  EXPECT_EQ(rkeys[0], "d:1");

  resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM",    "@vec",         "$v",
              "RANGE",     "4",   "RADIUS", "0.5",   "EPSILON", "0.1",          "COMBINE",
              "LINEAR",    "4",   "ALPHA",  "0.5",   "BETA",    "0.5",          "LIMIT",
              "0",         "5",   "PARAMS", "2",     "v",       FloatVec1(1.0f)});
  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp)[0], "d:1");

  resp = Run({"FT.HYBRID", "idx", "SEARCH",  "apple", "VSIM",   "@vec",         "$v",
              "RANGE",     "4",   "EPSILON", "0.1",   "RADIUS", "0.5",          "COMBINE",
              "LINEAR",    "4",   "ALPHA",   "0.5",   "BETA",   "0.5",          "LIMIT",
              "0",         "5",   "PARAMS",  "2",     "v",      FloatVec1(1.0f)});
  ASSERT_EQ(resp.type, RespExpr::ARRAY);
  EXPECT_EQ(HybridKeys(resp)[0], "d:1");

  resp =
      Run({"FT.HYBRID", "idx", "SEARCH",  "apple",  "VSIM", "@vec",  "$v",           "RANGE", "2",
           "EPSILON",   "0.1", "COMBINE", "LINEAR", "4",    "ALPHA", "0.5",          "BETA",  "0.5",
           "LIMIT",     "0",   "5",       "PARAMS", "2",    "v",     FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("RADIUS"));

  resp =
      Run({"FT.HYBRID", "idx", "SEARCH",  "apple",  "VSIM", "@vec",  "$v",           "RANGE", "2",
           "RADIUS",    "inf", "COMBINE", "LINEAR", "4",    "ALPHA", "0.5",          "BETA",  "0.5",
           "LIMIT",     "0",   "5",       "PARAMS", "2",    "v",     FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("RADIUS"));

  resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM",    "@vec",         "$v",
              "RANGE",     "4",   "RADIUS", "0.5",   "EPSILON", "inf",          "COMBINE",
              "LINEAR",    "4",   "ALPHA",  "0.5",   "BETA",    "0.5",          "LIMIT",
              "0",         "5",   "PARAMS", "2",     "v",       FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("EPSILON"));

  resp = Run({"FT.HYBRID", "idx", "SEARCH", "apple", "VSIM",    "@vec",         "$v",
              "RANGE",     "4",   "RADIUS", "0.5",   "EPSILON", "2000000",      "COMBINE",
              "LINEAR",    "4",   "ALPHA",  "0.5",   "BETA",    "0.5",          "LIMIT",
              "0",         "5",   "PARAMS", "2",     "v",       FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("EPSILON"));
  // d:2 within radius -> should be in results
  EXPECT_TRUE(std::find(rkeys.begin(), rkeys.end(), "d:2") != rkeys.end());
}

// vsim_score formula must follow the distance metric:
//   L2:        1 / (1 + d*d)
//   COSINE/IP: (2 - d) / 2
TEST_F(SearchFamilyTest, FtHybridVsimScoreCosineMetric) {
  Run({"FT.CREATE", "idx",     "ON",   "HASH", "PREFIX",          "1",     "d:",
       "SCHEMA",    "title",   "TEXT", "vec",  "VECTOR",          "FLAT",  "6",
       "TYPE",      "FLOAT32", "DIM",  "3",    "DISTANCE_METRIC", "COSINE"});
  // d:1 vector is identical to the query -> cosine_distance = 0 -> vsim = (2 - 0) / 2 = 1.0
  Run({"HSET", "d:1", "title", "apple", "vec", Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  // d:2 vector is orthogonal -> cosine_distance = 1 -> vsim = (2 - 1) / 2 = 0.5
  Run({"HSET", "d:2", "title", "apple", "vec", Vec3ToBytes(0.0f, 1.0f, 0.0f)});

  auto resp = Run({"FT.HYBRID",
                   "idx",
                   "SEARCH",
                   "apple",
                   "VSIM",
                   "@vec",
                   "$v",
                   "YIELD_SCORE_AS",
                   "vs",
                   "COMBINE",
                   "LINEAR",
                   "4",
                   "ALPHA",
                   "0.0",
                   "BETA",
                   "1.0",
                   "LIMIT",
                   "0",
                   "5",
                   "PARAMS",
                   "2",
                   "v",
                   Vec3ToBytes(1.0f, 0.0f, 0.0f)});
  ASSERT_HYBRID_RESP(resp);

  auto keys = HybridKeys(resp);
  ASSERT_GE(keys.size(), 2u);
  // d:1 first because cosine_distance=0 is the best match.
  EXPECT_EQ(keys[0], "d:1");

  // Per-doc lookup since order may vary for ties.
  auto find_vs = [&](string_view key) {
    for (size_t i = 0; i < keys.size(); i++) {
      if (keys[i] == key)
        return HybridScore(resp, i, "vs");
    }
    return -1.f;
  };
  EXPECT_NEAR(find_vs("d:1"), 1.0f, 1e-4);
  EXPECT_NEAR(find_vs("d:2"), 0.5f, 1e-3);
}

// L2 metric uses 1 / (1 + d*d); for a vector at Euclidean distance 1 from the query the
// expected similarity is 0.5 (since 1/(1+1) = 0.5).
TEST_F(SearchFamilyTest, FtHybridVsimScoreL2Formula) {
  CreateFlatHashIdx();
  Run({"HSET", "d:0", "title", "apple", "vec", FloatVec1(0.0f)});  // d=0 -> vsim = 1.0
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});  // d=1 -> vsim = 0.5
  Run({"HSET", "d:2", "title", "apple", "vec", FloatVec1(2.0f)});  // d=2 -> vsim = 0.2

  auto resp = Run({"FT.HYBRID",
                   "idx",
                   "SEARCH",
                   "apple",
                   "VSIM",
                   "@vec",
                   "$v",
                   "YIELD_SCORE_AS",
                   "vs",
                   "COMBINE",
                   "LINEAR",
                   "4",
                   "ALPHA",
                   "0.0",
                   "BETA",
                   "1.0",
                   "LIMIT",
                   "0",
                   "5",
                   "PARAMS",
                   "2",
                   "v",
                   FloatVec1(0.0f)});
  ASSERT_HYBRID_RESP(resp);

  auto keys = HybridKeys(resp);
  auto find_vs = [&](string_view key) {
    for (size_t i = 0; i < keys.size(); i++) {
      if (keys[i] == key)
        return HybridScore(resp, i, "vs");
    }
    return -1.f;
  };
  EXPECT_NEAR(find_vs("d:0"), 1.0f, 1e-4);
  EXPECT_NEAR(find_vs("d:1"), 0.5f, 1e-4);
  EXPECT_NEAR(find_vs("d:2"), 0.2f, 1e-3);
}

// Docs missing from the text pipeline must not carry a YIELD_SCORE_AS text score field,
// otherwise consumers cannot distinguish "no match" from "score = 0".
TEST_F(SearchFamilyTest, FtHybridTextScoreOnlyForTextMatched) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(1.0f)});  // no text match for "apple"

  auto resp = Run({"FT.HYBRID", "idx",    "SEARCH", "apple",   "YIELD_SCORE_AS", "ts",
                   "VSIM",      "@vec",   "$v",     "COMBINE", "LINEAR",         "4",
                   "ALPHA",     "0.5",    "BETA",   "0.5",     "LIMIT",          "0",
                   "5",         "PARAMS", "2",      "v",       FloatVec1(1.0f)});
  ASSERT_HYBRID_RESP(resp);

  auto keys = HybridKeys(resp);
  ASSERT_EQ(keys.size(), 2u);
  for (size_t i = 0; i < keys.size(); i++) {
    const auto names = HybridDocFieldNames(resp, i);
    if (keys[i] == "d:1") {
      EXPECT_TRUE(names.count("ts")) << "d:1 has text match -> ts must be present";
    } else if (keys[i] == "d:2") {
      EXPECT_FALSE(names.count("ts")) << "d:2 has no text match -> ts must be absent";
    }
  }
}

// FT.PROFILE HYBRID must respect FILTER inside VSIM (regression for previously silent drop).
TEST_F(SearchFamilyTest, FtHybridProfileWithFilter) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "tag",     "TAG",    "vec", "VECTOR",
       "FLAT",      "6",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2"});
  Run({"HSET", "d:1", "title", "apple", "tag", "red", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "tag", "blue", "vec", FloatVec1(0.9f)});
  Run({"HSET", "d:3", "title", "cherry", "tag", "red", "vec", FloatVec1(0.5f)});

  auto resp = Run({"FT.PROFILE", "idx", "HYBRID", "QUERY",        "SEARCH",  "apple",  "VSIM",
                   "@vec",       "$v",  "FILTER", "@tag:{red}",   "COMBINE", "LINEAR", "4",
                   "ALPHA",      "0.5", "BETA",   "0.5",          "LIMIT",   "0",      "5",
                   "PARAMS",     "2",   "v",      FloatVec1(1.0f)});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  // d:1 (matches text AND tag=red) must rank first; d:2 (blue tag) must not be the top result.
  const auto& sr = resp.GetVec()[0];
  ASSERT_HYBRID_RESP(sr);
  auto keys = HybridKeys(sr);
  ASSERT_FALSE(keys.empty());
  EXPECT_EQ(keys[0], "d:1");
}

// FT.PROFILE HYBRID must honor RANGE (previously hardcoded to KNN inside profile path).
TEST_F(SearchFamilyTest, FtHybridProfileWithRange) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "apple", "vec", FloatVec1(1.0f)});   // dist=0
  Run({"HSET", "d:2", "title", "banana", "vec", FloatVec1(1.3f)});  // dist=0.3
  Run({"HSET", "d:3", "title", "cherry", "vec", FloatVec1(5.0f)});  // dist=4.0 (outside)

  auto resp = Run({"FT.PROFILE", "idx", "HYBRID", "QUERY",        "SEARCH",  "apple",  "VSIM",
                   "@vec",       "$v",  "RANGE",  "0.5",          "COMBINE", "LINEAR", "4",
                   "ALPHA",      "0.5", "BETA",   "0.5",          "LIMIT",   "0",      "5",
                   "PARAMS",     "2",   "v",      FloatVec1(1.0f)});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  const auto& sr = resp.GetVec()[0];
  ASSERT_HYBRID_RESP(sr);
  auto keys = HybridKeys(sr);
  ASSERT_FALSE(keys.empty());
  EXPECT_EQ(keys[0], "d:1");
}

// FT.PROFILE HYBRID must validate the schema (previously silent drop for bad fields/dim).
TEST_F(SearchFamilyTest, FtHybridProfileSchemaValidation) {
  CreateFlatHashIdx3();
  Run({"HSET", "d:1", "title", "apple", "vec", Vec3ToBytes(1, 0, 0)});

  // Not a vector field
  auto bad_field = Run({"FT.PROFILE",
                        "idx",
                        "HYBRID",
                        "QUERY",
                        "SEARCH",
                        "apple",
                        "VSIM",
                        "@title",
                        "$v",
                        "COMBINE",
                        "LINEAR",
                        "4",
                        "ALPHA",
                        "0.5",
                        "BETA",
                        "0.5",
                        "LIMIT",
                        "0",
                        "5",
                        "PARAMS",
                        "2",
                        "v",
                        Vec3ToBytes(1, 0, 0)});
  EXPECT_THAT(bad_field, ErrArg("is not a vector field"));

  // Dim mismatch (DIM=3 but passing a 1-float vector)
  auto bad_dim =
      Run({"FT.PROFILE", "idx",     "HYBRID", "QUERY",  "SEARCH", "apple", "VSIM",         "@vec",
           "$v",         "COMBINE", "LINEAR", "4",      "ALPHA",  "0.5",   "BETA",         "0.5",
           "LIMIT",      "0",       "5",      "PARAMS", "2",      "v",     FloatVec1(1.0f)});
  EXPECT_THAT(bad_dim, ErrArg("does not match"));
}

// FT.PROFILE HYBRID with HNSW + FILTER exercises the post-hop Knn path that an earlier version
// neither supported nor validated in profile mode.
TEST_F(SearchFamilyTest, FtHybridProfileWithFilterHnsw) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "tag",     "TAG",    "vec", "VECTOR",
       "HNSW",      "8",     "TYPE", "FLOAT32", "DIM",    "1",   "DISTANCE_METRIC",
       "L2",        "M",     "16"});
  Run({"HSET", "d:1", "title", "apple", "tag", "red", "vec", FloatVec1(1.0f)});
  Run({"HSET", "d:2", "title", "apple", "tag", "blue", "vec", FloatVec1(0.9f)});
  Run({"HSET", "d:3", "title", "cherry", "tag", "red", "vec", FloatVec1(0.5f)});

  auto resp = Run({"FT.PROFILE", "idx", "HYBRID", "QUERY",        "SEARCH",  "apple",  "VSIM",
                   "@vec",       "$v",  "FILTER", "@tag:{red}",   "COMBINE", "LINEAR", "4",
                   "ALPHA",      "0.5", "BETA",   "0.5",          "LIMIT",   "0",      "5",
                   "PARAMS",     "2",   "v",      FloatVec1(1.0f)});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);

  const auto& sr = resp.GetVec()[0];
  ASSERT_HYBRID_RESP(sr);
  auto keys = HybridKeys(sr);
  ASSERT_FALSE(keys.empty());
  EXPECT_EQ(keys[0], "d:1");  // best text + closest vector in filter
}

// Pre-flight dim validation must fail before scheduling the multi-shard text+filter hop.
TEST_F(SearchFamilyTest, FtHybridFilterHnswBadDim) {
  Run({"FT.CREATE", "idx",   "ON",   "HASH",    "PREFIX", "1",   "d:",
       "SCHEMA",    "title", "TEXT", "tag",     "TAG",    "vec", "VECTOR",
       "HNSW",      "8",     "TYPE", "FLOAT32", "DIM",    "3",   "DISTANCE_METRIC",
       "L2",        "M",     "16"});
  Run({"HSET", "d:1", "title", "apple", "tag", "red", "vec", Vec3ToBytes(1, 0, 0)});

  // Index DIM=3, query vector is 1 float -> must error out with size mismatch.
  auto resp =
      Run({"FT.HYBRID",  "idx",     "SEARCH", "apple",  "VSIM",  "@vec", "$v",           "FILTER",
           "@tag:{red}", "COMBINE", "LINEAR", "4",      "ALPHA", "0.5",  "BETA",         "0.5",
           "LIMIT",      "0",       "5",      "PARAMS", "2",     "v",    FloatVec1(1.0f)});
  EXPECT_THAT(resp, ErrArg("does not match"));
}

// FT.PROFILE ... LIMITED replaces each event's `children` array with the count of immediate
// children. Verify both modes (verbose array vs. compact long).
TEST_F(SearchFamilyTest, FtProfileLimited) {
  Run({"FT.CREATE", "i1", "SCHEMA", "name", "TEXT"});
  Run({"HSET", "doc1", "name", "alpha beta gamma delta"});

  // 3-term AND query -> root Logical{n=3,o=and} must have a `children` entry to compare.
  const char* query = "alpha beta gamma";

  // Verbose mode: children is an ARRAY of nested event maps.
  auto verbose = Run({"FT.PROFILE", "i1", "SEARCH", "QUERY", query});
  ASSERT_ARRAY_OF_TWO_ARRAYS(verbose);
  const auto& verbose_shard = verbose.GetVec()[1].GetVec()[1].GetVec();
  ASSERT_THAT(verbose_shard, ElementsAre("took", _, "tree", _));
  const auto& verbose_tree = verbose_shard[3].GetVec();
  ASSERT_GE(verbose_tree.size(), 10u) << "expected root event with children pair";
  EXPECT_EQ(verbose_tree[8].GetString(), "children");
  EXPECT_EQ(verbose_tree[9].type, RespExpr::ARRAY);
  EXPECT_GT(verbose_tree[9].GetVec().size(), 0u);

  // LIMITED mode: children is a LONG (the count), not an array.
  auto limited = Run({"FT.PROFILE", "i1", "SEARCH", "LIMITED", "QUERY", query});
  ASSERT_ARRAY_OF_TWO_ARRAYS(limited);
  const auto& limited_shard = limited.GetVec()[1].GetVec()[1].GetVec();
  ASSERT_THAT(limited_shard, ElementsAre("took", _, "tree", _));
  const auto& limited_tree = limited_shard[3].GetVec();
  ASSERT_GE(limited_tree.size(), 10u) << "expected root event with children pair";
  EXPECT_EQ(limited_tree[8].GetString(), "children");
  EXPECT_EQ(limited_tree[9].type, RespExpr::INT64) << "LIMITED must collapse children to a count";
  EXPECT_GT(limited_tree[9].GetInt().value_or(0), 0);
}

// LIMITED also applies to FT.PROFILE HYBRID.
TEST_F(SearchFamilyTest, FtHybridProfileLimited) {
  CreateFlatHashIdx();
  Run({"HSET", "d:1", "title", "alpha beta gamma", "vec", FloatVec1(1.0f)});

  auto resp =
      Run({"FT.PROFILE", "idx",  "HYBRID",       "LIMITED", "QUERY",  "SEARCH", "alpha beta gamma",
           "VSIM",       "@vec", "$v",           "COMBINE", "LINEAR", "4",      "ALPHA",
           "0.5",        "BETA", "0.5",          "LIMIT",   "0",      "5",      "PARAMS",
           "2",          "v",    FloatVec1(1.0f)});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  const auto& profile = resp.GetVec()[1].GetVec();
  ASSERT_GE(profile.size(), 2u);
  const auto& shard_tree = profile[1].GetVec()[3].GetVec();
  // Root event must have a `children` entry (3-term AND query) -- and that entry must be a count.
  bool found_children = false;
  for (size_t i = 0; i + 1 < shard_tree.size(); i += 2) {
    if (shard_tree[i].GetString() == "children") {
      found_children = true;
      EXPECT_NE(shard_tree[i + 1].type, RespExpr::ARRAY)
          << "LIMITED must not emit a children array";
    }
  }
  EXPECT_TRUE(found_children) << "expected root event to have a children entry";
}

// Profile tree must be a properly nested structure: the root event's "children" array contains
// the depth+1 event maps. Regression for a previously-broken flat layout that emitted child
// events as siblings of the parent's took/tree fields.
TEST_F(SearchFamilyTest, FtProfileTreeIsNested) {
  Run({"FT.CREATE", "i1", "SCHEMA", "name", "TEXT"});
  Run({"HSET", "doc1", "name", "alpha beta gamma"});

  // (a | b) c d compiles to Logical{n=3,o=and} with three child iterators.
  auto resp = Run({"FT.PROFILE", "i1", "SEARCH", "QUERY", "(alpha | beta) gamma alpha"});
  ASSERT_ARRAY_OF_TWO_ARRAYS(resp);
  const auto& profile_result = resp.GetVec()[1].GetVec();
  ASSERT_GE(profile_result.size(), 2u);  // general stats + at least one shard
  const auto& shard_resp = profile_result[1].GetVec();
  ASSERT_THAT(shard_resp, ElementsAre("took", _, "tree", _));

  const auto& root_event = shard_resp[3].GetVec();
  // Root event should have total_time, operation, self_time, processed and optional children.
  ASSERT_GE(root_event.size(), 8u);
  EXPECT_EQ(root_event[0].GetString(), "total_time");
  EXPECT_EQ(root_event[2].GetString(), "operation");
  EXPECT_EQ(root_event[4].GetString(), "self_time");
  EXPECT_EQ(root_event[6].GetString(), "processed");
  // Typo "procecssed" must not appear.
  for (size_t i = 0; i < root_event.size(); i += 2)
    EXPECT_NE(root_event[i].GetString(), "procecssed") << "old typo leaked into the response";

  // For "(alpha | beta) gamma alpha" the parser yields a Logical{n,o=and} root; expect children.
  if (root_event.size() >= 10) {
    EXPECT_EQ(root_event[8].GetString(), "children");
    EXPECT_EQ(root_event[9].type, RespExpr::ARRAY);
    EXPECT_GT(root_event[9].GetVec().size(), 0u);
    // Each child is itself a map with total_time/operation/self_time/processed.
    const auto& first_child = root_event[9].GetVec()[0].GetVec();
    ASSERT_GE(first_child.size(), 8u);
    EXPECT_EQ(first_child[0].GetString(), "total_time");
    EXPECT_EQ(first_child[2].GetString(), "operation");
  }
}

}  // namespace dfly
