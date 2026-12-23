// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/search/search_family.h"

#include <absl/container/flat_hash_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/flags/flag.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/types/span.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <functional>
#include <ranges>
#include <variant>
#include <vector>

#include "base/logging.h"
#include "core/search/indices.h"
#include "core/search/query_driver.h"
#include "core/search/scoring.h"
#include "core/search/search.h"
#include "core/search/vector_utils.h"
#include "facade/cmd_arg_parser.h"
#include "facade/error.h"
#include "facade/reply_builder.h"
#include "server/acl/acl_commands_def.h"
#include "server/acl/validator.h"
#include "server/cluster/coordinator.h"
#include "server/command_registry.h"
#include "server/config_registry.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/namespaces.h"
#include "server/search/aggregator.h"
#include "server/search/doc_index.h"
#include "server/search/global_hnsw_index.h"
#include "server/server_state.h"
#include "server/transaction.h"
#include "server/tx_base.h"
#include "src/core/overloaded.h"

namespace rng = std::ranges;

ABSL_FLAG(bool, search_reject_legacy_field, true, "FT.AGGREGATE: Reject legacy field names.");
ABSL_FLAG(bool, cluster_search, false,
          "Enable search commands for cross-shard search. turned off by default for safety.");

ABSL_FLAG(size_t, MAXSEARCHRESULTS, 1000000, "Maximum number of results from ft.search command");

ABSL_FLAG(size_t, search_query_string_bytes, 10240,
          "Maximum number of bytes in search query string");

ABSL_FLAG(size_t, subset_knn_search_threshold, 8192,
          "If prefilter results are below this threshold, we will do exact subset search "
          "instead of HNSW graph search");

namespace dfly {
namespace acl {
constexpr uint32_t kFtDangerous = FT_SEARCH | DANGEROUS;
}  // namespace acl

using namespace std;
using namespace facade;

namespace {
// we use it to find which flags are belong to search
const std::string kCurrentFile = std::filesystem::path(__FILE__).filename().string();
using nonstd::make_unexpected;

// Rejects a query longer than search_query_string_bytes: sends the error and returns false.
bool CheckQueryLength(string_view query, string_view what, SinkReplyBuilder* rb) {
  size_t max_query_bytes = absl::GetFlag(FLAGS_search_query_string_bytes);
  if (query.size() <= max_query_bytes)
    return true;
  rb->SendError(
      absl::StrCat(what, " string is too long, max length is ", max_query_bytes, " bytes"));
  return false;
}

template <typename T> using ParseResult = io::Result<T, ErrorReply>;
enum class HnswLoadError { kIndexNotFound, kIndexNotBuilt };
using HnswSearchResult = io::Result<vector<SearchResult>, HnswLoadError>;

nonstd::unexpected_type<ErrorReply> CreateSyntaxError(std::string message) {
  return make_unexpected(ErrorReply{std::move(message), kSyntaxErrType});
}

nonstd::unexpected_type<ErrorReply> CreateSyntaxError(std::string_view message) {
  return make_unexpected(ErrorReply{message, kSyntaxErrType});
}

string IndexNotFoundMsg(string_view index_name) {
  return absl::StrCat("-ERR ", index_name, ": no such index");
}

ErrorReply HnswLoadErrorReply(HnswLoadError error, string_view index_name) {
  return ErrorReply{error == HnswLoadError::kIndexNotFound ? IndexNotFoundMsg(index_name)
                                                           : string{kIndexNotBuilt}};
}

std::string ResolveIndexName(string_view requested_name) {
  std::string canonical_name;
  auto resolve = [&] {
    canonical_name = EngineShard::tlocal()->search_indices()->ResolveIndexName(requested_name);
  };
  if (EngineShard::tlocal())
    resolve();
  else
    shard_set->Await(0, resolve);
  return canonical_name;
}

std::vector<std::string> ResolveIndexNames(absl::Span<const string_view> requested_names) {
  std::vector<std::string> canonical_names(requested_names.begin(), requested_names.end());
  auto resolve = [&] {
    auto* indices = EngineShard::tlocal()->search_indices();
    for (auto& name : canonical_names)
      name = indices->ResolveIndexName(name);
  };
  if (EngineShard::tlocal())
    resolve();
  else
    shard_set->Await(0, resolve);
  return canonical_names;
}

// Replies NOPERM unless the ACL rules allow op on every key under prefixes; none: all keys.
bool CheckPrefixAccess(absl::Span<const string> prefixes, acl::KeyOp op, CommandContext* cmd_cntx) {
  const ConnectionContext& cntx = *cmd_cntx->server_conn_cntx();
  if (acl::ArePrefixesAllowed(cntx, prefixes, op))
    return true;

  ServerState::tlocal()->acl_log.Add(cntx, string{cmd_cntx->cid()->name()},
                                     acl::AclLog::Reason::KEY);
  cmd_cntx->SendError("-NOPERM User does not have the required permissions to query the index",
                      "NOPERM");
  return false;
}

// Call before any hop, so a denial schedules no transaction; unknown names fail or set *missing.
bool CheckIndexAccess(absl::Span<const string_view> names, acl::KeyOp op, CommandContext* cmd_cntx,
                      string_view not_found = {}, bool* missing = nullptr) {
  if (acl::ArePrefixesAllowed(*cmd_cntx->server_conn_cntx(), {}, op))
    return true;

  absl::InlinedVector<string, 2> prefixes;  // "" for an index without PREFIX, which holds every key
  optional<string_view> unknown;            // the first name that resolves to no index
  auto resolve = [&] {
    auto* indices = EngineShard::tlocal()->search_indices();
    for (string_view name : names) {
      const ShardDocIndex* index = indices->ResolveIndex(name);
      if (index == nullptr)
        unknown = unknown.value_or(name);
      else if (const auto& p = index->base().prefixes; p.empty())
        prefixes.emplace_back();
      else
        prefixes.insert(prefixes.end(), p.begin(), p.end());
    }
  };
  if (EngineShard::tlocal())
    resolve();
  else
    shard_set->Await(0, resolve);

  if (unknown && !missing) {
    cmd_cntx->SendError(not_found.empty() ? IndexNotFoundMsg(*unknown) : string{not_found});
    return false;
  }
  if (missing)
    *missing = unknown.has_value();
  return (missing && unknown && prefixes.empty()) || CheckPrefixAccess(prefixes, op, cmd_cntx);
}

// Send error from parser or result
// Returns false if no errors occured
template <typename T>
bool SendErrorIfOccurred(const ParseResult<T>& result, CmdArgParser* parser,
                         CommandContext* cmd_cntx) {
  if (auto err = parser->TakeError(); err || !result) {
    cmd_cntx->SendError(!result ? result.error() : err.MakeReply());
    return true;
  }

  return false;
}

bool IsValidJsonPath(string_view path) {
  error_code ec;
  MakeJsonPathExpr<TmpJson>(path, ec);
  return !ec;
}

search::SchemaField::VectorParams ParseVectorParams(CmdArgParser* parser) {
  search::SchemaField::VectorParams params{};

  params.use_hnsw = parser->MapNext("HNSW", true, "FLAT", false);
  const size_t num_args = parser->Next<size_t>();

  for (size_t i = 0; i * 2 < num_args; i++) {
    if (parser->Check("DIM", &params.dim)) {
    } else if (parser->Check("DISTANCE_METRIC")) {
      params.sim =
          parser->MapNext("L2", search::VectorSimilarity::L2, "IP", search::VectorSimilarity::IP,
                          "COSINE", search::VectorSimilarity::COSINE);
    } else if (parser->Check("INITIAL_CAP", &params.capacity)) {
    } else if (parser->Check("M", &params.hnsw_m)) {
    } else if (parser->Check("EF_CONSTRUCTION", &params.hnsw_ef_construction)) {
    } else if (parser->Check("TYPE")) {
      std::string type_name = absl::AsciiStrToUpper(parser->Next<string_view>());
      if (auto dt = search::ParseVectorDataType(type_name); dt)
        params.data_type = *dt;
      else if (auto* ss = ServerState::tlocal(); ss && ss->gstate() == GlobalState::LOADING)
        params.data_type = search::VectorDataType::FLOAT32;  // legacy snapshot: coerce unknown TYPE
      else
        parser->ReportCustom("Not supported data type is given");
    } else if (parser->Check("EF_RUNTIME", &params.hnsw_ef_runtime)) {
    } else if (parser->Check("EPSILON")) {
      double epsilon = parser->Next<double>("Invalid EPSILON value");
      if (!params.use_hnsw) {
        parser->ReportCustom("EPSILON is supported only for HNSW vector indexes");
      } else if (!search::SchemaField::VectorParams::IsValidSchemaHnswEpsilon(epsilon)) {
        parser->ReportCustom("Invalid EPSILON value");
      } else {
        params.hnsw_epsilon =
            search::SchemaField::VectorParams::NormalizeSchemaHnswEpsilon(epsilon);
      }
    } else {
      parser->Skip(2);
    }
  }

  return params;
}

void ParseTagSeparator(CmdArgParser* parser, search::SchemaField::TagParams* params) {
  std::string_view separator = parser->NextOrDefault();
  if (separator.size() == 1)
    params->separator = separator.front();
  else
    parser->ReportCustom(
        absl::StrCat("Tag separator must be a single character. Got `"sv, separator, "`"sv));
}

constexpr auto kTagParams =
    Options(Action("SEPARATOR", ParseTagSeparator),
            Exist("CASESENSITIVE", &search::SchemaField::TagParams::case_sensitive),
            Exist("WITHSUFFIXTRIE", &search::SchemaField::TagParams::with_suffixtrie));
constexpr auto kTagParamsGrammar = Compile(kTagParams);

ParseResult<std::string> ParseLanguageArg(CmdArgParser* parser) {
  std::string lang = absl::AsciiStrToLower(parser->Next<std::string_view>());
  if (!search::Stemmer::TryCreate(lang)) {
    return CreateSyntaxError(absl::StrCat("Unsupported language: "sv, lang));
  }
  return lang;
}

using TP = search::SchemaField::TextParams;

struct ValidTextWeight : VNum<double> {
  static RuleError validate(double v) {
    return {.failed = !TP::IsValidWeight(v), .msg = {}};
  }
};

constexpr auto kTextWeight = Field<ValidTextWeight>("WEIGHT", &TP::weight, "Invalid WEIGHT value");
constexpr auto kTextParams = Options(Exist("WITHSUFFIXTRIE", &TP::with_suffixtrie),
                                     Exist("NOSTEM", &TP::no_stem), kTextWeight);
constexpr auto kTextParamsGrammar = Compile(kTextParams);

search::SchemaField::NumericParams ParseNumericParams(CmdArgParser* parser) {
  search::SchemaField::NumericParams params{};
  // A zero block size divides by zero when the numeric range tree is built.
  if (parser->Check("BLOCKSIZE"))
    params.block_size =
        parser->Next<facade::Positive<size_t>>("BLOCKSIZE must be a positive integer");
  return params;
}

// breaks on ParamsVariant initialization
#ifndef __clang__
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif

using ParsedSchemaField =
    ParseResult<std::pair<search::SchemaField::FieldType, search::SchemaField::ParamsVariant>>;

// Tag fields include: [separator char] [casesensitive]
ParsedSchemaField ParseTag(CmdArgParser* parser) {
  return std::make_pair(search::SchemaField::TAG, kTagParamsGrammar.Apply(parser));
}

ParsedSchemaField ParseJsonTag(CmdArgParser* parser) {
  search::SchemaField::TagParams params{.separator = std::nullopt};
  kTagParamsGrammar.Apply(parser, &params);
  return std::make_pair(search::SchemaField::TAG, params);
}

ParsedSchemaField ParseText(CmdArgParser* parser) {
  return std::make_pair(search::SchemaField::TEXT, kTextParamsGrammar.Apply(parser));
}

ParsedSchemaField ParseNumeric(CmdArgParser* parser) {
  return std::make_pair(search::SchemaField::NUMERIC, ParseNumericParams(parser));
}

// Vector fields include: {algorithm} num_args args...
ParsedSchemaField ParseVector(CmdArgParser* parser) {
  auto vector_params = ParseVectorParams(parser);

  if (parser->HasError()) {
    auto err = parser->TakeError();
    VLOG(1) << "Could not parse vector param " << err.index;
    return CreateSyntaxError("Parse error of vector parameters"sv);
  }

  if (vector_params.dim == 0) {
    return CreateSyntaxError("Knn vector dimension cannot be zero"sv);
  }

  // Cap the initial allocation (capacity * dim * element_width bytes, plus a small presence bitmap)
  // so it cannot overflow size_t or request an unreasonable amount of memory. Without this check
  // FlatVectorIndex::FlatVectorIndex() would throw std::bad_alloc, leaving a half-initialised index
  // registered in ShardDocIndices.
  static constexpr size_t kMaxFlatBufBytes = size_t{1} << 32;  // 4 GiB
  const size_t width =
      search::ElementSize(vector_params.data_type);  // dim already checked non-zero
  if (vector_params.dim > kMaxFlatBufBytes / width) {
    return CreateSyntaxError("Vector index initial allocation is too large"sv);
  }
  const size_t stride_bytes = vector_params.dim * width;
  if (vector_params.capacity > kMaxFlatBufBytes / stride_bytes) {
    return CreateSyntaxError("Vector index initial allocation is too large"sv);
  }

  return std::make_pair(search::SchemaField::VECTOR, vector_params);
}

ParsedSchemaField ParseGeo(CmdArgParser* parser) {
  return std::make_pair(search::SchemaField::GEO, std::monostate{});
}

// ON HASH | JSON
ParseResult<bool> ParseOnOption(CmdArgParser* parser, DocIndex* index) {
  index->type = parser->MapNext("HASH"sv, DocIndex::HASH, "JSON"sv, DocIndex::JSON);
  return true;
}

// PREFIX count prefix [prefix ...]
ParseResult<bool> ParsePrefix(CmdArgParser* parser, DocIndex* index) {
  size_t count = parser->Next<size_t>();
  size_t i = 0;
  for (; i < count && parser->HasNext(); i++) {
    index->prefixes.push_back(parser->Next<std::string>());
  }
  // If fewer prefixes were consumed than promised, trigger an out-of-bounds error.
  // This prevents unbounded loops for huge user-supplied counts while
  // preserving the existing syntax-error behavior for mismatched counts.
  if (i < count) {
    parser->Next();  // triggers OUT_OF_BOUNDS
  }
  return true;
}

ParseResult<bool> ParseIndexLanguage(CmdArgParser* parser, DocIndex* index) {
  auto lang = ParseLanguageArg(parser);
  if (!lang)
    return make_unexpected(lang.error());
  index->schema.default_language = std::move(lang).value();
  return true;
}

ParseResult<bool> ParseIndexLanguageField(CmdArgParser* parser, DocIndex* index) {
  index->schema.language_field = std::string{parser->Next<std::string_view>()};
  return true;
}

// NOOFFSETS (index-level): disable storing token positions in TEXT posting lists.
// Saves memory; a phrase then matches its words in any order.
ParseResult<bool> ParseNoOffsets(CmdArgParser* /*parser*/, DocIndex* index) {
  index->options.no_offsets = true;
  return true;
}

// STOPWORDS count [words...]
ParseResult<bool> ParseStopwords(CmdArgParser* parser, DocIndex* index) {
  index->options.stopwords.clear();
  index->options.custom_stopwords = true;
  size_t count = parser->Next<size_t>();
  size_t i = 0;
  for (; i < count && parser->HasNext(); i++) {
    index->options.stopwords.emplace(parser->Next());
  }
  if (i < count) {
    parser->Next();  // triggers OUT_OF_BOUNDS
  }
  return true;
}

// A name quoted in an error reply, which takes a single line.
string OneLine(string_view name) {
  return absl::StrReplaceAll(name, {{"\r", " "}, {"\n", " "}});
}

// Skips PHONETIC and its argument, which Read must accept.
template <auto Read> void SkipPhonetic(CmdArgParser* parser, search::SchemaField*) {
  parser->Next(Read);
  LOG_IF(WARNING, !parser->HasError())
      << "Ignoring unsupported field option in FT.CREATE: PHONETIC";
}

string_view AnyArg(string_view arg, facade::RuleError&) {
  return arg;
}

// A matcher such as dm:en, the only argument after which PHONETIC is skipped in lower case.
string_view Matcher(string_view arg, facade::RuleError& err) {
  err.failed = arg.size() != 5 || arg[2] != ':';
  return arg;
}

bool IsUpper(string_view token) {
  return rng::none_of(token, absl::ascii_islower);
}

// Field options: type parameters before the flags, SORTABLE [UNF] and NOINDEX in any order, and, as
// in older versions that clients rely on, upper-case UNF, INDEXMISSING, INDEXEMPTY, PHONETIC x and,
// on TEXT, NOSTEM and WEIGHT n anywhere. Any other argument starts the next field.
ParseResult<search::SchemaField> ParseFieldOptions(CmdArgParser* parser, string_view field_alias,
                                                   search::SchemaField field) {
  using SF = search::SchemaField;

  // In lower case these words name fields, as older versions stored them.
  static constexpr auto kAnywhere =
      If(IsUpper, Options(Flags(&SF::flags, "UNF", SF::UNF, "INDEXMISSING", SF::INDEXMISSING,
                                "INDEXEMPTY", SF::INDEXEMPTY),
                          Try(Action("PHONETIC", SkipPhonetic<AnyArg>))));
  static constexpr auto kFlags =
      Flags(&SF::flags, "SORTABLE", SF::SORTABLE, "NOINDEX", SF::NOINDEX);
  static constexpr auto kTextAnywhere =
      Options(kAnywhere, Try(Action("PHONETIC", SkipPhonetic<Matcher>)));
  static constexpr auto kText =
      Compile(Options(kTextAnywhere, Into(&SF::special_params, kTextParams)),
              Options(kFlags, kTextAnywhere,
                      Into(&SF::special_params,
                           Options(Try(kTextWeight), If(IsUpper, Exist("NOSTEM", &TP::no_stem))))));
  static constexpr auto kTag = Compile(Options(kAnywhere, Into(&SF::special_params, kTagParams)),
                                       Options(kFlags, kAnywhere));
  static constexpr auto kOther = Compile(Options(kFlags, kAnywhere));
  if (field.type == SF::TEXT)
    kText.Apply(parser, &field);
  else if (field.type == SF::TAG)
    kTag.Apply(parser, &field);
  else
    kOther.Apply(parser, &field);

  if ((field.flags & SF::NOINDEX) && (field.flags & SF::INDEXMISSING)) {
    return CreateSyntaxError(
        absl::StrCat("Field cannot be defined with both `NOINDEX` and `INDEXMISSING` `"sv,
                     OneLine(field_alias), "` "sv));
  }

  // Accepted on any type, as before; only TEXT and TAG keep it.
  if (field.type != SF::TEXT && field.type != SF::TAG)
    field.flags &= ~SF::INDEXEMPTY;
  return field;
}

// SCHEMA field [AS alias] type [flags...]
ParseResult<bool> ParseSchema(CmdArgParser* parser, DocIndex* index) {
  auto& schema = index->schema;

  if (!parser->HasNext()) {
    return CreateSyntaxError("Fields arguments are missing"sv);
  }

  while (parser->HasNext()) {
    string_view field_token = parser->Next();
    if (field_token.empty()) {
      return CreateSyntaxError("Empty field name in schema"sv);
    }
    string field_path_storage;
    string_view field_path = field_token;
    string_view field_alias = field_token;

    // On JSON indexes, a bare identifier (no leading $) expands to $.identifier,
    // matching the Valkey-search relaxation of the JSONPath requirement.
    if (index->type == DocIndex::JSON && !field_token.empty() && field_token[0] != '$') {
      field_path_storage = absl::StrCat("$.", field_token);
      field_path = field_path_storage;
    }

    if (index->type == DocIndex::JSON && !IsValidJsonPath(field_path)) {
      return CreateSyntaxError(absl::StrCat("Bad json path: "sv, field_path));
    }

    // AS [alias]
    parser->Check("AS", &field_alias);
    if (field_alias.empty()) {
      return CreateSyntaxError("Empty field alias in schema"sv);
    }

    if (schema.fields.contains(field_alias)) {
      return CreateSyntaxError(absl::StrCat("Duplicate field in schema - "sv, field_alias));
    }

    // Determine type
    using search::SchemaField;
    auto params_parser =
        parser->TryMapNext("TAG"sv, &ParseTag, "TEXT"sv, &ParseText, "NUMERIC"sv, &ParseNumeric,
                           "VECTOR"sv, &ParseVector, "GEO", &ParseGeo);
    if (index->type == DocIndex::JSON && params_parser == &ParseTag)
      params_parser = &ParseJsonTag;
    if (!params_parser) {
      if (!parser->HasNext())
        return CreateSyntaxError(
            absl::StrCat("Field `"sv, OneLine(field_alias), "` does not have a type"sv));
      return CreateSyntaxError(
          absl::StrCat("Field type "sv, parser->Next(), " is not supported"sv));
    }

    auto parsed_params = parser->Next(params_parser.value());
    if (!parsed_params) {
      return make_unexpected(parsed_params.error());
    }

    auto [field_type, params] = std::move(parsed_params).value();

    const uint32_t number = schema.fields.size();
    auto field =
        ParseFieldOptions(parser, field_alias, {field_type, 0, string{field_path}, params, number});
    if (!field) {
      return make_unexpected(field.error());
    }

    schema.fields[field_alias] = std::move(field).value();
  }

  return false;
}

#ifndef __clang__
#pragma GCC diagnostic pop
#endif

ParseResult<DocIndex> CreateDocIndex(std::string_view name, CmdArgParser* parser) {
  DocIndex index{};
  index.name = name;

  while (parser->HasNext()) {
    auto option_parser = parser->TryMapNext(
        "ON"sv, &ParseOnOption, "PREFIX"sv, &ParsePrefix, "STOPWORDS"sv, &ParseStopwords,
        "LANGUAGE"sv, &ParseIndexLanguage, "LANGUAGE_FIELD"sv, &ParseIndexLanguageField,
        "NOOFFSETS"sv, &ParseNoOffsets, "SCHEMA"sv, &ParseSchema);

    if (!option_parser) {
      // Unsupported parameters are ignored for now
      parser->Skip(1);
      continue;
    }

    auto parse_result = option_parser.value()(parser, &index);
    if (!parse_result) {
      return make_unexpected(parse_result.error());
    }
    if (!parse_result.value()) {
      break;
    }
  }

  if (!parser->HasError() && index.schema.fields.empty()) {
    return CreateSyntaxError("Missing required SCHEMA clause with at least one field"sv);
  }

  return index;
}

std::string_view ParseField(CmdArgParser* parser) {
  std::string_view field = parser->Next();
  if (absl::StartsWith(field, "@"sv)) {
    field.remove_prefix(1);  // remove leading @ if exists
  }
  return field;
}

std::optional<std::string_view> ParseFieldWithAtSign(CmdArgParser* parser) {
  std::string_view field = parser->Next();
  if (absl::StartsWith(field, "@"sv)) {
    field.remove_prefix(1);  // remove leading @
  } else {
    if (absl::GetFlag(FLAGS_search_reject_legacy_field)) {
      return std::nullopt;
    }
  }
  return field;
}

// Returns false when the field name is empty ("" or a lone "@").
bool ParseNumericFilter(CmdArgParser* parser, SearchParams* params) {
  auto field = ParseField(parser);
  if (field.empty())
    return false;
  size_t lo = parser->Next<size_t>();
  size_t hi = parser->Next<size_t>();
  if (auto it = params->optional_filters.find(field); it != params->optional_filters.end()) {
    search::OptionalNumericFilter* numeric_filter =
        dynamic_cast<search::OptionalNumericFilter*>(it->second.get());
    numeric_filter->AddRange(lo, hi);
  } else {
    params->optional_filters.emplace(field,
                                     std::make_unique<search::OptionalNumericFilter>(lo, hi));
  }
  return true;
}

std::vector<FieldReference> ParseLoadOrReturnFields(CmdArgParser* parser, bool is_load) {
  // Count is the number of tokens that follow; a field-spec is 1 or 3 tokens.
  std::vector<FieldReference> fields;
  size_t tokens_left = parser->Next<size_t>();

  while (parser->HasNext() && tokens_left > 0) {
    string_view field = is_load ? ParseField(parser) : parser->Next();
    --tokens_left;

    string_view alias;
    if (tokens_left >= 2 && parser->Check("AS", &alias)) {
      tokens_left -= 2;
    }
    fields.emplace_back(field, alias);
  }

  if (parser->HasNext() && absl::EqualsIgnoreCase(parser->Peek(), "AS")) {
    parser->ReportCustom("Unexpected parameter `AS`");
  }
  return fields;
}

search::QueryParams ParseQueryParams(CmdArgParser* parser) {
  search::QueryParams params;
  size_t num_args = parser->Next<size_t>();
  while (parser->HasNext() && params.Size() * 2 < num_args) {
    auto [k, v] = parser->Next<string_view, string_view>();
    params[k] = v;
  }
  return params;
}

std::optional<search::ScorerSpec> ParseScorer(CmdArgParser* parser) {
  auto kind = parser->TryMapNext(
      "BM25STD", search::ScorerKind::BM25STD, "BM25STD.NORM", search::ScorerKind::BM25STD_NORM,
      "BM25STD.TANH", search::ScorerKind::BM25STD_TANH, "TFIDF", search::ScorerKind::TFIDF,
      "TFIDF.DOCNORM", search::ScorerKind::TFIDF_DOCNORM);
  if (!kind)
    return nullopt;
  return search::ScorerSpec{*kind};
}

constexpr string_view kBM25StdTanhFactorErr = "BM25STD_TANH_FACTOR must be a positive integer";
using BM25StdTanhFactor = facade::Positive<uint64_t>;

// Parses a BM25STD_TANH_FACTOR value: an integer >= 1 (no upper bound). On a missing or invalid
// value the parser reports kBM25StdTanhFactorErr, surfaced by the caller's error handling.
uint64_t ParseBM25StdTanhFactor(CmdArgParser* parser) {
  return parser->Next<BM25StdTanhFactor>(kBM25StdTanhFactorErr);
}

ParseResult<SearchParams> ParseSearchParams(CmdArgParser* parser) {
  SearchParams params;
  uint64_t tanh_factor = search::kDefaultBM25StdTanhFactor;

  const size_t max_results = absl::GetFlag(FLAGS_MAXSEARCHRESULTS);

  while (parser->HasNext()) {
    // [LIMIT offset total]
    if (parser->Check("LIMIT", &params.limit_offset, &params.limit_total)) {
      if (params.limit_total > max_results) {
        return CreateSyntaxError(absl::StrFormat("LIMIT exceeds maximum of %d", max_results));
      }
    } else if (parser->Check("LOAD")) {
      if (params.return_fields) {
        return CreateSyntaxError("LOAD cannot be applied after RETURN"sv);
      }

      params.load_fields = ParseLoadOrReturnFields(parser, true);
    } else if (parser->Check("RETURN")) {
      if (params.load_fields) {
        return CreateSyntaxError("RETURN cannot be applied after LOAD"sv);
      }
      if (!params.return_fields)  // after NOCONTENT it's silently ignored
        params.return_fields = ParseLoadOrReturnFields(parser, false);
    } else if (parser->Check("NOCONTENT")) {  // NOCONTENT
      params.return_fields.emplace();
    } else if (parser->Check("PARAMS")) {  // [PARAMS num(ignored) name(ignored) knn_vector]
      params.query_params = ParseQueryParams(parser);
    } else if (parser->Check("SORTBY")) {
      FieldReference field{ParseField(parser)};
      params.sort_option =
          SearchParams::SortOption{field, parser->Check("DESC") ? SortOrder::DESC : SortOrder::ASC};
    } else if (parser->Check("FILTER")) {
      if (!ParseNumericFilter(parser, &params))
        return CreateSyntaxError("bad arguments for FILTER: empty field name"sv);
    } else if (parser->Check("WITHSORTKEYS")) {
      params.with_sortkeys = true;
    } else if (parser->Check("WITHPAYLOADS")) {
      params.with_payloads = true;
    } else if (parser->Check("WITHSCORES")) {
      params.with_scores = true;
    } else if (parser->Check("SCORER")) {
      auto scorer = ParseScorer(parser);
      if (!scorer)
        return CreateSyntaxError(absl::StrCat("No such scorer: ", parser->Peek()));
      params.scorer = *scorer;
    } else if (parser->Check("BM25STD_TANH_FACTOR")) {
      tanh_factor = ParseBM25StdTanhFactor(parser);
    } else if (std::string_view ignored; parser->Check("DIALECT", &ignored)) {
      // Accepted and ignored — DF always behaves as dialect 2.
    } else {
      // Unsupported parameters are ignored for now
      parser->Skip(1);
    }
  }

  params.limit_total = std::min(params.limit_total, max_results);
  if (params.scorer)
    params.scorer->bm25std_tanh_factor = tanh_factor;

  return params;
}

ParseResult<aggregate::SortParams> ParseAggregatorSortParams(CmdArgParser* parser) {
  size_t strings_num = parser->Next<size_t>();

  if (!parser->HasError() && !parser->HasAtLeast(strings_num)) {
    return CreateSyntaxError("bad arguments for SORTBY: specified invalid number of strings"sv);
  }

  aggregate::SortParams sort_params;
  sort_params.fields.reserve(strings_num / 2);

  while (parser->HasNext() && strings_num > 0) {
    std::string_view potential_field =
        parser->Peek();  // Peek to get the field name for potential error message
    std::optional<std::string_view> parsed_field = ParseFieldWithAtSign(parser);
    if (!parsed_field) {
      return CreateSyntaxError(
          absl::StrCat("SORTBY field name '", potential_field, "' must start with '@'"));
    }
    strings_num--;

    SortOrder sord_order = SortOrder::ASC;
    if (strings_num > 0) {
      auto order = parser->TryMapNext("ASC", SortOrder::ASC, "DESC", SortOrder::DESC);
      if (order) {
        sord_order = order.value();
        strings_num--;
      }
    }

    sort_params.fields.emplace_back(*parsed_field, sord_order);
  }

  if (strings_num) {
    return CreateSyntaxError("bad arguments for SORTBY: specified invalid number of strings"sv);
  }

  if (parser->Check("MAX")) {
    sort_params.max = parser->Next<size_t>();
  }

  return sort_params;
}

std::pair<std::string_view, std::string_view> Split(std::string_view s, char delim) {
  return absl::StrSplit(s, absl::MaxSplits(absl::ByChar(delim), 1));
}

// Example: LOAD_FROM index AS alias num_conditions condition [condition ...] [QUERY query]
// condition is in the form index.field=foreign_index.field or foreign_index.field=index.field
ParseResult<AggregateParams::JoinParams> ParseAggregatorJoinParams(
    CmdArgParser* parser, absl::flat_hash_set<std::string>* known_indexes) {
  AggregateParams::JoinParams join_params;
  join_params.index = parser->Next<std::string>();
  if (!parser->Check("AS", &join_params.index_alias))
    join_params.index_alias = join_params.index;

  if (known_indexes->contains(join_params.index_alias)) {
    return CreateSyntaxError(
        absl::StrCat("Duplicate index alias in LOAD_FROM: '", join_params.index_alias, "'"));
  }

  // Validate index name
  known_indexes->insert(join_params.index_alias);

  size_t num_fields = parser->Next<size_t>();
  if (!parser->HasAtLeast(num_fields))
    return CreateSyntaxError("bad arguments for LOAD_FROM: not enough arguments"sv);
  join_params.conditions.reserve(num_fields);
  // Conditions are in the form index.field=foreign_index.field or foreign_index.field=index.field
  while (parser->HasNext() && num_fields > 0) {
    auto [left, right] = Split(parser->Next(), '=');
    auto [l_index, l_field] = Split(left, '.');
    auto [r_index, r_field] = Split(right, '.');

    if (right.empty() || l_field.empty() || r_field.empty()) {
      return CreateSyntaxError(
          "bad arguments for LOAD_FROM: expected 'index.field=foreign_index.field'"sv);
    }

    if (!known_indexes->contains(l_index) || !known_indexes->contains(r_index)) {
      return CreateSyntaxError(absl::StrCat("bad arguments for LOAD_FROM: unknown index '",
                                            known_indexes->contains(l_index) ? r_index : l_index,
                                            "'"));
    }

    if (l_index == r_index) {
      return CreateSyntaxError(
          absl::StrCat("bad arguments for LOAD_FROM: fields must be from different indexes. Got '",
                       left, "' and '", right, "'"));
    }

    if (l_index == join_params.index_alias) {
      join_params.conditions.emplace_back(l_field, r_index, r_field);
    } else if (r_index == join_params.index_alias) {
      join_params.conditions.emplace_back(r_field, l_index, l_field);
    } else {
      return CreateSyntaxError(absl::StrCat(
          "bad arguments for LOAD_FROM: one of the field must be from the current index '",
          join_params.index_alias, "'. Got '", left, "' and '", right, "'"));
    }

    num_fields--;
  }

  parser->Check("QUERY", &join_params.query);

  return join_params;
}

ParseResult<AggregateParams> ParseAggregatorParams(CmdArgParser* parser) {
  AggregateParams params;
  uint64_t tanh_factor = search::kDefaultBM25StdTanhFactor;
  tie(params.index, params.query) = parser->Next<string_view, string_view>();

  // Used for join params
  absl::flat_hash_set<std::string> current_known_indexes;
  current_known_indexes.insert(std::string{params.index});

  // LOAD/LOAD_FROM are rejected only after a projector or reducer step, not after
  // query-level keywords such as SCORER/ADDSCORES.
  bool has_pipeline_step = false;

  while (parser->HasNext()) {
    // LOAD count field [field ...]
    if (parser->Check("LOAD")) {
      if (has_pipeline_step)
        return CreateSyntaxError("LOAD cannot be applied after projectors or reducers"sv);
      auto fields = ParseLoadOrReturnFields(parser, true);
      if (!params.load_fields.has_value())
        params.load_fields = std::move(fields);
      else
        params.load_fields->insert(params.load_fields->end(), make_move_iterator(fields.begin()),
                                   make_move_iterator(fields.end()));
      continue;
    }

    if (parser->Check("LOAD_FROM")) {
      if (has_pipeline_step)
        return CreateSyntaxError("LOAD_FROM cannot be applied after projectors or reducers"sv);
      auto join_params = ParseAggregatorJoinParams(parser, &current_known_indexes);
      if (!join_params)
        return make_unexpected(join_params.error());
      params.joins.emplace_back(std::move(join_params).value());
      continue;
    }

    // GROUPBY nargs property [property ...]
    if (parser->Check("GROUPBY")) {
      has_pipeline_step = true;
      size_t num_fields = parser->Next<size_t>();

      std::vector<std::string> fields;
      if (parser->HasAtLeast(num_fields))
        fields.reserve(num_fields);
      while (parser->HasNext() && num_fields > 0) {
        auto parsed_field = ParseFieldWithAtSign(parser);
        if (!parsed_field) {
          return CreateSyntaxError("bad arguments: Field name should start with '@'"sv);
        }

        fields.emplace_back(*parsed_field);
        num_fields--;
      }

      vector<aggregate::Reducer> reducers;
      while (parser->Check("REDUCE")) {
        using RF = aggregate::ReducerFunc;
        auto func_name =
            parser->TryMapNext("COUNT", RF::COUNT, "COUNT_DISTINCT", RF::COUNT_DISTINCT, "SUM",
                               RF::SUM, "AVG", RF::AVG, "MAX", RF::MAX, "MIN", RF::MIN);

        if (!func_name) {
          return CreateSyntaxError(absl::StrCat("reducer function ", parser->Next(), " not found"));
        }

        auto func = aggregate::FindReducerFunc(*func_name);
        auto nargs = parser->Next<size_t>();

        string source_field;
        if (nargs > 0) {
          source_field = ParseField(parser);
        }

        parser->ExpectTag("AS");
        string result_field = parser->Next<string>();

        reducers.push_back(
            aggregate::Reducer{std::move(source_field), std::move(result_field), func});
      }

      params.steps.push_back(aggregate::MakeGroupStep(std::move(fields), std::move(reducers)));
      continue;
    }

    // SORTBY nargs
    if (parser->Check("SORTBY")) {
      has_pipeline_step = true;
      auto sort_params = ParseAggregatorSortParams(parser);
      if (!sort_params) {
        return make_unexpected(sort_params.error());  // Propagate the specific error
      }

      if (params.joins.empty() || params.join_agg_params.HasValue()) {
        params.steps.push_back(aggregate::MakeSortStep(std::move(sort_params).value()));
      } else {
        params.join_agg_params.sort = std::move(sort_params).value();
      }
      continue;
    }

    // LIMIT
    size_t offset = 0, num = 0;
    if (parser->Check("LIMIT", &offset, &num)) {
      has_pipeline_step = true;
      if (params.joins.empty() || params.join_agg_params.HasLimit()) {
        params.steps.push_back(aggregate::MakeLimitStep(offset, num));
      } else {
        params.join_agg_params.limit_offset = offset;
        params.join_agg_params.limit_total = num;
      }
      continue;
    }

    // FILTER "expr"
    std::string_view filter_expr;
    if (parser->Check("FILTER", &filter_expr)) {
      has_pipeline_step = true;
      auto step_or_err = aggregate::MakeFilterStep(std::string{filter_expr});
      if (std::holds_alternative<std::string>(step_or_err)) {
        return CreateSyntaxError(
            absl::StrCat("FILTER expression error: ", std::get<std::string>(step_or_err)));
      }
      params.steps.push_back(std::move(std::get<aggregate::AggregationStep>(step_or_err)));
      continue;
    }

    // PARAMS
    if (parser->Check("PARAMS")) {
      params.params = ParseQueryParams(parser);
      continue;
    }

    if (parser->Check("BM25STD_TANH_FACTOR")) {
      tanh_factor = ParseBM25StdTanhFactor(parser);
      continue;
    }

    // DIALECT (accepted and ignored — DF always behaves as dialect 2)
    std::string_view ignored_dialect;
    if (parser->Check("DIALECT", &ignored_dialect)) {
      continue;
    }

    // APPLY "expr" AS alias
    std::string_view expr;
    if (parser->Check("APPLY", &expr)) {
      has_pipeline_step = true;
      parser->ExpectTag("AS");
      string alias = parser->Next<string>();
      auto step_or_err = aggregate::MakeApplyStep(std::string{expr}, std::move(alias));
      if (std::holds_alternative<std::string>(step_or_err)) {
        return CreateSyntaxError(
            absl::StrCat("APPLY expression error: ", std::get<std::string>(step_or_err)));
      }
      params.steps.push_back(std::move(std::get<aggregate::AggregationStep>(step_or_err)));
      continue;
    }

    // SCORER, ADDSCORES, WITHSCORES can appear anywhere in the command
    if (parser->Check("SCORER")) {
      auto scorer = ParseScorer(parser);
      if (!scorer)
        return CreateSyntaxError(absl::StrCat("No such scorer: ", parser->Peek()));
      params.scorer = *scorer;
      continue;
    }

    if (parser->Check("ADDSCORES")) {
      params.add_scores = true;
      continue;
    }

    if (parser->Check("WITHSCORES")) {
      // Silently ignored for FT.AGGREGATE (use ADDSCORES instead)
      continue;
    }

    return CreateSyntaxError(absl::StrCat("Unknown clause: ", parser->Peek()));
  }

  if (params.scorer)
    params.scorer->bm25std_tanh_factor = tanh_factor;

  return params;
}

// Data that we need at the first step of join
struct PreprocessedJoinData {
  struct SortParam {
    size_t index;
    size_t field_index;
    SortOrder order;
  };

  explicit PreprocessedJoinData(size_t n)
      : indexes(n), needed_fields(n), joins_per_index(n), fields_to_load_per_index(n) {
  }

  // Index names
  join::Vector<std::string_view> indexes;
  // Maps index alias to its index in the indexes vector
  absl::flat_hash_map<std::string_view, size_t> alias_to_index;

  // For each index we store the fields that are needed for the join
  join::Vector<join::Vector<std::string_view>> needed_fields;
  // For each index we store the join expressions that are used to join this index
  join::Vector<join::JoinExpressionsVec> joins_per_index;
  // For each index we store the fields that should be loaded from the document after the join
  join::Vector<join::Vector<std::string_view>> fields_to_load_per_index;
  // Maps field names to the shard_id and their index in the needed_fields vector
  join::Vector<SortParam> sort_params;
};

io::Result<PreprocessedJoinData, ErrorReply> PreprocessDataForJoin(std::string_view index,
                                                                   const AggregateParams& params) {
  DCHECK(!params.joins.empty());

  const size_t n = params.joins.size();
  PreprocessedJoinData result(n + 1);

  // Collect aliases and initialize result.indexes
  result.alias_to_index.reserve(n);
  result.alias_to_index[index] = 0;
  result.indexes[0] = index;
  for (size_t i = 0; i < n; ++i) {
    result.alias_to_index[params.joins[i].index_alias] = i + 1;
    result.indexes[i + 1] = params.joins[i].index;
  }

  // Collect needed fields for joins for each index
  // needed_fields[i] contains fields needed for index i
  // for each field name we store its index
  // Also collect joins for each index
  std::vector<absl::flat_hash_map<std::string_view, size_t>> needed_fields(n + 1);

  auto insert = [&](std::string_view field, auto* map) -> size_t {
    auto it = map->find(field);
    if (it == map->end()) {
      const size_t field_index = map->size();
      map->emplace(field, field_index);
      return field_index;
    }
    return it->second;
  };

  for (size_t i = 0; i < n; ++i) {
    const auto& join = params.joins[i];
    for (const auto& condition : join.conditions) {
      size_t field_index = insert(condition.field, &needed_fields[i + 1]);

      DCHECK(result.alias_to_index.contains(condition.foreign_field.first))
          << "Unknown foreign index alias: " << condition.foreign_field.first;
      size_t foreign_index = result.alias_to_index[condition.foreign_field.first];
      DCHECK_LE(foreign_index, i) << "Foreign index alias out of range: "
                                  << condition.foreign_field.first;

      size_t foreign_field_index =
          insert(condition.foreign_field.second, &needed_fields[foreign_index]);

      // Update joins for this index
      result.joins_per_index[i + 1].emplace_back(
          join::JoinExpression{field_index, foreign_index, foreign_field_index});
    }
  }

  // Collect fields needed for sorting
  // Max option will be temprorary ignored
  if (params.join_agg_params.sort) {
    for (const auto& sort_field : params.join_agg_params.sort.value().fields) {
      auto [index_alias, field_name] = Split(sort_field.first, '.');

      auto it = result.alias_to_index.find(index_alias);
      if (it == result.alias_to_index.end()) {
        return CreateSyntaxError(absl::StrCat("Unknown index alias '", index_alias,
                                              "' in the SORTBY option. Field: '", field_name, "'"));
      }

      size_t index = it->second;
      size_t field_index = insert(field_name, &needed_fields[index]);
      result.sort_params.push_back(
          PreprocessedJoinData::SortParam{index, field_index, sort_field.second});
    }
  }

  // Map them to the result.needed_fields
  for (size_t i = 0; i <= n; ++i) {
    auto& from = needed_fields[i];
    auto& to = result.needed_fields[i];

    to.resize(from.size());
    for (const auto& [field_name, field_index] : from) {
      to[field_index] = field_name;
    }
  }

  // Initialize fields_to_load_per_index
  for (const auto& field : params.load_fields.value_or(std::vector<FieldReference>{})) {
    auto [index_alias, field_name] = Split(field.Name(), '.');

    auto it = result.alias_to_index.find(index_alias);
    if (it == result.alias_to_index.end()) {
      return CreateSyntaxError(absl::StrCat("Unknown index alias '", index_alias,
                                            "' in the LOAD option. Field: '", field_name, "'"));
    }

    result.fields_to_load_per_index[it->second].emplace_back(field_name);
  }

  return result;
}

// Merge preaggregated results from all shards for each index
join::Vector<join::Vector<join::Entry>> MergePreaggregatedShardJoinData(
    absl::Span<const std::vector<join::Vector<join::OwnedEntry>>> preaggregated_shard_data) {
  if (preaggregated_shard_data.empty()) {
    return {};
  }

  // indexes_entries[i] contains the preaggregated data for index i
  const size_t indexes_count = preaggregated_shard_data[0].size();
  join::Vector<join::Vector<join::Entry>> indexes_entries(indexes_count);
  for (size_t i = 0; i < indexes_count; ++i) {
    auto& entries = indexes_entries[i];

    size_t num_docs = 0;
    for (size_t j = 0; j < shard_set->size(); ++j) {
      num_docs += preaggregated_shard_data[j][i].size();
    }

    entries.reserve(num_docs);
    for (size_t j = 0; j < shard_set->size(); ++j) {
      for (const auto& entry : preaggregated_shard_data[j][i]) {
        join::Vector<join::JoinableValue> field_values;
        field_values.reserve(entry.second.size());

        auto insert_copy = [&field_values](const auto& field_value) {
          field_values.emplace_back(field_value);
        };

        for (const auto& field_value : entry.second) {
          std::visit(insert_copy, field_value);
        }

        entries.emplace_back(entry.first, std::move(field_values));
      }
    }
  }

  return indexes_entries;
}

join::Vector<join::Vector<join::Key>> DoJoin(
    absl::Span<const std::vector<join::Vector<join::OwnedEntry>>> preaggregated_shard_data,
    const AggregateParams& params, const PreprocessedJoinData& join_data) {
  using join::KeyIndexes;

  auto indexes_entries = MergePreaggregatedShardJoinData(preaggregated_shard_data);

  auto sort_and_limit = [&](std::vector<KeyIndexes>* joined_entries) {
    const size_t offset = params.join_agg_params.limit_offset;
    const size_t total = params.join_agg_params.limit_total;
    if (offset >= joined_entries->size()) {
      joined_entries->clear();
      return;
    }

    const auto& sort_params = join_data.sort_params;
    auto comparator = [&](const KeyIndexes& l, const KeyIndexes& r) {
      for (const auto& sort_param : sort_params) {
        size_t index = sort_param.index;
        const join::JoinableValue& l_value =
            indexes_entries[index][l[index]].second[sort_param.field_index];
        const join::JoinableValue& r_value =
            indexes_entries[index][r[index]].second[sort_param.field_index];

        if (l_value == r_value) {
          continue;
        }
        return sort_param.order == SortOrder::ASC ? l_value < r_value : l_value > r_value;
      }
      return false;
    };

    size_t limit = offset + total;
    if (!sort_params.empty()) {
      if (limit >= joined_entries->size()) {
        rng::sort(*joined_entries, std::move(comparator));
      } else {
        rng::partial_sort(*joined_entries, joined_entries->begin() + limit, std::move(comparator));
        joined_entries->resize(limit);
      }
    }

    size_t new_limit = std::min(limit, joined_entries->size());
    if (offset) {
      for (size_t i = offset; i < new_limit; ++i) {
        auto& dest = (*joined_entries)[i - offset];
        auto& src = (*joined_entries)[i];
        DCHECK(dest.size() == src.size());
        dest = std::move(src);
      }
    }

    size_t new_size = std::min(total, joined_entries->size() - offset);
    joined_entries->resize(new_size);
  };

  return join::JoinAllIndexes(indexes_entries, join_data.joins_per_index, sort_and_limit);
}

std::vector<aggregate::DocValues> MergeJoinedKeysWithData(
    const AggregateParams& agg_params, const PreprocessedJoinData& join_data,
    absl::Span<const join::Vector<join::Key>> joined_entries,
    absl::Span<const std::vector<ShardDocIndex::FieldsValuesPerDocId>> shard_keys_data) {
  std::vector<aggregate::DocValues> merged_data;
  merged_data.reserve(joined_entries.size());

  const size_t indexes_count = join_data.indexes.size();
  const auto& fields_per_index = join_data.fields_to_load_per_index;

  for (const auto& entry : joined_entries) {
    aggregate::DocValues doc_values;

    // First reserve space for the total number of fields
    size_t docs_count = 0;
    for (size_t i = 0; i < indexes_count; ++i) {
      docs_count += fields_per_index[i].size();
    }
    doc_values.reserve(docs_count);

    for (size_t i = 0; i < indexes_count; ++i) {
      std::string_view index_alias =
          (i == 0) ? agg_params.index : agg_params.joins[i - 1].index_alias;

      const auto [shard_id, doc_id] = entry[i];
      const auto& field_values_per_doc_id = shard_keys_data[shard_id][i];

      auto it = field_values_per_doc_id.find(doc_id);
      if (it == field_values_per_doc_id.end()) {
        /* This doc id was joined but not found on the second step. This can happen due to
         * expiration for example. For now, just skip it */
        continue;
      }

      const auto& field_values = it->second;

      for (size_t j = 0; j < fields_per_index[i].size(); ++j) {
        std::string_view field_alias = fields_per_index[i][j];  // tmp alias is identifier
        doc_values.emplace(absl::StrCat(index_alias, "."sv, field_alias), field_values[j]);
      }
    }

    merged_data.push_back(std::move(doc_values));
  }
  return merged_data;
}

// Numbers in fields and rows: integers without a fraction, others with 12 significant digits.
string FormatNumber(double d) {
  // The sign of a nan depends on the CPU: x86 makes 0/0 negative.
  if (std::isnan(d))
    return "nan";
  if (d >= -0x1p63 && d < 0x1p63 && std::trunc(d) == d)
    return absl::StrCat(static_cast<int64_t>(d));
  return absl::StrFormat("%.12g", d);
}

auto SortableValueSender(RedisReplyBuilder* rb) {
  return Overloaded{
      [rb](monostate) { rb->SendNull(); },
      [rb](double d) {
        // Short enough to be copied inline, so it may die before a reply scope ends.
        const string number = FormatNumber(d);
        rb->SendBulkString(string_view{number});
      },
      [rb](const string& s) { rb->SendBulkString(s); },
  };
}

void SendSerializedDoc(const SerializedSearchDoc& doc, SinkReplyBuilder* builder) {
  auto* rb = static_cast<RedisReplyBuilder*>(builder);
  auto sortable_value_sender = SortableValueSender(rb);

  rb->StartCollection(doc.values.size(), CollectionType::MAP);
  for (const auto& [k, v] : doc.values) {
    rb->SendBulkString(k);
    visit(sortable_value_sender, v);
  }
}

template <typename T>
void PartialSort(absl::Span<SerializedSearchDoc*> docs, size_t limit, SortOrder order,
                 T SerializedSearchDoc::*field) {
  auto cb = [order, field](SerializedSearchDoc* l, SerializedSearchDoc* r) {
    return order == SortOrder::ASC ? l->*field < r->*field : r->*field < l->*field;
  };
  rng::partial_sort(docs, docs.begin() + min(limit, docs.size()), cb);
}

// Global SORTBY merge across shards, in the same order the shards used (SortRanksBefore).
void PartialSortBySortScore(absl::Span<SerializedSearchDoc*> docs, size_t limit, SortOrder order) {
  auto ranks_before = [order](SerializedSearchDoc* l, SerializedSearchDoc* r) {
    return SortRanksBefore(l->sort_score, l->key, r->sort_score, r->key, order);
  };
  rng::partial_sort(docs, docs.begin() + min(limit, docs.size()), ranks_before);
}

bool IsBM25StdNorm(const std::optional<search::ScorerSpec>& scorer) {
  return scorer && scorer->kind == search::ScorerKind::BM25STD_NORM;
}

// Global max raw text score across per-shard results, used to normalize BM25STD.NORM by the
// max over the full matched set. Returns 0 when there are no scored docs.
float GlobalMaxTextScore(absl::Span<const SearchResult> results) {
  auto max_it = rng::max_element(
      results, [](const auto& a, const auto& b) { return a.max_text_score < b.max_text_score; });
  return max_it == results.end() ? 0.0f : max_it->max_text_score;
}

// RESP3 replies of FT.SEARCH and FT.AGGREGATE are maps: the results come first, the total after.
void StartResp3Reply(size_t results, RedisReplyBuilder* rb) {
  rb->StartCollection(5, CollectionType::MAP);
  rb->SendSimpleString("attributes");
  rb->SendEmptyArray();
  rb->SendSimpleString("format");
  rb->SendSimpleString("STRING");
  rb->SendSimpleString("results");
  rb->StartArray(results);
}

void EndResp3Reply(size_t total, RedisReplyBuilder* rb) {
  rb->SendSimpleString("total_results");
  rb->SendLong(total);
  rb->SendSimpleString("warning");
  rb->SendEmptyArray();
}

void SendSortKey(const search::SortableValue& value, RedisReplyBuilder* rb) {
  Overloaded sortable_value_sender{
      [rb](monostate) { rb->SendNull(); },
      [rb](double d) { rb->SendBulkString(absl::StrFormat("#%.17g", d)); },
      [rb](const string& s) { rb->SendBulkString(absl::StrCat("$", s)); },
  };
  visit(sortable_value_sender, value);
}

void SendSearchResultsResp2(const SearchParams& params, size_t total_hits,
                            absl::Span<SerializedSearchDoc* const> docs, RedisReplyBuilder* rb) {
  const bool reply_with_ids_only = params.IdsOnly();
  const size_t items_per_field = (reply_with_ids_only ? 1 : 2) + params.with_sortkeys +
                                 params.with_scores + params.with_payloads;
  rb->StartArray(docs.size() * items_per_field + 1);
  rb->SendLong(total_hits);
  for (const auto* doc : docs) {
    rb->SendBulkString(doc->key);
    if (params.with_scores)
      rb->SendBulkString(absl::StrCat(doc->text_score));
    if (params.with_payloads)  // Documents have no payloads.
      rb->SendNull();
    if (params.with_sortkeys)
      SendSortKey(doc->sort_score, rb);
    if (!reply_with_ids_only)
      SendSerializedDoc(*doc, rb);
  }
}

// RESP3 makes each result a map and names its parts.
void SendSearchResultsResp3(const SearchParams& params, size_t total_hits,
                            absl::Span<SerializedSearchDoc* const> docs, RedisReplyBuilder* rb) {
  const bool reply_with_ids_only = params.IdsOnly();
  const size_t parts_per_result = (reply_with_ids_only ? 2 : 3) + params.with_sortkeys +
                                  params.with_scores + params.with_payloads;
  StartResp3Reply(docs.size(), rb);
  for (const auto* doc : docs) {
    rb->StartCollection(parts_per_result, CollectionType::MAP);
    rb->SendSimpleString("id");
    rb->SendBulkString(doc->key);
    if (params.with_scores) {
      rb->SendSimpleString("score");
      rb->SendDouble(doc->text_score);
    }
    if (params.with_payloads) {  // Documents have no payloads.
      rb->SendSimpleString("payload");
      rb->SendNull();
    }
    if (params.with_sortkeys) {
      rb->SendSimpleString("sortkey");
      SendSortKey(doc->sort_score, rb);
    }
    if (!reply_with_ids_only) {
      rb->SendSimpleString("extra_attributes");
      SendSerializedDoc(*doc, rb);
    }
    rb->SendSimpleString("values");
    rb->SendEmptyArray();
  }
  EndResp3Reply(total_hits, rb);
}

void SendSearchResultsResp(const SearchParams& params, size_t total_hits,
                           absl::Span<SerializedSearchDoc* const> docs, RedisReplyBuilder* rb) {
  auto* reply = rb->IsResp3() ? &SendSearchResultsResp3 : &SendSearchResultsResp2;
  reply(params, total_hits, docs, rb);
}

void SearchReply(const SearchParams& params,
                 std::optional<search::KnnScoreSortOption> knn_sort_option,
                 std::string_view inject_score_alias, absl::Span<SearchResult> results,
                 SinkReplyBuilder* builder, bool is_css) {
  size_t total_hits = 0;
  absl::InlinedVector<SerializedSearchDoc*, 5> docs;
  docs.reserve(results.size());
  for (auto& shard_results : results) {
    total_hits += shard_results.total_hits;
    for (auto& doc : shard_results.docs) {
      docs.push_back(&doc);
    }
  }

  if (IsBM25StdNorm(params.scorer)) {
    if (float max_text_score = GlobalMaxTextScore(results); max_text_score > 0) {
      for (auto* doc : docs)
        doc->text_score /= max_text_score;
    }
  }

  // Reorder and cut KNN results before applying SORT and LIMIT
  optional<string> knn_score_ret_field;
  bool ignore_sort = false;
  if (knn_sort_option) {
    total_hits = min(total_hits, knn_sort_option->limit);
    PartialSort(absl::MakeSpan(docs), total_hits, SortOrder::ASC, &SerializedSearchDoc::knn_score);
    docs.resize(min(docs.size(), knn_sort_option->limit));

    ignore_sort = !params.sort_option || params.sort_option->IsSame(*knn_sort_option);
    if (!knn_sort_option->score_field_alias.empty() &&
        params.ShouldReturnField(knn_sort_option->score_field_alias))
      knn_score_ret_field = knn_sort_option->score_field_alias;
  } else if (!inject_score_alias.empty() && params.ShouldReturnField(inject_score_alias)) {
    // FLAT VECTOR_RANGE without distance-based SORTBY: expose the alias without
    // forcing a global reorder. Matches Redis Stack default ordering.
    knn_score_ret_field = string{inject_score_alias};
  }

  // Apply LIMIT
  size_t offset = 0;
  size_t limit = 0;
  if (is_css) {
    limit = std::min(docs.size(), params.limit_total + params.limit_offset);
  } else {
    offset = std::min(params.limit_offset, docs.size());
    limit = std::min(docs.size() - offset, params.limit_total);
  }
  const size_t end = limit + offset;

  // Re-sort union of per-shard tops by (score, key) so LIMIT picks global top-K.
  const bool scoring_active = params.scorer || params.with_scores;
  const bool needs_text_score_sort =
      scoring_active && !knn_sort_option && (!params.sort_option || ignore_sort);
  if (needs_text_score_sort) {
    auto by_score_then_key = [](SerializedSearchDoc* l, SerializedSearchDoc* r) {
      if (l->text_score != r->text_score)
        return l->text_score > r->text_score;
      return l->key < r->key;
    };
    rng::partial_sort(docs, docs.begin() + std::min(end, docs.size()), by_score_then_key);
  }

  // Apply SORTBY if its different from the KNN sort
  if (params.sort_option && !ignore_sort)
    PartialSortBySortScore(absl::MakeSpan(docs), end, params.sort_option->order);

  const auto page = absl::MakeConstSpan(docs).subspan(offset, limit);
  if (knn_score_ret_field && !params.IdsOnly()) {
    for (auto* doc : page)
      doc->values[*knn_score_ret_field] = doc->knn_score;
  }
  auto* rb = static_cast<RedisReplyBuilder*>(builder);

  // Batch the reply so temporary sortkeys are copied into the batching buffer instead of referenced
  // past their lifetime — a >kMaxInlineSize bulk string enqueued by reference under a reply scope
  // is copied only when the scope ends, after the "$" + s temporary is gone (use-after-free).
  SinkReplyBuilder::ReplyAggregator agg{rb};
  SendSearchResultsResp(params, total_hits, page, rb);
}

// Warms up the query parser to avoid first-call slowness
void WarmupQueryParser() {
  static std::once_flag warmed_up;
  std::call_once(warmed_up, []() {
    search::QueryParams params;
    search::QueryDriver driver{};
    driver.SetParams(&params);
    driver.SetInput(std::string{""});
    (void)search::Parser (&driver)();
  });
}

struct HnswSearchOptions {
  std::string_view index_name;
  std::optional<search::KnnScoreSortOption> score_sort;
  const SearchParams& params;
};

// SORTBY by anything but the KNN score needs the sort value of each document.
const FieldReference* HnswSortField(
    const SearchParams& params, const std::optional<search::KnnScoreSortOption>& knn_score_option) {
  if (!params.sort_option || (knn_score_option && params.sort_option->IsSame(*knn_score_option)))
    return nullptr;
  return &params.sort_option->field;
}

HnswSearchResult LoadHnswSearchDocs(const HnswSearchOptions& options,
                                    const CommandContext& cmd_cntx,
                                    std::vector<std::vector<SerializedSearchDoc>> shard_docs) {
  std::vector<SearchResult> results(1);
  const ShardId shard_size = shard_docs.size();

  std::vector<SerializedSearchDoc> knn_search_serialized_docs;
  size_t docs_count = 0;
  for (const auto& shard : shard_docs)
    docs_count += shard.size();
  knn_search_serialized_docs.reserve(docs_count);

  // Indicator if we serialized document on shard
  std::vector<std::vector<bool>> shard_docs_serialized_indicator(shard_size);
  std::atomic missing_index = false;
  std::atomic not_built = false;

  // Fetch all docs from shards
  auto cb = [&](Transaction* t, EngineShard* es) {
    auto* index = es->search_indices()->GetIndex(options.index_name);

    if (!index) {
      missing_index.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    if (!index->IsBuilt()) {
      not_built.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }

    if (shard_docs[es->shard_id()].empty()) {
      return OpStatus::OK;
    }

    const auto& schema = index->base().schema;
    const FieldReference* sort_field = HnswSortField(options.params, options.score_sort);
    const bool ids_only_without_sort_load = options.params.IdsOnly() && !sort_field;

    // Resize shard with default `true` value
    shard_docs_serialized_indicator[es->shard_id()].resize(shard_docs[es->shard_id()].size(), true);

    const auto doc_fields = ResolveFields(schema, options.params.return_fields);
    for (size_t i = 0; i < shard_docs[es->shard_id()].size(); i++) {
      auto& shard_doc = shard_docs[es->shard_id()][i];

      if (ids_only_without_sort_load) {
        const auto& keys = index->key_index();
        if (keys.IsValid(shard_doc.id)) {
          shard_doc.key = std::string{keys.Get(shard_doc.id)};
        } else {
          shard_docs_serialized_indicator[es->shard_id()][i] = false;
        }
        continue;
      }

      if (auto doc =
              index->SerializeDocWithKey(shard_doc.id, t->GetOpArgs(es), doc_fields, sort_field);
          doc) {
        shard_doc.key = std::string{doc->key};
        shard_doc.values = std::move(doc->values);
        shard_doc.sort_score = std::move(doc->sort_value);
      } else {
        // If we couldn't serialize requested doc
        shard_docs_serialized_indicator[es->shard_id()][i] = false;
      }
    }
    return OpStatus::OK;
  };
  cmd_cntx.tx()->Execute(std::move(cb), true);

  if (missing_index.load(std::memory_order_relaxed))
    return make_unexpected(HnswLoadError::kIndexNotFound);
  if (not_built.load(std::memory_order_relaxed))
    return make_unexpected(HnswLoadError::kIndexNotBuilt);

  // Transform shard results back to a flat list of serialized docs.
  size_t shard_id = 0;
  rng::for_each(shard_docs, [&](const std::vector<SerializedSearchDoc>& shard) {
    const auto& serialized = shard_docs_serialized_indicator[shard_id];
    for (size_t doc_index = 0; doc_index < shard.size(); ++doc_index) {
      if (doc_index < serialized.size() && serialized[doc_index])
        knn_search_serialized_docs.push_back(shard[doc_index]);
    }
    shard_id++;
  });

  results[0].total_hits = knn_search_serialized_docs.size();
  for (const auto& doc : knn_search_serialized_docs)
    results[0].max_text_score = std::max(results[0].max_text_score, doc.text_score);
  results[0].docs = std::move(knn_search_serialized_docs);

  return results;
}

// Validates that a KNN query blob matches the index's dim * element width. Returns an error
// message on mismatch (mirrors the FLAT and FT.AGGREGATE paths), else nullopt.
std::optional<std::string> ValidateHnswKnnBlob(const search::AstKnnNode* knn,
                                               const search::HnswVectorIndex& index) {
  size_t width = search::ElementSize(index.GetDataType());
  if (knn->blob.empty() || knn->blob.size() % width != 0)
    return "Parse error of vector parameters";
  if (knn->blob.size() != index.GetDim() * width)
    return absl::StrCat("Wrong vector index dimensions, got: ", knn->blob.size() / width,
                        ", expected: ", index.GetDim());
  return std::nullopt;
}

std::vector<std::pair<float, search::GlobalDocId>> SearchHnswWithPrefilter(
    const search::AstKnnNode* knn, const shared_ptr<search::HnswVectorIndex>& index,
    std::optional<std::vector<search::GlobalDocId>> prefilter_global_docs_ids) {
  // Callers validate the blob width and surface an error (ValidateHnswKnnBlob). This guard is a
  // release-safety net against OOB reads if a future call site forgets; DCHECK flags that misuse.
  DCHECK_EQ(knn->blob.size(), index->GetDim() * search::ElementSize(index->GetDataType()));
  if (knn->blob.size() != index->GetDim() * search::ElementSize(index->GetDataType()))
    return {};

  if (!prefilter_global_docs_ids)
    return index->Knn(knn->blob.data(), knn->limit, knn->ef_runtime);

  auto& ids = *prefilter_global_docs_ids;
  VLOG(1) << "Searching HNSW index with prefilter size: " << ids.size();

  if (ids.size() < absl::GetFlag(FLAGS_subset_knn_search_threshold))
    return index->SubsetKnn(knn->blob.data(), knn->limit, ids);

  // HnswVectorIndex::Knn(... allowed) uses binary_search for membership.
  if (!rng::is_sorted(ids))
    rng::sort(ids);

  return index->Knn(knn->blob.data(), knn->limit, knn->ef_runtime, ids);
}

HnswSearchResult SearchGlobalHnswIndex(const search::AstKnnNode* knn,
                                       const shared_ptr<search::HnswVectorIndex>& index,
                                       const HnswSearchOptions& options,
                                       const CommandContext& cmd_cntx, ShardId shard_size) {
  auto knn_results = SearchHnswWithPrefilter(knn, index, std::nullopt);

  std::vector<std::vector<SerializedSearchDoc>> shard_docs(shard_size);
  for (const auto& [score, global_doc_id] : knn_results) {
    auto [shard_id, local_doc_id] = search::DecomposeGlobalDocId(global_doc_id);
    SerializedSearchDoc doc;
    doc.id = local_doc_id;
    doc.knn_score = score;
    shard_docs[shard_id].emplace_back(std::move(doc));
  }

  return LoadHnswSearchDocs(options, cmd_cntx, std::move(shard_docs));
}

HnswSearchResult SearchGlobalHnswIndex(const search::AstKnnNode* knn,
                                       const shared_ptr<search::HnswVectorIndex>& index,
                                       const HnswSearchOptions& options,
                                       const std::vector<SearchIdResult>& sharded_prefilter_docs,
                                       const CommandContext& cmd_cntx) {
  std::vector<search::GlobalDocId> prefilter_global_docs_ids;
  absl::flat_hash_map<search::GlobalDocId, float> text_scores;
  const bool keep_text_scores = options.params.with_scores || options.params.scorer;

  for (size_t shard_id = 0; shard_id < sharded_prefilter_docs.size(); shard_id++) {
    const auto& shard = sharded_prefilter_docs[shard_id];
    prefilter_global_docs_ids.reserve(prefilter_global_docs_ids.size() + shard.ids.size());
    if (keep_text_scores)
      text_scores.reserve(text_scores.size() + shard.text_scores.size());

    for (search::DocId doc_id : shard.ids) {
      auto global_doc_id = search::CreateGlobalDocId(shard_id, doc_id);
      prefilter_global_docs_ids.emplace_back(global_doc_id);
      if (keep_text_scores) {
        if (auto it = shard.text_scores.find(doc_id); it != shard.text_scores.end())
          text_scores[global_doc_id] = it->second;
      }
    }
  }

  auto knn_results =
      SearchHnswWithPrefilter(knn, index, std::make_optional(std::move(prefilter_global_docs_ids)));

  std::vector<std::vector<SerializedSearchDoc>> shard_docs(sharded_prefilter_docs.size());
  for (const auto& [score, global_doc_id] : knn_results) {
    auto [shard_id, local_doc_id] = search::DecomposeGlobalDocId(global_doc_id);
    SerializedSearchDoc doc;
    doc.id = local_doc_id;
    doc.knn_score = score;
    if (keep_text_scores) {
      if (auto it = text_scores.find(global_doc_id); it != text_scores.end())
        doc.text_score = it->second;
    }
    shard_docs[shard_id].emplace_back(std::move(doc));
  }

  return LoadHnswSearchDocs(options, cmd_cntx, std::move(shard_docs));
}

// Search HNSW index for all documents within the given radius.
// Similar to SearchGlobalHnswIndex but uses RangeQuery instead of Knn.
HnswSearchResult SearchGlobalHnswIndexRange(const search::AstVectorRangeNode* range,
                                            const shared_ptr<search::HnswVectorIndex>& index,
                                            const HnswSearchOptions& options,
                                            const CommandContext& cmd_cntx) {
  std::vector<SearchResult> results(1);
  const ShardId shard_size = shard_set->size();

  auto range_results =
      index->RangeQuery(range->blob.data(), static_cast<float>(range->radius), range->epsilon);

  std::vector<std::vector<SerializedSearchDoc>> shard_docs(shard_size);
  for (const auto& [score, global_doc_id] : range_results) {
    auto [shard_id, local_doc_id] = search::DecomposeGlobalDocId(global_doc_id);
    SerializedSearchDoc doc;
    doc.id = local_doc_id;
    doc.knn_score = score;
    shard_docs[shard_id].emplace_back(doc);
  }

  std::atomic missing_index = false;
  std::atomic not_built = false;
  cmd_cntx.tx()->ScheduleSingleHop([&](Transaction* t, EngineShard* es) {
    auto* idx = es->search_indices()->GetIndex(options.index_name);
    if (!idx) {
      missing_index.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    if (!idx->IsBuilt()) {
      not_built.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    if (shard_docs[es->shard_id()].empty())
      return OpStatus::OK;
    const auto& schema = idx->base().schema;
    const auto doc_fields = ResolveFields(schema, options.params.return_fields);
    const FieldReference* sort_field = HnswSortField(options.params, options.score_sort);
    for (auto& shard_doc : shard_docs[es->shard_id()]) {
      if (auto doc =
              idx->SerializeDocWithKey(shard_doc.id, t->GetOpArgs(es), doc_fields, sort_field);
          doc) {
        shard_doc.key = std::string{doc->key};
        shard_doc.values = std::move(doc->values);
        shard_doc.sort_score = std::move(doc->sort_value);
      }
    }
    return OpStatus::OK;
  });

  if (missing_index.load(std::memory_order_relaxed))
    return make_unexpected(HnswLoadError::kIndexNotFound);
  if (not_built.load(std::memory_order_relaxed))
    return make_unexpected(HnswLoadError::kIndexNotBuilt);

  std::vector<SerializedSearchDoc> serialized_docs;
  serialized_docs.reserve(range_results.size());
  for (const auto& shard : shard_docs) {
    for (const auto& doc : shard) {
      if (!doc.key.empty())
        serialized_docs.push_back(doc);
    }
  }

  results[0].total_hits = serialized_docs.size();
  results[0].docs = std::move(serialized_docs);
  return results;
}

// Runs RangeQuery and keeps results that also appear in `sharded_prefilter_docs` (the filter
// matches, already loaded), reusing the loaded docs without an extra transaction hop. Exact for
// a range query, unlike top-k KNN where dropping out-of-set docs after the scan loses results.
vector<SearchResult> SearchGlobalHnswIndexRangePrefiltered(
    const search::AstVectorRangeNode* range, const shared_ptr<search::HnswVectorIndex>& index,
    std::vector<SearchResult>& sharded_prefilter_docs) {
  // Sort each shard's prefilter docs by local id so a range hit can be matched with binary search.
  for (auto& shard : sharded_prefilter_docs)
    rng::sort(shard.docs, {}, &SerializedSearchDoc::id);

  auto range_results =
      index->RangeQuery(range->blob.data(), static_cast<float>(range->radius), range->epsilon);

  std::vector<SerializedSearchDoc> out;
  out.reserve(range_results.size());
  for (const auto& [dist, global_doc_id] : range_results) {
    auto [shard_id, local_id] = search::DecomposeGlobalDocId(global_doc_id);
    if (shard_id >= sharded_prefilter_docs.size())
      continue;
    auto& docs = sharded_prefilter_docs[shard_id].docs;
    auto it = rng::lower_bound(docs, local_id, {}, &SerializedSearchDoc::id);
    if (it != docs.end() && it->id == local_id) {
      out.emplace_back(std::move(*it));
      out.back().knn_score = dist;
    }
  }

  std::vector<SearchResult> results(1);
  results[0].total_hits = out.size();
  results[0].docs = std::move(out);
  return results;
}

// Try creating global hnsw indices for the fields declared from `first` on and return true on
// success
bool CreateHnswIndices(std::string_view idx_name, const DocIndex& index, uint32_t first = 0) {
  std::vector<std::string> created_vector_indices;
  for (const auto& [alias, field_info] : index.schema.fields) {
    if (field_info.number < first || !field_info.IsIndexableHnswField())
      continue;

    const auto& vparams = std::get<search::SchemaField::VectorParams>(field_info.special_params);

    bool success = GlobalHnswIndexRegistry::Instance().Create(idx_name, alias, vparams, index.type);
    if (!success) {
      // Clean created indices
      for (const auto& cfname : created_vector_indices)
        GlobalHnswIndexRegistry::Instance().Remove(idx_name, cfname);
      return false;
    }

    created_vector_indices.emplace_back(alias);
  }
  return true;
}

// Validate HNSW VECTOR_RANGE parameters and return the index on success.
// On failure, sends an error reply via builder and returns nullptr.
std::shared_ptr<search::HnswVectorIndex> GetValidatedHnswRangeIndex(
    std::string_view resolved_name, std::string_view index_name,
    const search::AstVectorRangeNode* hnsw_range, SinkReplyBuilder* builder) {
  auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(resolved_name, hnsw_range->field);
  if (!hnsw_index) {
    builder->SendError(string{index_name} + ": no such global hnsw index");
    return nullptr;
  }
  const size_t width = search::ElementSize(hnsw_index->GetDataType());
  if (hnsw_range->blob.empty() || hnsw_range->blob.size() % width != 0) {
    builder->SendError("Parse error of vector parameters");
    return nullptr;
  }
  if (!(hnsw_range->radius >= 0) || !std::isfinite(hnsw_range->radius)) {
    builder->SendError(
        absl::StrCat("VECTOR_RANGE radius must be non-negative, got: ", hnsw_range->radius));
    return nullptr;
  }
  if (hnsw_range->epsilon &&
      !search::SchemaField::VectorParams::IsValidRuntimeHnswEpsilon(*hnsw_range->epsilon)) {
    builder->SendError("VECTOR_RANGE EPSILON must be greater than zero");
    return nullptr;
  }
  if (hnsw_index->GetDim() * width != hnsw_range->blob.size()) {
    builder->SendError(
        absl::StrCat("Wrong vector index dimensions, got: ", hnsw_range->blob.size() / width,
                     ", expected: ", hnsw_index->GetDim()));
    return nullptr;
  }
  return hnsw_index;
}

// Group global (score, GlobalDocId) pairs into per-shard vectors of (local DocId, score).
std::vector<std::vector<std::pair<search::DocId, float>>> GroupByShardId(
    const std::vector<std::pair<float, search::GlobalDocId>>& global_results, ShardId shard_count) {
  std::vector<std::vector<std::pair<search::DocId, float>>> shard_docs(shard_count);
  for (const auto& [score, global_doc_id] : global_results) {
    auto [shard_id, local_doc_id] = search::DecomposeGlobalDocId(global_doc_id);
    shard_docs[shard_id].emplace_back(local_doc_id, score);
  }
  return shard_docs;
}

// Collect GlobalDocIds from sharded prefilter search results.
std::vector<search::GlobalDocId> CollectPrefilterGlobalIds(
    absl::Span<const SearchResult> prefilter_docs) {
  std::vector<search::GlobalDocId> ids;
  for (size_t shard_id = 0; shard_id < prefilter_docs.size(); shard_id++) {
    for (const auto& doc : prefilter_docs[shard_id].docs) {
      ids.push_back(search::CreateGlobalDocId(shard_id, doc.id));
    }
  }
  return ids;
}

// Try to pop KNN node from search algorithm if HNSW index exists for the field.
// Returns {knn_node, knn_ptr} pair; both null if not a HNSW KNN query.
std::pair<search::AstExpr, search::AstKnnNode*> TryPopHnswKnnNode(
    search::SearchAlgorithm& search_algo, std::string_view index_name) {
  if (search_algo.IsKnnQuery()) {
    if (GlobalHnswIndexRegistry::Instance().Exist(index_name, search_algo.GetKnnNode()->field)) {
      auto knn_node = search_algo.PopKnnNode();
      auto* knn = knn_node->As<search::AstKnnNode>();
      return {std::move(knn_node), knn};
    }
  }
  return {nullptr, nullptr};
}

struct HybridSearchParams {
  enum class CombineMethod { LINEAR, RRF };

  string text_query;
  string yield_text_score_as;
  std::optional<search::ScorerSpec> scorer;  // carries the BM25STD.TANH factor when applicable
  uint64_t bm25std_tanh_factor = search::kDefaultBM25StdTanhFactor;

  string vsim_field;
  string vsim_param;
  string yield_vsim_score_as;
  string vsim_filter;
  bool use_range = false;
  float range_radius = 0;
  std::optional<double> range_epsilon;

  CombineMethod combine_method = CombineMethod::RRF;
  float alpha = 0.5f;
  float beta = 0.5f;
  float rrf_constant = 60.0f;
  size_t rrf_window = 0;
  string yield_combined_score_as;

  size_t num_candidates = 0;
  std::optional<uint32_t> ef_runtime;
  float shard_k_ratio = 1.0f;

  size_t limit_offset = 0;
  size_t limit_total = 10;
  std::optional<std::vector<FieldReference>> return_fields;
  bool load_all_fields = false;

  search::QueryParams query_params;
};

struct HybridDocEntry {
  string key;
  SearchDocData values;
  float text_score = 0.0f;
  float knn_dist = 0.0f;
  bool has_text = false;
  bool has_knn = false;
  size_t text_rank = 0;
  size_t knn_rank = 0;
  float combined = 0.0f;
};

using HybridDocMap = absl::flat_hash_map<string, HybridDocEntry>;

// Validated doubles for FT.HYBRID RANGE; the empty message leaves INVALID_FLOAT for each call site
// to replace via Next<T>("...").
struct NonNegativeDouble : facade::VNum<double> {
  static facade::RuleError validate(double v) {
    return {!(v >= 0 && std::isfinite(v)), {}};
  }
};
struct HnswRangeEpsilon : facade::VNum<double> {
  static facade::RuleError validate(double v) {
    return {!search::SchemaField::VectorParams::IsValidRuntimeHnswEpsilon(v), {}};
  }
};

void ParseScorerInto(CmdArgParser* sub, HybridSearchParams* p) {
  if (p->scorer) {
    sub->Next();
    return;
  }
  auto scorer_fn = ParseScorer(sub);
  if (!scorer_fn)
    sub->ReportCustom(absl::StrCat("No such scorer: ", sub->Peek()));
  else
    p->scorer = *scorer_fn;
}

void ParseHybridLoad(CmdArgParser* parser, HybridSearchParams* params) {
  if (parser->Check("*")) {
    params->load_all_fields = true;
    return;
  }

  const size_t count = parser->Next<size_t>();
  std::vector<FieldReference> fields;
  fields.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    string_view field = parser->Next();
    if (absl::StartsWith(field, "@"))
      field.remove_prefix(1);
    string_view alias;
    parser->Check("AS", &alias);
    fields.emplace_back(field, alias);
  }
  params->return_fields = std::move(fields);
}

void ParseHybridQueryParams(CmdArgParser* parser, HybridSearchParams* params) {
  params->query_params = ParseQueryParams(parser);
}

ParseResult<HybridSearchParams> ParseHybridParams(CmdArgParser* parser) {
  HybridSearchParams p;

  auto read_range_epsilon = [&](CmdArgParser* sub) {
    double epsilon = sub->Next<HnswRangeEpsilon>("Invalid EPSILON value");
    if (!sub->HasError())
      p.range_epsilon = epsilon;
  };
  auto parse_hybrid_range = [&](CmdArgParser* sub) {
    p.use_range = true;

    // Two accepted forms after RANGE: the counted form "<nargs> RADIUS <r> [EPSILON <e>]" (keywords
    // in any order) and the shorthand "<radius> [EPSILON <e>]". The counted form starts with an
    // integer count immediately followed by a RADIUS/EPSILON keyword; the shorthand starts with the
    // bare radius value.
    size_t nargs = 0;
    bool keyword_form =
        absl::SimpleAtoi(sub->Peek(0), &nargs) && (absl::EqualsIgnoreCase(sub->Peek(1), "RADIUS") ||
                                                   absl::EqualsIgnoreCase(sub->Peek(1), "EPSILON"));
    if (keyword_form) {
      sub->Skip(1);  // The counted-form argument count is not otherwise needed.
      bool has_radius = false;
      while (!sub->HasError() && (absl::EqualsIgnoreCase(sub->Peek(), "RADIUS") ||
                                  absl::EqualsIgnoreCase(sub->Peek(), "EPSILON"))) {
        if (sub->Check("RADIUS")) {
          if (has_radius) {
            sub->ReportCustom("Duplicate RADIUS argument");
            return;
          }
          p.range_radius = sub->Next<NonNegativeDouble>("Invalid RADIUS value");
          has_radius = !sub->HasError();
        } else if (sub->Check("EPSILON")) {
          if (p.range_epsilon) {
            sub->ReportCustom("Duplicate EPSILON argument");
            return;
          }
          read_range_epsilon(sub);
        }
      }
      if (!sub->HasError() && !has_radius)
        sub->ReportCustom("Missing required argument RADIUS");
      return;
    }

    p.range_radius = sub->Next<NonNegativeDouble>("Invalid RADIUS value");
    if (sub->Check("EPSILON"))
      read_range_epsilon(sub);
  };

  parser->ExpectTag("SEARCH", "expected SEARCH keyword");
  p.text_query = parser->Next<string>();
  static constexpr auto kScorerGrammar = Compile(Options(
      Action("SCORER", &ParseScorerInto),
      Field<BM25StdTanhFactor>("BM25STD_TANH_FACTOR", &HybridSearchParams::bm25std_tanh_factor,
                               kBM25StdTanhFactorErr),
      Field("YIELD_SCORE_AS", &HybridSearchParams::yield_text_score_as)));
  kScorerGrammar.Apply(parser, &p);
  if (p.scorer)
    p.scorer->bm25std_tanh_factor = p.bm25std_tanh_factor;

  parser->ExpectTag("VSIM", "expected VSIM keyword");
  p.vsim_field = string{parser->ExpectStartsWith("@", "VSIM field must start with @")};
  p.vsim_param = string{parser->ExpectStartsWith("$", "VSIM parameter must start with $")};

  if (parser->Check("KNN", &p.num_candidates)) {
    static constexpr auto kGrammar =
        Compile(Options(Field("K", &HybridSearchParams::num_candidates),
                        Field("EF_RUNTIME", &HybridSearchParams::ef_runtime),
                        Field("SHARD_K_RATIO", &HybridSearchParams::shard_k_ratio)));
    kGrammar.Apply(parser, &p);
    p.num_candidates =
        static_cast<size_t>(std::ceil(static_cast<float>(p.num_candidates) * p.shard_k_ratio));
  } else if (parser->Check("RANGE")) {
    parse_hybrid_range(parser);
  }

  if (parser->Check("FILTER", &p.vsim_filter) && p.use_range)
    parser->ReportCustom("VSIM RANGE cannot be combined with FILTER");
  static constexpr auto kYieldGrammar =
      Compile(Options(Field("YIELD_SCORE_AS", &HybridSearchParams::yield_vsim_score_as)));
  kYieldGrammar.Apply(parser, &p);

  if (parser->Check("COMBINE")) {
    using CM = HybridSearchParams::CombineMethod;
    if (auto method = parser->TryMapNext("LINEAR", CM::LINEAR, "RRF", CM::RRF); method) {
      p.combine_method = *method;
      parser->Next<size_t>();  // nargs hint, not validated -- key/value pairs drive parsing.
      if (p.combine_method == CM::LINEAR) {
        static constexpr auto kGrammar = Compile(Options(
            Field("ALPHA", &HybridSearchParams::alpha), Field("BETA", &HybridSearchParams::beta),
            Field("YIELD_SCORE_AS", &HybridSearchParams::yield_combined_score_as)));
        kGrammar.Apply(parser, &p);
      } else {
        static constexpr auto kGrammar =
            Compile(Options(Field("CONSTANT", &HybridSearchParams::rrf_constant),
                            Field("WINDOW", &HybridSearchParams::rrf_window),
                            Field("YIELD_SCORE_AS", &HybridSearchParams::yield_combined_score_as)));
        kGrammar.Apply(parser, &p);
      }
    } else {
      parser->ReportCustom(absl::StrCat("unsupported COMBINE method: ", parser->Peek()));
    }
  }

  static constexpr auto kTailGrammar = Compile(
      Options(Action("SCORER", &ParseScorerInto), Action("LOAD", &ParseHybridLoad),
              Field("LIMIT", &HybridSearchParams::limit_offset, &HybridSearchParams::limit_total),
              Action("PARAMS", &ParseHybridQueryParams), Skip()));
  kTailGrammar.Apply(parser, &p);

  if (parser->HasError())
    return make_unexpected(parser->TakeError().MakeReply());

  const size_t max_results = absl::GetFlag(FLAGS_MAXSEARCHRESULTS);
  if (p.limit_total > max_results)
    return CreateSyntaxError(absl::StrFormat("LIMIT exceeds maximum of %d", max_results));

  if (p.num_candidates == 0) {
    p.num_candidates =
        (p.rrf_window > 0) ? p.rrf_window : std::max(p.limit_offset + p.limit_total, size_t{10});
  }

  return p;
}

void ComputeLinearCombined(float alpha, float beta, search::VectorSimilarity vsim_metric,
                           absl::flat_hash_map<string, HybridDocEntry>& docs) {
  for (auto& [_, e] : docs) {
    float text_score = e.has_text ? e.text_score : 0.f;
    float knn_score = e.has_knn ? search::DistanceToSimilarity(e.knn_dist, vsim_metric) : 0.f;
    e.combined = alpha * text_score + beta * knn_score;  // ALPHA=text, BETA=vector
  }
}

void ComputeRrfCombined(float rrf_constant, absl::flat_hash_map<string, HybridDocEntry>& docs) {
  const float k = rrf_constant;
  std::vector<HybridDocEntry*> text_ranked, knn_ranked;
  for (auto& [_, e] : docs) {
    if (e.has_text)
      text_ranked.push_back(&e);
    if (e.has_knn)
      knn_ranked.push_back(&e);
  }

  rng::sort(text_ranked, [](const HybridDocEntry* a, const HybridDocEntry* b) {
    return a->text_score != b->text_score ? a->text_score > b->text_score : a->key < b->key;
  });
  for (size_t r = 0; r < text_ranked.size(); ++r)
    text_ranked[r]->text_rank = r + 1;

  rng::sort(knn_ranked, [](const HybridDocEntry* a, const HybridDocEntry* b) {
    return a->knn_dist != b->knn_dist ? a->knn_dist < b->knn_dist : a->key < b->key;
  });
  for (size_t r = 0; r < knn_ranked.size(); ++r)
    knn_ranked[r]->knn_rank = r + 1;

  for (auto& [_, e] : docs) {
    e.combined = (e.has_text ? 1.f / (k + static_cast<float>(e.text_rank)) : 0.f) +
                 (e.has_knn ? 1.f / (k + static_cast<float>(e.knn_rank)) : 0.f);
  }
}

void HybridReply(const HybridSearchParams& params, search::VectorSimilarity vsim_metric,
                 absl::Duration total_took, HybridDocMap& doc_map, SinkReplyBuilder* builder) {
  std::vector<HybridDocEntry*> docs;
  docs.reserve(doc_map.size());
  for (auto& [_, e] : doc_map)
    docs.push_back(&e);

  const size_t total_hits = docs.size();
  const size_t end = std::min(params.limit_offset + params.limit_total, docs.size());

  rng::partial_sort(docs, docs.begin() + end, [](const HybridDocEntry* a, const HybridDocEntry* b) {
    return a->combined != b->combined ? a->combined > b->combined : a->key < b->key;
  });

  const size_t offset = std::min(params.limit_offset, docs.size());
  const size_t limit = std::min(docs.size() - offset, params.limit_total);

  auto* rb = static_cast<RedisReplyBuilder*>(builder);
  rb->StartCollection(4, CollectionType::MAP);

  rb->SendBulkString("total_results");
  rb->SendLong(static_cast<long>(total_hits));

  const bool yield_text_score = !params.yield_text_score_as.empty();
  const bool yield_vsim_score = !params.yield_vsim_score_as.empty();
  const bool yield_combined_score = !params.yield_combined_score_as.empty();
  const bool emit_fields = params.load_all_fields || params.return_fields.has_value();

  rb->SendBulkString("results");
  rb->StartArray(limit);
  for (size_t i = offset; i < offset + limit; i++) {
    const auto& doc = *docs[i];
    // Per-doc layout:
    //   without LOAD: [text_alias, X]? [__key, key] [__score | combined_alias, val] [vsim_alias,
    //   X]? with LOAD:    [text_alias, X]? [fields...]  [combined_alias, val]? [vsim_alias, X]?
    // Score aliases are skipped for docs missing from their pipeline to avoid an ambiguous 0.
    const bool emit_text = yield_text_score && doc.has_text;
    const bool emit_vsim = yield_vsim_score && doc.has_knn;
    const size_t n_pairs = (emit_text ? 1 : 0) + (emit_vsim ? 1 : 0) +
                           (emit_fields ? doc.values.size() + (yield_combined_score ? 1 : 0) : 2);
    rb->StartCollection(n_pairs, CollectionType::MAP);

    if (emit_text) {
      rb->SendBulkString(params.yield_text_score_as);
      rb->SendBulkString(absl::StrCat(doc.text_score));
    }
    if (emit_fields) {
      for (const auto& [k, v] : doc.values) {
        rb->SendBulkString(k);
        visit(SortableValueSender(rb), v);
      }
      if (yield_combined_score) {
        rb->SendBulkString(params.yield_combined_score_as);
        rb->SendBulkString(absl::StrCat(doc.combined));
      }
    } else {
      rb->SendBulkString("__key");
      rb->SendBulkString(doc.key);
      rb->SendBulkString(yield_combined_score ? string_view{params.yield_combined_score_as}
                                              : "__score"sv);
      rb->SendBulkString(absl::StrCat(doc.combined));
    }
    if (emit_vsim) {
      rb->SendBulkString(params.yield_vsim_score_as);
      rb->SendBulkString(absl::StrCat(search::DistanceToSimilarity(doc.knn_dist, vsim_metric)));
    }
  }

  rb->SendBulkString("warnings");
  rb->StartArray(0);

  rb->SendBulkString("execution_time");
  rb->SendDouble(absl::ToDoubleMilliseconds(total_took));
}

// Concludes the hop left open when a query handler returns. Skipped in an atomic MULTI/EXEC or
// script: UnlockMulti releases the shards there, and these commands have nothing to journal.
class ConcludeGuard {
 public:
  [[nodiscard]] explicit ConcludeGuard(CommandContext* cmd_cntx) : tx_{cmd_cntx->tx()} {
    DCHECK(cmd_cntx->cid()->opt_mask() & CO::NO_AUTOJOURNAL);
  }

  ~ConcludeGuard() {
    if (!tx_->IsAtomicMulti())
      tx_->Conclude();
  }

 private:
  Transaction* tx_;
};

// Returns false if the index is not found on any shard. Its hop leaves the transaction open.
bool CollectGlobalScoringStats(string_view index_name, search::SearchAlgorithm& text_algo,
                               Transaction* tx, size_t shard_count,
                               search::GlobalScoringStats& out_stats) {
  atomic not_found{false};
  vector<search::ShardScoringStats> shard_stats(shard_count);
  tx->Execute(
      [&](Transaction* t, EngineShard* es) {
        if (auto* idx = es->search_indices()->GetIndex(index_name); idx)
          shard_stats[es->shard_id()] = idx->CollectScoringStats(&text_algo);
        else
          not_found.store(true, memory_order_relaxed);
        return OpStatus::OK;
      },
      false);
  if (not_found.load(memory_order_relaxed))
    return false;
  for (auto& s : shard_stats)
    out_stats.Merge(s);
  return true;
}

std::optional<string> ValidateAndExtractHnswVector(const search::HnswVectorIndex& hnsw_index,
                                                   const HybridSearchParams& params,
                                                   std::string_view* out_blob) {
  auto vec_bytes = params.query_params[params.vsim_param];
  if (vec_bytes.empty())
    return absl::StrCat("Vector parameter not found: $", params.vsim_param);

  const size_t width = search::ElementSize(hnsw_index.GetDataType());
  if (vec_bytes.size() != hnsw_index.GetDim() * width)
    return absl::StrCat("Query vector blob size (", vec_bytes.size(),
                        ") does not match index's expected size (", hnsw_index.GetDim() * width,
                        ")");

  *out_blob = vec_bytes;
  return std::nullopt;
}

// Runs HNSW Knn/RangeQuery before the shard hop; per-shard key/value loading happens in the hop.
std::optional<string> RunHnswPreSearch(string_view index_name, const HybridSearchParams& params,
                                       vector<vector<SerializedSearchDoc>>& out_docs) {
  auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(index_name, params.vsim_field);
  if (!hnsw_index)
    return absl::StrCat("No HNSW index for field: ", params.vsim_field);

  std::string_view blob;
  if (auto err = ValidateAndExtractHnswVector(*hnsw_index, params, &blob))
    return err;

  auto populate = [&](const vector<pair<float, search::GlobalDocId>>& results) {
    for (const auto& [dist, global_id] : results) {
      auto [shard_id, local_id] = search::DecomposeGlobalDocId(global_id);
      SerializedSearchDoc doc;
      doc.id = local_id;
      doc.knn_score = dist;
      out_docs[shard_id].push_back(std::move(doc));
    }
  };

  if (params.use_range)
    populate(hnsw_index->RangeQuery(blob.data(), params.range_radius, params.range_epsilon));
  else
    populate(hnsw_index->Knn(blob.data(), params.num_candidates, params.ef_runtime));
  return std::nullopt;
}

// Post-hop HNSW KNN restricted to the docs returned by the FILTER subquery.
std::optional<string> RunHnswFilteredSearch(string_view index_name,
                                            const HybridSearchParams& params,
                                            const vector<SearchResult>& filter_docs,
                                            vector<vector<SerializedSearchDoc>>& out_docs) {
  auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(index_name, params.vsim_field);
  if (!hnsw_index)
    return absl::StrCat("No HNSW index for field: ", params.vsim_field);

  std::string_view blob;
  if (auto err = ValidateAndExtractHnswVector(*hnsw_index, params, &blob))
    return err;

  vector<search::GlobalDocId> prefilter_ids;
  absl::flat_hash_map<search::GlobalDocId, const SerializedSearchDoc*> prefilter_map;
  for (size_t shard_id = 0; shard_id < filter_docs.size(); shard_id++) {
    for (const auto& doc : filter_docs[shard_id].docs) {
      auto gid = search::CreateGlobalDocId(shard_id, doc.id);
      prefilter_ids.push_back(gid);
      prefilter_map[gid] = &doc;
    }
  }

  auto knn_results =
      prefilter_ids.size() < absl::GetFlag(FLAGS_subset_knn_search_threshold)
          ? hnsw_index->SubsetKnn(blob.data(), params.num_candidates, prefilter_ids)
          : hnsw_index->Knn(blob.data(), params.num_candidates, params.ef_runtime, prefilter_ids);

  for (const auto& [dist, global_id] : knn_results) {
    auto it = prefilter_map.find(global_id);
    if (it == prefilter_map.end())
      continue;
    auto [shard_id, local_id] = search::DecomposeGlobalDocId(global_id);
    SerializedSearchDoc doc = *it->second;
    doc.knn_score = dist;
    out_docs[shard_id].push_back(std::move(doc));
  }
  return std::nullopt;
}

HybridDocMap MergeHybridResults(const vector<SearchResult>& text_docs,
                                const vector<vector<SerializedSearchDoc>>& hnsw_shard_docs,
                                const vector<SearchResult>& flat_knn_docs, bool use_hnsw) {
  HybridDocMap doc_map;

  for (const auto& shard_res : text_docs) {
    for (const auto& doc : shard_res.docs) {
      if (doc.key.empty())
        continue;
      auto& entry = doc_map[doc.key];
      entry.key = doc.key;
      entry.values = doc.values;
      entry.text_score = doc.text_score;
      entry.has_text = true;
    }
  }

  auto merge_knn = [&](const SerializedSearchDoc& doc) {
    if (doc.key.empty())
      return;
    auto [it, inserted] = doc_map.emplace(doc.key, HybridDocEntry{});
    auto& entry = it->second;
    if (inserted) {
      entry.key = doc.key;
      entry.values = doc.values;
    }
    entry.knn_dist = doc.knn_score;
    entry.has_knn = true;
  };

  if (use_hnsw) {
    for (const auto& shard : hnsw_shard_docs)
      for (const auto& doc : shard)
        merge_knn(doc);
  } else {
    for (const auto& shard_res : flat_knn_docs)
      for (const auto& doc : shard_res.docs)
        merge_knn(doc);
  }

  return doc_map;
}

void NormalizeHybridTextScores(absl::Span<SearchResult> text_docs) {
  float max_text_score = GlobalMaxTextScore(text_docs);
  if (max_text_score == 0)
    return;

  for (auto& shard : text_docs) {
    for (auto& doc : shard.docs)
      doc.text_score /= max_text_score;
  }
}

void NormalizeAggregateScores(absl::Span<aggregate::DocValues> values) {
  static constexpr std::string_view kScoreField = "__score";

  auto get_score = [](const aggregate::DocValues& row) -> double {
    if (auto it = row.find(kScoreField); it != row.end())
      if (const auto* score = std::get_if<double>(&it->second))
        return *score;
    return 0.0;
  };

  if (values.empty())
    return;

  double max_score = rng::max(values | std::views::transform(get_score));
  if (max_score == 0)
    return;

  for (auto& row : values) {
    if (auto it = row.find(kScoreField); it != row.end())
      if (auto* score = std::get_if<double>(&it->second))
        *score /= max_score;
  }
}

struct HybridExecResult {
  HybridDocMap doc_map;
  search::VectorSimilarity vsim_metric = search::VectorSimilarity::L2;

  absl::Duration text_phase_took;
  absl::Duration knn_phase_took;
  absl::Duration combine_phase_took;
  absl::Duration total_took;

  // Populated only when enable_profile=true. Per-shard wall-clock and trees for FT.PROFILE.
  std::vector<SearchResult> text_shard_results;
  std::vector<absl::Duration> shard_total_durations;
};

// On error, sends the reply via cmd_cntx and returns false.
bool RunHybridSearch(string_view index_name, HybridSearchParams* params, CommandContext* cmd_cntx,
                     bool enable_profile, HybridExecResult* out) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  const size_t shard_count = shard_set->size();
  const bool needs_global_stats = (shard_count > 1);
  atomic index_not_found{false};
  const absl::Time t_start = absl::Now();

  if (!CheckQueryLength(params->text_query, "Query", rb) ||
      !CheckQueryLength(params->vsim_filter, "Query", rb))
    return false;

  search::SearchAlgorithm text_algo;
  if (!text_algo.Init(params->text_query, &params->query_params, nullptr)) {
    rb->SendError("Query syntax error in SEARCH clause");
    return false;
  }
  text_algo.SetScorer(params->scorer ? *params->scorer : search::ScorerSpec{});
  if (enable_profile)
    text_algo.EnableProfiling();

  const bool emit_fields = params->load_all_fields || params->return_fields.has_value();

  // When the reply doesn't need any field values (no LOAD), tell the pipeline to skip per-doc
  // hash serialization by passing an explicit empty return_fields vector.
  auto apply_return_fields = [&](SearchParams& sp) {
    if (emit_fields)
      sp.return_fields = params->return_fields;
    else
      sp.return_fields.emplace();
  };

  SearchParams text_sp;
  text_sp.limit_total = params->num_candidates;
  apply_return_fields(text_sp);

  const std::string resolved_name = ResolveIndexName(index_name);
  if (!CheckIndexAccess({resolved_name}, acl::KeyOp::READ, cmd_cntx))
    return false;

  const bool use_hnsw =
      GlobalHnswIndexRegistry::Instance().Exist(resolved_name, params->vsim_field);
  const bool have_filter = !params->vsim_filter.empty();

  // Parsed on its own so that a FLAT index reports FILTER errors like an HNSW one.
  search::SearchAlgorithm filter_algo;
  if (have_filter && !filter_algo.Init(params->vsim_filter, &params->query_params, nullptr)) {
    rb->SendError("Query syntax error in VSIM FILTER clause");
    return false;
  }

  search::SearchAlgorithm knn_algo;
  SearchParams knn_sp;
  vector<SearchResult> flat_knn_docs(shard_count);
  if (!use_hnsw) {
    if (params->use_range && params->range_epsilon) {
      rb->SendError("EPSILON is supported only for HNSW VECTOR_RANGE");
      return false;
    }
    if (params->query_params[params->vsim_param].empty()) {
      rb->SendError(absl::StrCat("Vector parameter not found: $", params->vsim_param));
      return false;
    }
    string knn_query;
    if (params->use_range) {
      // VECTOR_RANGE does not support an AS alias for FLAT indices.
      knn_query = absl::StrFormat("@%s:[VECTOR_RANGE %g $%s]", params->vsim_field,
                                  params->range_radius, params->vsim_param);
    } else {
      string_view prefix = have_filter ? string_view{params->vsim_filter} : "*"sv;
      string ef_suffix;
      if (params->ef_runtime)
        ef_suffix = absl::StrFormat(" EF_RUNTIME %u", *params->ef_runtime);
      knn_query = absl::StrFormat("%s=>[KNN %zu @%s $%s%s AS __knn_dist_hybrid]", prefix,
                                  params->num_candidates, params->vsim_field, params->vsim_param,
                                  ef_suffix);
    }
    if (!knn_algo.Init(knn_query, &params->query_params, nullptr)) {
      rb->SendError("KNN query error for VSIM field");
      return false;
    }
    knn_sp.limit_total = params->num_candidates;
    apply_return_fields(knn_sp);
  }

  SearchParams filter_sp;
  vector<SearchResult> hnsw_filter_docs(shard_count);
  if (use_hnsw && have_filter) {
    filter_sp.limit_total = params->num_candidates;
    apply_return_fields(filter_sp);

    // Pre-flight dim check spares us a multi-shard text+filter hop on a bad query vector.
    auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(resolved_name, params->vsim_field);
    if (!hnsw_index) {
      rb->SendError(absl::StrCat("No HNSW index for field: ", params->vsim_field));
      return false;
    }
    std::string_view blob_ignored;
    if (auto err = ValidateAndExtractHnswVector(*hnsw_index, *params, &blob_ignored)) {
      rb->SendError(*err);
      return false;
    }
  }

  search::GlobalScoringStats global_stats;
  if (needs_global_stats && !CollectGlobalScoringStats(resolved_name, text_algo, cmd_cntx->tx(),
                                                       shard_count, global_stats)) {
    cmd_cntx->SendError(IndexNotFoundMsg(index_name));
    return false;
  }
  const search::GlobalScoringStats* stats_ptr = needs_global_stats ? &global_stats : nullptr;

  absl::Duration hnsw_pre_search_took;
  vector<vector<SerializedSearchDoc>> hnsw_shard_docs(shard_count);
  if (use_hnsw && !have_filter) {
    const absl::Time t = absl::Now();
    if (auto err = RunHnswPreSearch(resolved_name, *params, hnsw_shard_docs)) {
      rb->SendError(*err);
      return false;
    }
    hnsw_pre_search_took = absl::Now() - t;
  }

  // captured_metric/vsim_* are written under std::call_once and read on the caller fiber
  // after Execute()/ScheduleSingleHop() -- the hop boundary supplies the happens-before edge.
  std::once_flag schema_validated;
  bool vsim_not_vector = false;
  bool vsim_dim_mismatch = false;
  size_t vsim_query_bytes = 0, vsim_index_dim = 0, vsim_width = sizeof(float);
  search::VectorSimilarity captured_metric = search::VectorSimilarity::L2;

  vector<SearchResult> text_docs(shard_count);
  vector<absl::Duration> shard_text_durations(shard_count);
  vector<absl::Duration> shard_knn_durations(shard_count);

  auto shard_cb = [&](Transaction* t, EngineShard* es) {
    auto* idx = es->search_indices()->GetIndex(resolved_name);
    if (!idx) {
      index_not_found.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    const auto& schema = idx->base().schema;
    std::call_once(schema_validated, [&] {
      const auto* field = schema.Find(params->vsim_field);
      if (!field || field->type != search::SchemaField::VECTOR) {
        vsim_not_vector = true;
        return;
      }
      const auto& vp = std::get<search::SchemaField::VectorParams>(field->special_params);
      captured_metric = vp.sim;
      if (!use_hnsw) {
        auto vec_bytes = params->query_params[params->vsim_param];
        vsim_width = search::ElementSize(vp.data_type);
        if (!vec_bytes.empty() && vec_bytes.size() != vp.dim * vsim_width) {
          vsim_dim_mismatch = true;
          vsim_index_dim = vp.dim;
          vsim_query_bytes = vec_bytes.size();
        }
      }
    });
    if (vsim_not_vector || vsim_dim_mismatch)
      return OpStatus::OK;

    const ShardId sid = es->shard_id();

    const absl::Time t_text = absl::Now();
    text_docs[sid] = idx->Search(t->GetOpArgs(es), text_sp, &text_algo, false, stats_ptr);
    shard_text_durations[sid] = absl::Now() - t_text;

    const absl::Time t_knn = absl::Now();
    if (use_hnsw) {
      if (have_filter) {
        hnsw_filter_docs[sid] =
            idx->Search(t->GetOpArgs(es), filter_sp, &filter_algo, false, nullptr);
      } else {
        // Empty optional vs unset: unset would serialize the full hash even when no LOAD is used.
        const std::optional<std::vector<FieldReference>> empty_fields{std::in_place};
        const auto& serialize_fields = emit_fields ? params->return_fields : empty_fields;
        const auto doc_fields = ResolveFields(schema, serialize_fields);
        for (auto& doc : hnsw_shard_docs[sid]) {
          if (auto s = idx->SerializeDocWithKey(doc.id, t->GetOpArgs(es), doc_fields); s) {
            doc.key = string{s->key};
            doc.values = std::move(s->values);
          }
        }
      }
    } else {
      flat_knn_docs[sid] = idx->Search(t->GetOpArgs(es), knn_sp, &knn_algo, false, nullptr);
    }
    shard_knn_durations[sid] = absl::Now() - t_knn;
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(shard_cb), true);

  if (index_not_found.load(std::memory_order_relaxed)) {
    cmd_cntx->SendError(IndexNotFoundMsg(index_name));
    return false;
  }
  if (vsim_not_vector) {
    rb->SendError(absl::StrCat("@", params->vsim_field, " is not a vector field"));
    return false;
  }
  if (vsim_dim_mismatch) {
    rb->SendError(absl::StrCat("Query vector blob size (", vsim_query_bytes,
                               ") does not match index's expected size (",
                               vsim_index_dim * vsim_width, ")"));
    return false;
  }

  // Report the first shard error, the SEARCH clause before the VSIM one.
  const std::array clause_results{absl::MakeConstSpan(text_docs),
                                  absl::MakeConstSpan(use_hnsw ? hnsw_filter_docs : flat_knn_docs)};
  for (const SearchResult& res : clause_results | std::views::join) {
    if (res.error) {
      cmd_cntx->SendError(*res.error);
      return false;
    }
  }

  absl::Duration hnsw_post_search_took;
  if (use_hnsw && have_filter) {
    const absl::Time t = absl::Now();
    if (auto err =
            RunHnswFilteredSearch(resolved_name, *params, hnsw_filter_docs, hnsw_shard_docs)) {
      rb->SendError(*err);
      return false;
    }
    hnsw_post_search_took = absl::Now() - t;
  }

  // Wall-clock = max because shards run in parallel.
  absl::Duration text_max = absl::ZeroDuration();
  absl::Duration knn_max = absl::ZeroDuration();
  for (size_t i = 0; i < shard_count; i++) {
    text_max = std::max(text_max, shard_text_durations[i]);
    knn_max = std::max(knn_max, shard_knn_durations[i]);
  }

  const absl::Time t_combine = absl::Now();
  if (IsBM25StdNorm(params->scorer))
    NormalizeHybridTextScores(absl::MakeSpan(text_docs));
  auto doc_map = MergeHybridResults(text_docs, hnsw_shard_docs, flat_knn_docs, use_hnsw);
  if (params->combine_method == HybridSearchParams::CombineMethod::LINEAR)
    ComputeLinearCombined(params->alpha, params->beta, captured_metric, doc_map);
  else
    ComputeRrfCombined(params->rrf_constant, doc_map);
  const absl::Duration combine_took = absl::Now() - t_combine;

  out->doc_map = std::move(doc_map);
  out->vsim_metric = captured_metric;
  out->text_phase_took = text_max;
  out->knn_phase_took = hnsw_pre_search_took + knn_max + hnsw_post_search_took;
  out->combine_phase_took = combine_took;
  out->total_took = absl::Now() - t_start;
  if (enable_profile) {
    out->text_shard_results = std::move(text_docs);
    out->shard_total_durations.reserve(shard_count);
    for (size_t i = 0; i < shard_count; i++)
      out->shard_total_durations.push_back(shard_text_durations[i] + shard_knn_durations[i]);
  }
  return true;
}

// Emits the profile event subtree as nested MAPs in pre-order DFS, iteratively (the tree is as deep
// as the query, which must not overflow the fiber stack). `limited` collapses children to a count.
void RenderProfileEvent(RedisReplyBuilder* rb,
                        const vector<search::AlgorithmProfile::ProfileEvent>& events, size_t root,
                        bool limited) {
  vector<size_t> stack{root};
  while (!stack.empty()) {
    const size_t start = stack.back();
    stack.pop_back();
    const auto& event = events[start];

    vector<size_t> child_indices;
    size_t children_micros = 0;
    for (size_t j = start + 1; j < events.size(); j++) {
      if (events[j].depth <= event.depth)
        break;
      if (events[j].depth == event.depth + 1) {
        child_indices.push_back(j);
        children_micros += events[j].micros;
      }
    }

    const bool has_children = !child_indices.empty();
    rb->StartCollection(4 + (has_children ? 1 : 0), CollectionType::MAP);
    rb->SendSimpleString("total_time");
    rb->SendLong(event.micros);
    rb->SendSimpleString("operation");
    rb->SendSimpleString(event.descr);
    rb->SendSimpleString("self_time");
    rb->SendLong(event.micros - children_micros);
    rb->SendSimpleString("processed");
    rb->SendLong(event.num_processed);

    if (has_children) {
      rb->SendSimpleString("children");
      if (limited) {
        rb->SendLong(static_cast<long>(child_indices.size()));
      } else {
        rb->StartArray(child_indices.size());
        // Push in reverse so children render left-to-right, each subtree before the next sibling.
        for (auto it = child_indices.rbegin(); it != child_indices.rend(); ++it)
          stack.push_back(*it);
      }
    }
  }
}

void RenderShardProfileTree(RedisReplyBuilder* rb, const SearchResult& shard_result, bool limited) {
  if (shard_result.error || !shard_result.profile || shard_result.profile->events.empty()) {
    rb->SendEmptyArray();
    return;
  }
  RenderProfileEvent(rb, shard_result.profile->events, 0, limited);
}

constexpr string_view kUnknownIndexMsg = "Unknown index name or name is alias";
constexpr string_view kNoAliasMsg = "Alias does not exist";

void RunAliasCommand(CommandContext* cmd_cntx, string_view command, string_view alias,
                     ArgSlice journal_args, absl::FunctionRef<OpStatus(ShardDocIndices*)> mutate) {
  using enum OpStatus;
  vector statuses(shard_set->size(), OK);

  auto cb = [&](Transaction* tx, EngineShard* es) {
    ShardDocIndices* indices = es->search_indices();
    OpStatus status = mutate(indices);

    if (status == KEY_EXISTS && indices->GetIndex(alias) != nullptr)
      status = INVALID_VALUE;

    statuses[es->shard_id()] = status;

    if (status == OK && es->journal())
      RecordJournal(tx->GetOpArgs(es), command, journal_args);

    return OK;
  };
  cmd_cntx->tx()->Execute(cb, true);

  DCHECK(rng::all_of(statuses, [&](auto status) { return status == statuses.front(); }));
  switch (statuses.front()) {
    case OK:
      return cmd_cntx->rb()->SendOk();
    case KEY_EXISTS:
      return cmd_cntx->SendError("Alias already exists");
    case KEY_NOTFOUND:
      return cmd_cntx->SendError(command == "FT.ALIASDEL" ? kNoAliasMsg : kUnknownIndexMsg);
    case INVALID_VALUE:
      return cmd_cntx->SendError("Alias name conflicts with an existing index");
    default:
      return cmd_cntx->SendError("Alias operation failed");
  }
}

void CmdFtAliasAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view alias = parser.Next();
  string_view target = parser.Next();
  if (!CheckIndexAccess({target}, acl::KeyOp::READ_WRITE, cmd_cntx, kUnknownIndexMsg))
    return;
  RunAliasCommand(cmd_cntx, "FT.ALIASADD", alias, ArgSlice{alias, target},
                  [alias, target](auto* indices) { return indices->AddAlias(alias, target); });
}

void CmdFtAliasUpdate(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view alias = parser.Next();
  string_view target = parser.Next();
  bool add = false;  // a restricted caller adds a missing alias, never repoints one made since
  if (!CheckIndexAccess({target}, acl::KeyOp::READ_WRITE, cmd_cntx, kUnknownIndexMsg) ||
      !CheckIndexAccess({alias}, acl::KeyOp::READ_WRITE, cmd_cntx, {}, &add))
    return;
  auto update = add ? &ShardDocIndices::AddAlias : &ShardDocIndices::UpdateAlias;
  RunAliasCommand(cmd_cntx, "FT.ALIASUPDATE", alias, ArgSlice{alias, target},
                  [=](auto* indices) { return (indices->*update)(alias, target); });
}

void CmdFtAliasDel(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view alias = parser.Next();
  if (!CheckIndexAccess({alias}, acl::KeyOp::READ_WRITE, cmd_cntx, kNoAliasMsg))
    return;
  RunAliasCommand(cmd_cntx, "FT.ALIASDEL", alias, ArgSlice{alias},
                  [alias](auto* indices) { return indices->DeleteAlias(alias); });
}

}  // namespace

void CmdFtCreate(CmdArgParser parser, CommandContext* cmd_cntx) {
  WarmupQueryParser();

  auto* builder = cmd_cntx->rb();
  if (cmd_cntx->server_conn_cntx()->conn_state.db_index != 0) {
    return builder->SendError("Cannot create index on db != 0"sv);
  }

  string_view idx_name = parser.Next();

  // Args after the index name, captured before further parsing for the CSS cluster dispatch below.
  ParsedArgs create_args = parser.UnparsedArgs();

  // Parse optional NX (Only create if not exists) parameter for internal usage
  bool is_NX = parser.Check("NX");

  bool is_cross_shard = parser.Check("CSS");

  auto parsed_index = CreateDocIndex(idx_name, &parser);
  if (SendErrorIfOccurred(parsed_index, &parser, cmd_cntx)) {
    return;
  }
  if (!CheckPrefixAccess(parsed_index->prefixes, acl::KeyOp::READ_WRITE, cmd_cntx))
    return;

  // Check if the name is already occupied by an index or alias.
  atomic_uint exists_cnt = 0;
  atomic_bool name_is_alias = false;
  cmd_cntx->tx()->Execute(
      [idx_name, &exists_cnt, &name_is_alias](auto* tx, auto* es) {
        auto* indices = es->search_indices();
        if (indices->GetIndex(idx_name) != nullptr) {
          exists_cnt.fetch_add(1, memory_order_relaxed);
        } else if (indices->ResolveIndex(idx_name) != nullptr) {
          name_is_alias.store(true, memory_order_relaxed);
        }
        return OpStatus::OK;
      },
      false);

  DCHECK(exists_cnt == 0u || exists_cnt == shard_set->size());

  if (name_is_alias.load(memory_order_relaxed)) {
    // NX only skips creation for an existing actual index.
    cmd_cntx->tx()->Conclude();
    return builder->SendError("Index already exists");
  }

  if (exists_cnt.load(memory_order_relaxed) > 0) {
    cmd_cntx->tx()->Conclude();
    return is_NX ? builder->SendOk() : builder->SendError("Index already exists");
  }

  if (absl::GetFlag(FLAGS_cluster_search) && !is_cross_shard && IsClusterEnabled()) {
    std::string args_str = absl::StrJoin(create_args, " ");
    std::string cmd = absl::StrCat("FT.CREATE ", idx_name, " CSS ", args_str);

    // TODO add processing of the reply to make sure index was created successfully on all shards,
    // and prevent simultaneous creation of the same index.
    auto req_future = cluster::Coordinator::Current().DispatchAll(cmd, [](const RESPObj&) {});
    // TODO add error handling
    CHECK(!req_future.Get());
  }

  if (!CreateHnswIndices(idx_name, *parsed_index)) {
    cmd_cntx->tx()->Conclude();
    return builder->SendError("Index already exists");
  }

  auto idx_ptr = make_shared<DocIndex>(std::move(parsed_index).value());
  const bool is_journal = cmd_cntx->server_conn_cntx()->journal_emulated;
  cmd_cntx->tx()->ReviveAutoJournal();
  cmd_cntx->tx()->Execute(
      [idx_name, idx_ptr, is_journal](auto* tx, auto* es) {
        es->search_indices()->InitIndex(tx->GetOpArgs(es), idx_name, idx_ptr, is_journal);
        return OpStatus::OK;
      },
      true);

  builder->SendOk();
}

void CmdFtAlter(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view idx_name = parser.Next();
  parser.ExpectTag("SCHEMA");
  parser.ExpectTag("ADD");
  auto* builder = cmd_cntx->rb();
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);
  if (!CheckIndexAccess({idx_name}, acl::KeyOp::READ_WRITE, cmd_cntx))
    return;

  // First, extract existing index info
  shared_ptr<DocIndex> index_info;
  std::string canonical_name;
  auto idx_cb = [idx_name, &index_info, &canonical_name](auto* tx, EngineShard* es) {
    if (es->shard_id() > 0)  // all shards have the same data, fetch from first
      return OpStatus::OK;

    if (auto* idx = es->search_indices()->ResolveIndex(idx_name); idx != nullptr) {
      index_info = make_shared<DocIndex>(idx->base());
      canonical_name = idx->base().name;
    }
    return OpStatus::OK;
  };
  cmd_cntx->tx()->Execute(idx_cb, false);

  if (!index_info) {
    cmd_cntx->tx()->Conclude();
    return cmd_cntx->SendError(IndexNotFoundMsg(idx_name));
  }

  // Parse the additional attributes into the copied definition: they continue its declaration
  // order, and an alias that already exists fails here, before any shard is touched.
  const uint32_t first_added = index_info->schema.fields.size();
  auto parse_result = ParseSchema(&parser, index_info.get());
  if (SendErrorIfOccurred(parse_result, &parser, cmd_cntx)) {
    cmd_cntx->tx()->Conclude();
    return;
  }
  if (!CreateHnswIndices(canonical_name, *index_info, first_added)) {
    cmd_cntx->tx()->Conclude();
    return cmd_cntx->SendError("Index already exists");
  }

  // The rebuild numbers the documents anew, so the existing HNSW attributes start from empty
  // graphs too. The update below retires the old graphs when it drops the old shard indices.
  for (const auto& [alias, field] : index_info->schema.fields) {
    if (field.number < first_added && field.IsIndexableHnswField()) {
      const auto& vparams = std::get<search::SchemaField::VectorParams>(field.special_params);
      GlobalHnswIndexRegistry::Instance().Create(canonical_name, alias, vparams, index_info->type,
                                                 /*replace=*/true);
    }
  }

  LOG(INFO) << "Altering " << canonical_name << ": "
            << DocIndexInfo{.base_index = *index_info, .hnsw_metadata = {}}.BuildRestoreCommand();

  // Rebuild index
  // TODO: Introduce partial rebuild
  const bool is_journal = cmd_cntx->server_conn_cntx()->journal_emulated;
  auto upd_cb = [canonical_name, index_info, is_journal](Transaction* tx, EngineShard* es) {
    auto* index = es->search_indices()->GetIndex(canonical_name);
    DCHECK(index);
    index->CancelBuilder();

    unique_ptr<ShardDocIndex> old_index = es->search_indices()->ExtractIndex(canonical_name);
    Synonyms synonyms = old_index ? old_index->GetSynonyms() : Synonyms{};
    old_index.reset();
    es->search_indices()->InitIndex(tx->GetOpArgs(es), canonical_name, index_info, is_journal,
                                    std::move(synonyms));
    return OpStatus::OK;
  };
  cmd_cntx->tx()->ReviveAutoJournal();
  cmd_cntx->tx()->Execute(upd_cb, true);

  builder->SendOk();
}

void CmdFtDropIndex(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view idx_name = parser.Next();

  // Parse optional DD (Delete Documents) parameter
  bool delete_docs = parser.Check("DD");
  if (!CheckIndexAccess({idx_name}, acl::KeyOp::READ_WRITE, cmd_cntx))
    return;

  shared_ptr<DocIndex> index_info;
  std::string canonical_name;
  atomic_uint num_deleted{0};

  // Collect dropped indices per shard. We must NOT destroy ShardDocIndex inside the transaction
  // callback because it runs on the shard's FiberQueue, and ~ShardDocIndex -> CancelBuilder ->
  // IndexBuilder::Cancel joins the builder fiber. If the builder's VectorLoop dispatched work
  // to the same FiberQueue (via shard_set->Await), joining from within the FiberQueue deadlocks.
  vector<unique_ptr<ShardDocIndex>> dropped(shard_set->size());

  auto cb = [&](Transaction* t, EngineShard* es) {
    // Resolve the alias on each shard before dropping the canonical index name.
    auto* idx = es->search_indices()->ResolveIndex(idx_name);
    if (!idx)
      return OpStatus::OK;

    const std::string shard_index_name = idx->base().name;
    if (es->shard_id() == 0) {
      index_info = make_shared<DocIndex>(idx->base());
      canonical_name = shard_index_name;
    }

    auto index = es->search_indices()->DropIndex(shard_index_name);
    if (!index)
      return OpStatus::OK;

    num_deleted.fetch_add(1);

    // If DD is set, delete all documents that were in the index
    if (delete_docs) {
      const auto& doc_keys = index->key_index().GetDocKeysMap();

      auto op_args = t->GetOpArgs(es);
      auto& db_slice = op_args.GetDbSlice();

      for (const auto& [key, doc_id] : doc_keys) {
        auto it = db_slice.FindMutable(op_args.db_cntx, key).it;
        if (IsValid(it)) {
          db_slice.DelAtomic(op_args.db_cntx, it.GetInnerIt());
        }
      }
    }

    if (es->journal())
      t->LogJournalOnShard({cmd_cntx->cid()->name(), cmd_cntx->tail_args()});

    // Defer destruction — will be destroyed on the shard thread after the transaction.
    dropped[es->shard_id()] = std::move(index);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(cb, false);

  // Unregister the graphs while the shards are still held, so that this cannot remove the graphs
  // of a new index with the same name.
  if (index_info) {
    for (const auto& [alias, field_info] : index_info->schema.fields) {
      if (field_info.type == search::SchemaField::VECTOR &&
          !(field_info.flags & search::SchemaField::NOINDEX)) {
        if (GlobalHnswIndexRegistry::Instance().Remove(canonical_name, alias)) {
          num_deleted.fetch_add(1);
        }
      }
    }
  }
  cmd_cntx->tx()->Conclude();

  // Destroy indices on their shard threads outside the FiberQueue.
  // ~ShardDocIndex calls CancelBuilder which joins the builder fiber. We must not run this
  // on the FiberQueue because the builder's VectorLoop may have work queued on the same
  // FiberQueue — joining from within the FiberQueue consumer would deadlock.
  shard_set->RunBlockingInParallel(
      [&dropped](EngineShard* es) { dropped[es->shard_id()].reset(); });

  if (num_deleted == 0u)
    return cmd_cntx->SendError(IndexNotFoundMsg(idx_name));
  return cmd_cntx->rb()->SendOk();
}

// An FT.INFO attribute parameter keeps its type: text, integer or double.
using InfoParam = pair<string_view, variant<string_view, int64_t, double>>;

void SendInfoParams(absl::Span<const InfoParam> params, RedisReplyBuilder* rb) {
  Overloaded send_value{[rb](string_view s) { rb->SendBulkString(s); },
                        [rb](int64_t i) { rb->SendLong(i); },
                        [rb](double d) { rb->SendDouble(d); }};
  for (const auto& [key, value] : params) {
    rb->SendBulkString(key);
    visit(send_value, value);
  }
}

void SendAttributeResp2(absl::Span<const InfoParam> params, absl::Span<const string_view> flags,
                        RedisReplyBuilder* rb) {
  rb->StartArray(params.size() * 2 + flags.size());
  SendInfoParams(params, rb);
  for (string_view flag : flags)
    rb->SendBulkString(flag);
}

// RESP3 makes the attribute a map and lists its flags under one key.
void SendAttributeResp3(absl::Span<const InfoParam> params, absl::Span<const string_view> flags,
                        RedisReplyBuilder* rb) {
  rb->StartCollection(params.size() + 1, CollectionType::MAP);
  SendInfoParams(params, rb);
  rb->SendBulkString("flags");
  rb->SendSimpleStrArr(flags);
}

void SendAttributeResp(absl::Span<const InfoParam> params, absl::Span<const string_view> flags,
                       RedisReplyBuilder* rb) {
  auto* reply = rb->IsResp3() ? &SendAttributeResp3 : &SendAttributeResp2;
  reply(params, flags, rb);
}

void CmdFtInfo(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view idx_name = parser.Next();

  vector<DocIndexInfo> infos(shard_set->size());

  cmd_cntx->tx()->ScheduleSingleHop([&](Transaction* t, EngineShard* es) {
    auto* index = es->search_indices()->ResolveIndex(idx_name);
    if (index != nullptr)
      infos[es->shard_id()] = index->GetInfo();
    return OpStatus::OK;
  });

  // Count how many shards didn't find the index by checking empty entries.
  size_t num_notfound = rng::count_if(
      infos, [](const DocIndexInfo& info) { return info.base_index.schema.fields.empty(); });

  DCHECK(num_notfound == 0u || num_notfound == shard_set->size());
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (num_notfound > 0u)
    return rb->SendError(IndexNotFoundMsg(idx_name));
  for (const auto& info : infos)  // a hop may read each shard at another moment
    if (!CheckPrefixAccess(info.base_index.prefixes, acl::KeyOp::READ, cmd_cntx))
      return;

  DCHECK(infos.front().base_index.schema.fields.size() ==
         infos.back().base_index.schema.fields.size());

  bool indexing = false;
  double percent_indexed = 1.0;
  size_t total_num_docs = 0;
  for (const auto& info : infos) {
    total_num_docs += info.num_docs;
    indexing |= info.indexing;
    percent_indexed = std::min(percent_indexed, info.percent_indexed);
  }
  // At most 4 decimals, rounded down so it stays below 1 until the build ends
  percent_indexed = std::floor(percent_indexed * 10'000) / 10'000;

  const auto& info = infos.front();
  const auto& schema = info.base_index.schema;

  bool has_custom_stopwords = info.base_index.options.custom_stopwords;
  SinkReplyBuilder::ReplyAggregator agg{rb};
  rb->StartCollection(has_custom_stopwords ? 8 : 7, CollectionType::MAP);

  rb->SendSimpleString("index_name");
  rb->SendBulkString(info.base_index.name);

  rb->SendSimpleString("index_definition");
  {
    const bool has_lang = schema.default_language != "english";
    const bool has_lang_field = !schema.language_field.empty();
    rb->StartCollection(3 + has_lang + has_lang_field, CollectionType::MAP);
    rb->SendSimpleString("key_type");
    rb->SendSimpleString(info.base_index.type == DocIndex::JSON ? "JSON" : "HASH");
    rb->SendSimpleString("prefixes");
    rb->StartArray(info.base_index.prefixes.size());
    for (const auto& prefix : info.base_index.prefixes) {
      rb->SendBulkString(prefix);
    }
    if (has_lang) {
      rb->SendSimpleString("default_language");
      rb->SendSimpleString(schema.default_language);
    }
    if (has_lang_field) {
      rb->SendSimpleString("language_field");
      rb->SendBulkString(schema.language_field);
    }
    rb->SendSimpleString("default_score");
    rb->SendLong(1);
  }

  rb->SendSimpleString("index_options");
  {
    std::vector<std::string_view> opts;
    if (info.base_index.options.no_offsets)
      opts.emplace_back("NOOFFSETS");
    rb->StartArray(opts.size());
    for (auto opt : opts)
      rb->SendSimpleString(opt);
  }

  const bool on_json = info.base_index.type == DocIndex::JSON;
  rb->SendSimpleString("attributes");
  rb->StartArray(schema.fields.size());
  for (const auto& [alias, field_ptr] : schema.Ordered()) {
    const auto& field_info = *field_ptr;
    vector<InfoParam> params = {{"identifier", field_info.identifier},
                                {"attribute", alias},
                                {"type", SearchFieldTypeToString(field_info.type)}};
    vector<string_view> flags;

    if (field_info.type == search::SchemaField::VECTOR) {
      auto& vparams = std::get<search::SchemaField::VectorParams>(field_info.special_params);
      params.emplace_back("algorithm", vparams.use_hnsw ? "HNSW"sv : "FLAT"sv);
      params.emplace_back("data_type", search::VectorDataTypeToString(vparams.data_type));
      params.emplace_back("dim", static_cast<int64_t>(vparams.dim));
      params.emplace_back("distance_metric", search::VectorSimilarityToString(vparams.sim));
      params.emplace_back("initial_cap", static_cast<int64_t>(vparams.capacity));
      if (vparams.use_hnsw) {
        params.emplace_back("M", static_cast<int64_t>(vparams.hnsw_m));
        params.emplace_back("ef_construction", static_cast<int64_t>(vparams.hnsw_ef_construction));
        params.emplace_back("ef_runtime", static_cast<int64_t>(vparams.hnsw_ef_runtime));
        params.emplace_back("epsilon", vparams.hnsw_epsilon);
      }
    } else if (field_info.type == search::SchemaField::TAG) {
      auto& tparams = std::get<search::SchemaField::TagParams>(field_info.special_params);
      params.emplace_back("SEPARATOR",
                          tparams.separator ? string_view{&*tparams.separator, 1} : ""sv);
      if (tparams.case_sensitive)
        flags.emplace_back("CASESENSITIVE");
    } else if (field_info.type == search::SchemaField::TEXT) {
      auto& tparams = std::get<search::SchemaField::TextParams>(field_info.special_params);
      params.emplace_back("WEIGHT", tparams.weight);
    } else if (field_info.type == search::SchemaField::NUMERIC) {
      auto& numeric_params =
          std::get<search::SchemaField::NumericParams>(field_info.special_params);
      params.emplace_back("blocksize", static_cast<int64_t>(numeric_params.block_size));
    }

    // Flags in the reference order, with UNF where the reference shows it.
    const auto* text_params =
        std::get_if<search::SchemaField::TextParams>(&field_info.special_params);
    const auto* tag_params =
        std::get_if<search::SchemaField::TagParams>(&field_info.special_params);
    if (field_info.flags & search::SchemaField::SORTABLE) {
      flags.emplace_back("SORTABLE"sv);
      if ((field_info.flags & search::SchemaField::UNF) ||
          field_info.type == search::SchemaField::NUMERIC ||
          (tag_params && tag_params->case_sensitive) || on_json)
        flags.emplace_back("UNF"sv);
    }
    if (text_params && text_params->no_stem)
      flags.emplace_back("NOSTEM"sv);
    if (field_info.flags & search::SchemaField::NOINDEX)
      flags.emplace_back("NOINDEX"sv);
    if ((text_params && text_params->with_suffixtrie) ||
        (tag_params && tag_params->with_suffixtrie))
      flags.emplace_back("WITHSUFFIXTRIE"sv);
    if (field_info.flags & search::SchemaField::INDEXEMPTY)
      flags.emplace_back("INDEXEMPTY"sv);
    if (field_info.flags & search::SchemaField::INDEXMISSING)
      flags.emplace_back("INDEXMISSING"sv);

    SendAttributeResp(params, flags, rb);
  }

  rb->SendSimpleString("num_docs");
  rb->SendLong(total_num_docs);

  if (has_custom_stopwords) {
    const auto& stopwords = info.base_index.options.stopwords;
    rb->SendSimpleString("stopwords_list");
    rb->StartArray(stopwords.size());
    for (const auto& sw : stopwords) {
      rb->SendBulkString(sw);
    }
  }

  rb->SendSimpleString("indexing");
  rb->SendLong(indexing ? 1 : 0);

  rb->SendSimpleString("percent_indexed");
  rb->SendDouble(percent_indexed);
}

void CmdFtList(CmdArgParser /*parser*/, CommandContext* cmd_cntx) {
  atomic_int first{0};
  vector<string> names;

  cmd_cntx->tx()->ScheduleSingleHop([&](Transaction* t, EngineShard* es) {
    // Using `first` to assign `names` only once without a race
    if (first.fetch_add(1) == 0)
      names = es->search_indices()->GetIndexNames();
    return OpStatus::OK;
  });
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  rb->SendBulkStrArr(names, CollectionType::SET);
}

static vector<SearchResult> FtSearchCSS(std::string_view idx, std::string_view query,
                                        std::string_view args_str, const SearchParams& params) {
  vector<SearchResult> results;
  const bool sorted = params.sort_option.has_value();
  const std::string_view with_sortkeys = sorted && !params.with_sortkeys ? " WITHSORTKEYS"sv : ""sv;
  std::string cmd = absl::StrCat("FT.SEARCH ", idx, " ", query, " CSS ", args_str, with_sortkeys);

  util::fb2::Mutex mu_;
  auto req_future = cluster::Coordinator::Current().DispatchAll(cmd, [&](const RESPObj& resp_obj) {
    RESPIterator it{resp_obj};
    const auto size = it.Next<uint64_t>();

    std::lock_guard lock{mu_};
    auto& res = results.emplace_back();
    results.back().total_hits = size;

    while (it.HasNext()) {
      auto& search_doc = res.docs.emplace_back();
      search_doc.key = it.Next<std::string>();
      if (sorted) {
        auto sort_score = it.Next<std::string_view>();

        // TODO: a nil sort key (document without the sort value) arrives as "NIL" and stops this
        // node's reply here; decode it as monostate and keep reading when cluster search resumes.
        if (sort_score.empty() || (sort_score[0] != '#' && sort_score[0] != '$')) {
          it.SetError();
          break;
        }
        if (sort_score[0] == '#') {  // It's a double
          double sort_res = 0;
          if (ParseDouble(sort_score.substr(1), &sort_res)) {
            search_doc.sort_score = sort_res;
          } else {
            it.SetError();
            break;
          }
        } else {  // It's a string
          search_doc.sort_score = std::string(sort_score.substr(1));
        }
      }

      for (auto arr_fields = it.Next<RESPIterator>(); arr_fields.HasNext();) {
        auto [key, value] = arr_fields.Next<std::string, std::string>();
        search_doc.values.emplace(std::move(key), std::move(value));
      }
    }
    if (it.HasError()) {
      LOG(ERROR) << "FT.SEARCH CSS reply parsing error: " << resp_obj;
    }
  });
  // TODO add error handling
  CHECK(!req_future.Get());
  return results;
}

void CmdFtSearch(CmdArgParser parser, CommandContext* cmd_cntx) {
  ConcludeGuard conclude_guard{cmd_cntx};
  string_view index_name = parser.Next();
  string_view query_str = parser.Next();

  // Args after index name and query, captured before further parsing for the CSS dispatch below.
  ParsedArgs search_args = parser.UnparsedArgs();

  bool is_cross_shard = parser.Check("CSS");
  const bool should_fan_out =
      absl::GetFlag(FLAGS_cluster_search) && !is_cross_shard && IsClusterEnabled();

  auto* builder = cmd_cntx->rb();
  auto params = ParseSearchParams(&parser);
  if (SendErrorIfOccurred(params, &parser, cmd_cntx))
    return;

  if (!CheckQueryLength(query_str, "Query", builder))
    return;

  if (should_fan_out && (params->with_scores || params->scorer)) {
    return builder->SendError("WITHSCORES/SCORER is not yet supported in cluster search mode");
  }

  search::SearchAlgorithm search_algo;
  if (!search_algo.Init(query_str, &params->query_params, &params->optional_filters))
    return builder->SendError("Query syntax error");

  // Enable scorer: explicit SCORER param, or default BM25STD when WITHSCORES is set
  if (params->scorer)
    search_algo.SetScorer(*params->scorer);
  else if (params->with_scores)
    search_algo.SetScorer(search::ScorerSpec{});

  const std::string resolved_name = ResolveIndexName(index_name);
  if (!CheckIndexAccess({resolved_name}, acl::KeyOp::READ, cmd_cntx))
    return;

  auto [knn_node, knn] = TryPopHnswKnnNode(search_algo, resolved_name);

  // HNSW range (mutually exclusive with KNN): bare -> RangeQuery directly; AND-ed with a filter
  // -> pre-filter then intersect; OR/NOT -> no execution path.
  const search::AstVectorRangeNode* hnsw_range = nullptr;
  search::AstExpr hnsw_range_holder;
  const search::AstVectorRangeNode* hnsw_range_prefilter = nullptr;
  if (!knn) {
    auto ranges = search_algo.CollectVectorRangeNodes();
    const bool has_hnsw_range = rng::any_of(ranges, [&](const search::AstVectorRangeNode* r) {
      return GlobalHnswIndexRegistry::Instance().Exist(resolved_name, r->field);
    });
    if (ranges.size() > 1 && has_hnsw_range) {
      return builder->SendError(
          "Combining multiple VECTOR_RANGE clauses with an HNSW index is not supported");
    }
    if (has_hnsw_range) {
      const auto* vr = ranges.front();
      if (search_algo.IsBareVectorRange()) {
        hnsw_range = vr;
      } else if (search_algo.IsAndedVectorRange()) {
        hnsw_range_holder = search_algo.ExtractVectorRangeAsPrefilter();
        hnsw_range_prefilter = hnsw_range_holder->As<search::AstVectorRangeNode>();
      } else {
        return builder->SendError(
            "Combining VECTOR_RANGE with OR/NOT is not supported on HNSW indexes");
      }
    }
  }
  const bool hnsw_range_has_prefilter = hnsw_range_prefilter != nullptr;

  // Because our coordinator thread may not have a shard, we can't check ahead if the index exists.
  atomic index_not_found{false};
  vector<SearchResult> docs(shard_set->size());
  vector<SearchIdResult> knn_prefilter_docs(shard_set->size());

  const bool knn_has_prefilter = knn && knn->HasPreFilter();
  bool empty_prefilter_result = true;

  // Phase 1 collects per-shard counts; phase 2 scores with the global aggregate.
  // Skipped for bare KNN/HNSW range and single-shard; the prefilter search still scores its filter.
  const bool scoring_active =
      (params->scorer || params->with_scores) && (!knn || knn_has_prefilter) && !hnsw_range;
  const bool needs_global_stats = scoring_active && shard_set->size() > 1;
  search::GlobalScoringStats global_scoring_stats;
  const search::GlobalScoringStats* global_stats_ptr = nullptr;

  if (needs_global_stats) {
    std::vector<search::ShardScoringStats> shard_stats(shard_set->size());
    cmd_cntx->tx()->Execute(
        [&](Transaction* t, EngineShard* es) {
          if (auto* index = es->search_indices()->GetIndex(resolved_name); index)
            shard_stats[es->shard_id()] = index->CollectScoringStats(&search_algo);
          else
            index_not_found.store(true, memory_order_relaxed);
          return OpStatus::OK;
        },
        false);

    if (index_not_found.load(memory_order_relaxed)) {
      return cmd_cntx->SendError(IndexNotFoundMsg(index_name));
    }

    for (auto& s : shard_stats)
      global_scoring_stats.Merge(s);
    global_stats_ptr = &global_scoring_stats;
  }

  // If the query does not contain knn component, or it is a hybrid query.
  // HNSW vector range has no prefilter, so skip per-shard search entirely.
  if ((!knn || knn_has_prefilter) && !hnsw_range) {
    auto search_cb = [&](Transaction* t, EngineShard* es) {
      if (auto* index = es->search_indices()->GetIndex(resolved_name); index) {
        if (knn_has_prefilter) {
          knn_prefilter_docs[es->shard_id()] =
              index->SearchIds(t->GetOpArgs(es), *params, &search_algo, global_stats_ptr);
        } else {
          docs[es->shard_id()] = index->Search(t->GetOpArgs(es), *params, &search_algo,
                                               hnsw_range_has_prefilter, global_stats_ptr);
        }
      } else {
        index_not_found.store(true, memory_order_relaxed);
      }
      return OpStatus::OK;
    };
    cmd_cntx->tx()->Execute(std::move(search_cb), /*conclude=*/!knn_has_prefilter);

    if (index_not_found.load(memory_order_relaxed)) {
      return cmd_cntx->SendError(IndexNotFoundMsg(index_name));
    }

    if (knn_has_prefilter) {
      for (const auto& res : knn_prefilter_docs) {
        empty_prefilter_result &= res.ids.empty();
        if (res.error) {
          return cmd_cntx->SendError(*res.error);
        }
      }
      if (empty_prefilter_result)
        cmd_cntx->tx()->Conclude();  // no load hop follows
    } else {
      for (const auto& res : docs) {
        empty_prefilter_result &= res.docs.empty();
        if (res.error)
          return cmd_cntx->SendError(*res.error);
      }
    }
  }

  if (knn_node && (!knn_has_prefilter || !empty_prefilter_result)) {
    auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(resolved_name, knn->field);
    if (!hnsw_index) {
      return builder->SendError(string{index_name} + ": no such global hnsw index");
    }
    if (auto err = ValidateHnswKnnBlob(knn, *hnsw_index)) {
      return builder->SendError(*err);
    }
    const HnswSearchOptions hnsw_options{.index_name = resolved_name,
                                         .score_sort = search_algo.GetKnnScoreSortOption(),
                                         .params = *params};
    auto result =
        knn_has_prefilter
            ? SearchGlobalHnswIndex(knn, hnsw_index, hnsw_options, knn_prefilter_docs, *cmd_cntx)
            : SearchGlobalHnswIndex(knn, hnsw_index, hnsw_options, *cmd_cntx, shard_set->size());
    if (!result)
      return cmd_cntx->SendError(HnswLoadErrorReply(result.error(), index_name));
    docs = std::move(*result);
  }

  auto knn_sort_option = search_algo.GetKnnScoreSortOption();

  if (hnsw_range) {
    auto hnsw_index = GetValidatedHnswRangeIndex(resolved_name, index_name, hnsw_range, builder);
    if (!hnsw_index)
      return;
    if (!hnsw_range->score_alias.empty())
      knn_sort_option =
          search::KnnScoreSortOption{hnsw_range->score_alias, std::numeric_limits<size_t>::max()};
    const HnswSearchOptions hnsw_options{
        .index_name = resolved_name, .score_sort = knn_sort_option, .params = *params};
    auto result = SearchGlobalHnswIndexRange(hnsw_range, hnsw_index, hnsw_options, *cmd_cntx);
    if (!result)
      return cmd_cntx->SendError(HnswLoadErrorReply(result.error(), index_name));
    docs = std::move(*result);
  }

  // `docs` holds the pre-filter matches from the per-shard search above; intersect RangeQuery
  // with them. Empty pre-filter -> empty result, so `docs` is left as-is.
  if (hnsw_range_prefilter && !empty_prefilter_result) {
    auto hnsw_index =
        GetValidatedHnswRangeIndex(resolved_name, index_name, hnsw_range_prefilter, builder);
    if (!hnsw_index)
      return;
    if (!hnsw_range_prefilter->score_alias.empty())
      knn_sort_option = search::KnnScoreSortOption{hnsw_range_prefilter->score_alias,
                                                   std::numeric_limits<size_t>::max()};
    docs = SearchGlobalHnswIndexRangePrefiltered(hnsw_range_prefilter, hnsw_index, docs);
  }

  // FLAT VECTOR_RANGE alias: HNSW is handled above. For FLAT, the per-shard Search()
  // populates SerializedSearchDoc::knn_score but doesn't expose the alias name.
  // If the user is sorting by the alias, route through knn_sort_option to get distance
  // ordering; otherwise expose the alias without forcing a global reorder.
  std::string_view inject_score_alias;
  if (!knn && !hnsw_range && !knn_sort_option) {
    if (auto* vr = search_algo.GetVectorRangeNode(); vr && !vr->score_alias.empty()) {
      search::KnnScoreSortOption opt{vr->score_alias, std::numeric_limits<size_t>::max()};
      if (params->sort_option && params->sort_option->IsSame(opt)) {
        knn_sort_option = opt;
      } else {
        inject_score_alias = vr->score_alias;
      }
    }
  }

  if (should_fan_out) {
    std::string args_str = absl::StrJoin(search_args, " ");
    auto css_docs = FtSearchCSS(resolved_name, query_str, args_str, *params);
    // TODO add merging of CSS results with local results (SORT, LIMIT, etc)
    docs.insert(docs.end(), std::make_move_iterator(css_docs.begin()),
                std::make_move_iterator(css_docs.end()));
  }

  SearchReply(*params, knn_sort_option, inject_score_alias, absl::MakeSpan(docs), builder,
              is_cross_shard);
}

void CmdFtProfileHybrid(string_view index_name, CmdArgParser* parser, CommandContext* cmd_cntx,
                        bool limited) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  auto params = ParseHybridParams(parser);
  if (SendErrorIfOccurred(params, parser, cmd_cntx))
    return;

  HybridExecResult exec;
  if (!RunHybridSearch(index_name, &*params, cmd_cntx, /*enable_profile=*/true, &exec))
    return;

  SinkReplyBuilder::ReplyAggregator agg{rb};
  rb->StartArray(2);
  HybridReply(*params, exec.vsim_metric, exec.total_took, exec.doc_map, rb);

  const size_t shard_count = exec.text_shard_results.size();
  rb->StartArray(shard_count + 1);

  rb->StartCollection(4, CollectionType::MAP);
  rb->SendBulkString("took");
  rb->SendLong(absl::ToInt64Microseconds(exec.total_took));
  rb->SendBulkString("hits");
  rb->SendLong(static_cast<long>(exec.doc_map.size()));
  rb->SendBulkString("phases");
  rb->StartCollection(3, CollectionType::MAP);
  rb->SendBulkString("text_search");
  rb->SendLong(absl::ToInt64Microseconds(exec.text_phase_took));
  rb->SendBulkString("knn_search");
  rb->SendLong(absl::ToInt64Microseconds(exec.knn_phase_took));
  rb->SendBulkString("combine");
  rb->SendLong(absl::ToInt64Microseconds(exec.combine_phase_took));
  rb->SendBulkString("serialized");
  rb->SendLong(static_cast<long>(exec.doc_map.size()));

  // Per-shard `took` is total wall time (text + knn) spent in shard callback.
  for (size_t shard_id = 0; shard_id < shard_count; shard_id++) {
    rb->StartCollection(2, CollectionType::MAP);
    rb->SendBulkString("took");
    rb->SendLong(absl::ToInt64Microseconds(exec.shard_total_durations[shard_id]));
    rb->SendBulkString("tree");
    RenderShardProfileTree(rb, exec.text_shard_results[shard_id], limited);
  }
}

void SendFtProfileSearchResponse(const SearchParams& params,
                                 std::optional<search::KnnScoreSortOption> knn_sort_option,
                                 std::string_view inject_score_alias,
                                 absl::Span<SearchResult> search_results,
                                 absl::Span<SearchResult> profile_results,
                                 absl::Span<const absl::Duration> shard_durations,
                                 absl::Duration took, RedisReplyBuilder* rb, bool limited) {
  // A shard error is reported the same way FT.SEARCH reports it, not as an empty result.
  for (const auto& result : search_results) {
    if (result.error) {
      return rb->SendError(*result.error);
    }
  }

  size_t total_docs = 0;
  size_t total_serialized = 0;
  for (const auto& result : search_results) {
    total_docs += result.total_hits;
    total_serialized += result.docs.size();
  }

  // First element -> Result of the search command
  // Second element -> Profile information
  SinkReplyBuilder::ReplyAggregator agg{rb};
  if (rb->IsResp3()) {
    // RESP3 names both parts.
    rb->StartCollection(2, CollectionType::MAP);
    rb->SendSimpleString("Results");
    SearchReply(params, knn_sort_option, inject_score_alias, search_results, rb, false);
    rb->SendSimpleString("Profile");
  } else {
    rb->StartArray(2);
    SearchReply(params, knn_sort_option, inject_score_alias, search_results, rb, false);
  }

  // Profile information
  rb->StartArray(profile_results.size() + 1);

  // General stats
  rb->StartCollection(3, CollectionType::MAP);
  rb->SendBulkString("took");
  rb->SendLong(absl::ToInt64Microseconds(took));
  rb->SendBulkString("hits");
  rb->SendLong(static_cast<long>(total_docs));
  rb->SendBulkString("serialized");
  rb->SendLong(static_cast<long>(total_serialized));

  // Per-shard stats
  for (size_t shard_id = 0; shard_id < profile_results.size(); shard_id++) {
    rb->StartCollection(2, CollectionType::MAP);
    rb->SendBulkString("took");
    rb->SendLong(absl::ToInt64Microseconds(shard_durations[shard_id]));
    rb->SendBulkString("tree");
    RenderShardProfileTree(rb, profile_results[shard_id], limited);
  }
}

void CmdFtProfile(CmdArgParser parser, CommandContext* cmd_cntx) {
  ConcludeGuard conclude_guard{cmd_cntx};
  string_view index_name = parser.Next();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  const bool is_hybrid = parser.Check("HYBRID");
  if (!is_hybrid && !parser.Check("SEARCH") && !parser.Check("AGGREGATE")) {
    return rb->SendError("no `SEARCH`, `AGGREGATE` or `HYBRID` provided");
  }

  // LIMITED collapses each event's `children` array into the count of immediate children.
  const bool limited = parser.Check("LIMITED");

  if (is_hybrid) {
    parser.ExpectTag("QUERY");
    CmdFtProfileHybrid(index_name, &parser, cmd_cntx, limited);
    return;
  }

  parser.ExpectTag("QUERY");

  string_view query_str = parser.Next();

  auto params = ParseSearchParams(&parser);
  if (SendErrorIfOccurred(params, &parser, cmd_cntx))
    return;

  if (!CheckQueryLength(query_str, "Query", cmd_cntx->rb()))
    return;

  search::SearchAlgorithm search_algo;
  if (!search_algo.Init(query_str, &params->query_params, &params->optional_filters))
    return cmd_cntx->SendError("query syntax error");

  // Enable scorer: explicit SCORER param, or default BM25STD when WITHSCORES is set
  if (params->scorer)
    search_algo.SetScorer(*params->scorer);
  else if (params->with_scores)
    search_algo.SetScorer(search::ScorerSpec{});

  search_algo.EnableProfiling();

  absl::Time start = absl::Now();
  const size_t shards_count = shard_set->size();

  const std::string resolved_name = ResolveIndexName(index_name);
  if (!CheckIndexAccess({resolved_name}, acl::KeyOp::READ, cmd_cntx))
    return;

  auto [profile_knn_node, profile_knn] = TryPopHnswKnnNode(search_algo, resolved_name);
  if (profile_knn) {
    auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(resolved_name, profile_knn->field);
    if (!hnsw_index)
      return rb->SendError(string{index_name} + ": no such global hnsw index");
    if (auto err = ValidateHnswKnnBlob(profile_knn, *hnsw_index))
      return rb->SendError(*err);

    std::vector<SearchResult> search_results(shards_count);
    std::vector<SearchResult> profile_search_results(shards_count);
    std::vector<absl::Duration> profile_results(shards_count);
    const HnswSearchOptions hnsw_options{.index_name = resolved_name,
                                         .score_sort = search_algo.GetKnnScoreSortOption(),
                                         .params = *params};

    const bool knn_has_prefilter = profile_knn->HasPreFilter();
    const bool needs_global_stats =
        knn_has_prefilter && (params->scorer || params->with_scores) && shards_count > 1;
    search::GlobalScoringStats global_scoring_stats;
    const search::GlobalScoringStats* global_stats_ptr = nullptr;

    if (needs_global_stats) {
      if (!CollectGlobalScoringStats(resolved_name, search_algo, cmd_cntx->tx(), shards_count,
                                     global_scoring_stats)) {
        return rb->SendError(IndexNotFoundMsg(index_name));
      }
      global_stats_ptr = &global_scoring_stats;
    }

    if (knn_has_prefilter) {
      std::atomic index_not_found{false};
      std::vector<SearchIdResult> knn_prefilter_docs(shards_count);

      cmd_cntx->tx()->Execute(
          [&](Transaction* t, EngineShard* es) {
            auto* index = es->search_indices()->GetIndex(resolved_name);
            if (!index) {
              index_not_found.store(true, memory_order_relaxed);
              return OpStatus::OK;
            }

            const ShardId shard_id = es->shard_id();
            auto shard_start = absl::Now();
            knn_prefilter_docs[shard_id] =
                index->SearchIds(t->GetOpArgs(es), *params, &search_algo, global_stats_ptr);
            profile_results[shard_id] = absl::Now() - shard_start;
            return OpStatus::OK;
          },
          false);

      if (index_not_found.load(memory_order_relaxed)) {
        return rb->SendError(IndexNotFoundMsg(index_name));
      }

      bool empty_prefilter_result = true;
      for (size_t shard_id = 0; shard_id < knn_prefilter_docs.size(); shard_id++) {
        auto& res = knn_prefilter_docs[shard_id];
        empty_prefilter_result &= res.ids.empty();
        if (res.error) {
          return cmd_cntx->SendError(*res.error);
        }
        profile_search_results[shard_id].total_hits = res.total_hits;
        profile_search_results[shard_id].profile = std::move(res.profile);
      }

      if (empty_prefilter_result) {
        cmd_cntx->tx()->Conclude();  // no load hop follows
      } else {
        auto result = SearchGlobalHnswIndex(profile_knn, hnsw_index, hnsw_options,
                                            knn_prefilter_docs, *cmd_cntx);
        if (!result)
          return cmd_cntx->SendError(HnswLoadErrorReply(result.error(), index_name));
        search_results = std::move(*result);
      }
    } else {
      auto result =
          SearchGlobalHnswIndex(profile_knn, hnsw_index, hnsw_options, *cmd_cntx, shards_count);
      if (!result)
        return cmd_cntx->SendError(HnswLoadErrorReply(result.error(), index_name));
      search_results = std::move(*result);
      profile_search_results.clear();
      profile_results.clear();
    }

    auto took = absl::Now() - start;
    SendFtProfileSearchResponse(
        *params, search_algo.GetKnnScoreSortOption(), {}, absl::MakeSpan(search_results),
        absl::MakeSpan(profile_search_results), absl::MakeSpan(profile_results), took, rb, limited);
    return;
  }

  const search::AstVectorRangeNode* hnsw_range = nullptr;
  search::AstExpr hnsw_range_holder;
  const search::AstVectorRangeNode* hnsw_range_prefilter = nullptr;
  auto ranges = search_algo.CollectVectorRangeNodes();
  if (ranges.size() > 1 && rng::any_of(ranges, [&](const search::AstVectorRangeNode* r) {
        return GlobalHnswIndexRegistry::Instance().Exist(resolved_name, r->field);
      })) {
    return rb->SendError(
        "Combining multiple VECTOR_RANGE clauses with an HNSW index is not "
        "supported");
  }
  if (auto* vr = search_algo.GetVectorRangeNode(); vr != nullptr) {
    if (GlobalHnswIndexRegistry::Instance().Exist(resolved_name, vr->field)) {
      if (search_algo.IsBareVectorRange()) {
        hnsw_range = vr;
      } else if (search_algo.IsAndedVectorRange()) {
        hnsw_range_holder = search_algo.ExtractVectorRangeAsPrefilter();
        hnsw_range_prefilter = hnsw_range_holder->As<search::AstVectorRangeNode>();
      } else {
        return rb->SendError("Combining VECTOR_RANGE with OR/NOT is not supported on HNSW indexes");
      }
    }
  }

  std::optional<search::KnnScoreSortOption> hnsw_range_sort_option;
  if (hnsw_range || hnsw_range_prefilter) {
    const auto* range_node = hnsw_range ? hnsw_range : hnsw_range_prefilter;
    if (!range_node->score_alias.empty())
      hnsw_range_sort_option =
          search::KnnScoreSortOption{range_node->score_alias, std::numeric_limits<size_t>::max()};
  }

  if (hnsw_range) {
    auto hnsw_index = GetValidatedHnswRangeIndex(resolved_name, index_name, hnsw_range, rb);
    if (!hnsw_index)
      return;

    const HnswSearchOptions hnsw_options{
        .index_name = resolved_name, .score_sort = hnsw_range_sort_option, .params = *params};
    auto result = SearchGlobalHnswIndexRange(hnsw_range, hnsw_index, hnsw_options, *cmd_cntx);
    if (!result)
      return cmd_cntx->SendError(HnswLoadErrorReply(result.error(), index_name));
    auto search_results = std::move(*result);
    std::vector<SearchResult> profile_search_results;
    std::vector<absl::Duration> profile_results;
    auto took = absl::Now() - start;
    SendFtProfileSearchResponse(*params, hnsw_range_sort_option, {}, absl::MakeSpan(search_results),
                                absl::MakeSpan(profile_search_results),
                                absl::MakeSpan(profile_results), took, rb, limited);
    return;
  }

  if (hnsw_range_prefilter) {
    std::atomic index_not_found{false};
    std::vector<SearchResult> prefilter_results(shards_count);
    std::vector<absl::Duration> profile_results(shards_count);

    const bool needs_global_stats = (params->scorer || params->with_scores) && shards_count > 1;
    search::GlobalScoringStats global_scoring_stats;
    const search::GlobalScoringStats* global_stats_ptr = nullptr;
    if (needs_global_stats) {
      if (!CollectGlobalScoringStats(resolved_name, search_algo, cmd_cntx->tx(), shards_count,
                                     global_scoring_stats)) {
        return rb->SendError(IndexNotFoundMsg(index_name));
      }
      global_stats_ptr = &global_scoring_stats;
    }

    cmd_cntx->tx()->Execute(
        [&](Transaction* t, EngineShard* es) {
          auto* index = es->search_indices()->GetIndex(resolved_name);
          if (!index) {
            index_not_found.store(true, memory_order_relaxed);
            return OpStatus::OK;
          }
          const ShardId shard_id = es->shard_id();
          auto shard_start = absl::Now();
          prefilter_results[shard_id] = index->Search(t->GetOpArgs(es), *params, &search_algo,
                                                      /*is_knn_prefilter=*/true, global_stats_ptr);
          profile_results[shard_id] = absl::Now() - shard_start;
          return OpStatus::OK;
        },
        true);

    if (index_not_found.load(memory_order_relaxed))
      return rb->SendError(IndexNotFoundMsg(index_name));

    bool result_is_empty = true;
    for (const auto& res : prefilter_results) {
      result_is_empty &= res.docs.empty();
      if (res.error)
        return cmd_cntx->SendError(*res.error);
    }

    std::vector<SearchResult> search_results;
    if (result_is_empty) {
      search_results = prefilter_results;
    } else {
      auto hnsw_index =
          GetValidatedHnswRangeIndex(resolved_name, index_name, hnsw_range_prefilter, rb);
      if (!hnsw_index)
        return;
      search_results = SearchGlobalHnswIndexRangePrefiltered(hnsw_range_prefilter, hnsw_index,
                                                             prefilter_results);
    }

    auto took = absl::Now() - start;
    SendFtProfileSearchResponse(*params, hnsw_range_sort_option, {}, absl::MakeSpan(search_results),
                                absl::MakeSpan(prefilter_results), absl::MakeSpan(profile_results),
                                took, rb, limited);
    return;
  }

  // Because our coordinator thread may not have a shard, we can't check ahead if the index exists.
  std::atomic index_not_found{false};
  std::vector<SearchResult> search_results(shards_count);
  std::vector<absl::Duration> profile_results(shards_count);

  const bool needs_global_stats = (params->scorer || params->with_scores) && shards_count > 1;
  search::GlobalScoringStats global_scoring_stats;
  const search::GlobalScoringStats* global_stats_ptr = nullptr;
  if (needs_global_stats) {
    if (!CollectGlobalScoringStats(resolved_name, search_algo, cmd_cntx->tx(), shards_count,
                                   global_scoring_stats)) {
      return rb->SendError(IndexNotFoundMsg(index_name));
    }
    global_stats_ptr = &global_scoring_stats;
  }

  auto search_cb = [&](Transaction* t, EngineShard* es) {
    auto* index = es->search_indices()->GetIndex(resolved_name);
    if (!index) {
      index_not_found.store(true, memory_order_relaxed);
      return OpStatus::OK;
    }

    const ShardId shard_id = es->shard_id();

    auto shard_start = absl::Now();
    search_results[shard_id] = index->Search(t->GetOpArgs(es), *params, &search_algo,
                                             /*is_knn_prefilter=*/false, global_stats_ptr);
    profile_results[shard_id] = {absl::Now() - shard_start};

    return OpStatus::OK;
  };
  cmd_cntx->tx()->Execute(std::move(search_cb), true);

  if (index_not_found.load())
    return rb->SendError(IndexNotFoundMsg(index_name));

  auto took = absl::Now() - start;

  auto knn_sort_option = search_algo.GetKnnScoreSortOption();
  std::string_view inject_score_alias;
  if (!knn_sort_option) {
    if (auto* vr = search_algo.GetVectorRangeNode(); vr && !vr->score_alias.empty()) {
      search::KnnScoreSortOption opt{vr->score_alias, std::numeric_limits<size_t>::max()};
      if (params->sort_option && params->sort_option->IsSame(opt)) {
        knn_sort_option = opt;
      } else {
        inject_score_alias = vr->score_alias;
      }
    }
  }

  SendFtProfileSearchResponse(*params, knn_sort_option, inject_score_alias,
                              absl::MakeSpan(search_results), absl::MakeSpan(search_results),
                              absl::MakeSpan(profile_results), took, rb, limited);
}

// Appends the union of the sorted ranges [a, a_end) and [b, b_end) to `out`; a value present in
// both ranges is appended once. As in timsort, once one range supplies kMinGallop values in a
// row, the rest of its run below the other head is found by exponential search and copied at
// once, so a long run costs O(log(run)) comparisons instead of O(run).
static void AppendSortedUnion(const string_view* a, const string_view* a_end, const string_view* b,
                              const string_view* b_end, vector<string_view>* out) {
  constexpr size_t kMinGallop = 4;
  size_t wins = 0;  // Values taken from `a` in a row.
  while (a != a_end && b != b_end) {
    int cmp = a->compare(*b);
    if (cmp > 0) {
      // Keep the range with the smaller head in `a`.
      std::swap(a, b);
      std::swap(a_end, b_end);
      wins = 0;
    } else if (cmp == 0) {
      ++b;
      wins = 0;
    }
    out->push_back(*a++);

    if (++wins == kMinGallop) {
      // Probe a[0], a[1], a[3], a[7], ... until reaching *b, then binary search the last gap.
      size_t size = a_end - a, step = 1;
      while (step <= size && a[step - 1] < *b)
        step *= 2;
      const string_view* run_end = std::lower_bound(a + step / 2, a + std::min(step - 1, size), *b);
      out->insert(out->end(), a, run_end);
      a = run_end;
      wins = 0;
    }
  }
  out->insert(out->end(), a, a_end);
  out->insert(out->end(), b, b_end);
}

// Merges lists that are each sorted and without repeats into one such list. The lists come from
// the shards, so the same value can be in several of them. The result points into the lists.
static vector<string_view> MergeSortedUnique(const vector<StringVec>& lists) {
  size_t total_size = 0;
  for (const auto& list : lists)
    total_size += list.size();

  // Concatenate the non-empty lists into one buffer of sorted runs; run i ends at ends[i].
  vector<string_view> values, merged;
  vector<size_t> ends;
  values.reserve(total_size);
  for (const auto& list : lists) {
    if (!list.empty()) {
      values.insert(values.end(), list.begin(), list.end());
      ends.push_back(values.size());
    }
  }

  // Each round merges neighboring runs into the other buffer and halves the number of runs, so a
  // value takes part in at most ceil(log2(lists.size())) merges.
  while (ends.size() > 1) {
    merged.clear();
    merged.reserve(values.size());
    size_t begin = 0, runs = 0;
    for (size_t i = 0; i < ends.size(); i += 2) {
      // With an odd number of runs, the last one is merged with an empty range, i.e. copied.
      size_t mid = ends[i], end = i + 1 < ends.size() ? ends[i + 1] : mid;
      AppendSortedUnion(values.data() + begin, values.data() + mid, values.data() + mid,
                        values.data() + end, &merged);
      ends[runs++] = merged.size();
      begin = end;
    }
    ends.resize(runs);
    values.swap(merged);
  }
  return values;
}

void CmdFtTagVals(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view index_name = parser.Next();
  string_view field_name = parser.Next();
  VLOG(1) << "FtTagVals: " << index_name << " " << field_name;

  vector<io::Result<StringVec, ErrorReply>> shard_results(shard_set->size(), StringVec{});
  vector<optional<vector<string>>> prefixes(shard_set->size());

  cmd_cntx->tx()->ScheduleSingleHop([&](Transaction* t, EngineShard* es) {
    if (auto* index = es->search_indices()->ResolveIndex(index_name); index) {
      shard_results[es->shard_id()] = index->GetTagVals(field_name);
      prefixes[es->shard_id()] = index->base().prefixes;
    } else {
      shard_results[es->shard_id()] =
          nonstd::make_unexpected(ErrorReply(IndexNotFoundMsg(index_name)));
    }

    return OpStatus::OK;
  });
  for (const auto& p : prefixes)  // a hop may read each shard at another moment
    if (p && !CheckPrefixAccess(*p, acl::KeyOp::READ, cmd_cntx))
      return;

  vector<StringVec> lists;
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // Check first if any shard had errors. Also collect the sorted lists to merge them below.
  for (auto& res : shard_results) {
    if (res) {
      DCHECK(rng::is_sorted(*res));
      DCHECK(rng::adjacent_find(*res) == res->end());
      lists.push_back(std::move(*res));
    } else {
      res.error().kind = facade::kSearchErrType;
      return cmd_cntx->SendError(res.error());
    }
  }

  shard_results.clear();
  vector<string_view> vec = MergeSortedUnique(lists);

  rb->SendBulkStrArr(vec, CollectionType::SET);
}

// Runs the ids-only prefilter search (a non-finalizing tx hop) and stores the matched global ids.
// When ADDSCORES is on, also records per-shard text scores for later __score injection.
// Returns false if a shard error was already sent.
static bool RunAggregatePrefilter(
    CommandContext* cmd_cntx, const AggregateParams& params, search::SearchAlgorithm& search_algo,
    std::vector<absl::flat_hash_map<search::DocId, float>>& text_scores,
    std::vector<search::GlobalDocId>* ids) {
  std::vector<SearchResult> prefilter_docs(shard_set->size());
  cmd_cntx->tx()->Execute(
      [&](Transaction* t, EngineShard* es) {
        if (auto* index = es->search_indices()->GetIndex(params.index); index) {
          SearchParams sp;
          sp.limit_total = std::numeric_limits<size_t>::max();
          sp.return_fields.emplace();  // ids-only, skip field serialization
          prefilter_docs[es->shard_id()] = index->Search(t->GetOpArgs(es), sp, &search_algo,
                                                         /*is_knn_prefilter=*/true, nullptr);
        }
        return OpStatus::OK;
      },
      false);

  for (const auto& res : prefilter_docs) {
    if (res.error) {
      cmd_cntx->SendError(*res.error);
      return false;
    }
  }

  if (params.add_scores) {
    for (size_t shard_id = 0; shard_id < prefilter_docs.size(); shard_id++)
      for (const auto& doc : prefilter_docs[shard_id].docs)
        text_scores[shard_id][doc.id] = doc.text_score;
  }
  *ids = CollectPrefilterGlobalIds(prefilter_docs);
  return true;
}

// Loads HNSW result docs (KNN or VECTOR_RANGE) into query_results in a concluding hop.
// Returns the error if any shard's index is missing or not built.
static std::optional<HnswLoadError> RunHnswAggregateLoad(
    CommandContext* cmd_cntx, const AggregateParams& params,
    std::vector<std::vector<SearchDocData>>& query_results,
    const std::vector<std::vector<std::pair<search::DocId, float>>>& shard_docs,
    std::string_view score_alias,
    const std::vector<absl::flat_hash_map<search::DocId, float>>& text_scores) {
  std::atomic missing_index = false;
  std::atomic not_built = false;
  auto cb = [&query_results, &params, &shard_docs, score_alias, &text_scores, &missing_index,
             &not_built](Transaction* t, EngineShard* es) {
    auto* index = es->search_indices()->GetIndex(params.index);
    if (!index) {
      missing_index.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    if (!index->IsBuilt()) {
      not_built.store(true, std::memory_order_relaxed);
      return OpStatus::OK;
    }
    if (shard_docs[es->shard_id()].empty())
      return OpStatus::OK;
    DCHECK_LT(es->shard_id(), text_scores.size());
    query_results[es->shard_id()] =
        index->LoadHnswRangeDocsForAggregator(t->GetOpArgs(es), params, shard_docs[es->shard_id()],
                                              score_alias, text_scores[es->shard_id()]);
    return OpStatus::OK;
  };
  cmd_cntx->tx()->Execute(std::move(cb), true);
  if (missing_index.load(std::memory_order_relaxed))
    return HnswLoadError::kIndexNotFound;
  if (not_built.load(std::memory_order_relaxed))
    return HnswLoadError::kIndexNotBuilt;
  return std::nullopt;
}

// FT.AGGREGATE over a global HNSW KNN query. Returns false if an error was already sent.
static bool AggregateHnswKnn(CommandContext* cmd_cntx, AggregateParams& params,
                             string_view index_name, search::SearchAlgorithm& search_algo,
                             const search::AstKnnNode* knn,
                             std::vector<std::vector<SearchDocData>>& query_results) {
  auto hnsw_index = GlobalHnswIndexRegistry::Instance().Get(params.index, knn->field);
  if (!hnsw_index) {
    cmd_cntx->rb()->SendError(string{index_name} + ": no such global hnsw index");
    return false;
  }

  const size_t hnsw_width = search::ElementSize(hnsw_index->GetDataType());
  if (knn->blob.empty() || knn->blob.size() % hnsw_width != 0) {
    cmd_cntx->rb()->SendError("Parse error of vector parameters");
    return false;
  }
  if (knn->blob.size() != hnsw_index->GetDim() * hnsw_width) {
    cmd_cntx->rb()->SendError(
        absl::StrCat("Wrong vector index dimensions, got: ", knn->blob.size() / hnsw_width,
                     ", expected: ", hnsw_index->GetDim()));
    return false;
  }

  const bool has_prefilter = knn->HasPreFilter();
  std::vector<absl::flat_hash_map<search::DocId, float>> text_scores(shard_set->size());
  std::optional<std::vector<search::GlobalDocId>> prefilter_ids;
  if (has_prefilter &&
      !RunAggregatePrefilter(cmd_cntx, params, search_algo, text_scores, &prefilter_ids.emplace()))
    return false;

  auto knn_results =
      prefilter_ids ? hnsw_index->Knn(knn->blob.data(), knn->limit, knn->ef_runtime, *prefilter_ids)
                    : hnsw_index->Knn(knn->blob.data(), knn->limit, knn->ef_runtime);
  auto shard_docs = GroupByShardId(knn_results, shard_set->size());
  if (auto err = RunHnswAggregateLoad(cmd_cntx, params, query_results, shard_docs, knn->score_alias,
                                      text_scores)) {
    cmd_cntx->SendError(HnswLoadErrorReply(*err, index_name));
    return false;
  }
  return true;
}

// FT.AGGREGATE over a global HNSW VECTOR_RANGE query. Bare range -> RangeQuery directly; AND-ed
// with a filter -> pre-filter then intersect; OR/NOT -> unsupported. Returns false on error.
static bool AggregateHnswRange(CommandContext* cmd_cntx, AggregateParams& params,
                               string_view index_name, search::SearchAlgorithm& search_algo,
                               const search::AstVectorRangeNode* vr,
                               std::vector<std::vector<SearchDocData>>& query_results) {
  auto* builder = cmd_cntx->rb();
  search::AstExpr range_holder;
  const search::AstVectorRangeNode* hnsw_range = vr;
  bool has_prefilter = false;
  if (!search_algo.IsBareVectorRange()) {
    if (!search_algo.IsAndedVectorRange()) {
      builder->SendError("Combining VECTOR_RANGE with OR/NOT is not supported on HNSW indexes");
      return false;
    }
    range_holder = search_algo.ExtractVectorRangeAsPrefilter();
    hnsw_range = range_holder->As<search::AstVectorRangeNode>();
    has_prefilter = true;
  }

  auto hnsw_index = GetValidatedHnswRangeIndex(params.index, index_name, hnsw_range, builder);
  if (!hnsw_index)
    return false;

  std::vector<absl::flat_hash_map<search::DocId, float>> text_scores(shard_set->size());
  std::optional<std::vector<search::GlobalDocId>> prefilter_ids;
  if (has_prefilter) {
    if (!RunAggregatePrefilter(cmd_cntx, params, search_algo, text_scores,
                               &prefilter_ids.emplace()))
      return false;
    rng::sort(*prefilter_ids);  // sorted for the binary_search intersection below
  }

  // Intersect the range hits with the filter matches: keep only range results whose global id is
  // in the sorted prefilter id set. Memory is O(filter matches) of ids plus O(range hits).
  auto range_results = hnsw_index->RangeQuery(
      hnsw_range->blob.data(), static_cast<float>(hnsw_range->radius), hnsw_range->epsilon);
  if (prefilter_ids) {
    erase_if(range_results,
             [&](const auto& r) { return !rng::binary_search(*prefilter_ids, r.second); });
  }
  auto shard_docs = GroupByShardId(range_results, shard_set->size());
  if (auto err = RunHnswAggregateLoad(cmd_cntx, params, query_results, shard_docs,
                                      hnsw_range->score_alias, text_scores)) {
    cmd_cntx->SendError(HnswLoadErrorReply(*err, index_name));
    return false;
  }
  return true;
}

// FT.AGGREGATE over a non-vector query: optional global-stats phase, then per-shard search.
// Returns false if an error was already sent.
static bool AggregateGeneric(CommandContext* cmd_cntx, AggregateParams& params,
                             string_view index_name, search::SearchAlgorithm& search_algo,
                             std::vector<std::vector<SearchDocData>>& query_results) {
  // Same global-stats phase as FT.SEARCH so SORTBY @__score is stable across shard counts.
  const bool scoring_active = params.scorer || params.add_scores;
  const bool needs_global_stats = scoring_active && shard_set->size() > 1;
  search::GlobalScoringStats global_stats;

  if (needs_global_stats) {
    std::vector<search::ShardScoringStats> shard_stats(shard_set->size());
    cmd_cntx->tx()->Execute(
        [&](Transaction* t, EngineShard* es) {
          if (auto* index = es->search_indices()->GetIndex(params.index); index)
            shard_stats[es->shard_id()] = index->CollectScoringStats(&search_algo);
          return OpStatus::OK;
        },
        false);
    for (auto& s : shard_stats)
      global_stats.Merge(s);
    params.global_scoring_stats = &global_stats;
  }

  std::vector<ShardDocIndex::AggregateShardResult> shard_results(shard_set->size());
  std::atomic index_not_found = false;
  auto search_cb = [&](Transaction* t, EngineShard* es) {
    if (auto* index = es->search_indices()->GetIndex(params.index); index)
      shard_results[es->shard_id()] =
          index->SearchForAggregator(t->GetOpArgs(es), params, &search_algo);
    else
      index_not_found.store(true, std::memory_order_relaxed);
    return OpStatus::OK;
  };
  cmd_cntx->tx()->Execute(std::move(search_cb), true);

  if (index_not_found.load(std::memory_order_relaxed)) {
    cmd_cntx->SendError(IndexNotFoundMsg(index_name));
    return false;
  }
  for (size_t i = 0; i < shard_results.size(); i++) {
    if (!shard_results[i]) {
      cmd_cntx->SendError(shard_results[i].error());
      return false;
    }
    query_results[i] = std::move(*shard_results[i]);
  }
  return true;
}

// A row of FT.AGGREGATE as a map of the printed fields it has.
void SendAggregateRow(const aggregate::DocValues& row,
                      const absl::flat_hash_set<string>& fields_to_print, RedisReplyBuilder* rb) {
  const size_t fields_count =
      rng::count_if(fields_to_print, [&row](const string& field) { return row.contains(field); });

  auto sortable_value_sender = SortableValueSender(rb);
  rb->StartCollection(fields_count, CollectionType::MAP);
  for (const auto& field : fields_to_print) {
    auto it = row.find(field);
    if (it != row.end()) {
      rb->SendBulkString(field);
      std::visit(sortable_value_sender, it->second);
    }
  }
}

void SendAggregateResp2(const aggregate::AggregationResult& result, RedisReplyBuilder* rb) {
  rb->StartArray(result.values.size() + 1);
  rb->SendLong(result.values.size());
  for (const auto& row : result.values)
    SendAggregateRow(row, result.fields_to_print, rb);
}

// RESP3 makes each row a map with the fields under extra_attributes.
void SendAggregateResp3(const aggregate::AggregationResult& result, RedisReplyBuilder* rb) {
  StartResp3Reply(result.values.size(), rb);
  for (const auto& row : result.values) {
    rb->StartCollection(2, CollectionType::MAP);
    rb->SendSimpleString("extra_attributes");
    SendAggregateRow(row, result.fields_to_print, rb);
    rb->SendSimpleString("values");
    rb->SendEmptyArray();
  }
  EndResp3Reply(result.values.size(), rb);
}

void SendAggregateResp(const aggregate::AggregationResult& result, RedisReplyBuilder* rb) {
  auto* reply = rb->IsResp3() ? &SendAggregateResp3 : &SendAggregateResp2;
  reply(result, rb);
}

void CmdFtAggregate(CmdArgParser parser, CommandContext* cmd_cntx) {
  ConcludeGuard conclude_guard{cmd_cntx};
  auto* builder = cmd_cntx->rb();

  auto params = ParseAggregatorParams(&parser);
  if (SendErrorIfOccurred(params, &parser, cmd_cntx))
    return;

  if (!CheckQueryLength(params->query, "Query", builder))
    return;

  std::vector<aggregate::DocValues> values;

  if (params->joins.empty()) {
    search::SearchAlgorithm search_algo;
    if (!search_algo.Init(params->query, &params->params))
      return builder->SendError("Query syntax error");

    // Enable scorer: explicit SCORER param, or default BM25STD when ADDSCORES is set
    if (params->scorer)
      search_algo.SetScorer(*params->scorer);
    else if (params->add_scores)
      search_algo.SetScorer(search::ScorerSpec{});

    std::vector<std::vector<SearchDocData>> query_results(shard_set->size());

    // The requested name is kept for error messages; lookups use the resolved name.
    const string_view index_name = params->index;
    const std::string resolved_name = ResolveIndexName(index_name);
    if (!CheckIndexAccess({resolved_name}, acl::KeyOp::READ, cmd_cntx))
      return;
    params->index = resolved_name;

    auto [knn_node, knn] = TryPopHnswKnnNode(search_algo, params->index);

    if (!knn) {
      auto ranges = search_algo.CollectVectorRangeNodes();
      if (ranges.size() > 1 && rng::any_of(ranges, [&](const search::AstVectorRangeNode* r) {
            return GlobalHnswIndexRegistry::Instance().Exist(params->index, r->field);
          })) {
        return builder->SendError(
            "Combining multiple VECTOR_RANGE clauses with an HNSW index is not supported");
      }
    }

    if (knn) {
      if (!AggregateHnswKnn(cmd_cntx, params.value(), index_name, search_algo, knn, query_results))
        return;
    } else if (auto* vr = search_algo.GetVectorRangeNode(); vr) {
      if (GlobalHnswIndexRegistry::Instance().Exist(params->index, vr->field)) {
        if (!AggregateHnswRange(cmd_cntx, params.value(), index_name, search_algo, vr,
                                query_results))
          return;
      } else {
        if (vr->epsilon)
          return builder->SendError("EPSILON is supported only for HNSW VECTOR_RANGE");
        if (!AggregateGeneric(cmd_cntx, params.value(), index_name, search_algo, query_results))
          return;
      }
    } else {
      if (!AggregateGeneric(cmd_cntx, params.value(), index_name, search_algo, query_results))
        return;
    }

    // ResultContainer is absl::flat_hash_map<std::string, search::SortableValue>
    // DocValues is absl::flat_hash_map<std::string_view, SortableValue>
    // Keys of values should point to the keys of the query_results
    size_t total_values = 0;
    for (const auto& sub_results : query_results) {
      total_values += sub_results.size();
    }

    values.reserve(total_values);
    for (auto& sub_results : query_results) {
      for (auto& docs : sub_results) {
        aggregate::DocValues doc_value;
        for (auto& doc : docs) {
          doc_value[doc.first] = std::move(doc.second);
        }
        values.emplace_back(std::move(doc_value));
      }
    }
  } else {
    const size_t indexes_count = params->joins.size() + 1;

    std::vector<search::SearchAlgorithm> search_algos(indexes_count);
    if (!search_algos[0].Init(params->query, &params->params)) {
      return builder->SendError("Query syntax error");
    }

    for (size_t i = 0; i < params->joins.size(); ++i) {
      if (!CheckQueryLength(params->joins[i].query, "Join query", builder))
        return;

      search::QueryParams empty_params;
      if (!search_algos[i + 1].Init(params->joins[i].query, &empty_params)) {
        return cmd_cntx->SendError("Query syntax error in JOIN");
      }
    }

    auto data_for_join = PreprocessDataForJoin(params->index, *params);
    if (!data_for_join) {
      return cmd_cntx->SendError(data_for_join.error());
    }

    const auto requested_names = data_for_join->indexes;
    const auto canonical_index_names = ResolveIndexNames(data_for_join->indexes);
    for (size_t i = 0; i < indexes_count; ++i)
      data_for_join->indexes[i] = canonical_index_names[i];
    if (!CheckIndexAccess(data_for_join->indexes, acl::KeyOp::READ, cmd_cntx))
      return;

    // preaggregated_shard_data is preaggregation results per index per shard
    // preaggregated_shard_data[shard_id][i] is the results of index i on shard shard_id
    using JoinDataVector = join::Vector<join::OwnedEntry>;
    std::vector<std::vector<JoinDataVector>> preaggregated_shard_data(
        shard_set->size(), std::vector<JoinDataVector>(indexes_count));
    std::vector<std::optional<ErrorReply>> shard_errors(shard_set->size());
    std::atomic<int> missing_index = -1;
    cmd_cntx->tx()->Execute(
        [&](Transaction* t, EngineShard* es) {
          auto& shard_data = preaggregated_shard_data[es->shard_id()];
          for (size_t i = 0; i < indexes_count; ++i) {
            auto* index = es->search_indices()->GetIndex(data_for_join->indexes[i]);
            if (!index) {
              if (missing_index.load(std::memory_order_relaxed) < 0)
                missing_index.store(static_cast<int>(i), std::memory_order_relaxed);
              break;
            }
            auto result = index->PreagregateDataForJoin(
                t->GetOpArgs(es), data_for_join->needed_fields[i], &search_algos[i]);
            if (result)
              shard_data[i] = std::move(*result);
            else if (!shard_errors[es->shard_id()])
              shard_errors[es->shard_id()] = std::move(result.error());
          }
          return OpStatus::OK;
        },
        false);

    if (int i = missing_index.load(std::memory_order_relaxed); i >= 0) {
      return cmd_cntx->SendError(IndexNotFoundMsg(requested_names[i]));
    }
    for (const auto& err : shard_errors) {
      if (err) {
        return cmd_cntx->SendError(*err);
      }
    }

    // Do join
    auto joined_entries = DoJoin(preaggregated_shard_data, *params, *data_for_join);

    // Collect doc_ids per index that were joined
    // Each shard stores set of doc_ids per each index that was joined
    using DocIdsSet = absl::flat_hash_set<search::DocId>;
    std::vector<std::vector<DocIdsSet>> doc_ids_per_shard(shard_set->size(),
                                                          std::vector<DocIdsSet>(indexes_count));
    for (const auto& entry : joined_entries) {
      for (size_t index = 0; index < indexes_count; index++) {
        const auto [shard_id, doc_id] = entry[index];
        doc_ids_per_shard[shard_id][index].insert(doc_id);
      }
    }

    // Load fields for keys that were joined
    std::vector<std::vector<ShardDocIndex::FieldsValuesPerDocId>> shard_keys_data_per_index(
        shard_set->size(), std::vector<ShardDocIndex::FieldsValuesPerDocId>(indexes_count));
    cmd_cntx->tx()->Execute(
        [&](Transaction* t, EngineShard* es) {
          const ShardId shard_id = es->shard_id();
          auto& shard_keys_data = shard_keys_data_per_index[shard_id];
          const auto& doc_ids_per_index = doc_ids_per_shard[shard_id];

          for (size_t i = 0; i < indexes_count; ++i) {
            if (auto* index = es->search_indices()->GetIndex(data_for_join->indexes[i]); index) {
              shard_keys_data[i] = index->LoadKeysData(t->GetOpArgs(es), doc_ids_per_index[i],
                                                       data_for_join->fields_to_load_per_index[i]);
            }
          }
          return OpStatus::OK;
        },
        true);

    // Now we have sets of keys that were joined and keys data.
    // We need to build DocValues for each joined set.
    values =
        MergeJoinedKeysWithData(*params, *data_for_join, joined_entries, shard_keys_data_per_index);
  }

  if (params->add_scores && IsBM25StdNorm(params->scorer))
    NormalizeAggregateScores(absl::MakeSpan(values));

  std::vector<std::string_view> load_fields;
  if (params->load_fields) {
    load_fields.reserve(params->load_fields->size());
    for (const auto& field : params->load_fields.value()) {
      load_fields.push_back(field.OutputName());
    }
  }

  // Auto-add __score to visible fields when ADDSCORES is set
  static constexpr std::string_view kScoreField = "__score";
  if (params->add_scores && rng::find(load_fields, kScoreField) == load_fields.end()) {
    load_fields.push_back(kScoreField);
  }

  auto agg_results = aggregate::Process(std::move(values), load_fields, params->steps);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  SinkReplyBuilder::ReplyScope scope{rb};
  SendAggregateResp(agg_results, rb);
}

void CmdFtSynDump(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view index_name = parser.Next();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  atomic_bool index_not_found{true};
  // Store per-shard synonym data
  vector<absl::flat_hash_map<std::string, absl::flat_hash_set<std::string>>> shard_term_groups(
      shard_set->size());
  vector<optional<vector<string>>> prefixes(shard_set->size());

  // Collect synonym data from all shards
  cmd_cntx->tx()->Execute(
      [&](Transaction* t, EngineShard* es) {
        auto* index = es->search_indices()->ResolveIndex(index_name);
        if (!index)
          return OpStatus::OK;

        // A retried idempotent run must not merge synonyms of two indexes.
        shard_term_groups[es->shard_id()].clear();
        prefixes[es->shard_id()] = index->base().prefixes;
        index_not_found.store(false, std::memory_order_relaxed);

        // Get synonym data from current shard
        const auto& groups = index->GetSynonyms().GetGroups();

        // Build term -> group_ids mapping for this shard
        auto& term_groups = shard_term_groups[es->shard_id()];
        for (const auto& [group_id, group] : groups) {
          for (const auto& term : group) {
            term_groups[term].insert(group_id);
          }
        }

        return OpStatus::OK;
      },
      true);

  if (index_not_found.load(std::memory_order_relaxed))
    return rb->SendError(IndexNotFoundMsg(index_name));
  for (const auto& p : prefixes)
    if (p && !CheckPrefixAccess(*p, acl::KeyOp::READ, cmd_cntx))
      return;

  // Merge data from all shards into a single map
  absl::flat_hash_map<std::string, absl::flat_hash_set<std::string>> merged_term_groups;
  for (auto& shard_groups : shard_term_groups) {
    for (auto& [term, group_ids] : shard_groups) {
      auto& merged_ids = merged_term_groups[term];
      merged_ids.merge(group_ids);
    }
  }

  // Each term with the array of its group ids.
  rb->StartCollection(merged_term_groups.size(), CollectionType::MAP);
  for (const auto& [term, group_ids] : merged_term_groups) {
    rb->SendBulkString(term);
    rb->StartArray(group_ids.size());

    // Sort group_ids before sending
    std::vector<std::string> sorted_ids(group_ids.begin(), group_ids.end());
    rng::sort(sorted_ids);

    for (const auto& id : sorted_ids) {
      rb->SendBulkString(id);
    }
  }
}

void SendConfigHelpResp2(absl::Span<absl::CommandLineFlag* const> flags, RedisReplyBuilder* rb) {
  rb->StartArray(flags.size());
  for (const auto* flag : flags) {
    rb->StartArray(5);
    rb->SendBulkString(flag->Name());
    rb->SendBulkString("Description"sv);
    rb->SendBulkString(flag->Help());
    rb->SendBulkString("Value"sv);
    rb->SendBulkString(flag->CurrentValue());
  }
}

// RESP3 maps each name to its description and value.
void SendConfigHelpResp3(absl::Span<absl::CommandLineFlag* const> flags, RedisReplyBuilder* rb) {
  rb->StartCollection(flags.size(), CollectionType::MAP);
  for (const auto* flag : flags) {
    rb->SendBulkString(flag->Name());
    rb->StartCollection(2, CollectionType::MAP);
    rb->SendBulkString("Description"sv);
    rb->SendBulkString(flag->Help());
    rb->SendBulkString("Value"sv);
    rb->SendBulkString(flag->CurrentValue());
  }
}

void SendConfigHelpResp(absl::Span<absl::CommandLineFlag* const> flags, RedisReplyBuilder* rb) {
  auto* reply = rb->IsResp3() ? &SendConfigHelpResp3 : &SendConfigHelpResp2;
  reply(flags, rb);
}

// RESP2 nests each name-value pair.
void SendConfigValuesResp2(absl::Span<const string> names_and_values, RedisReplyBuilder* rb) {
  RedisReplyBuilder::ArrayScope scope{rb, names_and_values.size() / 2};
  for (size_t i = 0; i < names_and_values.size(); i += 2) {
    rb->StartArray(2);
    rb->SendBulkString(names_and_values[i]);
    rb->SendBulkString(names_and_values[i + 1]);
  }
}

void SendConfigValuesResp3(absl::Span<const string> names_and_values, RedisReplyBuilder* rb) {
  rb->SendBulkStrArr(names_and_values, CollectionType::MAP);
}

void SendConfigValuesResp(absl::Span<const string> names_and_values, RedisReplyBuilder* rb) {
  auto* reply = rb->IsResp3() ? &SendConfigValuesResp3 : &SendConfigValuesResp2;
  reply(names_and_values, rb);
}

void FtConfigHelp(CmdArgParser* parser, CommandContext* cmd_cntx) {
  string_view param = parser->Next();

  vector<string> names = config_registry.List(param);
  vector<absl::CommandLineFlag*> res;

  for (const auto& name : names) {
    auto* flag = config_registry.GetFlag(name);
    DCHECK(flag);
    if (flag && flag->Filename().find(kCurrentFile) != std::string::npos) {
      res.push_back(flag);
    }
  }

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  SendConfigHelpResp(res, rb);
}

void FtConfigGet(CmdArgParser* parser, CommandContext* cmd_cntx) {
  string_view param = parser->Next();
  vector<string> names = config_registry.List(param);

  vector<string> res;

  for (const auto& name : names) {
    auto* flag = config_registry.GetFlag(name);
    DCHECK(flag);
    if (flag && flag->Filename().find(kCurrentFile) != std::string::npos) {
      // Convert internal name (search_query_string_bytes) back to user-facing format
      // (search.query-string-bytes)
      string display_name = DenormalizeConfigName(name);
      res.push_back(display_name);
      res.push_back(flag->CurrentValue());
    }
  }
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  SendConfigValuesResp(res, rb);
}

void FtConfigSet(CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto [param, value] = parser->Next<string_view, string_view>();

  if (!parser->Finalize()) {
    cmd_cntx->SendError(parser->TakeError().MakeReply());
    return;
  }

  vector<string> names = config_registry.List(param);
  if (names.size() != 1 ||
      config_registry.GetFlag(names[0])->Filename().find(kCurrentFile) == std::string::npos) {
    return cmd_cntx->SendError("Invalid option name");
  }

  ConfigRegistry::SetResult result = config_registry.Set(param, value);

  const char kErrPrefix[] = "FT.CONFIG SET failed (possibly related to argument '";
  switch (result) {
    case ConfigRegistry::SetResult::OK:
      return cmd_cntx->SendOk();
    case ConfigRegistry::SetResult::UNKNOWN:
      return cmd_cntx->SendError(
          absl::StrCat("Unknown option or number of arguments for CONFIG SET - '", param, "'"),
          kConfigErrType);

    case ConfigRegistry::SetResult::READONLY:
      return cmd_cntx->SendError(absl::StrCat(kErrPrefix, param, "') - can't set immutable config"),
                                 kConfigErrType);

    case ConfigRegistry::SetResult::INVALID:
      return cmd_cntx->SendError(absl::StrCat(kErrPrefix, param, "') - argument can not be set"),
                                 kConfigErrType);

    case ConfigRegistry::SetResult::DUPLICATE:
      // Set() (single parameter) never returns DUPLICATE; only SetMultiple() does.
      break;
  }
  ABSL_UNREACHABLE();
}

void CmdFtConfig(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto func = parser.MapNext("GET", &FtConfigGet, "SET", &FtConfigSet, "HELP", &FtConfigHelp);

  if (auto err = parser.TakeError(); err) {
    cmd_cntx->SendError("Unknown subcommand");
    return;
  }
  func(&parser, cmd_cntx);
}

void CmdFtSynUpdate(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [index_name, group_id] = parser.Next<string_view, string>();

  // Redis ignores this parameter. Checked on redis_version:6.2.13
  [[maybe_unused]] bool skip_initial_scan = parser.Check("SKIPINITIALSCAN");

  // Collect terms
  std::vector<std::string_view> terms;
  while (parser.HasNext()) {
    terms.emplace_back(parser.Next());
  }

  if (terms.empty()) {
    return cmd_cntx->SendError("No terms specified");
  }

  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  if (!CheckIndexAccess({index_name}, acl::KeyOp::READ_WRITE, cmd_cntx))
    return;

  std::atomic_bool index_not_found{true};

  // Update synonym groups in all shards
  cmd_cntx->tx()->Execute(
      [&](Transaction* t, EngineShard* es) {
        auto* index = es->search_indices()->ResolveIndex(index_name);
        if (!index)
          return OpStatus::OK;

        index_not_found.store(false, std::memory_order_relaxed);

        // Rebuild indices only for documents containing terms from the updated group
        index->RebuildForGroup(
            OpArgs{es, nullptr,
                   DbContext{&namespaces->GetDefaultNamespace(), 0, t->GetDbContext().time_now_ms}},
            group_id, terms);

        if (es->journal())
          t->LogJournalOnShard({cmd_cntx->cid()->name(), cmd_cntx->tail_args()});
        return OpStatus::OK;
      },
      true);

  if (index_not_found.load(std::memory_order_relaxed))
    return cmd_cntx->SendError(IndexNotFoundMsg(index_name));

  cmd_cntx->rb()->SendOk();
}

void CmdFtDebug(CmdArgParser parser, CommandContext* cmd_cntx) {
  // FT._DEBUG command stub for test compatibility
  // This command is used by integration tests to control internal behavior
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (parser.Check("HELP")) {
    rb->SendSimpleString("FT._DEBUG - Debug command stub (not fully implemented)");
    return;
  }

  // Handle CONTROLLED_VARIABLE subcommand used by tests
  if (parser.Check("CONTROLLED_VARIABLE")) {
    if (parser.Check("SET")) {
      // Consume variable name and value - these are required by the command
      parser.Next();  // variable name
      parser.Next();  // variable value

      RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

      // Just acknowledge the command
      rb->SendOk();
      return;
    }
  }

  // For any other subcommand, just return OK
  rb->SendOk();
}

void CmdFtHybrid(CmdArgParser parser, CommandContext* cmd_cntx) {
  ConcludeGuard conclude_guard{cmd_cntx};
  string_view index_name = parser.Next();

  auto params = ParseHybridParams(&parser);
  if (SendErrorIfOccurred(params, &parser, cmd_cntx))
    return;

  HybridExecResult exec;
  if (!RunHybridSearch(index_name, &*params, cmd_cntx, /*enable_profile=*/false, &exec))
    return;

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  HybridReply(*params, exec.vsim_metric, exec.total_took, exec.doc_map, rb);
}

#define HFUNC(x) SetHandler(&Cmd##x)

// Redis search is a module. Therefore we introduce dragonfly extension search
// to set as the default for the search family of commands. More sensible defaults,
// should also be considered in the future

void SearchFamily::Register(CommandRegistry* registry) {
  using CI = CommandId;

  // Disable journaling, because no-key-transactional enables it by default
  const uint32_t kReadOnlyMask =
      CO::NO_KEY_TRANSACTIONAL | CO::NO_KEY_TX_SPAN_ALL | CO::NO_AUTOJOURNAL | CO::IDEMPOTENT;

  // An index change journals itself only once it succeeds.
  const uint32_t kChangeMask = CO::JOURNALED | CO::GLOBAL_TRANS | CO::NO_AUTOJOURNAL;

  // As in the reference, without the @write, @slow and @dangerous that the option masks imply.
  const uint32_t kSearch = acl::FT_SEARCH, kQuery = acl::FT_SEARCH | acl::READ;

  registry->StartFamily();
  *registry
      << CI{"FT.CREATE", kChangeMask, -2, 0, 0}.SetAclCategories(kSearch).HFUNC(FtCreate)
      << CI{"FT.ALIASADD", kChangeMask, 3, 0, 0}.SetAclCategories(kSearch).HFUNC(FtAliasAdd)
      << CI{"FT.ALIASUPDATE", kChangeMask, 3, 0, 0}.SetAclCategories(kSearch).HFUNC(FtAliasUpdate)
      << CI{"FT.ALIASDEL", kChangeMask, 2, 0, 0}.SetAclCategories(kSearch).HFUNC(FtAliasDel)
      << CI{"FT.ALTER", kChangeMask, -3, 0, 0}.SetAclCategories(kSearch).HFUNC(FtAlter)
      << CI{"FT.DROPINDEX", kChangeMask, -2, 0, 0, acl::kFtDangerous}.HFUNC(FtDropIndex)
      << CI{"FT.INFO", CO::NO_KEY_TRANSACTIONAL | CO::NO_KEY_TX_SPAN_ALL | CO::NO_AUTOJOURNAL, -2,
            0, 0}
             .SetAclCategories(kSearch)
             .HFUNC(FtInfo)
      << CI{"FT.CONFIG", CO::ADMIN | CO::LOADING | CO::DANGEROUS, -3, 0, 0}
             .SetAclCategories(kSearch | acl::ADMIN)
             .HFUNC(FtConfig)
      // Underscore same as in RediSearch because it's "temporary" (long time already)
      << CI{"FT._LIST", kReadOnlyMask, 1, 0, 0, acl::FT_SEARCH | acl::ADMIN}.HFUNC(FtList)
      << CI{"FT.SEARCH", kReadOnlyMask, -3, 0, 0}.SetAclCategories(kQuery).HFUNC(FtSearch)
      << CI{"FT.AGGREGATE", kReadOnlyMask, -3, 0, 0}.SetAclCategories(kQuery).HFUNC(FtAggregate)
      << CI{"FT.PROFILE", kReadOnlyMask, -4, 0, 0}.SetAclCategories(kQuery).HFUNC(FtProfile)
      << CI{"FT.TAGVALS", kReadOnlyMask, 3, 0, 0, acl::kFtDangerous | acl::READ}.HFUNC(FtTagVals)
      << CI{"FT.SYNDUMP", kReadOnlyMask, 2, 0, 0}.SetAclCategories(kSearch).HFUNC(FtSynDump)
      << CI{"FT.SYNUPDATE", kChangeMask, -4, 0, 0}.SetAclCategories(kSearch).HFUNC(FtSynUpdate)
      << CI{"FT._DEBUG", kReadOnlyMask, -1, 0, 0, acl::kFtDangerous | acl::ADMIN}.HFUNC(FtDebug)
      << CI{"FT.HYBRID", kReadOnlyMask, -3, 0, 0}.SetAclCategories(kQuery).HFUNC(FtHybrid);
}

void SearchFamily::Shutdown() {
  shard_set->RunBlockingInParallel([](EngineShard* es) { es->search_indices()->DropAllIndices(); });
}

}  // namespace dfly
