// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/search/search_plan.h"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <limits>

#include "core/search/ast_expr.h"
#include "core/search/hnsw_index.h"
#include "server/search/global_hnsw_index.h"

namespace dfly {

using namespace std;
using facade::ErrorReply;
namespace rng = std::ranges;

namespace {

constexpr size_t kNoLimit = numeric_limits<size_t>::max();

ErrorReply NoHnswIndexError(string_view display_name) {
  return ErrorReply{absl::StrCat(display_name, ": no such global hnsw index")};
}

optional<ErrorReply> CheckVectorBlobFormat(string_view blob, const search::HnswVectorIndex& index) {
  const size_t width = search::ElementSize(index.GetDataType());
  if (blob.empty() || blob.size() % width != 0)
    return ErrorReply{"Parse error of vector parameters"};
  return nullopt;
}

optional<ErrorReply> CheckVectorBlobDim(string_view blob, const search::HnswVectorIndex& index) {
  const size_t width = search::ElementSize(index.GetDataType());
  if (blob.size() != index.GetDim() * width)
    return ErrorReply{absl::StrCat("Wrong vector index dimensions, got: ", blob.size() / width,
                                   ", expected: ", index.GetDim())};
  return nullopt;
}

optional<ErrorReply> CheckKnn(const search::AstKnnNode& knn, const search::HnswVectorIndex& index) {
  if (auto err = CheckVectorBlobFormat(knn.blob, index))
    return err;
  return CheckVectorBlobDim(knn.blob, index);
}

// VECTOR_RANGE reports a bad radius or EPSILON before a dimension mismatch.
optional<ErrorReply> CheckRange(const search::AstVectorRangeNode& range,
                                const search::HnswVectorIndex& index) {
  if (auto err = CheckVectorBlobFormat(range.blob, index))
    return err;
  if (!(range.radius >= 0) || !isfinite(range.radius))
    return ErrorReply{
        absl::StrCat("VECTOR_RANGE radius must be non-negative, got: ", range.radius)};
  if (range.epsilon &&
      !search::SchemaField::VectorParams::IsValidRuntimeHnswEpsilon(*range.epsilon))
    return ErrorReply{"VECTOR_RANGE EPSILON must be greater than zero"};
  return CheckVectorBlobDim(range.blob, index);
}

}  // namespace

optional<ErrorReply> QueryPlan::Parse(string_view query, const ParseOptions& options) {
  if (!algo.Init(query, options.params, options.filters))
    return ErrorReply{"Query syntax error"};
  if (options.scorer)
    algo.SetScorer(*options.scorer);
  if (options.profile)
    algo.EnableProfiling();
  scoring = options.scorer.has_value();
  return nullopt;
}

optional<ErrorReply> QueryPlan::Classify(string_view resolved_name, string_view display_name) {
  const auto& registry = GlobalHnswIndexRegistry::Instance();

  // KNN is always the root of the query; with an HNSW index its filter stays in `algo`.
  if (const auto* root_knn = algo.GetKnnNode();
      root_knn && registry.Exist(resolved_name, root_knn->field)) {
    vector_node = algo.PopKnnNode();
    knn = vector_node->As<search::AstKnnNode>();
    kind = knn->HasPreFilter() ? QueryPlanKind::kHnswKnnFiltered : QueryPlanKind::kHnswKnn;
    hnsw_index = registry.Get(resolved_name, knn->field);
    if (!hnsw_index)
      return NoHnswIndexError(display_name);
    return CheckKnn(*knn, *hnsw_index);
  }

  // A VECTOR_RANGE over an HNSW index runs on the global index, so the rest of the query can only
  // be a filter AND-ed with it.
  const auto range_nodes = algo.CollectVectorRangeNodes();
  const bool has_hnsw_range = rng::any_of(range_nodes, [&](const search::AstVectorRangeNode* r) {
    return registry.Exist(resolved_name, r->field);
  });
  if (!has_hnsw_range)
    return nullopt;
  if (range_nodes.size() > 1)
    return ErrorReply{
        "Combining multiple VECTOR_RANGE clauses with an HNSW index is not supported"};

  if (algo.IsBareVectorRange()) {
    kind = QueryPlanKind::kHnswRange;
    range = range_nodes.front();
  } else if (algo.IsAndedVectorRange()) {
    kind = QueryPlanKind::kHnswRangeFiltered;
    vector_node = algo.ExtractVectorRangeAsPrefilter();
    range = vector_node->As<search::AstVectorRangeNode>();
  } else {
    return ErrorReply{"Combining VECTOR_RANGE with OR/NOT is not supported on HNSW indexes"};
  }

  hnsw_index = registry.Get(resolved_name, range->field);
  if (!hnsw_index)
    return NoHnswIndexError(display_name);
  return CheckRange(*range, *hnsw_index);
}

QueryPlan::ScoreSort QueryPlan::GetScoreSort(
    const optional<SearchParams::SortOption>& sort_by) const {
  switch (kind) {
    case QueryPlanKind::kHnswKnn:
    case QueryPlanKind::kHnswKnnFiltered:
      return {algo.GetKnnScoreSortOption(), {}};
    case QueryPlanKind::kHnswRange:
    case QueryPlanKind::kHnswRangeFiltered:
      if (range->score_alias.empty())
        return {};
      return {search::KnnScoreSortOption{range->score_alias, kNoLimit}, {}};
    case QueryPlanKind::kShardLocal:
      break;
  }

  // FLAT KNN orders by distance. FLAT VECTOR_RANGE does so only for SORTBY on its distance alias,
  // otherwise it returns the distance under the alias in the default order, as Redis Stack does.
  if (auto knn_sort = algo.GetKnnScoreSortOption())
    return {knn_sort, {}};
  const search::AstVectorRangeNode* flat_range = algo.GetVectorRangeNode();
  if (!flat_range || flat_range->score_alias.empty())
    return {};
  search::KnnScoreSortOption by_distance{flat_range->score_alias, kNoLimit};
  if (sort_by && sort_by->IsSame(by_distance))
    return {by_distance, {}};
  return {nullopt, flat_range->score_alias};
}

}  // namespace dfly
