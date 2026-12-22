// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>

#include "core/search/search.h"
#include "facade/facade_types.h"
#include "server/search/doc_index.h"

namespace dfly {

// How a parsed query runs. Decided once per command, before any transaction hop.
enum class QueryPlanKind : uint8_t {
  kShardLocal,         // Fully on the shards: text, tag, numeric and FLAT vector clauses.
  kHnswKnn,            // KNN over a global HNSW index without a filter: no shard search.
  kHnswKnnFiltered,    // The shards collect the ids matching the filter, then KNN runs over them.
  kHnswRange,          // VECTOR_RANGE over a global HNSW index without a filter: no shard search.
  kHnswRangeFiltered,  // The shards run the filter, then the range hits are intersected with it.
};

// The one place that decides how FT.SEARCH, FT.PROFILE and FT.AGGREGATE run a query, so that they
// support the same query shapes and fail with the same errors. It is built in two steps, because
// the index name is resolved and its ACL is checked in between:
//
//   QueryPlan plan;
//   if (auto err = plan.Parse(query, {...}))                  // syntax errors only
//     return cmd_cntx->SendError(*err);
//   ... ResolveIndexName, CheckIndexAccess ...
//   if (auto err = plan.Classify(resolved_name, index_name))  // vector clauses vs global indices
//     return cmd_cntx->SendError(*err);
//
// For the HNSW kinds the vector clause is detached from `algo`, which then runs only the filter.
struct QueryPlan {
  struct ParseOptions {
    const search::QueryParams* params = nullptr;
    const search::OptionalFilters* filters = nullptr;
    std::optional<search::ScorerSpec> scorer;  // Set when the command scores documents.
    bool profile = false;
  };

  // How the reply orders by vector distance: `sort` cuts and orders the results by distance,
  // `inject_alias` only returns the distance of a FLAT VECTOR_RANGE under its alias.
  struct ScoreSort {
    std::optional<search::KnnScoreSortOption> sort;
    std::string_view inject_alias;
  };

  std::optional<facade::ErrorReply> Parse(std::string_view query, const ParseOptions& options);

  // Picks the kind and validates the HNSW clause: its global index exists and the query vector and
  // VECTOR_RANGE parameters fit it. `display_name` is the index name as the user gave it.
  std::optional<facade::ErrorReply> Classify(std::string_view resolved_name,
                                             std::string_view display_name);

  ScoreSort GetScoreSort(const std::optional<SearchParams::SortOption>& sort_by) const;

  // Whether a shard hop runs `algo`: the whole query, or the filter of the HNSW clause.
  bool HasShardPhase() const {
    return kind != QueryPlanKind::kHnswKnn && kind != QueryPlanKind::kHnswRange;
  }

  // Scoring on several shards needs the cluster-wide term statistics first: one more hop.
  bool NeedsGlobalStats(size_t shard_count) const {
    return scoring && shard_count > 1 && HasShardPhase();
  }

  QueryPlanKind kind = QueryPlanKind::kShardLocal;
  bool scoring = false;
  search::SearchAlgorithm algo;

  // HNSW kinds only. `vector_node` owns the clause detached from `algo`. kHnswRange leaves its
  // clause in `algo`, as no shard runs it then.
  search::AstExpr vector_node;
  const search::AstKnnNode* knn = nullptr;
  const search::AstVectorRangeNode* range = nullptr;
  std::shared_ptr<search::HnswVectorIndex> hnsw_index;
};

}  // namespace dfly
