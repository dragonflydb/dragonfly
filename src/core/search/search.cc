// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/search/search.h"

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/types/span.h>
#include <uni_algo/case.h>

#include <algorithm>
#include <bit>
#include <chrono>
#include <ranges>
#include <type_traits>
#include <utility>
#include <variant>

#include "base/logging.h"
#include "core/overloaded.h"
#include "core/search/ast_expr.h"
#include "core/search/index_result.h"
#include "core/search/indices.h"
#include "core/search/query_driver.h"
#include "core/search/scoring.h"
#include "core/search/sort_indices.h"
#include "core/search/tag_types.h"
#include "core/search/vector_utils.h"

using namespace std;
namespace rng = std::ranges;

namespace dfly::search {

namespace {

AstExpr ParseQuery(std::string_view query, const QueryParams* params,
                   const OptionalFilters* filters) {
  QueryDriver driver{};
  driver.SetParams(params);
  driver.SetInput(std::string{query});
  (void)Parser (&driver)();  // can throw
  driver.SetOptionalFilters(filters);
  return driver.Take();
}

// GCC 12 yields a wrong warning in a deeply inlined call in UnifyResults, only ignoring the whole
// scope solves it
#ifndef __clang__
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif

struct ProfileBuilder {
  struct NodeFormatter {
    void operator()(std::string* out, const AstTagsNode::TagValue& value) const {
      out->append(value.affix);
    }
  };

  string GetNodeInfo(const AstNode& node) {
    Overloaded node_info{
        [](const AstTermNode& n) { return absl::StrCat("Term{", n.affix, "}"); },
        [](const AstPrefixNode& n) { return absl::StrCat("Prefix{", n.affix, "}"); },
        [](const AstSuffixNode& n) { return absl::StrCat("Suffix{", n.affix, "}"); },
        [](const AstInfixNode& n) { return absl::StrCat("Infix{", n.affix, "}"); },
        [](const AstWildcardNode& n) { return absl::StrCat("Wildcard{", n.affix, "}"); },
        [](const AstFuzzyNode& n) { return absl::StrCat("Fuzzy{", n.affix, ",", n.distance, "}"); },
        [](const AstPhraseNode& n) { return absl::StrCat("Phrase{", n.raw, "}"); },
        [](const AstRangeNode& n) { return absl::StrCat("Range{", n.lo, "<>", n.hi, "}"); },
        [](const AstLogicalNode& n) {
          auto op = n.op == AstLogicalNode::AND ? "and" : "or";
          return absl::StrCat("Logical{n=", n.nodes.size(), ",o=", op, "}");
        },
        [](const AstTagsNode& n) {
          return absl::StrCat("Tags{", absl::StrJoin(n.tags, ",", NodeFormatter()), "}");
        },
        [](const AstFieldNode& n) { return absl::StrCat("Field{", n.field, "}"); },
        [](const AstKnnNode& n) { return absl::StrCat("KNN{l=", n.limit, "}"); },
        [](const AstNegateNode& n) { return absl::StrCat("Negate{}"); },
        [](const AstOptionalNode& n) { return absl::StrCat("Optional{}"); },
        [](const AstAttributeNode& n) { return absl::StrCat("Attribute{w=", n.weight, "}"); },
        [](const AstStarNode& n) { return absl::StrCat("Star{}"); },
        [](const AstStarFieldNode& n) { return absl::StrCat("StarField{}"); },
        [](const AstIsMissingNode& n) { return absl::StrCat("IsMissing{}"); },
        [](const AstGeoNode& n) {
          return absl::StrCat("Geo{", n.lat, " ", n.lon, " ", n.radius, " ", n.unit, "}");
        },
        [](const AstVectorRangeNode& n) { return absl::StrCat("VectorRange{r=", n.radius, "}"); },
    };
    string result;
    VisitAst(node, [&](const auto& inner) { result = node_info(inner); });
    return result;
  }

  using Tp = std::chrono::steady_clock::time_point;

  Tp Start() {
    depth_++;
    return chrono::steady_clock::now();
  }

  void Finish(Tp start, const AstNode& node, const IndexResult& result) {
    DCHECK_GE(depth_, 1u);
    auto took = chrono::steady_clock::now() - start;
    size_t micros = chrono::duration_cast<chrono::microseconds>(took).count();
    auto descr = GetNodeInfo(node);
    profile_.events.push_back({std::move(descr), micros, depth_ - 1, result.ApproximateSize()});
    depth_--;
  }

  AlgorithmProfile Take() {
    rng::reverse(profile_.events);
    return std::move(profile_);
  }

 private:
  size_t depth_;
  AlgorithmProfile profile_;
};

// Posting list key of a query term as Matching() resolves it (the index stemmer applies). Scoring
// cursors and the per-shard stats are keyed by posting list keys, so both describe the same list
// whichever query leaf matched it; the trie walk and phrase terms use their raw entry keys.
string TermKey(const TextIndex* index, string_view term) {
  return string{index->NormalizeForExactQuery(absl::StripAsciiWhitespace(term)).view()};
}

// Group tokens of every synonym group the lowercase term belongs to (empty without synonyms).
// Index keys are lowercase already; a query term is folded once by its leaf.
absl::Span<const string> SynonymTokens(const FieldIndices* indices, string_view lowercase_term) {
  const Synonyms* synonyms = indices->GetSynonyms();
  return synonyms ? synonyms->GetGroupTokens(lowercase_term) : absl::Span<const string>{};
}

// The test BaseStringIndex::Match*WithTerm applies to index keys.
template <TagType T> bool MatchesAffix(string_view term, string_view affix) {
  if constexpr (T == TagType::PREFIX)
    return term.starts_with(affix);
  else if constexpr (T == TagType::SUFFIX)
    return term.ends_with(affix);
  else if constexpr (T == TagType::INFIX)
    return term.find(affix) != string_view::npos;
  else
    return GlobMatch(term, affix);
}

// Group tokens of the synonym terms matching the affix, deduplicated. Which grouped keys the
// local walk reaches differs per shard while the synonym terms are the same everywhere, so every
// shard records this superset. Prefix and wildcard patterns narrow the scan to a sorted range.
template <TagType T>
vector<string_view> GroupTokensForAffix(const Synonyms& syn, const AstAffixNode<T>& node) {
  // Text indices fold the pattern the same way (NormalizeQueryWord).
  const string affix = una::cases::to_lowercase_utf8(node.affix);
  string prefix;
  if constexpr (T == TagType::PREFIX)
    prefix = affix;
  else if constexpr (T == TagType::WILDCARD)
    prefix = GlobLiteralPrefix(affix);

  // A fuzzy word is decoded once for the whole scan.
  optional<EditDistanceMatcher> fuzzy;
  if constexpr (T == TagType::FUZZY)
    fuzzy.emplace(affix, node.distance);

  const auto& terms = syn.TermTokens();
  vector<string_view> tokens;
  for (auto it = terms.lower_bound(prefix); it != terms.end() && it->first.starts_with(prefix);
       ++it) {
    bool matches;
    if constexpr (T == TagType::FUZZY)
      matches = fuzzy->Matches(it->first);
    else
      matches = MatchesAffix<T>(it->first, affix);
    if (matches)
      tokens.insert(tokens.end(), it->second.begin(), it->second.end());
  }
  rng::sort(tokens);
  auto unique_end = rng::unique(tokens).begin();
  tokens.erase(unique_end, tokens.end());
  return tokens;
}

// Nodes evaluated from their children's results; all other nodes are leaves.
template <typename Node>
concept CompositeNode = (requires(const Node& node) { node.node; }) ||
                        (requires(const Node& node) { node.nodes; }) ||
                        (requires(const Node& node) { node.filter; });

// The schema type an index class serves.
template <typename T>
constexpr SchemaField::FieldType kFieldTypeOf = [] {
  using Index = decay_t<T>;
  if constexpr (is_same_v<Index, TextIndex>)
    return SchemaField::TEXT;
  else if constexpr (is_same_v<Index, NumericIndex>)
    return SchemaField::NUMERIC;
  else if constexpr (is_same_v<Index, TagIndex>)
    return SchemaField::TAG;
  else if constexpr (is_same_v<Index, GeoIndex>)
    return SchemaField::GEO;
  else if constexpr (is_same_v<Index, BaseVectorIndex>)
    return SchemaField::VECTOR;
  else
    static_assert(sizeof(Index) == 0, "no schema type for this index");
}();

struct BasicSearch {
  using LogicOp = AstLogicalNode::LogicOp;

  BasicSearch(const FieldIndices* indices, optional<ScorerSpec> scorer,
              const GlobalScoringStats* global_stats)
      : indices_{indices}, scorer_{scorer}, global_stats_{global_stats} {
  }

  void EnableProfiling() {
    profile_builder_ = ProfileBuilder{};
  }

  // The attribute under `field` if it is NOINDEX: it has no index, so its clauses match nothing
  // instead of failing.
  const SchemaField* NoIndexField(string_view field) const {
    const SchemaField* attribute = indices_->GetSchema().Find(field);
    return attribute && (attribute->flags & SchemaField::NOINDEX) ? attribute : nullptr;
  }

  BaseIndex* GetBaseIndex(string_view field) {
    auto index = indices_->GetIndex(field);
    if (!index && !NoIndexField(field)) {
      error_ = absl::StrCat("Invalid field: ", field);
      return nullptr;
    }
    return index;
  }

  // Get casted sub index by field
  template <typename T> T* GetIndex(string_view field) {
    static_assert(is_base_of_v<BaseIndex, T>);

    auto base_index = GetBaseIndex(field);
    if (!base_index) {
      // A NOINDEX attribute keeps its type, and a vector one has nothing to search at all.
      if (const auto* noindex = error_.empty() ? NoIndexField(field) : nullptr; noindex) {
        if (noindex->type != kFieldTypeOf<T>)
          error_ = absl::StrCat("Wrong access type for field: ", field);
        else if (noindex->type == SchemaField::VECTOR)
          error_ = absl::StrCat("Invalid field: ", field);
      }
      return nullptr;
    }

    auto* casted_ptr = dynamic_cast<T*>(base_index);
    if (!casted_ptr) {
      error_ = absl::StrCat("Wrong access type for field: ", field);
      return nullptr;
    }

    return casted_ptr;
  }

  // A raw "" asks for the empty value, which only INDEXEMPTY attributes keep. Reports that for
  // `field` unless an error (unknown field, wrong type) is pending already.
  bool EmptyValueRejected(string_view field) {
    if (!error_.empty() || (indices_->GetSchema().Find(field)->flags & SchemaField::INDEXEMPTY))
      return false;
    error_ = "Use `INDEXEMPTY` in field creation in order to index and query for empty strings";
    return true;
  }

  BaseSortIndex* GetSortIndex(string_view field) {
    auto index = indices_->GetSortIndex(field);
    if (!index) {
      error_ = absl::StrCat("Invalid sort field: ", field);
      return nullptr;
    }

    return index;
  }

  // Collect all index results from F(C[i])
  template <typename C, typename F>
  vector<IndexResult> GetSubResults(const C& container, const F& f) {
    vector<IndexResult> sub_results(container.size());
    for (size_t i = 0; i < container.size(); i++)
      sub_results[i] = IndexResult{f(container[i])};
    return sub_results;
  }

  void Merge(IndexResult matched, IndexResult* current_ptr, LogicOp op) {
    IndexResult& current = *current_ptr;
    auto vec = MergeIndexResults(matched, current, op);
    current = IndexResult{std::move(vec)};
  }

  // Efficiently unify multiple sub results with specified logical op
  // Consumes the results in place, including views into the evaluation buffer.
  template <typename Results> IndexResult UnifyResults(Results&& sub_results, LogicOp op) {
    if (sub_results.empty())
      return IndexResult{};

    // Unifying from smallest to largest is more efficient.
    // AND: the result only shrinks, so starting with the smallest is most optimal.
    // OR: unifying smaller sets first reduces the number of element traversals on average.
    rng::sort(sub_results, [](const auto& l, const auto& r) {
      return l.ApproximateSize() < r.ApproximateSize();
    });

    IndexResult out{std::move(sub_results[0])};
    for (auto& matched : absl::MakeSpan(sub_results).subspan(1))
      Merge(std::move(matched), &out, op);
    return out;
  }

  template <typename C, typename F>
  IndexResult CollectMatches(BaseStringIndex<C>* index, std::string_view word, F&& f) {
    IndexResult result{};
    invoke(f, *index, word,
           [&result, this](const auto* c) { Merge(IndexResult{c}, &result, LogicOp::OR); });
    return result;
  }

  IndexResult Search(const AstStarNode& node, string_view active_field) {
    DCHECK(active_field.empty());
    return IndexResult{&indices_->GetAllDocs()};
  }

  IndexResult Search(const AstStarFieldNode& node, string_view active_field) {
    // Try to get a sort index first, as `@field:*` might imply wanting sortable behavior
    BaseSortIndex* sort_index = indices_->GetSortIndex(active_field);
    if (sort_index) {
      return IndexResult{sort_index->GetAllDocsWithNonNullValues()};
    }

    // If sort index doesn't exist try regular index
    BaseIndex* base_index = GetBaseIndex(active_field);
    return base_index ? IndexResult{base_index->GetAllDocsWithNonNullValues()} : IndexResult{};
  }

  // Via the schema: HNSW attributes have no index here, and NOINDEX ones must fail.
  IndexResult Search(const AstIsMissingNode& node, string_view active_field) {
    const SchemaField* field = indices_->GetSchema().Find(active_field);
    if (!field) {
      error_ = absl::StrCat("Invalid field: ", active_field);
      return IndexResult{};
    }
    if (!(field->flags & SchemaField::INDEXMISSING)) {
      error_ = absl::StrCat("'ismissing' requires defining the field with 'INDEXMISSING': ",
                            active_field);
      return IndexResult{};
    }
    return IndexResult{indices_->GetMissingDocs(*field)};
  }

  template <TagType T> IndexResult Search(const AstAffixNode<T>& node, string_view active_field) {
    TextIndex* single = nullptr;
    absl::Span<TextIndex* const> indices;
    if (!active_field.empty()) {
      single = GetIndex<TextIndex>(active_field);
      if (!single)
        return IndexResult{};
      indices = absl::MakeConstSpan(&single, 1);
    } else {
      indices = indices_->GetAllTextIndices();
    }

    // Single trie walk dispatches each match to scoring (AddMatchedTerm) and to the union (for
    // the result set). A matched term that belongs to synonym groups is scored through the group
    // tokens instead of its own posting list. Which grouped terms the local walk reaches differs
    // per shard, so the tokens come from the synonym terms matching the pattern, the same set on
    // every shard (as in StatsCollector).
    vector<string_view> group_tokens;
    if (const Synonyms* syn = indices_->GetSynonyms(); scorer_ && syn)
      group_tokens = GroupTokensForAffix(*syn, node);
    vector<IndexResult> sub_results;
    sub_results.reserve(indices.size());
    for (auto* index : indices) {
      IndexResult per_index{};
      absl::flat_hash_set<string> scored_terms;
      auto term_cb = [&per_index, &scored_terms, this, index](string_view term,
                                                              const auto* container) {
        if (scorer_ && SynonymTokens(indices_, term).empty() &&
            scored_terms.insert(string{term}).second)
          AddMatchedTerm(index, string{term}, container);
        Merge(IndexResult{container}, &per_index, LogicOp::OR);
      };
      if constexpr (T == TagType::PREFIX)
        index->MatchPrefixWithTerm(node.affix, term_cb);
      else if constexpr (T == TagType::SUFFIX)
        index->MatchSuffixWithTerm(node.affix, term_cb);
      else if constexpr (T == TagType::INFIX)
        index->MatchInfixWithTerm(node.affix, term_cb);
      else if constexpr (T == TagType::WILDCARD)
        index->MatchWildcardWithTerm(node.affix, term_cb);
      else if constexpr (T == TagType::FUZZY) {
        index->MatchFuzzyWithTerm(node.affix, node.distance, term_cb);

        // The empty value is as many edits away as the normalized word has letters.
        cmn::StringOrView word = index->NormalizeQueryWord(node.affix);
        if (EditDistanceMatcher{word.view(), node.distance}.Matches(""))
          Merge(IndexResult{index->GetEmptyDocs()}, &per_index, LogicOp::OR);
      }
      for (string_view group_token : group_tokens) {
        if (scored_terms.insert(string{group_token}).second)
          AddMatchedTerm(index, string{group_token},
                         index->Matching(group_token, /*strip_whitespace=*/false));
      }
      sub_results.push_back(std::move(per_index));
    }

    return UnifyResults(std::move(sub_results), LogicOp::OR);
  }

  // "term": access field's text index or unify results from all text indices if no field is set.
  // When the term is in synonym groups, the search is expanded to (term OR every group token) so
  // docs matched via stem still join the docs of all of the term's groups.
  IndexResult Search(const AstTermNode& node, string_view active_field) {
    const std::string& term = node.affix;
    absl::Span<const string> group_tokens =
        SynonymTokens(indices_, una::cases::to_lowercase_utf8(term));

    auto match_in = [&](TextIndex* index) {
      const auto* own = index->Matching(term, /*strip_whitespace=*/true);
      if (scorer_)
        AddMatchedTerm(index, TermKey(index, term), own);
      IndexResult r{own};
      if (!group_tokens.empty()) {
        vector<IndexResult> parts;
        parts.reserve(group_tokens.size() + 1);
        parts.push_back(std::move(r));
        for (const string& group_token : group_tokens) {
          const auto* c = index->Matching(group_token, /*strip_whitespace=*/false);
          if (scorer_)
            AddMatchedTerm(index, group_token, c);
          parts.push_back(IndexResult{c});
        }
        r = UnifyResults(std::move(parts), LogicOp::OR);
      }
      return r;
    };

    if (!active_field.empty()) {
      if (auto* index = GetIndex<TextIndex>(active_field); index)
        return match_in(index);
      return IndexResult{};
    }

    vector<IndexResult> sub_results;
    for (auto* index : indices_->GetAllTextIndices())
      sub_results.push_back(match_in(index));
    return UnifyResults(std::move(sub_results), LogicOp::OR);
  }

  // Recursive backtracking: can we extend a phrase starting at `cur` through positions[i..]?
  // `cur` is the previously chosen position; we need next position q in positions[i] with
  // q > cur and q - cur - 1 <= slop. Greedy isn't always optimal — must try all candidates
  // in the window. positions per term per doc are typically small, so this is fine.
  static bool CanExtendPhrase(const vector<absl::Span<const uint32_t>>& positions, size_t i,
                              uint32_t cur, uint32_t slop) {
    if (i >= positions.size())
      return true;
    const auto& p = positions[i];
    uint32_t upper = cur + slop + 1;
    auto lo = rng::upper_bound(p, cur);
    for (auto it = lo; it != p.end() && *it <= upper; ++it) {
      if (CanExtendPhrase(positions, i + 1, *it, slop))
        return true;
    }
    return false;
  }

  // Check whether there exists a sequence p_0 < p_1 < ... < p_{N-1}, with p_i ∈
  // iters[i].Positions() and p_{i+1} - p_i - 1 <= slop (i.e., at most `slop` intervening tokens).
  // slop=0 = adjacency.
  using PhraseIt = TextIndex::Container::BlockListIterator;
  static bool HasPhraseRun(const vector<PhraseIt>& iters, uint32_t slop) {
    vector<absl::Span<const uint32_t>> positions;
    positions.reserve(iters.size());
    for (const auto& it : iters)
      positions.push_back(it.Positions());
    for (uint32_t start : positions[0]) {
      if (CanExtendPhrase(positions, 1, start, slop))
        return true;
    }
    return false;
  }

  // Tokenizes a phrase query, registers its terms with the scorer (so BM25 picks up
  // phrase-matched docs), and fetches one posting list per term — raw form only, no stem
  // expansion. Returns the lists in phrase-order, or an empty vector if the phrase can't
  // possibly match (empty phrase, all-stopword phrase, or any term missing from the index).
  vector<const TextIndex::Container*> FetchPhrasePostingLists(TextIndex* text_index,
                                                              std::string_view raw_phrase) {
    vector<const TextIndex::Container*> lists;

    vector<string> terms = text_index->TokenizePhraseQuery(raw_phrase);
    if (terms.empty())
      return lists;

    lists.reserve(terms.size());
    bool complete = true;
    for (const auto& t : terms) {
      const auto* c = text_index->MatchingNoStem(t);
      if (scorer_)
        AddMatchedTerm(text_index, t, c);
      if (!c || c->Empty())
        complete = false;
      lists.push_back(c);
    }
    if (!complete)
      lists.clear();
    return lists;
  }

  // Zig-zag intersection over `lists` by docId, with positional adjacency (within `slop`)
  // verified per common doc via `HasPhraseRun`. Returns matched docIds in sorted order.
  // Pre: lists.size() >= 2 and each list is non-empty.
  vector<DocId> IntersectAdjacentDocs(const vector<const TextIndex::Container*>& lists,
                                      uint32_t slop) {
    vector<PhraseIt> iters;
    iters.reserve(lists.size());
    for (const auto* l : lists)
      iters.push_back(l->begin());

    auto any_at_end = [&]() {
      for (size_t i = 0; i < iters.size(); ++i)
        if (iters[i] == lists[i]->end())
          return true;
      return false;
    };

    vector<DocId> matches;
    while (!any_at_end()) {
      DocId max_id = *iters[0];
      for (size_t i = 1; i < iters.size(); ++i)
        max_id = std::max(max_id, *iters[i]);
      for (auto& it : iters)
        it.SeekGE(max_id);
      if (any_at_end())
        break;
      bool aligned = true;
      DocId d = *iters[0];
      for (size_t i = 1; i < iters.size(); ++i) {
        if (*iters[i] != d) {
          aligned = false;
          break;
        }
      }
      if (aligned) {
        if (HasPhraseRun(iters, slop))
          matches.push_back(d);
        // Advance every iterator past this doc to find the next candidate.
        for (auto& it : iters)
          ++it;
      }
    }
    return matches;
  }

  // Phrase match on a single TEXT index; "" asks for the empty value. Stems are never consulted —
  // phrase semantics require the exact surface form. Stopwords inside the phrase drop without
  // advancing positions, matching the index-side tokenizer.
  IndexResult MatchPhraseInIndex(TextIndex* text_index, const AstPhraseNode& node) {
    if (node.raw.empty())
      return IndexResult{text_index->GetEmptyDocs()};
    if (!text_index->StoresPositions())
      return MatchWords(absl::MakeConstSpan(&text_index, 1), node.raw);

    auto lists = FetchPhrasePostingLists(text_index, node.raw);
    if (lists.empty())
      return IndexResult{};

    // Single-token phrase: posting list IS the answer (no adjacency to check).
    if (lists.size() == 1)
      return IndexResult{lists[0]};

    return IndexResult{IntersectAdjacentDocs(lists, node.slop)};
  }

  // Without positions (NOOFFSETS) a phrase is the AND of its words, each in any of `indices`.
  IndexResult MatchWords(absl::Span<TextIndex* const> indices, string_view phrase) {
    absl::InlinedVector<IndexResult, 4> words;
    for (const string& word : indices.front()->TokenizePhraseQuery(phrase)) {
      absl::InlinedVector<IndexResult, 4> lists;
      for (auto* index : indices) {
        const auto* list = index->MatchingNoStem(word);
        if (scorer_)
          AddMatchedTerm(index, word, list);
        if (list)
          lists.emplace_back(list);
      }
      words.push_back(UnifyResults(std::move(lists), LogicOp::OR));
    }
    return UnifyResults(std::move(words), LogicOp::AND);
  }

  // Quoted phrase: dispatches per scoping. `@field:"..."` runs against one index; bare `"..."`
  // ORs the matches of all TEXT indices, except that without positions (NOOFFSETS) its words may
  // sit in different TEXT indices.
  IndexResult Search(const AstPhraseNode& node, string_view active_field) {
    if (!active_field.empty()) {
      auto* index = GetIndex<TextIndex>(active_field);
      if (node.raw.empty() && EmptyValueRejected(active_field))
        return IndexResult{};
      return index ? MatchPhraseInIndex(index, node) : IndexResult{};
    }

    auto indices = indices_->GetAllTextIndices();
    if (!node.raw.empty() && !indices.empty() && !indices.front()->StoresPositions())
      return MatchWords(indices, node.raw);

    vector<IndexResult> sub_results;
    for (auto* index : indices)
      sub_results.push_back(MatchPhraseInIndex(index, node));
    return UnifyResults(std::move(sub_results), LogicOp::OR);
  }

  // [range]: access field's numeric index
  IndexResult Search(const AstRangeNode& node, string_view active_field) {
    DCHECK(!active_field.empty());
    if (auto* index = GetIndex<NumericIndex>(active_field); index) {
      return IndexResult{index->Range(node.lo, node.hi)};
    }
    return IndexResult{};
  }

  IndexResult Search(const AstGeoNode& node, string_view active_field) {
    DCHECK(!active_field.empty());
    if (auto* index = GetIndex<GeoIndex>(active_field); index) {
      return IndexResult{index->RadiusSearch(node.lon, node.lat, node.radius, node.unit)};
    }
    return IndexResult{};
  }

  // {tags | ...}: Unify results for all tags
  IndexResult Search(const AstTagsNode& node, string_view active_field) {
    auto* tag_index = GetIndex<TagIndex>(active_field);

    // A raw "" asks for the empty tag, which only INDEXEMPTY attributes keep; {" "} is no error.
    if (rng::any_of(node.tags, [](const auto& t) { return t.affix.empty(); }) &&
        EmptyValueRejected(active_field))
      return IndexResult{};
    if (!tag_index)
      return IndexResult{};

    auto mapping = [tag_index, this](const AstTagsNode::TagValue& tag) {
      switch (tag.type) {
        case TagType::REGULAR:
          return IndexResult{tag_index->Matching(tag.affix)};
        case TagType::PREFIX:
          return CollectMatches(tag_index, tag.affix, &TagIndex::MatchPrefix);
        case TagType::SUFFIX:
          return CollectMatches(tag_index, tag.affix, &TagIndex::MatchSuffix);
        case TagType::INFIX:
          return CollectMatches(tag_index, tag.affix, &TagIndex::MatchInfix);
        case TagType::WILDCARD:
          return CollectMatches(tag_index, tag.affix, &TagIndex::MatchWildcard);
        case TagType::FUZZY:  // text only
          break;
      }
      ABSL_UNREACHABLE();
    };
    return UnifyResults(GetSubResults(node.tags, mapping), LogicOp::OR);
  }

  void SearchKnnFlat(FlatVectorIndex* vec_index, const AstKnnNode& knn, IndexResult&& sub_results) {
    knn_distances_.reserve(sub_results.ApproximateSize());
    auto cb = [&](auto* set) {
      auto info = vec_index->Info();
      for (DocId matched_doc : *set) {
        const void* vec = vec_index->Get(matched_doc);
        if (!vec)
          continue;
        float dist = VectorDistance(knn.blob.data(), vec, info.dim, info.sim, info.data_type);
        knn_distances_.emplace_back(dist, matched_doc);
      }
    };
    visit(cb, sub_results.Borrowed());

    size_t prefix_size = min(knn.limit, knn_distances_.size());
    rng::partial_sort(knn_distances_, knn_distances_.begin() + prefix_size);
    knn_distances_.resize(prefix_size);
  }

  void SearchVectorRangeFlat(FlatVectorIndex* vec_index, const AstVectorRangeNode& node,
                             vector<DocId>* out) {
    const auto& all_docs = indices_->GetAllDocs();
    auto info = vec_index->Info();
    for (DocId doc : all_docs) {
      const void* vec = vec_index->Get(doc);
      if (!vec)
        continue;
      float dist = VectorDistance(node.blob.data(), vec, info.dim, info.sim, info.data_type);
      if (dist <= static_cast<float>(node.radius)) {
        knn_scores_[doc] = dist;
        out->push_back(doc);
      }
    }
  }

  // [@field:[VECTOR_RANGE r vec]=>{$YIELD_DISTANCE_AS: alias}]:
  // Return all docs within distance radius, storing distances in knn_scores_
  IndexResult Search(const AstVectorRangeNode& node, string_view active_field) {
    DCHECK(active_field.empty());

    auto* vec_index = GetIndex<BaseVectorIndex>(node.field);
    if (!vec_index)
      return IndexResult{};

    auto info = vec_index->Info();
    const size_t width = ElementSize(info.data_type);
    if (node.blob.empty() || node.blob.size() % width != 0)
      return IndexResult{};
    const size_t qdim = node.blob.size() / width;
    if (qdim == 0)
      return IndexResult{};

    if (!(node.radius >= 0) || !std::isfinite(node.radius)) {
      error_ = absl::StrCat("VECTOR_RANGE radius must be non-negative, got: ", node.radius);
      return IndexResult{};
    }
    if (node.epsilon) {
      error_ = "EPSILON is supported only for HNSW VECTOR_RANGE";
      return IndexResult{};
    }

    if (info.dim != qdim) {
      error_ = absl::StrCat("Wrong vector index dimensions, got: ", qdim, ", expected: ", info.dim);
      return IndexResult{};
    }

    knn_scores_.clear();

    // HNSW fields are not stored in FieldIndices::indices_, so GetIndex<BaseVectorIndex> above
    // returns nullptr for HNSW before we reach this point.
    // HNSW range search support is planned separately (see hnsw_index.h).
    vector<DocId> out;
    if (auto* flat_index = dynamic_cast<FlatVectorIndex*>(vec_index); flat_index)
      SearchVectorRangeFlat(flat_index, node, &out);
    return IndexResult{std::move(out)};
  }

  // Kept out of the large iterative driver: inlining it there made negation ~12% slower.
  __attribute__((noinline)) IndexResult EvalNegate(IndexResult child) {
    if (!error_.empty())
      return IndexResult{};
    auto matched = std::move(child).Take().first;
    const auto& all = indices_->GetAllDocs();
    if (matched.empty())
      return IndexResult{vector<DocId>{all}};
    if (matched.size() == 1) {
      vector<DocId> out = all;
      auto it = rng::lower_bound(out, matched.front());
      if (it != out.end() && *it == matched.front())
        out.erase(it);
      return IndexResult{std::move(out)};
    }
    vector<DocId> out;
    out.reserve(all.size());
    rng::set_difference(all, matched, back_inserter(out));
    return IndexResult{std::move(out)};
  }

  // [KNN limit @field vec]: Compute distance from `vec` to all vectors keep closest `limit`
  // KNN over the (already evaluated) pre-filter result `sub_results`.
  IndexResult EvalKnn(const AstKnnNode& knn, string_view active_field, IndexResult sub_results) {
    DCHECK(active_field.empty());

    auto* vec_index = GetIndex<BaseVectorIndex>(knn.field);
    if (!vec_index)
      return IndexResult{};

    // A malformed/placeholder blob (empty or not a whole number of elements) yields no results
    // instead of an error. This allows tests to use dummy values like "<your_vector_blob>".
    auto info = vec_index->Info();
    const size_t width = ElementSize(info.data_type);
    if (knn.blob.empty() || knn.blob.size() % width != 0)
      return IndexResult{};
    const size_t qdim = knn.blob.size() / width;

    if (info.dim != qdim) {
      error_ = absl::StrCat("Wrong vector index dimensions, got: ", qdim, ", expected: ", info.dim);
      return IndexResult{};
    }

    knn_scores_.clear();

    if (auto flat_index = dynamic_cast<FlatVectorIndex*>(vec_index); flat_index)
      SearchKnnFlat(dynamic_cast<FlatVectorIndex*>(vec_index), knn, std::move(sub_results));

    vector<DocId> out(knn_distances_.size());
    knn_scores_.reserve(knn_distances_.size());

    // `out` carries KNN distance order; knn_scores_ is a by-id distance lookup.
    for (size_t i = 0; i < knn_distances_.size(); i++) {
      knn_scores_[knn_distances_[i].second] = knn_distances_[i].first;
      out[i] = knn_distances_[i].second;
    }

    return IndexResult{std::move(out)};
  }

  // SearchGeneric's traversal helpers. The functions are force-inlined into its hot loop; the
  // compiler's own inlining choices generate measurably slower code there.

  // A composite node whose children are being evaluated by SearchGeneric.
  struct EvalFrame {
    const AstNode* node;
    string_view field;         // active field of the children
    double weight;             // query weight of the children
    size_t results_base;       // index of the first child's result in SearchGeneric's `values`
    size_t next_operand;       // AstLogicalNode: index of the next operand to consider
    ProfileBuilder::Tp start;  // profiling start of the node
    AstNode::Type type;
  };

  // Pushes the frame of a composite node entered with `field` and returns its first child to
  // evaluate, or null if it has none.
  template <CompositeNode Node>
  __attribute__((always_inline)) const AstNode* OpenFrame(const Node& node, string_view field,
                                                          size_t results_base,
                                                          ProfileBuilder::Tp start,
                                                          vector<EvalFrame>* stack) const {
    stack->push_back({&node, field, current_weight_, results_base, 0, start, Node::kType});
    if constexpr (is_same_v<Node, AstFieldNode>) {
      DCHECK(field.empty());
      stack->back().field = node.field;
    } else if constexpr (is_same_v<Node, AstAttributeNode>) {
      stack->back().weight *= node.weight;
    }

    if constexpr (requires { node.node; })
      return node.node.get();
    else if constexpr (requires { node.filter; })
      return node.filter.get();  // optional KNN pre-filter
    else
      return NextOperand(&stack->back());
  }

  // Returns the next operand of the logical node in `frame`, or null after the last one.
  // Stopword operands are dropped: they match nothing.
  __attribute__((always_inline)) const AstNode* NextOperand(EvalFrame* frame) const {
    const auto& operands = static_cast<const AstLogicalNode&>(*frame->node).nodes;
    while (frame->next_operand < operands.size()) {
      const AstNode* operand = operands[frame->next_operand++].get();
      const auto* term = operand->As<AstTermNode>();
      if (!term || !indices_->IsStopWord(term->affix))
        return operand;
    }
    return nullptr;
  }

  // Computes the result of the node in `frame` from the results of its evaluated children.
  __attribute__((always_inline)) IndexResult CloseFrame(const EvalFrame& frame,
                                                        absl::Span<IndexResult> children) {
    switch (frame.type) {
      case AstNode::Type::NEGATE:
        return EvalNegate(std::move(children[0]));
      case AstNode::Type::FIELD:
      case AstNode::Type::ATTRIBUTE:
        return std::move(children[0]);  // pass the single child's result through
      case AstNode::Type::OPTIONAL:
        // ~ never filters: it matches all docs, and an error in its subtree fails the query.
        return IndexResult{&indices_->GetAllDocs()};
      case AstNode::Type::LOGICAL:
        return UnifyResults(children, static_cast<const AstLogicalNode&>(*frame.node).op);
      case AstNode::Type::KNN:
        return EvalKnn(static_cast<const AstKnnNode&>(*frame.node), frame.field,
                       children.empty() ? IndexResult{} : std::move(children[0]));
      default:
        DCHECK(false);  // leaves are evaluated on entry and never push frames
        return IndexResult{};
    }
  }

  // Iterative depth-first evaluation: an explicit stack keeps deep query trees off the fiber
  // stack. Leaves are evaluated on entry; composite nodes push a frame and are computed from their
  // children's results once all of them are evaluated. `top_level` exempts the root from the
  // sorted-result DCHECK.
  IndexResult SearchGeneric(const AstNode& root, string_view root_field, bool top_level = false) {
    vector<IndexResult> values;  // evaluated children of the frames on `stack`
    vector<EvalFrame> stack;     // composite ancestors of the node being evaluated
    const double root_weight = current_weight_;
    const AstNode* current = &root;  // node to enter next, or null to resume the top frame

    // Checks the sorted-result invariant and records the profile event.
    auto record = [&](const AstNode& node, ProfileBuilder::Tp start, const IndexResult& result) {
      DCHECK(
          (top_level && &node == &root) || node.Is<AstKnnNode>() || node.Is<AstGeoNode>() ||
          node.Is<AstVectorRangeNode>() ||
          visit([](auto* set) { return is_sorted(set->begin(), set->end()); }, result.Borrowed()));
      if (profile_builder_)
        profile_builder_->Finish(start, node, result);
    };

    // The root's result is returned as soon as it is known; every other result goes to `values`.
    for (;;) {
      if (current) {
        const AstNode* node = std::exchange(current, nullptr);

        // A pending error short-circuits to an empty result, unprofiled.
        if (!error_.empty()) {
          if (stack.empty())
            return IndexResult{};
          values.emplace_back();
          continue;
        }

        const string_view field = stack.empty() ? root_field : stack.back().field;
        current_weight_ = stack.empty() ? root_weight : stack.back().weight;
        const auto start = profile_builder_ ? profile_builder_->Start() : ProfileBuilder::Tp{};
        optional<IndexResult> root_result;
        VisitAst(*node, [&](const auto& typed) {
          if constexpr (CompositeNode<decay_t<decltype(typed)>>) {
            current = OpenFrame(typed, field, values.size(), start, &stack);
          } else {
            IndexResult result = Search(typed, field);
            record(*node, start, result);
            if (stack.empty())
              root_result.emplace(std::move(result));
            else
              values.push_back(std::move(result));
          }
        });
        if (root_result)
          return std::move(*root_result);
        continue;
      }

      // Logical nodes evaluate their remaining operands one at a time.
      EvalFrame& frame = stack.back();
      if (frame.type == AstNode::Type::LOGICAL) {
        if (const AstNode* operand = NextOperand(&frame)) {
          current = operand;
          continue;
        }
      }

      // All children are evaluated: leave the frame with the node's result.
      current_weight_ = stack.size() > 1 ? stack[stack.size() - 2].weight : root_weight;
      const size_t base = frame.results_base;
      IndexResult result = CloseFrame(frame, absl::MakeSpan(values).subspan(base));
      values.resize(base);
      record(*frame.node, frame.start, result);
      stack.pop_back();
      if (stack.empty())
        return result;
      values.push_back(std::move(result));
    }
  }

  SearchResult Search(const AstNode& query, size_t cuttoff_limit) {
    IndexResult result = SearchGeneric(query, "", true);

    // Extract profile if enabled
    optional<AlgorithmProfile> profile =
        profile_builder_ ? make_optional(profile_builder_->Take()) : nullopt;

    if (scorer_ && !matched_text_terms_.empty()) {
      // Score ALL matched docs and return top-K by score (not arbitrary cutoff).
      auto [out, total_size, text_scores, max_text_score] =
          TakeScoredTopK(std::move(result), cuttoff_limit);
      return SearchResult{
          total_size,     std::move(out),     std::move(knn_scores_), std::move(text_scores),
          max_text_score, std::move(profile), std::move(error_)};
    }

    auto [out, total_size] = result.Take(cuttoff_limit);
    return SearchResult{total_size, std::move(out),     std::move(knn_scores_), {},
                        0.0f,       std::move(profile), std::move(error_)};
  }

 private:
  // Cursor for sequential freq lookup in a posting list.
  // Advances forward only - amortized O(1) per doc when docs are sorted.
  struct TermCursor {
    TextIndex* index;
    size_t term_docs;
    double field_avg_doc_len;  // pre-resolved (global or local)
    double query_weight;       // post-hoc scalar (query-time $weight)
    double field_weight;       // folded into effective TF (schema TEXT WEIGHT)
    TextIndex::Container::BlockListIterator it;
    TextIndex::Container::BlockListIterator end;
  };

  // Advance cursor past entries < doc. Return freq if doc found, 0 otherwise.
  static uint32_t SeekCursor(TermCursor& c, DocId doc) {
    while (c.it != c.end && *c.it < doc)
      ++c.it;
    return (c.it != c.end && *c.it == doc) ? c.it.Freq() : 0;
  }

  // Score all matched docs via cursor-based posting list traversal and return top-K by score.
  // Total work: O(sum of posting_list_sizes) for cursors + O(N log K) for partial sort.
  std::tuple<vector<DocId>, size_t, absl::flat_hash_map<DocId, float>, float> TakeScoredTopK(
      IndexResult&& result, size_t limit) {
    auto [all_docs, total_size] = result.Take();  // all matched docs

    if (all_docs.empty())
      return std::make_tuple(vector<DocId>{}, total_size, absl::flat_hash_map<DocId, float>{},
                             0.0f);

    // Ensure sorted for cursor-based scoring
    rng::sort(all_docs);

    // Open cursors on posting lists for each matched term.
    vector<TermCursor> cursors;
    cursors.reserve(matched_text_terms_.size());
    for (const auto& matched : matched_text_terms_) {
      auto* index = matched.index;
      const auto* container = matched.container;
      if (!container)
        continue;
      string_view field_ident = index->field_ident();
      size_t term_docs =
          global_stats_ ? global_stats_->GetTermDocs(field_ident, matched.key) : container->Size();
      double avg = global_stats_ ? global_stats_->GetFieldAvgDocLen(field_ident)
                                 : index->GetFieldAvgDocLen();
      cursors.push_back({index, term_docs, avg, matched.weight, GetSchemaTextWeight(index),
                         container->begin(), container->end()});
    }

    ScoringContext ctx{global_stats_ ? global_stats_->num_docs : indices_->GetAllDocs().size()};

    // Score all docs - reuse term_infos buffer across iterations
    vector<pair<float, DocId>> scored;
    scored.reserve(all_docs.size());
    vector<ScoringTermInfo> term_infos(cursors.size());

    // Track the max score over the full matched set (before top-K trimming) so the command
    // layer can normalize BM25STD.NORM by the global max. Cheap byproduct of scoring.
    float max_text_score = 0.0f;
    for (DocId doc : all_docs) {
      for (size_t t = 0; t < cursors.size(); t++) {
        term_infos[t].term_docs = cursors[t].term_docs;
        term_infos[t].term_freq = SeekCursor(cursors[t], doc);
        if (cursors[t].index) {
          term_infos[t].field_doc_len = cursors[t].index->GetFieldDocLength(doc);
          term_infos[t].field_avg_doc_len = cursors[t].field_avg_doc_len;
        }
        term_infos[t].query_weight = cursors[t].query_weight;
        term_infos[t].field_weight = cursors[t].field_weight;
      }
      float score = static_cast<float>(ScoreDocument(*scorer_, ctx, term_infos));
      max_text_score = max(max_text_score, score);
      scored.emplace_back(score, doc);
    }

    // Top-K by score (skip sort when no actual cutoff, e.g. FT.AGGREGATE)
    size_t k = min(limit, scored.size());
    if (k < scored.size()) {
      rng::partial_sort(scored, scored.begin() + k, greater<>());
      scored.resize(k);
    }

    // `out` carries score order; text_scores is a by-id score lookup.
    vector<DocId> out;
    absl::flat_hash_map<DocId, float> text_scores;
    out.reserve(k);
    text_scores.reserve(k);
    for (auto& [score, doc] : scored) {
      out.push_back(doc);
      text_scores[doc] = score;
    }

    return std::make_tuple(std::move(out), total_size, std::move(text_scores), max_text_score);
  }

  double GetSchemaTextWeight(TextIndex* index) const {
    string_view field_ident = index->field_ident();
    auto it = indices_->GetSchema().fields.find(field_ident);
    if (it == indices_->GetSchema().fields.end() || it->second.type != SchemaField::TEXT)
      return 1.0;
    return std::get<SchemaField::TextParams>(it->second.special_params).weight;
  }

  // Registers the posting list a query leaf matched under the key the shard stats use for it.
  // An absent term registers a null list: scoring still runs, so ties are broken by key.
  void AddMatchedTerm(TextIndex* index, string key, const TextIndex::Container* container) {
    auto [it, inserted] =
        matched_terms_index_.try_emplace(std::make_pair(index, key), matched_text_terms_.size());
    if (inserted) {
      matched_text_terms_.push_back({index, std::move(key), container, current_weight_});
    } else {
      matched_text_terms_[it->second].weight += current_weight_;
    }
  }

  const FieldIndices* indices_;
  optional<ScorerSpec> scorer_;
  const GlobalScoringStats* global_stats_ = nullptr;
  double current_weight_ = 1.0;

  string error_;
  optional<ProfileBuilder> profile_builder_;

  absl::flat_hash_map<DocId, float> knn_scores_;
  vector<pair<float, DocId>> knn_distances_;

  struct MatchedTextTerm {
    TextIndex* index;
    string key;
    const TextIndex::Container* container;
    double weight;
  };

  // Tracked posting lists for scoring. Repeated query occurrences accumulate weight per
  // (TextIndex*, key); individual expansion sites still dedupe their own synonym aliases.
  vector<MatchedTextTerm> matched_text_terms_;
  absl::flat_hash_map<pair<TextIndex*, string>, size_t> matched_terms_index_;
};

#ifndef __clang__
#pragma GCC diagnostic pop
#endif

// Walks the AST to collect per-(field, term) and per-field stats for the
// scoring phase.
struct StatsCollector {
  explicit StatsCollector(const FieldIndices* indices) : indices_{indices} {
    stats_.num_docs = indices_->GetAllDocs().size();
  }

  ShardScoringStats Take() && {
    return std::move(stats_);
  }

  // Iterative DFS (explicit stack keeps deep trees off the fiber stack): composite nodes enqueue
  // their children, leaves record stats.
  void Walk(const AstNode& root, string_view root_field) {
    absl::InlinedVector<pair<const AstNode*, string_view>, 4> stack{{&root, root_field}};
    while (!stack.empty()) {
      auto [node, active_field] = stack.back();
      stack.pop_back();

      VisitAst(*node, [this, &stack, active_field](const auto& inner) {
        size_t before = stack.size();
        ForEachChild(inner, active_field, [&](const AstNode& child, string_view field) {
          // BasicSearch drops stopword operands of AND/OR only (a stopword elsewhere is searched,
          // for example through its synonym group), so the stats follow the same rule.
          if constexpr (std::is_same_v<std::decay_t<decltype(inner)>, AstLogicalNode>) {
            if (const auto* term = child.As<AstTermNode>();
                term && indices_->IsStopWord(term->affix))
              return;
          }
          stack.emplace_back(&child, field);
        });
        if (stack.size() == before)
          VisitLeaf(inner, active_field);
      });
    }
  }

 private:
  // Catch-all for leaves that don't reference text terms; specific overloads below win.
  template <typename T> void VisitLeaf(const T&, string_view) {
  }

  void VisitLeaf(const AstTermNode& node, string_view active_field) {
    // Same cursors as BasicSearch: the term's own posting list plus one per group token.
    absl::Span<const string> group_tokens =
        SynonymTokens(indices_, una::cases::to_lowercase_utf8(node.affix));
    ForEachTextIndex(active_field, [&](TextIndex* idx) {
      Record(idx, TermKey(idx, node.affix), idx->Matching(node.affix));
      for (const string& group_token : group_tokens)
        Record(idx, group_token, idx->Matching(group_token, /*strip_whitespace=*/false));
    });
  }

  template <TagType T> void VisitLeaf(const AstAffixNode<T>& node, string_view active_field) {
    static_assert(T != TagType::REGULAR);
    vector<string_view> group_tokens;
    if (const Synonyms* syn = indices_->GetSynonyms(); syn)
      group_tokens = GroupTokensForAffix(*syn, node);
    ForEachTextIndex(active_field, [&](TextIndex* idx) {
      RecordField(idx);
      auto cb = [this, idx](string_view term, const auto* container) {
        if (SynonymTokens(indices_, term).empty())
          Record(idx, string{term}, container);
      };
      if constexpr (T == TagType::PREFIX)
        idx->MatchPrefixWithTerm(node.affix, cb);
      else if constexpr (T == TagType::SUFFIX)
        idx->MatchSuffixWithTerm(node.affix, cb);
      else if constexpr (T == TagType::INFIX)
        idx->MatchInfixWithTerm(node.affix, cb);
      else if constexpr (T == TagType::WILDCARD)
        idx->MatchWildcardWithTerm(node.affix, cb);
      else if constexpr (T == TagType::FUZZY)
        idx->MatchFuzzyWithTerm(node.affix, node.distance, cb);

      // Grouped terms are scored through their group tokens (mirrors BasicSearch).
      for (string_view group_token : group_tokens)
        Record(idx, string{group_token}, idx->Matching(group_token, /*strip_whitespace=*/false));
    });
  }

  void VisitLeaf(const AstPhraseNode& node, string_view active_field) {
    ForEachTextIndex(active_field, [&](TextIndex* idx) {
      for (const string& term : idx->TokenizePhraseQuery(node.raw))
        Record(idx, term, idx->MatchingNoStem(term));
    });
  }

  // All text indices for an empty field, else the named one if it is a text index.
  template <typename F> void ForEachTextIndex(string_view active_field, F&& f) {
    if (active_field.empty()) {
      for (auto* idx : indices_->GetAllTextIndices())
        f(idx);
    } else if (auto* idx = indices_->GetTextIndex(active_field); idx) {
      f(idx);
    }
  }

  // Field stats are summed over shards, so a shard reports them even when the query reaches no
  // term of the field on it (an affix walk may match nothing locally).
  void RecordField(TextIndex* idx) {
    string_view field_ident = idx->field_ident();
    if (field_ident.empty())
      return;
    auto [it, inserted] =
        stats_.field_stats.try_emplace(string{field_ident}, ShardScoringStats::FieldStats{});
    if (inserted) {
      it->second.num_docs = idx->GetFieldNumDocs();
      it->second.total_docs_len = idx->GetFieldTotalDocsLen();
    }
  }

  // Same (key, posting list) pairs as BasicSearch::AddMatchedTerm, so the global stats describe
  // the lists the scoring cursors read.
  void Record(TextIndex* idx, string key, const TextIndex::Container* container) {
    string_view field_ident = idx->field_ident();
    if (field_ident.empty())
      return;
    if (!seen_.emplace(idx, key).second)
      return;
    RecordField(idx);
    stats_.term_stats[string{field_ident}][std::move(key)] = container ? container->Size() : 0;
  }

  const FieldIndices* indices_;
  ShardScoringStats stats_;
  absl::flat_hash_set<pair<TextIndex*, string>> seen_;
};

}  // namespace

AstExpr OptionalNumericFilter::Node(std::string field) {
  return make_unique<AstFieldNode>("@" + field, make_unique<AstRangeNode>(lo_, false, hi_, false));
}

const SchemaField* Schema::Find(string_view alias) const {
  auto it = fields.find(alias);
  return it != fields.end() ? &it->second : nullptr;
}

Schema::Attribute Schema::FindByIdentifier(string_view identifier) const {
  Attribute best{{}, nullptr};
  for (const auto& [alias, field] : fields) {
    if (field.identifier == identifier && (!best.second || field.StandsBefore(*best.second)))
      best = {alias, &field};
  }
  return best;
}

Schema::OrderedFields Schema::Ordered() const {
  auto attributes = fields | std::views::transform([](const auto& kv) {
                      return OrderedFields::value_type{kv.first, &kv.second};
                    });
  OrderedFields out(attributes.begin(), attributes.end());
  rng::sort(out, [](const auto& l, const auto& r) {
    return std::tie(l.second->number, l.first) < std::tie(r.second->number, r.first);
  });
  return out;
}

IndicesOptions::IndicesOptions() {
  static absl::flat_hash_set<std::string> kDefaultStopwords{
      "a",    "is",    "the",  "an",    "and",   "are",  "as",   "at", "be",  "but",  "by",
      "for",  "if",    "in",   "into",  "it",    "no",   "not",  "of", "on",  "or",   "such",
      "that", "their", "then", "there", "these", "they", "this", "to", "was", "will", "with"};

  stopwords = kDefaultStopwords;
}

DocBitMatrix::DocBitMatrix(size_t rows, PMR_NS::memory_resource* mr) : rows_{rows}, words_{mr} {
}

void DocBitMatrix::Set(size_t row, DocId doc) {
  const size_t block = doc / kDocsPerWord * rows_;
  if (block >= words_.size())
    words_.resize(block + rows_);
  words_[block + row] |= Bit(doc);
}

void DocBitMatrix::Clear(DocId doc) {
  const size_t block = doc / kDocsPerWord * rows_;
  for (size_t i = block; i < min(block + rows_, words_.size()); i++)
    words_[i] &= ~Bit(doc);
}

vector<DocId> DocBitMatrix::Row(size_t row) const {
  vector<DocId> docs;
  for (size_t i = row, first = 0; i < words_.size(); i += rows_, first += kDocsPerWord) {
    for (uint64_t bits = words_[i]; bits; bits &= bits - 1)
      docs.push_back(static_cast<DocId>(first + std::countr_zero(bits)));
  }
  return docs;
}

FieldIndices::FieldIndices(const Schema& schema, const IndicesOptions& options,
                           PMR_NS::memory_resource* mr, const Synonyms* synonyms)
    : schema_{schema}, options_{options}, missing_docs_{0, mr}, synonyms_{synonyms} {
  CreateIndices(mr);
  CreateSortIndices();
}

void FieldIndices::CreateIndices(PMR_NS::memory_resource* mr) {
  for (const auto& [alias, field] : schema_.Ordered()) {
    if (field->flags & SchemaField::NOINDEX)
      continue;
    if (field->flags & SchemaField::INDEXMISSING)
      missing_fields_.push_back(field);
    if (auto index = CreateIndex(alias, *field, mr); index) {
      add_list_.emplace_back(field->identifier, index.get());
      indices_[alias] = std::move(index);
    }
  }
  missing_docs_ = DocBitMatrix{missing_fields_.size(), mr};
}

unique_ptr<BaseIndex> FieldIndices::CreateIndex(string_view alias, const SchemaField& field,
                                                PMR_NS::memory_resource* mr) {
  switch (field.type) {
    case SchemaField::TEXT: {
      const auto& tparams = std::get<SchemaField::TextParams>(field.special_params);
      auto idx = make_unique<TextIndex>(mr, &options_.stopwords, synonyms_, tparams.with_suffixtrie,
                                        tparams.no_stem, schema_.default_language,
                                        schema_.language_field, !options_.no_offsets,
                                        (field.flags & SchemaField::INDEXEMPTY) != 0);
      idx->set_field_ident(alias);  // scoring stats and the schema weight are per attribute
      text_indices_.push_back(idx.get());
      return idx;
    }
    case SchemaField::NUMERIC: {
      const auto& nparams = std::get<SchemaField::NumericParams>(field.special_params);
      return make_unique<NumericIndex>(nparams.block_size, mr);
    }
    case SchemaField::TAG:
      return make_unique<TagIndex>(mr, std::get<SchemaField::TagParams>(field.special_params),
                                   (field.flags & SchemaField::INDEXEMPTY) != 0);
    case SchemaField::VECTOR: {
      const auto& vparams = std::get<SchemaField::VectorParams>(field.special_params);
      if (vparams.use_hnsw)  // served by the global HNSW index
        return nullptr;
      return make_unique<FlatVectorIndex>(vparams, mr);
    }
    case SchemaField::GEO:
      return make_unique<GeoIndex>(mr);
  }
  return nullptr;
}

void FieldIndices::CreateSortIndices() {
  for (const auto& [alias, field] : schema_.Ordered()) {
    if (!(field->flags & SchemaField::SORTABLE))
      continue;
    if (auto index = CreateSortIndex(*field); index) {
      add_list_.emplace_back(field->identifier, index.get());
      sort_indices_[alias] = std::move(index);
    }
  }
}

unique_ptr<BaseSortIndex> FieldIndices::CreateSortIndex(const SchemaField& field) {
  switch (field.type) {
    case SchemaField::TAG:
    case SchemaField::TEXT:
      return make_unique<StringSortIndex>();
    case SchemaField::NUMERIC:
      return make_unique<NumericSortIndex>();
    case SchemaField::VECTOR:
    case SchemaField::GEO:
      return nullptr;
  }
  return nullptr;
}

bool FieldIndices::Add(DocId doc, const DocumentAccessor& access) {
  size_t added = 0;
  for (; added < add_list_.size(); added++) {
    auto& [identifier, index] = add_list_[added];
    if (!index->Add(doc, access, identifier))
      break;
  }

  if (added < add_list_.size()) {  // all or nothing: roll back what was added
    for (size_t i = 0; i < added; i++)
      add_list_[i].second->Remove(doc, access, add_list_[i].first);
    return false;
  }

  for (size_t row = 0; row < missing_fields_.size(); row++) {
    if (access.IsFieldMissing(missing_fields_[row]->identifier))
      missing_docs_.Set(row, doc);
  }
  all_ids_.insert(rng::upper_bound(all_ids_, doc), doc);
  return true;
}

void FieldIndices::Remove(DocId doc, const DocumentAccessor& access) {
  auto it = rng::lower_bound(all_ids_, doc);
  if (it == all_ids_.end() || *it != doc) {
    // During index restoration CursorLoop may not have indexed this document
    // yet, so it is absent from all_ids_. Nothing to remove.
    return;
  }

  for (auto& [identifier, index] : add_list_)
    index->Remove(doc, access, identifier);
  missing_docs_.Clear(doc);

  all_ids_.erase(it);
}

vector<DocId> FieldIndices::GetMissingDocs(const SchemaField& field) const {
  const size_t row = rng::find(missing_fields_, &field) - missing_fields_.begin();
  DCHECK_LT(row, missing_fields_.size());
  vector<DocId> docs = missing_docs_.Row(row);
  DCHECK(rng::includes(all_ids_, docs));
  return docs;
}

BaseIndex* FieldIndices::GetIndex(string_view field) const {
  auto it = indices_.find(field);
  return it != indices_.end() ? it->second.get() : nullptr;
}

BaseSortIndex* FieldIndices::GetSortIndex(string_view field) const {
  auto it = sort_indices_.find(field);
  return it != sort_indices_.end() ? it->second.get() : nullptr;
}

TextIndex* FieldIndices::GetTextIndex(string_view field) const {
  auto it = schema_.fields.find(field);
  if (it == schema_.fields.end() || it->second.type != SchemaField::TEXT)
    return nullptr;
  return static_cast<TextIndex*>(GetIndex(field));  // CreateIndex builds a TextIndex for TEXT
}

absl::Span<TextIndex* const> FieldIndices::GetAllTextIndices() const {
  return text_indices_;
}

const vector<DocId>& FieldIndices::GetAllDocs() const {
  return all_ids_;
}

size_t FieldIndices::GetNonPmrMemoryUsage() const {
  // all_ids_ scales with document count — the dominant untracked cost.
  size_t mem = all_ids_.capacity() * sizeof(DocId);
  // Hash map bucket arrays scale with field count (typically small).
  constexpr size_t kIndicesSlotSize = sizeof(decltype(indices_)::value_type) + 1;
  constexpr size_t kSortSlotSize = sizeof(decltype(sort_indices_)::value_type) + 1;
  mem += indices_.bucket_count() * kIndicesSlotSize;
  mem += sort_indices_.bucket_count() * kSortSlotSize;
  // The field lists leave their inline storage only for schemas with more than 16 fields.
  if (add_list_.size() > 16)
    mem += add_list_.capacity() * sizeof(add_list_[0]);
  if (text_indices_.size() > 16)
    mem += text_indices_.capacity() * sizeof(text_indices_[0]);
  mem += missing_fields_.capacity() * sizeof(missing_fields_[0]);
  return mem;
}

const Schema& FieldIndices::GetSchema() const {
  return schema_;
}

SortableValue FieldIndices::GetSortIndexValue(DocId doc, std::string_view alias) const {
  auto it = sort_indices_.find(alias);
  DCHECK(it != sort_indices_.end());
  return it->second->Lookup(doc);
}

void FieldIndices::FinalizeInitialization(size_t* done) {
  for (auto& [field, index] : indices_) {
    index->FinalizeInitialization(done);
  }
}

std::optional<size_t> FieldIndices::FinalizeWork() const {
  std::optional<size_t> work;
  for (const auto& [field, index] : indices_) {
    if (auto index_work = index->FinalizeWork())
      work = work.value_or(0) + *index_work;
  }
  return work;
}

DefragmentResult FieldIndices::Defragment(PageUsage* page_usage) {
  auto defrag = [&](auto& indices, string* key) {
    DefragmentMap dm{indices, key};
    return dm.Defragment(page_usage);
  };

  DefragmentResult result = defrag(indices_, &next_defrag_field_);
  result.Merge(defrag(sort_indices_, &next_defrag_sort_field_));
  return result;
}

const Synonyms* FieldIndices::GetSynonyms() const {
  return synonyms_;
}

bool FieldIndices::IsStopWord(std::string_view term) const {
  if (options_.stopwords.empty())
    return false;
  return options_.stopwords.contains(una::cases::to_lowercase_utf8(term));
}

SearchAlgorithm::SearchAlgorithm() = default;
SearchAlgorithm::~SearchAlgorithm() = default;

bool SearchAlgorithm::Init(string_view query, const QueryParams* params,
                           const OptionalFilters* filters) {
  try {
    query_ = ParseQuery(query, params, filters);
  } catch (const Parser::syntax_error& se) {
    LOG(INFO) << "Failed to parse query \"" << query << "\":" << se.what();
    return false;
  } catch (...) {
    LOG_EVERY_T(INFO, 10) << "Unexpected query parser error \"" << query << "\"";
    return false;
  }

  if (!query_) {
    LOG_EVERY_T(INFO, 10) << "Empty result after parsing query \"" << query << "\"";
    return false;
  }

  return true;
}

SearchResult SearchAlgorithm::Search(const FieldIndices* index, size_t cuttoff_limit,
                                     const GlobalScoringStats* global_stats) const {
  DCHECK(query_);

  auto bs = BasicSearch{index, scorer_, global_stats};
  if (profiling_enabled_)
    bs.EnableProfiling();
  return bs.Search(*query_, cuttoff_limit);
}

ShardScoringStats SearchAlgorithm::CollectScoringStats(const FieldIndices* index) const {
  DCHECK(query_);
  StatsCollector collector{index};
  collector.Walk(*query_, "");
  return std::move(collector).Take();
}

std::optional<KnnScoreSortOption> SearchAlgorithm::GetKnnScoreSortOption() const {
  // HNSW KNN query
  if (knn_hnsw_score_sort_option_) {
    return knn_hnsw_score_sort_option_;
  }

  // FLAT KNN query
  if (auto* knn = GetKnnNode(); knn)
    return KnnScoreSortOption{string_view{knn->score_alias}, knn->limit};

  return nullopt;
}

bool SearchAlgorithm::IsKnnQuery() const {
  return GetKnnNode() != nullptr;
}

AstKnnNode* SearchAlgorithm::GetKnnNode() const {
  return query_ ? query_->As<AstKnnNode>() : nullptr;
}

AstExpr SearchAlgorithm::PopKnnNode() {
  if (auto* knn = GetKnnNode(); knn) {
    // Save knn score sort option
    knn_hnsw_score_sort_option_ = KnnScoreSortOption{string_view{knn->score_alias}, knn->limit};
    auto node = std::move(query_);
    if (!knn->filter->Is<AstStarNode>())
      query_.swap(knn->filter);
    return node;
  }
  LOG(DFATAL) << "Should not reach here";
  return nullptr;
}

void SearchAlgorithm::EnableProfiling() {
  profiling_enabled_ = true;
}

void SearchAlgorithm::SetScorer(ScorerSpec scorer) {
  scorer_ = scorer;
}

// Invokes `cb` on every node in pre-order DFS, iteratively (deep trees must not overflow the
// stack).
template <typename F> void WalkAst(const AstNode& root, const F& cb) {
  absl::InlinedVector<const AstNode*, 4> stack{&root};
  while (!stack.empty()) {
    const AstNode* node = stack.back();
    stack.pop_back();
    cb(*node);
    size_t before = stack.size();
    ForEachChild(*node, {}, [&](const AstNode& child, string_view) { stack.push_back(&child); });
    rng::reverse(stack.begin() + before, stack.end());  // restore left-to-right order
  }
}

vector<const AstVectorRangeNode*> SearchAlgorithm::CollectVectorRangeNodes() const {
  vector<const AstVectorRangeNode*> out;
  if (query_) {
    WalkAst(*query_, [&out](const AstNode& node) {
      if (auto* r = node.As<AstVectorRangeNode>())
        out.push_back(r);
    });
  }
  return out;
}

const AstVectorRangeNode* SearchAlgorithm::GetVectorRangeNode() const {
  auto all = CollectVectorRangeNodes();
  return all.empty() ? nullptr : all.front();
}

bool SearchAlgorithm::IsBareVectorRange() const {
  DCHECK(query_);
  return query_->Is<AstVectorRangeNode>();
}

bool SearchAlgorithm::IsAndedVectorRange() const {
  DCHECK(query_);
  auto* logical = query_->As<AstLogicalNode>();
  if (!logical || logical->op != AstLogicalNode::AND)
    return false;
  return rng::any_of(logical->nodes, [](const AstExpr& n) { return n->Is<AstVectorRangeNode>(); });
}

AstExpr SearchAlgorithm::ExtractVectorRangeAsPrefilter() {
  auto* logical = query_->As<AstLogicalNode>();
  DCHECK(logical && logical->op == AstLogicalNode::AND);
  for (auto& child : logical->nodes) {
    if (child->Is<AstVectorRangeNode>()) {
      auto extracted = std::move(child);
      child = make_unique<AstStarNode>();  // match-all in its place, leaving query_ as the pure
                                           // pre-filter
      return extracted;
    }
  }
  LOG(DFATAL) << "ExtractVectorRangeAsPrefilter called without an AND-ed VECTOR_RANGE";
  return nullptr;
}

}  // namespace dfly::search
