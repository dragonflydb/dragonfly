// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "src/core/json/path.h"

#include <absl/algorithm/container.h>
#include <absl/container/flat_hash_set.h>
#include <absl/strings/str_cat.h>
#include <absl/types/span.h>

#include "base/logging.h"
#include "core/json/detail/jsoncons_dfs.h"
#include "core/json/jsonpath_grammar.hh"
#include "src/core/json/driver.h"
#include "src/core/overloaded.h"

using namespace std;
using nonstd::make_unexpected;

namespace dfly::json {

using detail::Dfs;

namespace {

class JsonPathDriver : public json::Driver {
 public:
  string msg;
  void Error(const json::location& l, const std::string& msg) final {
    this->msg = absl::StrCat("Error: ", msg);
  }
};

bool IsContainer(const JsonType& val) {
  return val.is_object() || val.is_array();
}

// Returns a check for the matches that can hold other ones: containers above the deepest match.
auto MayHoldOthers(const PathMatches& matches) {
  uint32_t deepest = 0;
  for (const PathMatch& match : matches)
    deepest = max(deepest, match.level);

  return [deepest](const PathMatch& match) {
    return match.level < deepest && IsContainer(*match.val);
  };
}

using ValueSet = absl::flat_hash_set<const JsonType*>;

ValueSet GetValues(const PathMatches& matches) {
  ValueSet vals;
  vals.reserve(matches.size());
  for (const PathMatch& match : matches)
    vals.insert(match.val);
  return vals;
}

// An index in an array, a key in an object or the address of an outermost match.
using Step = variant<size_t, JsonType::key_type, JsonType*>;

// A value nested in another one.
struct NestedValue {
  const JsonType* val;
  const JsonType* holder;  // the container that holds it
  size_t pos;              // position in the holder
  uint32_t level;          // nesting depth, the outer value is at 0

  Step GetStep() const {
    return holder->is_object() ? Step{holder->object_range().begin()[pos].key()} : Step{pos};
  }
};

// Calls `cb` for every value nested in `json`, a container after its content.
void VisitNested(const JsonType& json, absl::FunctionRef<void(const NestedValue&)> cb) {
  // The values on the way to the current one, each with the position of the next value in it.
  absl::InlinedVector<pair<const JsonType*, size_t>, 8> way{{&json, 0}};

  while (true) {
    auto [val, next] = way.back();
    if (next < val->size()) {
      way.emplace_back(&val->at(next), 0);
      continue;
    }

    way.pop_back();
    if (way.empty())
      return;

    auto& [holder, pos] = way.back();
    cb({val, holder, pos++, uint32_t(way.size())});
  }
}

// An outermost match on level 0 or a place inside it. The address of a nested value is lost once
// the outer value changes.
struct NestedPlace {
  Step step;
  uint32_t level;
  bool is_match;  // otherwise it is a container that leads to a match
};

using NestedPlaces = absl::InlinedVector<NestedPlace, 4>;

// Takes the values nested in `json` out of `matched`. Adds the way to each of them to `places`, a
// container after its content.
void TakeNested(const JsonType& json, ValueSet* matched, NestedPlaces* places) {
  VisitNested(json, [&](const NestedValue& nested) {
    bool is_match = matched->erase(nested.val);

    // The last place is deeper only if it is inside this value.
    if (is_match || (!places->empty() && places->back().level > nested.level))
      places->push_back({nested.GetStep(), nested.level, is_match});
  });
}

// Returns the value that `step` leads to from the end of `way`, or null if it is gone.
JsonType* FindValue(absl::Span<JsonType* const> way, const Step& step) {
  if (auto* match = get_if<JsonType*>(&step))
    return *match;

  JsonType* holder = way.back();
  if (!holder)
    return nullptr;

  if (auto* key = get_if<JsonType::key_type>(&step))
    return holder->contains(*key) ? &holder->at(*key) : nullptr;

  size_t index = get<size_t>(step);
  return holder->is_array() && index < holder->size() ? &holder->at(index) : nullptr;
}

}  // namespace

const char* SegmentName(SegmentType type) {
  switch (type) {
    case SegmentType::IDENTIFIER:
      return "IDENTIFIER";
    case SegmentType::INDEX:
      return "INDEX";
    case SegmentType::WILDCARD:
      return "WILDCARD";
    case SegmentType::DESCENT:
      return "DESCENT";
    case SegmentType::FUNCTION:
      return "FUNCTION";
  }
  return nullptr;
}

IndexExpr IndexExpr::Normalize(size_t array_len) const {
  if (array_len == 0)
    return IndexExpr(1, 0);  // empty range.

  IndexExpr res = *this;
  auto wrap = [array_len](int negative) {
    unsigned positive = -negative;
    return positive > array_len ? 0 : array_len - positive;
  };

  if (res.second >= int(array_len)) {
    res.second = array_len - 1;
  } else if (res.second < 0) {
    res.second = wrap(res.second);
    DCHECK_GE(res.second, 0);
  }
  if (res.first < 0) {
    res.first = wrap(res.first);
    DCHECK_GE(res.first, 0);
  }
  return res;
}

void PathSegment::Evaluate(const JsonType& json) const {
  CHECK(type() == SegmentType::FUNCTION);
  AggFunction* func = std::get<shared_ptr<AggFunction>>(value_).get();
  CHECK(func);
  func->Apply(json);
}

AggFunction::Result PathSegment::GetResult() const {
  CHECK(type() == SegmentType::FUNCTION);
  const auto& func = std::get<shared_ptr<AggFunction>>(value_).get();
  CHECK(func);
  return func->GetResult();
}

void EvaluatePath(const Path& path, const JsonType& json, PathCallback callback) {
  if (path.empty()) {  // root node
    callback(nullopt, json);
    return;
  }

  if (path.front().type() != SegmentType::FUNCTION) {
    Dfs::Traverse(path, json, std::move(callback));
    return;
  }

  // Handling the case of `func($.somepath)`
  // We pass our own callback to gather all the results and then call the function.
  JsonType result(JsonType::null());
  absl::Span<const PathSegment> path_tail(path.data() + 1, path.size() - 1);

  const PathSegment& func_segment = path.front();

  if (path_tail.empty()) {
    LOG(DFATAL) << "Invalid path";  // parser should not allow this.
  } else {
    Dfs::Traverse(path_tail, json, [&](auto, const JsonType& val) { func_segment.Evaluate(val); });
  }

  AggFunction::Result res = func_segment.GetResult();
  JsonType val = visit(  // Transform the result to JsonType.
      Overloaded{
          [](monostate) { return JsonType::null(); },
          [&](double d) { return JsonType(d); },

          [&](int64_t i) { return JsonType(i); },
      },
      res);
  callback(nullopt, val);
}

nonstd::expected<json::Path, string> ParsePath(string_view path) {
  if (path.size() > 8192)
    return nonstd::make_unexpected("Path too long");

  VLOG(2) << "Parsing path: " << path;

  JsonPathDriver driver;
  Parser parser(&driver);

  driver.SetInput(string(path));
  int res = parser();
  if (res != 0) {
    return nonstd::make_unexpected(driver.msg);
  }

  return driver.TakePath();
}

PathMatches FindMatches(const Path& path, JsonType* json) {
  if (path.empty())
    return {{json, 0, 0}};

  PathMatches matches;
  Dfs::VisitMatches(path, json, [&](absl::Span<JsonType> vals, uint32_t level) {
    matches.reserve(matches.size() + vals.size());
    for (JsonType& val : vals) {
      uint32_t pos = matches.size();
      matches.push_back({&val, level, pos});
    }
  });
  return matches;
}

void MutateInnerFirst(PathMatches* matches, absl::FunctionRef<void(const PathMatch&)> change) {
  if (absl::c_any_of(*matches, MayHoldOthers(*matches))) {
    // A repeated match stays on its level, so its changes keep the document order.
    absl::c_sort(*matches, [](const PathMatch& l, const PathMatch& r) {
      return l.level != r.level ? l.level > r.level : l.pos < r.pos;
    });
  }

  for (const PathMatch& match : *matches)
    change(match);
}

void MutateOuterFirst(PathMatches* matches, absl::FunctionRef<void(JsonType*)> change) {
  auto may_hold_others = MayHoldOthers(*matches);
  if (absl::c_none_of(*matches, may_hold_others)) {
    for (const PathMatch& match : *matches)
      change(match.val);
    return;
  }

  absl::c_sort(*matches, [](const PathMatch& l, const PathMatch& r) { return l.level < r.level; });
  ValueSet matched = GetValues(*matches);

  NestedPlaces places;
  places.reserve(matched.size());
  for (const PathMatch& match : *matches) {
    // Skip a value that is matched once more or is nested in another match.
    if (!matched.erase(match.val))
      continue;

    if (may_hold_others(match))
      TakeNested(*match.val, &matched, &places);
    places.push_back({match.val, 0, true});
  }
  absl::c_reverse(places);

  // The current values on the way to the place, null if they are gone. Allocated before the first
  // change, so a bad_alloc can't leave the matches half changed.
  absl::InlinedVector<JsonType*, 8> way;
  way.reserve(matches->back().level + 1);

  for (const NestedPlace& place : places) {
    way.resize(place.level);
    way.push_back(FindValue(way, place.step));
    if (place.is_match && way.back())
      change(way.back());
  }
}

void MutateOutermost(PathMatches* matches, absl::FunctionRef<void(JsonType*)> change) {
  auto may_hold_others = MayHoldOthers(*matches);
  if (absl::c_any_of(*matches, may_hold_others)) {
    ValueSet outer = GetValues(*matches);
    for (const PathMatch& match : *matches) {
      if (may_hold_others(match) && outer.contains(match.val))
        VisitNested(*match.val, [&](const NestedValue& nested) { outer.erase(nested.val); });
    }

    absl::erase_if(*matches, [&](const PathMatch& match) { return !outer.contains(match.val); });
  }

  for (const PathMatch& match : *matches)
    change(match.val);
}

bool TryMutateInPlace(const Path& path, JsonType* json,
                      absl::FunctionRef<void(absl::Span<JsonType>)> change) {
  auto is_descent = [](const PathSegment& s) { return s.type() == SegmentType::DESCENT; };
  if (absl::c_any_of(path, is_descent))
    return false;

  if (path.empty())
    change({json, 1});
  else
    Dfs::VisitMatches(path, json, [&](absl::Span<JsonType> vals, uint32_t) { change(vals); });
  return true;
}

unsigned DeletePath(const Path& path, JsonType* json) {
  if (path.empty()) {
    // For empty path, we cannot delete the root JSON itself within this function
    // as it would require modifying the pointer itself. Return 0 for no deletion.
    return 0;
  }

  Dfs dfs = Dfs::Delete(path, json);
  return dfs.matches();
}

}  // namespace dfly::json
