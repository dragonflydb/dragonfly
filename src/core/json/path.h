// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <absl/types/span.h>

#include <climits>
#include <nonstd/expected.hpp>
#include <string>
#include <variant>
#include <vector>

#include "core/json/json_object.h"

namespace dfly::json {

enum class SegmentType {
  IDENTIFIER = 1,  // $.identifier
  INDEX = 2,       // $.array[index_expr]
  WILDCARD = 3,    // $.*
  DESCENT = 4,     // $..identifier
  FUNCTION = 5,    // max($.prices[*])
};

const char* SegmentName(SegmentType type);

class AggFunction {
 public:
  using Result = std::variant<std::monostate, double, int64_t>;
  virtual ~AggFunction() {
  }

  void Apply(const JsonType& src) {
    if (valid_ != 0)
      valid_ = ApplyImpl(src);
  }

  // returns null if Apply was not called or ApplyImpl failed.
  Result GetResult() const {
    return valid_ == 1 ? GetResultImpl() : Result{};
  }

 protected:
  virtual bool ApplyImpl(const JsonType& src) = 0;
  virtual Result GetResultImpl() const = 0;

  int valid_ = -1;
};

// Bracket index representation, IndexExpr is a closed range, i.e. both ends are inclusive.
// Single index is: <I, I>, wildcard: <0, INT_MAX>,
// [begin:end): <begin, end - 1>
// IndexExpr is 0-based, with negative indices referring to the array size of the applied object.
struct IndexExpr : public std::pair<int, int> {
  bool Empty() const {
    return first > second;
  }

  static IndexExpr All() {
    return IndexExpr{0, INT_MAX};
  }

  using pair::pair;

  // Returns subrange with length `array_len`.
  IndexExpr Normalize(size_t array_len) const;

  // Returns IndexExpr representing [left_closed, right_open) range.
  static IndexExpr HalfOpen(int left_closed, int right_open) {
    return IndexExpr(left_closed, right_open - 1);
  }
};

class PathSegment {
 public:
  PathSegment() : PathSegment(SegmentType::IDENTIFIER) {
  }

  PathSegment(SegmentType type, std::string identifier = std::string())
      : type_(type), value_(std::move(identifier)) {
  }

  PathSegment(SegmentType type, IndexExpr index) : type_(type), value_(index) {
  }

  explicit PathSegment(std::shared_ptr<AggFunction> func)
      : type_(SegmentType::FUNCTION), value_(std::move(func)) {
  }

  SegmentType type() const {
    return type_;
  }

  const std::string& identifier() const {
    return std::get<std::string>(value_);
  }

  IndexExpr index() const {
    return std::get<IndexExpr>(value_);
  }

  void Evaluate(const JsonType& json) const;
  AggFunction::Result GetResult() const;

 private:
  SegmentType type_;

  // shared_ptr to preserve copy semantics.
  std::variant<std::string, IndexExpr, std::shared_ptr<AggFunction>> value_;
};

using Path = std::vector<PathSegment>;

// Passes the key name for object fields or nullopt for array elements.
// The second argument is a json value of either object fields or array elements.
using PathCallback = absl::FunctionRef<void(std::optional<std::string_view>, const JsonType&)>;

// A value matched by a path.
struct PathMatch {
  JsonType* val;
  uint32_t level;  // nesting depth of the value, the root is at 0
  uint32_t pos;    // position among the matches, in document order
};

using PathMatches = absl::InlinedVector<PathMatch, 4>;

void EvaluatePath(const Path& path, const JsonType& json, PathCallback callback);

// Returns the matches in document order. A match can be nested inside another one, and several
// recursive descents can match the same value more than once. Changing a match may move or free
// the ones nested inside it, so use one of the functions below to change them.
PathMatches FindMatches(const Path& path, JsonType* json);

// Changes the nested matches before the match that holds them.
void MutateInnerFirst(PathMatches* matches, absl::FunctionRef<void(const PathMatch&)> change);

// Changes the nested matches after the match that holds them. A nested match is found again by its
// place in the changed value and skipped if it is gone. The change must be idempotent.
void MutateOuterFirst(PathMatches* matches, absl::FunctionRef<void(JsonType*)> change);

// Changes only the matches that are not nested inside another one.
void MutateOutermost(PathMatches* matches, absl::FunctionRef<void(JsonType*)> change);

// Changes the matches during the walk, without a list of them. `change` gets the neighbours in one
// container at once. Returns false if the path has `..`, because its matches can nest or repeat.
bool TryMutateInPlace(const Path& path, JsonType* json,
                      absl::FunctionRef<void(absl::Span<JsonType>)> change);

// Simplified deletion operation without callback - more efficient for JSON.DEL operations
unsigned DeletePath(const Path& path, JsonType* json);

// utility function to parse a jsonpath. Returns an error message if a parse error was
// encountered.
nonstd::expected<Path, std::string> ParsePath(std::string_view path);

}  // namespace dfly::json
