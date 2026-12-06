// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/search/indices.h"

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <boost/iterator/function_output_iterator.hpp>
#include <string_view>

#define UNI_ALGO_DISABLE_NFKC_NFKD

#include <absl/container/btree_set.h>
#include <uni_algo/case.h>
#include <uni_algo/ranges_word.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <ranges>

#include "base/flags.h"

namespace rng = std::ranges;

ABSL_FLAG(bool, use_numeric_range_tree, true,
          "Use range tree for numeric index. "
          "If false, use a simple implementation with btree_set. "
          "Range tree is more memory efficient and faster for range queries, "
          "but slower for single value queries.");

namespace dfly::search {

using namespace std;
using cmn::StringOrView;

namespace {

bool IsAllAscii(string_view sv) {
  return all_of(sv.begin(), sv.end(), [](unsigned char c) { return isascii(c); });
}

string ToLower(string_view word) {
  return IsAllAscii(word) ? absl::AsciiStrToLower(word) : una::cases::to_lowercase_utf8(word);
}

constexpr std::array<bool, 256> MakeSepTable() {
  std::array<bool, 256> t{};
  for (unsigned char c : std::string_view{" \t\n\r\v\f,.<>{}[]\"':;!@#$%^&*()-+=~?/|`"})
    t[c] = true;
  return t;
}
constexpr auto kTextSepTable = MakeSepTable();

// Returns the byte length of the UTF-8 codepoint starting at `s[i]`. Returns 1 if the
// lead byte announces a multi-byte sequence but the continuation bytes are missing or
// not in 0x80..0xBF, matching the byte-oriented escape semantics of the query lexer
// (which consumes exactly one byte after `\`).
size_t Utf8CodepointLen(std::string_view s, size_t i) {
  unsigned char lead = static_cast<unsigned char>(s[i]);
  size_t len = 1;
  if ((lead & 0xE0) == 0xC0)
    len = 2;
  else if ((lead & 0xF0) == 0xE0)
    len = 3;
  else if ((lead & 0xF8) == 0xF0)
    len = 4;
  if (len == 1)
    return 1;
  if (len > s.size() - i)
    return 1;
  for (size_t k = 1; k < len; ++k) {
    unsigned char c = static_cast<unsigned char>(s[i + k]);
    if ((c & 0xC0) != 0x80)
      return 1;
  }
  return len;
}

// The bytes of one codepoint packed into an integer: equal integers are equal codepoints.
uint32_t PackCodepoint(std::string_view s, size_t i, size_t len) {
  uint32_t code = 0;
  for (size_t k = 0; k < len; ++k)
    code = (code << 8) | static_cast<unsigned char>(s[i + k]);
  return code;
}

// Split on ASCII punctuation separators; backslash glues the next codepoint into the
// current word regardless of class. Non-ASCII bytes are always word bytes. Fast-path
// for text without any backslash emits views into the original input.
void SplitWithEscapes(std::string_view text, absl::FunctionRef<void(std::string_view)> emit) {
  if (text.find('\\') == std::string_view::npos) {
    size_t start = 0;
    for (size_t i = 0; i < text.size(); ++i) {
      unsigned char c = static_cast<unsigned char>(text[i]);
      if (c < 0x80 && kTextSepTable[c]) {
        if (i > start)
          emit(text.substr(start, i - start));
        start = i + 1;
      }
    }
    if (start < text.size())
      emit(text.substr(start));
    return;
  }

  std::string buf;
  buf.reserve(text.size());
  size_t i = 0;
  while (i < text.size()) {
    unsigned char c = static_cast<unsigned char>(text[i]);
    if (c == '\\') {
      if (i + 1 >= text.size()) {
        ++i;
      } else {
        size_t cp_len = Utf8CodepointLen(text, i + 1);
        buf.append(text.data() + i + 1, cp_len);
        i += 1 + cp_len;
      }
    } else if (c < 0x80 && kTextSepTable[c]) {
      if (!buf.empty()) {
        emit(buf);
        buf.clear();
      }
      ++i;
    } else {
      buf.push_back(text[i]);
      ++i;
    }
  }
  if (!buf.empty())
    emit(buf);
}

// Tokenize text into `out`, advancing *pos_counter per non-stopword token. Raw + stem +
// synonym entries share the same position. Stopwords don't advance the counter.
void TokenizeWords(std::string_view text, const TextIndex::StopWords& stopwords,
                   const Synonyms* synonyms, Stemmer* stemmer, uint32_t* pos_counter,
                   absl::flat_hash_map<std::string, TermInfo>* out) {
  auto emit = [&](std::string key, uint32_t pos) {
    auto& info = (*out)[std::move(key)];
    info.freq++;
    info.positions.push_back(pos);
  };
  SplitWithEscapes(text, [&](std::string_view word) {
    std::string word_lc = una::cases::to_lowercase_utf8(word);
    // Leading-space tokens are reserved for synonym group sentinels; user input
    // (e.g. an escaped leading space) must not be able to forge one.
    if (word_lc.empty() || word_lc.front() == ' ')
      return;
    if (stopwords.contains(word_lc))
      return;
    uint32_t pos = ++(*pos_counter);
    if (synonyms) {
      for (const std::string& group_token : synonyms->GetGroupTokens(word_lc))
        emit(group_token, pos);
    }
    if (stemmer) {
      std::string stem = stemmer->Stem(word_lc);
      if (stem != word_lc)
        emit(std::move(stem), pos);
    }
    emit(std::move(word_lc), pos);
  });
}

// Split taglist, remove duplicates and convert all to lowercase. Freq is always 1 for tags;
// positions are not tracked (phrase queries don't apply to tag fields).
void NormalizeTags(string_view taglist, bool case_sensitive, optional<char> sep, bool index_empty,
                   absl::flat_hash_map<std::string, TermInfo>* out) {
  auto add = [&](string_view str) {
    if (str.empty() && !index_empty)
      return;
    std::string s = case_sensitive ? string{str} : ToLower(str);
    auto& info = (*out)[std::move(s)];
    if (info.freq == 0)
      info.freq = 1;  // dedup: tag presence is binary
  };
  if (!sep)
    return add(taglist);  // one whole tag, untrimmed
  if (absl::ascii_isspace(*sep) && absl::StripAsciiWhitespace(taglist).empty())
    return add("");  // whitespace parts tags as it parts words: only a blank value is ""

  // Splitting utf8 by ascii character is safe
  for (string_view tag : absl::StrSplit(taglist, *sep)) {
    tag = absl::StripAsciiWhitespace(tag);
    if (!tag.empty() || !absl::ascii_isspace(*sep))
      add(tag);
  }
}

// Iterate over all suffixes of all words
template <typename Words>
void IterateAllSuffixes(Words&& words, absl::FunctionRef<void(std::string_view)> cb) {
  for (string_view word : words) {
    for (size_t offs = 0; offs < word.length(); offs++) {
      cb(word.substr(offs));
    }
  }
}

// Tokens that go into the suffix trie: group tokens are internal and stay out of affix queries.
template <typename C> auto TrieKeys(const absl::flat_hash_map<string, TermInfo>& tokens) {
  return tokens | std::views::keys |
         std::views::filter([](string_view t) { return !BaseStringIndex<C>::IsGroupSentinel(t); });
}

// Longest run of literal characters in `pat` (bounded by unescaped `*`/`?`), with `\` escapes
// resolved. Every term matching `pat` must contain this run as a contiguous substring, which the
// suffix trie can test for a cheap early-exit.
string GlobLongestLiteralSegment(string_view pat) {
  string best, cur;
  auto flush = [&] {
    if (cur.size() > best.size())
      best = cur;
    cur.clear();
  };
  for (size_t i = 0; i < pat.size(); ++i) {
    char c = pat[i];
    if (c == '*' || c == '?') {
      flush();
      continue;
    }
    if (c == '\\' && i + 1 < pat.size())
      c = pat[++i];
    cur.push_back(c);
  }
  flush();
  return best;
}

}  // namespace

// Matches `text` against glob `pat`: `*` = any run (incl. empty), `?` = exactly one character,
// `\` escapes the next character to a literal. Two-pointer scan with backtracking to the last `*`.
// `?` and `*` advance over whole UTF-8 codepoints so single-character matching works on multibyte
// text; literal bytes in the pattern still match the text byte-for-byte.
bool GlobMatch(string_view text, string_view pat) {
  size_t t = 0, p = 0;
  size_t star_p = string_view::npos;  // pattern index just past the last `*`
  size_t star_t = 0;                  // text index that `*` is currently matched up to
  while (t < text.size()) {
    if (p < pat.size()) {
      char pc = pat[p];
      if (pc == '*') {
        star_p = ++p;
        star_t = t;
        continue;
      }
      if (pc == '?') {
        ++p;
        t += Utf8CodepointLen(text, t);
        continue;
      }
      char lit = (pc == '\\' && p + 1 < pat.size()) ? pat[p + 1] : pc;
      if (lit == text[t]) {
        p += (pc == '\\' && p + 1 < pat.size()) ? 2 : 1;
        ++t;
        continue;
      }
    }
    if (star_p == string_view::npos)
      return false;
    // Extend the last `*` by one codepoint so backtracking stays on character boundaries.
    p = star_p;
    star_t += Utf8CodepointLen(text, star_t);
    t = star_t;
  }
  while (p < pat.size() && pat[p] == '*')
    ++p;
  return p == pat.size();
}

// Literal characters of `pat` up to the first unescaped `*` or `?`. Any term matching `pat` must
// start with this, so it bounds the dictionary range that has to be scanned.
string GlobLiteralPrefix(string_view pat) {
  string prefix;
  for (size_t i = 0; i < pat.size(); ++i) {
    char c = pat[i];
    if (c == '*' || c == '?')
      break;
    if (c == '\\' && i + 1 < pat.size())
      c = pat[++i];
    prefix.push_back(c);
  }
  return prefix;
}

EditDistanceMatcher::EditDistanceMatcher(string_view query, uint32_t max_edits)
    : max_edits_{max_edits} {
  for (size_t i = 0, len = 0; i < query.size(); i += len) {
    len = Utf8CodepointLen(query, i);
    query_.push_back(PackCodepoint(query, i, len));
  }
}

bool EditDistanceMatcher::Matches(string_view text, size_t* dead_len) const {
  if (dead_len)
    *dead_len = 0;

  // Two rows of the edit distance table; once a whole row is out of reach, so is every text that
  // starts with the letters read.
  absl::InlinedVector<uint32_t, 32> prev(query_.size() + 1), cur(query_.size() + 1);
  for (size_t j = 0; j < prev.size(); ++j)
    prev[j] = j;
  for (size_t i = 0, len = 0; i < text.size(); i += len) {
    len = Utf8CodepointLen(text, i);
    uint32_t letter = PackCodepoint(text, i, len);
    cur[0] = prev[0] + 1;
    uint32_t row_min = cur[0];
    for (size_t j = 0; j < query_.size(); ++j) {
      uint32_t replace = prev[j] + (letter == query_[j] ? 0 : 1);
      cur[j + 1] = std::min({prev[j + 1] + 1, cur[j] + 1, replace});
      row_min = std::min(row_min, cur[j + 1]);
    }
    if (row_min > max_edits_) {
      // A byte that is not a whole letter can be part of one in a longer text.
      if (dead_len && (len > 1 || static_cast<unsigned char>(text[i]) < 0x80))
        *dead_len = i + len;
      return false;
    }
    prev.swap(cur);
  }
  return prev.back() <= max_edits_;
}

namespace {

// Haversine with earth radius in meters. Used to calculate distance.
boost::geometry::strategy::distance::haversine haversine_(6372797.560856);

double ConvertToRadiusInMeters(double radius, std::string_view arg) {
  const std::string unit = absl::AsciiStrToUpper(arg);
  if (unit == "M") {
    return radius * 1;
  } else if (unit == "KM") {
    return radius * 1000;
  } else if (unit == "FT") {
    return radius * 0.3048;
  } else if (unit == "MI") {
    return radius * 1609.34;
  } else {
    return -1;
  }
}

// Verify if geo string is valid and convert to point
std::optional<GeoIndex::point> GetGeoPoint(const string_view& geo_string) {
  // Empty geo string
  if (geo_string.empty())
    return nullopt;

  absl::InlinedVector<string_view, 2> coordinates = absl::StrSplit(geo_string, ",");

  // Invalid coordinate format
  if (coordinates.size() != 2)
    return std::nullopt;

  // Convert coordinates to double
  double lon, lat;
  if (!absl::SimpleAtod(coordinates[0], &lon) || !absl::SimpleAtod(coordinates[1], &lat))
    return nullopt;

  // Verify that coordinates are within valid ranges
  if (lon < -180 || lon > 180 || lat < -90 || lat > 90)
    return nullopt;

  return GeoIndex::point{lon, lat};
}

// The range tree keeps one entry per (doc, value) pair.
absl::Span<double> SortedUnique(absl::Span<double> values) {
  rng::sort(values);
  return values.first(values.size() - rng::unique(values).size());
}

};  // namespace

class RangeTreeAdapter : public NumericIndex::RangeTreeBase {
 public:
  explicit RangeTreeAdapter(size_t max_range_block_size, PMR_NS::memory_resource* mr)
      : range_tree_{mr, max_range_block_size}, builder_{RangeTree::Builder{}} {
  }

  void Add(DocId id, absl::Span<double> values) override {
    for (double value : values) {
      if (builder_)
        builder_->Add(id, value);
      else
        range_tree_.Add(id, value);
    }
  }

  void Remove(DocId id, absl::Span<double> values) override {
    for (double value : values) {
      if (builder_)
        builder_->Remove(id, value);
      else
        range_tree_.Remove(id, value);
    }
  }

  RangeResult Range(double l, double r) const override {
    return range_tree_.Range(l, r);
  }

  vector<DocId> GetAllDocIds() const override {
    // TODO: remove take
    return range_tree_.GetAllDocIds().Take();
  }

  void FinalizeInitialization(size_t* done) override {
    builder_->Populate(&range_tree_, {500}, done);
    builder_.reset();
  }

  std::optional<size_t> FinalizeWork() const override {
    return builder_ ? std::optional{builder_->Size()} : std::nullopt;
  }

 private:
  RangeTree range_tree_;
  std::optional<RangeTree::Builder> builder_;
};

class BtreeSetImpl : public NumericIndex::RangeTreeBase {
 public:
  explicit BtreeSetImpl(PMR_NS::memory_resource* mr) : entries_(mr) {
  }

  void Add(DocId id, absl::Span<double> values) override {
    if (values.size() > 1) {
      unique_ids_ = false;
    }
    for (double value : values) {
      entries_.insert({value, id});
    }
  }

  void Remove(DocId id, absl::Span<double> values) override {
    for (double value : values) {
      entries_.erase({value, id});
    }
  }

  RangeResult Range(double l, double r) const override {
    DCHECK(l <= r);

    auto it_l = entries_.lower_bound({l, 0});
    auto it_r = entries_.lower_bound({r, numeric_limits<DocId>::max()});
    DCHECK_GE(it_r - it_l, 0);

    vector<DocId> out;
    for (auto it = it_l; it != it_r; ++it)
      out.push_back(it->second);

    sort(out.begin(), out.end());

    if (!unique_ids_) {
      out.erase(unique(out.begin(), out.end()), out.end());
    }
    return RangeResult(std::move(out));
  }

  vector<DocId> GetAllDocIds() const override {
    std::vector<DocId> result;

    result.reserve(entries_.size());

    if (unique_ids_) {
      // If unique_ids_ is true, we can just take the second element of each entry
      for (const auto& [_, doc_id] : entries_) {
        result.push_back(doc_id);
      }
    } else {
      absl::flat_hash_set<DocId> unique_docs;
      unique_docs.reserve(entries_.size());
      for (const auto& [_, doc_id] : entries_) {
        const auto [__, is_new] = unique_docs.insert(doc_id);
        if (is_new) {
          result.push_back(doc_id);
        }
      }
    }

    rng::sort(result);
    return result;
  }

 private:
  bool unique_ids_ = true;  // If true, docs ids are unique in the index, otherwise they can repeat.
  using Entry = std::pair<double, DocId>;
  absl::btree_set<Entry, std::less<Entry>, PMR_NS::polymorphic_allocator<Entry>> entries_;
};

NumericIndex::NumericIndex(size_t max_range_block_size, PMR_NS::memory_resource* mr) {
  if (absl::GetFlag(FLAGS_use_numeric_range_tree)) {
    range_tree_ = make_unique<RangeTreeAdapter>(max_range_block_size, mr);
  } else {
    range_tree_ = make_unique<BtreeSetImpl>(mr);
  }
}

bool NumericIndex::Add(DocId id, const DocumentAccessor& doc, string_view field) {
  auto numbers = doc.GetNumbers(field);

  // The range tree takes finite values only.
  if (!numbers || !rng::all_of(*numbers, [](double v) { return std::isfinite(v); })) {
    return false;
  }

  range_tree_->Add(id, SortedUnique(absl::MakeSpan(numbers.value())));
  return true;
}

void NumericIndex::Remove(DocId id, const DocumentAccessor& doc, string_view field) {
  auto numbers = doc.GetNumbers(field).value();
  range_tree_->Remove(id, SortedUnique(absl::MakeSpan(numbers)));
}

void NumericIndex::FinalizeInitialization(size_t* done) {
  range_tree_->FinalizeInitialization(done);
}

optional<size_t> NumericIndex::FinalizeWork() const {
  return range_tree_->FinalizeWork();
}

RangeResult NumericIndex::Range(double l, double r) const {
  if (r < l)
    return {};
  return range_tree_->Range(l, r);
}

vector<DocId> NumericIndex::GetAllDocsWithNonNullValues() const {
  return range_tree_->GetAllDocIds();
}

template <typename C>
BaseStringIndex<C>::BaseStringIndex(PMR_NS::memory_resource* mr, bool case_sensitive,
                                    bool with_suffix, bool with_offsets)
    : case_sensitive_{case_sensitive}, with_offsets_{with_offsets}, entries_{mr} {
  if (with_suffix)
    suffix_trie_.emplace(mr);
}

template <typename C>
const typename BaseStringIndex<C>::Container* BaseStringIndex<C>::Matching(
    string_view word, bool strip_whitespace) const {
  if (strip_whitespace)
    word = absl::StripAsciiWhitespace(word);

  auto it = entries_.find(NormalizeForExactQuery(word).view());
  return (it != entries_.end()) ? &it->second : nullptr;
}

template <typename C>
const typename BaseStringIndex<C>::Container* BaseStringIndex<C>::MatchingNoStem(
    string_view word) const {
  auto it = entries_.find(NormalizeQueryWord(word).view());
  return (it != entries_.end()) ? &it->second : nullptr;
}

template <typename C>
void BaseStringIndex<C>::MatchPrefix(std::string_view prefix,
                                     absl::FunctionRef<void(const Container*)> cb) const {
  StringOrView prefix_norm{NormalizeQueryWord(prefix)};
  prefix = prefix_norm.view();

  // TODO(vlad): Use right iterator to avoid string comparison?
  for (auto it = entries_.lower_bound(prefix);
       it != entries_.end() && (*it).first.starts_with(prefix); ++it) {
    if (!IsGroupSentinel((*it).first))
      cb(&(*it).second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchSuffix(std::string_view suffix,
                                     absl::FunctionRef<void(const Container*)> cb) const {
  StringOrView suffix_norm{NormalizeQueryWord(suffix)};
  suffix = suffix_norm.view();

  // If we have a suffix trie built, we just need to fetch the relevant suffix
  if (suffix_trie_) {
    auto it = suffix_trie_->find(suffix);
    cb((it != suffix_trie_->end()) ? &it->second : nullptr);
    return;
  }

  // Otherwise, iterate over all entries and look for the suffix
  for (const auto& entry : entries_) {
    if (!IsGroupSentinel(entry.first) && entry.first.ends_with(suffix))
      cb(&entry.second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchInfix(std::string_view infix,
                                    absl::FunctionRef<void(const Container*)> cb) const {
  StringOrView infix_norm{NormalizeQueryWord(infix)};
  infix = infix_norm.view();

  // If we have a suffix trie built, we just need to match the prefix
  if (suffix_trie_) {
    for (auto it = suffix_trie_->lower_bound(infix);
         it != suffix_trie_->end() && (*it).first.starts_with(infix); ++it)
      cb(&(*it).second);
    return;
  }

  // Otherwise, iterate over all entries and check if it contains the entry
  for (const auto& entry : entries_) {
    if (!IsGroupSentinel(entry.first) && entry.first.find(infix) != string::npos)
      cb(&entry.second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchPrefixWithTerm(
    std::string_view prefix,
    absl::FunctionRef<void(std::string_view term, const Container*)> cb) const {
  StringOrView prefix_norm{NormalizeQueryWord(prefix)};
  prefix = prefix_norm.view();

  for (auto it = entries_.lower_bound(prefix);
       it != entries_.end() && (*it).first.starts_with(prefix); ++it) {
    if (!IsGroupSentinel((*it).first))
      cb((*it).first, &(*it).second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchSuffixWithTerm(
    std::string_view suffix,
    absl::FunctionRef<void(std::string_view term, const Container*)> cb) const {
  StringOrView suffix_norm{NormalizeQueryWord(suffix)};
  suffix = suffix_norm.view();

  // Use suffix_trie for early-exit: if no documents match the suffix, skip the entries scan.
  // We still need to scan entries_ to resolve original term names for scoring.
  if (suffix_trie_) {
    if (suffix_trie_->find(suffix) == suffix_trie_->end())
      return;
  }

  for (const auto& entry : entries_) {
    if (!IsGroupSentinel(entry.first) && entry.first.ends_with(suffix))
      cb(entry.first, &entry.second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchInfixWithTerm(
    std::string_view infix,
    absl::FunctionRef<void(std::string_view term, const Container*)> cb) const {
  StringOrView infix_norm{NormalizeQueryWord(infix)};
  infix = infix_norm.view();

  // Use suffix_trie for early-exit: infix = prefix in suffix space.
  // If no suffixes match the infix as prefix, no terms contain the infix.
  if (suffix_trie_) {
    auto it = suffix_trie_->lower_bound(infix);
    if (it == suffix_trie_->end() || !(*it).first.starts_with(infix))
      return;
  }

  for (const auto& entry : entries_) {
    if (!IsGroupSentinel(entry.first) && entry.first.find(infix) != string::npos)
      cb(entry.first, &entry.second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchWildcardWithTerm(
    std::string_view pattern,
    absl::FunctionRef<void(std::string_view term, const Container*)> cb) const {
  StringOrView pattern_norm{NormalizeQueryWord(pattern)};
  pattern = pattern_norm.view();

  // Early-exit via the suffix trie: every matching term must contain the pattern's longest literal
  // segment as a substring, so if no term does, skip the dictionary scan. Mirrors
  // MatchInfixWithTerm.
  if (suffix_trie_) {
    string segment = GlobLongestLiteralSegment(pattern);
    if (!segment.empty()) {
      auto it = suffix_trie_->lower_bound(segment);
      if (it == suffix_trie_->end() || !(*it).first.starts_with(segment))
        return;
    }
  }

  string prefix = GlobLiteralPrefix(pattern);
  for (auto it = entries_.lower_bound(prefix);
       it != entries_.end() && (*it).first.starts_with(prefix); ++it) {
    if (!IsGroupSentinel((*it).first) && GlobMatch((*it).first, pattern))
      cb((*it).first, &(*it).second);
  }
}

template <typename C>
void BaseStringIndex<C>::MatchFuzzyWithTerm(
    std::string_view word, uint32_t max_edits,
    absl::FunctionRef<void(std::string_view term, const Container*)> cb) const {
  StringOrView word_norm{NormalizeQueryWord(word)};
  EditDistanceMatcher matcher{word_norm.view(), max_edits};
  for (auto it = entries_.begin(); it != entries_.end();) {
    string_view term = (*it).first;
    size_t dead_len = 0;
    if (matcher.Matches(term, &dead_len) && !IsGroupSentinel(term))
      cb(term, &(*it).second);

    if (dead_len > 0) {
      // Jump past every term starting with the dead prefix. It ends with a whole letter, so its
      // last byte is below 0xFF and can be raised by one.
      string next{term.substr(0, dead_len)};
      ++next.back();
      it.SeekLowerBound(next);
    } else {
      ++it;
    }
  }
}

template <typename C>
void BaseStringIndex<C>::MatchWildcard(std::string_view pattern,
                                       absl::FunctionRef<void(const Container*)> cb) const {
  MatchWildcardWithTerm(pattern, [&cb](string_view, const Container* c) { cb(c); });
}

template <typename C>
bool BaseStringIndex<C>::Add(DocId id, const DocumentAccessor& doc, string_view field) {
  auto strings_list = GetStrings(doc, field);
  if (!strings_list) {
    return false;
  }

  absl::flat_hash_map<std::string, TermInfo> tokens;
  uint32_t pos_counter = 0;
  for (string_view str : strings_list.value()) {
    Tokenize(str, &pos_counter, &tokens);
  }

  // Track per-field document length for BM25 scoring and, with INDEXEMPTY, the values "".
  if constexpr (kIsScored) {
    uint32_t doc_tf_sum = 0;
    for (const auto& [_, info] : tokens)
      doc_tf_sum += info.freq;
    if (doc_tf_sum > 0) {
      if (id >= field_doc_lengths_.size())
        field_doc_lengths_.resize(id + 1, 0);
      if (field_doc_lengths_[id] == 0)
        field_num_docs_++;
      field_doc_lengths_[id] = doc_tf_sum;
      field_total_docs_len_ += doc_tf_sum;
    }
    if (empty_docs_ && rng::any_of(*strings_list, [](string_view s) { return s.empty(); }))
      empty_docs_->Set(0, id);
  }

  if (tokens.size() > 1)
    unique_ids_ = false;
  for (const auto& [token, info] : tokens)
    GetOrCreate(&entries_, token, kIsScored, with_offsets_)
        ->Insert(id, info.freq, absl::MakeConstSpan(info.positions.data(), info.positions.size()));

  if (suffix_trie_) {
    IterateAllSuffixes(TrieKeys<C>(tokens),
                       [&](string_view str) { GetOrCreate(&*suffix_trie_, str)->Insert(id); });
  }

  return true;
}

template <typename C>
void BaseStringIndex<C>::Remove(DocId id, const DocumentAccessor& doc, string_view field) {
  // Update per-field scoring stats and the values "" before removing tokens
  if constexpr (kIsScored) {
    if (id < field_doc_lengths_.size() && field_doc_lengths_[id] > 0) {
      field_total_docs_len_ -= field_doc_lengths_[id];
      field_doc_lengths_[id] = 0;
      field_num_docs_--;
    }
    if (empty_docs_)
      empty_docs_->Clear(id);
  }

  auto strings_list = GetStrings(doc, field).value();

  absl::flat_hash_map<std::string, TermInfo> tokens;
  uint32_t pos_counter = 0;
  for (string_view str : strings_list) {
    Tokenize(str, &pos_counter, &tokens);
  }

  for (const auto& [token, _] : tokens)
    Remove(&entries_, id, token);

  if (suffix_trie_) {
    IterateAllSuffixes(TrieKeys<C>(tokens), [&](string_view s) { Remove(&*suffix_trie_, id, s); });
  }
}

template <typename C> vector<string> BaseStringIndex<C>::GetTerms() const {
  vector<string> res;
  res.reserve(entries_.size());
  for (const auto& [term, _] : entries_) {
    res.push_back(string{term});
  }
  return res;
}

template <typename C> vector<DocId> BaseStringIndex<C>::GetAllDocsWithNonNullValues() const {
  std::vector<DocId> result;

  result.reserve(entries_.size());

  if (unique_ids_) {
    // If unique_ids_ is true, we can just take the second element of each entry
    for (const auto& [_, container] : entries_) {
      for (const auto& doc_id : container) {
        result.push_back(doc_id);
      }
    }
  } else {
    absl::flat_hash_set<DocId> unique_docs;
    unique_docs.reserve(entries_.size());

    for (const auto& [_, container] : entries_) {
      for (const auto& doc_id : container) {
        auto [_, is_new] = unique_docs.insert(doc_id);
        if (is_new) {
          result.push_back(doc_id);
        }
      }
    }
  }
  rng::sort(result);

  // With INDEXEMPTY the value "" counts too, though it has no words.
  if constexpr (kIsScored) {
    if (empty_docs_) {
      vector<DocId> merged;
      rng::set_union(result, empty_docs_->Row(0), back_inserter(merged));
      return merged;
    }
  }
  return result;
}

template <typename C>
StringOrView BaseStringIndex<C>::NormalizeQueryWord(std::string_view query) const {
  if (case_sensitive_)
    return StringOrView::FromView(query);

  return StringOrView::FromString(ToLower(query));
}

template <typename C>
StringOrView BaseStringIndex<C>::NormalizeForExactQuery(std::string_view query) const {
  if (case_sensitive_ || IsGroupSentinel(query))
    return StringOrView::FromView(query);
  std::string lc = ToLower(query);
  if (stemmer_)
    lc = stemmer_->Stem(lc);
  return StringOrView::FromString(std::move(lc));
}

template <typename C>
typename BaseStringIndex<C>::Container* BaseStringIndex<C>::GetOrCreate(
    search::RaxTreeMap<Container>* map, string_view word, bool store_freq, bool store_positions) {
  auto* mr = map->get_allocator().resource();
  return &map->try_emplace(PMR_NS::string{word, mr}, mr, 1000 /* block size */, store_freq,
                           store_positions)
              .first->second;
}

template <typename C>
void BaseStringIndex<C>::Remove(search::RaxTreeMap<Container>* map, DocId id, string_view word) {
  auto it = map->find(word);
  if (it == map->end())
    return;

  it->second.Remove(id);
  if (it->second.Size() == 0)
    map->erase(it);
}

template struct BaseStringIndex<CompressedSortedSet>;
template struct BaseStringIndex<SortedVector<DocId>>;

TextIndex::TextIndex(PMR_NS::memory_resource* mr, const StopWords* stopwords,
                     const Synonyms* synonyms, bool with_suffixtrie, bool no_stem,
                     std::string_view language, std::string_view language_field, bool with_offsets,
                     bool index_empty)
    : BaseStringIndex(mr, false, with_suffixtrie, with_offsets),
      stopwords_{stopwords},
      synonyms_{synonyms},
      language_field_{language_field} {
  if (index_empty)
    empty_docs_ = std::make_unique<DocBitMatrix>(1, mr);
  if (!no_stem) {
    default_stemmer_.emplace(language);
    stemmer_ = &*default_stemmer_;
    if (!language_field_.empty())
      pool_.emplace();
  }
}

// Add/Remove swap the active stemmer to the per-doc one resolved from
// LANGUAGE_FIELD for the duration of the call, then restore the index default.
bool TextIndex::Add(DocId id, const DocumentAccessor& doc, std::string_view field) {
  Stemmer* prev = stemmer_;
  absl::Cleanup restore{[&] { stemmer_ = prev; }};
  stemmer_ = ResolveStemmer(doc);
  return BaseStringIndex::Add(id, doc, field);
}

void TextIndex::Remove(DocId id, const DocumentAccessor& doc, std::string_view field) {
  Stemmer* prev = stemmer_;
  absl::Cleanup restore{[&] { stemmer_ = prev; }};
  stemmer_ = ResolveStemmer(doc);
  BaseStringIndex::Remove(id, doc, field);
}

Stemmer* TextIndex::ResolveStemmer(const DocumentAccessor& doc) const {
  if (!pool_ || language_field_.empty())
    return stemmer_;
  auto strs = doc.GetStrings(language_field_);
  if (!strs || strs->empty())
    return stemmer_;
  std::string lang = absl::AsciiStrToLower((*strs)[0]);
  Stemmer* s = pool_->Get(lang);
  return s ? s : stemmer_;
}

std::optional<DocumentAccessor::StringList> TextIndex::GetStrings(const DocumentAccessor& doc,
                                                                  std::string_view field) const {
  return doc.GetStrings(field);
}

void TextIndex::Tokenize(std::string_view value, uint32_t* pos_counter,
                         absl::flat_hash_map<std::string, TermInfo>* out) const {
  TokenizeWords(value, *stopwords_, synonyms_, stemmer_, pos_counter, out);
}

std::vector<std::string> TextIndex::TokenizePhraseQuery(std::string_view phrase) const {
  std::vector<std::string> out;
  const StopWords* sw = stopwords_;
  bool group_token = false;
  SplitWithEscapes(phrase, [&](std::string_view word) {
    std::string lc = una::cases::to_lowercase_utf8(word);
    group_token |= IsGroupSentinel(lc);
    if (sw && sw->contains(lc))
      return;
    out.push_back(std::move(lc));
  });
  // A word with an escaped leading space is never indexed (see TokenizeWords, which checks it
  // before the stopwords) but would hit a synonym group token: such a phrase cannot match and
  // registers no terms.
  if (group_token)
    out.clear();
  return out;
}

DefragmentResult TagIndex::Defragment(PageUsage* page_usage) {
  auto defrag = [&](auto& tree, string* key) {
    DefragmentMap dm{tree, key};
    return dm.Defragment(page_usage);
  };

  DefragmentResult result = defrag(entries_, &next_defrag_entry_);

  if (suffix_trie_) {
    result.Merge(defrag(suffix_trie_.value(), &next_defrag_suffix_entry_));
  }

  return result;
}

std::optional<DocumentAccessor::StringList> TagIndex::GetStrings(const DocumentAccessor& doc,
                                                                 std::string_view field) const {
  return doc.GetTags(field);
}

void TagIndex::Tokenize(std::string_view value, uint32_t* /*pos_counter*/,
                        absl::flat_hash_map<std::string, TermInfo>* out) const {
  NormalizeTags(value, case_sensitive_, separator_, index_empty_, out);
}

BaseVectorIndex::BaseVectorIndex(size_t dim, VectorSimilarity sim, VectorDataType data_type)
    : dim_{dim}, sim_{sim}, data_type_{data_type} {
}

VectorIndexInfo BaseVectorIndex::Info() const {
  return {dim_, sim_, data_type_};
}

bool BaseVectorIndex::Add(DocId id, const DocumentAccessor& doc, std::string_view field) {
  auto vector = doc.GetVector(field, dim_, data_type_);

  if (!vector)
    return false;

  if (std::holds_alternative<OwnedFtVector>(*vector))
    AddVector(id, std::get<OwnedFtVector>(*vector).first.get());
  else
    AddVector(id, std::get<BorrowedFtVector>(*vector));

  return true;
}

FlatVectorIndex::FlatVectorIndex(const SchemaField::VectorParams& params,
                                 PMR_NS::memory_resource* mr)
    : BaseVectorIndex{params.dim, params.sim, params.data_type},
      stride_bytes_{params.dim * ElementSize(params.data_type)},
      entries_{mr},
      present_(mr) {
  DCHECK(!params.use_hnsw);
  entries_.reserve(params.capacity * stride_bytes_);
  present_.reserve(params.capacity);
}

void FlatVectorIndex::AddVector(DocId id, const void* vector) {
  // Grow, never shrink: DocIds are recycled (see ShardDocIndex free_ids_), so `id` can be smaller
  // than the current max — an unconditional resize would truncate and drop other docs' vectors.
  const size_t need_bytes = (static_cast<size_t>(id) + 1) * stride_bytes_;
  if (entries_.size() < need_bytes)
    entries_.resize(need_bytes);
  if (present_.size() <= id)
    present_.resize(id + 1, false);

  present_[id] = vector != nullptr;
  if (vector)
    memcpy(entries_.data() + static_cast<size_t>(id) * stride_bytes_, vector, stride_bytes_);
}

void FlatVectorIndex::Remove(DocId id, const DocumentAccessor& doc, string_view field) {
  if (id < present_.size())
    present_[id] = false;
}

const void* FlatVectorIndex::Get(DocId doc) const {
  if (doc >= present_.size() || !present_[doc])
    return nullptr;
  return entries_.data() + static_cast<size_t>(doc) * stride_bytes_;
}

std::vector<DocId> FlatVectorIndex::GetAllDocsWithNonNullValues() const {
  std::vector<DocId> result;
  for (size_t id = 0; id < present_.size(); ++id) {
    if (present_[id])
      result.push_back(static_cast<DocId>(id));
  }
  return result;
}

GeoIndex::GeoIndex(PMR_NS::memory_resource* mr) : rtree_(make_unique<rtree>()) {
}

GeoIndex::~GeoIndex() {
}

bool GeoIndex::Add(DocId id, const DocumentAccessor& doc, std::string_view field) {
  auto geo_string = doc.GetStrings(field);

  if (!geo_string) {
    return false;
  }

  // If field doesn't exists don't add to index.
  if (geo_string->empty()) {
    return true;
  }

  std::vector<GeoIndex::point> points;
  for (string_view str : *geo_string) {
    auto doc_point = GetGeoPoint(str);
    if (!doc_point) {
      return false;
    }
    points.emplace_back(*doc_point);
  }
  for (point p : points) {
    rtree_->insert({p, id});
  }

  return true;
}

void GeoIndex::Remove(DocId id, const DocumentAccessor& doc, string_view field) {
  auto geo_string = doc.GetStrings(field);

  if (!geo_string || geo_string->empty()) {
    return;
  }

  std::vector<GeoIndex::point> points;
  for (string_view str : *geo_string) {
    auto doc_point = GetGeoPoint(str);
    if (!doc_point) {
      return;
    }
    points.emplace_back(*doc_point);
  }
  for (point p : points) {
    rtree_->remove({p, id});
  }
}

std::vector<DocId> GeoIndex::RadiusSearch(double lon, double lat, double radius,
                                          std::string_view unit) {
  std::set<DocId> unique_results;

  // Get radius in meters
  double converted_radius = ConvertToRadiusInMeters(radius, unit);

  // Declare the geographic_point_circle strategy with 4 points
  boost::geometry::strategy::buffer::geographic_point_circle<> point_strategy(4);

  // Declare the distance strategy in meters around the point
  boost::geometry::strategy::buffer::distance_symmetric<double> distance_strategy(converted_radius);

  // Declare other necessary strategies, unused for point
  boost::geometry::strategy::buffer::join_round join_strategy;
  boost::geometry::strategy::buffer::end_round end_strategy;
  boost::geometry::strategy::buffer::side_straight side_strategy;

  point p{lon, lat};

  // Create polygon with 4 point around point
  boost::geometry::model::multi_polygon<boost::geometry::model::polygon<point>> buffer_polygon;

  boost::geometry::buffer(p, buffer_polygon, distance_strategy, side_strategy, join_strategy,
                          end_strategy, point_strategy);

  // Create bouding box around polygon to include all possible points
  boost::geometry::model::box<point> box;
  boost::geometry::envelope(buffer_polygon, box);

  rtree_->query(boost::geometry::index::within(box),
                boost::make_function_output_iterator(
                    [&unique_results, &p, &converted_radius](auto const& val) {
                      if (haversine_.apply(val.first, p) <= converted_radius) {
                        unique_results.insert(val.second);
                      }
                    }));

  // TODO: we should return sorted results by radius distance
  return {unique_results.begin(), unique_results.end()};
}

std::vector<DocId> GeoIndex::GetAllDocsWithNonNullValues() const {
  std::set<DocId> unique_results;
  std::for_each(boost::geometry::index::begin(*rtree_), boost::geometry::index::end(*rtree_),
                [&unique_results](auto const& val) { unique_results.insert(val.second); });
  return {unique_results.begin(), unique_results.end()};
}

}  // namespace dfly::search
