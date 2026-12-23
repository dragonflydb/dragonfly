%top{
  // Our lexer need to know about Parser::symbol_type
  #include "core/search/parser.hh"
  #include "core/search/tag_types.h" // Include TagType enum
}

%{
  #include <absl/strings/ascii.h>
  #include <absl/strings/escaping.h>
  #include <absl/strings/numbers.h>

  #include "base/logging.h"

  #define DFLY_LEXER_CC 1
     #include "core/search/scanner.h"
  #undef DFLY_LEXER_CC
%}

%o bison-cc-namespace="dfly.search" bison-cc-parser="Parser"
%o namespace="dfly.search"
%o class="Scanner" lex="Lex"
%o nodefault batch case-insensitive
/* %o debug */

/* Declarations before lexer implementation.  */
%{
  // A number symbol corresponding to the value in S.
  using dfly::search::Parser;
  using namespace std;
  using dfly::search::TagType;

  Parser::symbol_type make_PhraseTok(string_view src, const Parser::location_type& loc);
  Parser::symbol_type make_Wildcard(string_view src, const Parser::location_type& loc);
  Parser::symbol_type make_Tag(string_view src, TagType type, const Parser::location_type& loc);
  // Strip backslashes from \X sequences in a term.
  string UnescapeTerm(string_view src);
%}

dq         \"
sq         \'
esc_chars  ['"\?\\abfnrtv]
esc_seq    \\{esc_chars}
term_ch    (\w|[^\x00-\x7f])
term_part  (\w|[^\x00-\x7f]|\\.)
tag_val_base_ch [^,.<>{}\[\]\\\"\?':;!@#$%^&*()\-+=~\/| ]|\\.
tag_val_ch {tag_val_base_ch}+(:+{tag_val_base_ch}*)*
astrsk_ch  \*
sep_ch     [.!#&=<>^?+/']


%{
  // Code run each time a pattern is matched.
%}

%%

%{
  // Code run each time lex() is called.
%}

[[:space:]]+   // skip white space

"("                  return Parser::make_LPAREN (loc());
")"                  return Parser::make_RPAREN (loc());
"*"                  return Parser::make_STAR (loc());
"-"                  return Parser::make_NOT_OP (loc());
"~"                  return Parser::make_TILDE (loc());
":"                  return Parser::make_COLON (loc());
"=>"[[:space:]]*"{" return Parser::make_ATTR_ARROW (loc());
"=>"                 return Parser::make_ARROW (loc());
"["                  return Parser::make_LBRACKET (loc());
"]"                  return Parser::make_RBRACKET (loc());
"{"                  return Parser::make_LCURLBR (loc());
"}"                  return Parser::make_RCURLBR (loc());
"|"                  return Parser::make_OR_OP (loc());
"%"                  return Parser::make_PERCENT (loc());
","                  return Parser::make_COMMA (loc());
";"                  return Parser::make_SEMICOLON (loc());
"KNN"                return Parser::make_KNN (loc());
"AS"                 return Parser::make_AS (loc());
"EF_RUNTIME"         return Parser::make_EF_RUNTIME (loc());
"VECTOR_RANGE"       return Parser::make_VECTOR_RANGE (loc());
"$EF_RUNTIME"        return Parser::make_EF_RUNTIME (loc());
"$EPSILON"           return Parser::make_EPSILON (loc());
"$YIELD_DISTANCE_AS" return Parser::make_YIELD_DISTANCE_AS (loc());
"$WEIGHT"            return Parser::make_WEIGHT (loc());
"ismissing"/[[:space:]]*"(" return Parser::make_ISMISSING (loc());

[0-9]{1,9}                          return Parser::make_UINT32(str(), loc());
[+-]?(([0-9]*[.])?[0-9]+|inf)       return Parser::make_DOUBLE(str(), loc());

  /* w'...' / w"..." glob wildcard, where `*`/`?` inside are glob metacharacters interpreted at
     query time. Only a lowercase `w` marks a wildcard; the lexer is case-insensitive, so an
     uppercase `W` is rewound to a plain term and the quoted part re-scans as a phrase. Longest
     match wins over the bare `w` term plus a following phrase. */
w{sq}([^']|{esc_seq})*{sq}            { if (str()[0] != 'w') { matcher().less(1); return Parser::make_TERM(UnescapeTerm(str()), loc()); }
                                        return make_Wildcard(str(), loc()); }
w{dq}([^"]|{esc_seq})*{dq}            { if (str()[0] != 'w') { matcher().less(1); return Parser::make_TERM(UnescapeTerm(str()), loc()); }
                                        return make_Wildcard(str(), loc()); }

  /* Quoted phrase, optionally followed by `~N` slop (no whitespace before `~`). With whitespace
     before `~`, the tilde tokenizes separately as the optional-term operator. */
{dq}([^"]|{esc_seq})*{dq}(~[0-9]+)?   return make_PhraseTok(str(), loc());
{sq}([^']|{esc_seq})*{sq}(~[0-9]+)?   return make_PhraseTok(str(), loc());

"$"{term_ch}+                       return ParseParam(str(), loc());
"@"{term_part}+                     return Parser::make_FIELD(UnescapeTerm(str()), loc());
{astrsk_ch}{term_part}+{astrsk_ch}    return Parser::make_INFIX(UnescapeTerm(matched_view(1, 1)), loc());
{term_part}+{astrsk_ch}               return Parser::make_PREFIX(UnescapeTerm(matched_view(0, 1)), loc());
{astrsk_ch}{term_part}+               return Parser::make_SUFFIX(UnescapeTerm(matched_view(1, 0)), loc());

{term_part}+                          return Parser::make_TERM(UnescapeTerm(str()), loc());
{tag_val_ch}+{astrsk_ch}            return make_Tag(str(), TagType::PREFIX, loc());
{astrsk_ch}{tag_val_ch}+            return make_Tag(str(), TagType::SUFFIX, loc());
{astrsk_ch}{tag_val_ch}+{astrsk_ch} return make_Tag(str(), TagType::INFIX, loc());
{tag_val_ch}+                       return make_Tag(str(), TagType::REGULAR, loc());

  /* One GLUE per separator character; WordGlue joins a run between two word atoms and drops the
     rest. Longer matches win: `.5`, `+inf` stay numbers, `=>` an arrow, a paired '...' a phrase. */
{sep_ch}                            return Parser::make_GLUE(loc());

<<EOF>> return Parser::make_YYEOF(loc());
%%

Parser::symbol_type make_PhraseTok(string_view src, const Parser::location_type& loc) {
  // Phrase content is passed verbatim; the phrase tokenizer is the single source of
  // truth for `\X` semantics.
  uint32_t slop = 0;
  char quote = src.front();
  size_t close_idx = src.size() - 1;
  while (close_idx > 0 && src[close_idx] != quote)
    --close_idx;
  string_view inner = src.substr(1, close_idx - 1);
  string_view after = src.substr(close_idx + 1);
  if (!after.empty() && after.front() == '~') {
    if (!absl::SimpleAtoi(after.substr(1), &slop))
      throw Parser::syntax_error(loc, "bad phrase slop: " + string(after));
  }

  return Parser::make_PHRASE(dfly::search::PhraseTok{string{inner}, slop}, loc);
}

Parser::symbol_type make_Wildcard(string_view src, const Parser::location_type& loc) {
  // src is `w'...'` or `w"..."`. Drop the marker and the surrounding quotes, then strip one layer
  // of `\` escapes (as terms do). The glob matcher interprets any remaining `\`, so `w'a\*'` keeps
  // `*` a metacharacter while `w'a\\*'` matches a literal `*`.
  string_view inner = src.substr(2, src.size() - 3);
  return Parser::make_WILDCARD(UnescapeTerm(inner), loc);
}

string UnescapeTerm(string_view src) {
  string res;
  res.reserve(src.size());
  bool escaped = false;
  for (char c : src) {
    if (escaped) {
      res.push_back(c);
      escaped = false;
    } else if (c == '\\') {
      escaped = true;
    } else {
      res.push_back(c);
    }
  }
  // A trailing lone backslash (reachable from quoted tag/wildcard values, e.g. a
  // Windows path `C:\`) is dropped, matching the text path (SplitWithEscapes).
  return res;
}

// Raw whitespace the longest match takes in around an unquoted tag value only separates tokens.
string_view TrimRawWhitespace(string_view src) {
  src = absl::StripLeadingAsciiWhitespace(src);
  string_view kept = absl::StripTrailingAsciiWhitespace(src);
  size_t slashes = kept.size() - (kept.find_last_not_of('\\') + 1);
  return src.substr(0, kept.size() + slashes % 2);  // an odd run escapes the next character
}

Parser::symbol_type make_Tag(string_view src, TagType type, const Parser::location_type& loc) {
  // Trim the glob markers, then share the single-layer `\X` unescape with terms via UnescapeTerm,
  // so quoted and unquoted tag values can never diverge.
  if (type == TagType::REGULAR)  // a trimmed affix could become "", which matches every tag
    src = TrimRawWhitespace(src);
  size_t start = (type == TagType::SUFFIX || type == TagType::INFIX) ? 1 : 0;
  size_t end = src.size();
  if (type == TagType::PREFIX || type == TagType::INFIX) {
    end--;  // Skip the last '*' character
  }
  string res = UnescapeTerm(src.substr(start, end - start));

  // Return the appropriate token type
  switch (type) {
    case TagType::PREFIX:
      return Parser::make_PREFIX(res, loc);
    case TagType::SUFFIX:
      return Parser::make_SUFFIX(res, loc);
    case TagType::INFIX:
      return Parser::make_INFIX(res, loc);
    case TagType::REGULAR:
    default:
      return Parser::make_TAG_VAL(res, loc);
  }
}
