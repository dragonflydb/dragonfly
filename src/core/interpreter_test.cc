// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/interpreter.h"

extern "C" {
#include <lauxlib.h>
#include <lua.h>
}

#include <absl/flags/reflection.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <gmock/gmock.h>
#include <mimalloc.h>

#include <thread>

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"

extern "C" {
#include "redis/zmalloc.h"
}

ABSL_DECLARE_FLAG(uint64_t, lua_mem_gc_threshold);

namespace dfly {
using namespace std;
using testing::HasSubstr;

class TestSerializer : public ObjectExplorer {
 public:
  string res;

  void OnBool(bool b) final {
    absl::StrAppend(&res, "bool(", b, ") ");
  }

  void OnString(std::string_view str) final {
    absl::StrAppend(&res, "str(", str, ") ");
  }

  void OnDouble(double d) final {
    absl::StrAppend(&res, "d(", d, ") ");
  }

  void OnInt(int64_t val) final {
    absl::StrAppend(&res, "i(", val, ") ");
  }

  void OnArrayStart(unsigned len) final {
    absl::StrAppend(&res, "[");
  }

  void OnArrayEnd() final {
    if (res.back() == ' ')
      res.pop_back();

    absl::StrAppend(&res, "] ");
  }

  void OnNil() final {
    absl::StrAppend(&res, "nil ");
  }

  void OnMapStart(unsigned len) final {
    absl::StrAppend(&res, "{");
  }

  void OnMapEnd() final {
    if (res.back() == ' ')
      res.pop_back();
    absl::StrAppend(&res, "} ");
  }

  void OnStatus(std::string_view str) {
    absl::StrAppend(&res, "status(", str, ") ");
  }

  void OnError(std::string_view str) {
    absl::StrAppend(&res, "err(", str, ") ");
  }
};

using SliceSpan = Interpreter::SliceSpan;
class InterpreterTest : public ::testing::Test {
 protected:
  InterpreterTest() {
    // configure redis lib zmalloc which requires mimalloc heap to work.
    auto* tlh = mi_heap_get_backing();
    init_zmalloc_threadlocal(tlh);
  }

  lua_State* lua() {
    return intptr_.lua();
  }

  void RunInline(string_view buf, const char* name, unsigned num_results = 0) {
    CHECK_EQ(0, luaL_loadbuffer(lua(), buf.data(), buf.size(), name));
    CHECK_EQ(0, lua_pcall(lua(), 0, num_results, 0));
  }

  void SetGlobalArray(const char* name, const vector<string_view>& vec);

  // returns true if script run successfully. Serializes the result with the default reply budget
  // if max_elements is 0.
  bool Execute(string_view script, size_t max_elements = 0);

  Interpreter intptr_;
  TestSerializer ser_;
  string error_;
  vector<unique_ptr<string>> strings_;
};

void InterpreterTest::SetGlobalArray(const char* name, const vector<string_view>& vec) {
  vector<string_view> slices(vec.size());
  for (size_t i = 0; i < vec.size(); ++i) {
    strings_.emplace_back(new string(vec[i]));
    slices[i] = string_view{*strings_.back()};
  }
  intptr_.SetGlobalArray(name, SliceSpan{slices});
}

bool InterpreterTest::Execute(string_view script, size_t max_elements) {
  auto sha_buf = Interpreter::FuncSha1(script);
  string_view sha{sha_buf.data(), sha_buf.size()};

  string result;
  Interpreter::AddResult add_res = intptr_.AddFunction(sha, script, &result);
  if (add_res == Interpreter::COMPILE_ERR) {
    error_ = result;
    return false;
  }

  Interpreter::RunResult run_res = intptr_.RunFunction(sha, &error_);
  if (run_res != Interpreter::RUN_OK) {
    return false;
  }

  ser_.res.clear();
  int top = lua_gettop(lua());
  if (max_elements)
    intptr_.SerializeResult(&ser_, max_elements);
  else
    intptr_.SerializeResult(&ser_);
  EXPECT_EQ(top - 1, lua_gettop(lua()));  // Only the result is popped.
  ser_.res.pop_back();

  return true;
}

TEST_F(InterpreterTest, Basic) {
  RunInline(R"(
    return function(n)
      return n,n+1
    end)",
            "code1", 1);

  ASSERT_EQ(LUA_TFUNCTION, lua_type(lua(), -1));
  lua_pushnumber(lua(), 42);
  lua_pcall(lua(), 1, 2, 0);
  int val1 = lua_tointeger(lua(), -1);
  int val2 = lua_tointeger(lua(), -2);
  lua_pop(lua(), 2);

  EXPECT_EQ(43, val1);
  EXPECT_EQ(42, val2);
  EXPECT_EQ(0, lua_gettop(lua()));

  lua_pushstring(lua(), "foo");
  EXPECT_EQ(3, lua_rawlen(lua(), 1));
  lua_pop(lua(), 1);

  RunInline("return {nil, 'b'}", "code2", 1);
  ASSERT_EQ(1, lua_gettop(lua()));
  LOG(INFO) << lua_typename(lua(), lua_type(lua(), -1));

  ASSERT_TRUE(lua_istable(lua(), -1));
  ASSERT_EQ(2, lua_rawlen(lua(), -1));
  lua_len(lua(), -1);
  ASSERT_EQ(2, lua_tointeger(lua(), -1));
  lua_pop(lua(), 1);

  lua_pushnil(lua());
  while (lua_next(lua(), -2)) {
    /* uses 'key' (at index -2) and 'value' (at index -1) */
    int kt = lua_type(lua(), -2);
    int vt = lua_type(lua(), -1);
    LOG(INFO) << "k/v : " << lua_typename(lua(), kt) << "/" << lua_tonumber(lua(), -2) << " "
              << lua_typename(lua(), vt);
    lua_pop(lua(), 1);
  }
}

TEST_F(InterpreterTest, UnknownFunc) {
  string_view code(R"(
    local function foo(n)
      return myunknownfunc(1, n)
    end)");

  CHECK_EQ(0, luaL_loadbuffer(lua(), code.data(), code.size(), "code1"));
  CHECK_EQ(0, lua_pcall(lua(), 0, 0, 0));
  int type = lua_getglobal(lua(), "myunknownfunc");
  ASSERT_EQ(LUA_TNIL, type);
}

TEST_F(InterpreterTest, ReplyDepth) {
  auto repeat = [](string_view str, int n) {
    string res;
    for (int i = 0; i < n; ++i)
      res += str;
    return res;
  };

  // A table nested deeper than 128 levels is replaced by an error.
  const string depth_err = "err(ERR reached lua stack limit)";
  const string size_err = "err(ERR reached lua reply size limit)";
  auto count_errors = [&](string_view s) {
    size_t n = 0;
    for (size_t p = s.find(depth_err); p != string_view::npos; p = s.find(depth_err, p + 1))
      ++n;
    return n;
  };
  EXPECT_TRUE(Execute("local x = {} for i = 1, 127 do x = {x} end return x"));
  EXPECT_EQ(repeat("[", 128) + repeat("]", 128), ser_.res);
  EXPECT_TRUE(Execute("local x = {} for i = 1, 128 do x = {x} end return x"));
  EXPECT_EQ(repeat("[", 128) + depth_err + repeat("]", 128), ser_.res);

  // Tables used as map keys take the most stack slots per nesting level.
  EXPECT_TRUE(Execute("local x = {} for i = 1, 128 do x = {map = {[x] = 1}} end return x"));
  EXPECT_EQ(repeat("{", 128) + depth_err + repeat(" i(1)}", 128), ser_.res);

  // Cycles are cut at the same depth, unless they go through fields that are not serialized.
  EXPECT_TRUE(Execute("local t = {}; t[1] = t; return {1, 'a', t}"));
  EXPECT_EQ("[i(1) str(a) " + repeat("[", 127) + depth_err + repeat("]", 128), ser_.res);
  EXPECT_TRUE(Execute("local t = {}; t.map = t; return t"));
  EXPECT_EQ(repeat("{str(map) ", 128) + depth_err + repeat("}", 128), ser_.res);
  EXPECT_TRUE(Execute("local t = {1}; t.self = t; return t"));
  EXPECT_EQ("[i(1)]", ser_.res);
  EXPECT_TRUE(Execute("local t = {map = {a = 1}}; t[1] = t; return t"));
  EXPECT_EQ("{str(a) i(1)}", ser_.res);

  // A cycle with several branches, such as t = {t, t}, is bounded by the budget instead of being
  // expanded into 2^128 tables.
  EXPECT_TRUE(Execute("local t = {}; t[1] = t; t[2] = t; return t", 50));
  EXPECT_LT(ser_.res.size(), 2000u);

  // A wide cycle charges its elements at each level, so it is cut once they use up the budget
  // instead of serializing them at each of 128 levels.
  EXPECT_TRUE(Execute("local t = {}; t[1] = t; t[2] = 2; t[3] = 3; return t", 7));
  EXPECT_EQ("[[" + size_err + " i(2) i(3)] i(2) i(3)]", ser_.res);

  // The depth limit is a constant, so cutting an over-deep branch does not change how a sibling
  // after it is serialized. A within-limit sibling that follows a cut branch is still sent in full:
  // the whole reply holds a single error (for the cut branch), not one per table of the sibling.
  const string deep_cut = "local a = {} for i = 1, 200 do a = {a} end ";
  const string deep_ok = "local b = {} for i = 1, 126 do b = {b} end ";
  EXPECT_TRUE(Execute(deep_ok + "return {b}"));
  EXPECT_EQ(count_errors(ser_.res), 0u);
  EXPECT_TRUE(Execute(deep_cut + deep_ok + "return {a, b}"));
  EXPECT_EQ(count_errors(ser_.res), 1u);

  // A shallow table is still serialized after a deeper one is cut.
  EXPECT_TRUE(Execute("local d = {} for i = 1, 128 do d = {d} end return {d, {1}}"));
  EXPECT_EQ(repeat("[", 128) + depth_err + repeat("]", 127) + " [i(1)]]", ser_.res);

  // A table that does not fit in the budget is cut, while tables without elements, such as empty or
  // status ones, are never cut.
  EXPECT_TRUE(Execute("return {{1}, {}, {map = {}}, {ok = 'OK'}, {err = 'e'}}", 5));
  EXPECT_EQ("[" + size_err + " [] {} status(OK) err(e)]", ser_.res);
  EXPECT_TRUE(Execute("return {1, 2, 3}", 3));
  EXPECT_EQ("[i(1) i(2) i(3)]", ser_.res);
  EXPECT_TRUE(Execute("return {1, 2, 3}", 2));
  EXPECT_EQ(size_err, ser_.res);

  // Scalars count towards the budget, not just tables: the five elements of the first leaf use up
  // a budget of 7, so the sibling table after it is cut.
  EXPECT_TRUE(Execute("return {{1, 2, 3, 4, 5}, {6}}", 7));
  EXPECT_EQ("[[i(1) i(2) i(3) i(4) i(5)] " + size_err + "]", ser_.res);

  // A map that does not fit uses up the budget, as its entries were counted.
  EXPECT_TRUE(Execute("return {{map = {a = 1, b = 2}}, {1}, {}}", 4));
  EXPECT_EQ("[" + size_err + " " + size_err + " []]", ser_.res);

  // A shared (DAG) result whose leaf is a large array is bounded by the budget. Without it the leaf
  // below, reachable through 2^40 paths, would be re-serialized an exponential number of times.
  EXPECT_TRUE(
      Execute("local x = {} for i = 1, 100 do x[i] = i end "
              "for i = 1, 40 do x = {map = {a = x, b = x}} end return x",
              1000));
  EXPECT_LT(ser_.res.size(), 20000u);

  // The default budget grows with the Lua memory in use, so a reply that reaches each of its tables
  // once is sent in full, however large.
  EXPECT_TRUE(Execute("local t = {} for i = 1, 400000 do t[i] = {i, i} end return t"));
  EXPECT_EQ(ser_.res.find("err("), string::npos);
  EXPECT_THAT(ser_.res, testing::EndsWith("[i(399999) i(399999)] [i(400000) i(400000)]]"));

  // A sparse array, here a cyclic one whose length is 2^31, does not fit in the default budget and
  // is cut instead of serializing 2^31 elements.
  EXPECT_TRUE(Execute("local t = {} for i = 0, 31 do t[2^i] = t end t[5] = t return t"));
  EXPECT_EQ(size_err, ser_.res);
}

TEST_F(InterpreterTest, ShallowReplyStack) {
  // Garbage collection does not shrink the stack below reserved slots, so a shallow reply must not
  // reserve the slots of the deepest one (about 8KB).
  auto used_bytes = [this] {
    lua_gc(lua(), LUA_GCCOLLECT);
    return lua_gc(lua(), LUA_GCCOUNT) * 1024 + lua_gc(lua(), LUA_GCCOUNTB);
  };
  const int before = used_bytes();
  RunInline("return {{1}, {map = {a = {}}}}", "shallow", 1);
  intptr_.SerializeResult(&ser_);
  EXPECT_LT(used_bytes() - before, 1024);
}

TEST_F(InterpreterTest, Add) {
  const char* s1 = "return 0";
  const char* s2 = "foobar";

  auto sha_buf1 = Interpreter::FuncSha1(s1);
  auto sha_buf2 = Interpreter::FuncSha1(s2);
  string_view sha1{sha_buf1.data(), sha_buf1.size()};
  string_view sha2{sha_buf2.data(), sha_buf2.size()};

  string err;

  EXPECT_EQ(Interpreter::ADD_OK, intptr_.AddFunction(sha1, "return 0", &err));
  EXPECT_EQ(0, lua_gettop(lua()));

  EXPECT_EQ(Interpreter::COMPILE_ERR, intptr_.AddFunction(sha2, "foobar", &err));
  EXPECT_THAT(err, testing::HasSubstr("syntax error"));
  EXPECT_EQ(0, lua_gettop(lua()));

  EXPECT_TRUE(intptr_.Exists(sha1));
}

// Test cases taken from scripting.tcl
TEST_F(InterpreterTest, Execute) {
  ASSERT_TRUE(Execute("return 42"));
  EXPECT_EQ("i(42)", ser_.res);

  EXPECT_TRUE(Execute("return 'hello'"));
  EXPECT_EQ("str(hello)", ser_.res);

  // Breaks compatibility.
  EXPECT_TRUE(Execute("return 100.5"));
  EXPECT_EQ("d(100.5)", ser_.res);

  EXPECT_TRUE(Execute("return true"));
  EXPECT_EQ("bool(1)", ser_.res);

  EXPECT_TRUE(Execute("return false"));
  EXPECT_EQ("bool(0)", ser_.res);

  EXPECT_TRUE(Execute("return {ok='fine'}"));
  EXPECT_EQ("status(fine)", ser_.res);

  EXPECT_TRUE(Execute("return {err= 'bla'}"));
  EXPECT_EQ("err(bla)", ser_.res);

  EXPECT_TRUE(Execute("return {1, 2, nil, 3}"));
  EXPECT_EQ("[i(1) i(2) nil i(3)]", ser_.res);

  EXPECT_TRUE(Execute("return {1,2,3,'ciao', {1,2}}"));
  EXPECT_EQ("[i(1) i(2) i(3) str(ciao) [i(1) i(2)]]", ser_.res);

  EXPECT_TRUE(Execute("return {map={a=1,b=2}}"));
  EXPECT_THAT(ser_.res, testing::AnyOf("{str(a) i(1) str(b) i(2)}", "{str(b) i(2) str(a) i(1)}"));

  // Wrapper fields are checked in order: err, ok, map. Fields of other types are ignored.
  EXPECT_TRUE(Execute("return {err = 'e', ok = 'o', map = {}}"));
  EXPECT_EQ("err(e)", ser_.res);

  EXPECT_TRUE(Execute("return {err = 42, ok = 'o', map = {}}"));
  EXPECT_EQ("status(o)", ser_.res);

  EXPECT_TRUE(Execute("return {err = false, ok = {}, map = 'm'}"));
  EXPECT_EQ("[]", ser_.res);

  // A wrapper field added to an array is still found.
  EXPECT_TRUE(Execute("local t = {1, 2}; t.err = 'e'; return t"));
  EXPECT_EQ("err(e)", ser_.res);

  // Nested replies leave the stack of their parent unchanged.
  EXPECT_TRUE(Execute("return {{1, err = 42}, {map = {a = {ok = 'o'}}}, {map = 1}, 'x'}"));
  EXPECT_EQ("[[i(1)] {str(a) status(o)} [] str(x)]", ser_.res);

  // Map keys can be tables, and map entries come from both the array and the hash parts.
  EXPECT_TRUE(Execute("return {map = {[{1}] = {map = {10, b = {}}}}}"));
  EXPECT_EQ("{[i(1)] {i(1) i(10) str(b) []}}", ser_.res);
}

TEST_F(InterpreterTest, Call) {
  auto cb = [](auto ca) {
    auto* reply = ca.translator;
    auto* span = ca.args;
    CHECK_GE(span->size(), 1u);
    string_view cmd = span->at(0);
    if (cmd == "string") {
      reply->OnString("foo");
    } else if (cmd == "double") {
      reply->OnDouble(3.1415);
    } else if (cmd == "int") {
      reply->OnInt(42);
    } else if (cmd == "err") {
      reply->OnError("myerr");
    } else if (cmd == "status") {
      reply->OnStatus("mystatus");
    } else {
      LOG(FATAL) << "Invalid param";
    }
  };

  intptr_.SetRedisFunc(cb);
  ASSERT_TRUE(Execute("local var = redis.pcall('string'); return {type(var), var}"));
  EXPECT_EQ("[str(string) str(foo)]", ser_.res);

  EXPECT_TRUE(Execute("local var = redis.pcall('double'); return {type(var), var}"));
  EXPECT_EQ("[str(number) d(3.1415)]", ser_.res);

  EXPECT_TRUE(Execute("local var = redis.pcall('int'); return {type(var), var}"));
  EXPECT_EQ("[str(number) i(42)]", ser_.res);

  EXPECT_TRUE(Execute("local var = redis.pcall('err'); return {type(var), var}"));
  EXPECT_EQ("[str(table) err(myerr)]", ser_.res);

  EXPECT_TRUE(Execute("local var = redis.pcall('status'); return {type(var), var}"));
  EXPECT_EQ("[str(table) status(mystatus)]", ser_.res);
}

TEST_F(InterpreterTest, CallArguments) {
  auto cb = [](auto ca) { ca.translator->OnStatus("OK"); };

  intptr_.SetRedisFunc(cb);
  // The command name (first argument) must be validated like the rest: a non-empty
  // table used to crash because lua_tostring(.,1) returns null while lua_rawlen(.,1)
  // returns 3, causing a memcpy from null in BackedArguments::PushArg.
  EXPECT_FALSE(Execute("return redis.call({1,2,3})"));
  EXPECT_THAT(error_, testing::HasSubstr("must be strings or integers"));

  // Userdata as the command name is rejected as well.
  EXPECT_FALSE(Execute("return redis.call(redis)"));

  // A valid string command name still works.
  EXPECT_TRUE(Execute("return redis.call('ping')")) << error_;

  // A numeric command name is converted deterministically (not via the
  // evaluation-order-dependent lua_tostring/lua_rawlen path).
  vector<string> captured;
  auto capture_cb = [&captured](auto ca) {
    captured.clear();
    for (string_view arg : ca.args->view())
      captured.emplace_back(arg);
    ca.translator->OnStatus("OK");
  };
  intptr_.SetRedisFunc(capture_cb);
  EXPECT_TRUE(Execute("return redis.call(123)")) << error_;
  EXPECT_THAT(captured, testing::ElementsAre("123"));

  EXPECT_TRUE(
      Execute(R"(return redis.call('set', 'key\0suffix', '', 42, 1.5, string.rep('x', 256)))"))
      << error_;
  EXPECT_THAT(captured,
              testing::ElementsAre("set", "key\0suffix"s, "", "42", "1.5", string(256, 'x')));
}

TEST_F(InterpreterTest, CallArray) {
  auto cb = [](auto ca) {
    auto* reply = ca.translator;
    reply->OnArrayStart(2);
    reply->OnArrayStart(1);
    reply->OnArrayStart(2);
    reply->OnNil();
    reply->OnString("s2");
    reply->OnArrayEnd();
    reply->OnArrayEnd();
    reply->OnInt(42);
    reply->OnArrayEnd();
  };

  intptr_.SetRedisFunc(cb);
  EXPECT_TRUE(Execute("local var = redis.call(''); return {type(var), var}"));
  EXPECT_EQ("[str(table) [[[bool(0) str(s2)]] i(42)]]", ser_.res);

  // Deep replies take more lua stack than lua guarantees to C functions.
  int depth = 5000;
  intptr_.SetRedisFunc([&depth](auto ca) {
    for (int i = 0; i < depth; ++i)
      ca.translator->OnArrayStart(1);
    ca.translator->OnInt(1);
    for (int i = 0; i < depth; ++i)
      ca.translator->OnArrayEnd();
  });
  EXPECT_TRUE(Execute(
      "local r, d = redis.call(''), 0; while type(r) == 'table' do d = d + 1; r = r[1] end; "
      "return d"));
  EXPECT_EQ("i(5000)", ser_.res);

  // Past the most the stack can grow, the script gets an error instead.
  depth = 10000;
  EXPECT_TRUE(Execute("return redis.pcall('')"));
  EXPECT_EQ("err(ERR reached lua stack limit)", ser_.res);
  EXPECT_FALSE(Execute("return redis.call('')"));
  EXPECT_THAT(error_, testing::HasSubstr("reached lua stack limit"));
}

TEST_F(InterpreterTest, ArgKeys) {
  vector<string> vec_arr{};
  vector<string_view> slices;
  SetGlobalArray("ARGV", {"foo", "bar"});
  SetGlobalArray("KEYS", {"key1", "key2"});
  EXPECT_TRUE(Execute("return {ARGV[1], KEYS[1], KEYS[2]}"));
  EXPECT_EQ("[str(foo) str(key1) str(key2)]", ser_.res);

  SetGlobalArray("INTKEYS", {"123456", "1"});
  EXPECT_TRUE(Execute("return INTKEYS[1] + 0")) << error_;
  EXPECT_EQ("i(123456)", ser_.res);
}

TEST_F(InterpreterTest, Modules) {
  // cjson module
  EXPECT_TRUE(Execute("return cjson.encode({1, 2, 3})"));
  EXPECT_EQ("str([1,2,3])", ser_.res);
  EXPECT_TRUE(Execute("return cjson.decode('{\"a\": 1}')['a']"));
  EXPECT_EQ("i(1)", ser_.res);

  // cmsgpack module
  EXPECT_TRUE(Execute("return cmsgpack.pack('ok', true)"));
  EXPECT_EQ("str(\xA2ok\xC3)", ser_.res);

  // bit module
  EXPECT_TRUE(Execute("return bit.bor(8, 4, 5)"));
  EXPECT_EQ("i(13)", ser_.res);

  // struct module
  EXPECT_TRUE(Execute("return struct.pack('bbc4', 1, 2, 'test')"));
  EXPECT_EQ("str(\x1\x2test)", ser_.res);
}

TEST_F(InterpreterTest, CjsonMaxDepth) {
  ASSERT_TRUE(Execute(R"(
    local function nested(depth)
      return string.rep('[', depth) .. '1' .. string.rep(']', depth)
    end
    local function check_boundary(json, depth)
      local value = nested(depth)
      local decoded = json.decode(value)
      assert(json.encode(decoded) == value)
      local ok, err = pcall(json.encode, {decoded})
      assert(not ok and err:find('excessive nesting (' .. (depth + 1) .. ')', 1, true), err)
      ok, err = pcall(json.decode, nested(depth + 1))
      assert(not ok and err:find('too many nested data structures (' .. (depth + 1) .. ')', 1, true), err)
    end
    local json = cjson.new()
    for _, setting in ipairs({json.encode_max_depth, json.decode_max_depth}) do
      assert(setting() == 50)
      assert(not pcall(setting, 0))
      assert(not pcall(setting, 1, 2))
    end
    check_boundary(json, 50)
    assert(json.encode_max_depth(10) == 10)
    assert(json.decode_max_depth() == 50)
    assert(json.decode_max_depth(10) == 10)
    assert(json.encode_max_depth(1000) == 10)
    assert(json.decode_max_depth(1000) == 10)
    check_boundary(json, 10)
    check_boundary(cjson, 50)
    assert(json.decode_max_depth(50) == 50)
    assert(json.encode_max_depth() == 10)
    assert(json.encode_max_depth(50) == 50)
    check_boundary(json, 50)
    return true
  )")) << error_;
  EXPECT_EQ("bool(1)", ser_.res);
}

// Strings are encoded with growth checks, also when escapes make the output much longer.
TEST_F(InterpreterTest, CjsonEncodeEscapes) {
  ASSERT_TRUE(Execute(R"(
    for _, n in ipairs({1, 100, 10000, 100000}) do
      local s = string.rep('\0', n)
      local encoded = cjson.encode(s)
      assert(#encoded == n * 6 + 2, #encoded)
      assert(cjson.decode(encoded) == s)
      encoded = cjson.encode({string.rep('"\\/', n)})
      assert(#encoded == n * 6 + 4, #encoded)
    end
    local map = {s = string.rep('x', 70000), a = {'Some', 'String', 'Array'}, n = 100, b = true}
    local decoded = cjson.decode(cjson.encode(map))
    assert(decoded.s == map.s and decoded.a[3] == 'Array' and decoded.n == 100 and decoded.b)
    local ok, err = pcall(cjson.decode, '[1, 2')
    assert(not ok and err:find('at character 6', 1, true), err)
    return true
  )")) << error_;
  EXPECT_EQ("bool(1)", ser_.res);
}

// Whole numbers become integers only when they fit into lua_Integer.
TEST_F(InterpreterTest, CjsonIntegerBounds) {
  EXPECT_TRUE(Execute(R"(
    local res = {}
    for _, s in ipairs({'9223372036854775808', '-9223372036854775808', '9223372036854774784',
                        '1e19', '-1e19', '42', '42.5'}) do
      table.insert(res, math.type(cjson.decode(s)))
    end
    return res
  )")) << error_;
  EXPECT_EQ("[str(float) str(integer) str(integer) str(float) str(float) str(integer) str(float)]",
            ser_.res);
}

TEST_F(InterpreterTest, CmsgpackMaxDepth) {
  ASSERT_TRUE(Execute(R"(
    -- Arrays and maps with a single element, nested 'depth' times.
    local function nested_array(depth)
      return string.rep('\x91', depth) .. '\x01'
    end
    local function nested_map(depth)
      return string.rep('\x81\x01', depth) .. '\x01'
    end
    for _, nested in ipairs({nested_array, nested_map}) do
      local value = cmsgpack.unpack(nested(50))
      for i = 1, 50 do
        value = value[1]
      end
      assert(value == 1)
      for _, depth in ipairs({51, 1000, 100000}) do
        local ok, err = pcall(cmsgpack.unpack, nested(depth))
        assert(not ok and err:find('Too many nested data structures', 1, true), err)
      end
    end

    -- The limit applies to each top level value, not to the sum of them.
    local offset, value = cmsgpack.unpack_one(nested_array(50) .. nested_array(50))
    assert(offset == 51 and type(value) == 'table')
    offset, value = cmsgpack.unpack_one(nested_array(50) .. nested_array(50), offset)
    assert(offset == -1 and type(value) == 'table')
    return true
  )")) << error_;
  EXPECT_EQ("bool(1)", ser_.res);
}

TEST_F(InterpreterTest, CmsgpackRoundTrip) {
  ASSERT_TRUE(Execute(R"(
    local strs = {string.rep('x', 30), string.rep('x', 250), string.rep('x', 65530),
                  string.rep('x', 100000)}
    local big_array, big_map = {}, {}
    for i = 1, 100000 do
      big_array[i] = i
      big_map[tostring(i)] = i
    end
    local map = {s1 = strs[1], s2 = strs[2], s3 = strs[3], s4 = strs[4], d = 0.1, i1 = 1,
                 i2 = 2^40, i3 = -3147483648, a1 = {1, 2, 3}, a2 = big_array, m = big_map,
                 b = false}
    local decoded = cmsgpack.unpack(cmsgpack.pack(map))
    for k, v in pairs(map) do
      if type(v) ~= 'table' then
        assert(decoded[k] == v, k)
      end
    end
    assert(#decoded.a2 == 100000 and decoded.a2[100000] == 100000)
    assert(decoded.m['100000'] == 100000)

    local packed = cmsgpack.pack(strs[1], strs[2], strs[3], strs[4])
    local offset, obj = 0
    for i = 1, 4 do
      offset, obj = cmsgpack.unpack_limit(packed, 1, offset)
      assert(obj == strs[i], i)
    end
    assert(offset == -1)

    local ok, err = pcall(cmsgpack.unpack_limit, packed, -1, 0)
    assert(not ok and err:find('offset of 0 and limit of -1', 1, true), err)
    ok, err = pcall(cmsgpack.unpack_one, packed, #packed + 1)
    assert(not ok and err:find('greater than input length', 1, true), err)

    -- Packing tables with many keys needs stack space for the keys.
    local wide = {}
    for i = 1, 10000 do
      wide['k' .. i] = {i}
    end
    assert(cmsgpack.unpack(cmsgpack.pack(wide)).k10000[1] == 10000)
    return true
  )")) << error_;
  EXPECT_EQ("bool(1)", ser_.res);
}

// Check compatibility with Lua 5.1
TEST_F(InterpreterTest, Compatibility) {
  // unpack is no longer global
  EXPECT_TRUE(Execute("return unpack{1,2,3}"));
  EXPECT_EQ("i(1)", ser_.res);

  string_view test_foreach_template =
      "local t = {1,'two',3;four='yes'}; local out = {};"
      "table.{TESTF} (t, function(k, v) table.insert(out, {k, v}) end); "
      "return out; ";

  // table.foreach was removed
  string test_foreach = absl::StrReplaceAll(test_foreach_template, {{"{TESTF}", "foreach"}});
  EXPECT_TRUE(Execute(test_foreach));
  EXPECT_EQ("[[i(1) i(1)] [i(2) str(two)] [i(3) i(3)] [str(four) str(yes)]]", ser_.res);

  // table.foreachi was removed
  string test_foreachi = absl::StrReplaceAll(test_foreach_template, {{"{TESTF}", "foreachi"}});
  EXPECT_TRUE(Execute(test_foreachi));
  EXPECT_EQ("[[i(1) i(1)] [i(2) str(two)] [i(3) i(3)]]", ser_.res);

  EXPECT_FALSE(Execute("table.foreachi('not-a-table', print);"));  // check invalid args

  // table.getn was replaced with length operator
  EXPECT_TRUE(Execute("return table.getn{1, 2, 3};"));
  EXPECT_EQ("i(3)", ser_.res);

  // table.setn was removed, resizing is no longer needed, it thows an error
  EXPECT_FALSE(Execute("local t = {}; local a = 1; table.setn(t, 100); return a+123;"));
}

TEST_F(InterpreterTest, AsyncReplacement) {
  const string_view kCases[] = {
      R"(
      redis.[A]call('INCR', 'A')
      redis.[A]call('INCR', 'A')
    )",
      R"(
      function test()
        redis.[A]call('INCR', 'A')
      end
    )",
      R"(
      local b = redis.call('GET', 'A') + redis.call('GET', 'B')
    )",
      R"(
      if redis.call('EXISTS', 'A') then redis.[A]call('SET', 'B', 1) end
    )",
      R"(
      while redis.call('EXISTS', 'A') do redis.[A]call('SET', 'B', 1) end
    )",
      R"(
      while
      redis.call('EXISTS', 'A') do
        print("OK")
      end
    )",
      R"(
      print(redis.call('GET', 'A'))
    )",
      R"(
      local table = {
        redis.call('GET', 'A')
      }
    )",
      R"(
      while true do
        redis.[A]call('INCR', 'A')
      end
    )",
      R"(
      if 1 + -- now this is a tricky comment
        redis.call('GET', 'A')
        > 0
      then end
    )",
      R"(
      print('Output'
      ..
      redis.call('GET', 'A')
      )
    )",
      R"(
      while
      0 < -- we have a comment here unfortunately
      redis.call('GET', 'A')
      then end
    )",
      R"(
    while
    -- we have
    -- a tricky
    -- multiline comment
    redis.call('EXISTS')
    do end
    )",
      R"(
    --[[ WE SKIP COMMENT BLOCKS FOR NOW ]]
    redis.call('ECHO', 'TEST')
    )",
      R"(
      redis.[A]pcall('INCR', 'A')
    )",
      R"(
      local x = redis.pcall('GET', 'A')
    )"};

  for (auto test : kCases) {
    auto expected = absl::StrReplaceAll(test, {{"[A]", "a"}});
    auto input = absl::StrReplaceAll(test, {{"[A]", ""}});

    auto result = Interpreter::DetectPossibleAsyncCalls(input);
    string_view output = result ? *result : input;

    EXPECT_EQ(expected, output);
  }
}

// Regression test for #7973: a long contiguous run of non-whitespace characters (or many
// consecutive comment lines) used to make the old std::regex-based implementation recurse deeply
// enough to abort the process via the fiber stack margin check. This must complete without
// crashing regardless of run length.
TEST_F(InterpreterTest, AsyncReplacementLongRun) {
  string long_run(10000, 'x');
  string script = absl::StrCat(long_run, "\nredis.call('GET', 'A')\n");
  auto result = Interpreter::DetectPossibleAsyncCalls(script);
  ASSERT_TRUE(result);
  EXPECT_NE(result->find("redis.acall"), string::npos);

  string many_comments;
  for (int i = 0; i < 5000; ++i)
    absl::StrAppend(&many_comments, "-- comment\n");
  absl::StrAppend(&many_comments, "redis.call('GET', 'A')\n");
  result = Interpreter::DetectPossibleAsyncCalls(many_comments);
  ASSERT_TRUE(result);
  EXPECT_NE(result->find("redis.acall"), string::npos);
}

// A "--" inside a string literal on a continuation line must not be mistaken for a line
// comment: doing so hides the real last token of that line (here the ".." continuation
// operator), making DetectPossibleAsyncCalls think the call is a standalone statement.
TEST_F(InterpreterTest, AsyncReplacementCommentInString) {
  const string_view kCases[] = {
      R"(
      print("Output -- not a comment" ..
        redis.call('GET', 'A')
      )
    )",
      R"(
      print('Output -- not a comment' ..
        redis.call('GET', 'A')
      )
    )",
      R"(
      print("escaped \" -- still a string" ..
        redis.call('GET', 'A')
      )
    )",
  };

  for (auto test : kCases) {
    auto result = Interpreter::DetectPossibleAsyncCalls(test);
    string_view output = result ? *result : test;
    EXPECT_EQ(test, output);
  }
}

// A "--" line-comment scan is line-local and doesn't understand `[[...]]` long strings or
// `\`-newline string continuations, so an apostrophe inside either can leave it thinking the
// line ends "inside" a string, hiding a real trailing comment and thus the true last token of
// the line. When that happens DetectPossibleAsyncCalls must not guess: it should leave the
// script untouched rather than risk rewriting a call whose return value is actually used.
TEST_F(InterpreterTest, AsyncReplacementAmbiguousQuoting) {
  const string_view kCases[] = {
      R"(
      x = [[ it's ok ]] .. -- concat
      redis.call('GET', 'A')
    )",
  };

  for (auto test : kCases) {
    auto result = Interpreter::DetectPossibleAsyncCalls(test);
    string_view output = result ? *result : test;
    EXPECT_EQ(test, output);
  }
}

TEST_F(InterpreterTest, ReplicateCommands) {
  EXPECT_TRUE(Execute("return redis.replicate_commands()"));
  EXPECT_EQ("i(1)", ser_.res);
  EXPECT_TRUE(Execute("redis.replicate_commands()"));
  EXPECT_EQ("nil", ser_.res);
}

TEST_F(InterpreterTest, Log) {
  EXPECT_FALSE(Execute(R"(redis.log('nonsense', 'nonsense'))"));
  EXPECT_THAT(error_, testing::HasSubstr("First argument must be a number (log level)."));
  EXPECT_TRUE(Execute(R"(redis.log(redis.LOG_WARNING, 'warn'))"));
  EXPECT_EQ("nil", ser_.res);
  EXPECT_FALSE(Execute(R"(redis.log(4))"));
  EXPECT_THAT(error_, testing::HasSubstr("requires two arguments or more"));
}

TEST_F(InterpreterTest, ProtectedRawset) {
  // rawset on a plain table is allowed
  EXPECT_TRUE(Execute("local t = {}; rawset(t, 'k', 'v'); return t['k']"));
  EXPECT_EQ("str(v)", ser_.res);

  // rawset on _G or on a library table is blocked.
  for (string_view script :
       {"rawset(_G, 'key', 'value')", "rawset(_G, 'redis', 'value')",
        "rawset(string, 'format', function() end)", "rawset(table, 'sort', function() end)"}) {
    EXPECT_FALSE(Execute(script)) << script;
    EXPECT_THAT(error_, HasSubstr("Attempt to modify a readonly table")) << script;
  }

  // getmetatable(_G) errors, so rawset never runs
  EXPECT_FALSE(Execute("rawset(getmetatable(_G), 'key', 'value')"));
  EXPECT_THAT(error_, HasSubstr("Script attempted to access metatable of global environment"));
}

TEST_F(InterpreterTest, ProtectedSetmetatable) {
  // setmetatable on a plain table is allowed
  EXPECT_TRUE(Execute("local t = {}; setmetatable(t, {}); return 'ok'"));
  EXPECT_TRUE(Execute("local t = setmetatable({}, {}); setmetatable(t, nil); return 'ok'"));

  // setmetatable on _G or on a library table is blocked.
  for (string_view script :
       {"setmetatable(_G, {})", "setmetatable(string, {})", "setmetatable(table, {})",
        "setmetatable(math, {})", "setmetatable(redis, {})", "setmetatable(cjson, nil)"}) {
    EXPECT_FALSE(Execute(script)) << script;
    EXPECT_THAT(error_, HasSubstr("Attempt to modify a readonly table")) << script;
  }

  // getmetatable(_G) errors - mt is unreachable.
  EXPECT_FALSE(Execute("return type(getmetatable(_G))"));
  EXPECT_THAT(error_, HasSubstr("Script attempted to access metatable of global environment"));

  // The second argument must be a table or nil; anything else used to crash the server.
  for (string_view arg : {", 1", ", 'str'", ", true", ", function() end", ""}) {
    string script = absl::StrCat("setmetatable({}", arg, ")");
    EXPECT_FALSE(Execute(script)) << script;
    EXPECT_THAT(error_, HasSubstr("bad argument #2 to 'setmetatable'")) << script;
  }
  EXPECT_FALSE(Execute("setmetatable(1, {})"));
  EXPECT_THAT(error_, HasSubstr("bad argument #1 to 'setmetatable'"));

  // A metatable protected by __metatable can not be replaced.
  EXPECT_FALSE(
      Execute("local t = setmetatable({}, {__metatable = 'locked'}); setmetatable(t, {})"));
  EXPECT_THAT(error_, HasSubstr("cannot change a protected metatable"));
  EXPECT_TRUE(Execute("return getmetatable(setmetatable({}, {__metatable = 'locked'}))"));
  EXPECT_EQ("str(locked)", ser_.res);
}

TEST_F(InterpreterTest, ProtectedGetmetatable) {
  // getmetatable on a plain table is allowed
  EXPECT_TRUE(Execute("local t = {}; return type(getmetatable(t))"));
  EXPECT_EQ("str(nil)", ser_.res);

  // getmetatable on _G is blocked from Lua functions
  EXPECT_FALSE(Execute("local function f() return getmetatable(_G) end; f()"));
  EXPECT_THAT(error_, HasSubstr("Script attempted to access metatable of global environment"));

  // top-level script call is also blocked
  EXPECT_FALSE(Execute("return type(getmetatable(_G))"));
  EXPECT_THAT(error_, HasSubstr("Script attempted to access metatable of global environment"));
}

TEST_F(InterpreterTest, ProtectedGlobalAssignment) {
  // Creating a global is blocked, from a function, through _G and at the top level.
  for (string_view script : {"local function f() x = 1 end; f()", "_G.newkey = 1",
                             "x = 1; return x", "function f() end", "_G['k' .. 1] = 1"}) {
    EXPECT_FALSE(Execute(script)) << script;
    EXPECT_THAT(error_, HasSubstr("Attempt to modify a readonly table")) << script;
  }

  // Reading a nonexistent global is blocked.
  EXPECT_FALSE(Execute("return nosuchglobal"));
  EXPECT_THAT(error_, HasSubstr("Script attempted to access nonexistent global variable"));

  // The body is compiled as a chunk of its own, so it can not close the function early and run
  // code at load time.
  EXPECT_FALSE(Execute("return 1 end redis = nil function g()"));
  EXPECT_TRUE(Execute("return type(redis)"));
  EXPECT_EQ("str(table)", ser_.res);

  // Precompiled bytecode is rejected.
  EXPECT_FALSE(Execute("\x1bLua return 1"));
  EXPECT_THAT(error_, HasSubstr("attempt to load a binary chunk"));

  // Errors are reported at the line of the script body.
  EXPECT_FALSE(Execute("local a = 1\nerror('boom')"));
  EXPECT_THAT(error_, HasSubstr("user_script:2: boom"));
}

// Scripts can not change state that later scripts, including those of other connections, see.
TEST_F(InterpreterTest, ProtectedSharedState) {
  const string_view kScripts[] = {
      "redis = nil",
      "redis.call = function() return 'hijacked' end",
      "string.rep = function() return 'hijacked' end",
      "string.newfunc = function() end",
      "table.insert(string, 'x')",
      "table.remove(table)",
      "math.pi = 3",
      "cjson.encode = nil",
      "cmsgpack.pack = nil",
      "bit.band = nil",
      "struct.pack = nil",
      "dragonfly.randstr = nil",
      "redis.LOG_WARNING = 0",
      "tostring = nil",
      "unpack = nil",
      "getmetatable('').__index = {}",
      "getmetatable('').__add = function() return 1 end",
      "getmetatable('').__index.upper = nil",
      "_G._G = nil",
      "_ENV.redis = nil",
      "local env = _ENV; env.pcall = nil",
  };
  for (string_view script : kScripts) {
    EXPECT_FALSE(Execute(script)) << script;
    EXPECT_THAT(error_, HasSubstr("Attempt to modify a readonly table")) << script;
  }

  // Nothing changed.
  EXPECT_TRUE(Execute(R"(
    return {type(redis), type(redis.call), string.rep('a', 2), math.pi > 3.14, type(cjson.encode),
            type(tostring), type(unpack), ('a'):upper(), redis.LOG_WARNING, type(_G._G),
            type(string.newfunc), '1' + 1}
  )")) << error_;
  EXPECT_EQ(
      "[str(table) str(function) str(aa) bool(1) str(function) str(function) str(function) "
      "str(A) i(3) str(table) str(nil) i(2)]",
      ser_.res);

  // Tables created by a script can be changed.
  EXPECT_TRUE(Execute(R"(
    local t = {}
    t.a = 1
    rawset(t, 'b', 2)
    table.insert(t, 3)
    local mt = setmetatable({}, {__index = string})
    return {t.a, t.b, t[1], mt.upper('x'), cjson.decode('{"a":1}').a}
  )")) << error_;
  EXPECT_EQ("[i(1) i(2) i(3) str(X) i(1)]", ser_.res);

  // KEYS and ARGV are set per call and the script can still change them.
  SetGlobalArray("KEYS", {"k1"});
  SetGlobalArray("ARGV", {"a1"});
  EXPECT_TRUE(Execute("KEYS[2] = 'k2'; table.insert(ARGV, 'a2'); return {KEYS[2], ARGV[2]}"));
  EXPECT_EQ("[str(k2) str(a2)]", ser_.res);
  SetGlobalArray("KEYS", {"k3"});
  EXPECT_TRUE(Execute("return {KEYS[1], KEYS[2]}"));
  EXPECT_EQ("[str(k3)]", ser_.res);

  // But can not replace them.
  EXPECT_FALSE(Execute("KEYS = {}"));
  EXPECT_THAT(error_, HasSubstr("Attempt to modify a readonly table"));
}

TEST_F(InterpreterTest, Robust) {
  // Wrapper fields are read with raw access, so metamethods never run.
  EXPECT_TRUE(Execute(R"(local a = {}
      setmetatable(a,{__index=function() foo() end})
      return a)"));
  EXPECT_EQ("[]", ser_.res);

  EXPECT_TRUE(Execute("return setmetatable({}, {__index = {err = 'e'}})"));
  EXPECT_EQ("[]", ser_.res);
}

TEST_F(InterpreterTest, LoadBytecodeBlocked) {
  // Bytecode passed as string must be rejected.
  EXPECT_TRUE(Execute(R"(
    local bc = string.dump(function() return 1 end)
    local f, err = load(bc, "test", "b")
    return f == nil
  )"));
  EXPECT_EQ("bool(1)", ser_.res);

  // Bytecode delivered via a reader function must also be rejected.
  EXPECT_TRUE(Execute(R"(
    local bc = string.dump(function() return 1 end)
    local i = 0
    local f, err = load(function()
      i = i + 1
      return bc:sub(i, i) ~= "" and bc:sub(i, i) or nil
    end)
    return f == nil
  )"));
  EXPECT_EQ("bool(1)", ser_.res);

  // Source code must still load and execute normally.
  EXPECT_TRUE(Execute(R"(
    local f = load("return 42")
    return f()
  )"));
  EXPECT_EQ("i(42)", ser_.res);
}

TEST_F(InterpreterTest, Unpack) {
  auto cb = [](Interpreter::CallArgs ca) {
    auto* reply = ca.translator;
    reply->OnInt(1);
  };
  intptr_.SetRedisFunc(cb);
  ASSERT_TRUE(lua_checkstack(lua(), 7000));
  bool res = Execute(R"(
local N = 7000

local stringTable = {}
for i = 1, N do
    stringTable[i] = "String " .. i
end
  return redis.pcall('func', unpack(stringTable))
)");

  ASSERT_TRUE(res) << error_;
  EXPECT_EQ("i(1)", ser_.res);
}

TEST_F(InterpreterTest, AvoidIntOverflow) {
  EXPECT_TRUE(Execute("return bit.tohex(65535, -2147483648)"));
  EXPECT_EQ("str(0000FFFF)", ser_.res);
}

TEST_F(InterpreterTest, LuaIntOverflow) {
  EXPECT_FALSE(Execute("EVAL \"struct.pack('>I2147483648', '10')\" 0"));
}

TEST_F(InterpreterTest, LuaGcStatistic) {
  InterpreterManager im(1);
  auto* interpreter = im.Get();

  std::string_view keys[] = {"key1", "key2", "key3", "key4", "key5", "key6", "key7"};
  interpreter->SetGlobalArray("KEYS", SliceSpan{keys});

  auto cb = [](Interpreter::CallArgs ca) {
    auto* reply = ca.translator;
    reply->OnInt(1);
  };
  interpreter->SetRedisFunc(cb);
  // next script generate several big values and set them to the keys
  // after the script is finished, GM isn't called for all values and
  // in the most cases we have more than 300k allocated memory
  // that will be cleaned later in the separate thread
  std::string script = R"(
        for i = 1, 7 do
          local str = string.rep(i, 1024 * 100)
          redis.call('SET', KEYS[1], str .. str)
        end
       )";

  auto sha_buf = Interpreter::FuncSha1(script);
  string_view sha{sha_buf.data(), sha_buf.size()};

  string result;
  Interpreter::AddResult add_res = interpreter->AddFunction(sha, script, &result);
  EXPECT_EQ(Interpreter::ADD_OK, add_res);

  // When script is executed in the most cases we see that not all memory was deallocated
  // immediately and can be deallocated later
  Interpreter::RunResult run_res = interpreter->RunFunction(sha, &error_);
  EXPECT_EQ(Interpreter::RUN_OK, run_res);

  // check that after script is finished not the all memory was deallocated
  uint64_t used_bytes = InterpreterManager::tl_stats().used_bytes;
  EXPECT_GE(used_bytes, 0);

  auto force_gc_calls = InterpreterManager::tl_stats().force_gc_calls;
  // we need return interpreter to update statistic
  // force_gc_calls shouldn't be called
  im.Return(interpreter);
  EXPECT_EQ(force_gc_calls, InterpreterManager::tl_stats().force_gc_calls);
  EXPECT_LE(used_bytes, InterpreterManager::tl_stats().used_bytes);

  used_bytes = InterpreterManager::tl_stats().used_bytes;

  // we get the same interpeter again to call GC in separate thread
  auto* new_interpreter = im.Get();
  EXPECT_EQ(interpreter, new_interpreter);

  // check that even if memory is deallocated in separate thread our statistic is correct
  std::thread t([&] {
    interpreter->RunGC();
    EXPECT_EQ(InterpreterManager::tl_stats().used_bytes, 0);
  });
  t.join();

  im.Return(interpreter);
  EXPECT_GE(used_bytes, InterpreterManager::tl_stats().used_bytes);
}

// Verifies that Return() drains used_bytes_ after RunGC().
// Without this, freed memory is never reflected in tl_stats().used_bytes,
// so every Return() past the threshold triggers a full LUA_GCCOLLECT.
TEST_F(InterpreterTest, GcAccountingAfterReturn) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_lua_mem_gc_threshold, uint64_t{1});

  InterpreterManager im(1);
  auto* interpreter = im.Get();

  // Generate ~100KB of garbage.
  string script = "local s = string.rep('x', 1024 * 100) return #s";
  auto sha_buf = Interpreter::FuncSha1(script);
  string_view sha{sha_buf.data(), sha_buf.size()};

  string result;
  ASSERT_EQ(Interpreter::ADD_OK, interpreter->AddFunction(sha, script, &result));
  ASSERT_EQ(Interpreter::RUN_OK, interpreter->RunFunction(sha, &error_));

  auto& stats = InterpreterManager::tl_stats();
  uint64_t gc_before = stats.force_gc_calls;
  im.Return(interpreter);
  ASSERT_GT(stats.force_gc_calls, gc_before);

  // Re-borrow: if Return() drained used_bytes_ after GC, residual is 0.
  // Bug: without the fix, residual is ~-300KB (stale freed bytes never drained).
  interpreter = im.Get();
  EXPECT_EQ(0, interpreter->TakeUsedBytes());

  absl::SetFlag(&FLAGS_lua_mem_gc_threshold, uint64_t{0});
  im.Return(interpreter);
}

TEST_F(InterpreterTest, RandstrValidation) {
  // Single string: valid size
  ASSERT_TRUE(Execute("return string.len(dragonfly.randstr(1024))"));
  EXPECT_EQ("i(1024)", ser_.res);

  // Multiple strings: valid size and count
  ASSERT_TRUE(Execute("return #dragonfly.randstr(16, 4)"));
  EXPECT_EQ("i(4)", ser_.res);

  // Invalid: wrong argument type
  ASSERT_FALSE(Execute("return dragonfly.randstr('bad')"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr:"));

  // Invalid: too few arguments
  ASSERT_FALSE(Execute("return dragonfly.randstr()"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr:"));

  // Invalid: too many arguments
  ASSERT_FALSE(Execute("return dragonfly.randstr(1, 2, 3)"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr:"));

  constexpr int kMaxRandstrSize = 16 << 20;
  constexpr int kMaxRandstrCount = 32 << 10;

  // Invalid: size = 0
  ASSERT_FALSE(Execute("return dragonfly.randstr(0)"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr: size must be between 1 and"));

  // Invalid: negative size
  ASSERT_FALSE(Execute("return dragonfly.randstr(-1)"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr: size must be between 1 and"));

  // Invalid: size exceeds max
  ASSERT_FALSE(Execute(absl::StrCat("return dragonfly.randstr(", kMaxRandstrSize + 1, ")")));
  EXPECT_THAT(error_, testing::HasSubstr("randstr: size must be between 1 and"));

  // Invalid: count = 0
  ASSERT_FALSE(Execute("return dragonfly.randstr(16, 0)"));
  EXPECT_THAT(error_, testing::HasSubstr("randstr: count must be between 1 and"));

  // Invalid: count exceeds max
  ASSERT_FALSE(Execute(absl::StrCat("return dragonfly.randstr(1, ", kMaxRandstrCount + 1, ")")));
  EXPECT_THAT(error_, testing::HasSubstr("randstr: count must be between 1 and"));
}

TEST_F(InterpreterTest, ResetRetiresOnlyBorrowed) {
  const uint64_t before = InterpreterManager::tl_stats().interpreter_cnt;
  InterpreterManager im(2);

  Interpreter* borrowed = im.Get();
  Interpreter* idle = im.Get();
  im.Return(idle);

  im.Reset();
  // The idle one is gone already, the borrowed one lives until it comes back.
  EXPECT_EQ(InterpreterManager::tl_stats().interpreter_cnt - before, 1u);

  im.Return(borrowed);
  EXPECT_EQ(InterpreterManager::tl_stats().interpreter_cnt, before);

  // Repeated resets must not stack up generations.
  for (int i = 0; i < 5; ++i) {
    Interpreter* ir = im.Get();
    im.Reset();
    im.Return(ir);
  }
  EXPECT_EQ(InterpreterManager::tl_stats().interpreter_cnt, before);
}

TEST_F(InterpreterTest, ErrorHandlerNotReplaceable) {
  EXPECT_FALSE(Execute("__redis__err__handler = function() return {} end return 1"));
  EXPECT_FALSE(Execute("error('boom')"));
  EXPECT_THAT(error_, testing::HasSubstr("boom"));
}

// A script that assigns _ENV must not pass its keys to later runs.
TEST_F(InterpreterTest, EnvironmentIsNotKept) {
  const string_view kKeepKey = "if _ENV.rawget then _ENV = {key = KEYS[1]} end; return _ENV.key";
  for (string_view key : {"first", "second"}) {
    SetGlobalArray("KEYS", {key});
    ASSERT_TRUE(Execute(kKeepKey)) << error_;
    EXPECT_EQ(absl::StrCat("str(", key, ")"), ser_.res);
    intptr_.ResetStack();
  }

  // Also after a run that failed.
  const string_view kFail = "local fail = error; _ENV = {}; fail('boom')";
  for (int i = 0; i < 2; ++i) {
    EXPECT_FALSE(Execute(kFail));
    EXPECT_THAT(error_, testing::HasSubstr("boom"));
    intptr_.ResetStack();
  }
}

// Closures that outlive a run, such as finalizers, don't share the environment of later runs.
TEST_F(InterpreterTest, EnvironmentIsNotShared) {
  const string_view kScript = R"(
    if KEYS[1] == 'first' then
      collectgarbage('stop')
      local key = KEYS[1]
      setmetatable({}, {__gc = function() _ENV = {KEYS = {key}} end})
    else
      collectgarbage('collect')
    end
    return KEYS[1])";
  for (string_view key : {"first", "second"}) {
    SetGlobalArray("KEYS", {key});
    ASSERT_TRUE(Execute(kScript)) << error_;
    EXPECT_EQ(absl::StrCat("str(", key, ")"), ser_.res);
    intptr_.ResetStack();
  }
}

// Scripts can't call each other, which would run the callee in the environment of its last run.
TEST_F(InterpreterTest, ScriptsAreNotGlobals) {
  const string_view kKeepKey = "if _ENV.rawget then _ENV = {key = KEYS[1]} end; return _ENV.key";
  SetGlobalArray("KEYS", {"first"});
  ASSERT_TRUE(Execute(kKeepKey)) << error_;
  intptr_.ResetStack();

  SetGlobalArray("KEYS", {"second"});
  auto sha_buf = Interpreter::FuncSha1(kKeepKey);
  string_view sha{sha_buf.data(), sha_buf.size()};
  EXPECT_FALSE(Execute(absl::StrCat("return f_", sha, "()"))) << ser_.res;
  EXPECT_THAT(error_, testing::HasSubstr("nonexistent global variable"));
}

TEST_F(InterpreterTest, ClearedRedisFunc) {
  intptr_.SetRedisFunc([](auto ca) { ca.translator->OnStatus("OK"); });
  intptr_.ResetStack();
  EXPECT_FALSE(Execute("return redis.call('get', 'x')"));
  EXPECT_THAT(error_, testing::HasSubstr("redis function not defined"));
}

TEST_F(InterpreterTest, UsedBytesDropsWithInterpreter) {
  const uint64_t before = InterpreterManager::tl_stats().used_bytes;
  InterpreterManager im(2);

  std::string err;
  auto sha_buf = Interpreter::FuncSha1("return 1");
  string_view sha{sha_buf.data(), sha_buf.size()};

  Interpreter* ir = im.Get();
  ASSERT_EQ(Interpreter::ADD_OK, ir->AddFunction(sha, "return 1", &err));
  im.Return(ir);
  EXPECT_GT(InterpreterManager::tl_stats().used_bytes, before);

  im.Reset();  // destroying the interpreter must take its memory out of the stat
  EXPECT_EQ(InterpreterManager::tl_stats().used_bytes, before);
}

TEST_F(InterpreterTest, ForeignReturnIsRefused) {
  InterpreterManager im_a(2), im_b(2);

  Interpreter* ir = im_a.Get();
  // Returning to the wrong pool must be refused, not absorbed (else its next Reset underflows).
  EXPECT_DEBUG_DEATH(im_b.Return(ir), "foreign manager");

  im_a.Return(ir);
}

// Adds up array lengths and string sizes, much cheaper than TestSerializer.
class CountingSerializer : public ObjectExplorer {
 public:
  size_t count = 0;

  void OnBool(bool b) final {
  }
  void OnString(std::string_view str) final {
    count += str.size();
  }
  void OnDouble(double d) final {
  }
  void OnInt(int64_t val) final {
  }
  void OnArrayStart(unsigned len) final {
    count += len;
  }
  void OnArrayEnd() final {
  }
  void OnNil() final {
  }
  void OnStatus(std::string_view str) final {
  }
  void OnError(std::string_view str) final {
  }
};

// Runs a script that returns the reply of redis.call('XREAD', ...), so it measures converting the
// reply to Lua tables and serializing the script result. Run with
// --bench --gtest_filter='-*' --benchmark_filter=BM_LuaXReadReply.
static void BM_LuaXReadReply(benchmark::State& state) {
  init_zmalloc_threadlocal(mi_heap_get_backing());

  vector<string> keys, ids, fields;
  for (int64_t i = 0; i < state.range(0); ++i)
    keys.push_back(absl::StrCat("stream:", i));
  for (int64_t i = 1; i <= state.range(1); ++i)
    ids.push_back(absl::StrCat(i, "-0"));
  for (int64_t i = 0; i < state.range(2); ++i)
    fields.push_back(absl::StrCat("field:", i));
  const string value(state.range(3), 'v');

  // Emits a reply shaped like XREAD's: [[key, [[id, [field, value, ...]], ...]], ...].
  auto emit_reply = [&](ObjectExplorer* reply) {
    reply->OnArrayStart(keys.size());
    for (const string& key : keys) {
      reply->OnArrayStart(2);
      reply->OnString(key);
      reply->OnArrayStart(ids.size());
      for (const string& id : ids) {
        reply->OnArrayStart(2);
        reply->OnString(id);
        reply->OnArrayStart(fields.size() * 2);
        for (const string& field : fields) {
          reply->OnString(field);
          reply->OnString(value);
        }
        reply->OnArrayEnd();
        reply->OnArrayEnd();
      }
      reply->OnArrayEnd();
      reply->OnArrayEnd();
    }
    reply->OnArrayEnd();
  };

  string script = absl::StrCat("return redis.call('XREAD', 'COUNT', ", ids.size(), ", 'STREAMS'");
  for (const string& key : keys)
    absl::StrAppend(&script, ", '", key, "'");
  for (size_t i = 0; i < keys.size(); ++i)
    script += ", '0'";
  script += ")";

  Interpreter intptr;
  auto sha_buf = Interpreter::FuncSha1(script);
  string_view sha{sha_buf.data(), sha_buf.size()};
  string error;
  CHECK_EQ(Interpreter::ADD_OK, intptr.AddFunction(sha, script, &error)) << error;

  CountingSerializer reply_size, ser;
  emit_reply(&reply_size);
  for (auto _ : state) {
    intptr.SetRedisFunc([&](Interpreter::CallArgs ca) { emit_reply(ca.translator); });
    CHECK_EQ(Interpreter::RUN_OK, intptr.RunFunction(sha, &error)) << error;
    intptr.SerializeResult(&ser);
    intptr.ResetStack();  // RunFunction leaves the error handler on the stack
  }
  CHECK_EQ(ser.count, reply_size.count * state.iterations());
}
BENCHMARK(BM_LuaXReadReply)
    ->ArgNames({"streams", "count", "fields", "value_bytes"})
    ->Args({1, 1, 1, 8})
    ->Args({1, 16, 1, 8})
    ->Args({1, 64, 1, 8})
    ->Args({1, 16, 4, 128})
    ->Args({8, 1, 1, 8})
    ->Args({8, 16, 1, 8})
    ->Args({32, 1, 1, 8})
    ->Args({32, 1, 4, 128})
    ->Unit(benchmark::kMicrosecond);

}  // namespace dfly
