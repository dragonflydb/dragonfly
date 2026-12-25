// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/interpreter.h"

#include <absl/base/casts.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>
#include <mimalloc.h>
#include <openssl/evp.h>
#include <xxhash.h>

#include <cstring>
#include <optional>
#include <set>
#include <variant>

#include "base/flags.h"
#include "core/interpreter_polyfill.h"
#include "core/lua_internals.h"
#include "overloaded.h"

extern "C" {
#include <lauxlib.h>
#include <lua.h>
#include <lualib.h>

#include "redis/sds.h"
#include "redis/util.h"

LUALIB_API int(luaopen_cjson)(lua_State* L);
LUALIB_API int(luaopen_struct)(lua_State* L);
LUALIB_API int(luaopen_cmsgpack)(lua_State* L);
LUALIB_API int(luaopen_bit)(lua_State* L);
}

#include <absl/strings/str_format.h>

#include "base/logging.h"

struct LuaGcGen {
  int minormul = 20;
  int majormul = 100;
};
struct LuaGcInc {
  int pause = 200;
  int stepmul = 100;
  int stepsize = 13;
};

using LuaGcFlag = std::variant<std::monostate, LuaGcGen, LuaGcInc>;

ABSL_FLAG(LuaGcFlag, luagc, {},
          "Specifies Lua garabage collector preferences. By default used default lua GC parameters."
          "Format should be 'inc/200/100/13' or 'gen/20/100' where 'inc' and 'gen' are types of "
          "GC, numbers are parameters."
          "For more information check https://www.lua.org/manual/5.4/manual.html#2.5");

ABSL_FLAG(uint64_t, lua_mem_gc_threshold, 10000000,
          "Specifies Lua interpreter's per thread memory limit in bytes after which the GC will be "
          "called forcefully. 0 value remove forced GC calls");

ABSL_FLAG(bool, lua_enable_redis_log, false, "Enable redis.log to write logs from lua script.");

static bool AbslParseFlag(std::string_view in, LuaGcFlag* flag, std::string* err) {
  if (in.empty()) {
    *flag = LuaGcFlag{};
    return true;
  }
  std::vector<std::string_view> parts = absl::StrSplit(in, '/');
  if (parts.size() == 3) {
    if (parts[0] == "gen") {
      LuaGcGen args;
      if (absl::SimpleAtoi(parts[1], &args.minormul) &&
          absl::SimpleAtoi(parts[2], &args.majormul)) {
        *flag = args;
        return true;
      }
    }
  } else if (parts.size() == 4) {
    if (parts[0] == "inc") {
      LuaGcInc args;
      if (absl::SimpleAtoi(parts[1], &args.pause) && absl::SimpleAtoi(parts[2], &args.stepmul) &&
          absl::SimpleAtoi(parts[3], &args.stepsize)) {
        *flag = LuaGcFlag{args};
        return true;
      }
    }
  }
  *err = absl::StrCat("Invalid luagc flag parameters");
  return false;
}

static std::string AbslUnparseFlag(const LuaGcFlag& flag) {
  return std::visit(dfly::Overloaded{
                        [](std::monostate) { return std::string(); },
                        [](const LuaGcGen& gen) {
                          return absl::StrCat("gen", "/", gen.minormul, "/", gen.majormul);
                        },
                        [](const LuaGcInc& inc) {
                          return absl::StrCat("inc", "/", inc.pause, "/", inc.stepmul, "/",
                                              inc.stepsize);
                        },
                    },
                    flag);
}

namespace dfly {
using namespace std;

namespace {

constexpr int kAbortCheckInstructions = 100000;
constexpr char kScriptKilledError[] = "Script killed: blocked its thread for too long";

// EVP_Q_digest is not present in the older versions of OpenSSL.
int EVPDigest(const void* data, size_t datalen, unsigned char* md, size_t* mdlen) {
  unsigned int temp = 0;
  int ret = EVP_Digest(data, datalen, md, &temp, EVP_sha1(), NULL);

  if (mdlen != NULL)
    *mdlen = temp;
  return ret;
}

/* This function is used in order to push an error on the Lua stack in the
 * format used by redis.pcall to return errors, which is a lua table
 * with a single "err" field set to the error string. Note that this
 * table is never a valid reply by proper commands, since the returned
 * tables are otherwise always indexed by integers, never by strings. */
void PushError(lua_State* lua, string_view error, bool trace = true) {
  lua_Debug dbg;

  lua_newtable(lua);
  lua_pushstring(lua, "err");

  /* Attempt to figure out where this function was called, if possible */
  if (trace && lua_getstack(lua, 1, &dbg) && lua_getinfo(lua, "nSl", &dbg)) {
    string msg = absl::StrCat(dbg.source, ": ", dbg.currentline, ": ", error);
    lua_pushlstring(lua, msg.c_str(), msg.size());
  } else {
    lua_pushlstring(lua, error.data(), error.size());
  }
  lua_settable(lua, -3);
}

// Custom object explorer that collects all values into string array
struct StringCollectorTranslator : public ObjectExplorer {
  void OnString(std::string_view str) final {
    values.emplace_back(str);
  }
  void OnArrayStart(unsigned len) final {
    // if values is n't empty it means we can not predict the needed size so reserve can
    // significantly decrease performance
    if (values.empty()) {
      values.reserve(len);
    }
  }
  void OnArrayEnd() final {
  }
  void OnBool(bool b) final {
    OnString(absl::AlphaNum(b).Piece());
  }
  void OnDouble(double d) final {
    OnString(absl::AlphaNum(d).Piece());
  }
  void OnInt(int64_t val) final {
    OnString(absl::AlphaNum(val).Piece());
  }
  void OnNil() final {
    OnString("");
  }
  void OnStatus(std::string_view str) final {
    OnString(str);
  }
  void OnError(std::string_view str) final {
    LOG(ERROR) << str;
  }

  vector<string> values;
};

class RedisTranslator : public ObjectExplorer {
 public:
  RedisTranslator(lua_State* lua) : lua_(lua) {
  }
  void OnBool(bool b) final;
  void OnString(std::string_view str) final;
  void OnDouble(double d) final;
  void OnInt(int64_t val) final;
  void OnArrayStart(unsigned len) final;
  void OnArrayEnd() final;
  void OnNil() final;
  void OnStatus(std::string_view str) final;
  void OnError(std::string_view str) final;

  bool HasError();

  // Whether the reply nests deeper than the lua stack can grow, so it can't be translated.
  bool TooDeep() const {
    return too_deep_;
  }

 private:
  void ArrayPre() {
  }

  void ArrayPost() {
    if (!array_index_.empty()) {
      lua_rawseti(lua_, -2, array_index_.back()++); /* set table at key `i' */
    }
  }

  lua_State* lua_;
  bool has_error_{false};
  bool too_deep_{false};
  // Keep nesting indices inline to avoid a heap allocation for each shallow redis.call array reply.
  absl::InlinedVector<unsigned, 4> array_index_;
};

void RedisTranslator::OnBool(bool b) {
  CHECK(!b) << "Only false (nil) supported";
  ArrayPre();
  lua_pushboolean(lua_, 0);
  ArrayPost();
}

void RedisTranslator::OnString(std::string_view str) {
  ArrayPre();
  lua_pushlstring(lua_, str.data(), str.size());
  ArrayPost();
}

void RedisTranslator::OnDouble(double d) {
  const double kConvertEps = std::numeric_limits<double>::epsilon();

  double fractpart, intpart;
  fractpart = modf(d, &intpart);

  ArrayPre();

  // Convert to integer when possible to allow converting to string without trailing zeros.
  if (abs(fractpart) < kConvertEps && intpart < double(std::numeric_limits<lua_Integer>::max()) &&
      intpart > std::numeric_limits<lua_Integer>::min())
    lua_pushinteger(lua_, static_cast<lua_Integer>(d));
  else
    lua_pushnumber(lua_, d);
  ArrayPost();
}

void RedisTranslator::OnInt(int64_t val) {
  ArrayPre();
  lua_pushinteger(lua_, val);
  ArrayPost();
}

void RedisTranslator::OnNil() {
  ArrayPre();
  lua_pushboolean(lua_, 0);
  ArrayPost();
}

void RedisTranslator::OnStatus(std::string_view str) {
  CHECK(array_index_.empty()) << "unexpected status";
  lua_createtable(lua_, 0, 1);
  lua_pushstring(lua_, "ok");
  lua_pushlstring(lua_, str.data(), str.size());
  lua_settable(lua_, -3);
}

void RedisTranslator::OnError(std::string_view str) {
  has_error_ = true;
  PushError(lua_, str, false);
}

void RedisTranslator::OnArrayStart(unsigned len) {
  // The table and its next element take slots beyond those lua guarantees to C functions.
  if (too_deep_ || !lua_checkstack(lua_, 2)) {
    too_deep_ = true;
    return;
  }
  ArrayPre();
  lua_createtable(lua_, len, 0);
  array_index_.push_back(1);
}

void RedisTranslator::OnArrayEnd() {
  if (too_deep_)
    return;
  CHECK(!array_index_.empty());
  DCHECK(lua_istable(lua_, -1));

  array_index_.pop_back();
  ArrayPost();
}

bool RedisTranslator::HasError() {
  return has_error_;
}

constexpr const char kErrHandlerKey[] = "__dfly_err_handler";

// The registry key of a function that returns a closure whose only upvalue, a new variable, holds
// the argument.
constexpr const char kNewUpvalueKey[] = "__dfly_new_upvalue";

void RunSafe(lua_State* lua, string_view buf, const char* name) {
  CHECK_EQ(0, luaL_loadbuffer(lua, buf.data(), buf.size(), name));
  int err = lua_pcall(lua, 0, 0, 0);
  if (err) {
    const char* errstr = lua_tostring(lua, -1);
    LOG(FATAL) << "Error running " << name << " " << errstr;
  }
}

void Require(lua_State* lua, const char* name, lua_CFunction openf) {
  luaL_requiref(lua, name, openf, 1);
  lua_pop(lua, 1); /* remove lib */
}

string_view TopSv(lua_State* lua) {
  size_t len = 0;
  const char* str = lua_tolstring(lua, -1, &len);
  return {str, len};
}

// Maximal nesting of tables in a script reply, including the root table.
constexpr int kMaxReplyDepth = 128;

// Stack slots used per nesting level: the wrapped map, map key and value, and a key copy.
constexpr int kReplyTableSlots = 4;

// Replaces a table that is nested too deep or for which the stack can not grow.
constexpr string_view kReplyDepthError = "ERR reached lua stack limit";

// Elements a reply may have beyond one per 16 bytes of Lua memory in use. It bounds the expansion
// of tables reached several times (shared or cyclic), which are serialized once per reference.
constexpr size_t kExtraReplyElements = 1 << 20;

// Replaces a table whose elements do not fit in the reply's budget.
constexpr string_view kReplySizeError = "ERR reached lua reply size limit";

// Pops the value on top of the stack and assigns it to the global `name`. Bypasses the read-only
// protection of the global table (and its metamethods), so it must not be reachable from scripts.
void SetGlobalUnprotected(lua_State* lua, const char* name) {
  lua_pushglobaltable(lua);
  bool readonly = lua_isreadonlytable(lua, -1);
  lua_insert(lua, -2);  // Stack: _G value
  lua_pushstring(lua, name);
  lua_insert(lua, -2);  // Stack: _G name value
  lua_enablereadonlytable(lua, -3, 0);
  lua_rawset(lua, -3);
  lua_enablereadonlytable(lua, -1, readonly);
  lua_pop(lua, 1);
}

// Marks the table on top of the stack, its metatable and all tables reachable from them read-only.
void ProtectTablesRecursively(lua_State* lua, absl::flat_hash_set<const void*>* visited) {
  if (!visited->insert(lua_topointer(lua, -1)).second)
    return;

  CHECK(lua_checkstack(lua, 3));
  lua_enablereadonlytable(lua, -1, 1);
  if (lua_getmetatable(lua, -1)) {
    ProtectTablesRecursively(lua, visited);
    lua_pop(lua, 1);
  }

  lua_pushnil(lua);
  while (lua_next(lua, -2) != 0) {
    if (lua_type(lua, -1) == LUA_TTABLE)
      ProtectTablesRecursively(lua, visited);
    lua_pop(lua, 1);
  }
}

// Makes the global environment read-only, so a script can not change state seen by later scripts:
// the global table, every table reachable from it (the libraries) and the metatable of strings.
void ProtectGlobalState(lua_State* lua) {
  absl::flat_hash_set<const void*> visited;
  lua_pushglobaltable(lua);
  ProtectTablesRecursively(lua, &visited);
  lua_pop(lua, 1);

  lua_pushliteral(lua, "");
  CHECK(lua_getmetatable(lua, -1));
  ProtectTablesRecursively(lua, &visited);
  lua_pop(lua, 2);
}

void SetGlobalArrayInternal(lua_State* lua, const char* name, Interpreter::SliceSpan args) {
  lua_createtable(lua, args.size(), 0);
  for (size_t j = 0; j < args.size(); j++) {
    lua_pushlstring(lua, args[j].data(), args[j].size());
    lua_rawseti(lua, -2, j + 1);
  }
  SetGlobalUnprotected(lua, name);
}

/* In case the error set into the Lua stack by PushError() was generated
 * by the non-error-trapping version of redis.pcall(), which is redis.call(),
 * this function will raise the Lua error so that the execution of the
 * script will be halted.
 * This function never returns, it unwinds the Lua call stack until an error handler is found or the
 * script exits */
int RaiseErrorAndAbort(lua_State* lua) {
  lua_pushstring(lua, "err");
  lua_gettable(lua, -2);
  return lua_error(lua);
}

void LoadLibrary(lua_State* lua, const char* libname, lua_CFunction luafunc) {
  lua_pushcfunction(lua, luafunc);
  lua_pushstring(lua, libname);
  lua_call(lua, 1, 0);
}

void InitLua(lua_State* lua) {
  Require(lua, "", luaopen_base);
  Require(lua, LUA_TABLIBNAME, luaopen_table);
  Require(lua, LUA_STRLIBNAME, luaopen_string);
  Require(lua, LUA_MATHLIBNAME, luaopen_math);
  Require(lua, LUA_DBLIBNAME, luaopen_debug);

  LoadLibrary(lua, "cjson", luaopen_cjson);
  LoadLibrary(lua, "struct", luaopen_struct);
  LoadLibrary(lua, "cmsgpack", luaopen_cmsgpack);
  LoadLibrary(lua, "bit", luaopen_bit);

  /* Add a helper function we use for pcall error reporting.
   * Note that when the error is in the C function we want to report the
   * information about the caller, that's what makes sense from the point
   * of view of the user debugging a script. */
  {
    constexpr char errh_func[] =
        "local dbg = debug\n"
        "return function(err)\n"
        "  local i = dbg.getinfo(2,'nSl')\n"
        "  if i and i.what == 'C' then\n"
        "    i = dbg.getinfo(3,'nSl')\n"
        "  end\n"
        "  if i then\n"
        "    return i.source .. ':' .. i.currentline .. ': ' .. err\n"
        "  else\n"
        "    return err\n"
        "  end\n"
        "end\n";
    // Keep the handler in the registry so scripts can not replace it.
    CHECK_EQ(0, luaL_loadbuffer(lua, errh_func, sizeof(errh_func) - 1, "@err_handler_def"));
    CHECK_EQ(0, lua_pcall(lua, 0, 1, 0));
    lua_setfield(lua, LUA_REGISTRYINDEX, kErrHandlerKey);
  }

  {
    constexpr string_view kNewUpvalue = "local value = ...; return function() return value end";
    CHECK_EQ(0, luaL_loadbuffer(lua, kNewUpvalue.data(), kNewUpvalue.size(), "@new_upvalue_def"));
    lua_setfield(lua, LUA_REGISTRYINDEX, kNewUpvalueKey);
  }

  {
    const char code[] = R"(
local dbg=debug
local mt = {}
setmetatable(_G, mt)
-- Writes to globals are rejected by the read-only protection of _G, see ProtectGlobalState().
mt.__index = function (t, n)
  if dbg.getinfo(2) and dbg.getinfo(2, "S").what ~= "C" then
    error("Script attempted to access nonexistent global variable '"..tostring(n).."'", 2)
  end
  return rawget(t, n)
end
-- Restrict load() to text-only mode; binary chunks are not supported.
local _orig_load = load
load = function(chunk, chunkname, mode, env)
  return _orig_load(chunk, chunkname, "t", env)
end
-- Prevent access to _G's metatable.
local _orig_getmetatable = getmetatable
getmetatable = function(t)
  if t == _G then
    error("Script attempted to access metatable of global environment", 2)
  end
  return _orig_getmetatable(t)
end
-- Remove debug library
debug = nil
)";
    RunSafe(lua, code, "@enable_strict_lua");
  }

  lua_pushnil(lua);
  lua_setglobal(lua, "loadfile");
  lua_pushnil(lua);
  lua_setglobal(lua, "dofile");

  // Register deprecated or removed functions to maintain compatibility with 5.1
  register_polyfills(lua);
}

array<char, 40> ToHex(const uint8_t* src) {
  array<char, 40> dest;
  const char cset[] = "0123456789abcdef";
  for (size_t j = 0; j < dest.size() / 2; j++) {
    dest[j * 2] = cset[((src[j] & 0xF0) >> 4)];
    dest[j * 2 + 1] = cset[(src[j] & 0xF)];
  }
  return dest;
}

int DragonflyHashCommand(lua_State* lua) {
  XXH64_hash_t hash = absl::bit_cast<XXH64_hash_t>(lua_tointeger(lua, 1));
  bool requires_sort = lua_toboolean(lua, 2);

  // Pop first two arguments to call RedisGenericCommand from this function with tail
  lua_remove(lua, 1);
  lua_remove(lua, 1);

  // Compute key hash; for MGET hash all key arguments, otherwise just the first
  {
    size_t cmd_len;
    const char* cmd = lua_tolstring(lua, 1, &cmd_len);
    int top = lua_gettop(lua);
    int key_end = absl::EqualsIgnoreCase(absl::string_view(cmd, cmd_len), "mget") ? top : 2;
    for (int i = 2; i <= key_end; ++i) {
      size_t len;
      const char* key = lua_tolstring(lua, i, &len);
      hash = XXH64(key, len, hash);
    }
  }

  // Collect output into custom string collector
  StringCollectorTranslator translator;
  void** ptr = static_cast<void**>(lua_getextraspace(lua));
  reinterpret_cast<Interpreter*>(*ptr)->RedisGenericCommand(Interpreter::CallArgs::PCALL,
                                                            &translator);

  if (requires_sort)
    ranges::sort(translator.values);

  // Compute new hash and return it
  for (string_view str : translator.values)
    hash = XXH64(str.data(), str.size(), hash);

  lua_pushinteger(lua, absl::bit_cast<lua_Integer>(hash));
  return 1;
}

int DragonflyRandstrCommand(lua_State* state) {
  int argc = lua_gettop(state);

  if ((argc < 1 || argc > 2) || lua_type(state, 1) != LUA_TNUMBER) {
    PushError(state, "randstr: expected randstr(size) or randstr(size, count)");
    return RaiseErrorAndAbort(state);
  }

  lua_Integer dsize = lua_tointeger(state, 1);
  lua_remove(state, 1);

  constexpr lua_Integer kMaxRandstrSize = 16 << 20;  // 16 MiB per string
  if (dsize < 1 || dsize > kMaxRandstrSize) {
    PushError(state, absl::StrCat("randstr: size must be between 1 and ", kMaxRandstrSize));
    return RaiseErrorAndAbort(state);
  }

  lua_Integer count = 1;
  if (argc == 2) {
    count = lua_tointeger(state, 1);
    constexpr lua_Integer kMaxRandstrCount = 32 << 10;  // 32k strings
    if (count < 1 || count > kMaxRandstrCount) {
      PushError(state, absl::StrCat("randstr: count must be between 1 and ", kMaxRandstrCount));
      return RaiseErrorAndAbort(state);
    }
  }

  std::string buf(dsize, ' ');

  auto push_str = [dsize, state, &buf]() {
    static const char alphanum[] =
        "0123456789"
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        "abcdefghijklmnopqrstuvwxyz";

    static const char pattern[] = "DRAGONFLY";
    constexpr int pattern_len = sizeof(pattern) - 1;
    constexpr int pattern_interval = 53;
    for (int i = 0; i < dsize; ++i) {
      if (i % pattern_interval == 0 && i + pattern_len <= dsize) {
        // Insert the repeating pattern for better compression of random string.
        buf.replace(i, pattern_len, pattern, pattern_len);
        i += pattern_len - 1;  // Adjust index to skip the pattern
      } else {
        // Fill the rest with semi-random characters for variation
        buf[i] = alphanum[rand() % (sizeof(alphanum) - 1)];
      }
    }
    lua_pushlstring(state, buf.c_str(), buf.length());
  };

  if (argc == 1) {
    push_str();
  } else {
    lua_createtable(state, count, 0);
    for (int i = 1; i <= count; i++) {
      push_str();
      lua_rawseti(state, -2, i);
    }
  }

  return 1;
}

int RedisSha1Command(lua_State* lua) {
  int argc = lua_gettop(lua);
  if (argc != 1) {
    lua_pushstring(lua, "wrong number of arguments");
    return lua_error(lua);
  }

  size_t len;
  const char* s = lua_tolstring(lua, 1, &len);

  auto hex = Interpreter::FuncSha1({s, len});
  lua_pushlstring(lua, hex.data(), hex.size());
  return 1;
}

#define LUA_FORWARD_CALL(fname, args)                                       \
  int fname(lua_State* lua) {                                               \
    void** ptr = static_cast<void**>(lua_getextraspace(lua));               \
    return reinterpret_cast<Interpreter*>(*ptr)->RedisGenericCommand(args); \
  }

LUA_FORWARD_CALL(RedisCallCommand, Interpreter::CallArgs::CALL);
LUA_FORWARD_CALL(RedisPCallCommand, Interpreter::CallArgs::PCALL);
LUA_FORWARD_CALL(RedisACallCommand, Interpreter::CallArgs::ACALL);
LUA_FORWARD_CALL(RedisAPCallCommand, Interpreter::CallArgs::APCALL);
LUA_FORWARD_CALL(DragonflyLockCommand, Interpreter::CallArgs::LOCK);
LUA_FORWARD_CALL(DragonflyUnlockCommand, Interpreter::CallArgs::UNLOCK);

#undef LUA_FORWARD_CALL

/* Returns a table with a single field 'field' set to the string value
 * passed as argument. This helper function is handy when returning
 * a Redis Protocol error or status reply from Lua:
 *
 * return redis.error_reply("ERR Some Error")
 * return redis.status_reply("ERR Some Error")
 */
int SingleFieldTable(lua_State* lua, const char* field) {
  if (lua_gettop(lua) != 1 || lua_type(lua, -1) != LUA_TSTRING) {
    PushError(lua, "wrong number or type of arguments");
    return 1;
  }

  lua_newtable(lua);
  lua_pushstring(lua, field);
  lua_pushvalue(lua, -3);
  lua_settable(lua, -3);
  return 1;
}

int RedisErrorReplyCommand(lua_State* lua) {
  return SingleFieldTable(lua, "err");
}

int RedisStatusReplyCommand(lua_State* lua) {
  return SingleFieldTable(lua, "ok");
}

// no-op
int RedisReplicateCommands(lua_State* lua) {
  lua_pushinteger(lua, 1);
  // number of results (the number of elements pushed to the lua stack
  return 1;
}

int RedisLogCommand(lua_State* lua) {
  int j, argc = lua_gettop(lua);
  sds log;

  if (argc < 2) {
    PushError(lua, "redis.log() requires two arguments or more.");
    return RaiseErrorAndAbort(lua);
  } else if (!lua_isnumber(lua, -argc)) {
    PushError(lua, "First argument must be a number (log level).");
    return RaiseErrorAndAbort(lua);
  }

  if (absl::GetFlag(FLAGS_lua_enable_redis_log)) {
    int level = lua_tonumber(lua, -argc);
    if (level < LL_DEBUG || level > LL_WARNING) {
      PushError(lua, "Invalid log level.");
      return RaiseErrorAndAbort(lua);
    }

    /* Glue together all the arguments */
    log = sdsempty();
    for (j = 1; j < argc; j++) {
      size_t len;
      char* s;

      s = (char*)lua_tolstring(lua, (-argc) + j, &len);
      if (s) {
        if (j != 1)
          log = sdscatlen(log, " ", 1);
        log = sdscatlen(log, s, len);
      }
    }

    switch (level) {
      case LL_DEBUG:
      case LL_VERBOSE:
        VLOG(1) << log;
        break;
      case LL_NOTICE:
        LOG(INFO) << log;
        break;
      case LL_WARNING:
        LOG(WARNING) << log;
      default:
        break;
    }
    sdsfree(log);
  }

  return 0;
}

// See https://www.lua.org/manual/5.3/manual.html#lua_Alloc
void* mimalloc_glue(void* ud, void* ptr, size_t osize, size_t nsize) {
  int64_t& used_bytes = *static_cast<int64_t*>(ud);

  if (nsize == 0) {
    used_bytes -= mi_usable_size(ptr);
    mi_free_size(ptr, osize);
    return nullptr;
  } else if (ptr == nullptr) {
    ptr = mi_malloc(nsize);
    used_bytes += mi_usable_size(ptr);
    return ptr;
  } else {
    const auto old_size = mi_usable_size(ptr);
    ptr = mi_realloc(ptr, nsize);
    if (ptr) {
      used_bytes -= old_size;
      used_bytes += mi_usable_size(ptr);
    }

    return ptr;
  }
}

}  // namespace

Interpreter::Interpreter() {
  InterpreterManager::tl_stats().interpreter_cnt++;

  // interpreter can be runnned in different threads so we need to calculate
  // used memory via &used_bytes_ additional parameter
  lua_ = lua_newstate(mimalloc_glue, &used_bytes_);
  InitLua(lua_);
  void** ptr = static_cast<void**>(lua_getextraspace(lua_));
  *ptr = this;

  auto set_function = [&](const char* name, lua_CFunction func) {
    lua_pushstring(lua_, name);
    lua_pushcfunction(lua_, func);
    lua_settable(lua_, -3);
  };

  /* Register the dragonfly commands table and fields */
  lua_newtable(lua_);
  set_function("ihash", DragonflyHashCommand);       // compute quick integer hash of command result
  set_function("randstr", DragonflyRandstrCommand);  // generate random string or table of those
  set_function("lock", DragonflyLockCommand);        // lock (transactionally) keys
  set_function("unlock", DragonflyUnlockCommand);    // unlock (transactionally)

  lua_setglobal(lua_, "dragonfly");  // set dragonfly as global var
  CHECK(lua_checkstack(lua_, 64));

  /* Register the redis commands table and fields */
  lua_newtable(lua_);
  set_function("call", RedisCallCommand);
  set_function("pcall", RedisPCallCommand);
  set_function("acall", RedisACallCommand);
  set_function("apcall", RedisAPCallCommand);
  set_function("sha1hex", RedisSha1Command);
  set_function("error_reply", RedisErrorReplyCommand);
  set_function("status_reply", RedisStatusReplyCommand);
  set_function("replicate_commands", RedisReplicateCommands);
  set_function("log", RedisLogCommand);

  // Push log levels
  {
    lua_pushinteger(lua_, LL_DEBUG);
    lua_setfield(lua_, -2, "LOG_DEBUG");

    lua_pushinteger(lua_, LL_VERBOSE);
    lua_setfield(lua_, -2, "LOG_VERBOSE");

    lua_pushinteger(lua_, LL_NOTICE);
    lua_setfield(lua_, -2, "LOG_NOTICE");

    lua_pushinteger(lua_, LL_WARNING);
    lua_setfield(lua_, -2, "LOG_WARNING");
  }

  /* Finally set the table as 'redis' global var. */
  lua_setglobal(lua_, "redis");
  CHECK(lua_checkstack(lua_, 64));

  // All globals are set up, lock them.
  ProtectGlobalState(lua_);

  UpdateGCParameters();
}

Interpreter::Interpreter(InterpreterManager* owner, uint64_t generation) : Interpreter() {
  pool_owner_ = owner;
  pool_generation_ = generation;
}

Interpreter::~Interpreter() {
  InterpreterManager::tl_stats().interpreter_cnt--;

  lua_close(lua_);
  // lua_close drove used_bytes_ negative; harvest it so our share leaves the stat.
  InterpreterManager::tl_stats().used_bytes += TakeUsedBytes();
}

array<char, 40> Interpreter::FuncSha1(string_view body) {
  uint8_t digest[EVP_MAX_MD_SIZE];
  EVPDigest(body.data(), body.size(), digest, NULL);

  return ToHex(digest);
}

auto Interpreter::AddFunction(string_view sha, string_view body, string* result) -> AddResult {
  char funcname[43];
  funcname[0] = 'f';
  funcname[1] = '_';
  DCHECK(sha.size() == 40);
  memcpy(funcname + 2, sha.data(), sha.size());
  funcname[42] = '\0';

  int type = lua_getfield(lua_, LUA_REGISTRYINDEX, funcname);
  lua_pop(lua_, 1);

  if (type == LUA_TNIL && !AddInternal(funcname, body, result))
    return COMPILE_ERR;

  return type == LUA_TNIL ? ADD_OK : ALREADY_EXISTS;
}

bool Interpreter::Exists(string_view sha) const {
  DCHECK(lua_);

  if (sha.size() != 40)
    return false;

  char fname[43];
  fname[0] = 'f';
  fname[1] = '_';
  fname[42] = '\0';
  memcpy(fname + 2, sha.data(), 40);

  int type = lua_getfield(lua_, LUA_REGISTRYINDEX, fname);
  lua_pop(lua_, 1);

  return type == LUA_TFUNCTION;
}

void Interpreter::AbortHook(lua_State* lua, lua_Debug* ar) {
  // if we are in error handler already don't replace the existing error with "script killed"
  if (lua_getinfo(lua, "S", ar) && strcmp(ar->source, "@err_handler_def") == 0)
    return;

  if (Interpreter* self = *static_cast<Interpreter**>(lua_getextraspace(lua)); !self->aborted_) {
    if (!self->abort_check_())
      return;

    self->aborted_ = true;
    lua_sethook(lua, AbortHook, LUA_MASKLINE, 0);
  }

  lua_pushstring(lua, kScriptKilledError);
  lua_error(lua);
}

auto Interpreter::RunFunction(string_view sha, std::string* error) -> RunResult {
  DVLOG(2) << "RunFunction " << sha << " " << lua_gettop(lua_);

  DCHECK_EQ(40u, sha.size());

  lua_getfield(lua_, LUA_REGISTRYINDEX, kErrHandlerKey);
  char fname[43];
  fname[0] = 'f';
  fname[1] = '_';
  memcpy(fname + 2, sha.data(), 40);
  fname[42] = '\0';

  int type = lua_getfield(lua_, LUA_REGISTRYINDEX, fname);
  if (type != LUA_TFUNCTION) {
    lua_pop(lua_, 2);

    return NOT_EXISTS;
  }

  // Give each run its own _ENV, the only upvalue of the function, and set it to the globals. The
  // function would keep an _ENV that an earlier run assigned, and closures of that run, such as
  // finalizers, can still assign theirs.
  lua_getfield(lua_, LUA_REGISTRYINDEX, kNewUpvalueKey);
  lua_pushglobaltable(lua_);
  lua_call(lua_, 1, 1);
  lua_upvaluejoin(lua_, -2, 1, -1, 1);
  lua_pop(lua_, 1);

  // At this point the stack holds the error handler and the function.

  aborted_ = false;
  if (abort_check_)
    lua_sethook(lua_, AbortHook, LUA_MASKCOUNT, kAbortCheckInstructions);

  /* We have zero arguments and expect
   * a single return value. */
  int err = lua_pcall(lua_, 0, 1, -2);

  if (abort_check_)
    lua_sethook(lua_, nullptr, 0, 0);

  // A script can catch the hook error and return without triggering another hook.
  if (aborted_) {
    *error = kScriptKilledError;
    return RUN_ERR;
  }

  if (err) {
    const char* msg = lua_isstring(lua_, -1) ? lua_tostring(lua_, -1) : nullptr;
    *error = msg ? msg : "unknown script error";
  }

  return err == 0 ? RUN_OK : RUN_ERR;
}

void Interpreter::SetGlobalArray(const char* name, SliceSpan args) {
  SetGlobalArrayInternal(lua_, name, args);
}

Interpreter::GlobalArrayBuilder Interpreter::CreateGlobalStringArray(unsigned len,
                                                                     const char* name) {
  lua_createtable(lua_, len, 0);
  return GlobalArrayBuilder{lua_, name};
}

void Interpreter::GlobalArrayBuilder::AddElem(unsigned index, std::string_view elem) {
  lua_pushlstring(lua_, elem.data(), elem.size());
  lua_rawseti(lua_, -2, index + 1);
}

Interpreter::GlobalArrayBuilder::~GlobalArrayBuilder() {
  if (lua_) {
    SetGlobalUnprotected(lua_, name_);
  }
}

namespace {

bool IsAsciiSpace(char c) {
  return absl::ascii_isspace(static_cast<unsigned char>(c));
}

bool IsIdentChar(char c) {
  return absl::ascii_isalnum(static_cast<unsigned char>(c)) || c == '_';
}

// True if body[pos - kw.size(), pos) == kw and it's not a suffix of a larger identifier.
bool MatchesWordEndingAt(const string& body, size_t pos, string_view kw) {
  if (pos < kw.size() || body.compare(pos - kw.size(), kw.size(), kw) != 0)
    return false;
  size_t word_start = pos - kw.size();
  return word_start == 0 || !IsIdentChar(body[word_start - 1]);
}

// Result of scanning a single line for a "--" comment marker. `unresolved_string` is set when
// the line ends still "inside" a '...'/"..." literal as seen by this line-local scan - which
// can happen legitimately (an apostrophe inside a `[[...]]` long string, or the closing quote of
// a `\`-newline-continued string, both invisible to this per-line scan) and does not mean the
// line is actually malformed Lua.
struct LineCommentScan {
  size_t comment_start = string_view::npos;
  bool unresolved_string = false;
};

// Finds a "--" line-comment marker in `line`, ignoring occurrences inside a '...' or "..."
// string literal (respecting backslash escapes).
LineCommentScan FindLineCommentStart(string_view line) {
  char in_string = 0;
  for (size_t i = 0; i < line.size(); ++i) {
    char c = line[i];
    if (in_string) {
      if (c == '\\') {
        ++i;  // skip the escaped character, it can't close or start a string
      } else if (c == in_string) {
        in_string = 0;
      }
      continue;
    }
    if (c == '\'' || c == '"') {
      in_string = c;
    } else if (c == '-' && i + 1 < line.size() && line[i + 1] == '-') {
      return {i, false};
    }
  }
  return {string_view::npos, in_string != 0};
}

// Last whitespace-delimited token of `line`, ignoring a trailing "-- comment".
// Returns an empty string for a blank or comment-only line, and nullopt if this line-local scan
// couldn't reliably resolve quoting (see LineCommentScan::unresolved_string) - callers should
// treat the line's continuation status as unknown rather than trusting the returned word.
optional<string> LastWordOfCode(string_view line) {
  LineCommentScan scan = FindLineCommentStart(line);
  if (scan.unresolved_string)
    return nullopt;
  if (scan.comment_start != string_view::npos)
    line = line.substr(0, scan.comment_start);
  size_t end = line.find_last_not_of(" \t\r\v\f");
  if (end == string_view::npos)
    return string();
  size_t start = line.find_last_of(" \t\r\v\f", end);
  start = (start == string_view::npos) ? 0 : start + 1;
  return string(line.substr(start, end - start + 1));
}

bool IsCommentOnlyLine(string_view line) {
  size_t i = 0;
  while (i < line.size() && IsAsciiSpace(line[i]))
    ++i;
  return i + 1 < line.size() && line[i] == '-' && line[i + 1] == '-';
}

}  // namespace

optional<string> Interpreter::DetectPossibleAsyncCalls(string_view body_sv) {
  // We want to detect `redis.call` expressions with unused return values, i.e. they are a
  // standalone statement, not part of a expression, condition, function call or assignment.
  //
  // We search for all `redis.(p)call` statements, that are preceeded on the same line by
  // - `do` or `then` -> first statement in a new block, certainly unused value
  // - no tokens      -> we need to check the previous line, if its part of a multi-line expression.
  //
  // If we need to check the previous line, we search for the last word (before comments, if it has
  // one).
  //
  // NOTE: this used to be a single std::regex with nested quantifiers. libstdc++'s ECMAScript
  // engine backtracks recursively (one stack frame per backtracked character), so a script
  // containing a long contiguous run of non-whitespace characters could exhaust a fiber's small
  // stack and abort the process (see #7973). This is a plain iterative scan instead: no
  // backtracking, no recursion, so stack usage no longer depends on script content.

  // Taken from https://www.lua.org/manual/5.4/manual.html - 3.1 - Lexical conventions

  // If a line ends with it, then most likely the next line belongs to it as well
  static const set<string_view> kContOperators = {
      "+",  "-",  "*",  "/", "%", "^", "#", "&", "~", "|",  "<<", ">>", "//", "==",
      "~=", "<=", ">=", "<", ">", "=", "(", "{", "[", "::", ":",  ",",  ".",  ".."};

  // If a line ends with it, then most likely the next line belongs to it as well
  static const set<string_view> kContTokens = {"and",    "else",   "elseif", "for",  "goto",
                                               "if",     "in",     "local",  "not",  "or",
                                               "repeat", "return", "until",  "while"};

  auto last_n = [](const string& s, size_t n) {
    return s.size() < n ? s : s.substr(s.size() - n, n);
  };

  string body{body_sv};
  vector<size_t> targets;

  // We don't handle comment blocks yet.
  if (body.find("--[[") != string::npos)
    return {};

  size_t search_from = 0;
  while (true) {
    size_t call_pos = body.find("redis.", search_from);
    if (call_pos == string::npos)
      break;

    size_t after = call_pos + 6;
    size_t call_start;  // position right before 'call'/'pcall', where 'a' would be inserted
    if (body.compare(after, 5, "pcall") == 0 || body.compare(after, 4, "call") == 0) {
      call_start = after;
    } else {
      search_from = after;
      continue;
    }
    search_from = call_start;

    // Skip whitespace immediately preceding "redis." (the shared \s* prefix in the old regex),
    // tracking in the same backward pass whether that whitespace run crossed a newline. This
    // only looks at [i, call_pos) - no separate forward scan of the rest of the body, which
    // would make a large single-line script (no newlines at all) an O(n^2) scan overall.
    size_t i = call_pos;
    bool crossed_newline = false;
    while (i > 0 && IsAsciiSpace(body[i - 1])) {
      --i;
      if (body[i] == '\n')
        crossed_newline = true;
    }

    bool is_target = false;
    if (!crossed_newline) {
      // redis.call is preceded on the same line only by whitespace (or nothing).
      if (i == 0 || MatchesWordEndingAt(body, i, "then") || MatchesWordEndingAt(body, i, "do")) {
        is_target = true;
      }
      // Otherwise it directly follows some other token (e.g. "=", "+", "if") on the same line,
      // meaning its return value is used - not a target.
    } else {
      // redis.call starts a new line. Walk back over blank/comment-only lines to find the last
      // real line of code and its last token, to see whether it's a multi-line continuation.
      size_t line_end = i;
      string last_word;
      bool found_real_line = false;
      bool unresolved = false;
      while (line_end > 0) {
        size_t nl = body.rfind('\n', line_end - 1);
        size_t line_start = (nl == string::npos) ? 0 : nl + 1;
        string_view line(body.data() + line_start, line_end - line_start);
        if (!IsCommentOnlyLine(line)) {
          optional<string> word = LastWordOfCode(line);
          if (!word) {
            // This line's quoting couldn't be resolved locally (e.g. an apostrophe inside a
            // `[[...]]` long string, or the closing quote of a `\`-newline-continued string) -
            // we can't tell whether it's a continuation. Don't rewrite: a missed optimization
            // is fine, mistakenly using an async call's return value is not.
            unresolved = true;
            break;
          }
          if (!word->empty()) {
            last_word = std::move(*word);
            found_real_line = true;
            break;
          }
        }
        if (line_start == 0)
          break;
        line_end = line_start - 1;
      }

      if (unresolved) {
        is_target = false;
      } else if (!found_real_line) {
        is_target = true;  // nothing but blanks/comments above - treat as start of script
      } else if (kContOperators.contains(last_n(last_word, 2)) ||
                 kContOperators.contains(last_n(last_word, 1)) || kContTokens.contains(last_word)) {
        is_target = false;
      } else {
        is_target = true;
      }
    }

    if (is_target)
      targets.push_back(call_start);
  }

  if (targets.empty())
    return nullopt;

  // Insert 'a' before 'call' and 'pcall'. Reverse order to preserve positions
  ranges::reverse(targets);
  body.reserve(body.size() + targets.size());
  for (auto pos : targets)
    body.insert(pos, "a");

  VLOG(1) << "Detected " << targets.size() << " aync calls in script";

  return body;
}

bool Interpreter::AddInternal(const char* f_id, string_view body, string* error) {
  // Compile the body as a chunk of its own, so no part of it runs before the script is called.
  // Accept only source text: Lua does not verify binary chunks, so bytecode could break the VM.
  if (luaL_loadbufferx(lua_, body.data(), body.size(), "@user_script", "t")) {
    error->assign(lua_tostring(lua_, -1));
    lua_pop(lua_, 1);  // Remove the error.

    return false;
  }

  // Keep the function in the registry, so that scripts can not call each other.
  lua_setfield(lua_, LUA_REGISTRYINDEX, f_id);
  return true;
}

// An array or a wrapped map whose values are being serialized.
struct Interpreter::ReplyFrame {
  enum State { kDone, kArray, kMapKey, kMapValue } state;
  unsigned index;  // Array elements pushed so far.
  unsigned len;
};

void Interpreter::SerializeResult(ObjectExplorer* serializer) {
  // Each array element or map entry takes at least 16 bytes (a TValue) of Lua memory, so a reply
  // that reaches each of its tables once always fits.
  size_t lua_bytes = size_t(max(lua_gc(lua_, LUA_GCCOUNT), 0)) << 10;
  SerializeResult(serializer, kExtraReplyElements + lua_bytes / 16);
}

void Interpreter::SerializeResult(ObjectExplorer* serializer, size_t max_elements) {
  // Push the wrapper keys once, below a table result, instead of for each of its tables.
  int wrapper_keys_base = lua_gettop(lua_);
  int type = lua_type(lua_, wrapper_keys_base);
  if (type == LUA_TTABLE) {
    if (!lua_checkstack(lua_, 3)) {
      serializer->OnError(kReplyDepthError);
      lua_pop(lua_, 1);
      return;
    }
    lua_pushliteral(lua_, "err");
    lua_pushliteral(lua_, "ok");
    lua_pushliteral(lua_, "map");
    lua_rotate(lua_, wrapper_keys_base, -1);  // Move the result above them.
  }

  // Track nesting explicitly instead of recursing on the fiber's C++ stack.
  // SerializeResultInternal opens at most kMaxReplyDepth nested tables.
  ReplyFrame frames[kMaxReplyDepth];
  int depth = 0;
  do {
    ReplyFrame frame =
        SerializeResultInternal(serializer, type, wrapper_keys_base, depth + 1, &max_elements);
    if (frame.state != ReplyFrame::kDone)
      frames[depth++] = frame;

    // Push the next value to serialize, closing the tables that have none left.
    while (depth > 0) {
      ReplyFrame& parent = frames[depth - 1];
      if (parent.state == ReplyFrame::kArray) {
        if (parent.index < parent.len) {
          type = lua_rawgeti(lua_, -1, ++parent.index);
          break;
        }
        serializer->OnArrayEnd();
        lua_pop(lua_, 1);
      } else if (parent.state == ReplyFrame::kMapValue) {
        parent.state = ReplyFrame::kMapKey;
        type = lua_type(lua_, -1);
        break;  // The value is already at the top of the stack.
      } else if (lua_next(lua_, -2) != 0) {
        parent.state = ReplyFrame::kMapValue;
        lua_pushvalue(lua_, -2);  // Serialize a copy of the key, lua_next needs the original.
        type = lua_type(lua_, -1);
        break;
      } else {
        serializer->OnMapEnd();
        lua_pop(lua_, 2);  // Remove the wrapped map and its wrapper table.
      }
      --depth;
    }
  } while (depth > 0);
  lua_settop(lua_, wrapper_keys_base - 1);  // Pop the wrapper keys, if pushed.
}

// Serialize the value of the given type at the top of the stack, leaving array/map traversal to
// SerializeResult, whose loop inlines it. The wrapper keys "err", "ok" and "map" are at stack
// indices keys, keys + 1 and keys + 2.
inline __attribute__((always_inline)) auto Interpreter::SerializeResultInternal(
    ObjectExplorer* serializer, int type, int wrapper_keys_base, int depth, size_t* budget)
    -> ReplyFrame {
  switch (type) {
    case LUA_TSTRING:
      serializer->OnString(TopSv(lua_));
      break;
    case LUA_TBOOLEAN:
      serializer->OnBool(lua_toboolean(lua_, -1));
      break;
    case LUA_TNUMBER:
      if (lua_isinteger(lua_, -1)) {
        serializer->OnInt(lua_tointeger(lua_, -1));
      } else {
        serializer->OnDouble(lua_tonumber(lua_, -1));
      }
      break;
    case LUA_TTABLE: {
      if (depth > kMaxReplyDepth || !lua_checkstack(lua_, kReplyTableSlots)) {
        serializer->OnError(kReplyDepthError);
        break;
      }

      // Without a hash part, the table has no wrapper fields. Reply arrays and most arrays built
      // by scripts have none, so this skips the lookups for most tables.
      if (LuaTableHasHashPart(lua_, -1)) {
        // Each lookup reuses the stack slot of the previous one.
        lua_pushvalue(lua_, wrapper_keys_base);
        if (lua_rawget(lua_, -2) == LUA_TSTRING) {
          serializer->OnError(TopSv(lua_));
          lua_pop(lua_, 1);
          break;
        }

        lua_copy(lua_, wrapper_keys_base + 1, -1);
        if (lua_rawget(lua_, -2) == LUA_TSTRING) {
          serializer->OnStatus(TopSv(lua_));
          lua_pop(lua_, 1);
          break;
        }

        // A table charges its elements to the budget when it opens, or is replaced by an error if
        // they do not fit. Each serialized value is charged once, so the budget bounds the work.
        lua_copy(lua_, wrapper_keys_base + 2, -1);
        if (lua_rawget(lua_, -2) == LUA_TTABLE) {
          // Calculate length of map part, there is sadly no other way. Stop counting past the
          // budget, and use it up then, so a shared map is not counted again for each reference.
          unsigned len = 0;
          for (lua_pushnil(lua_); len <= *budget && lua_next(lua_, -2) != 0; lua_pop(lua_, 1))
            len++;
          if (len > *budget) {
            lua_pop(lua_, 2);  // The last key and the map.
            *budget = 0;
            serializer->OnError(kReplySizeError);
            break;
          }

          *budget -= len;
          serializer->OnMapStart(len);
          lua_pushnil(lua_);  // The first key for lua_next.
          return {ReplyFrame::kMapKey, 0, 0};
        }
        lua_pop(lua_, 1);  // The map field, which is not a table.
      }

      // lua_rawlen returns size_t: keep the border wide so a huge array can't wrap below the
      // budget and bypass the check. Past it, the border fits unsigned.
      size_t border = lua_rawlen(lua_, -1);
      if (border > *budget) {
        serializer->OnError(kReplySizeError);
        break;
      }

      unsigned len = border;
      *budget -= len;
      serializer->OnArrayStart(len);
      return {ReplyFrame::kArray, 0, len};
    }
    case LUA_TNIL:
      serializer->OnNil();
      break;
    default:
      LOG(ERROR) << "Unsupported type " << lua_typename(lua_, type);
      serializer->OnNil();
  }

  lua_pop(lua_, 1);
  return {};
}

void Interpreter::ResetStack() {
  lua_settop(lua_, 0);
  redis_func_ = nullptr;
}

int64_t Interpreter::RunGC() {
  int64_t before_kb = lua_gc(lua_, LUA_GCCOUNT);
  lua_gc(lua_, LUA_GCCOLLECT);
  int64_t after_kb = lua_gc(lua_, LUA_GCCOUNT);
  LOG_IF(DFATAL, after_kb > before_kb) << "LUA_GCCOLLECT increase memory consumption from "
                                       << before_kb << "kB to " << after_kb << "kB";
  int64_t res = (before_kb - after_kb) * 1024;
  return std::max(int64_t(0), res);
}

void Interpreter::UpdateGCParameters() {
  auto gc = absl::GetFlag(FLAGS_luagc);

  std::visit(dfly::Overloaded{
                 [](std::monostate) {},
                 [&](const LuaGcGen& gen) { lua_gc(lua_, LUA_GCGEN, gen.minormul, gen.majormul); },
                 [&](const LuaGcInc& inc) {
                   lua_gc(lua_, LUA_GCINC, inc.pause, inc.stepmul, inc.stepsize);
                 },
             },
             gc);
}

bool Interpreter::PrepareArgs() {
  int argc = lua_gettop(lua_);
  backed_args_.clear();

  if (argc == 0)
    return true;

  // Validate argument types, including the command name at idx=1.
  for (int idx = 1; idx <= argc; idx++) {
    int t = lua_type(lua_, idx);
    if (t != LUA_TNUMBER && t != LUA_TSTRING) {
      PushError(lua_, "Lua redis() command arguments must be strings or integers");
      return false;
    }
  }

  // Copy all arguments (including the command name at idx=1) into backed_args_.
  // Numbers go through deterministic formatting; doing the same for the command name
  // avoids relying on unspecified evaluation order between lua_tostring and lua_rawlen.
  char tmpbuf[64];
  for (int idx = 1; idx <= argc; idx++) {
    switch (lua_type(lua_, idx)) {
      case LUA_TNUMBER:
        if (lua_isinteger(lua_, idx)) {
          char* next = absl::numbers_internal::FastIntToBuffer(lua_tointeger(lua_, idx), tmpbuf);
          backed_args_.PushArg(string_view{tmpbuf, size_t(next - tmpbuf)});
        } else {
          int fmt_len = absl::SNPrintF(tmpbuf, sizeof(tmpbuf), "%.17g", lua_tonumber(lua_, idx));
          CHECK_GT(fmt_len, 0);
          backed_args_.PushArg(string_view{tmpbuf, size_t(fmt_len)});
        }
        break;
      case LUA_TSTRING: {
        // Fetch the data and byte length together to avoid a second Lua stack lookup.
        size_t len;
        const char* str = lua_tolstring(lua_, idx, &len);
        backed_args_.PushArg(string_view{str, len});
        break;
      }
    }
  }

  lua_pop(lua_, argc);
  return true;
}

// Calls redis function
// Returns false if error needs to be raised.
bool Interpreter::CallRedisFunction(CallArgs::Type call_type, ObjectExplorer* explorer) {
  bool raise_error = (call_type & CallArgs::PCALL) == 0;
  bool async = call_type & CallArgs::ACALL;
  bool tx = call_type & (CallArgs::LOCK | CallArgs::UNLOCK);

  // Calling with custom explorer is not supported with errors or async
  DCHECK(explorer == nullptr || (!raise_error && !async)) << int(call_type);

  // If no custom explorer is set, use default translator
  optional<RedisTranslator> translator;
  if (explorer == nullptr) {
    translator.emplace(lua_);
    explorer = &*translator;
  }

  int top = lua_gettop(lua_);
  cmd_depth_++;
  redis_func_(CallArgs{&backed_args_, explorer, call_type, &raise_error});
  cmd_depth_--;

  backed_args_.MaybeShrink();

  if (!translator)
    return true;

  // Replace the part of the reply that fit on the stack with the error.
  if (translator->TooDeep()) {
    lua_settop(lua_, top);
    translator->OnError(kReplyDepthError);
  }

  // Raise error for regular 'call' command if needed.
  if (raise_error && translator->HasError()) {
    // error is already on top of stack
    return false;
  }

  if (!async && !tx)
    DCHECK_EQ(1, lua_gettop(lua_));

  return true;
}

// Returns number of results, which is always 1 in this case.
// Please note that lua resets the stack once the function returns so no need
// to unwind the stack manually in the function (though lua allows doing this).
int Interpreter::RedisGenericCommand(CallArgs::Type call_type, ObjectExplorer* explorer) {
  /* By using Lua debug hooks it is possible to trigger a recursive call
   * to luaRedisGenericCommand(), which normally should never happen.
   * To make this function reentrant is futile and makes it slower, but
   * we should at least detect such a misuse, and abort. */
  if (cmd_depth_) {
    const char* recursion_warning =
        "luaRedisGenericCommand() recursive call detected. "
        "Are you doing funny stuff with Lua debug hooks?";
    PushError(lua_, recursion_warning);
    return 1;
  }

  bool raise_error = (call_type & CallArgs::PCALL) == 0;

  if (!redis_func_) {
    PushError(lua_, "internal error - redis function not defined");
    if (raise_error) {
      return RaiseErrorAndAbort(lua_);
    }
    return 1;
  }

  // RaiseErrorAndAbort uses longjmp, which skips destructors. Avoid local allocations below.
  if (PrepareArgs()) {
    if (backed_args_.empty() && (call_type & CallArgs::UNLOCK) == 0) {
      PushError(lua_, "Please specify at least one argument for this call");
    } else {
      raise_error = !CallRedisFunction(call_type, explorer);
    }
  }
  if (!raise_error) {
    return 1;
  }
  return RaiseErrorAndAbort(lua_);  // this function never returns, it unwinds the Lua call stack
}

InterpreterManager::Stats& InterpreterManager::Stats::operator+=(const Stats& other) {
  this->used_bytes += other.used_bytes;
  this->interpreter_cnt += other.interpreter_cnt;
  this->blocked_cnt += other.blocked_cnt;

  this->force_gc_calls += other.force_gc_calls;
  this->gc_duration_ns += other.gc_duration_ns;
  this->interpreter_return += other.interpreter_return;
  this->gc_freed_memory += other.gc_freed_memory;

  return *this;
}

InterpreterManager::Stats& InterpreterManager::tl_stats() {
  thread_local Stats stats;
  return stats;
}

InterpreterManager::~InterpreterManager() {
  DCHECK_EQ(available_.size(), total_alive_);  // nothing is borrowed at this point
  for (Interpreter* ir : available_)
    delete ir;
}

Interpreter* InterpreterManager::Get() {
  // Stale (not-yet-returned) interpreters still count against num_, else a Reset could double it.
  bool blocked = waker_.await([this]() { return !available_.empty() || total_alive_ < num_; });
  tl_stats().blocked_cnt += (uint64_t)blocked;

  if (available_.empty()) {
    ++total_alive_;
    return new Interpreter(this, generation_);
  }

  Interpreter* ir = available_.back();
  available_.pop_back();
  return ir;
}

void InterpreterManager::Return(Interpreter* ir) {
  const uint64_t max_memory_usage = absl::GetFlag(FLAGS_lua_mem_gc_threshold);
  using namespace chrono;
  ++tl_stats().interpreter_return;

  // A foreign interpreter (thread migrated mid-borrow) would corrupt our count; refuse it.
  if (ir->pool_owner_ != this) {
    LOG(DFATAL) << "Returning an interpreter to a foreign manager";
    return;
  }

  if (ir->pool_generation_ != generation_) {  // stale: a Reset happened while it was borrowed
    delete ir;
    --total_alive_;
    waker_.notify();
    return;
  }

  int64_t delta = ir->TakeUsedBytes();
  if (max_memory_usage != 0 && (tl_stats().used_bytes + delta) > max_memory_usage) {
    ++tl_stats().force_gc_calls;
    auto before = steady_clock::now();
    tl_stats().gc_freed_memory += ir->RunGC();
    // Include memory freed by GC in delta so used_bytes gets the net result.
    delta += ir->TakeUsedBytes();

    VLOG(2) << "stats_used_bytes: " << tl_stats().used_bytes + delta
            << " lua_mem_gc_threshold: " << max_memory_usage
            << " force_gc_calls: " << tl_stats().force_gc_calls
            << " freed_mem: " << tl_stats().gc_freed_memory;

    auto after = steady_clock::now();
    tl_stats().gc_duration_ns += duration_cast<nanoseconds>(after - before).count();
  }
  tl_stats().used_bytes += delta;

  DCHECK(find(available_.begin(), available_.end(), ir) == available_.end());
  available_.push_back(ir);
  waker_.notify();
}

void InterpreterManager::Reset() {
  // Must not block: the caller may hold one of these, or a lock its holder waits for. Runs to
  // completion without preemption, so concurrent resets on this thread can't interleave.
  ++generation_;
  for (Interpreter* ir : available_)
    delete ir;
  total_alive_ -= available_.size();
  available_.clear();

  waker_.notifyAll();
  VLOG(1) << "InterpreterManager::Reset ended, " << total_alive_ << " interpreters left borrowed";
}

void InterpreterManager::Alter(std::function<void(Interpreter*)> modf) {
  // A Reset() during modf bumps the generation, so Return() destroys the stale taken ones.
  vector<Interpreter*> taken;
  swap(taken, available_);  // swap data because modf can preempt

  for (Interpreter* ir : taken) {
    modf(ir);
    Return(ir);
  }
}

}  // namespace dfly
