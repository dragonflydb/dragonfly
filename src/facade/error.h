// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace facade {

std::string WrongNumArgsError(std::string_view cmd);
std::string ConfigSetFailed(std::string_view config_name);
std::string InvalidExpireTime(std::string_view cmd);
std::string UnknownSubCmd(std::string_view subcmd, std::string_view cmd);

inline constexpr char kSyntaxErr[] = "syntax error";
inline constexpr char kWrongTypeErr[] =
    "-WRONGTYPE Operation against a key holding the wrong kind of value";
inline constexpr char kWrongJsonTypeErr[] = "-WRONGTYPE wrong JSON type of path value";
inline constexpr char kKeyNotFoundErr[] = "no such key";
inline constexpr char kInvalidIntErr[] = "value is not an integer or out of range";
inline constexpr char kInvalidFloatErr[] = "value is not a valid float";
inline constexpr char kUintErr[] = "value is out of range, must be positive";
inline constexpr char kCountNotGreaterThanZeroErr[] = "count should be greater than 0";
inline constexpr char kTimeoutNegativeErr[] = "timeout is negative";
inline constexpr char kTimeoutNotFloatErr[] = "timeout is not a float or out of range";
inline constexpr char kTimeoutOutOfRangeErr[] = "timeout is out of range";
inline constexpr char kInvalidNumFields[] = "Number of fields must be a positive integer";
inline constexpr char kIncrOverflow[] = "increment or decrement would overflow";
inline constexpr char kDbIndOutOfRangeErr[] = "DB index is out of range";
inline constexpr char kInvalidDbIndErr[] = "invalid DB index";
inline constexpr char kScriptNotFound[] = "-NOSCRIPT No matching script. Please use EVAL.";
inline constexpr char kAuthRejected[] =
    "-WRONGPASS invalid username-password pair or user is disabled.";
inline constexpr char kExpiryOutOfRange[] = "expiry is out of range";
inline constexpr char kIndexOutOfRange[] = "index out of range";
inline constexpr char kOutOfMemory[] = "Out of memory";
inline constexpr char kNoSuchClient[] = "No such client";
inline constexpr char kInvalidNumericResult[] = "result is not a number";
inline constexpr char kClusterNotConfigured[] = "Cluster is not yet configured";
inline constexpr char kLoadingErr[] = "-LOADING Dragonfly is loading the dataset in memory";
inline constexpr char kUndeclaredKeyErr[] = "script tried accessing undeclared key";
inline constexpr char kInvalidDumpValueErr[] = "DUMP payload version or checksum are wrong";
inline constexpr char kInvalidJsonPathErr[] = "invalid JSON path";
inline constexpr char kJsonParseError[] = "failed to parse JSON";
inline constexpr char kNanOrInfDuringIncr[] = "increment would produce NaN or Infinity";
inline constexpr char kCrossSlotError[] = "-CROSSSLOT Keys in request don't hash to the same slot";
inline constexpr char kTieredIoError[] = "IO error when reading value from tiered storage";
inline constexpr char kInvalidHllError[] = "Key is not a valid HyperLogLog string value";

inline constexpr char kSyntaxErrType[] = "syntax_error";
inline constexpr char kScriptErrType[] = "script_error";
inline constexpr char kConfigErrType[] = "config_error";
inline constexpr char kSearchErrType[] = "search_error";
inline constexpr char kWrongTypeErrType[] = "wrong_type";
inline constexpr char kRestrictDenied[] = "restrict_denied";
inline constexpr char kNoGroupErrType[] = "no_group_error";
inline constexpr char kNoAuthErrType[] = "no_auth";

inline constexpr char kBloomFilterLoadInProgress[] = "bloom filter load in progress";
inline constexpr char kBloomFilterFull[] = "non scaling filter is full";
inline constexpr char kCuckooFilterFull[] = "Filter is full";
inline constexpr char kCuckooFilterMaxExpansions[] = "Maximum expansions reached";

inline constexpr uint64_t kCuckooFilterMaxCapacity = 1ULL << 30;
inline constexpr char kCuckooFilterInvalidCapacity[] =
    "CF: capacity must be in the range [2 * bucket size, 1073741824]";
static_assert(kCuckooFilterMaxCapacity == 1073741824,
              "update the literal in kCuckooFilterInvalidCapacity above too");

}  // namespace facade
