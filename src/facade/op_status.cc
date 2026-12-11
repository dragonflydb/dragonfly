#include "facade/op_status.h"

#include <ostream>

#include "base/logging.h"
#include "facade/error.h"
#include "facade/resp_expr.h"

namespace std {

std::ostream& operator<<(std::ostream& os, facade::OpStatus op) {
  return os << static_cast<int>(op);
}

}  // namespace std

namespace facade {

std::string_view StatusToMsg(OpStatus status) {
  switch (status) {
    case OpStatus::OK:
      return "OK";
    case OpStatus::KEY_NOTFOUND:
      return kKeyNotFoundErr;
    case OpStatus::WRONG_TYPE:
      return kWrongTypeErr;
    case OpStatus::WRONG_JSON_TYPE:
      return kWrongJsonTypeErr;
    case OpStatus::OUT_OF_RANGE:
      return kIndexOutOfRange;
    case OpStatus::INVALID_FLOAT:
      return kInvalidFloatErr;
    case OpStatus::INVALID_INT:
      return kInvalidIntErr;
    case OpStatus::SYNTAX_ERR:
      return kSyntaxErr;
    case OpStatus::OUT_OF_MEMORY:
      return kOutOfMemory;
    case OpStatus::CORRUPTED_HLL:
      return "-INVALIDOBJ Corrupted HLL object detected.";
    case OpStatus::BUSY_GROUP:
      return "-BUSYGROUP Consumer Group name already exists";
    case OpStatus::INVALID_NUMERIC_RESULT:
      return kInvalidNumericResult;
    case OpStatus::UNBLOCKED:
      return "-UNBLOCKED force unblock from blocking operation, instance state changed (master -> "
             "replica?)";
    case OpStatus::AT_LEAST_ONE_KEY:
      return "at least 1 input key is needed for this command";
    case OpStatus::MEMBER_NOTFOUND:
      return kKeyNotFoundErr;
    case OpStatus::INVALID_JSON_PATH:
      return kInvalidJsonPathErr;
    case OpStatus::INVALID_JSON:
      return kJsonParseError;
    case OpStatus::NAN_OR_INF_DURING_INCR:
      return kNanOrInfDuringIncr;
    case OpStatus::IO_ERROR:
      return kTieredIoError;
    case OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS:
      return kBloomFilterLoadInProgress;
    case OpStatus::BLOOM_FILTER_FULL:
      return kBloomFilterFull;
    case OpStatus::CUCKOO_FILTER_FULL:
      return kCuckooFilterFull;
    case OpStatus::CUCKOO_FILTER_MAX_EXPANSIONS:
      return kCuckooFilterMaxExpansions;
    case OpStatus::CUCKOO_FILTER_INVALID_CAPACITY:
      return kCuckooFilterInvalidCapacity;
    default:
      LOG(ERROR) << "Unsupported status " << status;
      return "Internal error";
  }
}

}  // namespace facade
