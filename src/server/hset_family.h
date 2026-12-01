// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <optional>

#include "facade/op_status.h"
#include "server/common.h"
#include "server/table.h"
namespace dfly {

using facade::OpResult;
using facade::OpStatus;

// Captures the selected HASH implementation after command-line flags have been parsed.
void InitHSetFamilyFlags();

class HSetFamily {
 public:
  static void Register(CommandRegistry* registry);

  static LoadBlobResult LoadZiplistBlob(std::string_view blob, PrimeValue* pv);
  static LoadBlobResult LoadListpackBlob(std::string_view blob, bool deep, PrimeValue* pv);

  // Does not free lp. The returned pointer is StringMap* if --use_oah_map is false, or OAHMap*
  // if it is true. Callers store it as a void* in CompactObj and dispatch via dfly::VisitMap.
  static void* ConvertToStrMap(uint8_t* lp);

  // Apply FIELDEXPIRE to a hash, including empty-key cleanup and absolute-deadline journaling.
  static OpResult<std::vector<long>> ExpireFields(const OpArgs& op_args, std::string_view key,
                                                  uint32_t ttl_sec,
                                                  const facade::ParsedArgs& fields);

  // Returns `field` of the hash `pv` stored at `key`, nullopt if it is missing or expired. Never
  // modifies the hash, so it needs no transaction. Blocks to read an offloaded hash, so `pv` may
  // be invalid after the call.
  static OpResult<std::optional<std::string>> GetFieldValue(const OpArgs& op_args,
                                                            std::string_view key,
                                                            const PrimeValue& pv,
                                                            std::string_view field);
};

}  // namespace dfly
