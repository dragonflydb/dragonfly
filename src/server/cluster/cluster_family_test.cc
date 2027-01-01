// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include <absl/cleanup/cleanup.h>
#include <absl/flags/reflection.h>
#include <gmock/gmock-matchers.h>
#include <gtest/gtest-matchers.h>

#include <atomic>
#include <iterator>
#include <random>
#include <string>
#include <string_view>
#include <utility>

#include "absl/strings/str_replace.h"
#include "absl/strings/substitute.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/compact_object.h"
#include "core/detail/gen_utils.h"
#include "core/page_usage/page_usage_stats.h"
#include "facade/facade_test.h"
#include "server/cluster/incoming_slot_migration.h"
#include "server/cluster_support.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/journal/journal.h"
#include "server/journal/serializer.h"
#include "server/namespaces.h"
#include "server/test_utils.h"
#include "server/tiered_storage.h"
#include "util/fibers/fibers.h"

extern "C" {
#include "redis/crc16.h"
}

ABSL_DECLARE_FLAG(bool, force_epoll);
ABSL_DECLARE_FLAG(bool, multi_exec_squash);

namespace dfly::cluster {
namespace {

using namespace std;
using namespace testing;

class ClusterFamilyTest : public BaseFamilyTest {
 public:
  ClusterFamilyTest() = default;

 protected:
  virtual void ConfigureClusterFlags() {
    SetTestFlag("cluster_mode", "yes");
  }

  void SetUp() override {
    ConfigureClusterFlags();
    BaseFamilyTest::SetUp();
  }

  static constexpr string_view kInvalidConfiguration = "Invalid cluster configuration";

  string GetMyId() {
    return Run({"cluster", "myid"}).GetString();
  }

  void ConfigSingleNodeCluster(string id) {
    string config_template = R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": 16383
            }
          ],
          "master": {
            "id": "$0",
            "ip": "10.0.0.1",
            "port": 7000,
            "health": "online"
          },
          "replicas": []
        }
      ])json";
    string config = absl::Substitute(config_template, id);
    EXPECT_EQ(RunPrivileged({"dflycluster", "config", config}), "OK");
  }
};

// Concurrent ReportError() and ReportFatalError() used to take the mutexes in opposite order
TEST_F(ClusterFamilyTest, IncomingMigrationConcurrentErrorsNoDeadlock) {
  IncomingSlotMigration migration("source", service_.get(), SlotRanges({{0, 16383}}), false);
  constexpr int kIters = 20000;
  auto fatal = pp_->at(0)->LaunchFiber([&] {
    for (int i = 0; i < kIters; ++i) {
      migration.ReportFatalError(GenericError("fatal"));
    }
  });
  auto error = pp_->at(1)->LaunchFiber([&] {
    for (int i = 0; i < kIters; ++i) {
      migration.ReportError(GenericError("error"));
    }
  });
  fatal.Join();
  error.Join();

  EXPECT_EQ(migration.GetState(), MigrationState::C_FATAL);
  EXPECT_EQ(migration.GetErrorStr(), "fatal");
  EXPECT_EQ(migration.GetErrorsCount(), 2 * kIters);
}

TEST_F(ClusterFamilyTest, ClusterConfigInvalidJSON) {
  EXPECT_THAT(RunPrivileged({"dflycluster", "config", "invalid JSON"}),
              ErrArg("Invalid cluster configuration."));

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:fail"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:0"));

  EXPECT_THAT(Run({"cluster", "shards"}), ErrArg("Cluster is not yet configured"));
  EXPECT_THAT(Run({"cluster", "slots"}), ErrArg("Cluster is not yet configured"));
  EXPECT_THAT(Run({"cluster", "nodes"}), ErrArg("Cluster is not yet configured"));
}

TEST_F(ClusterFamilyTest, ClusterConfigInvalidConfig) {
  EXPECT_THAT(RunPrivileged({"dflycluster", "config", "[]"}), ErrArg(kInvalidConfiguration));

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:fail"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:0"));
}

TEST_F(ClusterFamilyTest, ClusterConfigInvalidMissingSlots) {
  EXPECT_THAT(RunPrivileged({"dflycluster", "config", R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": 100
            }
          ],
          "master": {
            "id": "abcd1234",
            "ip": "10.0.0.1",
            "port": 7000
          },
          "replicas": []
        }
      ])json"}),
              ErrArg(kInvalidConfiguration));

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:fail"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:0"));
}

TEST_F(ClusterFamilyTest, ClusterConfigInvalidOverlappingSlots) {
  EXPECT_THAT(RunPrivileged({"dflycluster", "config", R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": 1000
            }
          ],
          "master": {
            "id": "abcd1234",
            "ip": "10.0.0.1",
            "port": 7000
          },
          "replicas": []
        },
        {
          "slot_ranges": [
            {
              "start": 800,
              "end": 16383
            }
          ],
          "master": {
            "id": "abcd1234",
            "ip": "10.0.0.1",
            "port": 7000
          },
          "replicas": []
        }
      ])json"}),
              ErrArg(kInvalidConfiguration));

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:fail"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:0"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:0"));
}

TEST_F(ClusterFamilyTest, ClusterConfigNoReplicas) {
  ConfigSingleNodeCluster("abcd1234");
  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:ok"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:1"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:1"));

  EXPECT_THAT(
      Run({"cluster", "shards"}),
      RespElementsAre(RespArray(ElementsAre("slots",                                            //
                                            RespArray(ElementsAre(IntArg(0), IntArg(16'383))),  //
                                            "nodes",                                            //
                                            RespArray(ElementsAre(                              //
                                                RespArray(ElementsAre(                          //
                                                    "id", "abcd1234",                           //
                                                    "endpoint", "10.0.0.1",                     //
                                                    "ip", "10.0.0.1",                           //
                                                    "port", IntArg(7000),                       //
                                                    "role", "master",                           //
                                                    "replication-offset", IntArg(0),            //
                                                    "health", "online"))))))));

  EXPECT_THAT(Run({"get", "x"}).GetString(),
              testing::MatchesRegex(R"(MOVED [0-9]+ 10.0.0.1:7000)"));
  EXPECT_THAT(Run({"move", "x", "1"}).GetString(),
              testing::MatchesRegex(R"(MOVED [0-9]+ 10.0.0.1:7000)"));

  EXPECT_THAT(Run({"cluster", "slots"}),
              RespElementsAre(RespArray(ElementsAre(IntArg(0),              //
                                                    IntArg(16'383),         //
                                                    RespArray(ElementsAre(  //
                                                        "10.0.0.1",         //
                                                        IntArg(7'000),      //
                                                        "abcd1234"))))));

  EXPECT_EQ(Run({"cluster", "nodes"}),
            "abcd1234 10.0.0.1:7000@7000 master - 0 0 0 connected 0-16383\n");
}

TEST_F(ClusterFamilyTest, ClusterConfigFull) {
  EXPECT_EQ(RunPrivileged({"dflycluster", "config", R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": 16383
            }
          ],
          "master": {
            "id": "abcd1234",
            "ip": "10.0.0.1",
            "port": 7000,
            "health": "online"
          },
          "replicas": [
            {
              "id": "wxyz",
              "ip": "10.0.0.10",
              "port": 8000,
              "health": "online"
            }
          ]
        }
      ])json"}),
            "OK");

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:ok"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:2"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:1"));

  EXPECT_THAT(
      Run({"cluster", "shards"}),
      RespElementsAre(RespArray(ElementsAre("slots",                                            //
                                            RespArray(ElementsAre(IntArg(0), IntArg(16'383))),  //
                                            "nodes",                                            //
                                            RespArray(ElementsAre(                              //
                                                RespArray(ElementsAre(                          //
                                                    "id", "abcd1234",                           //
                                                    "endpoint", "10.0.0.1",                     //
                                                    "ip", "10.0.0.1",                           //
                                                    "port", IntArg(7000),                       //
                                                    "role", "master",                           //
                                                    "replication-offset", IntArg(0),            //
                                                    "health", "online")),                       //
                                                RespArray(ElementsAre(                          //
                                                    "id", "wxyz",                               //
                                                    "endpoint", "10.0.0.10",                    //
                                                    "ip", "10.0.0.10",                          //
                                                    "port", IntArg(8000),                       //
                                                    "role", "replica",                          //
                                                    "replication-offset", IntArg(0),            //
                                                    "health", "online"))))))));

  EXPECT_THAT(Run({"cluster", "slots"}),
              RespElementsAre(RespArray(ElementsAre(IntArg(0),              //
                                                    IntArg(16'383),         //
                                                    RespArray(ElementsAre(  //
                                                        "10.0.0.1",         //
                                                        IntArg(7'000),      //
                                                        "abcd1234")),       //
                                                    RespArray(ElementsAre(  //
                                                        "10.0.0.10",        //
                                                        IntArg(8'000),      //
                                                        "wxyz"))))));

  EXPECT_EQ(Run({"cluster", "nodes"}),
            "abcd1234 10.0.0.1:7000@7000 master - 0 0 0 connected 0-16383\n"
            "wxyz 10.0.0.10:8000@8000 slave abcd1234 0 0 0 connected\n");
}

TEST_F(ClusterFamilyTest, ClusterConfigFullMultipleInstances) {
  EXPECT_EQ(RunPrivileged({"dflycluster", "config", R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": 10000
            }
          ],
          "master": {
            "id": "abcd1234",
            "ip": "10.0.0.1",
            "port": 7000,
            "health": "fail"
          },
          "replicas": [
            {
              "id": "wxyz",
              "ip": "10.0.0.10",
              "port": 8000,
              "health": "online"
            }
          ]
        },
        {
          "slot_ranges": [
            {
              "start": 10001,
              "end": 16383
            }
          ],
          "master": {
            "id": "efgh7890",
            "ip": "10.0.0.2",
            "port": 7001,
            "health": "online"
          },
          "replicas": [
            {
              "id": "qwerty",
              "ip": "10.0.0.11",
              "port": 8001,
              "health": "online"
            },
             {
              "id": "qwerty1",
              "ip": "10.0.0.12",
              "port": 8002,
              "health": "loading"
            },
             {
              "id": "qwerty2",
              "ip": "10.0.0.13",
              "port": 8003,
              "health": "fail"
            },
             {
              "id": "qwerty3",
              "ip": "10.0.0.14",
              "port": 8004,
              "health": "hidden"
            }
          ]
        }
      ])json"}),
            "OK");

  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:ok"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:7"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:2"));

  EXPECT_THAT(Run({"cluster", "shards"}),
              RespArray(ElementsAre(
                  RespArray(ElementsAre("slots",                                                 //
                                        RespArray(ElementsAre(IntArg(0), IntArg(10'000))),       //
                                        "nodes",                                                 //
                                        RespArray(ElementsAre(                                   //
                                            RespArray(ElementsAre(                               //
                                                "id", "abcd1234",                                //
                                                "endpoint", "10.0.0.1",                          //
                                                "ip", "10.0.0.1",                                //
                                                "port", IntArg(7000),                            //
                                                "role", "master",                                //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "fail")),                              //
                                            RespArray(ElementsAre(                               //
                                                "id", "wxyz",                                    //
                                                "endpoint", "10.0.0.10",                         //
                                                "ip", "10.0.0.10",                               //
                                                "port", IntArg(8000),                            //
                                                "role", "replica",                               //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "online")))))),                        //
                  RespArray(ElementsAre("slots",                                                 //
                                        RespArray(ElementsAre(IntArg(10'001), IntArg(16'383))),  //
                                        "nodes",                                                 //
                                        RespArray(ElementsAre(                                   //
                                            RespArray(ElementsAre(                               //
                                                "id", "efgh7890",                                //
                                                "endpoint", "10.0.0.2",                          //
                                                "ip", "10.0.0.2",                                //
                                                "port", IntArg(7001),                            //
                                                "role", "master",                                //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "online")),                            //
                                            RespArray(ElementsAre(                               //
                                                "id", "qwerty",                                  //
                                                "endpoint", "10.0.0.11",                         //
                                                "ip", "10.0.0.11",                               //
                                                "port", IntArg(8001),                            //
                                                "role", "replica",                               //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "online")),                            //
                                            RespArray(ElementsAre(                               //
                                                "id", "qwerty1",                                 //
                                                "endpoint", "10.0.0.12",                         //
                                                "ip", "10.0.0.12",                               //
                                                "port", IntArg(8002),                            //
                                                "role", "replica",                               //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "loading")),                           //
                                            RespArray(ElementsAre(                               //
                                                "id", "qwerty2",                                 //
                                                "endpoint", "10.0.0.13",                         //
                                                "ip", "10.0.0.13",                               //
                                                "port", IntArg(8003),                            //
                                                "role", "replica",                               //
                                                "replication-offset", IntArg(0),                 //
                                                "health", "fail")))))))));

  EXPECT_THAT(Run({"cluster", "slots"}),
              RespArray(ElementsAre(                            //
                  RespArray(ElementsAre(IntArg(0),              //
                                        IntArg(10'000),         //
                                        RespArray(ElementsAre(  //
                                            "10.0.0.1",         //
                                            IntArg(7'000),      //
                                            "abcd1234")),       //
                                        RespArray(ElementsAre(  //
                                            "10.0.0.10",        //
                                            IntArg(8'000),      //
                                            "wxyz")))),         //
                  RespArray(ElementsAre(IntArg(10'001),         //
                                        IntArg(16'383),         //
                                        RespArray(ElementsAre(  //
                                            "10.0.0.2",         //
                                            IntArg(7'001),      //
                                            "efgh7890")),       //
                                        RespArray(ElementsAre(  //
                                            "10.0.0.11",        //
                                            IntArg(8'001),      //
                                            "qwerty")))))));

  EXPECT_THAT(Run({"cluster", "nodes"}),
              "abcd1234 10.0.0.1:7000@7000 master - 0 0 0 disconnected 0-10000\n"
              "wxyz 10.0.0.10:8000@8000 slave abcd1234 0 0 0 connected\n"
              "efgh7890 10.0.0.2:7001@7001 master - 0 0 0 connected 10001-16383\n"
              "qwerty 10.0.0.11:8001@8001 slave efgh7890 0 0 0 connected\n"
              "qwerty1 10.0.0.12:8002@8002 slave efgh7890 0 0 0 connected\n"
              "qwerty2 10.0.0.13:8003@8003 slave efgh7890 0 0 0 disconnected\n");

  absl::InsecureBitGen eng;
  while (true) {
    string random_key = GetRandomHex(eng, 40);
    SlotId slot = KeySlot(random_key);
    if (slot > 10'000) {
      continue;
    }

    EXPECT_THAT(Run({"get", random_key}).GetString(),
                testing::MatchesRegex(R"(MOVED [0-9]+ 10.0.0.1:7000)"));
    break;
  }

  while (true) {
    string random_key = GetRandomHex(eng, 40);
    SlotId slot = KeySlot(random_key);
    if (slot <= 10'000) {
      continue;
    }

    EXPECT_THAT(Run({"get", random_key}).GetString(),
                testing::MatchesRegex(R"(MOVED [0-9]+ 10.0.0.2:7001)"));
    break;
  }
}

TEST_F(ClusterFamilyTest, ClusterGetSlotInfoInvalid) {
  constexpr string_view kErr = "ERR syntax error";
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo"}), ErrArg(kErr));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "s"}), ErrArg(kErr));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots"}), ErrArg(kErr));
}

TEST_F(ClusterFamilyTest, ClusterGetSlotInfo) {
  ConfigSingleNodeCluster(GetMyId());

  constexpr string_view kKey = "some-key";
  const SlotId slot = KeySlot(kKey);
  EXPECT_NE(slot, 0) << "We need to choose another key";

  const string value(1'000, '#');  // Long string - to use heap
  EXPECT_EQ(Run({"SET", kKey, value}), "OK");

  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", absl::StrCat(slot)}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(0), "key_count", IntArg(0), "total_reads", IntArg(0),
                                "total_writes", IntArg(0), "memory_bytes", IntArg(0))),
          RespArray(ElementsAre(IntArg(slot), "key_count", IntArg(1), "total_reads", IntArg(0),
                                "total_writes", IntArg(1), "memory_bytes", Not(IntArg(0)))))));

  EXPECT_EQ(Run({"GET", kKey}), value);

  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", absl::StrCat(slot)}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(0), "key_count", IntArg(0), "total_reads", IntArg(0),
                                "total_writes", IntArg(0), "memory_bytes", IntArg(0))),
          RespArray(ElementsAre(IntArg(slot), "key_count", IntArg(1), "total_reads", IntArg(1),
                                "total_writes", IntArg(1), "memory_bytes", Not(IntArg(0)))))));

  EXPECT_EQ(Run({"SET", kKey, "value2"}), "OK");

  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", absl::StrCat(slot)}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(0), "key_count", IntArg(0), "total_reads", IntArg(0),
                                "total_writes", IntArg(0), "memory_bytes", IntArg(0))),
          RespArray(ElementsAre(IntArg(slot), "key_count", IntArg(1), "total_reads", IntArg(1),
                                "total_writes", IntArg(2), "memory_bytes", IntArg(36))))));
}

TEST_F(ClusterFamilyTest, GetSlotStatsAcrossDatabases) {
  ConfigSingleNodeCluster(GetMyId());
  uint64_t memory_bytes = 0;
  for (ShardId sid = 0; sid < shard_set->size(); ++sid) {
    memory_bytes += shard_set->Await(sid, [] {
      auto& ns = namespaces->GetDefaultNamespace();
      auto& db_slice = ns.GetCurrentDbSlice();
      uint64_t memory_bytes = 0;

      for (DbIndex db_index : {0, 2}) {
        db_slice.ActivateDb(db_index);
        DbContext cntx{&ns, db_index, GetCurrentTimeMs()};
        PrimeValue value;
        value.SetString(string(1'000, '#'));
        memory_bytes += value.MallocUsed();
        EXPECT_TRUE(db_slice.AddOrUpdate(cntx, "key", std::move(value), 0).ok());
        EXPECT_TRUE(IsValid(db_slice.FindReadOnly(cntx, "key")));
      }

      EXPECT_THAT(db_slice.GetSlotStats(KeySlot("key")), FieldsAre(2, 2, 2, memory_bytes, 0));
      return memory_bytes;
    });
  }

  const uint64_t key_count = 2 * shard_set->size();
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", absl::StrCat(KeySlot("key"))}),
              RespElementsAre(RespElementsAre(
                  IntArg(KeySlot("key")), "key_count", IntArg(key_count), "total_reads",
                  IntArg(key_count), "total_writes", IntArg(key_count), "memory_bytes",
                  IntArg(memory_bytes + key_count * sizeof(CompactObj) * 2))));
}

TEST_F(ClusterFamilyTest, ClusterGetSlotInfoRanges) {
  ConfigSingleNodeCluster(GetMyId());

  // Test basic range syntax: 0-2 should return 3 slots
  auto result = RunPrivileged({"dflycluster", "getslotinfo", "slots", "0-2"});
  ASSERT_EQ(result.GetVec().size(), 3u);
  EXPECT_THAT(result.GetVec()[0], RespArray(ElementsAre(IntArg(0), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[1], RespArray(ElementsAre(IntArg(1), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[2], RespArray(ElementsAre(IntArg(2), _, _, _, _, _, _, _, _)));

  // Test mixed syntax: range + individual slots
  result = RunPrivileged({"dflycluster", "getslotinfo", "slots", "0-1", "5", "10-11"});
  ASSERT_EQ(result.GetVec().size(), 5u);
  EXPECT_THAT(result.GetVec()[0], RespArray(ElementsAre(IntArg(0), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[1], RespArray(ElementsAre(IntArg(1), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[2], RespArray(ElementsAre(IntArg(5), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[3], RespArray(ElementsAre(IntArg(10), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[4], RespArray(ElementsAre(IntArg(11), _, _, _, _, _, _, _, _)));

  // Test reversed range (5-2 should be treated as 2-5)
  result = RunPrivileged({"dflycluster", "getslotinfo", "slots", "5-2"});
  ASSERT_EQ(result.GetVec().size(), 4u);
  EXPECT_THAT(result.GetVec()[0], RespArray(ElementsAre(IntArg(2), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[1], RespArray(ElementsAre(IntArg(3), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[2], RespArray(ElementsAre(IntArg(4), _, _, _, _, _, _, _, _)));
  EXPECT_THAT(result.GetVec()[3], RespArray(ElementsAre(IntArg(5), _, _, _, _, _, _, _, _)));

  // Test invalid slot id in range
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "0-20000"}),
              ErrArg("Invalid slot id"));

  // Test invalid range format
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "abc-def"}),
              ErrArg("Invalid slot range format"));

  // Edge cases with dashes
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "-1"}),
              ErrArg("value is not an integer or out of range"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "1-"}),
              ErrArg("Invalid slot range format"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "1--2"}),
              ErrArg("Invalid slot range format"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "1-2-3"}),
              ErrArg("Invalid slot range format"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "1---2"}),
              ErrArg("Invalid slot range format"));
}

// Large CLUSTER SLOTS/SHARDS replies must be batched, not flushed to the socket per element.
TEST_F(ClusterFamilyTest, FragmentedSlotsReplyIsBatched) {
#ifndef NDEBUG
  GTEST_SKIP() << "Requires release build";
#endif
  constexpr unsigned kRanges = 1024;
  constexpr unsigned kWidth = 16384 / kRanges;
  string ranges[2];
  for (unsigned i = 0; i < kRanges; ++i) {
    string& r = ranges[i % 2];
    absl::StrAppend(&r, r.empty() ? "" : ",", R"({"start":)", i * kWidth, R"(,"end":)",
                    (i + 1) * kWidth - 1, "}");
  }
  string config = absl::Substitute(R"json([
      {"slot_ranges": [$0], "master": {"id": "$2", "ip": "10.0.0.1", "port": 7000},
       "replicas": []},
      {"slot_ranges": [$1], "master": {"id": "other", "ip": "10.0.0.2", "port": 7000},
       "replicas": []}
    ])json",
                                   ranges[0], ranges[1], GetMyId());
  ASSERT_EQ(RunPrivileged({"dflycluster", "config", config}), "OK");

  auto writes = [this] { return GetMetrics().facade_stats.reply_stats.io_write_calls; };

  uint64_t before = writes();
  auto resp = Run({"cluster", "slots"});
  // Unbatched, this would take 1 + kRanges * 7 writes.
  EXPECT_LT(writes() - before, 100u);
  ASSERT_THAT(resp, ArrLen(kRanges));
  // Ranges are grouped by shard: shard 0 owns even ranges, shard 1 owns odd ones.
  EXPECT_THAT(resp.GetVec()[0], RespElementsAre(IntArg(0), IntArg(kWidth - 1), _));
  EXPECT_THAT(resp.GetVec()[kRanges / 2],
              RespElementsAre(IntArg(kWidth), IntArg(2 * kWidth - 1), _));

  before = writes();
  resp = Run({"cluster", "shards"});
  // Unbatched, this would take roughly kRanges * 2 writes.
  EXPECT_LT(writes() - before, 100u);
  ASSERT_THAT(resp, ArrLen(2));
}

TEST_F(ClusterFamilyTest, ClusterSlotsPopulate) {
  ConfigSingleNodeCluster(GetMyId());

  constexpr int64_t kKeys = 10'000;
  Run({"debug", "populate", absl::StrCat(kKeys), "key", "4", "SLOTS", "0", "1000"});

  auto writes = [this] { return GetMetrics().facade_stats.reply_stats.io_write_calls; };
  const uint64_t writes_before = writes();

  // Collected in two rounds; the second one is partial and spans several ranges.
  auto result = RunPrivileged({"dflycluster", "getslotinfo", "slots", "0-16383", "16383", "2-0"});

  // Flushing the reply per slot would take more than 16K writes.
  EXPECT_LT(writes() - writes_before, 1000u);

  // Every slot sums the stats of all shards, in request order and with duplicates.
  constexpr SlotId kTail[] = {16383, 0, 1, 2};
  ASSERT_THAT(result, ArrLen(kMaxSlotNum + 1 + std::size(kTail)));
  const auto& reply = result.GetVec();
  auto key_count = [&](size_t i) { return *reply[i].GetVec()[2].GetInt(); };
  int64_t total_keys = 0;
  for (SlotId slot = 0; slot <= kMaxSlotNum; ++slot) {
    ASSERT_THAT(reply[slot], RespElementsAre(IntArg(slot), "key_count", _, _, _, _, _, _, _));
    EXPECT_EQ(key_count(slot) > 0, slot <= 1000) << slot;
    total_keys += key_count(slot);
  }
  EXPECT_EQ(total_keys, kKeys);
  for (size_t i = 0; i < std::size(kTail); ++i) {
    EXPECT_THAT(reply[kMaxSlotNum + 1 + i],
                RespElementsAre(IntArg(kTail[i]), "key_count", IntArg(key_count(kTail[i])), _, _, _,
                                _, _, _));
  }
}

TEST_F(ClusterFamilyTest, ClusterEvalCrossslot) {
  ConfigSingleNodeCluster(GetMyId());

  auto res = Run({"EVAL", "return redis.call('MSET', 'x1', 'x1', 'x2', 'x2', 'x3', 'x3');", "3",
                  "x1", "x2", "x3"});

  EXPECT_THAT(res, ErrArg("CROSSSLOT"));

  auto sha =
      Run({"SCRPIT", "LOAD", "return redis.call('MSET', 'x1', 'x1', 'x2', 'x2', 'x3', 'x3');", "3",
           "x1", "x2", "x3"});

  EXPECT_THAT(Run({"EVALSHA", sha.GetString(), "3", "x1", "x2", "x3"}), ErrArg("CROSSSLOT"));
}

TEST_F(ClusterFamilyTest, ClusterMultiExec) {
  ConfigSingleNodeCluster(GetMyId());

  Run({"MULTI"});
  Run({"SET", "X1", "X1"});
  Run({"SET", "X2", "X2"});
  Run({"SET", "X3", "X3"});

  EXPECT_THAT(Run({"EXEC"}), ErrArg("CROSSSLOT"));

  // Keys must share a slot even when they belong to different databases.
  Run({"MULTI"});
  Run({"MOVE", "X1", "1"});
  Run({"SELECT", "1"});
  Run({"MOVE", "X2", "0"});
  EXPECT_THAT(Run({"EXEC"}), ErrArg("CROSSSLOT"));

  Run({"MULTI"});
  Run({"SET", "{tag}key", "value"});
  Run({"MOVE", "{tag}key", "1"});
  EXPECT_THAT(Run({"EXEC"}), RespElementsAre("OK", IntArg(1)));

  Run({"MULTI"});
  Run({"SET", "X1", "queued"});

  // Change ownership on another connection while the transaction is queued.
  pp_->at(1)->Await([&] { ConfigSingleNodeCluster("other-node"); });
  EXPECT_THAT(Run({"EXEC"}), ErrArg("MOVED"));
  EXPECT_THAT(Run({"DBSIZE"}), IntArg(0));
}

TEST_F(ClusterFamilyTest, ClusterMultiExecShardedPubSub) {
  single_response_ = false;
  ConfigSingleNodeCluster(GetMyId());

  auto subscribe_resp = pp_->at(2)->Await([&] { return Run({"SSUBSCRIBE", "X1"}); });
  ASSERT_THAT(subscribe_resp, RespElementsAre("ssubscribe", "X1", IntArg(1)));

  EXPECT_EQ(Run({"MULTI"}), "OK");
  EXPECT_EQ(Run({"SPUBLISH", "X1", "a transactional message"}), "QUEUED");
  EXPECT_THAT(Run({"EXEC"}), RespElementsAre(IntArg(1)));
  pp_->AwaitFiberOnAll([](util::ProactorBase* pb) {});
  ASSERT_EQ(1, SubscriberMessagesLen("IO2"));
  EXPECT_EQ("a transactional message", GetPublishedMessage("IO2", 0).message);

  for (string_view command : {"SET", "SPUBLISH"}) {
    EXPECT_EQ(Run({"MULTI"}), "OK");
    EXPECT_EQ(Run({"SPUBLISH", "X1", "message"}), "QUEUED");
    EXPECT_EQ(Run({command, "X2", "value"}), "QUEUED");
    EXPECT_THAT(Run({"EXEC"}), ErrArg("CROSSSLOT"));
  }
  pp_->AwaitFiberOnAll([](util::ProactorBase* pb) {});
  EXPECT_EQ(1, SubscriberMessagesLen("IO2"));
  EXPECT_THAT(Run({"DBSIZE"}), IntArg(0));

  EXPECT_EQ(Run({"MULTI"}), "OK");
  EXPECT_EQ(Run({"SPUBLISH", "X1", "queued"}), "QUEUED");

  // Change ownership on another connection while the transaction is queued.
  pp_->at(1)->Await([&] { ConfigSingleNodeCluster("other-node"); });
  EXPECT_THAT(Run({"EXEC"}), ErrArg("MOVED"));
  pp_->AwaitFiberOnAll([](util::ProactorBase* pb) {});

  // Slot migration sends a forced unsubscribe notification.
  ASSERT_EQ(2, SubscriberMessagesLen("IO2"));
  EXPECT_TRUE(GetPublishedMessage("IO2", 1).force_unsubscribe);
}

TEST_F(ClusterFamilyTest, ClusterConfigDeleteSlots) {
  ConfigSingleNodeCluster(GetMyId());

  Run({"debug", "populate", "100000"});

  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "1", "2"}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(1), "key_count", Not(IntArg(0)), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(108))),
          RespArray(ElementsAre(IntArg(2), "key_count", Not(IntArg(0)), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(360))))));

  ConfigSingleNodeCluster("abc");

  ExpectConditionWithinTimeout([&]() { return CheckedInt({"dbsize"}) == 0; });

  // Only owned slots are reported.
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "1", "2"}), ArrLen(0));

  // Take the slots back to check that the deletion released their stats.
  ConfigSingleNodeCluster(GetMyId());
  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "1", "2"}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(1), "key_count", IntArg(0), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(0))),
          RespArray(ElementsAre(IntArg(2), "key_count", IntArg(0), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(0))))));
}

// SlotStats::memory_bytes tracks resident RAM.
class ClusterMemoryTest : public ClusterFamilyTest {
 protected:
  ClusterMemoryTest() {
    num_threads_ = 1;
  }

  struct SlotInfo {
    int64_t key_count = 0;
    int64_t total_reads = 0;
    int64_t total_writes = 0;
    int64_t memory_bytes = 0;
    int64_t tiered_bytes = 0;  // reported only when non-zero
  };

  SlotInfo GetSlotInfo(SlotId slot) {
    auto resp = RunPrivileged({"dflycluster", "getslotinfo", "slots", absl::StrCat(slot)});
    const auto& row = resp.GetVec()[0].GetVec();
    SlotInfo info{*row[2].GetInt(), *row[4].GetInt(), *row[6].GetInt(), *row[8].GetInt()};
    if (row.size() >= 11) {
      EXPECT_EQ(row[9], "tiered_bytes");
      info.tiered_bytes = *row[10].GetInt();
    }
    return info;
  }

  // GETSLOTINFO adds a fixed per-key table-space term.
  int64_t RawSlotMemory(SlotId slot) {
    SlotInfo info = GetSlotInfo(slot);
    return info.memory_bytes - info.key_count * int64_t(sizeof(CompactObj)) * 2;
  }

  void ExpectSlotEmpty(SlotId slot) {
    SlotInfo info = GetSlotInfo(slot);
    EXPECT_EQ(info.key_count, 0);
    EXPECT_EQ(info.memory_bytes, 0);
    EXPECT_EQ(info.tiered_bytes, 0);
  }

  // The slot ledgers must mirror the db-wide ones.
  void ExpectSlotMirrorsDb(SlotId slot) {
    auto db_stats = GetMetrics().db_stats[0];
    EXPECT_EQ(RawSlotMemory(slot), int64_t(db_stats.obj_memory_usage));
    EXPECT_EQ(GetSlotInfo(slot).tiered_bytes, int64_t(db_stats.tiered_used_bytes));
  }
};

#ifdef WITH_TIERING

class ClusterTieredTest : public ClusterMemoryTest {
 protected:
  void SetUp() override {
    if (absl::GetFlag(FLAGS_force_epoll)) {
      GTEST_SKIP() << "Tiered storage requires io_uring";
    }
    flag_saver_.emplace();
    SetTestFlag("tiered_prefix", "/tmp/cluster_tiered_test");
    SetTestFlag("tiered_offload_threshold", "1.0");
    SetTestFlag("tiered_min_value_size", "64");
    SetTestFlag("tiered_experimental_cooling", "false");
    ClusterMemoryTest::SetUp();
    ConfigSingleNodeCluster(GetMyId());
  }

  void TearDown() override {
    if (service_)
      ClusterMemoryTest::TearDown();
    flag_saver_.reset();
  }

  void WaitForOffload(size_t entries) {
    ExpectConditionWithinTimeout(
        [this, entries] { return GetMetrics().db_stats[0].tiered_entries == entries; });
  }

  // The background offloader keeps moving bytes between the counters; park it and drain
  // in-flight stashes so that multi-command assertions see a stable state.
  void StopOffloading() {
    SetTestFlag("tiered_offload_threshold", "0.0");
    pp_->at(0)->AwaitBrief([] { EngineShard::tlocal()->tiered_storage()->UpdateFromFlags(); });
    ExpectConditionWithinTimeout(
        [this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0u; });
  }

  void PadSlot(string_view tag, int count) {
    const string value(48, 'p');
    for (int i = 0; i < count; ++i)
      Run({"SET", absl::StrCat("{", tag, "}p", i), value});
    ASSERT_EQ(CheckedInt({"DBSIZE"}), count);
  }

  std::optional<absl::FlagSaver> flag_saver_;
};

// memory_bytes tracks resident RAM only: offloading removes the value's bytes from it, and it
// must return to zero once the slot is empty.
TEST_F(ClusterTieredTest, SlotCountersFollowOffloadAndDelete) {
  const string kKey = "tiered-del";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);

  EXPECT_EQ(RawSlotMemory(slot), 0);
  EXPECT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(CheckedInt({"DEL", kKey}), 1);
  ExpectSlotEmpty(slot);
}

// List-node tiering offloads individual QList nodes, not the whole value; slot counters must
// still track those bytes and return to zero after DEL.
TEST_F(ClusterTieredTest, SlotCountersFollowListNodeOffloadAndDelete) {
  const string kKey = "tiered-list-del";
  const SlotId slot = KeySlot(kKey);
  const int kItems = 8;  // Total number of nodes in the list.

  SetTestFlag("tiered_experimental_list_support", "true");
  SetTestFlag("list_tiering_threshold", "1");
  SetTestFlag("list_max_listpack_size", "1");

  pp_->at(0)->AwaitBrief([] { EngineShard::tlocal()->tiered_storage()->UpdateFromFlags(); });

  for (int i = 0; i < kItems; i++) {
    EXPECT_THAT(Run({"RPUSH", kKey, string(2048, char('A' + i))}), IntArg(i + 1));
  }

  WaitForOffload(6);

  // Only the head and tail nodes stay resident - 2 nods; Due to additional structure
  // overhead we can still expect that the memory_bytes is less than 3 * 2048.
  EXPECT_LT(RawSlotMemory(slot), int64_t(3 * 2048));
  EXPECT_GT(GetSlotInfo(slot).tiered_bytes, 0);
  ExpectSlotMirrorsDb(slot);

  EXPECT_EQ(CheckedInt({"DEL", kKey}), 1);
  ExpectSlotEmpty(slot);
}

// The single key lives in one slot, so the slot counters must mirror the db-wide ones exactly.
TEST_F(ClusterTieredTest, SlotCountersFollowExternalOverwrite) {
  const string kKey = "tiered-set";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);

  // Overwriting an offloaded value releases its disk extent; the new value may get offloaded
  // again right away, so compare against the db-wide counters instead of fixed values.
  EXPECT_EQ(Run({"SET", kKey, string(4096, 'y')}), "OK");
  StopOffloading();

  ExpectSlotMirrorsDb(slot);
  // The old extent was released: at most one value's worth of disk is held.
  EXPECT_LE(GetMetrics().db_stats[0].tiered_used_bytes, 3584u);
}

TEST_F(ClusterTieredTest, SlotCountersReleasedOnFlushSlots) {
  const string kKey = "tiered-flush";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);
  ASSERT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(RunPrivileged({"dflycluster", "flushslots", absl::StrCat(slot), absl::StrCat(slot)}),
            "OK");
  ExpectConditionWithinTimeout([&]() { return GetSlotInfo(slot).key_count == 0; });

  ExpectSlotEmpty(slot);
}

TEST_F(ClusterTieredTest, SlotCountersReleasedOnExpiry) {
  const string kKey = "tiered-ttl";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);
  ASSERT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(CheckedInt({"PEXPIRE", kKey, "10"}), 1);
  AdvanceTime(100);
  EXPECT_THAT(Run({"GET", kKey}), ArgType(RespExpr::NIL));
  ExpectSlotEmpty(slot);
}

// Uploads and re-offloads move bytes in and out of memory_bytes; it must mirror the db-wide
// counter at every step and never wrap around zero.
TEST_F(ClusterTieredTest, SlotCountersFollowUploadAndAppend) {
  const string kKey = "tiered-append";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4000, 'x')}), "OK");
  WaitForOffload(1);

  for (int i = 0; i < 6; ++i)
    Run({"APPEND", kKey, string(512, 'y')});
  StopOffloading();

  ExpectSlotMirrorsDb(slot);

  EXPECT_EQ(CheckedInt({"DEL", kKey}), 1);
  ExpectSlotEmpty(slot);
}

TEST_F(ClusterTieredTest, SlotCountersReleasedOnConfigSlotRemoval) {
  Run({"debug", "populate", "20", "key", "3000", "SLOTS", "1", "1"});
  WaitForOffload(20);
  ASSERT_GT(GetSlotInfo(1).tiered_bytes, 0);

  ConfigSingleNodeCluster("abc");
  ExpectConditionWithinTimeout([&]() { return CheckedInt({"dbsize"}) == 0; });

  // Only owned slots are reported, so take slot 1 back to read its counters.
  ConfigSingleNodeCluster(GetMyId());
  ExpectSlotEmpty(1);
}

// Helper to block a command until the stash operation completes
class WaitTillStash : public journal::JournalConsumerInterface {
 public:
  explicit WaitTillStash(string key) : key_(std::move(key)) {
  }

  void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
    if (item.cmd != "SET" || done_.load(std::memory_order_relaxed) || item.slot != KeySlot(key_))
      return;

    const absl::Time deadline = absl::Now() + absl::Seconds(5);
    while (absl::Now() < deadline) {
      auto& db_slice =
          namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
      if (auto it = db_slice.GetDBTable(0)->prime.Find(key_);
          IsValid(it) && it->second.IsExternal()) {
        done_.store(true, std::memory_order_relaxed);
        return;
      }
      util::ThisFiber::SleepFor(chrono::microseconds(100));
    }
  }

  void ThrottleIfNeeded() override {
  }

  bool done() const {
    return done_.load(std::memory_order_relaxed);
  }

 private:
  string key_;
  std::atomic_bool done_{false};
};

TEST_F(ClusterTieredTest, SetCmdAccounting) {
  // tests that if a value is set which is stashed, then the accounting is correct, ie in order:
  // 1. size is added to memory accounting
  // 2. size is removed by stash operation
  // 3. sum total of operations remains 0
  // Fixes a bug where step 2 happened before step 1, and then step 1 computed size as 0
  constexpr string_view kTag = "t";
  const string kKey = absl::StrCat("{", kTag, "}k");
  const SlotId slot = KeySlot(kKey);

  // fill slot memory, so that we do not hit the DCHECK (value < delta), instead we just get wrong
  // numbers after update
  PadSlot(kTag, 512);
  const int64_t slot_baseline = RawSlotMemory(slot);
  const size_t db_baseline = GetMetrics().db_stats[0].obj_memory_usage;
  ASSERT_GT(slot_baseline, 4096);

  WaitTillStash waiter{kKey};
  // will not let SET command finish until stash is done
  const uint32_t consumer_id = StartJournalWithConsumer(&waiter);
  absl::Cleanup unregister = [&] {
    pp_->at(0)->AwaitBrief([&] { journal::UnregisterConsumer(consumer_id); });
  };

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");

  ASSERT_TRUE(waiter.done()) << "the stash did not complete inside SET";
  EXPECT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(RawSlotMemory(slot), slot_baseline);
  EXPECT_EQ(GetMetrics().db_stats[0].obj_memory_usage, db_baseline);
}

TEST_F(ClusterTieredTest, SetCmdAccountingOverWrite) {
  constexpr string_view kTag = "t";
  const string kKey = absl::StrCat("{", kTag, "}k");
  const SlotId slot = KeySlot(kKey);

  PadSlot(kTag, 512);
  const int64_t slot_baseline = RawSlotMemory(slot);
  const size_t db_baseline = GetMetrics().db_stats[0].obj_memory_usage;
  ASSERT_GT(slot_baseline, 4096);

  EXPECT_EQ(Run({"SET", kKey, string(48, 'a')}), "OK");

  WaitTillStash waiter{kKey};
  const uint32_t consumer_id = StartJournalWithConsumer(&waiter);
  absl::Cleanup unregister = [&] {
    pp_->at(0)->AwaitBrief([&] { journal::UnregisterConsumer(consumer_id); });
  };

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");

  ASSERT_TRUE(waiter.done()) << "the stash did not complete inside SET";
  EXPECT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(RawSlotMemory(slot), slot_baseline);
  EXPECT_EQ(GetMetrics().db_stats[0].obj_memory_usage, db_baseline);
}

class ClusterTieredCoolingTest : public ClusterTieredTest {
 protected:
  void SetUp() override {
    ClusterTieredTest::SetUp();
    if (!service_)  // skipped
      return;
    SetTestFlag("tiered_experimental_cooling", "true");
    pp_->at(0)->AwaitBrief([] { EngineShard::tlocal()->tiered_storage()->UpdateFromFlags(); });
  }
};

// A cool value is invisible to the RAM ledger but still holds its disk extent, so it counts
// in tiered_bytes only.
TEST_F(ClusterTieredCoolingTest, CoolSlotCountersReleasedOnFlushSlots) {
  const string kKey = "cool-flush";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);

  ExpectSlotMirrorsDb(slot);
  EXPECT_EQ(RawSlotMemory(slot), 0);
  EXPECT_GT(GetSlotInfo(slot).tiered_bytes, 0);

  EXPECT_EQ(RunPrivileged({"dflycluster", "flushslots", absl::StrCat(slot), absl::StrCat(slot)}),
            "OK");
  ExpectConditionWithinTimeout([&]() { return GetSlotInfo(slot).key_count == 0; });

  ExpectSlotEmpty(slot);
  EXPECT_EQ(GetMetrics().db_stats[0].obj_memory_usage, 0u);
}

// Warming a cool value up returns its bytes to the RAM ledger and releases the disk extent.
TEST_F(ClusterTieredCoolingTest, CoolSlotCountersReleasedOnWarmup) {
  const string kKey = "cool-warm";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(4096, 'x')}), "OK");
  WaitForOffload(1);
  ASSERT_GT(GetSlotInfo(slot).tiered_bytes, 0);
  StopOffloading();

  EXPECT_EQ(Run({"GET", kKey}), string(4096, 'x'));

  ExpectSlotMirrorsDb(slot);
  EXPECT_GT(RawSlotMemory(slot), 0);
  EXPECT_EQ(GetSlotInfo(slot).tiered_bytes, 0);
}

#endif  // WITH_TIERING

TEST_F(ClusterMemoryTest, SlotMemoryFollowsDefrag) {
  ConfigSingleNodeCluster(GetMyId());

  const SlotId slot = KeySlot("{tag}0");
  const int kKeys = 120;

  // Arrays grown element by element keep spare capacity that defrag drops, so the post-defrag
  // delta is non-zero only for a non-power-of-two element count.
  for (int i = 0; i < kKeys; ++i) {
    Run({"JSON.SET", absl::StrCat("{tag}", i), "$", "[]"});
    for (int j = 0; j < 40; ++j)
      Run({"JSON.ARRAPPEND", absl::StrCat("{tag}", i), "$", absl::StrCat(j)});
  }

  shard_set->pool()->AwaitFiberOnAll([](unsigned, util::ProactorBase*) {
    auto* shard = EngineShard::tlocal();
    if (!shard)
      return;
    for (int i = 0; i < 100; ++i) {
      PageUsage page_usage{CollectPageStats::NO, 0, CycleQuota::Unlimited()};
      page_usage.SetForceReallocate(true);
      shard->DoDefrag(&page_usage);
      if (shard->GetDefragCursor() == 0)
        break;
    }
  });

  ASSERT_GT(GetMetrics().shard_stats.defrag_realloc_total, 0u);

  // Every key shares one hashtag.
  ExpectSlotMirrorsDb(slot);

  for (int i = 0; i < kKeys; ++i)
    Run({"DEL", absl::StrCat("{tag}", i)});

  ExpectSlotEmpty(slot);
}

TEST_F(ClusterMemoryTest, SlotTrafficCountersSurviveFlush) {
  ConfigSingleNodeCluster(GetMyId());

  const string kKey = "traffic-key";
  const SlotId slot = KeySlot(kKey);

  EXPECT_EQ(Run({"SET", kKey, string(1000, '#')}), "OK");
  Run({"GET", kKey});

  SlotInfo before = GetSlotInfo(slot);
  ASSERT_GT(before.total_reads, 0);
  ASSERT_GT(before.total_writes, 0);

  Run({"FLUSHALL"});

  SlotInfo after = GetSlotInfo(slot);
  EXPECT_EQ(after.key_count, 0);
  EXPECT_EQ(after.memory_bytes, 0);
  EXPECT_EQ(after.total_reads, before.total_reads);
  EXPECT_EQ(after.total_writes, before.total_writes);
}

// Test issue #1302
TEST_F(ClusterFamilyTest, ClusterConfigDeleteSlotsNoCrashOnShutdown) {
  ConfigSingleNodeCluster(GetMyId());

  Run({"debug", "populate", "100000"});

  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "1", "2"}),
      RespArray(ElementsAre(
          RespArray(ElementsAre(IntArg(1), "key_count", Not(IntArg(0)), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(108))),
          RespArray(ElementsAre(IntArg(2), "key_count", Not(IntArg(0)), "total_reads", IntArg(0),
                                "total_writes", Not(IntArg(0)), "memory_bytes", IntArg(360))))));

  // After running the new config we start a fiber that removes all slots from current instance
  // we immediately shut down to test that we do not crash.
  ConfigSingleNodeCluster("abc");
}

TEST_F(ClusterFamilyTest, ClusterConfigDeleteSomeSlots) {
  string config_template = R"json(
      [
        {
          "slot_ranges": [
            {
              "start": 0,
              "end": $1
            }
          ],
          "master": {
            "id": "$0",
            "ip": "10.0.0.1",
            "port": 7000
          },
          "replicas": []
        },
        {
          "slot_ranges": [
            {
              "start": $2,
              "end": 16383
            }
          ],
          "master": {
            "id": "other",
            "ip": "10.0.0.2",
            "port": 7000
          },
          "replicas": []
        }
      ])json";

  string config = absl::Substitute(config_template, GetMyId(), "8000", "8001");

  EXPECT_EQ(RunPrivileged({"dflycluster", "config", config}), "OK");

  Run({"debug", "populate", "1", "key", "4", "SLOTS", "7999", "7999"});
  Run({"debug", "populate", "2", "key", "4", "SLOTS", "8000", "8000"});

  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "7999", "8000"}),
              RespArray(ElementsAre(
                  RespArray(ElementsAre(IntArg(7999), "key_count", IntArg(1), _, _, _, _, _, _)),
                  RespArray(ElementsAre(IntArg(8000), "key_count", IntArg(2), _, _, _, _, _, _)))));
  EXPECT_THAT(Run({"dbsize"}), IntArg(3));

  // Move ownership over 8000 to other master
  config = absl::Substitute(config_template, GetMyId(), "7999", "8000");
  EXPECT_EQ(RunPrivileged({"dflycluster", "config", config}), "OK");

  // Verify that keys for slot 8000 were deleted, while key for slot 7999 was kept
  ExpectConditionWithinTimeout([&]() { return CheckedInt({"dbsize"}) == 1; });

  // Slot 8000 belongs to the other master now, so it is not reported.
  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "7999", "8000"}),
      RespElementsAre(RespElementsAre(IntArg(7999), "key_count", IntArg(1), _, _, _, _, _, _)));

  // Owned slots keep the request order, also when collected in several rounds.
  auto resp =
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "0-16383", "0-16383", "0-16383"});
  ASSERT_THAT(resp, ArrLen(3 * 8000));
  for (size_t i = 0; i < resp.GetVec().size(); ++i)
    ASSERT_THAT(resp.GetVec()[i], RespElementsAre(IntArg(i % 8000), _, _, _, _, _, _, _, _));
}

TEST_F(ClusterFamilyTest, ClusterModePubSubNotAllowed) {
  EXPECT_THAT(Run({"PUBLISH", "ch", "message"}),
              ErrArg("PUBLISH is not supported in cluster mode yet"));
  EXPECT_THAT(Run({"SUBSCRIBE", "ch"}), ErrArg("SUBSCRIBE is not supported in cluster mode yet"));
  EXPECT_THAT(Run({"UNSUBSCRIBE", "ch"}),
              ErrArg("UNSUBSCRIBE is not supported in cluster mode yet"));
  EXPECT_THAT(Run({"PSUBSCRIBE", "ch?"}),
              ErrArg("PSUBSCRIBE is not supported in cluster mode yet"));
  EXPECT_THAT(Run({"PUNSUBSCRIBE", "ch?"}),
              ErrArg("PUNSUBSCRIBE is not supported in cluster mode yet"));
}

// SSUBSCRIBE and SPUBLISH work in cluster mode
TEST_F(ClusterFamilyTest, ClusterModePubSub) {
  single_response_ = false;
  ConfigSingleNodeCluster(GetMyId());

  // Ssubscribe works as expected
  auto resp = pp_->at(1)->Await([&] { return Run({"SSUBSCRIBE", "cluster-channel"}); });
  EXPECT_THAT(resp, RespElementsAre("ssubscribe", "cluster-channel", IntArg(1)));

  // Send-receive a single message
  resp = pp_->at(0)->Await([&] {
    return Run({"SPUBLISH", "cluster-channel", "a simple message"});
  });
  EXPECT_THAT(resp, IntArg(1));

  pp_->AwaitFiberOnAll([](util::ProactorBase* pb) {});

  ASSERT_EQ(1, SubscriberMessagesLen("IO1"));
  const auto& msg = GetPublishedMessage("IO1", 0);
  EXPECT_TRUE(msg.is_sharded);
  EXPECT_EQ("cluster-channel", msg.channel);
  EXPECT_EQ("a simple message", msg.message);

  // Sunsubscribe
  resp = pp_->at(1)->Await([&] { return Run({"SUNSUBSCRIBE", "cluster-channel"}); });
  EXPECT_THAT(resp, RespElementsAre("sunsubscribe", "cluster-channel", IntArg(0)));
}

TEST_F(ClusterFamilyTest, ClusterFirstConfigCallDropsEntriesNotOwnedByNode) {
  InitWithDbFilename();

  Run({"debug", "populate", "50000"});

  EXPECT_EQ(Run({"save", "df"}), "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  EXPECT_EQ(Run({"dfly", "load", save_info.file_name}), "OK");
  EXPECT_EQ(CheckedInt({"dbsize"}), 50000);

  ConfigSingleNodeCluster("abcd1234");

  // Make sure `dbsize` all slots were removed
  ExpectConditionWithinTimeout([&]() { return CheckedInt({"dbsize"}) == 0; });
}

TEST_F(ClusterFamilyTest, SnapshotBiggerThanMaxMemory) {
  InitWithDbFilename();
  ConfigSingleNodeCluster(GetMyId());

  Run({"debug", "populate", "50000"});
  EXPECT_EQ(Run({"save", "df"}), "OK");

  max_memory_limit = 10000;
  auto save_info = service_->server_family().GetLastSaveInfo();
  EXPECT_EQ(Run({"dfly", "load", save_info.file_name}), "OK");
}

TEST_F(ClusterFamilyTest, Keyslot) {
  // Example from Redis' command reference: https://redis.io/commands/cluster-keyslot/
  EXPECT_THAT(Run({"cluster", "keyslot", "somekey"}), IntArg(11'058));

  // Test hash tags
  EXPECT_THAT(Run({"cluster", "keyslot", "prefix{somekey}suffix"}), IntArg(11'058));

  EXPECT_EQ(CheckedInt({"cluster", "keyslot", "abc{def}ghi"}),
            CheckedInt({"cluster", "keyslot", "123{def}456"}));

  EXPECT_EQ(0, KeySlot(string_view{}));
  EXPECT_EQ(0, KeySlot(""));
  EXPECT_EQ(0x31C3, KeySlot("123456789"));  // The CRC16-XMODEM check value.
}

// Whether Crc16() and each of its kernels compute the same CRC of data as the table-driven crc16()
// of Redis, in all 16 bits rather than only the 14 that KeySlot() keeps. Crc16() only runs the
// fastest kernel the CPU supports, so the kernels are also called directly.
AssertionResult Crc16MatchesRedis(string_view data) {
  const uint16_t expected = crc16(data.data(), data.size());
  if (detail::Crc16(data) != expected)
    return AssertionFailure() << "Crc16() differs";
  if (detail::impl::Crc16Scalar(data) != expected)
    return AssertionFailure() << "Crc16Scalar() differs";
#ifdef DFLY_CRC16_HAS_CLMUL
  if (detail::impl::kSupportsClmul() && detail::impl::Crc16Clmul(data) != expected)
    return AssertionFailure() << "Crc16Clmul() differs";
#endif
  return AssertionSuccess();
}

TEST(Crc16Test, MatchesRedis) {
  // Every input of up to 3 bytes.
  for (size_t len = 0; len <= 3; ++len) {
    for (uint32_t value = 0; value < (1u << (8 * len)); ++value) {
      const char bytes[] = {static_cast<char>(value), static_cast<char>(value >> 8),
                            static_cast<char>(value >> 16)};
      ASSERT_TRUE(Crc16MatchesRedis({bytes, len})) << "len " << len << " value " << value;
    }
  }

  // Random bytes of every length up to 256, which takes the kernels down each of their paths, at 16
  // alignments. Each input ends its allocation, so ASAN catches a kernel reading past it.
  std::mt19937 rng(42);
  for (size_t len = 0; len <= 256; ++len) {
    for (size_t offset = 0; offset < 16; ++offset) {
      vector<char> buf(offset + len);
      for (char& c : buf)
        c = static_cast<char>(rng());
      ASSERT_TRUE(Crc16MatchesRedis({buf.data() + offset, len}))
          << "len " << len << " offset " << offset;
    }
  }
}

TEST_F(ClusterFamilyTest, FlushSlots) {
  EXPECT_EQ(Run({"debug", "populate", "100", "key", "4", "slots", "0", "1"}), "OK");

  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", "1"}),
              RespArray(ElementsAre(
                  RespArray(ElementsAre(IntArg(0), "key_count", Not(IntArg(0)), "total_reads", _,
                                        "total_writes", _, "memory_bytes", _)),
                  RespArray(ElementsAre(IntArg(1), "key_count", Not(IntArg(0)), "total_reads", _,
                                        "total_writes", _, "memory_bytes", _)))));

  ExpectConditionWithinTimeout([&]() {
    return RunPrivileged({"dflycluster", "flushslots", "0", "0"}) == "OK";
  });
  util::ThisFiber::SleepFor(10ms);
  EXPECT_THAT(RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", "1"}),
              RespArray(ElementsAre(
                  RespArray(ElementsAre(IntArg(0), "key_count", IntArg(0), "total_reads", _,
                                        "total_writes", _, "memory_bytes", _)),
                  RespArray(ElementsAre(IntArg(1), "key_count", Not(IntArg(0)), "total_reads", _,
                                        "total_writes", _, "memory_bytes", _)))));

  EXPECT_EQ(RunPrivileged({"dflycluster", "flushslots", "0", "1"}), "OK");
  util::ThisFiber::SleepFor(10ms);
  EXPECT_THAT(
      RunPrivileged({"dflycluster", "getslotinfo", "slots", "0", "1"}),
      RespArray(ElementsAre(RespArray(ElementsAre(IntArg(0), "key_count", IntArg(0), "total_reads",
                                                  _, "total_writes", _, "memory_bytes", _)),
                            RespArray(ElementsAre(IntArg(1), "key_count", IntArg(0), "total_reads",
                                                  _, "total_writes", _, "memory_bytes", _)))));
}

// Uses a non-default database: blocked clients are woken through the flushed table's db index.
TEST_F(ClusterFamilyTest, FlushSlotsWakesBlockedXReadGroup) {
  ConfigSingleNodeCluster(GetMyId());
  EXPECT_EQ(Run({"SELECT", "2"}), "OK");
  EXPECT_EQ(Run({"XGROUP", "CREATE", "s", "group", "0", "MKSTREAM"}), "OK");

  RespExpr blocked_resp;
  auto reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    EXPECT_EQ(Run({"SELECT", "2"}), "OK");
    blocked_resp =
        Run({"XREADGROUP", "GROUP", "group", "consumer", "BLOCK", "2000", "STREAMS", "s", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

  const string slot = absl::StrCat(CheckedInt({"CLUSTER", "KEYSLOT", "s"}));
  EXPECT_EQ(RunPrivileged({"DFLYCLUSTER", "FLUSHSLOTS", slot, slot}), "OK");

  reader.Join();
  EXPECT_THAT(blocked_resp, ErrArg("consumer group this client was blocked on no longer exists"));
  EXPECT_THAT(Run({"EXISTS", "s"}), IntArg(0));
}

TEST_F(ClusterFamilyTest, FlushSlotsOutOfBounds) {
  EXPECT_THAT(RunPrivileged({"dflycluster", "flushslots", "0", "16384"}),
              ErrArg("value is not an integer or out of range"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "flushslots", "16384", "16384"}),
              ErrArg("value is not an integer or out of range"));
  EXPECT_THAT(RunPrivileged({"dflycluster", "flushslots", "100", "50"}),
              ErrArg("Invalid slot range"));
}

TEST_F(ClusterFamilyTest, FlushSlotsAndImmediatelySetValue) {
  for (int count : {1, 10, 100, 1000, 10000, 100000}) {
    ConfigSingleNodeCluster(GetMyId());

    EXPECT_EQ(Run({"debug", "populate", absl::StrCat(count), "key", "4"}), "OK");
    EXPECT_EQ(Run({"get", "key:0"}), "xxxx");

    EXPECT_THAT(Run({"cluster", "keyslot", "key:0"}), IntArg(2592));
    EXPECT_THAT(Run({"dbsize"}), IntArg(count));
    auto slot_size_response = Run({"dflycluster", "getslotinfo", "slots", "2592"});
    EXPECT_THAT(slot_size_response,
                RespElementsAre(RespArray(ElementsAre(_, "key_count", _, "total_reads", _,
                                                      "total_writes", _, "memory_bytes", _))));
    auto slot_size = slot_size_response.GetVec()[0].GetVec()[2].GetInt();
    EXPECT_TRUE(slot_size.has_value());

    EXPECT_EQ(Run({"dflycluster", "flushslots", "2592", "2592"}), "OK");
    // key:0 should have been removed, so APPEND will end up with key:0 == ZZZZ
    EXPECT_THAT(Run({"append", "key:0", "ZZZZ"}), IntArg(4));
    EXPECT_EQ(Run({"get", "key:0"}), "ZZZZ");
    // db size should be count - (size of slot 2592) + 1, where 1 is for 'key:0'
    ExpectConditionWithinTimeout(
        [&]() { return CheckedInt({"dbsize"}) == (count - *slot_size + 1); });

    ResetService();
  }
}

// Regression: FlushSlots launches an async fiber. Entries inserted after FlushSlots returns
// but before the fiber runs must survive, because they were created after the flush was
// initiated. The bug was that RegisterOnChange (which captures the version threshold) ran
// inside the detached fiber instead of synchronously in FlushSlots, so the version threshold
// was captured too late and freshly-inserted entries appeared "old" to the flush.
TEST_F(ClusterFamilyTest, FlushSlotsDoesNotDeleteEntriesInsertedAfterFlush) {
  ConfigSingleNodeCluster(GetMyId());

  // Run on a shard proactor to control fiber scheduling precisely.
  pp_->at(0)->Await([&] {
    auto* es = EngineShard::tlocal();
    ASSERT_NE(es, nullptr);

    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(es->shard_id());

    // Step 0: Insert pre-existing entries that must be deleted by the flush.
    // This ensures we can verify the flush fiber actually ran (not just that it was scheduled).
    DbContext cntx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    for (int i = 0; i < 10; i++) {
      string key = absl::StrCat("pre:", i);
      PrimeValue val;
      val.SetString("old");
      auto res = db_slice.AddOrUpdate(cntx, key, std::move(val), 0);
      CHECK(res.ok());
    }
    EXPECT_EQ(db_slice.DbSize(0), 10u);

    // Step 1: FlushSlots creates a detached fiber. We do NOT yield, so the fiber
    // cannot run yet. Acquire the shard lock because RegisterOnChange requires it (#7153).
    cluster::SlotRanges ranges({{0, 16383}});
    es->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    db_slice.FlushSlots(ranges);
    es->shard_lock()->Release(IntentLock::EXCLUSIVE);

    // Step 2: Insert entries WITHOUT yielding — the flush fiber still has not executed.
    // Each insert calls NextVersion(), advancing the global counter.
    for (int i = 0; i < 50; i++) {
      string key = absl::StrCat("key:", i);
      PrimeValue val;
      val.SetString("val");
      auto res = db_slice.AddOrUpdate(cntx, key, std::move(val), 0);
      CHECK(res.ok());
    }
    EXPECT_EQ(db_slice.DbSize(0), 60u);

    // Step 3: Yield — the detached flush fiber gets scheduled and runs.
    // BUG: the fiber calls RegisterOnChange NOW, capturing a version AFTER the 50 inserts.
    //   All 50 entries have version < next_version → deleted.
    // FIX: version was captured in FlushSlots (step 1), so entries have version > next_version
    //   → survive.
    util::ThisFiber::SleepFor(50ms);

    // Step 4: Verify pre-existing entries were flushed (proving the fiber ran) and
    // post-flush entries survived.
    EXPECT_EQ(db_slice.DbSize(0), 50u);
  });
}

// MOVE is a global transaction, but its journal record must carry the key's slot so that slot
// migrations stream it. Failed moves are not journaled. Commands inside EXEC, squashed or not,
// also keep their slot and the database they ran in.
TEST_F(ClusterFamilyTest, ClusterModeDatabases) {
  struct JournalConsumer : journal::JournalConsumerInterface {
    void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
      if (item.cmd == "MOVE" || item.cmd == "DEL") {
        io::BytesSource source{item.journal_item.data};
        JournalReader reader{&source, 0};
        journal::ParsedEntry entry;
        ASSERT_FALSE(reader.ReadEntry(&entry));
        entries.emplace_back(entry.dbid, item.slot);
      }
    }

    void ThrottleIfNeeded() override {
    }

    vector<pair<DbIndex, optional<SlotId>>> entries;
  } consumer;

  ConfigSingleNodeCluster(GetMyId());
  EXPECT_EQ(Run({"ACL", "SETUSER", "user", "on", ">pw", "~*", "+@all", "$1"}), "OK");

  const ShardId shard_id = Shard("key", shard_set->size());
  const uint32_t consumer_id = StartJournalWithConsumer(&consumer, shard_id);
  absl::Cleanup unregister = [&] {
    pp_->at(shard_id)->AwaitBrief([&] { journal::UnregisterConsumer(consumer_id); });
  };

  EXPECT_THAT(Run({"MOVE", "key", "1"}), IntArg(0));
  EXPECT_EQ(Run({"SET", "key", "val"}), "OK");
  EXPECT_THAT(Run({"MOVE", "key", "1"}), IntArg(1));
  EXPECT_EQ(Run({"SET", "key", "val"}), "OK");
  EXPECT_THAT(Run({"MOVE", "key", "1"}), IntArg(0));
  const optional<SlotId> slot{KeySlot("key")};
  EXPECT_THAT(consumer.entries, ElementsAre(Pair(0, slot)));

  absl::FlagSaver saver;
  for (bool squash : {false, true}) {
    absl::SetFlag(&FLAGS_multi_exec_squash, squash);
    SCOPED_TRACE(squash);
    consumer.entries.clear();

    // Atomically replace the key in db 0 with its version from db 1.
    Run({"SET", "key", "old"});
    Run({"SELECT", "1"});
    Run({"SET", "key", "new"});
    Run({"SELECT", "0"});
    Run({"MULTI"});
    Run({"DEL", "key"});
    Run({"SELECT", "1"});
    Run({"MOVE", "key", "0"});
    EXPECT_THAT(Run({"EXEC"}), RespElementsAre(IntArg(1), "OK", IntArg(1)));
    EXPECT_THAT(consumer.entries, ElementsAre(Pair(0, slot), Pair(1, slot)));

    Run({"SELECT", "0"});
    EXPECT_EQ(Run({"GET", "key"}), "new");
  }
}

// FlushSlots covers all databases: db 1 entries must be deleted through db 1's table (charging
// db 0's table is a FATAL underflow in debug) and db 1 watches must be invalidated.
TEST_F(ClusterFamilyTest, FlushSlotsNonDefaultDb) {
  ConfigSingleNodeCluster(GetMyId());

  pp_->at(0)->Await([&] {
    auto* es = EngineShard::tlocal();
    ASSERT_NE(es, nullptr);
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(es->shard_id());
    db_slice.ActivateDb(1);
    DbContext cntx{&namespaces->GetDefaultNamespace(), 1, GetCurrentTimeMs()};

    for (string_view key : {"key", "stale"}) {
      PrimeValue val;
      val.SetString(string(128, 'x'));
      CHECK(db_slice.AddOrUpdate(cntx, key, std::move(val), 0).ok());
    }
    atomic_bool watch_dirty = false;
    db_slice.RegisterWatchedKey(1, "stale", &watch_dirty);

    cluster::SlotRanges ranges({{0, 16383}});
    es->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    db_slice.FlushSlots(ranges);
    es->shard_lock()->Release(IntentLock::EXCLUSIVE);
    EXPECT_TRUE(watch_dirty);
    db_slice.UnregisterConnectionWatches({{1, "stale"}}, &watch_dirty);

    // Overwrite without yielding: PreUpdateBlocking fires on_change with db_index=1, which deletes
    // the old entry, so a new one is inserted.
    PrimeValue val2;
    val2.SetString(string(128, 'y'));
    auto res = db_slice.AddOrUpdate(cntx, "key", std::move(val2), 0);
    ASSERT_TRUE(res.ok());
    EXPECT_TRUE(res->is_new);

    ASSERT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 1s));

    // Only the entry written after FlushSlots stays.
    EXPECT_EQ(db_slice.DbSize(1), 1u);
    EXPECT_EQ(db_slice.DbSize(0), 0u);
  });
}

// FLUSHALL during the FlushSlots traversal already accounts for all entries of the replaced
// tables, so the traversal must stop deleting from them.
TEST_F(ClusterFamilyTest, FlushSlotsStopsAfterDatabaseFlush) {
  absl::FlagSaver flag_saver;
  SetTestFlag("migration_buckets_cpu_budget", "0.0001");
  ConfigSingleNodeCluster(GetMyId());

  pp_->at(0)->Await([&] {
    auto* es = EngineShard::tlocal();
    ASSERT_NE(es, nullptr);
    auto& ns = namespaces->GetDefaultNamespace();
    auto& db_slice = ns.GetDbSlice(es->shard_id());
    db_slice.ActivateDb(2);
    auto put = [&](DbIndex db_index, string_view key) {
      DbContext cntx{&ns, db_index, GetCurrentTimeMs()};
      PrimeValue value;
      value.SetString("value");
      CHECK(db_slice.AddOrUpdate(cntx, key, std::move(value), 0).ok());
    };
    constexpr size_t kKeys = 128;
    for (size_t i = 0; i < kKeys; ++i) {
      put(0, absl::StrCat("key:", i));
      put(2, absl::StrCat("key:", i));
    }

    es->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    db_slice.FlushSlots(SlotRanges({{0, kMaxSlotNum}}));
    es->shard_lock()->Release(IntentLock::EXCLUSIVE);

    // The throttled traversal pauses in the middle of db 0, before reaching db 2.
    ASSERT_TRUE(WaitUntilCondition([&] { return db_slice.DbSize(0) < kKeys; }, 1s));
    ASSERT_GT(db_slice.DbSize(0), 0u);
    ASSERT_EQ(db_slice.DbSize(2), kKeys);

    auto flush_all = db_slice.FlushDb(DbSlice::kDbAll);
    put(2, "new");
    flush_all.Join();
    ASSERT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 5s));
    EXPECT_EQ(db_slice.DbSize(2), 1u);
    EXPECT_EQ(db_slice.entries_count(), 1u);
  });
}

// In cache mode, bumping a fetched entry first runs the change callbacks for the buckets the bump
// touches. FlushSlots' callback deletes the entry when it belongs to a flushed slot, so the bump
// must skip it instead of moving a freed slot.
TEST_F(ClusterFamilyTest, FlushSlotsDuringCacheModeBump) {
  absl::FlagSaver flag_saver;
  SetTestFlag("cache_mode", "true");
  ResetService();
  ConfigSingleNodeCluster(GetMyId());

  pp_->at(0)->Await([&] {
    auto* es = EngineShard::tlocal();
    ASSERT_NE(es, nullptr);
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(es->shard_id());
    DbContext cntx{
        .ns = &namespaces->GetDefaultNamespace(), .db_index = 0, .time_now_ms = GetCurrentTimeMs()};

    auto* table = db_slice.GetTables(0);
    auto in_stash = [](PrimeTable::iterator it) {
      return it.bucket_id() >= PrimeTable::kBucketNum;
    };

    // Only a bump from a stash bucket invokes the change callbacks.
    string stash_key;
    size_t num_keys = 0;
    for (; stash_key.empty(); ++num_keys) {
      ASSERT_LT(num_keys, 5000u) << "Failed to populate a stash bucket";
      string key = absl::StrCat("key:", num_keys);
      PrimeValue value;
      value.SetString(key);
      auto res = db_slice.AddOrUpdate(cntx, key, std::move(value), 0);
      ASSERT_TRUE(res.ok());
      if (in_stash(res->it.GetInnerIt()))
        stash_key = key;
    }

    const SlotId slot = KeySlot(stash_key);
    es->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    db_slice.FlushSlots(SlotRanges({{.start = slot, .end = slot}}));
    es->shard_lock()->Release(IntentLock::EXCLUSIVE);

    ASSERT_TRUE(db_slice.HasRegisteredCallbacks());
    ASSERT_TRUE(db_slice.FindReadOnly(cntx, stash_key, OBJ_STRING).ok());
    ASSERT_TRUE(in_stash(table->Find(stash_key)));
    const auto bumps_before = db_slice.GetStats().events.bumpups;
    db_slice.OnCbFinishBlocking();

    // We haven't yielded to the flush fiber, so only the callback could have deleted the key.
    EXPECT_FALSE(IsValid(table->Find(stash_key)));
    EXPECT_EQ(db_slice.GetStats().events.bumpups, bumps_before);

    ASSERT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 5s));
    size_t survivors = 0;
    for (size_t i = 0; i < num_keys; ++i) {
      string key = absl::StrCat("key:", i);
      auto it = table->Find(key);
      if (KeySlot(key) == slot) {
        EXPECT_FALSE(IsValid(it)) << key;
      } else {
        ASSERT_TRUE(IsValid(it)) << key;
        EXPECT_EQ(it->second.ToString(), key);
        ++survivors;
      }
    }
    EXPECT_EQ(db_slice.DbSize(0), survivors);
    EXPECT_EQ(db_slice.entries_count(), survivors);
  });
}

// The flush must not free a value that SAVE is still streaming.
TEST_F(ClusterFamilyTest, FlushSlotsDuringSave) {
  InitWithDbFilename();
  ConfigSingleNodeCluster(GetMyId());
  Run({"debug", "populate", "1", "k", "64", "RAND", "TYPE", "hash", "ELEMENTS", "100000"});

  auto save_fb = pp_->at(1)->LaunchFiber([&] { EXPECT_EQ(Run({"save"}), "OK"); });

  // Wait until the snapshot is suspended in the middle of serializing the hash.
  auto is_hash_blocked = [] {
    return shard_set->Await(Shard("k:0", shard_set->size()), [] {
      return namespaces->GetDefaultNamespace()
          .GetDbSlice(EngineShard::tlocal()->shard_id())
          .IsAnyBucketBlocked();
    });
  };
  EXPECT_TRUE(WaitUntilCondition(is_hash_blocked, 5s));

  EXPECT_EQ(RunPrivileged({"dflycluster", "flushslots", "0", "16383"}), "OK");
  save_fb.Join();
  EXPECT_TRUE(WaitUntilCondition([&] { return CheckedInt({"dbsize"}) == 0; }, 5s));

  // The snapshot has the whole hash.
  EXPECT_EQ(Run({"debug", "reload", "nosave"}), "OK");
  EXPECT_THAT(Run({"hlen", "k:0"}), IntArg(100000));
}

// Suspends a write inside its callback, like a snapshot that has to serialize the bucket first.
struct SuspendingConsumer : public DbSlice::ChangeConsumerInterface {
  void OnChange(DbIndex, const DbSlice::ChangeReq&) override {
    suspended.Notify();
    released.Wait();
  }

  // Registers the consumer and flushes all slots. Does not yield to the flush fiber.
  void RegisterAndFlushSlots(DbSlice* db_slice) {
    auto* lock = EngineShard::tlocal()->shard_lock();
    lock->Acquire(IntentLock::EXCLUSIVE);
    db_slice->RegisterOnChange(this);
    db_slice->FlushSlots(SlotRanges({{0, kMaxSlotNum}}));
    lock->Release(IntentLock::EXCLUSIVE);
  }

  mutable util::fb2::Done suspended, released;
};

// A suspended callback may hold references to its entry, so the flush fiber must not delete the
// entry before the callback ends.
TEST_F(ClusterFamilyTest, FlushSlotsWaitsForSuspendedWrite) {
  ConfigSingleNodeCluster(GetMyId());
  EXPECT_EQ(Run({"set", "key", "val"}), "OK");

  const ShardId sid = Shard("key", shard_set->size());
  pp_->at(sid)->Await([&] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(sid);
    SuspendingConsumer consumer;
    consumer.RegisterAndFlushSlots(&db_slice);

    // Dispatch the write so that it starts before the flush fiber.
    RespExpr resp;
    util::fb2::Fiber writer(util::fb2::Launch::dispatch, "writer", [&] {
      resp = Run("writer", {"append", "key", "x"});
    });
    EXPECT_TRUE(consumer.suspended.WaitFor(5s));

    // Let the flush fiber run.
    util::ThisFiber::SleepFor(50ms);
    EXPECT_TRUE(IsValid(db_slice.GetTables(0)->Find("key")));

    consumer.released.Notify();
    writer.Join();
    EXPECT_TRUE(db_slice.UnregisterOnChange(&consumer));
    EXPECT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 5s));

    // The write came after the flush: it did not see the old value, and the new one stays.
    EXPECT_THAT(resp, IntArg(1));
    EXPECT_EQ(Run({"get", "key"}), "x");
  });
}

// Stands in for a snapshot that is streaming a big value: keeps all buckets busy until unblocked.
struct BlockingConsumer : public SuspendingConsumer {
  bool IsBucketBlocked(BucketIdentity) const override {
    return blocked;
  }

  void WaitForBucketUnblocked(BucketIdentity) const override {
    waiting.Notify();
    unblocked.Wait();
  }

  void Unblock() {
    blocked = false;
    unblocked.Notify();
  }

  bool blocked = true;
  mutable util::fb2::Done waiting, unblocked;
};

// A write may start while the flush waits for a busy bucket. The flush must wait for it as well.
TEST_F(ClusterFamilyTest, FlushSlotsWaitsForWriteStartedMeanwhile) {
  ConfigSingleNodeCluster(GetMyId());
  EXPECT_EQ(Run({"set", "key", "val"}), "OK");

  const ShardId sid = Shard("key", shard_set->size());
  pp_->at(sid)->Await([&] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(sid);
    BlockingConsumer consumer;
    consumer.RegisterAndFlushSlots(&db_slice);
    EXPECT_TRUE(consumer.waiting.WaitFor(5s));

    RespExpr resp;
    util::fb2::Fiber writer("writer", [&] { resp = Run("writer", {"append", "key", "x"}); });
    EXPECT_TRUE(consumer.suspended.WaitFor(5s));

    // The bucket is free now, but the suspended write still uses it.
    consumer.Unblock();
    util::ThisFiber::SleepFor(50ms);
    EXPECT_TRUE(IsValid(db_slice.GetTables(0)->Find("key")));

    consumer.released.Notify();
    writer.Join();
    EXPECT_TRUE(db_slice.UnregisterOnChange(&consumer));
    EXPECT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 5s));

    EXPECT_THAT(resp, IntArg(1));
    EXPECT_EQ(Run({"get", "key"}), "x");
  });
}

// FLUSHDB/FLUSHALL can replace the table while the flush fiber waits for a bucket. The fiber must
// not delete from the old table, because its keys are already subtracted from the entry count.
TEST_F(ClusterFamilyTest, FlushSlotsTableReplacedDuringWait) {
  ConfigSingleNodeCluster(GetMyId());
  EXPECT_EQ(Run({"set", "key", "val"}), "OK");

  const ShardId sid = Shard("key", shard_set->size());
  pp_->at(sid)->Await([&] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(sid);
    BlockingConsumer consumer;
    consumer.RegisterAndFlushSlots(&db_slice);
    EXPECT_TRUE(consumer.waiting.WaitFor(5s));

    db_slice.FlushDb(DbSlice::kDbAll).Join();
    consumer.Unblock();
    EXPECT_TRUE(db_slice.UnregisterOnChange(&consumer));
    EXPECT_TRUE(WaitUntilCondition([&] { return !db_slice.HasRegisteredCallbacks(); }, 5s));

    EXPECT_EQ(db_slice.entries_count(), 0u);
  });
}

TEST_F(ClusterFamilyTest, ClusterCrossSlot) {
  ConfigSingleNodeCluster(GetMyId());

  EXPECT_EQ(Run({"SET", "key", "value"}), "OK");
  EXPECT_EQ(Run({"GET", "key"}), "value");

  EXPECT_EQ(Run({"MSET", "key", "value2"}), "OK");
  EXPECT_THAT(Run({"MGET", "key"}), RespElementsAre("value2"));

  EXPECT_THAT(Run({"MSET", "key", "value", "key2", "value2"}), ErrArg("CROSSSLOT"));
  EXPECT_THAT(Run({"MGET", "key", "key2"}), ErrArg("CROSSSLOT"));
  EXPECT_THAT(Run({"ZINTERSTORE", "key", "2", "key1", "key2"}), ErrArg("CROSSSLOT"));

  EXPECT_EQ(Run({"MSET", "key{tag}", "value", "key2{tag}", "value2"}), "OK");
  EXPECT_THAT(Run({"MGET", "key{tag}", "key2{tag}"}), RespArray(ElementsAre("value", "value2")));

  // SORT BY and GET patterns may only form keys in the slot of the sorted key.
  constexpr string_view kByErr = "BY option of SORT denied in Cluster mode";
  constexpr string_view kGetErr = "GET option of SORT denied in Cluster mode";
  const auto kNil = ArgType(RespExpr::NIL);
  Run({"RPUSH", "{a}list", "2", "1"});
  Run({"MSET", "{a}w_1", "20", "{a}w_2", "10", "{a}o_2", "two"});
  EXPECT_THAT(Run({"SORT", "{a}list", "BY", "w_*{a}"}), ErrArg(kByErr));
  EXPECT_THAT(Run({"SORT", "{a}list", "BY", "{b}w_*"}), ErrArg(kByErr));
  EXPECT_THAT(Run({"SORT", "{a}list", "BY", "w_?{a}*"}), ErrArg(kByErr));
  EXPECT_THAT(Run({"SORT_RO", "{a}list", "GET", "#", "GET", "{b}o_*"}), ErrArg(kGetErr));
  EXPECT_THAT(Run({"SORT", "{a}list", "GET", "{b}fixed"}), ErrArg(kGetErr));
  EXPECT_THAT(Run({"SORT", "{a}list", "GET", "[{a}fixed"}), ErrArg(kGetErr));
  EXPECT_THAT(Run({"SORT", "{a}list", "BY", "{b}nosort"}), RespElementsAre("2", "1"));
  EXPECT_THAT(Run({"SORT", "{a}list", "BY", "{a}w_*", "GET", "#", "GET", "{a}o_*", "GET", "{a}x"}),
              RespElementsAre("2", "two", kNil, "1", kNil, kNil));
}

class ClusterFamilyEmulatedTest : public ClusterFamilyTest {
 protected:
  void ConfigureClusterFlags() override {
    SetTestFlag("cluster_mode", "emulated");
    SetTestFlag("cluster_announce_ip", "fake-host");
    SetTestFlag("announce_port", "6379");
  }
};

// slots_stats is null outside real cluster mode; GetSlotStats must not crash.
TEST_F(ClusterFamilyEmulatedTest, GetSlotStatsWithoutClusterMode) {
  EXPECT_EQ(Run({"select", "2"}), "OK");
  EXPECT_EQ(Run({"set", "key", "value"}), "OK");

  shard_set->Await(0, [] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetCurrentDbSlice();
    EXPECT_THAT(db_slice.GetSlotStats(0), FieldsAre(0, 0, 0, 0, 0));
  });
}

TEST_F(ClusterFamilyEmulatedTest, ClusterInfo) {
  string cluster_info = Run({"cluster", "info"}).GetString();
  EXPECT_THAT(cluster_info, HasSubstr("cluster_state:ok"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_assigned:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_slots_ok:16384"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_known_nodes:1"));
  EXPECT_THAT(cluster_info, HasSubstr("cluster_size:1"));
}

TEST_F(ClusterFamilyEmulatedTest, ClusterShardInfos) {
  EXPECT_THAT(
      Run({"cluster", "shards"}),
      RespElementsAre(RespArray(ElementsAre("slots",                                           //
                                            RespArray(ElementsAre(IntArg(0), IntArg(16383))),  //
                                            "nodes",                                           //
                                            RespArray(ElementsAre(                             //
                                                RespArray(ElementsAre(                         //
                                                    "id", GetMyId(),                           //
                                                    "endpoint", "fake-host",                   //
                                                    "ip", "fake-host",                         //
                                                    "port", IntArg(6379),                      //
                                                    "role", "master",                          //
                                                    "replication-offset", IntArg(0),           //
                                                    "health", "online"))))))));

  EXPECT_EQ(RunPrivileged({"config", "set", "cluster_announce_ip", "updated-host"}), "OK");
  EXPECT_EQ(RunPrivileged({"config", "set", "announce_port", "6380"}), "OK");

  EXPECT_THAT(
      Run({"cluster", "shards"}),
      RespElementsAre(RespArray(ElementsAre("slots",                                           //
                                            RespArray(ElementsAre(IntArg(0), IntArg(16383))),  //
                                            "nodes",                                           //
                                            RespArray(ElementsAre(                             //
                                                RespArray(ElementsAre(                         //
                                                    "id", GetMyId(),                           //
                                                    "endpoint", "updated-host",                //
                                                    "ip", "updated-host",                      //
                                                    "port", IntArg(6380),                      //
                                                    "role", "master",                          //
                                                    "replication-offset", IntArg(0),           //
                                                    "health", "online"))))))));
}

TEST_F(ClusterFamilyEmulatedTest, ClusterSlots) {
  EXPECT_THAT(Run({"cluster", "slots"}),
              RespElementsAre(RespArray(ElementsAre(IntArg(0),              //
                                                    IntArg(16383),          //
                                                    RespArray(ElementsAre(  //
                                                        "fake-host",        //
                                                        IntArg(6379),       //
                                                        GetMyId()))))));
}

TEST_F(ClusterFamilyEmulatedTest, ClusterNodes) {
  auto res = Run({"cluster", "nodes"});
  EXPECT_THAT(res, GetMyId() + " fake-host:6379@6379 myself,master - 0 0 0 connected 0-16383\n");
}

TEST_F(ClusterFamilyEmulatedTest, ForbidenCommands) {
  auto res = Run({"DFLYCLUSTER", "GETSLOTINFO", "SLOTS", "1"});
  EXPECT_THAT(res, ErrArg("Cluster is disabled. Use --cluster_mode=yes to enable."));
}

// Migrations can not exist in modes without a cluster config: off and emulated reject at the
// gate, while real mode without an applied config keeps the migration protocol replies.
class DflyMigrateNoConfigTest : public ClusterFamilyTest,
                                public testing::WithParamInterface<string_view> {
 protected:
  void SetUp() override {
    flag_saver_.emplace();
    ClusterFamilyTest::SetUp();
  }

  void ConfigureClusterFlags() override {
    SetTestFlag("cluster_mode", GetParam());
  }

  std::optional<absl::FlagSaver> flag_saver_;
};

TEST_P(DflyMigrateNoConfigTest, RejectsSubcommands) {
  const auto expected = ErrArg("Cluster is disabled. Use --cluster_mode=yes to enable.");
  EXPECT_THAT(Run({"DFLYMIGRATE", "ACK", "src", "1"}), expected);
  EXPECT_THAT(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "1"}), expected);
  EXPECT_THAT(Run({"DFLYMIGRATE", "FLOW", "src", "1"}), expected);
}

INSTANTIATE_TEST_SUITE_P(ModesWithoutConfig, DflyMigrateNoConfigTest,
                         testing::Values(""sv, "emulated"sv));

// The config can reach a real-mode migration target after the source starts polling. The
// handlers must not dereference the absent ClusterConfig and must keep the replies the
// source's 30-second UNKNOWN_MIGRATION grace period depends on.
TEST_F(ClusterFamilyTest, DflyMigrateRealModeWithoutConfig) {
  EXPECT_EQ(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "1"}), "UNKNOWN_MIGRATION");
  EXPECT_EQ(Run({"DFLYMIGRATE", "ACK", "src", "1"}), "UNKNOWN_MIGRATION");
  EXPECT_THAT(Run({"DFLYMIGRATE", "FLOW", "src", "1"}), ErrArg("syncid not found"));
}

string IncomingMigrationConfig(string_view target, bool paused) {
  constexpr string_view kConfig = R"json([
    {"slot_ranges": [{"start": 0, "end": 16383}], "replicas": [],
     "master": {"id": "src", "ip": "10.0.0.1", "port": 7000},
     "migrations": [{"slot_ranges": [{"start": 0, "end": 16383}], "node_id": "$0",
                     "ip": "10.0.0.2", "port": 7001, "paused": $1}]},
    {"slot_ranges": [], "replicas": [], "master": {"id": "$0", "ip": "10.0.0.2", "port": 7001}}
  ])json";
  return absl::Substitute(kConfig, target, paused);
}

TEST_F(ClusterFamilyTest, MigrationFlowMatchesNoClientType) {
  ASSERT_EQ(RunPrivileged({"DFLYCLUSTER", "CONFIG", IncomingMigrationConfig(GetMyId(), false)}),
            "OK");
  ASSERT_EQ(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "16383"}), "OK");

  // Paused flows do not read the socket; a test connection has no fd.
  ASSERT_EQ(Run({"DEBUG", "MIGRATION", "PAUSE"}), "OK");
  Run("flow", {"PING"});
  auto flow = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    GetConnection("flow")->cntx()->sync_dispatch = true;  // DflyMigrateFlow DCHECKs it
    EXPECT_EQ(Run("flow", {"DFLYMIGRATE", "FLOW", "src", "0"}), "OK");
  });
  EXPECT_TRUE(
      pp_->at(0)->Await([&] { return GetConnection("flow")->cntx()->slot_migration_conn; }));

  // A new INIT stops the flow.
  EXPECT_EQ(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "16383"}), "OK");
  flow.Join();
  for (string_view type : {"normal", "pubsub", "replica"})
    EXPECT_THAT(Run("flow", {"CLIENT", "KILL", "TYPE", type, "SKIPME", "no"}), IntArg(0)) << type;
  EXPECT_THAT(Run("flow", {"CLIENT", "KILL", "SKIPME", "no"}), IntArg(1));
}

TEST_F(ClusterFamilyTest, PausedIncomingMigration) {
  auto set_paused = [&](bool paused) {
    return RunPrivileged({"DFLYCLUSTER", "CONFIG", IncomingMigrationConfig(GetMyId(), paused)});
  };
  auto expect_state = [&](string_view state) {
    EXPECT_THAT(RunPrivileged({"DFLYCLUSTER", "SLOT-MIGRATION-STATUS"}),
                RespElementsAre(RespElementsAre("in", "src", state, _, "0", _)));
  };

  ASSERT_EQ(set_paused(false), "OK");
  ASSERT_EQ(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "16383"}), "OK");
  expect_state("SYNC");
  ASSERT_EQ(Run({"DEBUG", "POPULATE", "10", "partial", "4"}), "OK");

  // Pause must wake an ACK already waiting for the missing FLOW.
  auto ack = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    EXPECT_THAT(Run("ack", {"DFLYMIGRATE", "ACK", "src", "1"}), ErrArg("MIGRATION_PAUSED"));
  });
  EXPECT_EQ(set_paused(true), "OK");
  ack.Join();
  expect_state("PAUSED");
  EXPECT_THAT(Run({"DFLYMIGRATE", "ACK", "src", "1"}), ErrArg("MIGRATION_PAUSED"));
  EXPECT_THAT(Run({"DFLYMIGRATE", "FLOW", "src", "0"}), ErrArg("MIGRATION_PAUSED"));
  EXPECT_THAT(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "16383"}), ErrArg("MIGRATION_PAUSED"));
  expect_state("PAUSED");
  EXPECT_EQ(CheckedInt({"DBSIZE"}), 10);

  // Only a fresh INIT can restart the migration and flush the partial copy.
  ASSERT_EQ(set_paused(false), "OK");
  expect_state("SYNC");
  EXPECT_THAT(Run({"DFLYMIGRATE", "ACK", "src", "-1"}), ErrArg("Join timeout happened"));
  expect_state("SYNC");
  EXPECT_EQ(Run({"DFLYMIGRATE", "INIT", "src", "1", "0", "16383"}), "OK");
  expect_state("SYNC");
  ExpectConditionWithinTimeout([&] { return CheckedInt({"DBSIZE"}) == 0; });
}

static uint16_t RedisCrc16(string_view data) {
  return crc16(data.data(), data.size());
}

// Each Crc16 kernel next to the table-driven crc16() of Redis, and KeySlot() with its hash-tag
// lookup on top of the dispatched kernel.
template <auto crc16_fn> static void BM_Crc16(benchmark::State& state) {
  if constexpr (detail::impl::kHasClmul && crc16_fn == detail::impl::Crc16Clmul) {
    if (!detail::impl::kSupportsClmul()) {
      state.SkipWithError("The CPU lacks carry-less multiplication");
      return;
    }
  }

  string data(state.range(0), '\0');
  std::mt19937 rng(42);
  for (char& c : data)
    c = 'a' + rng() % 26;

  while (state.KeepRunning())
    benchmark::DoNotOptimize(crc16_fn(data));
  state.SetBytesProcessed(state.iterations() * data.size());
}

static void Crc16Args(benchmark::Benchmark* benchmark) {
  benchmark->ArgName("len");
  for (int len : {1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 48, 64, 65, 128, 256, 1024})
    benchmark->Arg(len);
}

BENCHMARK_TEMPLATE(BM_Crc16, RedisCrc16)->Apply(Crc16Args);
BENCHMARK_TEMPLATE(BM_Crc16, detail::impl::Crc16Scalar)->Apply(Crc16Args);
#ifdef DFLY_CRC16_HAS_CLMUL
BENCHMARK_TEMPLATE(BM_Crc16, detail::impl::Crc16Clmul)->Apply(Crc16Args);
#endif
BENCHMARK_TEMPLATE(BM_Crc16, detail::Crc16)->Apply(Crc16Args);
BENCHMARK_TEMPLATE(BM_Crc16, KeySlot)->Apply(Crc16Args);

}  // namespace
}  // namespace dfly::cluster
