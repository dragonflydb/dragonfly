// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiering/disk_storage.h"

#include <memory>

#include "absl/flags/reflection.h"
#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "server/tiering/common.h"
#include "server/tiering/test_common.h"
#include "util/fibers/fibers.h"
#include "util/fibers/pool.h"

ABSL_DECLARE_FLAG(bool, backing_file_direct);

namespace dfly::tiering {

using namespace std;
using namespace std::string_literals;

struct DiskStorageTest : public PoolTestBase {
  ~DiskStorageTest() {
    EXPECT_EQ(pending_ops_, 0);
  }

  error_code Open(string filename = "disk_storage_test_backing") {
    filename_ = filename;
    storage_ = make_unique<DiskStorage>(256_MB);
    return storage_->Open(filename_);
  }

  void Close() {
    storage_->Close();
    storage_.reset();

    // Disk storage deletes its files on exit
    EXPECT_FALSE(std::filesystem::exists(filename_));
  }

  void Stash(size_t index, string value) {
    pending_ops_++;

    auto prepared = storage_->PrepareStash(value.length());
    EXPECT_TRUE(prepared.has_value());
    auto [offset, buf] = *prepared;
    memcpy(buf.bytes.data(), value.data(), value.size());

    DiskSegment segment{offset, value.size()};
    storage_->Stash({offset, value.size()}, buf, [this, index, segment](std::error_code ec) {
      segments_[index] = segment;
      pending_ops_--;
    });
  }

  void Read(size_t index) {
    pending_ops_++;
    storage_->Read(*segments_[index], [this, index](io::Result<string_view> value) {
      last_reads_[index] =
          value.has_value() ? io::Result<string>(*value) : nonstd::make_unexpected(value.error());
      pending_ops_--;
    });
  }

  void Delete(size_t index) {
    storage_->MarkAsFree(*segments_[index]);
    segments_.erase(index);
    last_reads_.erase(index);
  }

  void Wait() const {
    while (pending_ops_ > 0) {
      ::util::ThisFiber::SleepFor(1ms);
    }
  }

  DiskStorage::Stats GetStats() const {
    return storage_->GetStats();
  }

 protected:
  int pending_ops_ = 0;

  std::string filename_;
  std::unordered_map<size_t, io::Result<std::string>> last_reads_;
  std::unordered_map<size_t, io::Result<DiskSegment>> segments_;
  std::unique_ptr<DiskStorage> storage_;
};

TEST_F(DiskStorageTest, Basic) {
  pp_->at(0)->Await([this] {
    // Write 100 values
    Open();
    for (size_t i = 0; i < 100; i++)
      Stash(i, absl::StrCat("value", i));
    Wait();
    EXPECT_EQ(segments_.size(), 100);

    EXPECT_EQ(GetStats().allocated_bytes, 100 * kPageSize);

    // Read all 100 values
    for (size_t i = 0; i < 100; i++)
      Read(i);
    Wait();

    // Expect them to be equal to written
    for (size_t i = 0; i < 100; i++)
      EXPECT_EQ(*last_reads_[i], absl::StrCat("value", i));

    // Delete all values
    for (size_t i = 0; i < 100; i++)
      Delete(i);
    EXPECT_EQ(GetStats().allocated_bytes, 0);

    Close();
  });
}

TEST_F(DiskStorageTest, ReUse) {
  pp_->at(0)->Await([this] {
    Open();

    Stash(0, "value1");
    Wait();
    EXPECT_EQ(segments_[0]->offset, 0u);

    // A different size class needs a new segment, which would exceed the file limit.
    auto expect_miss = [this] {
      auto result = storage_->PrepareStash(128_KB);
      ASSERT_FALSE(result);
      EXPECT_EQ(result.error(), errc::file_too_large);
    };
    expect_miss();
    EXPECT_EQ(GetStats().grow_limit_hits, 1u);
    EXPECT_EQ(GetStats().grow_failures, 0u);
    EXPECT_TRUE(storage_->CanOffload());

    // Only the repeated grow is suppressed. The original size class still fits.
    expect_miss();
    Stash(2, "another value");
    Wait();
    EXPECT_EQ(GetStats().grow_limit_hits, 1u);

    // Foreground misses must retry after 100 ms even if no scan or free intervenes.
    util::ThisFiber::SleepFor(110ms);
    expect_miss();
    expect_miss();
    EXPECT_EQ(GetStats().grow_limit_hits, 2u);

    Delete(0);
    EXPECT_TRUE(storage_->CanOffload());

    Stash(1, "value2");
    Wait();
    EXPECT_EQ(segments_[1]->offset, 0u);

    Close();
  });
}

TEST_F(DiskStorageTest, GrowIoError) {
  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_backing_file_direct, false);
  pp_->at(0)->Await([] {
    // /dev/full rejects fallocate. Use a symlink since Close unlinks the backing path.
    const char* path = "disk_storage_test_full";
    filesystem::create_symlink("/dev/full", path);
    DiskStorage storage(1024_MB);
    ASSERT_FALSE(storage.Open(path));

    auto result = storage.PrepareStash(512_MB);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), errc::operation_would_block);

    // Close waits for the asynchronous grow to finish.
    storage.Close();
    EXPECT_EQ(storage.GetStats().grow_failures, 1u);
    EXPECT_EQ(storage.GetStats().grow_limit_hits, 0u);
  });
}

TEST_F(DiskStorageTest, FlakyDevice) {
  if (!filesystem::exists("/mnt/tiering_flaky"))
    GTEST_SKIP() << "Flaky device not created, use tools/faulty_io.sh";

  pp_->at(0)->Await([this] {
    auto ec = Open("/mnt/tiering_flaky/backing");
    EXPECT_FALSE(ec) << ec.message();

    // Create stash sequence lasting two seconds
    const int kEntries = 200;
    for (int i = 0; i < kEntries; i++) {
      util::ThisFiber::SleepFor(10ms);
      Stash(i, "value");
    }
    Wait();

    // Make sure we saw at least some errors
    int errors = 0;
    for (int i = 0; i < kEntries; i++)
      errors += (!segments_[i].has_value());
    EXPECT_GT(errors, 0);
    EXPECT_LT(errors, kEntries);

    Close();
  });
}

}  // namespace dfly::tiering
