// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include "facade/facade_test.h"
#include "server/test_utils.h"

namespace dfly {

using testing::AllOf;
using testing::ElementsAre;

class CmsFamilyTest : public BaseFamilyTest {
 protected:
};

TEST_F(CmsFamilyTest, InitByDim) {
  auto resp = Run("cms.initbydim cms1 1000 5");
  EXPECT_EQ(resp, "OK");
  EXPECT_EQ(Run("type cms1"), "CMSk-TYPE");

  resp = Run("cms.initbydim cms1 100 5");
  EXPECT_THAT(resp, ErrArg("item exists"));

  resp = Run("cms.initbydim cms2 0 5");
  EXPECT_THAT(resp, ErrArg("width and depth must be greater than 0"));

  resp = Run("cms.initbydim cms3 5 0");
  EXPECT_THAT(resp, ErrArg("width and depth must be greater than 0"));
}

TEST_F(CmsFamilyTest, InitByDimRejectsOversizedDimensionsAndPreservesState) {
  auto resp = Run({"cms.initbydim", "k", "2147483648", "1073741824"});
  EXPECT_THAT(resp, ErrArg("width must not exceed"));
  EXPECT_THAT(Run({"exists", "k"}), IntArg(0));

  resp = Run({"cms.incrby", "k", "a", "1"});
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));
  EXPECT_THAT(Run({"exists", "k"}), IntArg(0));

  EXPECT_EQ(Run({"cms.initbydim", "safe", "100", "5"}), "OK");
  EXPECT_THAT(Run({"cms.incrby", "safe", "a", "1"}), RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"cms.query", "safe", "a"}), RespElementsAre(IntArg(1)));
}

TEST_F(CmsFamilyTest, InitByProb) {
  auto resp = Run("cms.initbyprob cms1 0.01 0.01");
  EXPECT_EQ(resp, "OK");

  resp = Run("cms.initbyprob cms1 0.01 0.01");
  EXPECT_THAT(resp, ErrArg("item exists"));

  resp = Run("cms.initbyprob cms2 2 0.01");
  EXPECT_THAT(resp, ErrArg("error must be between 0 and 1"));

  resp = Run("cms.initbyprob cms3 0.01 0");
  EXPECT_THAT(resp, ErrArg("probability must be between 0 and 1"));
}

TEST_F(CmsFamilyTest, InitByProbRejectsOversizedDerivedDimensions) {
  auto resp = Run({"cms.initbyprob", "cms", "0.000001", "0.01"});
  EXPECT_THAT(resp, ErrArg("width must not exceed"));
  EXPECT_THAT(Run({"exists", "cms"}), IntArg(0));
}

TEST_F(CmsFamilyTest, IncrBy) {
  Run("cms.initbydim cms 100 5");

  auto resp = Run("cms.incrby cms foo 3");
  EXPECT_THAT(resp, RespElementsAre(IntArg(3)));

  resp = Run("cms.incrby cms foo 4 bar 1");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(7), IntArg(1))));

  // Should fail on non-existent key
  resp = Run("cms.incrby noexist foo 1");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));

  // Should fail with invalid number
  resp = Run("cms.incrby cms foo notanumber");
  EXPECT_THAT(resp, ErrArg("CMS: Cannot parse number"));

  resp = Run({"cms.incrby", "cms", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("CMS: increment must be a positive integer"));

  resp = Run({"cms.incrby", "cms", "foo", "1", "bar"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(CmsFamilyTest, Query) {
  Run("cms.initbydim cms 100 5");
  Run("cms.incrby cms foo 5 bar 3");

  auto resp = Run("cms.query cms foo");
  EXPECT_THAT(resp, RespElementsAre(IntArg(5)));

  resp = Run("cms.query cms foo bar");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3))));

  resp = Run("cms.query cms noexist");
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));

  resp = Run("cms.query noexist foo");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));
}

TEST_F(CmsFamilyTest, Info) {
  Run("cms.initbydim cms 1000 5");
  Run("cms.incrby cms foo 5 bar 3 baz 9");

  auto resp = Run("cms.info cms");
  EXPECT_THAT(
      resp, RespArray(ElementsAre("width", IntArg(1000), "depth", IntArg(5), "count", IntArg(17))));

  // RESP3 replies with a map.
  Run("hello 3");
  EXPECT_THAT(Run("cms.info cms"),
              AllOf(IsResp3MapKind(), RespElementsAre("width", IntArg(1000), "depth", IntArg(5),
                                                      "count", IntArg(17))));

  resp = Run("cms.info noexist");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));
}

TEST_F(CmsFamilyTest, Merge) {
  Run("cms.initbydim A 100 5");
  Run("cms.initbydim B 100 5");
  Run("cms.initbydim C 100 5");

  Run("cms.incrby A foo 5 bar 3 baz 9");
  Run("cms.incrby B foo 2 foobar 3 baz 1");

  auto resp = Run("cms.query A foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3), IntArg(9))));

  resp = Run("cms.query B foo foobar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(2), IntArg(3), IntArg(1))));

  resp = Run("cms.merge C 2 A B");
  EXPECT_EQ(resp, "OK");

  resp = Run("cms.query C foo bar baz foobar");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(7), IntArg(3), IntArg(10), IntArg(3))));

  resp = Run("cms.merge noexist 1 A");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));

  Run({"set", "wrong_type_dest", "foo"});
  resp = Run("cms.merge wrong_type_dest 1 A");
  EXPECT_THAT(resp, ErrArg("WRONGTYPE"));

  resp = Run("cms.merge C 0 A");
  EXPECT_THAT(resp, ErrArg("CMS: wrong number of keys"));

  resp = Run("cms.merge A 1 B WEIGHTS 4 3");
  EXPECT_THAT(resp, ErrArg("CMS: wrong number of keys/weights"));

  resp = Run("cms.merge A 2 B noexist WEIGHTS 4 3");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));

  // Merge A into B, should return A values (destination is reset before merge)
  resp = Run("cms.merge B 1 A");
  EXPECT_EQ(resp, "OK");
  resp = Run("cms.query B foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3), IntArg(9))));
}

TEST_F(CmsFamilyTest, MergeWithWeights) {
  Run("cms.initbydim A 100 5");
  Run("cms.initbydim B 100 5");
  Run("cms.initbydim C 100 5");

  Run("cms.incrby A foo 5 bar 3 baz 9");
  Run("cms.incrby B foo 2 bar 3 baz 1");

  // Merge with weights: A contributes 2x, B contributes 3x
  // foo: 5*2 + 2*3 = 16
  // bar: 3*2 + 3*3 = 15
  // baz: 9*2 + 1*3 = 21
  auto resp = Run("cms.merge C 2 A B WEIGHTS 2 3");
  EXPECT_EQ(resp, "OK");

  resp = Run("cms.query C foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(16), IntArg(15), IntArg(21))));
}

TEST_F(CmsFamilyTest, MergeWithDuplicateSourceKeysPreservesWeightOrder) {
  Run("cms.initbydim A 100 5");
  Run("cms.initbydim C 100 5");

  Run("cms.incrby A foo 2 bar 4");

  auto resp = Run("cms.merge C 2 A A WEIGHTS 1 3");
  EXPECT_EQ(resp, "OK");

  resp = Run("cms.query C foo bar");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(8), IntArg(16))));

  resp = Run("cms.info C");
  EXPECT_THAT(
      resp, RespArray(ElementsAre("width", IntArg(100), "depth", IntArg(5), "count", IntArg(24))));
}

// Backported from tests/fakeredis/test/test_stack/test_cms.py::test_cms_info
TEST_F(CmsFamilyTest, InfoAfterMerges) {
  Run("cms.initbydim A 1000 5");
  Run("cms.initbydim B 1000 5");
  Run("cms.initbydim C 1000 5");

  Run("cms.incrby A foo 5 bar 3 baz 9");
  Run("cms.incrby B foo 2 bar 3 baz 1");

  auto resp = Run("cms.query A foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3), IntArg(9))));

  resp = Run("cms.query B foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(2), IntArg(3), IntArg(1))));

  resp = Run("cms.merge C 2 A B");
  EXPECT_EQ(resp, "OK");
  resp = Run("cms.query C foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(7), IntArg(6), IntArg(10))));

  resp = Run("cms.merge C 2 A B WEIGHTS 1 2");
  EXPECT_EQ(resp, "OK");
  resp = Run("cms.query C foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(9), IntArg(9), IntArg(11))));

  resp = Run("cms.merge C 2 A B WEIGHTS 2 3");
  EXPECT_EQ(resp, "OK");
  resp = Run("cms.query C foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(16), IntArg(15), IntArg(21))));

  resp = Run("cms.info A");
  EXPECT_THAT(
      resp, RespArray(ElementsAre("width", IntArg(1000), "depth", IntArg(5), "count", IntArg(17))));

  resp = Run("cms.info noexist");
  EXPECT_THAT(resp, ErrArg("CMS: key does not exist"));
}

}  // namespace dfly
