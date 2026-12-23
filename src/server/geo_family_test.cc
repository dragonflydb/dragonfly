// Copyright 2025, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include "base/gtest.h"
#include "base/logging.h"
#include "facade/facade_test.h"
#include "server/test_utils.h"

using namespace testing;
using namespace std;
using namespace util;

namespace dfly {

class GeoFamilyTest : public BaseFamilyTest {
 protected:
};

TEST_F(GeoFamilyTest, GeoAdd) {
  EXPECT_EQ(2, CheckedInt({"geoadd", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269",
                           "37.502669", "Catania"}));
  EXPECT_EQ(0, CheckedInt({"geoadd", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269",
                           "37.502669", "Catania"}));
  auto resp = Run({"geohash", "Sicily", "Palermo", "Catania"});
  EXPECT_THAT(resp, RespArray(ElementsAre("sqc8b49rny0", "sqdtr74hyu0")));
}

TEST_F(GeoFamilyTest, GeoAddOptions) {
  EXPECT_EQ(2, CheckedInt({"geoadd", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269",
                           "37.502669", "Catania"}));

  // add 1 + update 1 + XX
  EXPECT_EQ(0, CheckedInt({"geoadd", "Sicily", "XX", "15.361389", "38.115556", "Palermo",
                           "15.554167", "38.193611", "Messina"}));
  auto resp = Run({"geopos", "Sicily", "Palermo", "Messina"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre(RespArray(ElementsAre("15.361389219760895", "38.1155563954963")),
                                  ArgType(RespExpr::NIL_ARRAY))));

  // add 1 + update 1 + NX
  EXPECT_EQ(1, CheckedInt({"geoadd", "Sicily", "NX", "18.361389", "38.115556", "Palermo", "15.2875",
                           "37.069167", "Syracuse"}));
  resp = Run({"geopos", "Sicily", "Palermo", "Syracuse"});
  EXPECT_THAT(resp, RespArray(ElementsAre(
                        RespArray(ElementsAre("15.361389219760895", "38.1155563954963")),
                        RespArray(ElementsAre("15.287499725818634", "37.06916773705567")))));

  // add 1 + update 1 CH
  EXPECT_EQ(2, CheckedInt({"geoadd", "Sicily", "CH", "18.361389", "38.115556", "Palermo",
                           "12.434167", "37.798056", "Marsala"}));
  resp = Run({"geopos", "Sicily", "Palermo", "Marsala"});
  EXPECT_THAT(resp, RespArray(ElementsAre(
                        RespArray(ElementsAre("18.361386358737946", "38.1155563954963")),
                        RespArray(ElementsAre("12.43416577577591", "37.7980572230775")))));

  // update 1 + CH + XX
  EXPECT_EQ(1, CheckedInt({"geoadd", "Sicily", "CH", "XX", "10.361389", "38.115556", "Palermo"}));
  resp = Run({"geopos", "Sicily", "Palermo"});
  EXPECT_THAT(resp,
              RespElementsAre(RespArray(ElementsAre(DoubleArg(10.361389), DoubleArg(38.115556)))));

  // add 1 + CH + NX
  EXPECT_EQ(1, CheckedInt({"geoadd", "Sicily", "CH", "NX", "14.25", "37.066667", "Gela"}));
  resp = Run({"geopos", "Sicily", "Gela"});
  EXPECT_THAT(resp,
              RespElementsAre(RespArray(ElementsAre(DoubleArg(14.25), DoubleArg(37.066667)))));

  // add 1 + XX + NX
  resp = Run({"geoadd", "Sicily", "XX", "NX", "14.75", "36.933333", "Ragusa"});
  EXPECT_THAT(resp, ErrArg("XX and NX options at the same time are not compatible"));

  // incorrect number of args
  resp = Run({"geoadd", "Sicily", "14.75", "36.933333", "Ragusa", "10.23"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(GeoFamilyTest, GeoPos) {
  EXPECT_EQ(1, CheckedInt({"geoadd", "Sicily", "13.361389", "38.115556", "Palermo"}));
  auto resp = Run({"geopos", "Sicily", "Palermo", "NonExisting"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre(RespArray(ElementsAre("13.361389338970184", "38.1155563954963")),
                                  ArgType(RespExpr::NIL_ARRAY))));
}

TEST_F(GeoFamilyTest, GeoPosWrongType) {
  Run({"set", "x", "value"});
  EXPECT_THAT(Run({"geopos", "x", "Sicily", "Palermo"}), ErrArg("WRONGTYPE"));
}

TEST_F(GeoFamilyTest, GeoDist) {
  EXPECT_EQ(2, CheckedInt({"geoadd", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269",
                           "37.502669", "Catania"}));

  // Four decimals, so FMA rounding differences between CPUs do not show.
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Catania"}), "166274.1516");
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Catania", "km"}), "166.2742");
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Catania", "MI"}), "103.3182");
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Catania", "FT"}), "545518.8700");
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Palermo"}), "0.0000");

  auto resp = Run({"geodist", "Sicily", "Foo", "Bar"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  // RESP3 keeps the text distance and the integer geohash.
  Run({"hello", "3"});
  EXPECT_EQ(Run({"geodist", "Sicily", "Palermo", "Catania"}), "166274.1516");
  resp = Run({"geosearch", "Sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "ASC",
              "WITHDIST", "WITHHASH"});
  EXPECT_THAT(resp,
              RespElementsAre(RespElementsAre("Palermo", "0.0000", IntArg(3479099956230698)),
                              RespElementsAre("Catania", "166.2742", IntArg(3479447370796909))));
}

TEST_F(GeoFamilyTest, GeoSearch) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  auto resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "13.4050", "52.5200", "BYRADIUS", "500",
                   "KM", "WITHCOORD", "WITHDIST", "WITHHASH"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Berlin", "0.0002", IntArg(3673983950397063),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))),
          RespArray(ElementsAre("Dublin", "487.5619", IntArg(3678981558208417),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))))));

  resp = Run({"GEOSEARCH", "invalid_key", "FROMMEMBER", "Madrid", "BYRADIUS", "700", "KM",
              "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEOSEARCH", "Europe", "FROMMEMBER", "invalid_member", "BYRADIUS", "700", "KM",
              "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp, ErrArg("could not decode requested zset member"));

  resp = Run({"GEOSEARCH", "America", "FROMLONLAT", "13.4050", "52.5200", "BYBOX", "1000", "1000",
              "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "130.4050", "52.5200", "BYBOX", "10", "10", "KM",
              "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "13.4050", "52.5200", "BYBOX", "1000", "1000",
              "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Vienna", DoubleArg(523.6926930553866),
                                RespArray(ElementsAre(DoubleArg(16.3738), DoubleArg(48.2082))))),
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))),
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))))));

  resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "13.4050", "52.5200", "BYRADIUS", "500", "KM",
              "COUNT", "3", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))),
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))))));

  resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "13.4050", "52.5200", "BYRADIUS", "500", "KM",
              "DESC", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))),
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))))));

  resp = Run({"GEOSEARCH", "Europe", "FROMMEMBER", "Madrid", "BYRADIUS", "700", "KM", "WITHCOORD",
              "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          // Use DoubleArg to tolerate floating-point precision differences on Haswell+ CPUs (e.g.,
          // 0 becoming 5.7e-15 due to FMA).
          RespArray(ElementsAre("Madrid", DoubleArg(0),
                                RespArray(ElementsAre(DoubleArg(3.7038), DoubleArg(40.4168))))),
          RespArray(ElementsAre("Lisbon", DoubleArg(502.20769462704106),
                                RespArray(ElementsAre(DoubleArg(9.1427), DoubleArg(38.7369))))))));

  resp = Run({"GEOSEARCH", "Europe", "FROMMEMBER", "Madrid", "BYRADIUS", "700", "KM"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));

  // go-redis v9.22 GeoSearchLocation sends its arguments twice; a repeated option takes the last.
  resp =
      Run("GEOSEARCH Europe fromlonlat 13.4050 52.5200 byradius 500 km ASC count 2 any withdist "
          "fromlonlat 13.4050 52.5200 byradius 500 km ASC count 2 any withdist");
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("Berlin", "0.0002"),
                                    RespElementsAre("Dublin", "487.5619")));

  resp = Run({"GEOSEARCH", "Europe", "FROMMEMBER", "Berlin", "FROMMEMBER", "Madrid", "BYRADIUS",
              "100", "KM", "BYRADIUS", "700", "KM", "ASC", "DESC"});
  EXPECT_THAT(resp, RespElementsAre("Lisbon", "Madrid"));

  // FROMMEMBER can't be mixed with FROMLONLAT, nor BYRADIUS with BYBOX.
  resp = Run({"GEOSEARCH", "Europe", "FROMLONLAT", "13.4050", "52.5200", "FROMMEMBER", "Madrid",
              "BYRADIUS", "500", "KM"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"GEOSEARCH", "Europe", "FROMMEMBER", "Madrid", "BYRADIUS", "500", "KM", "BYBOX", "10",
              "10", "KM"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

// Regression test: GEOSEARCH FROMLONLAT with NaN latitude passes ValidateLongLat
// (NaN comparisons always return false) and then crashes on DCHECK.
TEST_F(GeoFamilyTest, GeoSearchNaNCoord) {
  Run("GEOADD cities 13.361 38.115 Palermo 15.087 37.502 Catania");
  auto resp = Run("GEOSEARCH cities FROMLONLAT 15 NaN BYRADIUS 200 km");
  EXPECT_THAT(resp, ErrArg("invalid longitude,latitude pair"));
}

TEST_F(GeoFamilyTest, GeoSearchStore) {
  Run({"GEOADD", "points", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669",
       "Catania"});

  EXPECT_EQ(2, CheckedInt({"GEOSEARCHSTORE", "points2", "points", "FROMLONLAT", "13.361389",
                           "38.115556", "BYRADIUS", "500", "KM"}));
  auto resp = Run({"ZRANGE", "points2", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Palermo", "Catania")));

  EXPECT_EQ(2, CheckedInt({"GEOSEARCHSTORE", "points_dist", "points", "FROMLONLAT", "13.361389",
                           "38.115556", "BYRADIUS", "500", "KM", "STOREDIST"}));
  resp = Run({"ZRANGE", "points_dist", "0", "-1", "WITHSCORES"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("Palermo", DoubleArg(0), "Catania", DoubleArg(166.274152))));

  resp = Run({"GEOSEARCHSTORE", "points2", "invalid_key", "FROMLONLAT", "13.361389", "38.115556",
              "BYRADIUS", "500", "KM"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"EXISTS", "points2"}), IntArg(0));

  Run({"SET", "points2", "hello"});
  resp = Run({"GEOSEARCHSTORE", "points2", "invalid_key", "FROMLONLAT", "13.361389", "38.115556",
              "BYRADIUS", "500", "KM"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"EXISTS", "points2"}), IntArg(0));

  resp = Run({"GEOSEARCHSTORE", "points2", "points", "FROMMEMBER", "invalid_member", "BYRADIUS",
              "500", "KM"});
  EXPECT_THAT(resp, ErrArg("could not decode requested zset member"));

  resp = Run({"GEOSEARCHSTORE", "points2", "points", "FROMLONLAT", "13.361389", "38.115556",
              "BYRADIUS", "50", "KM", "STORE", "points2"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"GEOSEARCHSTORE", "points2", "points", "FROMLONLAT", "13.361389", "38.115556",
              "BYRADIUS", "500", "KM", "WITHDIST"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  EXPECT_EQ(1, CheckedInt({"GEOSEARCHSTORE", "points2", "points", "FROMLONLAT", "13.361389",
                           "38.115556", "BYRADIUS", "500", "KM", "COUNT", "1"}));
  resp = Run({"ZRANGE", "points2", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Palermo")));

  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));
  EXPECT_EQ(2, CheckedInt({"GEOSEARCHSTORE", "europe_near", "Europe", "FROMMEMBER", "Madrid",
                           "BYRADIUS", "700", "KM"}));
  resp = Run({"ZRANGE", "europe_near", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));

  resp = Run({"GEOSEARCHSTORE", "europe_box", "Europe", "FROMLONLAT", "13.4050", "52.5200", "BYBOX",
              "1000", "1000", "KM"});
  EXPECT_GE(CheckedInt({"ZCARD", "europe_box"}), 1);

  resp = Run({"GEOSEARCHSTORE", "points2", "points", "FROMLONLAT", "13.361389", "38.115556",
              "BYRADIUS", "1", "KM", "COUNT", "0"});
  EXPECT_THAT(resp, ErrArg("ERR COUNT must be > 0"));

  // A repeated option takes the last, as in GEOSEARCH.
  EXPECT_EQ(1, CheckedInt({"GEOSEARCHSTORE", "points_last", "points", "FROMLONLAT", "15", "37",
                           "FROMLONLAT", "13.361389", "38.115556", "BYRADIUS", "10", "KM",
                           "BYRADIUS", "500", "KM", "DESC", "ASC", "COUNT", "1"}));
  resp = Run({"ZRANGE", "points_last", "0", "-1"});
  EXPECT_THAT(resp, RespElementsAre("Palermo"));
}

TEST_F(GeoFamilyTest, GeoSearchStoreScoresMatchGeoRadiusStore) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  EXPECT_EQ(
      2, CheckedInt({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "STORE", "gr_store"}));
  EXPECT_EQ(2, CheckedInt({"GEOSEARCHSTORE", "gr_search", "Europe", "FROMMEMBER", "Madrid",
                           "BYRADIUS", "700", "KM"}));

  auto store_scores = Run({"ZRANGE", "gr_store", "0", "-1", "WITHSCORES"});
  auto search_scores = Run({"ZRANGE", "gr_search", "0", "-1", "WITHSCORES"});
  EXPECT_EQ(StrArray(search_scores), StrArray(store_scores));

  EXPECT_EQ(2, CheckedInt({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "STOREDIST",
                           "gr_dist_store"}));
  EXPECT_EQ(2, CheckedInt({"GEOSEARCHSTORE", "gr_dist_search", "Europe", "FROMMEMBER", "Madrid",
                           "BYRADIUS", "700", "KM", "STOREDIST"}));
  auto dist_store = Run({"ZRANGE", "gr_dist_store", "0", "-1", "WITHSCORES"});
  auto dist_search = Run({"ZRANGE", "gr_dist_search", "0", "-1", "WITHSCORES"});
  EXPECT_EQ(StrArray(dist_search), StrArray(dist_store));
}

TEST_F(GeoFamilyTest, RejectsNegativeGeoDimensions) {
  EXPECT_EQ(3, CheckedInt({"GEOADD", "points", "13.361389", "38.115556", "Palermo", "13.3619",
                           "38.1159", "Catania", "13.3608", "38.1152", "Catania2"}));

  auto resp =
      Run({"GEOSEARCH", "points", "FROMLONLAT", "13.361389", "38.115556", "BYRADIUS", "-1", "M"});
  EXPECT_THAT(resp, ErrArg("radius must be positive"));

  resp = Run(
      {"GEOSEARCH", "points", "FROMLONLAT", "13.361389", "38.115556", "BYBOX", "-1", "-1", "KM"});
  EXPECT_THAT(resp, ErrArg("box width and height must be positive"));

  EXPECT_EQ(1, CheckedInt({"ZADD", "dest_zset", "1", "placeholder"}));
  resp = Run({"GEOSEARCHSTORE", "dest_zset", "points", "FROMLONLAT", "13.361389", "38.115556",
              "BYBOX", "-1", "1", "KM"});
  EXPECT_THAT(resp, ErrArg("box width and height must be positive"));
  EXPECT_EQ(1, CheckedInt({"ZCARD", "dest_zset"}));

  resp = Run({"GEORADIUS", "points", "13.361389", "38.115556", "-1", "M", "STORE", "dest_rad"});
  EXPECT_THAT(resp, ErrArg("radius must be positive"));
}

TEST_F(GeoFamilyTest, GeoRadiusByMember) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  auto resp = Run({"GEORADIUSBYMEMBER", "invalid_key", "Madrid", "900", "KM"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEORADIUSBYMEMBER", "invalid_key", "Madrid", "900", "KM", "STORE", "store_key"});
  EXPECT_THAT(resp, IntArg(0));

  resp = Run({"GEORADIUSBYMEMBER", "Europe", "invalid_mem", "900", "KM", "STORE", "store_key"});
  EXPECT_THAT(resp, ErrArg("could not decode requested zset member"));

  resp = Run({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Madrid", DoubleArg(0),
                                RespArray(ElementsAre(DoubleArg(3.703801), DoubleArg(40.416799))))),
          RespArray(
              ElementsAre("Lisbon", DoubleArg(502.207695),
                          RespArray(ElementsAre(DoubleArg(9.142698), DoubleArg(38.736900))))))));

  EXPECT_EQ(
      2, CheckedInt({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "STORE", "store_key"}));
  resp = Run({"ZRANGE", "store_key", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));
  resp = Run({"ZRANGE", "store_key", "0", "-1", "WITHSCORES"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("Madrid", "3471766229222696", "Lisbon", "3473121093062745")));

  EXPECT_EQ(2, CheckedInt({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "STOREDIST",
                           "store_dist_key"}));
  resp = Run({"ZRANGE", "store_dist_key", "0", "-1", "WITHSCORES"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("Madrid", DoubleArg(0), "Lisbon", DoubleArg(502.207695))));

  // STORE need not be the penultimate argument: other options can follow it.
  EXPECT_EQ(2, CheckedInt({"GEORADIUSBYMEMBER", "Europe", "Madrid", "700", "KM", "STORE",
                           "store_key_count_after", "COUNT", "10"}));
  resp = Run({"ZRANGE", "store_key_count_after", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));

  resp = Run(
      {"GEORADIUSBYMEMBER", "Europe", "Madrid", "900", "KM", "STORE", "store_key", "WITHCOORD"});
  EXPECT_THAT(resp, ErrArg("ERR STORE option in GEORADIUSBYMEMBER is not compatible with WITHDIST, "
                           "WITHHASH and WITHCOORDS options"));

  // Do not remove this test case, it's not redundant.
  // It's different from the one above because the arguments have
  // different permutation which our code did not handle.
  auto err =
      "ERR STORE option in GEORADIUSBYMEMBER is not compatible with WITHDIST, WITHHASH and WITHCOORDS options"sv;
  resp = Run("GEORADIUSBYMEMBER Sicily Agrigento 100 km WITHHASH store tmp");
  EXPECT_THAT(resp, ErrArg(err));

  resp = Run("GEOADD t 13.361389 38.115556 a 13.3619 38.1159 b 13.3608 38.1152 c");
  resp = Run("GEOSEARCH t FROMLONLAT 13.361389 38.115556 BYRADIUS 1 KM COUNT 0");
  EXPECT_THAT(resp, ErrArg("ERR COUNT must be > 0"));

  // A non-numeric COUNT must report a syntax error, not be misrendered as an invalid lon/lat pair
  // (the geo-specific error codes alias CmdArgParser::CUSTOM_ERROR).
  resp = Run("GEORADIUSBYMEMBER Sicily Agrigento 100 km COUNT notanumber");
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run("GEORADIUSBYMEMBER Sicily Agrigento 100 badunit");
  EXPECT_THAT(resp, ErrArg("unsupported unit provided. please use M, KM, FT, MI"));
}

TEST_F(GeoFamilyTest, GeoRadiusByMemberRO) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  auto resp =
      Run({"GEORADIUSBYMEMBER_RO", "Europe", "Madrid", "700", "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Madrid", DoubleArg(0),
                                RespArray(ElementsAre(DoubleArg(3.703801), DoubleArg(40.416799))))),
          RespArray(
              ElementsAre("Lisbon", DoubleArg(502.207695),
                          RespArray(ElementsAre(DoubleArg(9.142698), DoubleArg(38.736900))))))));

  // GEORADIUSBYMEMBER_RO should not accept arguments for storing (writing data)
  resp =
      Run({"GEORADIUSBYMEMBER_RO", "Europe", "Madrid", "700", "KM", "STOREDIST", "store_dist_key"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"GEORADIUSBYMEMBER_RO", "Europe", "Madrid", "700", "KM", "STORE", "store_key"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(GeoFamilyTest, GeoRadius) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  auto resp = Run({"GEORADIUS", "invalid_key", "16.3738", "48.2082", "900", "KM"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEORADIUS", "America", "13.4050", "52.5200", "500", "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEORADIUS", "Europe", "130.4050", "52.5200", "10", "KM", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(resp.GetVec().empty(), true);

  resp = Run({"GEORADIUS", "Europe", "13.4050", "52.5200", "500", "KM", "COUNT", "3", "WITHCOORD",
              "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))),
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))))));

  resp = Run(
      {"GEORADIUS", "Europe", "13.4050", "52.5200", "500", "KM", "DESC", "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))),
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))))));

  EXPECT_EQ(2, CheckedInt({"GEORADIUS", "Europe", "3.7038", "40.4168", "700", "KM", "STORE",
                           "store_key"}));
  resp = Run({"ZRANGE", "store_key", "0", "-1"});

  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));
  resp = Run({"ZRANGE", "store_key", "0", "-1", "WITHSCORES"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("Madrid", "3471766229222696", "Lisbon", "3473121093062745")));

  EXPECT_EQ(2, CheckedInt({"GEORADIUS", "Europe", "3.7038", "40.4168", "700", "KM", "STOREDIST",
                           "store_dist_key"}));
  resp = Run({"ZRANGE", "store_dist_key", "0", "-1", "WITHSCORES"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("Madrid", DoubleArg(0), "Lisbon", DoubleArg(502.207694))));

  // STORE need not be the penultimate argument: other options can follow it.
  EXPECT_EQ(2, CheckedInt({"GEORADIUS", "Europe", "3.7038", "40.4168", "700", "KM", "STORE",
                           "store_key_count_after", "COUNT", "10"}));
  resp = Run({"ZRANGE", "store_key_count_after", "0", "-1"});
  EXPECT_THAT(resp, RespArray(ElementsAre("Madrid", "Lisbon")));

  // Test with STORE and other options
  resp = Run({"GEORADIUS", "key:poq6moq\\r", "111.38360132204588", "-71.17374967857494",
              "69.77510489600115", "ft", "key", "WITHDIST", "COUNT", "key", "WITHCOORD", "count",
              "WITHHASH", "STORE"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  Run("GEOADD Sicily 13.361389 38.115556 Palermo 15.087269 37.502669 Catania");
  resp = Run("GEORADIUS SICILY 15 37 200 KM COUNT 0");
  EXPECT_THAT(resp, ErrArg("ERR COUNT must be > 0"));

  Run("GEOADD Sicily 13.583333 37.316667 Agrigento");
  resp = Run("GEORADIUSBYMEMBER Sicily Agrigento 100 km COUNT 0");
  EXPECT_THAT(resp, ErrArg("ERR COUNT must be > 0"));

  resp = Run("GEORADIUS Sicily 15 37 200 km COUNT 1");
  EXPECT_THAT(resp, RespElementsAre("Catania"));  // the closest, not the first in geohash order

  auto err =
      "ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORDS options"sv;
  resp = Run("GEORADIUS Sicily 15 37 200 km WITHDIST STORE result");
  EXPECT_THAT(resp, ErrArg(err));

  // The last of STORE and STOREDIST, and of ASC and DESC, wins.
  EXPECT_EQ(1, CheckedInt({"GEORADIUS", "Sicily", "15", "37", "200", "km", "STORE", "unused",
                           "STOREDIST", "near", "DESC", "ASC", "COUNT", "1"}));
  EXPECT_THAT(Run({"EXISTS", "unused"}), IntArg(0));
  EXPECT_THAT(Run({"ZRANGE", "near", "0", "-1", "WITHSCORES"}),
              RespElementsAre("Catania", DoubleArg(56.4413)));
}

TEST_F(GeoFamilyTest, GeoCountWithoutAnyReturnsNearest) {
  Run({"geoadd",      "nyc",         "-73.9454966",  "40.747533",
       "lic market",  "-73.9733487", "40.7648057",   "central park n/q/r",
       "-73.9903085", "40.7362513",  "union square", "-74.0131604",
       "40.7126674",  "wtc one",     "-73.7858139",  "40.6428986",
       "jfk",         "-73.9375699", "40.7498929",   "q4",
       "-73.9564142", "40.7480973",  "4545"});
  // COUNT without ANY means the N closest, in ascending distance order.
  auto nearest3 = RespArray(ElementsAre("central park n/q/r", "4545", "union square"));
  EXPECT_THAT(Run({"georadius", "nyc", "-73.9798091", "40.7598464", "10", "km", "count", "3"}),
              nearest3);
  EXPECT_THAT(Run({"geosearch", "nyc", "fromlonlat", "-73.9798091", "40.7598464", "byradius", "10",
                   "km", "count", "3"}),
              nearest3);
  EXPECT_THAT(Run({"georadiusbymember", "nyc", "wtc one", "10", "km", "count", "1"}),
              RespArray(ElementsAre("wtc one")));
  EXPECT_THAT(
      Run({"georadius", "nyc", "-73.9798091", "40.7598464", "10", "km", "count", "1", "desc"}),
      RespArray(ElementsAre("wtc one")));
  EXPECT_THAT(
      Run({"georadius", "nyc", "-73.9798091", "40.7598464", "10", "km", "count", "3", "any"}),
      ArrLen(3));
  EXPECT_THAT(Run({"georadius", "nyc", "-73.9798091", "40.7598464", "10", "km", "count", "3",
                   "store", "dst"}),
              IntArg(3));
  EXPECT_THAT(Run({"zrange", "dst", "0", "-1"}).GetVec(),
              UnorderedElementsAre("central park n/q/r", "4545", "union square"));
}

TEST_F(GeoFamilyTest, GeoRadiusRO) {
  EXPECT_EQ(10, CheckedInt({"geoadd",  "Europe",    "13.4050", "52.5200", "Berlin",   "3.7038",
                            "40.4168", "Madrid",    "9.1427",  "38.7369", "Lisbon",   "2.3522",
                            "48.8566", "Paris",     "16.3738", "48.2082", "Vienna",   "4.8952",
                            "52.3702", "Amsterdam", "10.7522", "59.9139", "Oslo",     "23.7275",
                            "37.9838", "Athens",    "19.0402", "47.4979", "Budapest", "6.2603",
                            "53.3498", "Dublin"}));

  // GEORADIUS_RO should not accept arguments for storing (writing data)
  auto resp =
      Run({"GEORADIUS_RO", "Europe", "13.4050", "52.5200", "900", "KM", "STORE_DIST", "store_key"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"GEORADIUS_RO", "Europe", "13.4050", "52.5200", "900", "KM", "STORE", "store_key"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"GEORADIUS_RO", "Europe", "13.4050", "52.5200", "500", "KM", "COUNT", "3",
              "WITHCOORD", "WITHDIST"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          RespArray(ElementsAre("Berlin", DoubleArg(0.00017343178521311378),
                                RespArray(ElementsAre(DoubleArg(13.4050), DoubleArg(52.5200))))),
          RespArray(ElementsAre("Dublin", DoubleArg(487.5619030644293),
                                RespArray(ElementsAre(DoubleArg(6.2603), DoubleArg(53.3498))))))));
}

TEST_F(GeoFamilyTest, GeoRadiusByMemberUb) {
  Run({"GEOADD", "geo", "-118.2437", "34.0522", "972"});
  Run({"GEOADD", "geo", "-73.935242", "40.730610", "973"});
  Run({"GEOADD", "geo", "-122.4194", "37.7749", "971"});

  auto resp = Run({"GEORADIUSBYMEMBER", "geo", "971", "200", "mi", "WITHCOORD", "WITHDIST", "COUNT",
                   "40", "ASC"});
  // Use DoubleArg(0) to tolerate tiny floating-point residuals (e.g. 5e-15) on AVX/FMA builds.
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre(
                        "971", DoubleArg(0),
                        RespArray(ElementsAre("-122.41940170526505", "37.77490001056578"))))));
}

}  // namespace dfly
