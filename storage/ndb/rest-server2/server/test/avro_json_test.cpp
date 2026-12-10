/*
 * Copyright (c) 2026, Hopsworks and/or its affiliates.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

/*
 * Tests of the native Avro -> JSON transcoder (avro_json.hpp) and of its
 * fallback to the Go layer. Cluster-free.
 *
 *  - Differential, against the Go layer it replaces on the hot path: random
 *    values of random schemas, Avro-encoded by a generator independent of
 *    the transcoder; AvroDecoder::decode (native, falling back to Go) must
 *    return exactly what AvroDecoder::decodeWithGo returns, same status and
 *    same bytes. Truncated and corrupted inputs are checked the same way.
 *  - Map and decimal, which the Go layer does not support: hand-written
 *    cases, and every Hopsworks schema shape against values encoded by the
 *    Apache Avro library (avro_json_hopsworks_cases.jsonl).
 *  - Fallback: with the native decoder made to fail, every value must still
 *    decode, through the Go layer, to the same bytes; where Go is no
 *    fallback (map, decimal) it must fail cleanly. With the native decoder
 *    disabled (FeatureStore.NativeAvroDecoder=false), rdrs2 must behave as
 *    it did before the native decoder.
 *  - The Go layer itself must survive corrupt data and schemas registered
 *    while other threads decode.
 */

#include <gtest/gtest.h>
#include <simdjson.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <memory>
#include <atomic>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <NdbMutex.h>

#include "avro_json.hpp"
#include "metadata.hpp"

// Defined by main.cc, which rdrs2_lib leaves out.
NdbMutex *globalConfigsMutex = nullptr;

namespace {

/* "go: ...<context>... / native: ...<context>..." around the first difference. */
std::string firstDiff(const std::string &a, const std::string &b) {
  std::size_t i = 0;
  while (i < a.size() && i < b.size() && a[i] == b[i]) i++;
  std::size_t from = i > 40 ? i - 40 : 0;
  return "at byte " + std::to_string(i) + "\n   go: " + a.substr(from, 80) +
         "\n  new: " + b.substr(from, 80);
}

/* The Apache Avro cases write negative zero as -0. On arm64 the server
 * writes it as 0 (see putFloat in avro_json.cpp: sonic's arm64 encoder
 * drops the sign and the native decoder matches it), so there a bare -0
 * number in the expected JSON becomes 0. A "-0" inside a string is left
 * alone: it follows a quote, not one of :[, */
std::string asThisArchWrites(std::string json) {
#if defined(__aarch64__)
  std::string out;
  out.reserve(json.size());
  for (std::size_t i = 0; i < json.size(); i++) {
    const bool numberStart =
        i > 0 && (json[i - 1] == ':' || json[i - 1] == '[' ||
                  json[i - 1] == ',');
    const bool negZero =
        numberStart && json.compare(i, 2, "-0") == 0 &&
        (i + 2 == json.size() || json[i + 2] == ',' || json[i + 2] == ']' ||
         json[i + 2] == '}');
    if (negZero) continue;  // drop the '-', keep the '0'
    out.push_back(json[i]);
  }
  return out;
#else
  return json;
#endif
}

class Encoder {
 public:
  explicit Encoder(std::uint64_t seed) : rng(seed) {}

  /* Append a random value of the given schema to out. */
  void value(const simdjson::dom::element &s, std::vector<std::uint8_t> &out,
             int depth = 0) {
    std::string_view name;
    if (s.get(name) == simdjson::SUCCESS) {
      primitive(name, out);
      return;
    }
    simdjson::dom::array arr;
    if (s.get(arr) == simdjson::SUCCESS) {  // union
      std::size_t idx = pick(arr.size());
      writeLong(static_cast<std::int64_t>(idx), out);
      value(arr.at(idx).value(), out, depth + 1);
      return;
    }
    simdjson::dom::object obj = s.get_object().value();
    simdjson::dom::element type = obj["type"].value();
    std::string_view t;
    if (type.get(t) != simdjson::SUCCESS) {
      value(type, out, depth + 1);
      return;
    }
    if (t == "array") {
      simdjson::dom::element items = obj["items"].value();
      std::size_t n = depth > 3 ? pick(2) : pick(6);
      if (n > 0) {
        /* Sometimes split into blocks, sometimes with negative counts
         * (count followed by the block's byte size). */
        std::size_t done = 0;
        while (done < n) {
          std::size_t blk = 1 + pick(n - done);
          std::vector<std::uint8_t> body;
          for (std::size_t i = 0; i < blk; i++) value(items, body, depth + 1);
          if (coin(4)) {
            writeLong(-static_cast<std::int64_t>(blk), out);
            writeLong(static_cast<std::int64_t>(body.size()), out);
          } else {
            writeLong(static_cast<std::int64_t>(blk), out);
          }
          out.insert(out.end(), body.begin(), body.end());
          done += blk;
        }
      }
      writeLong(0, out);
      return;
    }
    if (t == "record") {
      /* Named, not iterated in place: value() on the temporary
       * simdjson_result returns a reference into it, and a range-for
       * expression's temporaries die before the loop body runs (C++20),
       * so the loop would walk freed memory. */
      simdjson::dom::array fields = obj["fields"].get_array().value();
      for (simdjson::dom::element f : fields) {
        value(f["type"].value(), out, depth + 1);
      }
      return;
    }
    primitive(t, out);  // {"type": "long", ...} incl. logical types
  }

  std::mt19937_64 rng;

  std::size_t pick(std::size_t n) {
    return n == 0 ? 0 : static_cast<std::size_t>(rng() % n);
  }
  bool coin(int oneIn) { return rng() % oneIn == 0; }

 private:
  static void writeLong(std::int64_t v, std::vector<std::uint8_t> &out) {
    std::uint64_t u = (static_cast<std::uint64_t>(v) << 1) ^
                      static_cast<std::uint64_t>(v >> 63);
    while (u >= 0x80) {
      out.push_back(static_cast<std::uint8_t>(u | 0x80));
      u >>= 7;
    }
    out.push_back(static_cast<std::uint8_t>(u));
  }

  std::int64_t randomInt64() {
    /* Edges of time.Time's marshalable range [year 0, year 9999] as days,
     * ms and us, and sub-second negatives (floor division). */
    static const std::int64_t edges[] = {
        -719528, -719529, 2932896, 2932897,          // days
        -62167219200000LL, -62167219200001LL,          // ms
        253402300799999LL, 253402300800000LL,
        -62167219200000000LL, -62167219200000001LL,    // us
        253402300799999999LL, 253402300800000000LL,
        -1, 1, -999, 999, -1000, -1001, 86399999, -86400001};
    if (coin(8)) return edges[pick(sizeof(edges) / sizeof(edges[0]))];
    switch (pick(5)) {
      case 0: return static_cast<std::int64_t>(pick(10));
      case 1: return -static_cast<std::int64_t>(pick(1000));
      case 2: return static_cast<std::int64_t>(rng());
      case 3: return coin(2) ? INT64_MAX : INT64_MIN;
      default: return static_cast<std::int64_t>(rng()) >> pick(63);
    }
  }

  double randomDouble() {
    static const double special[] = {0.0, -0.0, 1.0, -1.0, 0.1, 1e-6,
                                     9.99e-7, 1e-7, 1e21, 9.99e20, 1e22,
                                     123456789.0, 1.5e300, 5e-324,
                                     2.2250738585072014e-308, 1e20,
                                     NAN, INFINITY, -INFINITY, 0.3,
                                     100.0, 1234.5678};
    switch (pick(4)) {
      case 0: return special[pick(sizeof(special) / sizeof(special[0]))];
      case 1: {  // any bit pattern: subnormals, NaN payloads, ...
        std::uint64_t b = rng();
        double d;
        std::memcpy(&d, &b, 8);
        return d;
      }
      case 2:
        return std::ldexp(static_cast<double>(rng() % 1000000) / 1000.0,
                          static_cast<int>(pick(160)) - 80) *
               (coin(2) ? -1 : 1);
      default:
        return static_cast<double>(static_cast<std::int32_t>(rng())) /
               static_cast<double>(1 + pick(1000));
    }
  }

  float randomFloat() {
    if (coin(3)) {
      std::uint32_t b = static_cast<std::uint32_t>(rng());
      float f;
      std::memcpy(&f, &b, 4);
      return f;
    }
    return static_cast<float>(randomDouble());
  }

  std::string randomString() {
    static const char *pieces[] = {"a", "Z", "0", " ", "_", "-", "<", ">",
                                   "&", "'", "\"", "\\", "\n", "\t", "\x01",
                                   "\x7f", "\xc3\xa9", "\xe2\x80\xa8",
                                   "\xf0\x9f\x98\x80", "\xff", "/", "{"};
    std::string s;
    std::size_t n = pick(12);
    bool plain = coin(2);  // half the strings stay in the native subset
    for (std::size_t i = 0; i < n; i++) {
      if (plain) {
        char c = static_cast<char>(0x20 + pick(0x5f));
        if (c == '"' || c == '\\') c = 'x';
        s.push_back(c);
      } else {
        s += pieces[pick(sizeof(pieces) / sizeof(pieces[0]))];
      }
    }
    return s;
  }

  void primitive(std::string_view t, std::vector<std::uint8_t> &out) {
    if (t == "null") return;
    if (t == "boolean") {
      out.push_back(static_cast<std::uint8_t>(pick(2)));
    } else if (t == "int") {
      writeLong(static_cast<std::int32_t>(randomInt64()), out);
    } else if (t == "long") {
      writeLong(randomInt64(), out);
    } else if (t == "float") {
      float f = randomFloat();
      std::uint8_t b[4];
      std::memcpy(b, &f, 4);
      out.insert(out.end(), b, b + 4);
    } else if (t == "double") {
      double d = randomDouble();
      std::uint8_t b[8];
      std::memcpy(b, &d, 8);
      out.insert(out.end(), b, b + 8);
    } else if (t == "string" || t == "bytes") {
      std::string s = randomString();
      writeLong(static_cast<std::int64_t>(s.size()), out);
      out.insert(out.end(), s.begin(), s.end());
    } else {
      FAIL() << "generator: unhandled type " << t;
    }
  }
};

std::string wrap(const std::string &fieldType) {
  return std::string(R"({"type": "record","name": "w","namespace": "t",)") +
         R"("fields": [{"name":"f","type":)" + fieldType + "}]}";
}

struct Stats {
  int values = 0;
  int native = 0;
  int goErrors = 0;
};

void expectSame(const metadata::AvroDecoder &dec,
                std::vector<std::uint8_t> data, const std::string &what) {
  auto go = dec.decodeWithGo(data);
  auto both = const_cast<metadata::AvroDecoder &>(dec).decode(data);
  ASSERT_EQ(go.first.http_code, both.first.http_code) << what;
  ASSERT_EQ(go.second.has_value(), both.second.has_value()) << what;
  if (go.second.has_value()) {
    std::string g(go.second->begin(), go.second->end());
    std::string n(both.second->begin(), both.second->end());
    ASSERT_TRUE(g == n) << what << "\n" << firstDiff(g, n);
  }
}

Stats runSchema(const std::string &fieldType, bool expectNative,
                int values = 3000, bool mayFailToRegister = false) {
  Stats st;
  /* AVRO_JSON_TEST_SCALE multiplies the value count for longer soak runs. */
  if (const char *scale = std::getenv("AVRO_JSON_TEST_SCALE")) {
    values *= std::max(1, std::atoi(scale));
  }
  std::string schema = wrap(fieldType);
  metadata::AvroDecoder dec(schema);
  RS_Status reg = dec.register_with_go_layer();
  if (mayFailToRegister && reg.http_code != HTTP_CODE::SUCCESS) {
    std::printf("  %-70.70s rejected by the Go layer at registration\n",
                fieldType.c_str());
    return st;
  }
  EXPECT_EQ(reg.http_code, HTTP_CODE::SUCCESS) << fieldType;
  if (reg.http_code != HTTP_CODE::SUCCESS) return st;
  EXPECT_EQ(dec.hasNativeDecoder(), expectNative) << fieldType;

  simdjson::dom::parser parser;
  simdjson::padded_string padded(fieldType);
  simdjson::dom::element type = parser.parse(padded).value();
  auto native = avrojson::compile(schema);
  Encoder enc(std::hash<std::string>{}(fieldType));

  for (int i = 0; i < values; i++) {
    std::vector<std::uint8_t> data;
    enc.value(type, data);
    st.values++;

    auto go = dec.decodeWithGo(data);
    if (go.first.http_code != HTTP_CODE::SUCCESS) st.goErrors++;
    if (native) {
      std::vector<char> out;
      if (avrojson::transcode(*native, data.data(), data.size(), out)) {
        st.native++;
        /* Whenever the native path answers, it must be the Go answer. */
        EXPECT_EQ(go.first.http_code, HTTP_CODE::SUCCESS)
            << fieldType << " value " << i;
        if (go.second.has_value()) {
          std::string g(go.second->begin(), go.second->end());
          std::string n(out.begin(), out.end());
          EXPECT_TRUE(g == n) << fieldType << " value " << i << "\n"
                              << firstDiff(g, n);
        }
      }
    }
    expectSame(dec, data, fieldType + " value " + std::to_string(i));

    /* Truncated inputs (Go decodes those partially and reports success),
     * and corrupted ones (a corrupted array block count used to make the
     * Go layer panic or run out of memory, killing rdrs2): decode must
     * still equal Go. */
    if (!data.empty()) {
      std::vector<std::uint8_t> cut(data.begin(),
                                    data.begin() + enc.pick(data.size()));
      expectSame(dec, cut, fieldType + " truncated " + std::to_string(i));
      std::vector<std::uint8_t> bad = data;
      for (int k = 0, n = 1 + static_cast<int>(enc.pick(3)); k < n; k++) {
        bad[enc.pick(bad.size())] = static_cast<std::uint8_t>(enc.rng());
      }
      expectSame(dec, bad, fieldType + " corrupted " + std::to_string(i));
    }
    if (::testing::Test::HasFatalFailure()) break;
  }
  dec.unregister_with_go_layer();
  std::printf("  %-70.70s values %5d native %5d go-errors %4d\n",
              fieldType.c_str(), st.values, st.native, st.goErrors);
  return st;
}

}  // namespace

TEST(AvroJson, FeatureStoreBenchSchema) {
  // The benchmarked feature: fsdb002.sample_complex_type_512 'embedding'.
  Stats st = runSchema(R"(["null",{"type":"array","items":["null","long"]}])",
                       true);
  EXPECT_EQ(st.native, st.values);  // all of it takes the native path
}

TEST(AvroJson, Primitives) {
  for (const char *t : {R"("long")", R"("int")", R"("boolean")",
                        R"({"type":"long"})", R"(["null","long"])",
                        R"(["long","null"])", R"(["null","boolean"])"}) {
    Stats st = runSchema(t, true);
    EXPECT_EQ(st.native, st.values) << t;
  }
}

TEST(AvroJson, Floats) {
  if (!avrojson::nativeFloats()) {
    GTEST_SKIP() << "no native float and double on this toolchain";
  }
  for (const char *t : {R"("double")", R"("float")", R"(["null","double"])",
                        R"({"type":"array","items":"float"})",
                        R"({"type":"array","items":["null","double"]})"}) {
    Stats st = runSchema(t, true);
    EXPECT_GT(st.native, st.values / 2) << t;  // all but NaN/Inf
  }
}

TEST(AvroJson, Strings) {
  /* Any bytes: escapes, control characters, UTF-8, invalid UTF-8. */
  for (const char *t : {R"("string")", R"(["null","string"])",
                        R"({"type":"array","items":"string"})"}) {
    Stats st = runSchema(t, true);
    EXPECT_EQ(st.native, st.values) << t;
  }
}

TEST(AvroJson, Bytes) {
  for (const char *t : {R"("bytes")", R"(["null","bytes"])",
                        R"({"type":"array","items":"bytes"})"}) {
    Stats st = runSchema(t, true);
    EXPECT_EQ(st.native, st.values) << t;
  }
}

TEST(AvroJson, LogicalTypes) {
  for (const char *t : {R"({"type":"int","logicalType":"date"})",
                        R"({"type":"int","logicalType":"time-millis"})",
                        R"({"type":"long","logicalType":"time-micros"})",
                        R"({"type":"long","logicalType":"timestamp-millis"})",
                        R"({"type":"long","logicalType":"timestamp-micros"})",
                        R"(["null",{"type":"long","logicalType":"timestamp-micros"}])",
                        R"({"type":"array","items":{"type":"int","logicalType":"date"}})"}) {
    Stats st = runSchema(t, true);
    /* Out-of-range years fail in Go and are declined; the rest is native. */
    EXPECT_EQ(st.native + st.goErrors, st.values) << t;
    EXPECT_GT(st.native, 0) << t;
  }
}

TEST(AvroJson, NestedRecordsAndArrays) {
  if (!avrojson::nativeFloats()) {
    GTEST_SKIP() << "no native float and double on this toolchain";
  }
  runSchema(R"({"type":"record","name":"r1","fields":[
      {"name":"a","type":"int"},
      {"name":"b","type":["null","string"]},
      {"name":"_c","type":{"type":"array","items":{"type":"record","name":"r2",
        "fields":[{"name":"x","type":"double"},{"name":"y","type":"boolean"},
                  {"name":"Z9","type":["null",{"type":"array","items":"long"}]}]}}}]})",
            true);
  runSchema(R"({"type":"array","items":{"type":"array","items":["null","int"]}})",
            true);
  runSchema(R"(["null",{"type":"record","name":"r3","fields":[
      {"name":"k","type":"string"},{"name":"v","type":"float"},
      {"name":"raw","type":["null","bytes"]},
      {"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}]}])",
            true);
}

TEST(AvroJson, UnsupportedSchemasUseGo) {
  for (const char *t : {
           R"({"type":"string","logicalType":"uuid"})",
           R"({"type":"long","logicalType":"local-timestamp-millis"})",
           R"({"type":"long","logicalType":"date"})"}) {
    runSchema(t, false, 500, true);
  }
}


/* ---- Native-only types: map and decimal --------------------------------
 * The Go layer rejects map schemas and returns a decimal as base64 bytes, so
 * it is no reference for these. Expected values are written by hand here,
 * and checked at scale against the Apache Avro library by
 * HopsworksSchemasAgainstApacheAvro. */

std::string transcodeHex(const std::string &fieldType, const std::string &hex,
                         bool *ok = nullptr) {
  metadata::AvroDecoder dec(wrap(fieldType));
  RS_Status reg = dec.register_with_go_layer();
  EXPECT_EQ(reg.http_code, HTTP_CODE::SUCCESS) << fieldType;
  std::vector<std::uint8_t> data;
  for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
    data.push_back(static_cast<std::uint8_t>(
        std::stoi(hex.substr(i, 2), nullptr, 16)));
  }
  auto r = dec.decode(data);
  if (ok != nullptr) *ok = r.first.http_code == HTTP_CODE::SUCCESS;
  if (!r.second.has_value()) return "<error>";
  return std::string(r.second->begin(), r.second->end());
}

TEST(AvroJson, Map) {
  const std::string t = R"(["null",{"type":"map","values":["null","long"]}])";
  // union 1, block of 2: "a" -> 1, "b\"" -> null, end
  EXPECT_EQ(transcodeHex(t, "02" "04" "0261" "0202" "04" "6222" "00" "00"),
            R"({"a":1,"b\"":null})");
  EXPECT_EQ(transcodeHex(t, "02" "00"), "{}");
  EXPECT_EQ(transcodeHex(t, "00"), "null");
  // negative block count with a byte size, then a second block
  EXPECT_EQ(transcodeHex(t, "02" "01" "08" "026b" "0204" "02" "026c" "0206" "00"),
            R"({"k":2,"l":3})");
  // A map nested in a record in an array.
  const std::string nested = R"(["null",{"type":"array","items":["null",
      {"type":"record","name":"S_x","fields":[
        {"name":"m","type":["null",{"type":"map","values":["null","string"]}]}]}]}])";
  EXPECT_EQ(transcodeHex(nested, "02" "02" "02" "02" "02" "0278" "02" "0279" "00" "00"),
            R"([{"m":{"x":"y"}}])");
  // Truncated: an error, never a partial value (there is no Go fallback).
  bool ok = true;
  EXPECT_EQ(transcodeHex(t, "02" "04" "0261" "02", &ok), "<error>");
  EXPECT_FALSE(ok);
}

/* Corrupt values at the int64 limits are declined by the native decoder
 * without signed overflow. Checked on the native decoder alone: for the
 * array of nulls below the Go layer's JSON encoder crashes the process, a
 * schema Hopsworks never generates (its items are ["null", X] unions). */
TEST(AvroJson, Int64Limits) {
  const auto declines = [](const std::string &fieldType,
                           const std::vector<std::uint8_t> &data) {
    auto native = avrojson::compile(wrap(fieldType));
    EXPECT_NE(native, nullptr) << fieldType;
    if (native == nullptr) return false;
    std::vector<char> out;
    return !avrojson::transcode(*native, data.data(), data.size(), out) &&
           out.empty();
  };
  // Zero-byte items: a block of 1, then a block of INT64_MAX. The item
  // limit must hold although 1 + INT64_MAX overflows; before the fix the
  // sum wrapped and the decoder wrote nulls until memory ran out.
  EXPECT_TRUE(declines(R"(["null",{"type":"array","items":"null"}])",
                       {0x02, 0x02, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                        0xff, 0xff, 0x01}));
  // INT64_MIN microseconds: out of range, without overflowing on the way.
  EXPECT_TRUE(declines(
      R"(["null",{"type":"long","logicalType":"timestamp-micros"}])",
      {0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}));
}

/* Items that encode to zero bytes: 4 bytes of block count must not expand
 * to gigabytes of JSON. The value is declined as too large, and the decoder
 * fails it rather than handing it to the Go layer. */
TEST(AvroJson, OutputLimit) {
  const std::string schema = R"(["null",{"type":"array","items":
      {"type":"record","name":"R","fields":[
        {"name":"a","type":"null"},{"name":"b","type":"null"},
        {"name":"c","type":"null"},{"name":"d","type":"null"}]}}])";
  // union 1, a block of 2^23 records (zigzag 2^24), end
  const std::vector<std::uint8_t> data = {0x02, 0x80, 0x80, 0x80, 0x08, 0x00};
  auto native = avrojson::compile(wrap(schema));
  ASSERT_NE(native, nullptr);
  std::vector<char> out;
  bool tooLarge = false;
  EXPECT_FALSE(avrojson::transcode(*native, data.data(), data.size(), out,
                                   &tooLarge));
  EXPECT_TRUE(tooLarge);
  EXPECT_TRUE(out.empty());
  EXPECT_LT(out.capacity(), std::size_t{8} << 20);

  bool ok = true;
  EXPECT_EQ(transcodeHex(schema, "02" "80808008" "00", &ok), "<error>");
  EXPECT_FALSE(ok);

  // A small block of the same records is fine.
  EXPECT_EQ(transcodeHex(schema, "02" "02" "00"),
            R"([{"a":null,"b":null,"c":null,"d":null}])");
}

TEST(AvroJson, Decimal) {
  auto dec = [](int precision, int scale) {
    return R"(["null",{"type":"bytes","logicalType":"decimal","precision":)" +
           std::to_string(precision) + R"(,"scale":)" + std::to_string(scale) +
           "}]";
  };
  // union 1, length, big-endian two's complement unscaled value
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "04" "04d2"), "12.34");     // 1234
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "04" "fb2e"), "-12.34");    // -1234
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "02" "00"), "0.00");
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "02" "05"), "0.05");
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "02" "fb"), "-0.05");
  EXPECT_EQ(transcodeHex(dec(6, 0), "02" "02" "ff"), "-1");
  EXPECT_EQ(transcodeHex(dec(6, 6), "02" "02" "7f"), "0.000127");
  EXPECT_EQ(transcodeHex(dec(5, 0), "02" "06" "000000"), "0");  // leading zeros
  EXPECT_EQ(transcodeHex(dec(6, 2), "00"), "null");
  // decimal(38,0) extremes: +-(10^38 - 1), 16 bytes
  EXPECT_EQ(transcodeHex(dec(38, 0), "02" "20" "4b3b4ca85a86c47a098a223fffffffff"),
            "99999999999999999999999999999999999999");
  EXPECT_EQ(transcodeHex(dec(38, 10), "02" "20" "b4c4b357a5793b85f675ddc000000001"),
            "-9999999999999999999999999999.9999999999");
  // The most negative 16-byte value, -2^127.
  EXPECT_EQ(transcodeHex(dec(39, 0), "02" "20" "80000000000000000000000000000000"),
            "-170141183460469231731687303715884105728");
  // Wider than 128 bits (not from Hive, but valid Avro): 2^128 and -2^128.
  EXPECT_EQ(transcodeHex(dec(40, 3), "02" "22" "0100000000000000000000000000000000"),
            "340282366920938463463374607431768211.456");
  EXPECT_EQ(transcodeHex(dec(40, 3), "02" "22" "ff00000000000000000000000000000000"),
            "-340282366920938463463374607431768211.456");
  EXPECT_EQ(transcodeHex(dec(40, 0), "02" "22" "0000000000000000000000000000000000"),
            "0");
  // An empty value is invalid (Java's BigInteger rejects it).
  bool ok = true;
  EXPECT_EQ(transcodeHex(dec(6, 2), "02" "00", &ok), "<error>");
  EXPECT_FALSE(ok);
}

/* Cases made by test/avro_json_hopsworks_cases.py: every schema shape
 * Hopsworks builds for a complex feature (every primitive in array, map and
 * struct, then random nestings), values encoded by the Apache Avro library,
 * the expected JSON written from the Python values. The checked-in file is
 * test/avro_json_hopsworks_cases.jsonl (MTR passes its path in
 * AVRO_JSON_HOPSWORKS_CASES); point the variable at a bigger generated file
 * for a longer run. For each value:
 *   - decode() must return the expected JSON;
 *   - for a schema the Go layer supports (no map, no decimal), so must the
 *     Go layer, and so must decode() when the native decoder fails;
 *   - otherwise decode() must fail cleanly when the native decoder fails;
 *   - every strict prefix (malformed) must be rejected by the native path. */
TEST(AvroJson, HopsworksSchemasAgainstApacheAvro) {
  if (!avrojson::nativeFloats()) {
    GTEST_SKIP() << "no native float and double on this toolchain";
  }
  const char *fn = std::getenv("AVRO_JSON_HOPSWORKS_CASES");
  const std::string path =
      fn != nullptr ? fn
                    : std::string(AVRO_JSON_TEST_DIR) +
                          "/avro_json_hopsworks_cases.jsonl";
  std::ifstream in(path);
  ASSERT_TRUE(in.good()) << "cannot read " << path;
  simdjson::dom::parser parser;
  std::unordered_map<std::string, std::unique_ptr<metadata::AvroDecoder>> decs;
  std::string line;
  int cases = 0;
  int schemas = 0;
  int goSchemas = 0;
  int truncations = 0;
  while (std::getline(in, line)) {
    if (line.empty()) continue;
    simdjson::dom::element c = parser.parse(line).value();
    std::string_view sv = c["schema"];
    std::string_view hex = c["hex"];
    std::string_view ev = c["expected"];
    const std::string schema(sv);
    const std::string expected = asThisArchWrites(std::string(ev));
    auto &dec = decs[schema];
    if (dec == nullptr) {
      dec = std::make_unique<metadata::AvroDecoder>(schema);
      ASSERT_EQ(dec->register_with_go_layer().http_code, HTTP_CODE::SUCCESS)
          << schema;
      ASSERT_TRUE(dec->hasNativeDecoder()) << schema;
      schemas++;
    }
    std::vector<std::uint8_t> data;
    for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
      data.push_back(static_cast<std::uint8_t>(
          std::stoi(std::string(hex.substr(i, 2)), nullptr, 16)));
    }
    auto r = dec->decode(data);
    ASSERT_EQ(r.first.http_code, HTTP_CODE::SUCCESS) << schema << "\n" << hex;
    std::string got(r.second->begin(), r.second->end());
    ASSERT_TRUE(got == expected) << schema << "\n" << hex << "\n"
                                 << firstDiff(expected, got);
    cases++;

    auto native = avrojson::compile(schema);
    const bool goSupported = avrojson::sameAsGo(*native);
    if (goSupported) {
      auto go = dec->decodeWithGo(data);
      ASSERT_EQ(go.first.http_code, HTTP_CODE::SUCCESS) << schema;
      std::string g(go.second->begin(), go.second->end());
      ASSERT_TRUE(g == expected) << "Go layer: " << schema << "\n"
                                 << firstDiff(expected, g);
      goSchemas++;
    }
    metadata::AvroDecoder::failNativeDecodeForTests(true);
    auto fb = dec->decode(data);
    metadata::AvroDecoder::failNativeDecodeForTests(false);
    if (goSupported) {
      ASSERT_EQ(fb.first.http_code, HTTP_CODE::SUCCESS) << schema;
      std::string g(fb.second->begin(), fb.second->end());
      ASSERT_TRUE(g == expected) << "fallback: " << schema << "\n"
                                 << firstDiff(expected, g);
    } else {
      ASSERT_EQ(fb.first.http_code, HTTP_CODE::SERVER_ERROR) << schema;
      ASSERT_FALSE(fb.second.has_value()) << schema;
    }

    /* Every strict prefix is malformed: the native path must reject it. */
    for (std::size_t len = 0; len < data.size(); len++) {
      std::vector<char> out;
      ASSERT_FALSE(avrojson::transcode(*native, data.data(), len, out))
          << schema << "\n" << hex << " prefix " << len;
      ASSERT_TRUE(out.empty());
      truncations++;
    }
  }
  std::printf("  %d values over %d Hopsworks schemas (%d values also through "
              "the Go layer), %d truncations\n",
              cases, schemas, goSchemas, truncations);
  EXPECT_GT(cases, 0);
  EXPECT_GT(goSchemas, 0);
  for (auto &d : decs) d.second->unregister_with_go_layer();
}

/* ---- Fallback to the Go layer --------------------------------------------
 * The native decoder must never be the reason a request fails: when it
 * declines a value (or, here, is made to fail on every value), the Go layer
 * decodes it, to the same bytes. */

TEST(AvroJson, FallbackToGoWhenNativeFails) {
  if (!avrojson::nativeFloats()) {
    GTEST_SKIP() << "no native float and double on this toolchain";
  }
  for (const char *t : {
           R"(["null",{"type":"array","items":["null","long"]}])",
           R"(["null",{"type":"record","name":"S_f","fields":[
               {"name":"a","type":["null","int"]},
               {"name":"b","type":["null",{"type":"array","items":["null","double"]}]},
               {"name":"c","type":["null","string"]},
               {"name":"d","type":["null","bytes"]},
               {"name":"e","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
               {"name":"g","type":["null",{"type":"int","logicalType":"date"}]},
               {"name":"h","type":["null","boolean"]},
               {"name":"i","type":["null","float"]}]}])"}) {
    std::string schema = wrap(t);
    metadata::AvroDecoder dec(schema);
    ASSERT_EQ(dec.register_with_go_layer().http_code, HTTP_CODE::SUCCESS) << t;
    ASSERT_TRUE(dec.hasNativeDecoder()) << t;
    simdjson::dom::parser parser;
    simdjson::padded_string padded{std::string(t)};
    simdjson::dom::element type = parser.parse(padded).value();
    Encoder enc(42);
    int fellBack = 0;
    for (int i = 0; i < 2000; i++) {
      std::vector<std::uint8_t> data;
      enc.value(type, data);
      auto native = dec.decode(data);
      metadata::AvroDecoder::failNativeDecodeForTests(true);
      auto fallback = dec.decode(data);
      metadata::AvroDecoder::failNativeDecodeForTests(false);
      ASSERT_EQ(native.first.http_code, fallback.first.http_code) << t;
      ASSERT_EQ(native.second.has_value(), fallback.second.has_value()) << t;
      if (native.second.has_value()) {
        std::string a(native.second->begin(), native.second->end());
        std::string b(fallback.second->begin(), fallback.second->end());
        ASSERT_TRUE(a == b) << t << "\n" << firstDiff(a, b);
        fellBack++;
      }
    }
    EXPECT_GT(fellBack, 1000) << t;
    dec.unregister_with_go_layer();
  }
}

TEST(AvroJson, NativeOnlySchemasFailCleanlyWhenNativeFails) {
  /* No Go fallback for map and decimal: an error for the feature, never a
   * crash or a wrong value. */
  const std::string map = R"(["null",{"type":"map","values":["null","long"]}])";
  const std::string decimal =
      R"(["null",{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}])";
  bool ok = false;
  EXPECT_EQ(transcodeHex(map, "02" "02" "0261" "0202" "00", &ok), R"({"a":1})");
  EXPECT_TRUE(ok);
  EXPECT_EQ(transcodeHex(decimal, "02" "04" "04d2", &ok), "12.34");
  EXPECT_TRUE(ok);
  metadata::AvroDecoder::failNativeDecodeForTests(true);
  EXPECT_EQ(transcodeHex(map, "02" "02" "0261" "0202" "00", &ok), "<error>");
  EXPECT_FALSE(ok);
  EXPECT_EQ(transcodeHex(decimal, "02" "04" "04d2", &ok), "<error>");
  EXPECT_FALSE(ok);
  metadata::AvroDecoder::failNativeDecodeForTests(false);
}

TEST(AvroJson, NativeDecoderDisabled) {
  /* FeatureStore.NativeAvroDecoder=false: only the Go layer, exactly as
   * before the native decoder existed. */
  metadata::AvroDecoder::setNativeDecoderEnabled(false);
  {
    const char *t = R"(["null",{"type":"array","items":["null","long"]}])";
    metadata::AvroDecoder dec(wrap(t));
    ASSERT_EQ(dec.register_with_go_layer().http_code, HTTP_CODE::SUCCESS);
    EXPECT_FALSE(dec.hasNativeDecoder());
    std::vector<std::uint8_t> data = {0x02, 0x04, 0x02, 0x02, 0x00, 0x00};
    auto r = dec.decode(data);
    ASSERT_EQ(r.first.http_code, HTTP_CODE::SUCCESS);
    EXPECT_EQ(std::string(r.second->begin(), r.second->end()), "[1,null]");
    dec.unregister_with_go_layer();

    /* The Go layer rejects map schemas: registration fails, as it did. */
    metadata::AvroDecoder mapDec(
        wrap(R"(["null",{"type":"map","values":["null","long"]}])"));
    EXPECT_EQ(mapDec.register_with_go_layer().http_code,
              HTTP_CODE::SERVER_ERROR);
    EXPECT_FALSE(mapDec.hasNativeDecoder());
  }
  metadata::AvroDecoder::setNativeDecoderEnabled(true);
}

TEST(AvroJson, GoLayerRegistersWhileOthersDecode) {
  /* The metadata cache registers and unregisters schemas while request
   * threads decode with the Go layer. With an unsynchronized Go map this
   * aborted rdrs2 ("concurrent map read and map write"). */
  const std::string schema =
      wrap(R"(["null",{"type":"array","items":["null","long"]}])");
  metadata::AvroDecoder dec(schema);
  ASSERT_EQ(dec.register_with_go_layer().http_code, HTTP_CODE::SUCCESS);
  const std::vector<std::uint8_t> data = {0x02, 0x04, 0x02, 0x02, 0x00, 0x00};
  std::atomic<bool> stop{false};
  std::atomic<int> wrong{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; t++) {
    threads.emplace_back([&] {
      while (!stop.load()) {
        auto r = dec.decodeWithGo(data);
        if (r.first.http_code != HTTP_CODE::SUCCESS ||
            std::string(r.second->begin(), r.second->end()) != "[1,null]") {
          wrong++;
        }
      }
    });
  }
  for (int t = 0; t < 2; t++) {
    threads.emplace_back([&] {
      for (int i = 0; i < 20000; i++) {
        metadata::AvroDecoder other(schema);
        if (other.register_with_go_layer().http_code != HTTP_CODE::SUCCESS) {
          wrong++;
        }
        other.unregister_with_go_layer();
      }
    });
  }
  for (std::size_t t = 4; t < threads.size(); t++) threads[t].join();
  stop = true;
  for (int t = 0; t < 4; t++) threads[t].join();
  EXPECT_EQ(wrong.load(), 0);
  dec.unregister_with_go_layer();
}
