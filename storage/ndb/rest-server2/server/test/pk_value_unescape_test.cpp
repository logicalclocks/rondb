/*
 * Copyright (C) 2026 Hopsworks AB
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
 * RONDB-1171: a primary-key value arrives as raw JSON text, and its JSON
 * escapes are decoded before the key goes to NDB. A \uXXXX escape must
 * become the UTF-8 encoding of its code point, the same bytes as the raw
 * UTF-8 key, and a malformed escape must be rejected with 400. The tests
 * go through Unquote() and create_native_request(), the entry points every
 * pk-read endpoint uses. Cluster-free.
 */

#include <gtest/gtest.h>

#include <NdbMutex.h>

#include <string>
#include <vector>

#include "buffer_sizes.hpp"
#include "db_operations/pk/pkr_request.hpp"
#include "encoding.hpp"
#include "encoding_helper.hpp"
#include "pk_data_structs.hpp"
#include "rdrs_const.h"
#include "rdrs_dal.h"

/* Owned by main.cc in the server binary; test binaries provide their own
 * (same pattern as error_handling_test.cpp). */
NdbMutex *globalConfigsMutex = nullptr;

namespace {

constexpr Uint32 kBadRequest = 400;

/* Unquote() applied to a JSON string token, quotes included. */
std::string unquoted(const std::string &json, Uint32 *http_code) {
  std::vector<char> value(json.begin(), json.end());
  *http_code = Unquote(value).http_code;
  return std::string(value.begin(), value.end());
}

std::string unquoted_ok(const std::string &json) {
  Uint32 http_code = 0;
  std::string out = unquoted(json, &http_code);
  EXPECT_EQ(http_code, SUCCESS) << json;
  return out;
}

}  // namespace

TEST(PkValueUnescapeTest, EscapesDecodeToUtf8) {
  struct Case {
    const char *json;
    std::string bytes;
  };
  const Case cases[] = {
    {"\"k1\\u00e9\"", "k1\xC3\xA9"},               // the reported key
    {"\"k1\\u00E9\"", "k1\xC3\xA9"},               // upper-case hex
    {"\"a\\u4e2d\"", "a\xE4\xB8\xAD"},             // was 'a-' before
    {"\"\\ud83d\\ude00\"", "\xF0\x9F\x98\x80"},    // surrogate pair
    {"\"\\u0041\"", "A"},
    {"\"\\u007f\"", "\x7F"},                       // last 1-byte form
    {"\"\\u0080\"", "\xC2\x80"},                   // first 2-byte form
    {"\"\\u07ff\"", "\xDF\xBF"},
    {"\"\\u0800\"", "\xE0\xA0\x80"},               // first 3-byte form
    {"\"\\ud7ff\"", "\xED\x9F\xBF"},               // below the surrogates
    {"\"\\ue000\"", "\xEE\x80\x80"},               // above the surrogates
    {"\"\\uffff\"", "\xEF\xBF\xBF"},
    {"\"\\udbff\\udfff\"", "\xF4\x8F\xBF\xBF"},    // U+10FFFF
    {"\"\xC3\xA9\\u00e9\"", "\xC3\xA9\xC3\xA9"},  // raw UTF-8 and an escape
    {"\"\\\"\\\\\\/\\b\\f\\n\\r\\t\"", "\"\\/\b\f\n\r\t"},
  };
  for (const Case &c : cases) {
    EXPECT_EQ(unquoted_ok(c.json), c.bytes) << c.json;
  }
}

TEST(PkValueUnescapeTest, EscapedKeyEqualsRawKey) {
  EXPECT_EQ(
      unquoted_ok("\"\\u8fd9\\u662f\\u4e00\\u4e2a\\u6d4b\\u9a8c\""),
      unquoted_ok("\"这是一个测验\""));
}

TEST(PkValueUnescapeTest, MalformedEscapesAreRejected) {
  const char *cases[] = {
    "\"\\u00zz\"",          // non-hex digits
    "\"\\u12\"",            // short escape
    "\"\\ud800\"",          // lone high surrogate
    "\"x\\ud800\"",         // high surrogate at the end
    "\"\\udc00\"",          // lone low surrogate
    "\"\\ude00\\ud83d\"",   // reversed pair
    "\"\\ud800\\u0041\"",   // high surrogate, then not a low one
  };
  for (const char *json : cases) {
    Uint32 http_code = 0;
    unquoted(json, &http_code);
    EXPECT_EQ(http_code, kBadRequest) << json;
  }
}

namespace {

PKReadParams key_read(const std::string &json_value) {
  PKReadParams params;
  params.path.db = "db";
  params.path.table = "t";
  PKReadFilter filter;
  filter.column = "k";
  filter.value.assign(json_value.begin(), json_value.end());
  params.filters.push_back(filter);
  return params;
}

}  // namespace

TEST(PkValueUnescapeTest, NativeRequestCarriesDecodedKey) {
  PKReadParams params = key_read("\"k1\\u00e9\"");
  std::vector<Uint32> storage(MIN_REQ_BUFFER / ADDRESS_SIZE + 1);
  RS_Buffer buffer{reinterpret_cast<char *>(storage.data()), MIN_REQ_BUFFER};
  Uint32 consumed = 0;
  const RS_Status status = create_native_request(params, buffer, consumed);
  ASSERT_EQ(status.http_code, SUCCESS) << status.message;

  PKRRequest request(&buffer);
  EXPECT_EQ(std::string(request.PKValueCStr(0), request.PKValueLen(0)),
            "k1\xC3\xA9");
}

TEST(PkValueUnescapeTest, NativeRequestRejectsMalformedEscape) {
  PKReadParams params = key_read("\"k\\u00zz\"");
  std::vector<Uint32> storage(MIN_REQ_BUFFER / ADDRESS_SIZE + 1);
  RS_Buffer buffer{reinterpret_cast<char *>(storage.data()), MIN_REQ_BUFFER};
  Uint32 consumed = 0;
  const RS_Status status = create_native_request(params, buffer, consumed);
  EXPECT_EQ(status.http_code, kBadRequest) << status.message;
}
