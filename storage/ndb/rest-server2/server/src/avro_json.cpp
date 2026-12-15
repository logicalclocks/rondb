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

#include "avro_json.hpp"

#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <libbase64.h>
#include <simdjson.h>

namespace avrojson {

enum class Kind : std::uint8_t {
  Null,
  Boolean,
  Int,
  Long,
  Float,
  Double,
  String,
  Bytes,
  Date,             // int days       -> time.Time  -> RFC3339 string
  TimestampMillis,  // long ms        -> time.Time  -> RFC3339 string
  TimestampMicros,  // long us        -> time.Time  -> RFC3339 string
  TimeMillis,       // int ms         -> time.Duration -> nanoseconds
  TimeMicros,       // long us        -> time.Duration -> nanoseconds
  Decimal,          // bytes, unscaled two's complement -> JSON number
  Array,
  Map,              // string keys -> JSON object
  Record,
  NullableUnion
};

struct Node {
  Kind kind = Kind::Null;
  /* NullableUnion: branch index (0 or 1) of the null branch. */
  std::uint8_t nullIndex = 0;
  /* Decimal: digits after the decimal point. */
  std::int32_t scale = 0;
  /* Array: items. Map: values. Record: fields in schema order.
   * NullableUnion: the non-null branch. */
  std::vector<Node> children;
  /* Record: pre-rendered "\"name\":" per field. */
  std::vector<std::string> keys;
};

/* Go's float formatting needs std::to_chars for floating point, which
 * libstdc++ has from GCC 11; GCC 10 builds leave float and double to the
 * Go layer (compile() declines schemas with them). */
#if defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L
#define AVRO_JSON_NATIVE_FLOAT 1
#else
#define AVRO_JSON_NATIVE_FLOAT 0
#endif

namespace {

constexpr int kMaxDepth = 32;
/* Above this many array or map items in one value, decline (the Go layer,
 * where it is the fallback, has its own MaxSliceAllocSize check). */
constexpr std::int64_t kMaxArrayItems = 1 << 24;
/* The JSON of one value may be at most this many bytes plus
 * kOutputBytesPerInputByte per byte of Avro. Every legitimate encoding
 * expands far less (a null union branch: 1 byte to "null,"), but items that
 * encode to zero bytes (null, a record of nulls) do not: a few bytes of
 * block counts would otherwise expand to gigabytes. */
constexpr std::size_t kMinOutputBytes = 1 << 20;
constexpr std::size_t kOutputBytesPerInputByte = 64;
/* Hive decimals have at most 38 digits (16 bytes); this only bounds the
 * quadratic digit conversion of a malformed or non-Hive value. */
constexpr std::int64_t kMaxDecimalBytes = 256;

bool primitive(std::string_view name, Node &out) {
  if (name == "null") out.kind = Kind::Null;
  else if (name == "boolean") out.kind = Kind::Boolean;
  else if (name == "int") out.kind = Kind::Int;
  else if (name == "long") out.kind = Kind::Long;
  else if (AVRO_JSON_NATIVE_FLOAT && name == "float") out.kind = Kind::Float;
  else if (AVRO_JSON_NATIVE_FLOAT && name == "double") out.kind = Kind::Double;
  else if (name == "string") out.kind = Kind::String;
  else if (name == "bytes") out.kind = Kind::Bytes;
  else return false;  // named-type references, "enum", "fixed", ...
  return true;
}

/* Avro names are [A-Za-z_][A-Za-z0-9_]*, which need no JSON escaping. */
bool plainName(std::string_view s) {
  if (s.empty()) return false;
  for (char c : s) {
    bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '_';
    if (!ok) return false;
  }
  return !(s[0] >= '0' && s[0] <= '9');
}

bool isNullType(const simdjson::dom::element &e) {
  std::string_view s;
  if (e.get(s) == simdjson::SUCCESS) return s == "null";
  simdjson::dom::object o;
  if (e.get(o) != simdjson::SUCCESS) return false;
  if (o["logicalType"].error() == simdjson::SUCCESS) return false;
  std::string_view t;
  return o["type"].get(t) == simdjson::SUCCESS && t == "null";
}

bool build(const simdjson::dom::element &e, Node &out, int depth) {
  if (depth > kMaxDepth) return false;

  std::string_view name;
  if (e.get(name) == simdjson::SUCCESS) return primitive(name, out);

  simdjson::dom::array arr;
  if (e.get(arr) == simdjson::SUCCESS) {
    /* The Go layer accepts only two-branch unions; reproduce only the
     * nullable ones. */
    if (arr.size() != 2) return false;
    int nulls = 0;
    int nullIndex = -1;
    int i = 0;
    for (simdjson::dom::element b : arr) {
      if (isNullType(b)) {
        nulls++;
        nullIndex = i;
      }
      i++;
    }
    if (nulls != 1) return false;
    out.kind = Kind::NullableUnion;
    out.nullIndex = static_cast<std::uint8_t>(nullIndex);
    out.children.resize(1);
    return build(arr.at(1 - nullIndex).value(), out.children[0], depth + 1);
  }

  simdjson::dom::object obj;
  if (e.get(obj) != simdjson::SUCCESS) return false;
  std::string_view logical;
  if (obj["logicalType"].get(logical) == simdjson::SUCCESS) {
    /* The logical types the Go layer maps to time.Time / time.Duration,
     * and decimal; any other (uuid, local-timestamp-*, ...) stays in Go. */
    std::string_view base;
    if (obj["type"].get(base) != simdjson::SUCCESS) return false;
    if (base == "bytes" && logical == "decimal") {
      /* Hopsworks writes decimal(p,s) as bytes. Go decodes it as plain
       * bytes (base64 of the unscaled value), so this is native-only. */
      std::int64_t precision = 0;
      std::int64_t scale = 0;
      if (obj["precision"].get(precision) != simdjson::SUCCESS) return false;
      simdjson::error_code se = obj["scale"].get(scale);
      if (se == simdjson::NO_SUCH_FIELD) scale = 0;
      else if (se != simdjson::SUCCESS) return false;
      /* Avro requires 0 <= scale <= precision. The precision bound only
       * rejects nonsense; values are bounded by kMaxDecimalBytes. */
      if (precision < 1 || scale < 0 || scale > precision ||
          precision > kMaxDecimalBytes * 3) {
        return false;
      }
      out.kind = Kind::Decimal;
      out.scale = static_cast<std::int32_t>(scale);
      return true;
    }
    if (base == "int" && logical == "date") out.kind = Kind::Date;
    else if (base == "int" && logical == "time-millis")
      out.kind = Kind::TimeMillis;
    else if (base == "long" && logical == "timestamp-millis")
      out.kind = Kind::TimestampMillis;
    else if (base == "long" && logical == "timestamp-micros")
      out.kind = Kind::TimestampMicros;
    else if (base == "long" && logical == "time-micros")
      out.kind = Kind::TimeMicros;
    else return false;
    return true;
  }
  if (obj["logicalType"].error() != simdjson::NO_SUCH_FIELD) return false;
  simdjson::dom::element typeElem;
  if (obj["type"].get(typeElem) != simdjson::SUCCESS) return false;

  std::string_view type;
  if (typeElem.get(type) != simdjson::SUCCESS) {
    /* {"type": <nested schema>} */
    return build(typeElem, out, depth + 1);
  }
  if (type == "array") {
    simdjson::dom::element items;
    if (obj["items"].get(items) != simdjson::SUCCESS) return false;
    out.kind = Kind::Array;
    out.children.resize(1);
    return build(items, out.children[0], depth + 1);
  }
  if (type == "map") {  // Avro map keys are always strings
    simdjson::dom::element values;
    if (obj["values"].get(values) != simdjson::SUCCESS) return false;
    out.kind = Kind::Map;
    out.children.resize(1);
    return build(values, out.children[0], depth + 1);
  }
  if (type == "record") {
    simdjson::dom::array fields;
    if (obj["fields"].get(fields) != simdjson::SUCCESS) return false;
    out.kind = Kind::Record;
    for (simdjson::dom::element f : fields) {
      std::string_view fname;
      simdjson::dom::element ftype;
      if (f["name"].get(fname) != simdjson::SUCCESS || !plainName(fname) ||
          f["type"].get(ftype) != simdjson::SUCCESS) {
        return false;
      }
      out.keys.push_back("\"" + std::string(fname) + "\":");
      out.children.emplace_back();
      if (!build(ftype, out.children.back(), depth + 1)) return false;
    }
    return true;
  }
  return primitive(type, out);  // {"type": "long"} etc.; enum, fixed fail
}

struct Cursor {
  const std::uint8_t *p;
  const std::uint8_t *end;
  std::size_t outLimit;    // most bytes out may hold
  bool tooLarge = false;   // declined for exceeding outLimit
};

/* After each array or map item: the containers are the only way a value's
 * JSON grows beyond a bound set by its schema and its bytes. */
inline bool withinOutputLimit(Cursor &c, const std::vector<char> &out) {
  if (out.size() <= c.outLimit) return true;
  c.tooLarge = true;
  return false;
}

/* Zigzag varint as hamba's ReadLong, declining the over-long encodings whose
 * high bits it silently drops. */
inline bool readLong(Cursor &c, std::int64_t &v) {
  std::uint64_t u = 0;
  for (int i = 0; i < 10; i++) {
    if (c.p == c.end) return false;
    std::uint8_t b = *c.p++;
    if (i == 9 && b > 1) return false;
    u |= static_cast<std::uint64_t>(b & 0x7f) << (7 * i);
    if ((b & 0x80) == 0) {
      v = static_cast<std::int64_t>((u >> 1) ^ (~(u & 1) + 1));
      return true;
    }
  }
  return false;
}

inline bool readInt(Cursor &c, std::int32_t &v) {
  std::uint32_t u = 0;
  for (int i = 0; i < 5; i++) {
    if (c.p == c.end) return false;
    std::uint8_t b = *c.p++;
    if (i == 4 && b > 0x0f) return false;
    u |= static_cast<std::uint32_t>(b & 0x7f) << (7 * i);
    if ((b & 0x80) == 0) {
      v = static_cast<std::int32_t>((u >> 1) ^ (~(u & 1) + 1));
      return true;
    }
  }
  return false;
}

inline void put(std::vector<char> &out, const char *s, std::size_t n) {
  out.insert(out.end(), s, s + n);
}

template <typename I>
inline void putInt(std::vector<char> &out, I v) {
  char buf[24];
  auto r = std::to_chars(buf, buf + sizeof(buf), v);
  put(out, buf, r.ptr - buf);
}

/* Go encoding/json float formatting (which sonic reproduces): the shortest
 * round-trip digits for the value's own width, in 'f' notation unless
 * |x| < 1e-6 or |x| >= 1e21, with "e-07" shortened to "e-7".
 *
 * The digits always come from to_chars(scientific): to_chars(fixed) prints
 * the exact binary value of a large number (13831148930805606400) where Go
 * pads the shortest digits with zeros (13831148930805606000). */
template <typename F>
inline bool putFloat(std::vector<char> &out, F f) {
#if !AVRO_JSON_NATIVE_FLOAT
  (void)out;
  (void)f;
  return false;  // not reached: compile() declines float schemas
#else
  if (!std::isfinite(f)) return false;  // Go/sonic reject NaN and Inf
#if defined(__aarch64__)
  /* sonic's arm64 encoder writes negative zero as 0 (amd64 and
   * encoding/json write -0; still so in sonic 1.16.0). Match the Go layer
   * on each architecture, so an answer does not depend on which path
   * decoded it, and arm64 keeps the output it had before this decoder. */
  if (f == 0) {
    out.push_back('0');
    return true;
  }
#endif
  F a = std::fabs(f);
  bool sci = a != 0 && (a < F(1e-6) || a >= F(1e21));
  char buf[64];
  auto r = std::to_chars(buf, buf + sizeof(buf), f,
                         std::chars_format::scientific);
  std::size_t n = r.ptr - buf;
  if (sci) {
    if (n >= 4 && buf[n - 4] == 'e' && buf[n - 3] == '-' &&
        buf[n - 2] == '0') {
      buf[n - 2] = buf[n - 1];
      n--;
    }
    put(out, buf, n);
    return true;
  }
  /* buf is [-]d[.ddd]e(+|-)xx: collect the digits and the exponent. */
  const char *p = buf;
  const char *end = buf + n;
  if (*p == '-') out.push_back(*p++);
  char digits[32];
  int nd = 0;
  for (; p < end && *p != 'e'; p++) {
    if (*p != '.') digits[nd++] = *p;
  }
  int exp = 0;
  std::from_chars(p + 1 + (p[1] == '+' ? 1 : 0), end, exp);
  /* value = 0.d1d2...dn * 10^(exp+1) */
  int dp = exp + 1;
  if (dp <= 0) {
    put(out, "0.", 2);
    out.insert(out.end(), static_cast<std::size_t>(-dp), '0');
    put(out, digits, nd);
  } else if (dp >= nd) {
    put(out, digits, nd);
    out.insert(out.end(), static_cast<std::size_t>(dp - nd), '0');
  } else {
    put(out, digits, dp);
    out.push_back('.');
    put(out, digits + dp, nd - dp);
  }
  return true;
#endif
}

/* A JSON string the way sonic's default config writes it (native/parsing.h
 * _SingleQuoteTab): control bytes as \u00XX except \t \n \r, then \" and
 * \\; every other byte, including invalid UTF-8 and U+2028/2029, raw (no
 * HTML escaping, no UTF-8 validation). */
inline void putString(std::vector<char> &out, const std::uint8_t *s,
                      std::size_t n) {
  static const char hex[] = "0123456789abcdef";
  out.push_back('"');
  std::size_t run = 0;  // start of the pending unescaped run
  for (std::size_t i = 0; i < n; i++) {
    const std::uint8_t c = s[i];
    if (c >= 0x20 && c != '"' && c != '\\') continue;
    put(out, reinterpret_cast<const char *>(s + run), i - run);
    run = i + 1;
    switch (c) {
      case '"': put(out, "\\\"", 2); break;
      case '\\': put(out, "\\\\", 2); break;
      case '\t': put(out, "\\t", 2); break;
      case '\n': put(out, "\\n", 2); break;
      case '\r': put(out, "\\r", 2); break;
      default: {
        char u[6] = {'\\', 'u', '0', '0', hex[c >> 4], hex[c & 0xf]};
        put(out, u, 6);
      }
    }
  }
  put(out, reinterpret_cast<const char *>(s + run), n - run);
  out.push_back('"');
}

inline std::int64_t floorDiv(std::int64_t a, std::int64_t b) {
  std::int64_t q = a / b;
  return (a % b != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
}

/* Days since 1970-01-01 to a proleptic Gregorian date (H. Hinnant's
 * civil_from_days), as Go's time package computes it. */
inline void civilFromDays(std::int64_t z, std::int64_t &y, unsigned &m,
                          unsigned &d) {
  z += 719468;
  const std::int64_t era = floorDiv(z, 146097);
  const unsigned doe = static_cast<unsigned>(z - era * 146097);
  const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  y = static_cast<std::int64_t>(yoe) + era * 400;
  const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const unsigned mp = (5 * doy + 2) / 153;
  d = doy - (153 * mp + 2) / 5 + 1;
  m = mp < 10 ? mp + 3 : mp - 9;
  if (m <= 2) y++;
}

/* time.Time(UTC).MarshalJSON: "YYYY-MM-DDTHH:MM:SS[.fraction]Z", RFC3339Nano
 * with trailing fraction zeros dropped. Go fails for years outside
 * [0,9999]: decline those so the Go layer reports its error. */
inline bool putTime(std::vector<char> &out, std::int64_t sec,
                    std::int64_t nanos) {
  const std::int64_t days = floorDiv(sec, 86400);
  const std::int64_t sod = sec - days * 86400;
  std::int64_t y;
  unsigned mo, d;
  civilFromDays(days, y, mo, d);
  if (y < 0 || y > 9999) return false;
  /* gcc's -Wformat-truncation sizes an int and five unsigned conversions
   * at 68 bytes, 61 when it knows the year has four digits. */
  char buf[72];
  int n = std::snprintf(buf, sizeof(buf), "\"%04d-%02u-%02uT%02u:%02u:%02u",
                        static_cast<int>(y), mo, d,
                        static_cast<unsigned>(sod / 3600),
                        static_cast<unsigned>(sod / 60 % 60),
                        static_cast<unsigned>(sod % 60));
  put(out, buf, n);
  if (nanos != 0) {
    char frac[10];
    std::snprintf(frac, sizeof(frac), "%09d", static_cast<int>(nanos));
    int len = 9;
    while (frac[len - 1] == '0') len--;
    out.push_back('.');
    put(out, frac, len);
  }
  put(out, "Z\"", 2);
  return true;
}

/* A timestamp of `units` per second: hamba's time.Unix(v/u, v%u*scale)
 * normalizes to floor division. No sec * unitsPerSec: near INT64_MIN that
 * overflows before putTime rejects the year. */
inline bool putTimestamp(std::vector<char> &out, std::int64_t v,
                         std::int64_t unitsPerSec) {
  std::int64_t sec = v / unitsPerSec;
  std::int64_t rem = v % unitsPerSec;
  if (rem < 0) {
    rem += unitsPerSec;
    sec--;
  }
  return putTime(out, sec, rem * (1000000000 / unitsPerSec));
}

bool bigDigits(const std::uint8_t *b, std::size_t n, bool negative,
               std::string &digits);

/* An Avro decimal: the unscaled value as big-endian two's complement,
 * written the way rdrs2 writes a DECIMAL column (decimal_bin2str): an
 * unquoted number with exactly `scale` fraction digits, "-" only when
 * non-zero, at least one integer digit. */
bool putDecimal(std::vector<char> &out, const std::uint8_t *b, std::size_t n,
                std::int32_t scale) {
  if (n == 0) return false;  // Java's BigInteger rejects an empty value
  const bool negative = (b[0] & 0x80) != 0;
  const std::size_t s = static_cast<std::size_t>(scale);
  char small[48];  // 39 digits of a 128-bit magnitude
  std::string big;
  const char *digits;
  std::size_t nd;
  if (n <= 16) {
    /* Every Hive decimal (precision <= 38): no allocation. */
    unsigned __int128 u = 0;
    for (std::size_t i = 0; i < n; i++) {
      u = (u << 8) | (negative ? static_cast<std::uint8_t>(~b[i]) : b[i]);
    }
    if (negative) u += 1;  // magnitude = ~x + 1, fits: |min| = 2^127
    char *e = small + sizeof(small);
    char *p = e;
    do {
      *--p = static_cast<char>('0' + static_cast<int>(u % 10));
      u /= 10;
    } while (u != 0);
    digits = p;
    nd = static_cast<std::size_t>(e - p);
  } else {
    if (!bigDigits(b, n, negative, big)) return false;
    digits = big.data();
    nd = big.size();
  }
  const bool zero = nd == 1 && digits[0] == '0';
  if (negative && !zero) out.push_back('-');
  if (nd <= s) {  // 0.00ddd
    out.push_back('0');
    out.push_back('.');
    out.insert(out.end(), s - nd, '0');
    put(out, digits, nd);
    return true;
  }
  put(out, digits, nd - s);
  if (s > 0) {
    out.push_back('.');
    put(out, digits + nd - s, s);
  }
  return true;
}

/* Decimal digits of a magnitude wider than 128 bits. */
bool bigDigits(const std::uint8_t *b, std::size_t n, bool negative,
               std::string &digits) {
  /* The magnitude as base-2^32 limbs, most significant first. */
  std::vector<std::uint32_t> limbs((n + 3) / 4, 0);
  for (std::size_t i = 0; i < n; i++) {
    std::uint8_t v = negative ? static_cast<std::uint8_t>(~b[i]) : b[i];
    std::size_t bit = (n - 1 - i) * 8;
    limbs[limbs.size() - 1 - bit / 32] |= static_cast<std::uint32_t>(v)
                                         << (bit % 32);
  }
  if (negative) {  // two's complement: magnitude = ~x + 1
    for (std::size_t i = limbs.size(); i-- > 0;) {
      if (++limbs[i] != 0) break;
    }
  }
  /* Repeated division by 10^9, least significant chunk first. */
  std::vector<std::uint32_t> chunks;
  std::size_t first = 0;
  while (first < limbs.size()) {
    std::uint64_t rem = 0;
    for (std::size_t i = first; i < limbs.size(); i++) {
      std::uint64_t cur = (rem << 32) | limbs[i];
      limbs[i] = static_cast<std::uint32_t>(cur / 1000000000u);
      rem = cur % 1000000000u;
    }
    chunks.push_back(static_cast<std::uint32_t>(rem));
    while (first < limbs.size() && limbs[first] == 0) first++;
  }
  if (chunks.empty()) chunks.push_back(0);  // a zero with leading 0 bytes
  digits.reserve(chunks.size() * 9 + 1);
  {
    char buf[16];
    int len = std::snprintf(buf, sizeof(buf), "%u", chunks.back());
    digits.append(buf, len);
    for (std::size_t i = chunks.size() - 1; i-- > 0;) {
      len = std::snprintf(buf, sizeof(buf), "%09u", chunks[i]);
      digits.append(buf, len);
    }
  }
  return true;
}

/* An Avro array or map block sequence: count, or -count and a byte size,
 * repeated until a zero count. */
inline bool readBlockCount(Cursor &c, std::int64_t &count,
                           std::int64_t &total) {
  if (!readLong(c, count)) return false;
  if (count < 0) {
    if (count == INT64_MIN) return false;
    count = -count;
    std::int64_t blockBytes;
    if (!readLong(c, blockBytes)) return false;
  }
  /* total stays within [0, kMaxArrayItems]: compare before adding, so a
   * huge count cannot overflow the sum past the limit. */
  if (count > kMaxArrayItems - total) return false;
  total += count;
  return true;
}

bool emit(const Node &n, Cursor &c, std::vector<char> &out) {
  switch (n.kind) {
    case Kind::Null:
      put(out, "null", 4);
      return true;
    case Kind::Boolean: {
      if (c.p == c.end) return false;
      std::uint8_t b = *c.p++;
      if (b == 0) put(out, "false", 5);
      else if (b == 1) put(out, "true", 4);
      else return false;
      return true;
    }
    case Kind::Int: {
      std::int32_t v;
      if (!readInt(c, v)) return false;
      putInt(out, v);
      return true;
    }
    case Kind::Long: {
      std::int64_t v;
      if (!readLong(c, v)) return false;
      putInt(out, v);
      return true;
    }
    case Kind::Float: {
      if (c.end - c.p < 4) return false;
      float f;
      std::memcpy(&f, c.p, 4);  // Avro is little-endian, as are our hosts
      c.p += 4;
      return putFloat(out, f);
    }
    case Kind::Double: {
      if (c.end - c.p < 8) return false;
      double d;
      std::memcpy(&d, c.p, 8);
      c.p += 8;
      return putFloat(out, d);
    }
    case Kind::String: {
      std::int64_t len;
      if (!readLong(c, len) || len < 0 || len > c.end - c.p) return false;
      putString(out, c.p, static_cast<std::size_t>(len));
      c.p += len;
      return true;
    }
    case Kind::Bytes: {  // []byte: standard base64 with padding
      std::int64_t len;
      if (!readLong(c, len) || len < 0 || len > c.end - c.p) return false;
      const std::size_t start = out.size();
      out.resize(start + 2 + (static_cast<std::size_t>(len) + 2) / 3 * 4);
      out[start] = '"';
      std::size_t enc = 0;
      base64_encode(reinterpret_cast<const char *>(c.p),
                    static_cast<std::size_t>(len), out.data() + start + 1,
                    &enc, 0);
      out[start + 1 + enc] = '"';
      out.resize(start + 2 + enc);
      c.p += len;
      return true;
    }
    case Kind::Date: {
      std::int32_t days;
      if (!readInt(c, days)) return false;
      return putTime(out, static_cast<std::int64_t>(days) * 86400, 0);
    }
    case Kind::TimestampMillis: {
      std::int64_t v;
      if (!readLong(c, v)) return false;
      return putTimestamp(out, v, 1000);
    }
    case Kind::TimestampMicros: {
      std::int64_t v;
      if (!readLong(c, v)) return false;
      return putTimestamp(out, v, 1000000);
    }
    case Kind::TimeMillis: {  // time.Duration(int32) * time.Millisecond
      std::int32_t v;
      if (!readInt(c, v)) return false;
      putInt(out, static_cast<std::int64_t>(v) * 1000000);
      return true;
    }
    case Kind::TimeMicros: {  // int64 * time.Microsecond, wrapping as Go does
      std::int64_t v;
      if (!readLong(c, v)) return false;
      putInt(out, static_cast<std::int64_t>(static_cast<std::uint64_t>(v) *
                                            1000u));
      return true;
    }
    case Kind::Decimal: {
      std::int64_t len;
      if (!readLong(c, len) || len < 0 || len > c.end - c.p ||
          len > kMaxDecimalBytes) {
        return false;
      }
      if (!putDecimal(out, c.p, static_cast<std::size_t>(len), n.scale)) {
        return false;
      }
      c.p += len;
      return true;
    }
    case Kind::Array: {
      out.push_back('[');
      bool first = true;
      std::int64_t total = 0;
      for (;;) {
        std::int64_t count;
        if (!readBlockCount(c, count, total)) return false;
        if (count == 0) break;
        for (std::int64_t i = 0; i < count; i++) {
          if (!first) out.push_back(',');
          first = false;
          if (!emit(n.children[0], c, out)) return false;
          if (!withinOutputLimit(c, out)) return false;
        }
      }
      out.push_back(']');
      return true;
    }
    case Kind::Map: {  // entries in encoded order, as Avro readers keep them
      out.push_back('{');
      bool first = true;
      std::int64_t total = 0;
      for (;;) {
        std::int64_t count;
        if (!readBlockCount(c, count, total)) return false;
        if (count == 0) break;
        for (std::int64_t i = 0; i < count; i++) {
          if (!first) out.push_back(',');
          first = false;
          std::int64_t len;
          if (!readLong(c, len) || len < 0 || len > c.end - c.p) return false;
          putString(out, c.p, static_cast<std::size_t>(len));
          c.p += len;
          out.push_back(':');
          if (!emit(n.children[0], c, out)) return false;
          if (!withinOutputLimit(c, out)) return false;
        }
      }
      out.push_back('}');
      return true;
    }
    case Kind::Record: {
      out.push_back('{');
      for (std::size_t i = 0; i < n.children.size(); i++) {
        if (i > 0) out.push_back(',');
        put(out, n.keys[i].data(), n.keys[i].size());
        if (!emit(n.children[i], c, out)) return false;
      }
      out.push_back('}');
      return true;
    }
    case Kind::NullableUnion: {
      std::int32_t idx;
      if (!readInt(c, idx)) return false;
      if (idx == n.nullIndex) {
        put(out, "null", 4);
        return true;
      }
      if (idx != 1 - n.nullIndex) return false;
      return emit(n.children[0], c, out);
    }
  }
  return false;
}

}  // namespace

std::shared_ptr<const Node> compile(std::string_view recordSchemaJson) {
  simdjson::dom::parser parser;
  simdjson::padded_string padded(recordSchemaJson);
  simdjson::dom::element doc;
  if (parser.parse(padded).get(doc) != simdjson::SUCCESS) return nullptr;
  simdjson::dom::array fields;
  if (doc["fields"].get(fields) != simdjson::SUCCESS || fields.size() != 1) {
    return nullptr;
  }
  simdjson::dom::element ftype;
  if (fields.at(0)["type"].get(ftype) != simdjson::SUCCESS) return nullptr;
  auto node = std::make_shared<Node>();
  if (!build(ftype, *node, 0)) return nullptr;
  return node;
}

bool nativeFloats() { return AVRO_JSON_NATIVE_FLOAT != 0; }

bool sameAsGo(const Node &n) {
  if (n.kind == Kind::Map || n.kind == Kind::Decimal) return false;
  for (const Node &child : n.children) {
    if (!sameAsGo(child)) return false;
  }
  return true;
}

bool transcode(const Node &schema, const std::uint8_t *data, std::size_t len,
               std::vector<char> &out, bool *tooLarge) {
  const std::size_t mark = out.size();
  Cursor c{data, data + len,
           mark + kMinOutputBytes + kOutputBytesPerInputByte * len};
  if (tooLarge != nullptr) *tooLarge = false;
  if (!emit(schema, c, out)) {
    out.resize(mark);
    if (tooLarge != nullptr) *tooLarge = c.tooLarge;
    return false;
  }
  return true;
}

}  // namespace avrojson
