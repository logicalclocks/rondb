/*
 * Copyright (C) 2023, 2024 Hopsworks AB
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

#include "mystring.hpp"

#include <ndb_types.h>
#include <stdint.h>
#include <cstring>
#include <string>

/*!
    @brief calculates the extra space to escape a JSON string
    @param[in] s  the string to escape
    @return the number of characters required to escape string @a s
    @complexity Linear in the length of string @a s.
    */
std::size_t extra_space(const std::string &s) noexcept {
  std::size_t result = 0;
  char escaped[6];
  for (const char c : s) {
    result += escape_char(c, escaped) - 1;
  }
  return result;
}

// https://github.com/nlohmann/json/blob/ec7a1d834773f9fee90d8ae908a0c9933c5646fc/src/
// json.hpp#L4604-L4697
std::size_t escape_char(char c, char *out) noexcept {
  char escaped;
  switch (c) {
  case '"':
    escaped = '"';
    break;
  case '\\':
    escaped = '\\';
    break;
  case '\b':
    escaped = 'b';
    break;
  case '\f':
    escaped = 'f';
    break;
  case '\n':
    escaped = 'n';
    break;
  case '\r':
    escaped = 'r';
    break;
  case '\t':
    escaped = 't';
    break;
  default: {
    const unsigned char byte = static_cast<unsigned char>(c);
    if (byte <= 0x1f) {
      static const char hex[] = "0123456789abcdef";
      out[0] = '\\';
      out[1] = 'u';
      out[2] = '0';
      out[3] = '0';
      out[4] = hex[byte >> 4];
      out[5] = hex[byte & 0xf];
      return 6;
    }
    out[0] = c;
    return 1;
  }
  }
  out[0] = '\\';
  out[1] = escaped;
  return 2;
}

/*!
    @brief escape a string
    Escape a string by replacing certain special characters by a sequence of an
    escape character (backslash) and another character and other control
    characters by a sequence of "\u" followed by a four-digit hex
    representation.
    @param[in] s  the string to escape
    @return  the escaped string
    @complexity Linear in the length of string @a s.
    */
std::string escape_string(const std::string &s) noexcept {
  const auto space = extra_space(s);
  if (space == 0) {
    return s;
  }

  // create a result string of necessary size
  std::string result(s.size() + space, '\\');
  std::size_t pos = 0;
  for (const char c : s) {
    pos += escape_char(c, &result[pos]);
  }
  return result;
}

namespace {
/* The value of the 4 hex digits starting at s[pos], or -1 if one of them is
 * not a hex digit. The caller checks that s has 4 characters there. */
int hex4(const std::string &s, size_t pos) {
  int value = 0;
  for (size_t i = pos; i < pos + 4; i++) {
    char c = s[i];
    int digit;
    if (c >= '0' && c <= '9') {
      digit = c - '0';
    } else if (c >= 'a' && c <= 'f') {
      digit = c - 'a' + 10;
    } else if (c >= 'A' && c <= 'F') {
      digit = c - 'A' + 10;
    } else {
      return -1;
    }
    value = (value << 4) | digit;
  }
  return value;
}

void append_utf8(std::string &out, Uint32 cp) {
  if (cp < 0x80) {
    out += static_cast<char>(cp);
  } else if (cp < 0x800) {
    out += static_cast<char>(0xC0 | (cp >> 6));
    out += static_cast<char>(0x80 | (cp & 0x3F));
  } else if (cp < 0x10000) {
    out += static_cast<char>(0xE0 | (cp >> 12));
    out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
    out += static_cast<char>(0x80 | (cp & 0x3F));
  } else {
    out += static_cast<char>(0xF0 | (cp >> 18));
    out += static_cast<char>(0x80 | ((cp >> 12) & 0x3F));
    out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
    out += static_cast<char>(0x80 | (cp & 0x3F));
  }
}
}  // namespace

bool unescape_string(const std::string &s, std::string &out) noexcept {
  out.clear();
  out.reserve(s.size());

  for (size_t i = 0; i < s.size(); ++i) {
    char c = s[i];

    if (c == '\\' && i + 1 < s.size()) {
      char next = s[i + 1];
      switch (next) {
      case '"':
        out += '"';
        break;
      case '\\':
        out += '\\';
        break;
      case 'b':
        out += '\b';
        break;
      case 'f':
        out += '\f';
        break;
      case 'n':
        out += '\n';
        break;
      case 'r':
        out += '\r';
        break;
      case 't':
        out += '\t';
        break;
      case 'u': {
        if (i + 6 > s.size()) {
          return false;
        }
        int cp = hex4(s, i + 2);
        if (cp < 0 || (cp >= 0xDC00 && cp <= 0xDFFF)) {
          return false;
        }
        i += 4;  // Skip over the hex digits
        if (cp >= 0xD800 && cp <= 0xDBFF) {
          // A code point above U+FFFF: the low surrogate must follow as
          // a second \u escape
          if (i + 8 > s.size() || s[i + 2] != '\\' || s[i + 3] != 'u') {
            return false;
          }
          int low = hex4(s, i + 4);
          if (low < 0xDC00 || low > 0xDFFF) {
            return false;
          }
          cp = 0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00);
          i += 6;  // Skip over the second escape
        }
        append_utf8(out, static_cast<Uint32>(cp));
        break;
      }
      default:
        out += next;
      }
      i++;  // Skip the next character as it's part of an escape sequence
    } else {
      out += c;
    }
  }

  return true;
}
