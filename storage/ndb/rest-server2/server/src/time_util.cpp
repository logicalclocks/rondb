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

#include "time_util.hpp"

#include <my_time.h>

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <string_view>

void utc_sec_to_TIME(time_t t, MYSQL_TIME *out) {
  /* calc_daynr(1970, 1, 1) == 719528 (days from year 0 to the Unix epoch) */
  const int64_t EPOCH_DAYNR = 719528;
  int64_t days = t / 86400;
  int32_t secs = static_cast<int32_t>(t % 86400);
  if (secs < 0) { /* t < 0: normalize into [0, 86400) */
    secs += 86400;
    days -= 1;
  }
  unsigned int year, month, day;
  get_date_from_daynr(days + EPOCH_DAYNR, &year, &month, &day);
  out->neg = false;
  out->second_part = 0;
  out->year = year;
  out->month = month;
  out->day = day;
  out->hour = secs / 3600;
  out->minute = (secs % 3600) / 60;
  out->second = secs % 60;
  out->time_zone_displacement = 0;
  out->time_type = MYSQL_TIMESTAMP_DATETIME;
}

int timestamp2_to_str(const unsigned char *data, unsigned int precision,
                      char *to) {
  my_timeval myTV{};
  my_timestamp_from_binary(&myTV, data, precision);
  MYSQL_TIME lTime;
  utc_sec_to_TIME(static_cast<time_t>(myTV.m_tv_sec), &lTime);
  lTime.second_part = myTV.m_tv_usec;
  return my_TIME_to_str(lTime, to, precision);
}

/* Whether the text starts with hours, minutes and seconds: "10:20:30". */
static bool starts_with_seconds(std::string_view text) {
  for (int i = 0; i < 2; i++) {
    const size_t colon = text.find_first_not_of("0123456789");
    if (colon == 0 || colon == std::string_view::npos || text[colon] != ':') {
      return false;
    }
    text.remove_prefix(colon + 1);
  }
  return !text.empty() &&
         std::isdigit(static_cast<unsigned char>(text.front())) != 0;
}

/*
 * Whether the value has a sign where an offset from UTC can start: any '+',
 * or a '-' after the day. The '-' before it are delimiters of the date, and so
 * is a sign between the day and a time with seconds, which an offset does not
 * have: "2026-01-02 -10:20:30" is 10:20:30, as in MySQL.
 */
static bool has_offset_sign(std::string_view value) {
  int numbers = 0;
  bool in_number = false;
  for (size_t i = 0; i < value.size(); i++) {
    const unsigned char c = value[i];
    if (std::isdigit(c)) {
      numbers += in_number ? 0 : 1;
      in_number = true;
      continue;
    }
    in_number = false;
    if (c != '+' && (c != '-' || numbers < 3)) continue;
    if (numbers != 3 || !starts_with_seconds(value.substr(i + 1))) return true;
  }
  return false;
}

/*
 * Whether str_to_datetime() read an offset other than zero, which it leaves to
 * the caller, or took an offset or other text for a part of the value.
 */
static bool is_misread(std::string_view value, const MYSQL_TIME &parsed,
                       const MYSQL_TIME_STATUS &status) {
  if (parsed.time_type == MYSQL_TIMESTAMP_DATETIME_TZ) {
    return parsed.time_zone_displacement != 0;
  }
  // It looks for an offset only after the seconds. In a value without seconds
  // it takes the sign for a delimiter and the offset for the time of day:
  // "2026-01-02+05:30" is 05:30:00.
  if (has_offset_sign(value)) return true;
  if (status.fractional_digits == 6) {
    // It takes the digits of " 0530" for more digits of the fraction.
    const std::string_view fraction = value.substr(value.rfind('.') + 1);
    return !std::all_of(fraction.begin(), fraction.end(), [](unsigned char c) {
      return std::isdigit(c) != 0;
    });
  }
  return false;
}

static void remove_trailing_spaces(std::string_view *value) {
  while (!value->empty() &&
         std::isspace(static_cast<unsigned char>(value->back()))) {
    value->remove_suffix(1);
  }
}

bool text_to_datetime(const char *text, size_t length, MYSQL_TIME *to) {
  std::string_view value(text, length);
  remove_trailing_spaces(&value);
  if (!value.empty() && (value.back() == 'Z' || value.back() == 'z')) {
    value.remove_suffix(1);
    remove_trailing_spaces(&value);
  }
  MYSQL_TIME_STATUS status;
  // str_to_datetime() returns false for a value followed by other characters.
  return str_to_datetime(value.data(), value.size(), to, 0, &status) ||
         (status.warnings & MYSQL_TIME_WARN_TRUNCATED) != 0 ||
         is_misread(value, *to, status);
}

bool text_to_time(const char *text, size_t length, MYSQL_TIME *to) {
  std::string_view value(text, length);
  remove_trailing_spaces(&value);
  MYSQL_TIME_STATUS status;
  // str_to_time() returns false for a value out of range, which it changes to
  // the nearest limit, and for a value followed by other characters. It reads
  // a value with a date with str_to_datetime().
  return str_to_time(value.data(), value.size(), to, &status, 0) ||
         (status.warnings & (MYSQL_TIME_WARN_OUT_OF_RANGE |
                             MYSQL_TIME_WARN_TRUNCATED)) != 0 ||
         (to->time_type != MYSQL_TIMESTAMP_TIME &&
          is_misread(value, *to, status));
}
