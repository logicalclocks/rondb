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

bool text_to_datetime(const char *text, size_t length, MYSQL_TIME *to) {
  const auto is_digit = [](unsigned char c) { return std::isdigit(c) != 0; };
  while (length > 0 &&
         std::isspace(static_cast<unsigned char>(text[length - 1]))) {
    length--;
  }
  if (length > 0 && (text[length - 1] == 'Z' || text[length - 1] == 'z')) {
    length--;
  }
  MYSQL_TIME_STATUS status;
  // str_to_datetime() returns false for a value with an offset, which it
  // leaves to the caller, and for a value followed by other characters.
  if (str_to_datetime(text, length, to, 0, &status) ||
      (status.warnings & MYSQL_TIME_WARN_TRUNCATED) != 0 ||
      to->time_zone_displacement != 0) {
    return true;
  }
  if (status.fractional_digits == 6 &&
      to->time_type != MYSQL_TIMESTAMP_DATETIME_TZ) {
    // It takes the digits of " +0530" for more digits of the fraction.
    const std::string_view value(text, length);
    const std::string_view fraction = value.substr(value.rfind('.') + 1);
    return !std::all_of(fraction.begin(), fraction.end(), is_digit);
  }
  return false;
}
