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

#include <cstdint>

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
