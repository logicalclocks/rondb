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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_TIME_UTIL_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_TIME_UTIL_HPP_

#include <mysql_time.h>

#include <cstddef>
#include <ctime>
#include <string_view>

/*
 * UTC epoch seconds -> broken-down MYSQL_TIME, field-for-field equivalent to
 * MySQL's sec_to_TIME(out, t, 0) (the Time_zone_offset / my_tz_OFFSET0
 * path); second_part is 0. Thread-safe and lock-free: gmtime() returns one
 * struct tm shared by all threads, and glibc's gmtime_r() takes the
 * process-global tzset_lock on every call, even for UTC. This uses only
 * in-tree calendar arithmetic (get_date_from_daynr).
 */
void utc_sec_to_TIME(time_t t, MYSQL_TIME *out);

/*
 * Writes the text of a TIMESTAMP2 column value as NDB stores it in a row (4
 * bytes of seconds plus 0-3 fraction bytes) to `to`, which must hold
 * MAX_DATE_STRING_REP_LENGTH bytes: "YYYY-MM-DD hh:mm:ss" in UTC, followed
 * by `precision` fractional digits when precision > 0, NUL-terminated.
 * Returns the length without the NUL. Thread-safe; does not allocate.
 */
int timestamp2_to_str(const unsigned char *data, unsigned int precision,
                      char *to);

/*
 * Whether the value has a sign where an offset from UTC can start: any '+',
 * or a '-' after the day. The '-' before it are delimiters of the date, and so
 * is a sign between the day and a time with seconds, which an offset does not
 * have: "2026-01-02 -10:20:30" is 10:20:30, as in MySQL.
 */
bool has_offset_sign(std::string_view value);

/*
 * Reads a DATE, DATETIME or TIMESTAMP value of a request, in the formats of
 * MySQL's str_to_datetime(). The REST server converts no time zones: it takes
 * and returns a TIMESTAMP in UTC and a DATETIME as it is written.
 *
 * A value may end with "Z", also after a space or without a time. "+00:00" is
 * allowed only directly after the seconds or their decimals, and no other way
 * to write an offset of zero is: not " +00:00", "+0000", "+00", "-00:00" or
 * "UTC".
 *
 * Returns true for a value that is refused: one that str_to_datetime() cannot
 * read, one with another offset, and one followed by other characters than
 * spaces.
 */
bool text_to_datetime(const char *text, size_t length, MYSQL_TIME *to);

/*
 * Reads a TIME value of a request, in the formats of MySQL's str_to_time().
 * That includes a date and a time, of which only the time is used. Returns true
 * for a value that is refused: one that str_to_time() cannot read, one out of
 * range, one with an offset from UTC other than zero, and one followed by other
 * characters than spaces.
 */
bool text_to_time(const char *text, size_t length, MYSQL_TIME *to);

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_TIME_UTIL_HPP_
