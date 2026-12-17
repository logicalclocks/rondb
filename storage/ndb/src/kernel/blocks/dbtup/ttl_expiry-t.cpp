/*
 * Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.

 * This program is also distributed with certain software (including
 * but not limited to OpenSSL) that is licensed under separate terms,
 * as designated in a particular file or component or in included license
 * documentation.  The authors of MySQL hereby grant you an additional
 * permission to link the program and your derivative works with the
 * separately licensed software that they have included with MySQL.

 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License, version 2.0, for more details.

 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
 */

/*
 * Unit test of the TTL expiry decision (include/util/ttl_expiry.hpp).
 *
 * DATETIME2 and TIMESTAMP2: differential oracle, optimized integer compare
 * vs the original calendar path.
 *
 * Links the REAL mysys/my_time.cc, so date_add_interval / my_time_compare /
 * calc_daynr / get_date_from_daynr are the exact production functions.
 *
 * OLD = verbatim copy of the pre-optimization Dbtup::checkTTL decision
 *       (ttl_utc_sec_to_TIME + date_add_interval + my_time_compare),
 *       kept here as the specification. It uses its own private copy of
 *       the UTC conversion (oracle_utc_sec_to_TIME) so a future edit to
 *       the production ttl_utc_sec_to_TIME cannot hide from this test.
 * NEW = the production functions from ttl_expiry.hpp, the ones
 *       Dbtup::checkTTL executes.
 *
 * Compared per case: expired == (cmp_ret <= 0) (the only thing callers
 * use), and for DATETIME2 also whether the overflow/never-expires verdict
 * matches date_add_interval()'s failure. A mismatch means either the
 * optimized formula or MySQL's calendar implementation changed semantics
 * -- both must be reconciled, not papered over.
 *
 * BIGINT and BIGINT UNSIGNED (units since 1970, see the header): the
 * verdict of ttl_expiry_cmp_bigint() is compared with an oracle that adds
 * the value and the TTL as a 128-bit number in two limbs, over a grid of
 * values, TTLs and units per second with "now" around each expiry instant,
 * and with cases computed by hand. ttl_expiry_threshold_bigint() must
 * split the values exactly where the verdict changes, and ttl_now_units()
 * and the column type rules are checked against fixed values.
 */

#include <util/NdbTap.hpp>

#include <cstdio>
#include <cstring>
#include <cstdlib>

#include "util/ttl_expiry.hpp"

/* ---- Oracle's own UTC conversion: a frozen copy of the production
   ttl_utc_sec_to_TIME, so this test also catches edits to that helper ---- */
static void oracle_utc_sec_to_TIME(time_t t, MYSQL_TIME *out) {
  const Int64 EPOCH_DAYNR = 719528;
  int64_t days = t / 86400;
  int32_t secs = static_cast<int32_t>(t % 86400);
  if (secs < 0) {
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

/* ---- OLD decision paths (baseline checkTTL, decode onwards) ---- */
static int old_check_common(MYSQL_TIME dt, Uint64 ttl_sec, Int64 now_sec,
                            bool *add_failed) {
  *add_failed = false;
  if (ttl_sec != 0) {
    Interval interval;
    memset(&interval, 0, sizeof(interval));
    interval.second = ttl_sec;
    if (date_add_interval(&dt, INTERVAL_SECOND, interval, nullptr))
      *add_failed = true;
  }
  if (*add_failed) return 1;
  MYSQL_TIME curr_dt;
  oracle_utc_sec_to_TIME((time_t)now_sec, &curr_dt);
  return my_time_compare(dt, curr_dt);
}
static int old_check_ts2(Uint32 row_sec, Uint64 ttl_sec, Int64 now_sec,
                         bool *add_failed) {
  MYSQL_TIME dt;
  oracle_utc_sec_to_TIME((time_t)row_sec, &dt);
  return old_check_common(dt, ttl_sec, now_sec, add_failed);
}
static int old_check_dt2(const MYSQL_TIME &dt, Uint64 ttl_sec,
                         Int64 now_sec, bool *add_failed) {
  return old_check_common(dt, ttl_sec, now_sec, add_failed);
}

static long long n_checked = 0, n_mismatch = 0;

/* "now" domain: [0, 2^32) seconds, up to year 2106.  The kernel has "now"
   from the real machine clock, in microseconds: sampled once per scan batch
   or read per operation, and divided down to seconds for these two types.
   A clock past year 9999 (2.5e11) makes the OLD path itself decode "now" as
   a zero date (get_date_from_daynr wrong-daynr fallback) and is physically
   unreachable. */
static void check_dt2(const MYSQL_TIME &dt, Uint64 ttl, Int64 now) {
  if (now < 0 || now > 4294967295ll) return;
  bool add_failed = false;
  int o = old_check_dt2(dt, ttl, now, &add_failed);
  bool overflow = false;
  int n = ttl_expiry_cmp_datetime2(dt, (Int64)ttl, now, &overflow);
  n_checked++;
  if ((o <= 0) != (n <= 0) || overflow != add_failed) {
    if (n_mismatch++ < 20)
      printf("DT2 MISMATCH %04u-%02u-%02u %02u:%02u:%02u ttl=%llu now=%lld "
             "old=%d new=%d add_failed=%d overflow=%d\n",
             dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second,
             (unsigned long long)ttl, (long long)now, o, n,
             (int)add_failed, (int)overflow);
  }
}
static void check_ts2(Uint32 row, Uint64 ttl, Int64 now) {
  if (now < 0 || now > 4294967295ll) return;
  bool add_failed = false;
  int o = old_check_ts2(row, ttl, now, &add_failed);
  int n = ttl_expiry_cmp_timestamp2((Int64)row, (Int64)ttl, now);
  n_checked++;
  /* add_failed must stay false: TIMESTAMP2's optimized path has no overflow
     branch on the grounds that date_add_interval can't fail for it. */
  if ((o <= 0) != (n <= 0) || add_failed) {
    if (n_mismatch++ < 20)
      printf("TS2 MISMATCH row=%u ttl=%llu now=%lld old=%d new=%d "
             "add_failed=%d\n", row,
             (unsigned long long)ttl, (long long)now, o, n, (int)add_failed);
  }
}

static MYSQL_TIME mk(unsigned y, unsigned m, unsigned d, unsigned h,
                     unsigned mi, unsigned s) {
  MYSQL_TIME t;
  memset(&t, 0, sizeof(t));
  t.year = y;
  t.month = m;
  t.day = d;
  t.hour = h;
  t.minute = mi;
  t.second = s;
  t.neg = false;
  t.second_part = 0;
  t.time_type = MYSQL_TIMESTAMP_DATETIME;
  return t;
}

static Int64 dt_linear(const MYSQL_TIME &dt) {
  return (Int64(calc_daynr(dt.year, dt.month, 1)) + Int64(dt.day) - 1) *
             86400 +
         Int64(dt.hour) * 3600 + Int64(dt.minute) * 60 + Int64(dt.second);
}

/* ---- BIGINT TTL column ---- */

/*
 * Oracle: value + ttl_sec * units as a 128-bit number in two limbs, the
 * high one signed, compared with "now". No branch on the sign of the
 * value and no subtraction from UINT64_MAX as in the production function.
 */
static bool oracle_bigint_expired(Uint64 raw, bool is_unsigned,
                                  Uint64 ttl_sec, Uint32 units, Uint64 now,
                                  bool *overflow) {
  *overflow = false;
  const Uint64 lo = raw + (ttl_sec * Uint64(units)); /* wraps at 2^64 */
  Int64 hi = (lo < raw) ? 1 : 0;                     /* the carry */
  if (!is_unsigned && (raw >> 63) != 0) {
    hi -= 1; /* sign extension of a negative value */
  }
  if (hi > 0) {
    *overflow = true; /* above 2^64 - 1: never expires */
    return false;
  }
  if (hi < 0) {
    return true; /* expires before 1970 */
  }
  return lo <= now;
}

/* raw <= threshold in the order of the column type */
static bool bigint_at_or_below(Uint64 raw, Uint64 threshold,
                               bool is_unsigned) {
  if (is_unsigned) {
    return raw <= threshold;
  }
  return Int64(raw) <= Int64(threshold);
}

static void check_bigint(Uint64 raw, bool is_unsigned, Uint64 ttl,
                         Uint32 units, Uint64 now) {
  bool o_overflow = false;
  const bool o_expired = oracle_bigint_expired(raw, is_unsigned, ttl, units,
                                               now, &o_overflow);
  bool n_overflow = false;
  const int n =
      ttl_expiry_cmp_bigint(raw, is_unsigned, ttl, units, now, &n_overflow);
  const Uint64 threshold =
      ttl_expiry_threshold_bigint(is_unsigned, ttl, units, now);
  /* The threshold splits the values where the verdict changes. The one
     exception: no unsigned value is expired and the threshold is 0. */
  bool below = bigint_at_or_below(raw, threshold, is_unsigned);
  if (is_unsigned && raw == 0 && now < (ttl * Uint64(units))) {
    below = false;
  }
  n_checked++;
  if (o_expired != (n <= 0) || o_overflow != n_overflow ||
      below != o_expired) {
    if (n_mismatch++ < 20)
      printf("BIGINT MISMATCH raw=%llu unsigned=%d ttl=%llu units=%u "
             "now=%llu oracle=%d new=%d overflow=%d/%d threshold=%llu\n",
             (unsigned long long)raw, (int)is_unsigned,
             (unsigned long long)ttl, units, (unsigned long long)now,
             (int)o_expired, n, (int)o_overflow, (int)n_overflow,
             (unsigned long long)threshold);
  }
}

/* One case with the verdict computed by hand. */
static void expect_bigint(Int64 value, bool is_unsigned, Uint64 ttl,
                          Uint32 units, Uint64 now, bool expired,
                          bool overflow) {
  bool n_overflow = false;
  const int n = ttl_expiry_cmp_bigint(Uint64(value), is_unsigned, ttl, units,
                                      now, &n_overflow);
  n_checked++;
  if (expired != (n <= 0) || overflow != n_overflow) {
    if (n_mismatch++ < 20)
      printf("BIGINT FIXED MISMATCH value=%lld unsigned=%d ttl=%llu "
             "units=%u now=%llu expected=%d new=%d overflow=%d/%d\n",
             (long long)value, (int)is_unsigned, (unsigned long long)ttl,
             units, (unsigned long long)now, (int)expired, n, (int)overflow,
             (int)n_overflow);
  }
  check_bigint(Uint64(value), is_unsigned, ttl, units, now);
}

static void expect_u64(const char *what, Uint64 got, Uint64 expected) {
  n_checked++;
  if (got != expected) {
    if (n_mismatch++ < 20)
      printf("MISMATCH %s: got %llu, expected %llu\n", what,
             (unsigned long long)got, (unsigned long long)expected);
  }
}

static void expect_bool(const char *what, bool got, bool expected) {
  n_checked++;
  if (got != expected) {
    if (n_mismatch++ < 20)
      printf("MISMATCH %s: got %d, expected %d\n", what, (int)got,
             (int)expected);
  }
}

static Uint64 rand64() {
  Uint64 r = 0;
  for (int i = 0; i < 5; i++) r = (r << 15) ^ Uint64(rand() & 0x7fff);
  return r;
}

static void test_bigint() {
  const Uint32 SEC = 1, MS = 1000, US = 1000000, NS = 1000000000;

  /* --- which columns can be a TTL column --- */
  expect_bool("BIGINT supported",
              ttl_column_type_supported(NDB_TYPE_BIGINT), true);
  expect_bool("BIGINT UNSIGNED supported",
              ttl_column_type_supported(NDB_TYPE_BIGUNSIGNED), true);
  expect_bool("DATETIME2 supported",
              ttl_column_type_supported(NDB_TYPE_DATETIME2), true);
  expect_bool("TIMESTAMP2 supported",
              ttl_column_type_supported(NDB_TYPE_TIMESTAMP2), true);
  expect_bool("INT supported", ttl_column_type_supported(NDB_TYPE_INT),
              false);
  expect_bool("old DATETIME supported",
              ttl_column_type_supported(NDB_TYPE_DATETIME), false);
  expect_bool("old TIMESTAMP supported",
              ttl_column_type_supported(NDB_TYPE_TIMESTAMP), false);
  expect_bool("BIGINT is date", ttl_column_type_is_date(NDB_TYPE_BIGINT),
              false);
  expect_bool("TIMESTAMP2 is bigint",
              ttl_column_type_is_bigint(NDB_TYPE_TIMESTAMP2), false);
  expect_bool("BIGINT units 0", ttl_units_per_sec_valid(NDB_TYPE_BIGINT, 0),
              false);
  expect_bool("BIGINT units 1", ttl_units_per_sec_valid(NDB_TYPE_BIGINT, 1),
              true);
  expect_bool("BIGINT units 7", ttl_units_per_sec_valid(NDB_TYPE_BIGINT, 7),
              true);
  expect_bool("BIGINT UNSIGNED units ns",
              ttl_units_per_sec_valid(NDB_TYPE_BIGUNSIGNED, NS), true);
  expect_bool("BIGINT units ns + 1",
              ttl_units_per_sec_valid(NDB_TYPE_BIGINT, NS + 1), false);
  expect_bool("BIGINT units RNIL",
              ttl_units_per_sec_valid(NDB_TYPE_BIGINT, 0xffffff00u), false);
  expect_bool("TIMESTAMP2 units 0",
              ttl_units_per_sec_valid(NDB_TYPE_TIMESTAMP2, 0), true);
  expect_bool("DATETIME2 units 0",
              ttl_units_per_sec_valid(NDB_TYPE_DATETIME2, 0), true);
  expect_bool("TIMESTAMP2 units ms",
              ttl_units_per_sec_valid(NDB_TYPE_TIMESTAMP2, MS), false);
  expect_bool("INT units 0", ttl_units_per_sec_valid(NDB_TYPE_INT, 0), false);
  expect_bool("INT units ms", ttl_units_per_sec_valid(NDB_TYPE_INT, MS),
              false);

  /* --- "now" in units: 2026-06-21 00:00:00.123456 UTC --- */
  const Uint64 now_us = 1782000000123456ull;
  expect_u64("now, date column", ttl_now_units(now_us, 0), 1782000000ull);
  expect_u64("now, seconds", ttl_now_units(now_us, SEC), 1782000000ull);
  expect_u64("now, ms", ttl_now_units(now_us, MS), 1782000000123ull);
  expect_u64("now, us", ttl_now_units(now_us, US), now_us);
  expect_u64("now, ns", ttl_now_units(now_us, NS), 1782000000123456000ull);
  /* 3 units per second: 0.123456 s is no whole unit, 0.4 s is one */
  expect_u64("now, 3 per sec", ttl_now_units(now_us, 3), 5346000000ull);
  expect_u64("now, 3 per sec, .4", ttl_now_units(1782000000400000ull, 3),
             5346000001ull);
  expect_u64("now, 1970", ttl_now_units(0, NS), 0);
  /* the last microsecond that fits in 64 bits of nanoseconds (year 2554):
     2^64 - 1 is 18446744073709551615 */
  expect_u64("now, ns, year 2554", ttl_now_units(18446744073709551ull, NS),
             18446744073709551000ull);

  /* --- reading the column --- */
  {
    const Int64 v = -1234567890123ll;
    unsigned char buf[12];
    memset(buf, 0xee, sizeof(buf));
    memcpy(buf + 1, &v, sizeof(v)); /* not aligned */
    expect_u64("read bigint", ttl_read_bigint(buf + 1), Uint64(v));
  }

  /* --- cases computed by hand --- */
  const Uint64 MAXU = UINT64_MAX;
  /* milliseconds, TTL one hour: expires at 1782003600000 */
  expect_bigint(1782000000000ll, false, 3600, MS, 1782003599999ull, false,
                false);
  expect_bigint(1782000000000ll, false, 3600, MS, 1782003600000ull, true,
                false);
  expect_bigint(1782000000000ll, true, 3600, MS, 1782003600000ull, true,
                false);
  /* nanoseconds, TTL one second */
  expect_bigint(1782000000000000000ll, false, 1, NS, 1782000000999999999ull,
                false, false);
  expect_bigint(1782000000000000000ll, false, 1, NS, 1782000001000000000ull,
                true, false);
  /* TTL 0: the value is the expiry instant */
  expect_bigint(1782000000ll, false, 0, SEC, 1781999999ull, false, false);
  expect_bigint(1782000000ll, false, 0, SEC, 1782000000ull, true, false);
  /* before 1970, milliseconds: -5000 + 3 s is still before 1970 */
  expect_bigint(-5000, false, 3, MS, 0, true, false);
  /* -5000 + 10 s = 5000 */
  expect_bigint(-5000, false, 10, MS, 4999, false, false);
  expect_bigint(-5000, false, 10, MS, 5000, true, false);
  /* -5000 + 5 s = 0, the first instant "now" can be */
  expect_bigint(-5000, false, 5, MS, 0, true, false);
  /* the smallest BIGINT, with the largest TTL the data node can form */
  expect_bigint(INT64_MIN, false, 8589934588ull, NS, 0, true, false);
  /* the same bits as BIGINT UNSIGNED are year 2262, not expired "now" */
  expect_bigint(INT64_MIN, true, 0, NS, 1782000000000000000ull, false,
                false);
  /* -1 as BIGINT UNSIGNED is the largest value: it fits with TTL 0 only */
  expect_bigint(-1, true, 0, MS, MAXU - 1, false, false);
  expect_bigint(-1, true, 0, MS, MAXU, true, false);
  expect_bigint(-1, true, 1, MS, MAXU, false, true);
  /* BIGINT UNSIGNED: the sum is exactly 2^64 - 1, then one more */
  expect_bigint(Int64(MAXU - 1000), true, 1, MS, MAXU, true, false);
  expect_bigint(Int64(MAXU - 1000), true, 1, MS, MAXU - 1, false, false);
  expect_bigint(Int64(MAXU - 999), true, 1, MS, MAXU, false, true);
  /* the largest BIGINT plus the largest TTL is below 2^64: no overflow */
  expect_bigint(INT64_MAX, false, 8589934588ull, NS,
                Uint64(INT64_MAX) + 8589934588000000000ull, true, false);
  expect_bigint(INT64_MAX, false, 8589934588ull, NS,
                Uint64(INT64_MAX) + 8589934587999999999ull, false, false);

  /* --- the threshold, by hand --- */
  expect_u64("threshold ms",
             ttl_expiry_threshold_bigint(false, 3600, MS, 1782003600000ull),
             1782000000000ull);
  expect_u64("threshold before 1970",
             ttl_expiry_threshold_bigint(false, 10, MS, 4000),
             Uint64(Int64(-6000)));
  expect_u64("threshold unsigned, nothing expired",
             ttl_expiry_threshold_bigint(true, 10, MS, 4000), 0);
  expect_u64("threshold signed, all expired",
             ttl_expiry_threshold_bigint(false, 0, NS, MAXU),
             Uint64(INT64_MAX));
  expect_u64("threshold unsigned, all expired",
             ttl_expiry_threshold_bigint(true, 0, NS, MAXU), MAXU);

  /* --- grid: values x TTLs x units, "now" around each expiry instant --- */
  const Uint64 values[] = {
      0,
      1,
      999,
      1000,
      1782000000ull,                 /* 2026 in seconds */
      1782000000000ull,              /* ... in milliseconds */
      1782000000000000ull,           /* ... in microseconds */
      1782000000000000000ull,        /* ... in nanoseconds */
      Uint64(INT64_MAX) - 1,
      Uint64(INT64_MAX),
      Uint64(INT64_MAX) + 1,         /* INT64_MIN as BIGINT */
      Uint64(INT64_MAX) + 2,
      Uint64(Int64(-8589934588000000000ll)), /* minus the largest TTL, ns */
      Uint64(Int64(-1782000000000ll)),
      Uint64(Int64(-1000)),
      Uint64(Int64(-1)), /* 2^64 - 1 as BIGINT UNSIGNED */
      MAXU - 1,
      MAXU - 1000,
      MAXU - 8589934588000000000ull,
  };
  /* as in the DATETIME2 test; the last one is RNIL - 1 plus the largest
     purge window, the biggest sum the data node can form */
  const Uint64 bttls[] = {0,     1,          3600,        86400,
                          2147483647, 4294967294u, 8589934588ull};
  const Uint32 unitss[] = {SEC, MS, US, NS, 7, 999999999};
  const Uint64 bnows[] = {0,
                          1,
                          1782000000ull,
                          1782000000000ull,
                          1782000000000000000ull,
                          Uint64(INT64_MAX),
                          Uint64(INT64_MAX) + 1,
                          MAXU - 1,
                          MAXU};
  for (Uint64 raw : values)
    for (Uint64 ttl : bttls)
      for (Uint32 units : unitss)
        for (int is_unsigned = 0; is_unsigned <= 1; is_unsigned++) {
          for (Uint64 now : bnows)
            check_bigint(raw, is_unsigned != 0, ttl, units, now);
          /* "now" around the expiry instant (mod 2^64 when it is outside
             of 64 bits: still a boundary of the arithmetic) */
          const Uint64 e = raw + (ttl * Uint64(units));
          for (Int64 d = -2; d <= 2; d++)
            check_bigint(raw, is_unsigned != 0, ttl, units, e + Uint64(d));
        }

  /* --- randomized sweep, biased to the boundaries --- */
  srand(20261217);
  for (int i = 0; i < 2000000; i++) {
    Uint64 raw;
    switch (rand() % 4) {
      case 0: /* one of the edge values, nudged */
        raw = values[rand() % NDB_ARRAY_SIZE(values)] +
              Uint64(Int64(rand() % 5 - 2));
        break;
      case 1: /* a realistic instant in a random unit */
        raw = Uint64(1500000000 + rand() % 600000000) *
              Uint64(unitss[rand() % 4]);
        break;
      default: /* any 64 bits */
        raw = rand64();
        break;
    }
    Uint64 ttl = bttls[rand() % NDB_ARRAY_SIZE(bttls)];
    if (rand() % 4 == 0) ttl = Uint64(rand() % 200000);
    const Uint32 units =
        (rand() % 4 == 0) ? Uint32(1 + (rand64() % NS))
                          : unitss[rand() % NDB_ARRAY_SIZE(unitss)];
    const bool is_unsigned = (rand() % 2) != 0;
    Uint64 now;
    switch (rand() % 3) {
      case 0: /* near this row's expiry */
        now = raw + (ttl * Uint64(units)) + Uint64(Int64(rand() % 7 - 3));
        break;
      case 1: /* a realistic clock in this unit */
        now = ttl_now_units(
            Uint64(1500000000 + rand() % 600000000) * Uint64(1000000) +
                Uint64(rand() % 1000000),
            units);
        break;
      default: /* any 64 bits */
        now = rand64();
        break;
    }
    check_bigint(raw, is_unsigned, ttl, units, now);
  }
}

TAPTEST(TtlExpiry) {
  /* ttl values: 0, tiny, sub-day, day, ~68y, Uint32 max-ish, RNIL-1 + max
     window (the biggest sum the kernel can form) */
  const Uint64 ttls[] = {0,          1,          3599,        86399,
                         86400,      2147483647, 4294967294u, 4294967295u,
                         8589934588ull};
  /* "now" absolute samples: epoch 0, 2001, 2026, 2038 wrap, 2106 (uint32 max) */
  const Int64 nows[] = {0, 1000000000, 1782000000, 2147483648ll, 4294967295ll};

  /* --- TIMESTAMP2 grid --- */
  const Uint32 rows[] = {0u, 1u, 999999999u, 2147483647u, 2147483648u,
                         4294967294u, 4294967295u};
  for (Uint32 row : rows)
    for (Uint64 ttl : ttls) {
      for (Int64 now : nows) check_ts2(row, ttl, now);
      /* now around the exact expiry boundary */
      Int64 e = (Int64)row + (Int64)ttl;
      for (Int64 d = -2; d <= 2; d++) check_ts2(row, ttl, e + d);
    }

  /* --- DATETIME2 edge dates (incl. degenerate zero-date / zero-in-date) --- */
  MYSQL_TIME dts[] = {
      mk(0, 0, 0, 0, 0, 0),        /* zero date */
      mk(0, 0, 0, 12, 30, 30),     /* zero date + time */
      mk(2009, 0, 0, 0, 0, 0),     /* zero month+day */
      mk(2009, 0, 15, 10, 0, 0),   /* zero month */
      mk(2009, 1, 0, 10, 0, 0),    /* zero day */
      mk(0, 1, 1, 0, 0, 0),        /* year 0 */
      mk(1, 1, 1, 0, 0, 0),        mk(999, 12, 31, 23, 59, 59),
      mk(1000, 1, 1, 0, 0, 0),     mk(1969, 12, 31, 23, 59, 59),
      mk(1970, 1, 1, 0, 0, 0),     mk(2024, 2, 29, 12, 0, 0), /* leap day */
      mk(2023, 2, 28, 23, 59, 59), mk(2026, 7, 7, 12, 0, 0),
      mk(2038, 1, 19, 3, 14, 8),   mk(2106, 2, 7, 6, 28, 15),
      mk(9998, 12, 31, 23, 59, 59), mk(9999, 12, 31, 23, 59, 59),
      mk(9999, 12, 31, 0, 0, 0),
  };
  for (const MYSQL_TIME &dt : dts)
    for (Uint64 ttl : ttls) {
      for (Int64 now : nows) check_dt2(dt, ttl, now);
      /* now around the exact linearized expiry boundary (map back to epoch) */
      Int64 e_epoch = dt_linear(dt) + (Int64)ttl - TTL_EPOCH_DAYNR * 86400;
      for (Int64 d = -2; d <= 2; d++) check_dt2(dt, ttl, e_epoch + d);
    }

  /* --- randomized sweep: all decodable field combos, boundary-biased --- */
  srand(20260707);
  for (int i = 0; i < 5000000; i++) {
    MYSQL_TIME dt = mk(rand() % 10000, rand() % 13, rand() % 32, rand() % 24,
                       rand() % 60, rand() % 60);
    Uint64 ttl = ttls[rand() % 9];
    if (rand() % 4 == 0) ttl = (Uint64)rand() % 200000;
    Int64 now;
    switch (rand() % 3) {
      case 0: /* near this row's expiry */
        now = dt_linear(dt) + (Int64)ttl - TTL_EPOCH_DAYNR * 86400 +
              (rand() % 7 - 3);
        break;
      case 1: /* realistic clock */
        now = 1500000000 + rand() % 600000000;
        break;
      default: /* anywhere a 32-bit clock can be */
        now = ((Int64)((Uint32)rand() * 2654435761u)) & 0xffffffffll;
        break;
    }
    check_dt2(dt, ttl, now);
    /* TS2 too */
    Uint32 row = (Uint32)rand() * 2654435761u;
    Int64 e = (Int64)row + (Int64)ttl;
    check_ts2(row, ttl, (rand() % 2) ? e + (rand() % 7 - 3) : now);
  }

  /* --- BIGINT TTL column --- */
  test_bigint();

  printf("checked=%lld mismatches=%lld -> %s\n", n_checked, n_mismatch,
         n_mismatch == 0 ? "BIT-EXACT" : "DIVERGENT");
  fflush(stdout); /* keep the diagnostics if OK() aborts */
  OK(n_mismatch == 0);
  return 1;
}
