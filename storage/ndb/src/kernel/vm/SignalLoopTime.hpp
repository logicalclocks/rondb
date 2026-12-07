/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#ifndef SIGNAL_LOOP_TIME_HPP
#define SIGNAL_LOOP_TIME_HPP

/**
 * SignalLoopTime - the measured time of the signals of a loop that takes
 * real-time breaks (RONDB-1124).
 *
 * A loop over many rows or groups executes for a while, sends itself a
 * CONTINUEB and goes on when that arrives.  This measures, for each such
 * loop and each block thread:
 *
 * - the signals the loop executed in, the loops (rows, groups, keys or
 *   pages) they handled and the time they took by the clock, so the time
 *   of a signal and of a loop, next to the time the loop estimated for
 *   its work;
 * - a line through the signals, time = a + b * loops, when their loops
 *   differ enough: a is what a signal costs whatever it handles, b what
 *   one loop costs;
 * - the signals by their time, in classes of microseconds;
 * - for each CONTINUEB: the time from the end of the signal that sent it
 *   to its own start, and the signals the thread executed between the
 *   two.  A CONTINUEB that was the next signal the thread executed gives
 *   the cost of a real-time break outside the block: the way back to the
 *   scheduler and into the next signal.
 *
 * The flag is compiled in, not set at run time, and is not limited to
 * debug builds: the times of a debug build say nothing about a release
 * build.  With the flag off the macros below are empty and nothing of
 * this file is compiled.  It reads the clock twice a signal (once more
 * for a loop that starts inside the signal of another), about 30 ns
 * each.
 *
 * The flag also decides whether the limits that are measured with it can
 * be changed in a running node.  Only a build with the flag takes a new
 * value from these DUMP codes; any other build, so every production
 * binary, keeps its limits and says so in the node log:
 *
 *   2369    the time a loop over groups executes before its real-time
 *           break (DBLQH, aggLoopBreakNs)
 *   507     the signals of a round that goes on with the signals a
 *           thread sent to itself (mt.cpp, run_own_signals)
 *   103017  the signals a receive thread executes before it polls its
 *           sockets (mt.cpp, g_max_signals_per_run_receive)
 *
 * Use, in a block:
 *
 *   static thread_local SignalLoopStat t_stat[KINDS];   // under the flag
 *
 *   SIGNAL_LOOP_TIME_CONT(&t_stat[kind], signal);  where the CONTINUEB of
 *       the loop is dispatched, before anything is sent
 *   SIGNAL_LOOP_TIME(&t_stat[kind], signal);       where the loop is
 *       entered from another signal; nothing when the loop is entered
 *       from its own CONTINUEB, which is measured already
 *   SIGNAL_LOOP_TIME_ADD(loops, estimatedNs);      the loops handled
 *
 * Each of the first two declares an object that measures until the end
 * of its scope.  A loop that starts inside the signal of another loop
 * (the merge that goes on into redistribution) stops the clock of the
 * outer one for as long as it runs.  The counters belong to the thread
 * (thread_local), so a block instance prints and clears its thread's
 * (signalLoopTimePrint) from a signal of its own, a DUMP.
 *
 * A CONTINUEB is matched with the signal that sent it by the id the
 * thread gives every signal it executes: a signal carries the id of its
 * sender (theSendersSignalId).  It is matched only if that sender is the
 * last signal of the loop that ended in this thread, which it is unless
 * two loops of one kind run at once; the others are counted as not
 * matched.
 */

/* Uncomment for a build that measures and that takes the DUMP codes
 * above.  Never in a production binary. */
//#define DEBUG_SIGNAL_LOOP_TIME 1

#ifdef DEBUG_SIGNAL_LOOP_TIME

#include <ndb_global.h>
#include <BaseString.hpp>
#include <EventLogger.hpp>
#include <NdbTick.h>

#include "VMSignal.hpp"

/* The counters of one loop in one thread.  Plain data: a thread_local
 * array of it starts as zeros. */
struct SignalLoopStat {
  /* Signals by time: below 1, 2, 4, ... 256 microseconds, and above. */
  static constexpr Uint32 TimeClasses = 10;

  Uint64 m_signals;  // Signals the loop executed in
  Uint64 m_loops;    // Loops they handled
  Uint64 m_ns;       // Time they took
  Uint64 m_estNs;    // Time the loop estimated for them
  Uint64 m_maxNs;    // The longest of them
  Uint64 m_timeClass[TimeClasses];
  double m_loopsSq;  // Sum over the signals of loops * loops
  double m_loopsNs;  // Sum over the signals of loops * time

  Uint64 m_continued;     // Of the signals: came from a CONTINUEB
  Uint64 m_next;          // Of those: the next signal the thread executed
  Uint64 m_nextNs;        //   time from the sender's end to their start
  Uint64 m_nextMinNs;
  Uint64 m_nextMaxNs;
  Uint64 m_later;         // Of those: other signals executed between
  Uint64 m_laterNs;       //   time from the sender's end to their start
  Uint64 m_laterSignals;  //   the signals between

  /* The last signal of the loop that ended in this thread. */
  Uint64 m_endTicks;
  Uint32 m_endSignalId;
  bool m_endValid;
};

class SignalLoopTimer {
 public:
  SignalLoopTimer(SignalLoopStat *stat, const Signal *signal, bool continued)
      : m_stat(nullptr),
        m_outer(nullptr),
        m_ns(0),
        m_loops(0),
        m_estNs(0),
        m_signalId(0) {
    SignalLoopTimer *const outer = s_current;
    if (outer != nullptr && outer->m_stat == stat) {
      return;  // Inside a signal of this loop, which is measured already
    }
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    if (outer != nullptr) {
      /* The outer loop's clock stops while this one runs. */
      outer->m_ns += NdbTick_Elapsed(outer->m_start, now).nanoSec();
    }
    m_stat = stat;
    m_outer = outer;
    m_start = now;
    m_signalId = signal->header.theSignalId;
    s_current = this;

    if (continued) {
      stat->m_continued++;
      const Uint32 senderId = signal->header.theSendersSignalId;
      if (stat->m_endValid && stat->m_endSignalId == senderId) {
        const Uint64 gapNs =
            NdbTick_Elapsed(NDB_TICKS(stat->m_endTicks), now).nanoSec();
        /* Ids are given in the order of execution, and wrap. */
        const Uint32 between = m_signalId - senderId - 1;
        if (between == 0) {
          if (stat->m_next == 0 || gapNs < stat->m_nextMinNs) {
            stat->m_nextMinNs = gapNs;
          }
          if (gapNs > stat->m_nextMaxNs) {
            stat->m_nextMaxNs = gapNs;
          }
          stat->m_next++;
          stat->m_nextNs += gapNs;
        } else {
          stat->m_later++;
          stat->m_laterNs += gapNs;
          stat->m_laterSignals += between;
        }
        stat->m_endValid = false;  // One CONTINUEB a signal
      }
    }
  }

  ~SignalLoopTimer() {
    SignalLoopStat *const stat = m_stat;
    if (stat == nullptr) {
      return;
    }
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    m_ns += NdbTick_Elapsed(m_start, now).nanoSec();

    stat->m_signals++;
    stat->m_loops += m_loops;
    stat->m_ns += m_ns;
    stat->m_estNs += m_estNs;
    if (m_ns > stat->m_maxNs) {
      stat->m_maxNs = m_ns;
    }
    Uint32 timeClass = 0;
    for (Uint64 us = m_ns / 1000;
         us != 0 && timeClass < SignalLoopStat::TimeClasses - 1; us >>= 1) {
      timeClass++;
    }
    stat->m_timeClass[timeClass]++;
    stat->m_loopsSq += double(m_loops) * double(m_loops);
    stat->m_loopsNs += double(m_loops) * double(m_ns);

    stat->m_endTicks = now.getUint64();
    stat->m_endSignalId = m_signalId;
    stat->m_endValid = true;

    s_current = m_outer;
    if (m_outer != nullptr) {
      m_outer->m_start = now;  // The outer loop's clock runs again
    }
  }

  SignalLoopTimer(const SignalLoopTimer &) = delete;
  SignalLoopTimer &operator=(const SignalLoopTimer &) = delete;

  /* Loops handled, and the time the loop estimated for them, by the loop
   * whose signal the thread is executing.  Nothing outside one. */
  static void add(Uint64 loops, Uint64 estNs) {
    SignalLoopTimer *const timer = s_current;
    if (timer != nullptr) {
      timer->m_loops += loops;
      timer->m_estNs += estNs;
    }
  }

 private:
  /* The innermost timer that measures in this thread. */
  static inline thread_local SignalLoopTimer *s_current = nullptr;

  SignalLoopStat *m_stat;    // nullptr: this object measures nothing
  SignalLoopTimer *m_outer;  // The loop whose signal this one started in
  NDB_TICKS m_start;         // When the clock was started last
  Uint64 m_ns;               // Time measured before m_start
  Uint64 m_loops;
  Uint64 m_estNs;
  Uint32 m_signalId;
};

/**
 * Print the counters of one loop of the executing thread to the node log
 * and clear them.  Nothing for a loop that executed no signal.  Returns
 * whether it printed.
 */
static inline bool signalLoopTimePrint(const char *block, Uint32 instance,
                                       Uint32 threadId, const char *loop,
                                       SignalLoopStat *stat) {
  const Uint64 signals = stat->m_signals;
  if (signals == 0) {
    return false;
  }
  const Uint64 loops = stat->m_loops;
  char head[96];
  BaseString::snprintf(head, sizeof(head), "Loop time %s(%u) thr %u %s:",
                       block, instance, threadId, loop);

  char est[48];
  est[0] = 0;
  if (stat->m_estNs != 0 && loops != 0) {
    BaseString::snprintf(est, sizeof(est), " (estimated %llu)",
                         stat->m_estNs / loops);
  }
  g_eventLogger->info(
      "%s %llu signals, %llu loops, %llu.%llu a signal; %llu us: %llu ns a"
      " signal, %llu ns a loop%s, longest %llu ns",
      head, signals, loops, loops / signals, (loops * 10 / signals) % 10,
      stat->m_ns / 1000, stat->m_ns / signals,
      (loops != 0) ? stat->m_ns / loops : Uint64(0), est, stat->m_maxNs);

  /* The line through the signals, when their loops differ by a tenth of
   * the average or more (standard deviation); else it says nothing. */
  if (signals >= 20) {
    const double n = double(signals);
    const double sumLoops = double(loops);
    const double sumNs = double(stat->m_ns);
    const double spread = n * stat->m_loopsSq - sumLoops * sumLoops;
    if (spread >= 0.01 * sumLoops * sumLoops && spread > 0.0) {
      const double perLoop = (n * stat->m_loopsNs - sumLoops * sumNs) / spread;
      const double perSignal = (sumNs - perLoop * sumLoops) / n;
      g_eventLogger->info("%s line through the signals: %lld ns a signal"
                          " + %lld ns a loop",
                          head, (long long)perSignal, (long long)perLoop);
    }
  }

  g_eventLogger->info(
      "%s signals by time in us: <1: %llu, <2: %llu, <4: %llu, <8: %llu,"
      " <16: %llu, <32: %llu, <64: %llu, <128: %llu, <256: %llu,"
      " >=256: %llu",
      head, stat->m_timeClass[0], stat->m_timeClass[1], stat->m_timeClass[2],
      stat->m_timeClass[3], stat->m_timeClass[4], stat->m_timeClass[5],
      stat->m_timeClass[6], stat->m_timeClass[7], stat->m_timeClass[8],
      stat->m_timeClass[9]);

  if (stat->m_continued != 0) {
    const Uint64 next = stat->m_next;
    const Uint64 later = stat->m_later;
    g_eventLogger->info(
        "%s %llu from a CONTINUEB: %llu were the thread's next signal, %llu"
        " ns after the sender's end (least %llu, most %llu); %llu came"
        " after %llu.%llu other signals, %llu ns after; %llu not matched",
        head, stat->m_continued, next,
        (next != 0) ? stat->m_nextNs / next : Uint64(0), stat->m_nextMinNs,
        stat->m_nextMaxNs, later,
        (later != 0) ? stat->m_laterSignals / later : Uint64(0),
        (later != 0) ? (stat->m_laterSignals * 10 / later) % 10 : Uint64(0),
        (later != 0) ? stat->m_laterNs / later : Uint64(0),
        stat->m_continued - next - later);
  }

  memset(stat, 0, sizeof(*stat));
  return true;
}

#define SIGNAL_LOOP_TIME(stat, signal) \
  SignalLoopTimer signalLoopTimer((stat), (signal), false)
#define SIGNAL_LOOP_TIME_CONT(stat, signal) \
  SignalLoopTimer signalLoopTimer((stat), (signal), true)
#define SIGNAL_LOOP_TIME_ADD(loops, estNs) \
  SignalLoopTimer::add((loops), (estNs))

#else

#define SIGNAL_LOOP_TIME(stat, signal) do { } while (0)
#define SIGNAL_LOOP_TIME_CONT(stat, signal) do { } while (0)
#define SIGNAL_LOOP_TIME_ADD(loops, estNs) do { } while (0)

#endif

#endif
