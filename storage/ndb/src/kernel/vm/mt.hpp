/* Copyright (c) 2008, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2025, Hopsworks and/or its affiliates.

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
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA */

#ifndef ndb_mt_hpp
#define ndb_mt_hpp

#include <kernel_types.h>
#include <ndb_limits.h>
#include <portlib/NdbTick.h>
#include <SimulatedBlock.hpp>
#include <TransporterDefinitions.hpp>
#include <util/Bitmask.hpp>

#define JAM_FILE_ID 275

/**
 * Debug define to use when debugging scheduling between LDM groups
 * and Round robin groups.
 * Needs to be defined in SimulatedBlock.hpp as well to work.
 */
// #define DEBUG_SCHED_STATS 1

#define MAX_MAIN_THREADS 2  // except receiver
/*
  MAX_BLOCK_THREADS need not include the send threads since it's
  used to set size of arrays used by all threads that contains a
  job buffer and executes signals. The send threads only sends
  messages directed to other nodes and contains no blocks and
  executes thus no signals.
*/
#define MAX_BLOCK_THREADS (NDBMT_MAX_BLOCK_INSTANCES)

/**
 * The worst case is the single thread instance running the receive thread,
 * ldm thread, tc thread, main thread, rep thread. This contains the one
 * block instance plus the proxy block instance for each block. In addition
 * it contains the extra block instance used by PGMAN. Not all blocks have
 * proxy blocks, so this is overestimated, but this limit will work even
 * if all blocks are converted to using proxy blocks.
 */
#define MAX_INSTANCES_PER_THREAD ((2 * NO_OF_BLOCKS) + 1)

static_assert(MAX_BLOCK_THREADS == NDB_MAX_BLOCK_THREADS);

Uint32 mt_get_instance_count(Uint32 block);

/* Assign block instances to thread */
void mt_init_thr_map();
void mt_add_thr_map(Uint32 block, Uint32 instance);
void mt_finalize_thr_map();
#ifdef DEBUG_SCHED_STATS
void get_jbb_estimated_stats(Uint32, Uint32, Uint64**, Uint64**, Uint64**);
#endif
void prefetch_load_indicators(Uint32 *rr_groups, Uint32 rr_group);
Uint32 get_load_indicator(Uint32 dst);

void sendlocal(Uint32 self,
               struct SignalHeader *s,
               const Uint32 *data,
               const Uint32 secPtr[3]);
void sendprioa(Uint32 self, const struct SignalHeader *s, const Uint32 *data,
               const Uint32 secPtr[3]);
void senddelay(Uint32 thr_no, const struct SignalHeader *, Uint32 delay);
void mt_execSTOP_FOR_CRASH();

/**
 * Interface methods to SimulatedBlock for ndbtmd.
 */
Uint32 mt_get_thread_signal_id(Uint32 thr_no);
Uint32 mt_get_exec_thread_signal_id(Uint32 thr_no, Uint32 sender_thr_no);
Uint32 mt_map_api_node_to_recv_instance(NodeId);

/**
 * Memory sizing for Configuration::compute_static_overhead().
 *
 * mt_get_num_trp_ids_for_max_nodeid() is the formula the transporter id
 * indexed arrays are sized with (glob_num_trp_ids): the configured max
 * node id plus one, plus the node group multi transporter margin, capped
 * at the compile time ceiling MAX_NTRANSPORTERS. 0 (max node id not known)
 * gives the ceiling.
 *
 * mt_get_static_memory_usage() sums the mt.cpp allocations from the real
 * struct sizes: the thr_repository and send thread objects, one thr_data
 * per block thread, and the arrays that scale with the transporter ids
 * and the thread counts,
 * including TRPMAN's per transporter activity array (one instance per
 * receive thread).
 */
Uint32 mt_get_num_trp_ids_for_max_nodeid(Uint32 max_nodeid_plus_1);
Uint64 mt_get_static_memory_usage(Uint32 num_trp_ids, Uint32 num_block_threads,
                                  Uint32 num_recv_threads);
void mt_getSendBufferLevel(NodeId node,
                           BlockNumber bno,
                           SB_LevelType &level);
Uint32 mt_getEstimatedJobBufferLevel(Uint32 self);
bool mt_isEstimatedJobBufferLevelChanged(Uint32 self);
NDB_TICKS mt_getHighResTimer(Uint32 self);
void mt_setNoSend(Uint32 self, Uint32 val);
void mt_setNoSendTmp(Uint32 self, Uint32 val);
Uint32 mt_getNoSend(Uint32 self);
void mt_startChangeNeighbourNode();
void mt_setNeighbourNode(NodeId node);
void mt_endChangeNeighbourNode();
void mt_setWakeupThread(Uint32 self, Uint32 wakeup_instance);

Int32 mt_getTcDecrease();
Int32 mt_getRecvDecrease();
void mt_setTcQueryThreadDistance(Int32);
void mt_setRecvQueryThreadDistance(Int32);

/* The two setters return whether the value was taken: only a build with
 * DEBUG_SIGNAL_LOOP_TIME changes these limits in a running node. */
bool mt_setConfMaxSignalsPerJBBReceive(Uint32 max_signals_per_jbb_receive);
Uint32 mt_getMaxSignalsPerRunReceive();
bool mt_setMaxSignalsPerRunOwn(Uint32 max_signals);
Uint32 mt_getMaxSignalsPerRunOwn();
void mt_setConfMaxSignalsBeforeFlushOther(Uint32);
void mt_setConfMaxSignalsBeforeFlushTc(Uint32);
void mt_setConfMaxSignalsBeforeFlushReceiver(Uint32);
void mt_setConfMaxSignalsBeforeWakeupOther(Uint32);
void mt_setConfMaxSignalsBeforeWakeupTc(Uint32);
void mt_setConfMaxSignalsBeforeWakeupReceiver(Uint32);
void mt_setMaxNumExtendedDelay(Uint32);
void mt_setExtendDelay(Uint32);
Uint32 mt_getMaxSendDelay(void);
void mt_setMaxSendDelay(Uint32 max_send_delay);
void mt_setMinSendDelay(Uint32 min_send_delay);
void mt_setOverloadStatus(Uint32 self,
                         OverloadStatus new_status);
void mt_setNodeOverloadStatus(Uint32 self,
                             OverloadStatus new_status);
void mt_setSendNodeOverloadStatus(OverloadStatus new_status);
void mt_getPerformanceTimers(Uint32 self, Uint64 &micros_sleep,
                             Uint64 &spin_time, Uint64 &buffer_full_sleep,
                             Uint64 &micros_send);

Uint32 mt_getConfiguredSpintime(Uint32 self);
void mt_setSpintime(Uint32 self, Uint32 new_spintime);
Uint32 mt_getWakeupLatency(void);
void mt_setWakeupLatency(Uint32);

void mt_getThreadName(Uint32 self, char *name);
void mt_getThreadDescription(Uint32 self, char *desc);
void mt_getSendPerformanceTimers(Uint32 send_instance,
                                 Uint64 & exec_time,
                                 Uint64 & sleep_time,
                                 Uint64 & spin_time,
                                 Uint64 & user_time_os,
                                 Uint64 & kernel_time_os,
                                 Uint64 & elapsed_time_os);
Uint32 mt_getNumSendThreads();
Uint32 mt_getNumThreads();
void mt_flush_send_buffers(Uint32 self);
void mt_set_watchdog_counter(Uint32 self);
void mt_assign_recv_thread_new_trp(TrpId trp_id);
void mt_assign_multi_trps_to_send_threads();
bool mt_is_recv_thread_for_new_trp(Uint32 self, TrpId trp_id);
Uint32 mt_getMainThrmanInstance();
Uint32 mt_getRepThrmanInstance();

SendStatus mt_send_remote(Uint32 self, const SignalHeader *sh, Uint8 prio,
                          const Uint32 *data, NodeId nodeId,
                          const LinearSectionPtr ptr[3]);
SendStatus mt_send_remote(Uint32 self, const SignalHeader *sh, Uint8 prio,
                          const Uint32 *data, NodeId nodeId,
                          class SectionSegmentPool *thePool,
                          const SegmentedSectionPtr ptr[3]);
SendStatus mt_send_remote_over_all_links(Uint32 self, const SignalHeader *sh,
                                         Uint8 prio, const Uint32 *data,
                                         NodeId nodeId);

#ifdef ERROR_INSERT
void mt_set_delayed_prepare(Uint32 self);
#endif

/**
 * Lock/unlock pools for long signal section(s)
 */
void mt_section_lock();
void mt_section_unlock();

int mt_checkDoJob(Uint32 receiver_thread_idx);

/**
 * Get a bitset with a set bit for each thread holding an instance of any block
 * in blocks[], not looking at proxy block instances.
 */
Uint32 mt_get_threads_for_blocks_no_proxy(const Uint32 blocks[],
                                          BlockThreadBitmask &mask);

/**
 * Get a bitset with a set bit for each thread that given thread can send
 * signals too.
 */
Uint32 mt_get_addressable_threads(const Uint32 my_thr_no,
                                  BlockThreadBitmask &mask);

/**
 * wakeup thread running block
 */
void mt_wakeup(class SimulatedBlock *);

#ifdef VM_TRACE
/**
 * Assert that thread calling this function is "owner" of block instance
 */
void mt_assert_own_thread(class SimulatedBlock *);
#endif

/**
 * return list of references running in this thread
 */
Uint32 mt_get_blocklist(class SimulatedBlock *, Uint32 dst[], Uint32 len);

/**
 * return number of entries currently in short and long time queue
 */
Uint32 mt_get_short_time_queue_depth(Uint32 thr_no);
Uint32 mt_get_long_time_queue_depth(Uint32 thr_no);

struct ndb_thr_stat {
  Uint32 thr_no;
  Uint64 os_tid;
  const char *name;
  Uint64 loop_cnt;
  Uint64 exec_cnt;
  Uint64 wait_cnt;
  Uint64 local_sent_prioa;
  Uint64 local_sent_priob;
  Uint64 remote_sent_prioa;
  Uint64 remote_sent_priob;
};

void mt_get_thr_stat(class SimulatedBlock *, ndb_thr_stat *dst);

#define NUM_SPIN_INTERVALS 16
struct ndb_spin_stat {
  Uint32 m_sleep_longer_spin_time;
  Uint32 m_sleep_shorter_spin_time;
  Uint32 m_num_waits;
  Uint32 m_micros_sleep_times[NUM_SPIN_INTERVALS];
  Uint32 m_spin_interval_ns[NUM_SPIN_INTERVALS];
};

void mt_get_spin_stat(class SimulatedBlock *, ndb_spin_stat *dst);

void mt_set_spin_stat(class SimulatedBlock *, ndb_spin_stat *dst);

/**
 * Get TransporterReceiveHandle for a specific trpman instance
 *   Currently used for error insert that block/unblock traffic
 */
class TransporterReceiveHandle *mt_get_trp_receive_handle(unsigned instance);

/**
 * return receiver thread handling a particular node
 *   returned number is indexed from 0 and upwards to #receiver threads
 *   (or MAX_NODES is none)
 */
Uint32 mt_get_recv_thread_idx(TrpId trp_id);

/**
 * Number of valid transporter id slots, computed at startup from the
 * runtime configured max node id (see glob_num_trp_ids in mt.cpp).
 * Never exceeds MAX_NTRANSPORTERS. Blocks can use this to size
 * trp-id indexed structures from the actual configuration instead of
 * the compile-time ceiling.
 */
Uint32 mt_get_num_trp_ids();

#if defined(USE_INIT_GLOBAL_VARIABLES)
void mt_enable_global_variables(Uint32 self);
void mt_disable_global_variables(Uint32 self);
void mt_init_global_variables_ptr_instances(Uint32, void **, size_t);
void mt_init_global_variables_uint32_ptr_instances(Uint32, void **, size_t);
void mt_init_global_variables_uint32_instances(Uint32, void **, size_t);
void mt_init_global_variables_block(Uint32, class SimulatedBlock *);
#endif

#undef JAM_FILE_ID

#endif
