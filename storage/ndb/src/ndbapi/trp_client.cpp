/*
   Copyright (c) 2010, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2024, Hopsworks and/or its affiliates.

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

#include "trp_client.hpp"
#include <new>
#include <EventLogger.hpp>
#include "TransporterFacade.hpp"
#include "util/require.h"

trp_client::trp_client()
    : m_blockNo(~Uint32(0)),
      m_facade(nullptr),
      m_locked_for_poll(false),
      m_is_receiver_thread(false),
      m_mutex(nullptr),
      m_poll(),
      m_enabled_trps_mask(),
      m_send_trps_mask(),
      m_send_trps_cnt(0),
      m_num_trp_ids(0),
      m_send_trps_list(nullptr),
      m_send_buffers(nullptr),
      m_flushed_trps_mask() {
  m_mutex = NdbMutex_Create();
  // The local trp_client::m_send_buffers[] are 'flushed' to the
  // global TransporterFacade:::m_send_buffers[].
  // -> Both need to be able to handle the same 'MAX_TRPS'
  static_assert(trp_client::MAX_TRPS == TransporterFacade::MAX_TRPS);
  // m_send_buffers/m_send_trps_list are allocated on demand, sized by
  // the transporter ids actually used (see ensure_send_buffer_capacity)
}

trp_client::~trp_client() {
  close();
  NdbMutex_Destroy(m_mutex);

  m_mutex = nullptr;
  assert(m_send_trps_cnt == 0);
  assert(m_locked_for_poll == false);
  delete[] m_send_buffers;
  delete[] m_send_trps_list;
}

/**
 * Grow m_send_buffers[]/m_send_trps_list[] to cover 'trp_id'.
 * Called under m_mutex (same protection as all buffer accesses).
 * Growth is rare: it happens the first time this client sends to a
 * transporter id beyond the current capacity, after which the arrays
 * stay at that size for the lifetime of the client.
 *
 * Returns false if memory could not be allocated. This is called from
 * getWritePtr(), a TransporterRegistry send callback with a defined
 * out-of-resources contract (*error = SEND_BUFFER_FULL), so it must
 * not throw: a std::bad_alloc would unwind through prepareSend() and
 * NDB API code that releases trp_client::m_mutex by explicit
 * unlock()/complete_poll() rather than RAII, leaking the mutex.
 */
bool trp_client::ensure_send_buffer_capacity(TrpId trp_id) {
  require(trp_id < MAX_TRPS);
  Uint32 new_num = (m_num_trp_ids == 0) ? 16 : 2 * m_num_trp_ids;
  if (new_num <= trp_id) new_num = trp_id + 8;
  if (new_num > MAX_TRPS) new_num = MAX_TRPS;

  TFBuffer *new_buffers = new (std::nothrow) TFBuffer[new_num];
  if (unlikely(new_buffers == nullptr)) {
    return false;
  }
  TrpId *new_list = new (std::nothrow) TrpId[new_num];
  if (unlikely(new_list == nullptr)) {
    delete[] new_buffers;
    return false;
  }
  for (Uint32 i = 0; i < m_num_trp_ids; i++) {
    new_buffers[i] = m_send_buffers[i];
  }
  /* Distinct trp ids with pending data never exceed the id capacity */
  assert(m_send_trps_cnt <= m_num_trp_ids);
  for (Uint32 i = 0; i < m_send_trps_cnt; i++) {
    new_list[i] = m_send_trps_list[i];
  }
  delete[] m_send_buffers;
  delete[] m_send_trps_list;
  m_send_buffers = new_buffers;
  m_send_trps_list = new_list;
  m_num_trp_ids = new_num;
  return true;
}

trp_client::PollQueue::PollQueue()
    : m_waiting(PQ_IDLE),
      m_locked(false),
      m_poll_owner(false),
      m_poll_queue(false),
      m_prev(nullptr),
      m_next(nullptr),
      m_condition(nullptr) {
  m_condition = NdbCondition_Create();
}

trp_client::PollQueue::~PollQueue() {
  /**
   * Require that trp_client user
   * doesn't destroy object when holding any locks.
   */
  if (unlikely(m_waiting != PQ_IDLE || m_locked == true ||
               m_poll_owner == true || m_poll_queue == true ||
               m_next != nullptr || m_prev != nullptr)) {
    g_eventLogger->info(
        "ERR: ::~PollQueue: Deleting trp_clnt in use:"
        " waiting %d locked %u poll_owner %u poll_queue %u next %p prev %p",
        m_waiting, m_locked, m_poll_owner, m_poll_queue, m_next, m_prev);
    require(false);
  }
  NdbCondition_Destroy(m_condition);
  m_condition = nullptr;
}

Uint32 trp_client::open(TransporterFacade *tf, int blockNo) {
  Uint32 res = 0;
  assert(m_enabled_trps_mask.isclear());
  assert(m_facade == nullptr);
  if (m_facade == nullptr) {
    m_facade = tf;

    /* Initially allowed to communicate with the already enabled TF-trps*/
    m_enabled_trps_mask.assign(m_facade->m_enabled_trps_mask);

    res = tf->open_clnt(this, blockNo);
    if (res != 0) {
      m_blockNo = refToBlock(res);
    } else {
      m_facade = nullptr;
    }
  }
  return res;
}

NodeId trp_client::getOwnNodeId() const { return m_facade->theOwnId; }

void trp_client::close() {
  if (m_facade) {
    m_facade->close_clnt(this);

    m_facade = nullptr;
    m_blockNo = ~Uint32(0);
  }
  m_enabled_trps_mask.clear();
}

/**
 * Initial setup of the transporters having their send buffers enabled.
 * Callback from TransporterFacade::open_clnt' called above.
 *
 * Protected by having the 'm_mutex' locked
 */
void trp_client::set_enabled_send(const ClientTrpBitmask &trps) {
  assert(NdbMutex_Trylock(m_mutex) != 0);
  m_enabled_trps_mask.assign(trps);
}

/**
 * Enable/disable of trp_client sending.
 *
 * Protected by either locking the m_mutex, or being 'parked'
 * in the inactive poll queue (is_locked_for_poll())
 *
 * Called from TransporterFacade when TF enable/disable
 * its own 'global' send buffers.
 *
 * When disabling the send_buffers any buffered data is also
 * discarded. The TransportRegistry 'protocol' also requires
 * isSendEnabled() to be checked before attempting to allocate
 * send buffers (getWritePtr() / updateWritePtr).
 *
 * No WritePtr allocation should be attempted from a disabled send buffer.
 * Furthermore, finding pending send data to flush for a disabled send
 * buffer will indicate a concurrency control problem. (Asserted)
 */
void trp_client::enable_send(TrpId trp) {
  assert(m_poll.m_locked || NdbMutex_Trylock(m_mutex) != 0);
  m_enabled_trps_mask.set(trp);
}

void trp_client::disable_send(TrpId trp) {
  assert(m_poll.m_locked || NdbMutex_Trylock(m_mutex) != 0);
  if (m_send_trps_mask.get(trp)) {
    /* A bit in m_send_trps_mask is only ever set by getWritePtr() after
       the arrays have grown to cover 'trp', so the index is in bounds.
       (A disconnect *before* the first send arrives here with the mask
       bit clear and must not index the possibly empty arrays.) */
    assert(trp < m_num_trp_ids);
    // Discard any buffered data to disabled transporter.
    TFBuffer *b = m_send_buffers + trp;
    TFBufferGuard g0(*b);
    m_facade->m_send_buffer.release_list(b->m_head);
    b->clear();
  }
  m_enabled_trps_mask.clear(trp);
}

/**
 * The client has to 'poll' the transporter in order to receive
 * its result. The call to ::do_poll() should be encapsulate with
 * a ::prepare_poll() - ::complete_poll() pair.
 */
void trp_client::prepare_poll() {
  NdbMutex_Lock(m_mutex);
  assert(m_poll.m_locked == false);
  assert(m_poll.m_poll_queue == false);
  assert(m_poll.m_waiting == trp_client::PollQueue::PQ_IDLE);
  assert(has_unflushed_sends() == false);  // Flushed prior to poll-wait
  m_poll.m_locked = true;
}

void trp_client::do_poll(Uint32 to) {
  assert(m_poll.m_locked == true);
  assert(m_poll.m_poll_queue == false);
  assert(m_poll.m_waiting == trp_client::PollQueue::PQ_IDLE);
  m_facade->do_poll(this, to);
}

void trp_client::complete_poll() {
  assert(m_poll.m_locked == true);
  assert(m_poll.m_poll_queue == false);
  assert(m_poll.m_waiting == trp_client::PollQueue::PQ_IDLE);
  /**
   * Ensure any signals sent by receiver/poll owner has been
   * flushed to the global Transporter buffers.
   * The send thread will eventually send the transporter buffers.
   */
  assert(has_unflushed_sends() == false);
  m_poll.m_locked = false;
  NdbMutex_Unlock(m_mutex);
}

/**
 * Send to the set of 'transporters' this client has produced messages to.
 * We either try to do the send immediately ourself if 'forceSend',
 * or we may choose an adaptive approach where (part of) the send
 * may be ofloaded to the send thread.
 */
int
trp_client::do_forceSend(bool forceSend) {
  (void)forceSend;
  flush_send_buffers();

  /**
   * AdaptiveSendThreshold 0 (the default) favours latency: always send at
   * once.  N > 0 favours throughput: while N or more threads waited for
   * replies within the last 10 ms, sends follow the adaptive rules.
   */
  const Uint32 threshold = m_facade->get_adaptive_send_threshold();
  if (threshold == 0 || m_facade->m_use_poll_waiters < threshold) {
    m_facade->try_send_all(m_flushed_trps_mask);
  } else {
    m_facade->do_send_adaptive(m_flushed_trps_mask);
  }
  m_flushed_trps_mask.clear();

  /**
   * Note that independent of whether we 'forceSend' or not, we *did*
   * send. Possibly with a small delay though, if we did the send
   * with assist from the send thread. However, that is the same
   * whether the send was 'forced' or 'adaptive'
   *
   * So we always return '1' -> 'did_send'
   */
  return 1;
}

/**
 * Append the private client send buffers to the
 * TransporterFacade lists of prepared send buffers.
 * The TransporterFacade may then send these whenever
 * it find convenient.
 *
 * Build an aggregated bitmap 'm_flushed_trps_mask'
 * of transporters this client has flushed messages to.
 * Client must ensure that the messages to these transporters
 * are force-sent before it starts waiting for any reply.
 *
 * Need to be called with the 'm_mutex' held
 */
void trp_client::flush_send_buffers() {
  assert(m_poll.m_locked);
  const Uint32 cnt = m_send_trps_cnt;
  for (Uint32 i = 0; i < cnt; i++) {
    const TrpId trp = m_send_trps_list[i];
    assert(m_send_trps_mask.get(trp));
    assert(m_enabled_trps_mask.get(trp));
    TFBuffer *b = m_send_buffers + trp;
    TFBufferGuard g0(*b);
    m_facade->flush_send_buffer(trp, b);
    b->clear();
  }
  m_flushed_trps_mask.bitOR(m_send_trps_mask);
  m_send_trps_cnt = 0;
  m_send_trps_mask.clear();
}

/**
 * The 'safe' sendSignal() methods has to be used instead of the
 * other sendSignal methods when a reply signal has to be
 * sent by the client getting a signal 'delivered'.
 *
 * See 'is_poll_owner_thread()'-comments for more details.
 */
int trp_client::safe_noflush_sendSignal(const NdbApiSignal *signal,
                                        Uint32 nodeId) {
  // This thread must be the poll owner
  assert(m_facade->is_poll_owner_thread());
  return m_facade->m_poll_owner->raw_sendSignal(signal, nodeId);
}

int trp_client::safe_noflush_sendSignal(const NdbApiSignal *signal,
                                        Uint32 nodeId,
                                        const LinearSectionPtr ptr[3],
                                        Uint32 secs) {
  // This thread must be the poll owner
  assert(m_facade->is_poll_owner_thread());
  return m_facade->m_poll_owner->raw_sendSignal(signal, nodeId, ptr, secs);
}

int trp_client::safe_sendSignal(const NdbApiSignal *signal, Uint32 nodeId) {
  int res;
  if ((res = safe_noflush_sendSignal(signal, nodeId)) != -1) {
    m_facade->m_poll_owner->flush_send_buffers();
  }
  return res;
}

int trp_client::safe_sendSignal(const NdbApiSignal *signal, Uint32 nodeId,
                                const LinearSectionPtr ptr[3], Uint32 secs) {
  int res;
  if ((res = safe_noflush_sendSignal(signal, nodeId, ptr, secs)) != -1) {
    m_facade->m_poll_owner->flush_send_buffers();
  }
  return res;
}

/**
 * ::isSendEnabled() and get-/updateWritePtr()
 *
 * We assume (and assert) that TransporterRegistry::prepareSend()
 * check whether a transporter is 'isSendEnabled()' before allocating send
 * buffer for a transporter send by calling getWritePtr() - updateWritePtr().
 *
 * Requires the 'm_mutex' to be held prior to calling these functions
 */
bool trp_client::isSendEnabled(TrpId trp_id) const {
  assert(m_poll.m_locked);
  return m_enabled_trps_mask.get(trp_id);
}

Uint32 *trp_client::getWritePtr(TrpId trp_id, Uint32 lenBytes,
                                Uint32 prio [[maybe_unused]],
                                Uint32 max_use [[maybe_unused]],
                                SendStatus *error) {
  assert(prio == 1 /* JBB */);
  assert(isSendEnabled(trp_id));

  if (unlikely(trp_id >= m_num_trp_ids)) {
    if (unlikely(!ensure_send_buffer_capacity(trp_id))) {
      /* Out of memory while growing the send buffer arrays: report it
         through the callback's defined out-of-resources contract. The
         caller (TransporterRegistry::prepareSendTemplate()) retries and
         eventually reports the send buffer as full. */
      *error = SEND_BUFFER_FULL;
      return nullptr;
    }
  }
  TFBuffer *b = m_send_buffers + trp_id;
  TFBufferGuard g0(*b);
  bool found = m_send_trps_mask.get(trp_id);
  if (likely(found)) {
    TFPage *page = b->m_tail;
    assert(page != nullptr);
    if (page->m_bytes + page->m_start + lenBytes <= page->max_data_bytes()) {
      return (Uint32 *)(page->m_data + page->m_start + page->m_bytes);
    }
  } else {
    const Uint32 cnt = m_send_trps_cnt;
    /* The list holds distinct trp ids, each < m_num_trp_ids, so when a
       new id is appended cnt < m_num_trp_ids must hold: the heap write
       below is in bounds. */
    assert(cnt < m_num_trp_ids);
    m_send_trps_mask.set(trp_id);
    m_send_trps_list[cnt] = trp_id;
    m_send_trps_cnt = cnt + 1;
  }

  if (unlikely(lenBytes > TFPage::max_data_bytes())) {
    *error = SEND_MESSAGE_TOO_BIG;
  } else {
    TFPage *page = m_facade->alloc_sb_page(trp_id);
    if (likely(page != nullptr)) {
      page->init();

      if (b->m_tail == nullptr) {
        assert(!found);
        b->m_head = page;
        b->m_tail = page;
      } else {
        assert(found);
        assert(b->m_head != nullptr);
        b->m_tail->m_next = page;
        b->m_tail = page;
      }
      return (Uint32 *)(page->m_data);
    }
    *error = SEND_BUFFER_FULL;
  }

  if (b->m_tail == nullptr) {
    assert(!found);
    m_send_trps_mask.clear(trp_id);
    m_send_trps_cnt--;
  } else {
    assert(found);
  }

  return nullptr;
}

Uint32 trp_client::updateWritePtr(TrpId trp_id, Uint32 lenBytes,
                                  Uint32 prio [[maybe_unused]]) {
  assert(prio == 1 /* JBB */);
  /* By contract updateWritePtr() follows a successful getWritePtr(),
     which grew the arrays to cover 'trp_id'. */
  assert(trp_id < m_num_trp_ids);
  TFBuffer *b = m_send_buffers + trp_id;
  TFBufferGuard g0(*b);
  assert(m_send_trps_mask.get(trp_id));
  assert(b->m_head != nullptr);
  assert(b->m_tail != nullptr);

  TFPage *page = b->m_tail;
  assert(page->m_bytes + lenBytes <= page->max_data_bytes());
  page->m_bytes += lenBytes;
  b->m_bytes_in_buffer += lenBytes;
  return b->m_bytes_in_buffer;
}

/**
 * This is the implementation used by the NDB API. I update the
 * current send buffer size every time a thread gets the send mutex and
 * links their buffers to the common pool of buffers. I recalculate the
 * buffer size also every time a send on th etransporter has been completed.
 *
 * The values we read here are read unprotected, the idea is that the
 * value reported from here should only used for guidance. So it should
 * only implement throttling, it should not completely stop send activities,
 * merely delay it. So the harm in getting an inconsistent view of data
 * should not be high. Also we expect measures of slowing down to occur
 * at a fairly early stage, so not close to when the buffers are filling up.
 */
/**
void
trp_client::getSendBufferLevel(TrpId trp_id, SB_LevelType &level)
{
  Uint32 current_send_buffer_size =
m_facade->get_current_send_buffer_size(trp_id); Uint64 tot_send_buffer_size =
    m_facade->m_send_buffer.get_total_send_buffer_size();
  Uint64 tot_used_send_buffer_size =
    m_facade->m_send_buffer.get_total_used_send_buffer_size();
  Uint64 max_node_send_buffer_size =
    (Uint64)m_facade->get_registry()->getSendBufferSize(node);
  calculate_send_buffer_level(current_send_buffer_size,
                              max_node_send_buffer_size,
                              tot_send_buffer_size,
                              tot_used_send_buffer_size,
                              0,
                              level);
  return;
}
**/

bool trp_client::forceSend(TrpId) {
  do_forceSend();
  return true;
}

#include "NdbImpl.hpp"

PollGuard::PollGuard(NdbImpl &impl) {
  m_clnt = &impl;
  m_waiter = &impl.theWaiter;
  m_clnt->prepare_poll();
  m_complete_poll_called = false;
}

/*
  This is a common routine for possibly forcing the send of buffered signals
  and receiving response the thread is waiting for. It is designed to be
  useful from:
  1) PK, UK lookups using the asynchronous interface
     This routine uses the wait_for_input routine instead since it has
     special end conditions due to the asynchronous nature of its usage.
  2) Scans
  3) dictSignal
  It uses a NdbWaiter object to wait on the events and this object is
  linked into the conditional wait queue. Thus this object contains
  a reference to its place in the queue.

  It replaces the method receiveResponse previously used on the Ndb object
*/
int PollGuard::wait_n_unlock(int wait_time, Uint32 nodeId, Uint32 state,
                             bool forceSend) {
  int ret_val;
  m_waiter->set_node(nodeId);
  m_waiter->set_state(state);
  NDB_TICKS start_time;
  ret_val= wait_for_input_in_loop(wait_time,
                                  forceSend,
                                  &start_time);
  unlock_and_signal();
  return ret_val;
}

int PollGuard::wait_scan(int wait_time,
                         Uint32 nodeId,
                         bool forceSend,
                         NDB_TICKS *start_time,
                         bool quiet)
{
  m_waiter->set_node(nodeId);
  m_waiter->set_state(WAIT_SCAN);
  return wait_for_input_in_loop(wait_time,
                                forceSend,
                                start_time,
                                quiet);
}

/**
 * RONDB-1124 (ronsql_release_plan.md B2): wait_scan() for the waits that
 * Ndb::setStatementLimits() limits, those for the results of a scan.
 * Without limits it is wait_scan(maxWaitMs) on m_start_time, as before.
 *
 * With limits it waits in slices that end at the deadline, of at most
 * STMT_CANCEL_POLL_MS while a cancel flag is set, and returns
 * WAIT_SCAN_DEADLINE or WAIT_SCAN_CANCELLED when one has passed.  The
 * slices keep the old rule, that the wait fails (-1) after maxWaitMs
 * without a TC_HBREP.  wait_scan() restarts its clock at every call, and
 * a TC_HBREP sets m_start_time, which as wait_scan()'s clock would also
 * stretch a slice past the deadline.  So each slice waits on a clock of
 * its own, with m_start_time set to the slice's start, and a changed
 * m_start_time after it is the time of a TC_HBREP in that slice.  The
 * TC_HBREP is handled under the client lock, which the caller's
 * PollGuard holds outside the poll.  The slices wait quietly: the end of
 * one is not a timeout of the wait, and a VM_TRACE build printed two
 * lines on ndbout for each (in ronsql_cli, among the result).
 */
int NdbImpl::wait_scan_limited(PollGuard &guard, int maxWaitMs,
                               Uint32 nodeId, bool forceSend) {
  if (likely(m_stmt_deadline_ms == 0 && m_stmt_cancel == nullptr)) {
    return guard.wait_scan(maxWaitMs, nodeId, forceSend, &m_start_time);
  }
  NDB_TICKS quietSince = NdbTick_getCurrentTicks();
  for (;;) {
    if (m_stmt_cancel != nullptr &&
        m_stmt_cancel->load(std::memory_order_acquire)) {
      return WAIT_SCAN_CANCELLED;
    }
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    /* -1: no time limit, as in wait_for_input_in_loop(). */
    Int64 sliceMs = 60 * 1000;
    if (maxWaitMs >= 0) {
      sliceMs = Int64(maxWaitMs) -
                Int64(NdbTick_Elapsed(quietSince, now).milliSec());
      if (sliceMs <= 0) {
        return -1;  // maxWaitMs without a TC_HBREP, as wait_scan()
      }
    }
    if (m_stmt_deadline_ms != 0) {
      const Uint64 nowMs = NdbTick_CurrentMillisecond();
      if (nowMs >= m_stmt_deadline_ms) {
        return WAIT_SCAN_DEADLINE;
      }
      const Uint64 leftMs = m_stmt_deadline_ms - nowMs;
      if (Uint64(sliceMs) > leftMs) sliceMs = Int64(leftMs);
    }
    if (m_stmt_cancel != nullptr && sliceMs > STMT_CANCEL_POLL_MS) {
      sliceMs = STMT_CANCEL_POLL_MS;
    }
    m_start_time = now;
    NDB_TICKS sliceStart;
    const int ret = guard.wait_scan(int(sliceMs), nodeId, forceSend,
                                    &sliceStart, true /* quiet */);
    if (ret != -1) {
      return ret;  // woken (0) or node failure (-2)
    }
    if (NdbTick_Compare(m_start_time, now) != 0) {
      quietSince = m_start_time;  // a TC_HBREP came in this slice
    }
  }
}

void PollGuard::flush_send() {
  m_clnt->do_forceSend(true);
}

int PollGuard::wait_for_input_in_loop(int max_wait_ms,
                                      bool forceSend,
                                      NDB_TICKS *start_time,
                                      bool quiet)
{
  int ret_val;
  m_clnt->do_forceSend(forceSend);

  *start_time = NdbTick_getCurrentTicks();
  int remain_wait_ms = max_wait_ms;
#ifdef VM_TRACE
  const bool verbose = !quiet && (m_waiter->get_state() != WAIT_EVENT);
#else
  (void)quiet;
#endif
  do {
    int maxsleep = (max_wait_ms == -1) ? 60 * 1000 : remain_wait_ms;
    DBUG_EXECUTE_IF("ndb_simulate_nodefail", {
      if (maxsleep > 10) maxsleep = 10;
    });
    wait_for_input(maxsleep);

    const NDB_TICKS now = NdbTick_getCurrentTicks();
    m_clnt->recordWaitTimeNanos(NdbTick_Elapsed(*start_time,now).nanoSec());
    Uint32 state= m_waiter->get_state();

    DBUG_EXECUTE_IF("ndb_simulate_nodefail", {
      DBUG_PRINT("info",
                 ("Simulating node failure while waiting for response"));
      state = WAIT_NODE_FAILURE;
    });

    if (likely(state == NO_WAIT)) {
      return 0;
    } else if (state == WAIT_NODE_FAILURE) {
      ret_val = -2;
      m_waiter->set_state(NO_WAIT);
      break;
    }
    if (max_wait_ms == -1) {
#ifdef NOT_USED
      ndbout << "Waited WAITFOR_RESPONSE_TIMEOUT, continuing wait" << endl;
#endif
      continue;
    }
    remain_wait_ms = max_wait_ms -
      (int)NdbTick_Elapsed(*start_time,now).milliSec();

    if (remain_wait_ms <= 0) {
#ifdef VM_TRACE
      if (verbose) {
        ndbout << "Time-out state is " << m_waiter->get_state() << endl;
      }
#endif
      m_waiter->set_state(WST_WAIT_TIMEOUT);
      ret_val = -1;
      break;
    }
    /**
     * Ensure no reply-signals sent by receivers remains unflushed.
     */
    assert(m_clnt->has_unflushed_sends() == false);
  } while (1);
#ifdef VM_TRACE
  if (verbose) {
    ndbout << "ERR: receiveResponse - theImpl->theWaiter.m_state = ";
    ndbout << m_waiter->get_state() << endl;
  }
#endif
  return ret_val;
}

void PollGuard::wait_for_input(int wait_time) { m_clnt->do_poll(wait_time); }

void PollGuard::unlock_and_signal() {
  if (!m_complete_poll_called) {
    m_clnt->complete_poll();
    m_complete_poll_called = true;
  }
}
