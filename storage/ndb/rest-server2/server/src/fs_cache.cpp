/*
 * Copyright (C) 2024, 2025 Hopsworks AB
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

#include "fs_cache.hpp"
#include "config_structs.hpp"
#include "ndb_event_utils.hpp"
#include "pk_data_structs.hpp"
#include "rdrs_dal.hpp"
#include "feature_store/feature_store.h"
#include "rdrs_rondb_connection_pool.hpp"
#include "ndb_api_helper.hpp"
#include "db_operations/pk/common.hpp"

#include <iostream>
#include <memory>
#include <mutex>
#include <openssl/evp.h>
#include <unordered_map>
#include <functional>
#include <algorithm>
#include <NdbThread.h>
#include <NdbApi.hpp>
#include <util/require.h>
#include <util/rondb_hash.hpp>
#include <EventLogger.hpp>

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_FS 1
//#define DEBUG_FS_THREAD 1
//#define DEBUG_FS_TIME 1
//#define DEBUG_FS_METADATA 1
#endif

#ifdef DEBUG_FS_METADATA
#define DEB_FS_METADATA(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_FS_METADATA(...) do { } while (0)
#endif

#ifdef DEBUG_FS
#define DEB_FS(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_FS(...) do { } while (0)
#endif

#ifdef DEBUG_FS_THREAD
#define DEB_FS_THREAD(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_FS_THREAD(...) do { } while (0)
#endif

#ifdef DEBUG_FS_TIME
#define DEB_FS_TIME(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_FS_TIME(...) do { } while (0)
#endif

#ifndef DEBUG_FS_THREAD
#define CLEANUP_SLEEP_TIME 10
#else
#define CLEANUP_SLEEP_TIME 1000
#endif
extern EventLogger *g_eventLogger;
extern RDRSRonDBConnectionPool *rdrsRonDBConnectionPool;

/* How long a failure to load metadata is cached. It keeps requests for a
 * feature view that does not exist from all reading RonDB, but a temporary
 * error must not stay, and neither must the entries of names that nobody asks
 * for again. The API key cache keeps invalid keys as long. */
static constexpr Uint64 INVALID_ENTRY_TTL_MS = 5000;

FSMetadataCache *g_fs_metadata_cache = nullptr;

/* Guards the g_fs_metadata_cache global against the reconnect listener
 * below. Held only across the null check and the flag set, NEVER across the
 * delete in stop_fs_cache(): ~FSMetadataCache joins the cache and event
 * watcher threads, and those threads are exactly the ones that can be
 * inside the listener, so holding it there would deadlock. The request path
 * does not take it - it must not serialize on a lock that exists for
 * start/stop, and drogon is quit before the cache is stopped. */
static std::mutex fsCacheMutex;

/* On reconnection the event watcher must release its metadata Ndb object
 * (it holds a live event subscription) or the connection teardown cannot
 * converge. TE_CLUSTER_FAILURE delivery alone is not reliable enough.
 *
 * Fires from any thread that returns a metadata Ndb object with a
 * cluster-unavailability status - including, while the process is shutting
 * down, this cache's own threads - so the global must not be read
 * unsynchronized: stop_fs_cache() could otherwise free the cache between
 * the null check and the call. */
static void fs_cache_reconnect_listener() {
  std::lock_guard<std::mutex> guard(fsCacheMutex);
  if (g_fs_metadata_cache != nullptr) {
    g_fs_metadata_cache->force_reconnect();
  }
}

void start_fs_cache() {
  FSMetadataCache *cache = new FSMetadataCache();
  require(cache != nullptr);
  {
    /* Publish before starting the threads: fs_key_thread_main reads the
     * global. */
    std::lock_guard<std::mutex> guard(fsCacheMutex);
    g_fs_metadata_cache = cache;
  }
  DEB_FS("FS Metadata Cache started: %p", cache);
  RDRSRonDBConnection::RegisterReconnectListener(fs_cache_reconnect_listener);
  cache->start_fs_cache_thread();
}

extern "C" void* fs_key_thread_main(void *thr_arg) {
  errno = 0;
  Uint64 key_cache_id = (Uint64)thr_arg;
  Uint32 id = Uint32(key_cache_id);
  g_fs_metadata_cache->cache_entry_updater(id);
  return nullptr;
}

void FSMetadataCache::start_fs_cache_thread() {
  for (Uint64 i = 0; i < NUM_FS_CACHES; i++) {
    m_first_cache_entry[i] = nullptr;
    m_last_cache_entry[i] = nullptr;
    NdbThread *thread = NdbThread_Create(fs_key_thread_main,
                                         (void**)i,
                                          1024 * 1024,
                                          "FS Key Cache thread",
                                          NDB_THREAD_PRIO_LOW);
    require(thread != nullptr);
    m_cache_threads[i] = thread;
  }
  return;
}

void stop_fs_cache() {
  FSMetadataCache *cache = nullptr;
  {
    /* Once the global is null again under the lock, no listener holds a
     * reference to the cache and none can obtain one, so destroying it
     * outside the lock is safe. */
    std::lock_guard<std::mutex> guard(fsCacheMutex);
    cache = g_fs_metadata_cache;
    g_fs_metadata_cache = nullptr;
  }
  DEB_FS("FS Metadata Cache stopped: %p", cache);
  delete cache;
}

/*
 * Delete an entry that no request can find or holds: unregister the Avro
 * schemas of its complex features and free it.
 */
static void fs_cache_delete_entry(FSCacheEntry *entry) {
  if (entry->m_data != nullptr) {
    for (std::pair<const std::string, metadata::AvroDecoder> &feature :
         entry->m_data->complexFeatures) {
      feature.second.unregister_with_go_layer();
    }
  }
  delete entry;
}

void fs_cache_dec_ref_count(char *cache_entry) {
  if (cache_entry) {
    FSCacheEntry *cacheEntry = (FSCacheEntry*)cache_entry;
    /* The release of the last reference to an entry that left the cache
     * while it was in use deletes it (FSCacheEntry::m_unlinked).  The
     * decrement is made under m_waitLock, where the cache checks for
     * references before it unlinks an entry. */
    NdbMutex_Lock(cacheEntry->m_waitLock);
    bool last = (--cacheEntry->m_ref_count == 0) && cacheEntry->m_unlinked;
    NdbMutex_Unlock(cacheEntry->m_waitLock);
    if (last) {
      fs_cache_delete_entry(cacheEntry);
    }
  }
}

FSMetadataCache::FSMetadataCache() : m_fs_cache() {
  m_is_thread_running = false;
  m_event_watcher_thread = nullptr;
  m_event_name = "RDRS_FV_EVT_" + generate_event_uuid();
  for (Uint64 i = 0; i < NUM_FS_CACHES; i++) {
    m_rwLock[i] = NdbMutex_Create();
    m_queueLock[i] = NdbMutex_Create();
    m_cache_threads[i] = nullptr;
  }
  DEB_FS("rwLock: %p, queueLock: %p", m_rwLock[0], m_queueLock[0]);
  m_sleepLock = NdbMutex_Create();
  m_sleepCond = NdbCondition_Create();
}

void FSMetadataCache::cleanup() {
  /* Start by waking all threads */
  DEB_FS("Cleanup started");
  NdbMutex_Lock(m_sleepLock);
  for (int i = 0; i < NUM_FS_CACHES; i++)
    NdbMutex_Lock(m_rwLock[i]);
  m_stopped = true;
  NdbCondition_Broadcast(m_sleepCond);
  NdbMutex_Unlock(m_sleepLock);
  for (int i = 0; i < NUM_FS_CACHES; i++)
    NdbMutex_Unlock(m_rwLock[i]);

  /* Wait for all objects to complete cleanup */
  for (int i = 0; i < NUM_FS_CACHES; i++) {
    NdbMutex_Lock(m_rwLock[i]);
    while (m_fs_cache[i].size() > 0) {
#ifdef DEBUG_FS
      Uint32 fs_cache_size = (Uint32)m_fs_cache[i].size();
#endif
      NdbMutex_Unlock(m_rwLock[i]);
      DEB_FS("m_fs_cache[%d].size() = %u", i, fs_cache_size);
      NdbSleep_MilliSleep(CLEANUP_SLEEP_TIME);
      NdbMutex_Lock(m_rwLock[i]);
    }
    NdbMutex_Unlock(m_rwLock[i]);
  }
  while (true) {
    NdbMutex_Lock(m_sleepLock);
    if (m_is_thread_running) {
      NdbMutex_Unlock(m_sleepLock);
    } else {
      NdbMutex_Unlock(m_sleepLock);
      break;
    }
  }
  /* Wait for all threads to finish and destroy their handles */
  for (int i = 0; i < NUM_FS_CACHES; i++) {
    if (m_cache_threads[i] != nullptr) {
      NdbThread_WaitFor(m_cache_threads[i], nullptr);
      NdbThread_Destroy(&m_cache_threads[i]);
      m_cache_threads[i] = nullptr;
    }
  }
  if (m_event_watcher_thread != nullptr) {
    NdbThread_WaitFor(m_event_watcher_thread, nullptr);
    NdbThread_Destroy(&m_event_watcher_thread);
    m_event_watcher_thread = nullptr;
  }
  DEB_FS("Cleanup finished");
}

metadata::FeatureViewMetadata* fs_metadata_cache_get(
  const std::string &fs_key,
  FSCacheEntry** entry,
  bool create) {
  return g_fs_metadata_cache->get_fs_metadata(fs_key, entry, create);
}

void fs_metadata_update_cache(
  metadata::FeatureViewMetadata *data,
  FSCacheEntry* entry,
  std::shared_ptr<RestErrorCode> errorCode) {
  return g_fs_metadata_cache->update_cache(data, entry, errorCode);
}

const metadata::AvroDecoder* fs_cache_get_complex_feature_decoder(
  const std::string &fsName,
  const std::string &fgTable,
  const std::string &featureName,
  FSCacheEntry** entry) {
  *entry = nullptr;
  if (g_fs_metadata_cache == nullptr) {
    return nullptr;
  }
  return g_fs_metadata_cache->get_complex_feature_decoder(fsName,
                                                          fgTable,
                                                          featureName,
                                                          entry);
}

/*
 * RONDB-1135: the m_complex_features key of feature featureName of the
 * feature group with online table fgTable in feature store fsName.  NUL
 * separated, identifiers contain no NUL.
 */
static std::string complex_feature_key(const std::string &fsName,
                                       const std::string &fgTable,
                                       const std::string &featureName) {
  std::string key;
  key.reserve(fsName.size() + fgTable.size() + featureName.size() + 2);
  key.append(fsName).push_back('\0');
  key.append(fgTable).push_back('\0');
  key.append(featureName);
  return key;
}

/*
 * Call f(key, decoder) for each complex feature that data has a
 * registered Avro decoder for.  The online table of version v of feature
 * group fg is "<fg>_<v>", in the database named after its feature store.
 */
template <typename F>
static void for_each_complex_feature(const metadata::FeatureViewMetadata *data,
                                     F f) {
  if (data->complexFeatures.empty()) {
    return;
  }
  for (const metadata::FeatureGroupFeatures &fgf : data->featureGroupFeatures) {
    const std::string fgTable =
      fgf.featureGroupName + "_" + std::to_string(fgf.featureGroupVersion);
    for (const metadata::FeatureMetadata &feature : fgf.features) {
      auto it = data->complexFeatures.find(
        metadata::GetFeatureIndexKeyByFeature(feature));
      if (it != data->complexFeatures.end()) {
        f(complex_feature_key(fgf.featureStoreName, fgTable, feature.name),
          &it->second);
      }
    }
  }
}

void FSMetadataCache::index_complex_features(FSCacheEntry *entry,
                                             Uint32 key_cache_id) {
  if (entry->m_data == nullptr) {
    return;
  }
  for_each_complex_feature(entry->m_data,
    [&](std::string &&key, const metadata::AvroDecoder *decoder) {
      m_complex_features[key_cache_id].emplace(
        std::move(key), ComplexFeatureRef{entry, decoder});
    });
}

void FSMetadataCache::unindex_complex_features(FSCacheEntry *entry,
                                               Uint32 key_cache_id) {
  if (entry->m_data == nullptr) {
    return;
  }
  auto &index = m_complex_features[key_cache_id];
  for_each_complex_feature(entry->m_data,
    [&](std::string &&key, const metadata::AvroDecoder *) {
      auto range = index.equal_range(key);
      for (auto it = range.first; it != range.second; ++it) {
        if (it->second.entry == entry) {
          index.erase(it);
          break;
        }
      }
    });
}

const metadata::AvroDecoder*
FSMetadataCache::get_complex_feature_decoder(const std::string &fsName,
                                             const std::string &fgTable,
                                             const std::string &featureName,
                                             FSCacheEntry **entry) {
  *entry = nullptr;
  const std::string key = complex_feature_key(fsName, fgTable, featureName);
  for (Uint32 i = 0; i < NUM_FS_CACHES; i++) {
    NdbMutex_Lock(m_rwLock[i]);
    if (m_stopped) {
      NdbMutex_Unlock(m_rwLock[i]);
      return nullptr;
    }
    auto range = m_complex_features[i].equal_range(key);
    for (auto it = range.first; it != range.second; ++it) {
      FSCacheEntry *cacheEntry = it->second.entry;
      // Same reference taking as get_fs_metadata.  An evicted entry has
      // left the index; an indexed entry is IS_VALID unless a reload
      // failed.
      NdbMutex_Lock(cacheEntry->m_waitLock);
      if (cacheEntry->m_state == FSCacheEntry::IS_VALID) {
        cacheEntry->m_ref_count++;
        const metadata::AvroDecoder *decoder = it->second.decoder;
        NdbMutex_Unlock(cacheEntry->m_waitLock);
        NdbMutex_Unlock(m_rwLock[i]);
        *entry = cacheEntry;
        return decoder;
      }
      NdbMutex_Unlock(cacheEntry->m_waitLock);
    }
    NdbMutex_Unlock(m_rwLock[i]);
  }
  return nullptr;
}

metadata::FeatureViewMetadata*
FSMetadataCache::get_fs_metadata(const std::string &fs_key,
                                 FSCacheEntry** entry,
                                 bool create) {
  *entry = nullptr;
#if (NUM_FS_CACHES == 1)
  Uint32 hash = 0;
#else
  Uint32 hash = rondb_xxhash_std(fs_key.c_str(), fs_key.size());
#endif
  Uint32 key_cache_id = hash & (NUM_FS_CACHES - 1);
  NdbMutex_Lock(m_rwLock[key_cache_id]);
  if (m_stopped) {
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    DEB_FS("FS Metadata cache shutdown, Line: %u", __LINE__);
    return nullptr;
  }
  auto it = m_fs_cache[key_cache_id].find(fs_key);

  if (it == m_fs_cache[key_cache_id].end()) {
    if (create) {
      *entry = allocate_empty_cache_entry(fs_key, key_cache_id);
    }
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    DEB_FS("FS Key not found, Line: %u", __LINE__);
    return nullptr;
  }
  auto cacheEntry = it->second;
  NdbMutex_Lock(cacheEntry->m_waitLock);
  NdbMutex_Unlock(m_rwLock[key_cache_id]);
  cacheEntry->m_ref_count++;
  if (cacheEntry->m_state == FSCacheEntry::IS_INVALID) {
#ifdef DEBUG_FS
    int ref_count = cacheEntry->m_ref_count;
#endif
    NdbMutex_Unlock(cacheEntry->m_waitLock);
    DEB_FS("FS Key found invalid, Line: %u, refCount: %d",
             __LINE__, ref_count);
    require(cacheEntry->m_errorCode != nullptr);
    *entry = cacheEntry;
    return nullptr;
  }
  while (cacheEntry->m_state == FSCacheEntry::IS_FILLING) {
    NdbCondition_Wait(cacheEntry->m_waitCond, cacheEntry->m_waitLock);
  }
  if (cacheEntry->m_state == FSCacheEntry::IS_INVALID) {
#ifdef DEBUG_FS
    int ref_count = cacheEntry->m_ref_count;
#endif
    NdbMutex_Unlock(cacheEntry->m_waitLock);
    DEB_FS("FS Key found invalid, Line: %u, refCount: %d",
            __LINE__, ref_count);
    require(cacheEntry->m_errorCode != nullptr);
    *entry = cacheEntry;
    return nullptr;
  }
  require(cacheEntry->m_state == FSCacheEntry::IS_VALID);
#ifdef DEBUG_FS
  {
    int ref_count = cacheEntry->m_ref_count;
    DEB_FS("Key: %s returned, refCount: %d",
           cacheEntry->m_key.c_str(), ref_count);
  }
#endif
  *entry = cacheEntry;
  metadata::FeatureViewMetadata *data = cacheEntry->m_data;
  NdbMutex_Unlock(cacheEntry->m_waitLock);
  return data;
}

FSCacheEntry*
FSMetadataCache::allocate_empty_cache_entry(
  const std::string &fs_key,
  const Uint32 key_cache_id) {

  auto newCacheEntry = new FSCacheEntry();
  if (newCacheEntry == nullptr) {
    DEB_FS("FS Key create CacheEntry failed, Line: %u", __LINE__);
    return nullptr;
  }
  DEB_FS("FS Key %s inserted in cache with refCount: 1", fs_key.c_str());
  // Start with ref_count=1 so the entry stays alive while we release the
  // lock and do the slow DB fetch below.  Decremented back to 0 after the
  // entry state is set to IS_VALID/IS_INVALID.
  newCacheEntry->m_ref_count = 1;
  newCacheEntry->m_key_cache_id = key_cache_id;
  newCacheEntry->m_key = fs_key;
  m_fs_cache[key_cache_id][fs_key] = newCacheEntry;

  NdbMutex_Lock(m_queueLock[key_cache_id]);
  insert_last(newCacheEntry, key_cache_id);
  NdbMutex_Unlock(m_queueLock[key_cache_id]);
  return newCacheEntry;
}

void FSMetadataCache::update_cache(
  metadata::FeatureViewMetadata *data,
  FSCacheEntry* entry,
  std::shared_ptr<RestErrorCode> errorCode) {
  /**
   * The cache could be in cleanup state, we only check for cleanup
   * state when retrieving from the cache, most likely a shutdown should
   * not happen while we are retrieving from the database the feature
   * store metadata. Even if it happens the cleanup isn't completed until
   * the use of this cached metadata is completed.
   */

  NdbMutex_Lock(entry->m_waitLock);
  entry->m_data = data;
  entry->m_errorCode = errorCode;
  if (data != nullptr) {
#ifdef DEBUG_FS_METADATA
    DEB_FS_METADATA("Key %s have metadata",
                    entry->m_key.c_str());
#endif
    entry->m_state = FSCacheEntry::IS_VALID;
    DEB_FS("FS Key create CacheEntry succeeded, valid, Line: %u", __LINE__);
  } else {
    DEB_FS("FS Key create CacheEntry succeeded, invalid, Line: %u", __LINE__);
    set_invalid(entry);
  }
#ifdef DEBUG_FS
  {
    int ref_count = entry->m_ref_count;
    DEB_FS("Key: %s set refCount to %d",
           entry->m_key.c_str(), ref_count);
  }
#endif
  NdbCondition_Broadcast(entry->m_waitCond);
  NdbMutex_Unlock(entry->m_waitLock);
  if (data != nullptr) {
    /* m_rwLock is taken before m_waitLock everywhere, so index after
     * releasing the latter.  The caller holds a reference on the entry,
     * so it is not deleted in between.  An entry evicted while it was
     * loaded has left m_fs_cache and is not indexed. */
    NdbMutex_Lock(m_rwLock[entry->m_key_cache_id]);
    if (!entry->m_unlinked) {
      index_complex_features(entry, entry->m_key_cache_id);
    }
    NdbMutex_Unlock(m_rwLock[entry->m_key_cache_id]);
  }
  return;
}

void FSMetadataCache::insert_last(FSCacheEntry *entry, Uint32 key_cache_id) {
  entry->m_next_cache_entry = nullptr;
  entry->m_prev_cache_entry = m_last_cache_entry[key_cache_id];
  if (m_first_cache_entry[key_cache_id] == nullptr) {
    m_first_cache_entry[key_cache_id] = entry;
  } else {
    m_last_cache_entry[key_cache_id]->m_next_cache_entry = entry;
  }
  m_last_cache_entry[key_cache_id] = entry;
}

void FSMetadataCache::remove_entry(FSCacheEntry *entry, Uint32 key_cache_id) {
  if (entry == m_first_cache_entry[key_cache_id]) {
    assert(entry->m_prev_cache_entry == nullptr);
    m_first_cache_entry[key_cache_id] = entry->m_next_cache_entry;
    if (entry->m_next_cache_entry != nullptr) {
      entry->m_next_cache_entry->m_prev_cache_entry = nullptr;
    } else {
      m_last_cache_entry[key_cache_id] = nullptr;
    }
  } else if (entry == m_last_cache_entry[key_cache_id]) {
    assert(entry->m_next_cache_entry == nullptr);
    assert(entry->m_prev_cache_entry != nullptr);
    entry->m_prev_cache_entry->m_next_cache_entry = nullptr;
    m_last_cache_entry[key_cache_id] = entry->m_prev_cache_entry;
  } else {
    entry->m_next_cache_entry->m_prev_cache_entry = entry->m_prev_cache_entry;
    entry->m_prev_cache_entry->m_next_cache_entry = entry->m_next_cache_entry;
  }
  entry->m_next_cache_entry = nullptr;
  entry->m_prev_cache_entry = nullptr;
}

/* The caller holds the m_waitLock of the entry */
void FSMetadataCache::set_invalid(FSCacheEntry *entry) {
  const Uint32 key_cache_id = entry->m_key_cache_id;
  entry->m_state = FSCacheEntry::IS_INVALID;
  entry->m_invalid_since = NdbTick_getCurrentTicks();
  NdbMutex_Lock(m_queueLock[key_cache_id]);
  m_invalid_keys[key_cache_id].emplace_back(entry->m_key,
                                            entry->m_invalid_since);
  NdbMutex_Unlock(m_queueLock[key_cache_id]);
}

static bool invalid_entry_expired(NDB_TICKS invalid_since) {
  return NdbTick_Elapsed(invalid_since, NdbTick_getCurrentTicks())
           .milliSec() >= INVALID_ENTRY_TTL_MS;
}

/* The next request for a removed key loads the metadata again */
void FSMetadataCache::remove_expired_invalid_entries(Uint32 key_cache_id) {
  auto &invalid_keys = m_invalid_keys[key_cache_id];
  std::vector<std::string> expired_keys;
  NdbMutex_Lock(m_queueLock[key_cache_id]);
  while (!invalid_keys.empty() &&
         invalid_entry_expired(invalid_keys.front().second)) {
    expired_keys.push_back(std::move(invalid_keys.front().first));
    invalid_keys.pop_front();
  }
  NdbMutex_Unlock(m_queueLock[key_cache_id]);

  for (const std::string &key : expired_keys) {
    // Lock and unlock for each key, requests need m_rwLock too
    NdbMutex_Lock(m_rwLock[key_cache_id]);
    auto it = m_fs_cache[key_cache_id].find(key);
    if (it == m_fs_cache[key_cache_id].end()) {
      NdbMutex_Unlock(m_rwLock[key_cache_id]);
      continue;
    }
    FSCacheEntry *entry = it->second;
    NdbMutex_Lock(entry->m_waitLock);
    if (entry->m_state != FSCacheEntry::IS_INVALID ||
        !invalid_entry_expired(entry->m_invalid_since)) {
      // Loaded since, or invalid again and then in the queue once more
      NdbMutex_Unlock(entry->m_waitLock);
      NdbMutex_Unlock(m_rwLock[key_cache_id]);
      continue;
    }
    // Requests that hold the entry keep it until they release it
    bool unused = unlink_entry(entry, key_cache_id);
    NdbMutex_Unlock(entry->m_waitLock);
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    DEB_FS("Invalid FS Key %s removed", key.c_str());
    if (unused) {
      fs_cache_delete_entry(entry);
    }
  }
}

void FSMetadataCache::cache_entry_updater(Uint32 key_cache_id) {
  m_is_thread_running = true;
  while (true) {
    NdbMutex_Lock(m_sleepLock);
    if (!m_stopped)
      NdbCondition_WaitTimeout(m_sleepCond,
                               m_sleepLock,
                               1000);
    bool stopped = m_stopped;
    NdbMutex_Unlock(m_sleepLock);

    if (!stopped) {
      remove_expired_invalid_entries(key_cache_id);
      continue;
    }

    // Shutdown: drain all cache entries with ref_count == 0
    NdbMutex_Lock(m_rwLock[key_cache_id]);
    FSCacheEntry* first_entry = m_first_cache_entry[key_cache_id];
    if (first_entry != nullptr) {
      NdbMutex_Lock(first_entry->m_waitLock);
      if (first_entry->m_ref_count == 0) {
        DEB_FS("FS Key %s deleted (shutdown)", first_entry->m_key.c_str());
        m_fs_cache[key_cache_id].erase(first_entry->m_key);
        unindex_complex_features(first_entry, key_cache_id);
        if (first_entry->m_data != nullptr &&
            first_entry->m_data->complexFeatures.size() != 0) {
          for (auto& [key, val] : first_entry->m_data->complexFeatures) {
            val.unregister_with_go_layer();
          }
        }
        NdbMutex_Unlock(m_rwLock[key_cache_id]);
        NdbMutex_Lock(m_queueLock[key_cache_id]);
        remove_entry(first_entry, key_cache_id);
        NdbMutex_Unlock(m_queueLock[key_cache_id]);
        NdbMutex_Unlock(first_entry->m_waitLock);
        delete first_entry;
        continue;
      }
      NdbMutex_Unlock(first_entry->m_waitLock);
    } else {
      // No more cache entries — shutdown complete
      NdbMutex_Unlock(m_rwLock[key_cache_id]);
      NdbMutex_Lock(m_sleepLock);
      m_is_thread_running = false;
      NdbMutex_Unlock(m_sleepLock);
      DEB_FS("Stop FS cache thread");
      return;
    }
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
  }
}

void FSMetadataCache::load_single_feature_view(const std::string &fsName,
                                               const std::string &fvName,
                                               int fvVersion) {
  std::string cacheKey =
    metadata::getFeatureViewCacheKey(fsName, fvName, fvVersion);

#if (NUM_FS_CACHES == 1)
  Uint32 key_cache_id = 0;
#else
  Uint32 hash = rondb_xxhash_std(cacheKey.c_str(), cacheKey.size());
  Uint32 key_cache_id = hash & (NUM_FS_CACHES - 1);
#endif

  NdbMutex_Lock(m_rwLock[key_cache_id]);
  if (m_stopped) {
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    return;
  }
  auto existing_it = m_fs_cache[key_cache_id].find(cacheKey);
  if (existing_it != m_fs_cache[key_cache_id].end()) {
    auto *existing = existing_it->second;
    NdbMutex_Lock(existing->m_waitLock);
    if (existing->m_state != FSCacheEntry::IS_INVALID) {
      // Entry is IS_VALID or IS_FILLING — nothing to do
      NdbMutex_Unlock(existing->m_waitLock);
      NdbMutex_Unlock(m_rwLock[key_cache_id]);
      DEB_FS("Feature view %s already cached, skipping", cacheKey.c_str());
      return;
    }
    // IS_INVALID entry (a load that failed, e.g. a request for the view
    // before it was inserted) — remove it so we can reload fresh metadata.
    // Requests that hold it keep it until they release it; skipping the
    // reload then left the view answered with the old error until its next
    // INSERT event.
    bool unused = unlink_entry(existing, key_cache_id);
    NdbMutex_Unlock(existing->m_waitLock);
    if (unused) {
      fs_cache_delete_entry(existing);
    }
  }

  // Release the lock before doing the slow metadata fetch. We intentionally
  // do NOT create a cache entry here: if the load fails (e.g., dependent rows
  // not yet inserted), we simply return without caching the error. The
  // lazy-load path triggered by actual requests will retry later.
  NdbMutex_Unlock(m_rwLock[key_cache_id]);

  auto [data, errorCode] =
    metadata::GetFeatureViewMetadata(fsName, fvName, fvVersion);

  if (data == nullptr) {
    g_eventLogger->warning("[FS Cache] Failed to preload feature view %s: %s",
                           cacheKey.c_str(),
                           errorCode ? errorCode->ToString().c_str()
                                     : "unknown error");
    DEB_FS("Preload failed for %s, not caching error", cacheKey.c_str());
    return;
  }

  // Load succeeded — insert into cache if no one else created an entry
  // while we were loading.
  NdbMutex_Lock(m_rwLock[key_cache_id]);
  if (m_stopped) {
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    delete data;
    return;
  }
  auto race_it = m_fs_cache[key_cache_id].find(cacheKey);
  if (race_it != m_fs_cache[key_cache_id].end()) {
    // Someone else (lazy-load or parallel preload) already created an entry.
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    delete data;
    DEB_FS("Feature view %s populated by another path, discarding",
           cacheKey.c_str());
    return;
  }

  auto *newEntry = new FSCacheEntry();
  newEntry->m_ref_count = 0;
  newEntry->m_key_cache_id = key_cache_id;
  newEntry->m_key = cacheKey;
  newEntry->m_data = data;
  newEntry->m_errorCode = nullptr;
  newEntry->m_state = FSCacheEntry::IS_VALID;
  m_fs_cache[key_cache_id][cacheKey] = newEntry;
  index_complex_features(newEntry, key_cache_id);

  NdbMutex_Lock(m_queueLock[key_cache_id]);
  insert_last(newEntry, key_cache_id);
  NdbMutex_Unlock(m_queueLock[key_cache_id]);
  NdbMutex_Unlock(m_rwLock[key_cache_id]);

  DEB_FS("Preloaded feature view: %s", cacheKey.c_str());
}

void FSMetadataCache::preload_all_feature_views() {
  Feature_View_Entry *entries = nullptr;
  int count = 0;
  RS_Status status = find_all_feature_views(&entries, &count);
  if (status.http_code != SUCCESS) {
    g_eventLogger->warning(
      "[FS Cache] Failed to scan feature_view table: %s", status.message);
    return;
  }

  Uint32 num_threads =
    globalConfigs.featureStore.featureStoreMetadataCache.preloadThreads;
  if (num_threads <= 1 || count <= 1) {
    num_threads = 1;
    for (int i = 0; i < count; i++) {
      char fs_name_buf[FEATURE_STORE_NAME_SIZE];
      RS_Status rs = find_feature_store_data(entries[i].feature_store_id,
                                             fs_name_buf);
      if (rs.http_code != SUCCESS) {
        g_eventLogger->warning(
          "[FS Cache] Failed to resolve feature store id %d, "
          "skipping fv id %d",
          entries[i].feature_store_id, entries[i].id);
        continue;
      }
      std::string fsName(fs_name_buf);
      std::string fvName(entries[i].name);
      int fvVersion = entries[i].version;
      load_single_feature_view(fsName, fvName, fvVersion);
    }
  } else {
    if (num_threads > (Uint32)count) {
      num_threads = (Uint32)count;
    }
    std::vector<std::thread> threads;
    threads.reserve(num_threads);
    for (Uint32 t = 0; t < num_threads; t++) {
      threads.emplace_back([this, entries, count, t, num_threads]() {
        for (int i = (int)t; i < count; i += (int)num_threads) {
          char fs_name_buf[FEATURE_STORE_NAME_SIZE];
          RS_Status rs = find_feature_store_data(
            entries[i].feature_store_id, fs_name_buf);
          if (rs.http_code != SUCCESS) {
            g_eventLogger->warning(
              "[FS Cache] Failed to resolve feature store id %d, "
              "skipping fv id %d",
              entries[i].feature_store_id, entries[i].id);
            continue;
          }
          std::string fsName(fs_name_buf);
          std::string fvName(entries[i].name);
          int fvVersion = entries[i].version;
          load_single_feature_view(fsName, fvName, fvVersion);
        }
      });
    }
    for (auto &th : threads) {
      th.join();
    }
  }
  free(entries);
  g_eventLogger->info("[FS Cache] Preloaded %d feature views using %u threads",
                      count, num_threads);
}

extern "C" void* fs_event_thread_main(void *arg) {
  errno = 0;
  ((FSMetadataCache*)arg)->event_watcher_job();
  return nullptr;
}

void FSMetadataCache::start_event_watcher() {
  m_event_watcher_thread = NdbThread_Create(fs_event_thread_main,
                                             (NDB_THREAD_ARG *)this,
                                             128 * 1024,
                                             "FS Cache Event",
                                             NDB_THREAD_PRIO_LOW);
  if (m_event_watcher_thread == nullptr) {
    g_eventLogger->warning(
      "[FS Cache] Failed to start event watcher thread");
  }
}

void FSMetadataCache::evict_entry(const std::string &cacheKey) {
#if (NUM_FS_CACHES == 1)
  Uint32 key_cache_id = 0;
#else
  Uint32 hash = rondb_xxhash_std(cacheKey.c_str(), cacheKey.size());
  Uint32 key_cache_id = hash & (NUM_FS_CACHES - 1);
#endif

  NdbMutex_Lock(m_rwLock[key_cache_id]);
  auto it = m_fs_cache[key_cache_id].find(cacheKey);
  if (it == m_fs_cache[key_cache_id].end()) {
    NdbMutex_Unlock(m_rwLock[key_cache_id]);
    return;
  }
  FSCacheEntry *entry = it->second;
  /*
   * An entry in use or being loaded leaves the cache as well.  The requests
   * that hold it finish with what they have, a request that waits for its
   * load gets the result of that load, and the next request loads the view
   * again.  Such an entry used to stay in the cache, marked invalid with
   * "Feature view was deleted": a view deleted and inserted again (a DELETE
   * and an INSERT event, an epoch or more apart) was answered as deleted
   * until the INSERT event was handled, and for good when a request held
   * the entry as it was.
   */
  NdbMutex_Lock(entry->m_waitLock);
  bool unused = unlink_entry(entry, key_cache_id);
  NdbMutex_Unlock(entry->m_waitLock);
  NdbMutex_Unlock(m_rwLock[key_cache_id]);
  if (unused) {
    fs_cache_delete_entry(entry);
  }
}

bool FSMetadataCache::unlink_entry(FSCacheEntry *entry, Uint32 key_cache_id) {
  m_fs_cache[key_cache_id].erase(entry->m_key);
  unindex_complex_features(entry, key_cache_id);
  // Remove from the linked list while m_rwLock is held, so that
  // cache_entry_updater does not find the entry via m_first_cache_entry.
  NdbMutex_Lock(m_queueLock[key_cache_id]);
  remove_entry(entry, key_cache_id);
  NdbMutex_Unlock(m_queueLock[key_cache_id]);
  if (entry->m_ref_count > 0) {
    entry->m_unlinked = true;
    return false;
  }
  return true;
}

void FSMetadataCache::event_watcher_job() {
  const char *EVENT_NAME = m_event_name.c_str();
  bool first_connect = true;
  Uint32 retry_sleep_ms = 1000;
  static const Uint32 MAX_RETRY_SLEEP_MS = 30000;

  Ndb *ndb = nullptr;
  NdbEventOperation *ev_op = nullptr;
  NdbDictionary::Dictionary *dict = nullptr;
  NdbRecAttr *id_val = nullptr;
  NdbRecAttr *name_val = nullptr;
  NdbRecAttr *fs_id_val = nullptr;
  NdbRecAttr *version_val = nullptr;
  NdbRecAttr *name_pre_val = nullptr;
  NdbRecAttr *fs_id_pre_val = nullptr;
  NdbRecAttr *version_pre_val = nullptr;

retry:
  ndb = nullptr;
  ev_op = nullptr;
  dict = nullptr;

  if (m_stopped) goto done;

  {
    RS_Status rs = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb);
    if (rs.http_code != SUCCESS) {
      g_eventLogger->warning(
        "[FS Cache Event] Failed to get NDB object. Retry...");
      goto err;
    }
  }

  if (ndb->setDatabaseName(HOPSWORKS) != 0) {
    g_eventLogger->warning(
      "[FS Cache Event] Failed to set database: %d(%s). Retry...",
      ndb->getNdbError().code, ndb->getNdbError().message);
    goto err;
  }

  dict = ndb->getDictionary();
  {
    dict->invalidateTable(FEATURE_VIEW);
    const NdbDictionary::Table *tab = dict->getTable(FEATURE_VIEW);
    if (tab == nullptr) {
      g_eventLogger->warning(
        "[FS Cache Event] Failed to get feature_view table: %d(%s). Retry...",
        dict->getNdbError().code, dict->getNdbError().message);
      goto err;
    }

    NdbDictionary::Event event(EVENT_NAME);
    event.setTable(*tab);
    event.addTableEvent(NdbDictionary::Event::TE_INSERT);
    event.addTableEvent(NdbDictionary::Event::TE_DELETE);
    /* A DROP or copying ALTER of feature_view (e.g. a Hopsworks migration)
     * drops the table the event is defined on, and without DROP/ALTER in
     * the subscription it dies silently: pollEvents() goes quiet forever and
     * the cache stops tracking feature views until a process restart. Treat
     * both as teardown below and re-subscribe against the new table, as the
     * API key watcher does. */
    event.addTableEvent(NdbDictionary::Event::TE_DROP);
    event.addTableEvent(NdbDictionary::Event::TE_ALTER);
    event.mergeEvents(false);
    /* DDL events are only delivered with the ER_DDL report option; ER_UPDATED
     * (the default, value 0) stays in effect for the row events. */
    event.setReportOptions(NdbDictionary::Event::ER_DDL);
    for (int col = 0; col < tab->getNoOfColumns(); col++) {
      event.addEventColumn(col);
    }

    dict->dropEvent(EVENT_NAME);

    if (dict->createEvent(event)) {
      g_eventLogger->warning(
        "[FS Cache Event] Failed to create event: %d(%s). Retry...",
        dict->getNdbError().code, dict->getNdbError().message);
      goto err;
    }
  }

  ev_op = ndb->createEventOperation(EVENT_NAME);
  if (ev_op == nullptr) {
    g_eventLogger->warning(
      "[FS Cache Event] Failed to create event operation: %d(%s). Retry...",
      ndb->getNdbError().code, ndb->getNdbError().message);
    goto err;
  }
  ev_op->mergeEvents(false);

  // Register PK column
  id_val = ev_op->getValue("id");
  (void)ev_op->getPreValue("id");

  name_val = ev_op->getValue("name");
  fs_id_val = ev_op->getValue("feature_store_id");
  version_val = ev_op->getValue("version");

  // Register all remaining columns so the event stream stays aligned.
  // created, creator, description — after-values and pre-values
  (void)ev_op->getValue("created");
  (void)ev_op->getValue("creator");
  (void)ev_op->getValue("description");

  name_pre_val = ev_op->getPreValue("name");
  fs_id_pre_val = ev_op->getPreValue("feature_store_id");
  version_pre_val = ev_op->getPreValue("version");

  (void)ev_op->getPreValue("created");
  (void)ev_op->getPreValue("creator");
  (void)ev_op->getPreValue("description");

  if (id_val == nullptr || name_val == nullptr ||
      fs_id_val == nullptr || version_val == nullptr ||
      name_pre_val == nullptr || fs_id_pre_val == nullptr ||
      version_pre_val == nullptr) {
    g_eventLogger->warning(
      "[FS Cache Event] Failed to register event columns "
      "(schema may have changed). Retry...");
    goto err;
  }

  if (ev_op->execute()) {
    g_eventLogger->warning(
      "[FS Cache Event] Failed to execute event operation: %d(%s). Retry...",
      ev_op->getNdbError().code, ev_op->getNdbError().message);
    goto err;
  }

  retry_sleep_ms = 1000;
  g_eventLogger->info("[FS Cache Event] Watcher %s",
                      first_connect ? "started" : "reconnected");

  if (!first_connect) {
    // When the event watcher hits an error it jumps to err:, tears down the
    // NDB event subscription, sleeps with exponential backoff (1s → 30s cap),
    // then jumps back to retry: to re-establish the subscription.  During
    // that gap any table events (INSERT/DELETE) are silently lost.
    //
    // Preload picks up missed INSERTs (load_single_feature_view skips
    // already-cached entries, so this is a fast no-op for most views).
    preload_all_feature_views();
  }
  first_connect = false;

  while (!m_stopped) {
    if (m_force_reconnect.exchange(false)) {
      g_eventLogger->info("[FS Cache Event] Forced reconnect requested");
      goto err;
    }
    int res = ndb->pollEvents(1000);
    if (res < 0) {
      g_eventLogger->warning(
        "[FS Cache Event] pollEvents error: %d(%s). Retry...",
        ndb->getNdbError().code, ndb->getNdbError().message);
      goto err;
    }
    if (res == 0) continue;

    NdbEventOperation *op;
    while ((op = ndb->nextEvent())) {
      if (op->hasError()) {
        g_eventLogger->warning(
          "[FS Cache Event] Event error: %d(%s). Retry...",
          op->getNdbError().code, op->getNdbError().message);
        goto err;
      }

      switch (op->getEventType()) {
        case NdbDictionary::Event::TE_INSERT: {
          Uint32 name_bytes = 0;
          const char *name_start = nullptr;
          if (GetByteArray(name_val, &name_start, &name_bytes) != 0) {
            break;
          }
          std::string fvName(name_start, name_bytes);
          int fs_id = fs_id_val->int32_value();
          int version = version_val->int32_value();

          char fs_name_buf[FEATURE_STORE_NAME_SIZE];
          RS_Status rs = find_feature_store_data(fs_id, fs_name_buf);
          if (rs.http_code != SUCCESS) {
            g_eventLogger->warning(
              "[FS Cache Event] INSERT: failed to resolve feature_store_id %d",
              fs_id);
            break;
          }
          std::string fsName(fs_name_buf);
          g_eventLogger->info(
            "[FS Cache Event] INSERT detected for %s|%s|%d",
            fsName.c_str(), fvName.c_str(), version);
          load_single_feature_view(fsName, fvName, version);
          break;
        }
        case NdbDictionary::Event::TE_DELETE: {
          Uint32 name_bytes = 0;
          const char *name_start = nullptr;
          if (GetByteArray(name_pre_val, &name_start, &name_bytes) != 0) {
            break;
          }
          std::string fvName(name_start, name_bytes);
          int fs_id = fs_id_pre_val->int32_value();
          int version = version_pre_val->int32_value();

          char fs_name_buf[FEATURE_STORE_NAME_SIZE];
          RS_Status rs = find_feature_store_data(fs_id, fs_name_buf);
          if (rs.http_code != SUCCESS) {
            // Feature store may have been deleted too — skip
            break;
          }
          std::string fsName(fs_name_buf);
          std::string cacheKey =
            metadata::getFeatureViewCacheKey(fsName, fvName, version);
          g_eventLogger->info(
            "[FS Cache Event] DELETE detected for %s", cacheKey.c_str());
          evict_entry(cacheKey);
          break;
        }
        case NdbDictionary::Event::TE_DROP:
        case NdbDictionary::Event::TE_ALTER:
          g_eventLogger->info(
            "[FS Cache Event] feature_view table %s; re-subscribing...",
            op->getEventType() == NdbDictionary::Event::TE_DROP
              ? "dropped (or copying-ALTERed)" : "altered");
          goto err;
        case NdbDictionary::Event::TE_CLUSTER_FAILURE:
        case NdbDictionary::Event::TE_STOP:
        case NdbDictionary::Event::TE_INCONSISTENT:
        case NdbDictionary::Event::TE_OUT_OF_MEMORY:
          g_eventLogger->warning(
            "[FS Cache Event] System event %d received. Retry...",
            op->getEventType());
          goto err;
        default:
          break;
      }
    }
  }
  goto done;

err:
  if (ev_op != nullptr) {
    ndb->dropEventOperation(ev_op);
    ev_op = nullptr;
  }
  if (dict != nullptr) {
    dict->dropEvent(EVENT_NAME);
    dict = nullptr;
  }
  if (ndb != nullptr) {
    RS_Status rs = RS_OK;
    rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb, &rs);
    ndb = nullptr;
  }
  if (!m_stopped) {
    g_eventLogger->info(
      "[FS Cache Event] Retrying in %u ms...", retry_sleep_ms);
    NdbMutex_Lock(m_sleepLock);
    if (!m_stopped)
      NdbCondition_WaitTimeout(m_sleepCond, m_sleepLock, retry_sleep_ms);
    NdbMutex_Unlock(m_sleepLock);
    retry_sleep_ms = std::min(retry_sleep_ms * 2, MAX_RETRY_SLEEP_MS);
    goto retry;
  }

done:
  if (ev_op != nullptr) {
    ndb->dropEventOperation(ev_op);
  }
  if (dict != nullptr) {
    dict->dropEvent(EVENT_NAME);
  }
  if (ndb != nullptr) {
    RS_Status rs = RS_OK;
    rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb, &rs);
  }
  g_eventLogger->info("[FS Cache Event] Watcher stopped");
}
