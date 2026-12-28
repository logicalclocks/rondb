/* Copyright (c) 2009, 2026, Oracle and/or its affiliates.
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

#include <ndb_global.h>
#include "my_config.h"
#include "util/require.h"

#include <algorithm>

#include <NdbConfig.h>
#include <NdbEnv.h>
#include <NdbSleep.h>
#include <portlib/NdbNuma.h>
#include <NdbAutoPtr.hpp>
#include <NdbSqlUtil.hpp>
#include <portlib/NdbDir.hpp>

#include "vm/Configuration.hpp"
#include "vm/NodeStartLog.hpp"
#include "vm/SimBlockList.hpp"
#include "vm/ndbd_malloc.hpp"
#include "vm/ThreadConfig.hpp"
#include "vm/WatchDog.hpp"
#include "vm/mt.hpp"

#include "main.hpp"
#include "ndb_stacktrace.h"
#include "ndbd.hpp"

#include <ConfigRetriever.hpp>
#include <TransporterRegistry.hpp>

#include <LogLevel.hpp>

#if defined NDB_SOLARIS
#include <sys/processor.h>
#endif

#include <NdbGetRUsage.h>
#include <ndb_openssl_evp.h>
#include <EventLogger.hpp>
#include <LogBuffer.hpp>
#include <OutputStream.hpp>

#include <simsimd/simsimd.h>

#include "util/ndb_openssl3_compat.h"

#define JAM_FILE_ID 484

static constexpr bool openssl_version_ok =
    (OPENSSL_VERSION_NUMBER >= NDB_TLS_MINIMUM_OPENSSL);

static void systemInfo(const Configuration &config) {
#ifdef _WIN32
  int processors = 0;
  int speed;
  SYSTEM_INFO sinfo;
  GetSystemInfo(&sinfo);
  processors = sinfo.dwNumberOfProcessors;
  HKEY hKey;
  if (ERROR_SUCCESS ==
      RegOpenKeyEx(HKEY_LOCAL_MACHINE,
                   TEXT("HARDWARE\\DESCRIPTION\\System\\CentralProcessor\\0"),
                   0, KEY_READ, &hKey)) {
    DWORD dwMHz;
    DWORD cbData = sizeof(dwMHz);
    if (ERROR_SUCCESS ==
        RegQueryValueEx(hKey, "~MHz", 0, 0, (LPBYTE)&dwMHz, &cbData)) {
      speed = int(dwMHz);
    }
    RegCloseKey(hKey);
  }
#elif defined NDB_SOLARIS
  // Search for at max 16 processors among the first 256 processor ids
  processor_info_t pinfo;

  memset(&pinfo, 0, sizeof(pinfo));
  int pid = 0;
  while (processors < 16 && pid < 256) {
    if (!processor_info(pid++, &pinfo)) processors++;
  }
  speed = pinfo.pi_clock;
#endif

  g_eventLogger->info("RonDB -- DB node %d", globalData.ownId);
  g_eventLogger->info("%s --", NDB_VERSION_STRING);
#ifdef NDB_SOLARIS
  g_eventLogger->info(
    "NDB is running on a machine with %d processor(s) at %d MHz", processor,
    speed);
#endif
  Uint32 t = config.timeBetweenWatchDogCheck();
  g_eventLogger->info("WatchDog timer is set to %d ms", t);
}

/**
 * We currently allocate the following large chunks of memory:
 * -----------------------------------------------------------
 *
 * RG_DATAMEM:
 * This is a resource which one sets the min == max. This means that
 * we cannot overallocate this resource. The size of the resource
 * is based on the sum of the configuration variables DataMemory
 * and IndexMemory. It's used for main memory tuples, indexes and
 * hash indexes. We add an extra 8 32kB pages for safety reasons
 * if IndexMemory is set.
 *
 * RG_FILE_BUFFERS:
 * This is a resource used by the REDO log handler in DBLQH. It is
 * also a resource we cannot overallocate. The size of it is based
 * on the multiplication of the config variables NoOfLogFileParts
 * and RedoBuffer. In addition we add a constant 1 MByte per each
 * log file part to handle some extra outstanding requests.
 *
 * RG_JOB_BUFFERS:
 * This is a resource used to allocate job buffers by multithreaded
 * NDB scheduler to handle various job buffers and alike. It has
 * a complicated algorithm to calculate its size. It allocates a
 * bit more than 2 MByte per thread and it also allocates a 1 MByte
 * buffer in both directions for all threads that can communicate.
 * For large configurations this becomes a fairly large memory
 * that can consume up to a number of GBytes of memory. It is
 * also a resource that cannot be overallocated.
 *
 * RG_TRANSPORTER_BUFFERS:
 * This is a resource used for send buffers in ndbmtd. Its size is
 * TotalSendBufferMemory if set. Otherwise it is the sum of
 * SendBufferMemory over all transporters (8 MByte per TCP transporter
 * by default) plus 2 MByte per thread, capped at 32 MByte per CPU but
 * never below 1 GByte, see Configuration::get_send_buffer().
 * ExtraSendBufferMemory is not used by ndbmtd.
 * Half of this size is reserved, the other half is added to
 * SharedGlobalMemory. The resource can be overallocated from
 * SharedGlobalMemory by at most 50% of its size, and by at most 12.5%
 * of SharedGlobalMemory.
 *
 * RG_DISK_PAGE_BUFFER:
 * This is a resource that is used for the disk page buffer. It cannot
 * be overallocated. Its size is calculated based on the config variable
 * DiskPageBufferMemory.
 *
 * RG_SCHEMA_TRANS_MEMORY:
 * This is a resource that is set to a minimum of 4 MByte. It can be
 * overallocated as a high priority resource, until 94% of the shared
 * global memory is used.
 *
 * RG_TRANSACTION_MEMORY:
 * This is a resource that is either set to zero size but can be overallocated
 * without limit. If a log file group is allocated based on the config, then
 * the size of the UNDO log buffer is used to set the size of this resource.
 * This resource is only used to allocate the UNDO log buffer of an UNDO log
 * file group and there can only be one such group. It is using overallocating
 * if this happens through an SQL command.
 *
 * RG_QUERY_MEMORY:
 * Like transaction memory, query memory may be overallocated. Unlike
 * transaction memory, query memory may not use the last free 10% of shared
 * global memory.  This is controlled by setting the reserved memory to zero.
 * This indicates to memory manager that the resource is low priority and
 * should not be allowed to starve out other higher priority resource.
 *
 * Dbspj is the user of query memory serving join queries and "only" read data.
 * A bad join query could easily consume a lot of memory.
 *
 * Dbtc, which uses transaction memory, on the other hand also serves writes,
 * and typically memory consumption per request are more limited.
 *
 * In situations there there are small amount of free memory left one want to
 * Dbtc to be prioritized over Dbspj.
 *
 * RG_REPLICATION_MEMORY:
 * This memory is used by SUMA to store records of changes to be sent out
 * to the clients subscribing to replication events in NDB Cluster.
 * It can grow into SharedGlobalMemory as long as there is no memory
 * shortage. It will never decrease below the configured memory size
 * (configure parameter is ReplicationMemory).
 *
 * RG_SCHEMA_MEMORY:
 * This memory is used to handle memory resources connected to schema
 * objects such as tables, fragments and so forth. It can grow substantially
 * beyond its configured value since it is a prioritized resource.
 *
 * Overallocating and total memory
 * -------------------------------
 * The total memory allocated by the global memory manager is the sum of the
 * sizes of the above resources. On top of this one also adds the global
 * shared memory resource. The size of this is set to the config variable
 * SharedGlobalMemory. The global shared memory resource is the resource used
 * when we're overallocating as is currently possible for the UNDO log
 * memory and also for schema transaction memory. GlobalSharedMemory cannot
 * be set lower than 128 MByte.
 */
static int init_global_memory_manager(EmulatorData &ed, Uint32 *watchCounter) {
  const ndb_mgm_configuration_iterator *p =
      ed.theConfiguration->getOwnConfigIterator();
  if (p == nullptr) {
    g_eventLogger->alert(
        "Failed to get node config iterator, "
        "exiting.");
    return -1;
  }

  Uint32 numa = 0;
  ndb_mgm_get_int_parameter(p, CFG_DB_NUMA, &numa);
  if (numa == 1) {
    int res = NdbNuma_setInterleaved();
    g_eventLogger->info("numa_set_interleave_mask(numa_all_nodes) : %s",
                        res == 0 ? "OK" : "no numa support");
  }

  Uint64 shared_mem = globalData.theSharedGlobalMemory;
  Uint32 shared_pages = Uint32(shared_mem /= Uint64(GLOBAL_PAGE_SIZE));

  Uint64 BackupSchemaMemory = globalData.theBackupSchemaMemory;
  Uint32 backup_schema_memory =
    Uint32(BackupSchemaMemory / Uint64(GLOBAL_PAGE_SIZE));
  shared_pages += (backup_schema_memory / 4);

  Uint32 jbpages = compute_jb_pages(&ed);
  shared_pages += (jbpages / 4);

  Uint64 SchemaMemory = globalData.theSchemaMemory;
  Uint32 schema_memory =
    Uint32(SchemaMemory / Uint64(GLOBAL_PAGE_SIZE));
  Uint32 extra_shared_pages_from_schema_mem = schema_memory / 4;
  shared_pages += extra_shared_pages_from_schema_mem;

  {
    Uint64 mem = Configuration::get_send_buffer(p);
    Uint32 sbpages =
      Uint32((mem + Uint64(GLOBAL_PAGE_SIZE - 1)) / Uint64(GLOBAL_PAGE_SIZE));
    shared_pages += (sbpages / 2);
  }

  g_eventLogger->info("SharedGlobalMemory set to %u MB", shared_pages/32);

  Uint64 dataMem = globalData.theDataMemory;
  Uint32 tupmem= (Uint32)(dataMem / Uint64(GLOBAL_PAGE_SIZE));

  Uint32 lqhInstances = globalData.ndbMtLqhWorkers;

  if (tupmem)
  {
    Resource_limit rl;
    rl.m_min = tupmem;
    rl.m_max = tupmem;
    rl.m_max_high_prio = tupmem;
    rl.m_resource_id = RG_DATAMEM;
    rl.m_prio_memory = Resource_limit::HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);

    Uint32 free_pct = 5;
    ndb_mgm_get_int_parameter(p, CFG_DB_FREE_PCT, &free_pct);
    ed.m_mem_manager->init_resource_spare(RG_DATAMEM, free_pct);
  }
  else
  {
    g_eventLogger->alert("No data memory, exiting.");
    return -1;
  }
  g_eventLogger->info("Reserved and fixed DataMemory set to %u MB",
                      tupmem / 32);

  Uint32 logParts = NDB_DEFAULT_LOG_PARTS;
  ndb_mgm_get_int_parameter(p, CFG_DB_NO_REDOLOG_PARTS, &logParts);

  Uint32 maxopen = logParts * 4;  // 4 redo parts, max 4 files per part
  Uint32 filebuffer = NDB_FILE_BUFFER_SIZE;
  Uint32 filepages = (filebuffer / GLOBAL_PAGE_SIZE) * maxopen;
  globalData.ndbLogParts = logParts;

  {
    /**
     * RedoBuffer
     */
    Uint32 redomem = globalData.theRedoBuffer;
    if (redomem)
    {
      redomem /= GLOBAL_PAGE_SIZE;
      Uint32 tmp = redomem & 15;
      if (tmp != 0) {
        redomem += (16 - tmp);
      }

      filepages += logParts * redomem;  // Add to RG_FILE_BUFFERS
    }
  }

  Resource_limit rl;
  rl.m_min = filepages;
  rl.m_max = filepages;
  rl.m_max_high_prio = filepages;
  rl.m_resource_id = RG_FILE_BUFFERS;
  rl.m_prio_memory = Resource_limit::HIGH_PRIO_MEMORY;
  ed.m_mem_manager->set_resource_limit(rl);
  g_eventLogger->info("Reserved and fixed RedoLogBuffer uses %u MB",
                      filepages / 32);

  Uint32 reserved_jb_pages = jbpages / 4;
  if (jbpages)
  {
    Resource_limit rl;
    rl.m_min = reserved_jb_pages;
    rl.m_max = jbpages;
    rl.m_max_high_prio = jbpages;
    rl.m_resource_id = RG_JOBBUFFER;
    // Can use last piece of memory, even ultra high prio part
    rl.m_prio_memory = Resource_limit::ULTRA_HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
    g_eventLogger->info("Job buffers use up to %u MB", jbpages/32);
  }
  else
  {
    g_eventLogger->alert("No job buffer memory, exiting.");
    return -1;
  }

  Uint32 sbpages = 0;
  Uint32 reserved_sb_pages = 0;
  {
    /**
     * This path is normally always taken for ndbmtd as the transporter
     * registry defined in mt.cpp is hard coded to set this to false.
     * For ndbd it is hard coded similarly to be set to true in
     * TransporterCallback.cpp. So for ndbd this code isn't executed.
     */
    Uint64 mem = Configuration::get_send_buffer(p);
    sbpages = Uint32((mem + GLOBAL_PAGE_SIZE - 1) / GLOBAL_PAGE_SIZE);

    Resource_limit rl;
    reserved_sb_pages = sbpages / 2;
    rl.m_min = reserved_sb_pages;
    /**
     * allow over allocation (from SharedGlobalMemory) of up to 50% of
     *   totally allocated SendBuffer, at most 12.5% of SharedGlobalMemory
     *   (shared_pages, which includes the half of SendBuffer added above).
     */
    Uint32 max_use_of_shared_pages = shared_pages / 4;
    const Uint32 sb_max_shared_pages =
      50 * std::min(sbpages, max_use_of_shared_pages) / 100;
    require(sbpages + sb_max_shared_pages > 0);
    rl.m_max = sbpages + sb_max_shared_pages;
    rl.m_max_high_prio = sbpages + sb_max_shared_pages;
    rl.m_resource_id = RG_TRANSPORTER_BUFFERS;
    // Can use last piece of memory
    rl.m_prio_memory = Resource_limit::ULTRA_HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
    g_eventLogger->info("Send buffers use up to %u MB, can overallocate"
                        " %u MB more using SharedGlobalMemory.",
                        sbpages / 32,
                        sb_max_shared_pages / 32);
  }

  Uint32 pgman_pages = 0;
  {
    /**
     * Disk page buffer memory
     */
    Uint32 recoverInstances = 
      (globalData.ndbMtQueryWorkers - globalData.ndbMtLqhWorkers);
    Uint64 page_buffer = globalData.theDiskPageBufferMemory;

    Uint32 pages = 0;
    pages += Uint32(page_buffer / GLOBAL_PAGE_SIZE);  // in pages
    pages += LCP_RESTORE_BUFFER * lqhInstances;
    pages += LCP_RESTORE_BUFFER * recoverInstances;

    pgman_pages += pages;
    pgman_pages += 64;

    Resource_limit rl;
    rl.m_min = pgman_pages;
    require(pgman_pages > 0);
    rl.m_max = pgman_pages;
    rl.m_max_high_prio = pgman_pages;
    rl.m_resource_id = RG_DISK_PAGE_BUFFER;  // Add to RG_DISK_PAGE_BUFFER
    rl.m_prio_memory = Resource_limit::HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  Uint32 pgman_mbytes = pgman_pages / 32;
  g_eventLogger->info("Reserved and fixed DiskPageBuffer uses %u MB",
                      pgman_mbytes);

  Uint32 stpages = 128;
  {
    Resource_limit rl;
    rl.m_min = stpages;
    rl.m_max = Resource_limit::HIGHEST_LIMIT;
    rl.m_max_high_prio = Resource_limit::HIGHEST_LIMIT;
    rl.m_resource_id = RG_SCHEMA_TRANS_MEMORY;
    /**
     * If we are in a tight memory situation it seems like a good idea to
     * not allow creation of new schema objects.
     */
    // Cannot use last piece of memory
    rl.m_prio_memory = Resource_limit::HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  g_eventLogger->info("SchemaTransactionMemory uses 4 MB");

  Uint64 TransactionMemory = globalData.theTransactionMemory;
  Uint32 transmem = Uint32(TransactionMemory / Uint64(GLOBAL_PAGE_SIZE));
  g_eventLogger->info("Reserved TransactionMemory set to %u MB", transmem/32);

  if (globalData.theUndoBuffer != 0)
  {
    Uint64 undo_buffer_pages = globalData.theUndoBuffer /
                               Uint64(GLOBAL_PAGE_SIZE);
    g_eventLogger->info("Adding %llu MBytes to TransactionMemory"
                        " for Undo Buffer",
                        globalData.theUndoBuffer / MBYTE64);
    transmem += undo_buffer_pages;
  }
  {
    Resource_limit rl;
    Uint32 shared_pages_part = shared_pages / 2;
    rl.m_min = transmem;
    rl.m_max = Resource_limit::HIGHEST_LIMIT;
    rl.m_max_high_prio = transmem + shared_pages_part;
    rl.m_resource_id = RG_TRANSACTION_MEMORY;
    rl.m_prio_memory = Resource_limit::HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
    if (globalData.theUndoBuffer == 0)
    {
      g_eventLogger->info("No Undo log buffer used, will be allocated from"
                          " TransactionMemory if later defined by command");
    }
    g_eventLogger->info("TransactionMemory can expand and use"
                        " SharedGlobalMemory if required"
                        " until 94%% used");
  }
  {
    Resource_limit rl;
    /*
     * Setting LOW_PRIO_MEMORY makes QUERY_MEMORY a low priority resource
     * group which can not use the last 12% of shared global page memory.
     *
     * For example TRANSACTION_MEMORY will have access to those last
     * percent of global shared global page memory, down to 6%.
     */
    Uint32 shared_pages_part = (shared_pages / 10) * 3;
    rl.m_min = 0;
    rl.m_max = Resource_limit::HIGHEST_LIMIT;
    rl.m_max_high_prio = shared_pages_part;
    rl.m_resource_id = RG_QUERY_MEMORY;
    // Cannot use last piece of memory
    rl.m_prio_memory = Resource_limit::LOW_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  g_eventLogger->info(
      "QueryMemory can use memory from SharedGlobalMemory"
      " until 88%% used");

  /**
   * Replication Memory will use the configured amount of memory as reserved
   * memory, it can still grow to use a major part of shared global memory.
   * It is limited to using a maximum of 30% of the shared global memory
   * and will not allocate from it when use of shared global memory reached
   * more than 96%.
   */
  Uint64 ReplicationMemory = globalData.theReplicationMemory;
  Uint32 replication_memory =
    Uint32(ReplicationMemory / Uint64(GLOBAL_PAGE_SIZE));
  Uint32 rep_mb = replication_memory / 32;
  g_eventLogger->info("Adding %u MByte for replication memory", rep_mb);
  {
    Resource_limit rl;
    Uint32 shared_pages_part = (shared_pages / 10) * 3;
    rl.m_min = replication_memory;
    rl.m_max = replication_memory + shared_pages_part;
    rl.m_max_high_prio = replication_memory + shared_pages_part;
    rl.m_resource_id = RG_REPLICATION_MEMORY;
    // Cannot use last piece of memory, reserved for ULTRA_HIGH_PRIO_MEMORY
    rl.m_prio_memory = Resource_limit::VERY_HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  g_eventLogger->info("ReplicationMemory can use memory from"
                      " SharedGlobalMemory until 96%% used");

  Uint32 reserved_schema_memory = schema_memory / 4;
  {
    Resource_limit rl;
    Uint32 shared_pages_part = (shared_pages / 10) * 2;
    shared_pages_part += extra_shared_pages_from_schema_mem;
    Uint32 schema_memory_max = reserved_schema_memory + shared_pages_part;
    if (schema_memory_max < schema_memory)
      schema_memory_max = schema_memory;
    rl.m_min = reserved_schema_memory;
    rl.m_max = schema_memory_max;
    rl.m_max_high_prio = schema_memory_max;
    rl.m_resource_id = RG_SCHEMA_MEMORY;
    // Cannot use last piece of memory
    rl.m_prio_memory = Resource_limit::MEDIUM_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  g_eventLogger->info("Reserved %u MByte for SchemaMemory",
                      reserved_schema_memory/32);
  g_eventLogger->info("SchemaMemory can expand and use"
                      " SharedGlobalMemory if required"
                      " until 92%% used");

  Uint32 reserved_backup_schema_memory = backup_schema_memory / 4;
  {
    Resource_limit rl;
    rl.m_min = reserved_backup_schema_memory;
    rl.m_max = Resource_limit::HIGHEST_LIMIT;
    rl.m_max_high_prio = Resource_limit::HIGHEST_LIMIT;
    rl.m_resource_id = RG_BACKUP_SCHEMA_MEMORY;
    // Can use last piece of memory
    rl.m_prio_memory = Resource_limit::VERY_HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }
  g_eventLogger->info("Adding %u MByte for BackupSchemaMemory",
                      reserved_backup_schema_memory/32);
  g_eventLogger->info("BackupSchemaMemory can expand and use"
                      " SharedGlobalMemory if required"
                      " until 96%% used");
  {
    Resource_limit rl;
    rl.m_min = 0;
    rl.m_max = Resource_limit::HIGHEST_LIMIT;
    rl.m_max_high_prio = Resource_limit::HIGHEST_LIMIT;
    rl.m_resource_id = RG_DISK_RECORDS;
    // Can use last piece of memory
    rl.m_prio_memory = Resource_limit::ULTRA_HIGH_PRIO_MEMORY;
    ed.m_mem_manager->set_resource_limit(rl);
  }

  Uint32 sum = shared_pages + tupmem + filepages + reserved_jb_pages +
               reserved_sb_pages + pgman_pages + stpages + transmem +
               replication_memory + reserved_schema_memory +
               reserved_backup_schema_memory;

  /**
   * We allocate a bit of extra pages to handle map pages in the NDB memory
   * manager. We need 2 extra pages per 8 GByte of memory added and one more
   * page per chunk. We add the first chunk already here.
   */
  Uint32 extra_chunk_pages = (2 * (sum / (GLOBAL_PAGE_SIZE * 8))) + 3;
  sum += extra_chunk_pages;
  Uint64 sum_mem_mb = Uint64(sum) * Uint64(GLOBAL_PAGE_SIZE) / MBYTE64;

  g_eventLogger->info("Total sum of all pages in Global Memory is %u,"
                      " %llu MBytes",
                      sum, sum_mem_mb);

  if (!ed.m_mem_manager->init(watchCounter, sum, false))
  {
    g_eventLogger->alert("Malloc (%llu bytes) for %s and others failed, exiting",
                         Uint64(sum) * Uint64(GLOBAL_PAGE_SIZE),
                         "DataMemory");
    return -1;
  }

  Uint32 late_alloc = 0;
  ndb_mgm_get_int_parameter(p, CFG_DB_LATE_ALLOC, &late_alloc);

  Uint32 memlock = 0;
  ndb_mgm_get_int_parameter(p, CFG_DB_MEMLOCK, &memlock);

  if (late_alloc) {
    /**
     * Only map these groups that are required for ndb to even "start"
     */
    Uint32 rg[] = {RG_JOBBUFFER, RG_FILE_BUFFERS, RG_TRANSPORTER_BUFFERS, 0};
    ed.m_mem_manager->map(watchCounter, memlock, rg);
  } else {
    ed.m_mem_manager->map(watchCounter, memlock);  // Map all
  }
  ed.m_mem_manager->set_prio_free_limits(0);
  ed.m_mem_manager->lock();
  ed.m_mem_manager->check(__LINE__);
  ed.m_mem_manager->unlock();
  ed.m_mem_manager->init_memory_pools();
  return 0;                     // Success
}

static int get_multithreaded_config(EmulatorData &ed) {
  // multithreaded is compiled in ndbd/ndbmtd for now
  THRConfig &conf = ed.theConfiguration->m_thr_config;
  Uint32 threadcount = conf.getThreadCount();
  g_eventLogger->info("NDBMT: MaxNoOfExecutionThreads=%u", threadcount);

  g_eventLogger->info("NDBMT: ldm_threads=%u ldm_workers=%u"
                      " query_workers=%u\n"
                      " tc_threads=%u tc_workers=%u"
                      " send=%u receive=%u main_threads=%u",
                      globalData.ndbMtLqhThreads, globalData.ndbMtLqhWorkers,
                      globalData.ndbMtQueryWorkers,
                      globalData.ndbMtTcThreads, globalData.ndbMtTcWorkers,
                      globalData.ndbMtSendThreads, globalData.ndbMtReceiveThreads,
                      globalData.ndbMtMainThreads);

  return 0;
}

#if defined(__linux__)
/*
  PGO: the exit function below ends the process with _exit(), which does
  not write the profile of a -fprofile-generate build, so it calls
  __gcov_dump() first. The reference is weak: it is null in other
  builds, where the call is skipped. The training build links
  __gcov_dump in on purpose, see cmake/fprofile.cmake. The code is the
  same in the training build and the release build, as -fprofile-use
  requires.
*/
extern "C" void __gcov_dump(void) __attribute__((weak));
[[maybe_unused]] static void dump_profile_if_training_build() {
  if (__gcov_dump != nullptr) __gcov_dump();
}
#else
[[maybe_unused]] static void dump_profile_if_training_build() {}
#endif

static void ndbd_exit(int code) {
  // Don't allow negative return code
  if (code < 0) code = 255;

  NdbSleep_MilliSleep(1);

// gcov will not produce results when using _exit
#ifdef HAVE_GCOV
  exit(code);
#else
  dump_profile_if_training_build();
  _exit(code);
#endif
}

static FILE *angel_info_w = NULL;

static void writeChildInfo(const char *token, int val) {
  fprintf(angel_info_w, "%s=%d\n", token, val);
  fflush(angel_info_w);
}

void
childReportSignal(int signum)
{
  writeChildInfo("signal", signum);
}

static void childExit(int error_code, int exit_code, Uint32 currentStartPhase) {
  writeChildInfo("error", error_code);
  writeChildInfo("sphase", currentStartPhase);
  fprintf(angel_info_w, "\n");
  fclose(angel_info_w);
  ndbd_exit(exit_code);
}

static void childAbort(int error_code, int exit_code,
                       Uint32 currentStartPhase) {
  writeChildInfo("error", error_code);
  writeChildInfo("sphase", currentStartPhase);
  fprintf(angel_info_w, "\n");
  fclose(angel_info_w);

#ifdef _WIN32
  // Don't use 'abort' on Windows since it returns
  // exit code 3 which conflict with NRT_NoStart_InitialStart
  ndbd_exit(exit_code);
#else
  signal(SIGABRT, SIG_DFL);
  abort();
#endif
}

extern "C" void handler_shutdown(int signum) {
  g_eventLogger->info("Received signal %d. Performing stop.", signum);
  globalData.theGracefulShutdownFlag = true;
}

/**
 * Handles SIGTERM until catchsigs() has installed handler_shutdown. The data
 * node has not begun to execute signals then: it is not part of the cluster
 * and has not written anything to its file system. So there is nothing to
 * stop gracefully, and the process can exit at once. The angel sees a normal
 * exit and does not start a new data node process.
 *
 * The default action of SIGTERM isn't good enough. A data node that runs in
 * the foreground as the first process of a container would not even get the
 * signal, and it can take long to allocate the memory of a large data node.
 */
extern "C" void handler_shutdown_during_init(int) {
#ifndef _WIN32
  static const char msg[] =
      "Received signal to stop during initialisation. Exiting.\n";
  // The logger can't be used in a signal handler
  if (write(STDOUT_FILENO, msg, sizeof(msg) - 1) == -1) {
    // Nothing to do about it
  }
#endif
  _exit(NRT_Default);
}

extern NdbMutex *theShutdownMutex;

extern "C" void handler_error(int signum) {
  // only let one thread run shutdown
  static bool handling_error = false;
  static my_thread_t thread_id;  // Valid when handling_error is true

  if (handling_error && my_thread_equal(thread_id, my_thread_self())) {
    // Shutdown thread received signal
#ifndef _WIN32
    signal(signum, SIG_DFL);
    kill(getpid(), signum);
#endif
    while (true) NdbSleep_MilliSleep(10);
  }
  if (theShutdownMutex && NdbMutex_Trylock(theShutdownMutex) != 0)
    while (true) NdbSleep_MilliSleep(10);

  thread_id = my_thread_self();
  handling_error = true;

  g_eventLogger->info("Received signal %d. Running error handler.", signum);
  ndb_print_stacktrace();
  childReportSignal(signum);
  // restart the system
  char errorData[64], *info = 0;
#ifdef HAVE_STRSIGNAL
  info = strsignal(signum);
#endif
  BaseString::snprintf(errorData, sizeof(errorData), "Signal %d received; %s",
                       signum, info ? info : "No text for signal available");
  ERROR_SET_SIGNAL(fatal, NDBD_EXIT_OS_SIGNAL_RECEIVED, errorData, __FILE__);
}

static void catchsigs(bool foreground) {
  static const int signals_shutdown[] = {
#ifdef SIGBREAK
    SIGBREAK,
#endif
#ifdef SIGHUP
    SIGHUP,
#endif
    SIGINT,
#if defined SIGPWR
    SIGPWR,
#elif defined SIGINFO
    SIGINFO,
#endif
#ifdef _WIN32
    SIGTERM,
#else
    SIGQUIT,
#endif
    SIGTERM,
#ifdef SIGTSTP
    SIGTSTP,
#endif
#ifdef SIGTTIN
    SIGTTIN,
#endif
#ifdef SIGTTOU
    SIGTTOU
#endif
  };

  static const int signals_error[] = {SIGABRT,
#ifdef SIGALRM
                                      SIGALRM,
#endif
#ifdef SIGBUS
                                      SIGBUS,
#endif
                                      SIGFPE,  SIGILL,
#ifdef SIGIO
                                      SIGIO,
#endif
#ifdef SIGPOLL
                                      SIGPOLL,
#endif
                                      SIGSEGV};

  static const int signals_ignore[] = {
#ifdef SIGCHLD
      /**
       * Ignore SIGCHLD  - we have no children,
       * but may inherit others' children
       */
      SIGCHLD,
#endif
#ifdef _WIN32
      SIGINT
#else
      SIGPIPE
#endif
  };

  size_t i;
  for (i = 0; i < sizeof(signals_shutdown) / sizeof(signals_shutdown[0]); i++)
    signal(signals_shutdown[i], handler_shutdown);
  for (i = 0; i < sizeof(signals_error) / sizeof(signals_error[0]); i++)
    signal(signals_error[i], handler_error);
  for (i = 0; i < sizeof(signals_ignore) / sizeof(signals_ignore[0]); i++)
    signal(signals_ignore[i], SIG_IGN);

#ifdef SIGTRAP
  if (!foreground) signal(SIGTRAP, handler_error);
#endif
}

#ifdef _WIN32
static HANDLE g_shutdown_event;

DWORD WINAPI shutdown_thread(LPVOID) {
  // Wait forever until the shutdown event is signaled
  WaitForSingleObject(g_shutdown_event, INFINITE);

  g_eventLogger->info("Performing stop");
  globalData.theRestartFlag = perform_stop;
  return 0;
}
#endif

struct ThreadData {
  FILE *f;
  LogBuffer *logBuf;
  bool stop;
};

/**
 * This function/thread is responsible for getting
 * bytes from the log buffer and writing them
 * to the log file.
 */

void *async_log_func(void *args) {
  ThreadData *data = (ThreadData *)args;
  FILE *f = data->f;
  LogBuffer *logBuf = data->logBuf;
  const size_t get_bytes = 512;
  char buf[get_bytes + 1];
  size_t bytes;

  while (!data->stop) {
    if ((bytes = logBuf->get(buf, get_bytes))) {
      fwrite(buf, bytes, 1, f);
      fflush(f);
    }
  }

  while ((bytes = logBuf->get(buf, get_bytes, 1)))  // flush remaining logs
  {
    fwrite(buf, bytes, 1, f);
    fflush(f);
  }

  // print lost count in the end, if any
  size_t lost_count = logBuf->getLostCount();
  if (lost_count) {
    fprintf(f, LostMsgHandler::LOST_BYTES_FMT, lost_count);
    fflush(f);
  }

  return NULL;
}

static void log_memusage(const char *where = NULL) {
#ifdef DEBUG_RSS
  const char *location = (where != NULL) ? where : "Unknown";
  ndb_rusage ru;
  if (Ndb_GetRUsage(&ru, true) != 0) {
    g_eventLogger->error("Failed to get rusage");
  } else {
    g_eventLogger->info("ndbd.cpp %s : RSS : %llu kB", location, ru.ru_rss);
  }
#else
  (void)where;
#endif
}

void stop_async_log_func(NdbThread *thr, ThreadData &thr_args) {
  if (thr) {
    void *dummy_return_status;
    thr_args.stop = true;
    NdbThread_WaitFor(thr, &dummy_return_status);
  }
}

/**
 * [NODE-START] step 1 (init) covers the process startup before the
 * kernel blocks exist, see vm/NodeStartLog.hpp. The start type is not
 * known at this point. Elapsed times are anchored at
 * globalData.theNodeStartTicks, set at the top of ndbd_run.
 */
static void log_init_step(Uint32 sub, const char *verb, bool with_elapsed) {
  /* A sub-step counts from its own start: the end of the previous one
     (the node start for sub-step 1), see NodeStartLog.hpp. */
  static NDB_TICKS sub_start;
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  if (!NdbTick_IsValid(sub_start)) {
    sub_start = NdbTick_IsValid(globalData.theNodeStartTicks)
                    ? globalData.theNodeStartTicks
                    : now;
  }
  char buf[NodeStartLog::BUF_SIZE];
  Int64 elapsed = -1;
  if (with_elapsed) {
    elapsed = (Int64)NdbTick_Elapsed(sub_start, now).seconds();
  }
  NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_INIT, sub,
                     NodeState::ST_ILLEGAL_TYPE, verb, elapsed);
  if (sub > 0 && strcmp(verb, "completed") == 0) {
    /* The next sub-step starts now; memory touched from now on belongs
       to it and its progress lines count from here. */
    sub_start = now;
    ndbd_malloc_set_touch_report_substep(sub + 1);
    ndbd_malloc_set_touch_report_start(now);
  }
}

/**
 * [NODE-START] failed line for the step 1 exits that never reach
 * ErrorReporter. The error itself is logged by the caller just before;
 * call this before the asynchronous logger is stopped.
 */
static void log_init_failed(const char *what) {
  /* Claim the end of the narrative (see GlobalData::theNodeStartLogState)
     so a concurrent watchdog/ErrorReporter failure prints no second line. */
  Uint32 expected = GlobalData::NSL_STARTING;
  if (!globalData.theNodeStartLogState.compare_exchange_strong(
          expected, GlobalData::NSL_FAILED, std::memory_order_acq_rel)) {
    return;
  }
  char buf[NodeStartLog::BUF_SIZE];
  NodeStartLog::failed(buf, sizeof(buf), "init aborted, %s", what);
}

void ndbd_run(bool foreground, int report_fd, const char *connect_str,
              int force_nodeid, const char *bind_address, bool no_start,
              bool initial, bool initialstart, unsigned allocated_nodeid,
              int connect_retries, int connect_delay, size_t logbuffer_size,
              const char *tls_search_path, int mgm_tls_req) {
  // catchsigs() replaces the handler once the blocks are loaded
  signal(SIGTERM, handler_shutdown_during_init);

  log_memusage("ndbd_run");
  LogBuffer *logBuf = new LogBuffer(logbuffer_size);
  BufferedOutputStream *ndbouts_bufferedoutputstream =
      new BufferedOutputStream(logBuf);

  // Make ndbout point to the BufferedOutputStream.
  NdbOut_ReInit(ndbouts_bufferedoutputstream, ndbouts_bufferedoutputstream);

  struct NdbThread *log_threadvar = NULL;
  ThreadData thread_args = {stdout, logBuf, false};
  // Create log thread.
  log_threadvar =
      NdbThread_Create(async_log_func, (void **)&thread_args, 0,
                       (char *)"async_log_thread", NDB_THREAD_PRIO_MEAN);
#ifdef _WIN32
  {
    char shutdown_event_name[32];
    _snprintf(shutdown_event_name, sizeof(shutdown_event_name),
              "ndbd_shutdown_%d", GetCurrentProcessId());

    g_shutdown_event = CreateEvent(NULL, true, false, shutdown_event_name);
    if (g_shutdown_event == NULL) {
      g_eventLogger->error("Failed to create shutdown event, error: %d",
                           GetLastError());
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(1);
    }

    HANDLE thread = CreateThread(NULL, 0, &shutdown_thread, NULL, 0, NULL);
    if (thread == NULL) {
      g_eventLogger->error("couldn't start shutdown thread, error: %d",
                           GetLastError());
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(1);
    }
  }
#endif

  ndb_init_stacktrace();

  if (foreground) g_eventLogger->info("Ndb started in foreground");

  if (report_fd) {
    g_eventLogger->debug("Opening report stream on fd: %d", report_fd);
    // Open a stream for sending extra status to angel
    errno = 0;
    if (!(angel_info_w = fdopen(report_fd, "w"))) {
      g_eventLogger->error(
          "Failed to open stream for reporting "
          "to angel, error: %d (%s)",
          errno, strerror(errno));

      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }
  } else {
    // No reporting requested, open /dev/null
    const char *dev_null = IF_WIN("nul", "/dev/null");
    errno = 0;
    if (!(angel_info_w = fopen(dev_null, "w"))) {
      g_eventLogger->error(
          "Failed to open stream for reporting to "
          "'%s', error: %d (%s)",
          dev_null, errno, strerror(errno));
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }
  }

  g_eventLogger->info("SimSIMD dynamic dispatch: %d",
                      simsimd_uses_dynamic_dispatch());
  g_eventLogger->info("SimSIMD capabilities: %d, NEON[%d], SVE[%d], HASWELL[%d], "
                      "SKYLAKE[%d], ICE[%d], GENOA[%d], SAPPHIRE[%d], "
                      "TURIN[%d], SIERRA[%d]",
                      simsimd_capabilities(),
                      simsimd_uses_neon(),
                      simsimd_uses_sve(),
                      simsimd_uses_haswell(),
                      simsimd_uses_skylake(),
                      simsimd_uses_ice(),
                      simsimd_uses_genoa(),
                      simsimd_uses_sapphire(),
                      simsimd_uses_turin(),
                      simsimd_uses_sierra());
  if (initialstart) {
    g_eventLogger->info("Performing partial initial start of this Cluster");
  } else if (initial) {
    g_eventLogger->info(
        "Initial start of data node, ignoring any info on disk");
  } else {
    g_eventLogger->info(
        "Normal start of data node using checkpoint and log info if existing");
  }

  globalData.theNodeStartTicks = NdbTick_getCurrentTicks();
  log_init_step(0, "started", false);

  log_memusage("init1");

  globalEmulatorData.create();

  globalEmulatorData.theThreadConfig->init_crash_mutex();

  log_memusage("Emulator init");

  Configuration *theConfig = globalEmulatorData.theConfiguration;
  if (!theConfig->init(no_start, initial, initialstart)) {
    g_eventLogger->error("Failed to init Configuration");
    log_init_failed("could not initialize the configuration");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }

  log_memusage("Config init");

  /**
    Read the configuration from the assigned management server (could be
    a set of management servers, normally when we arrive here we have
    already assigned the nodeid, either by the operator or by the angel
    process.
  */
  theConfig->fetch_configuration(connect_str, force_nodeid, bind_address,
                                 allocated_nodeid, connect_retries,
                                 connect_delay, tls_search_path, opt_mgm_tls);

  /**
    Set the NDB DataDir, this is where we will locate log files and data
    files unless specifically configured to be elsewhere.
  */
  g_eventLogger->info("Changing directory to '%s'", NdbConfig_get_path(NULL));

  errno = 0;
  if (NdbDir::chdir(NdbConfig_get_path(NULL)) != 0) {
    g_eventLogger->warning("Cannot change directory to '%s', error: %d",
                           NdbConfig_get_path(NULL), errno);
    // Ignore error
  }

  log_memusage("Config fetch");

  log_init_step(1, "completed", true);
  ndbd_malloc_set_touch_report_frequency(
      globalData.theNodeStartLogReportFrequency);

  theConfig->setupConfiguration();
  {
    /**
     * The minimum setting of TransactionMemory is the reserved transaction
     * memory and an additional 4 MByte (128 pages) per LDM and TC instance.
     */
    const ndb_mgm_configuration_iterator * p =
      globalEmulatorData.theConfiguration->getOwnConfigIterator();
    if (p == 0)
    {
      g_eventLogger->error("Failed to create the own configuration iterator");
      log_init_failed("could not read the own configuration");
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }
    Uint64 reserved_transmem_bytes =
        globalEmulatorData.theSimBlockList->getTransactionMemoryNeed(
          globalData.ndbMtTcWorkers,
          globalData.ndbMtLqhWorkers,
          p);
    Uint64 min_transmem_bytes = reserved_transmem_bytes +
      (globalData.ndbMtTcWorkers + globalData.ndbMtLqhWorkers)
       * 128 * Uint64(GLOBAL_PAGE_SIZE);
    theConfig->setupMemoryConfiguration(min_transmem_bytes);
  }

  /* Find TLS key and certificate */
  globalTransporterRegistry.init_tls(tls_search_path, NODE_TYPE_DB,
                                     opt_mgm_tls);

  /* Check TLS configuration */
  const ndb_mgm_configuration_iterator *p =
      globalEmulatorData.theConfiguration->getOwnConfigIterator();
  require(p != nullptr);

  Uint32 requireCert = 0, requireTls = 0;
  ndb_mgm_get_int_parameter(p, CFG_NODE_REQUIRE_CERT, &requireCert);
  ndb_mgm_get_int_parameter(p, CFG_DB_REQUIRE_TLS, &requireTls);

  if ((requireCert || requireTls) && !globalTransporterRegistry.canUseTls()) {
    if (openssl_version_ok)
      g_eventLogger->error(
          "Shutting down. Configuration requires TLS, but TLS setup failed.");
    else
      g_eventLogger->error(
          "Shutting down. This version of OpenSSL is not supported.");
    log_init_failed(openssl_version_ok ? "no valid TLS certificate"
                                       : "unsupported OpenSSL version");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }

  if (requireTls) {
    g_eventLogger->info("This node will require TLS for all connections.");
  }

  /**
    Printout various information about the threads in the
    run-time environment
  */
  if (get_multithreaded_config(globalEmulatorData)) {
    log_init_failed("invalid thread configuration");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }
  systemInfo(*theConfig);

  /**
    Start the watch-dog thread before we start allocating memory.
    Allocation of memory can be a very time-consuming process.
    The watch-dog will have a special timeout for the phase where
    we allocate memory.
  */
  NdbThread *pWatchdog = globalEmulatorData.theWatchDog->doStart();

  log_memusage("Watchdog started");

  g_eventLogger->info("Memory Allocation for global memory pools Starting");
  {
    /*
     * Memory allocation can take a long time for large memory.
     *
     * So we want the watchdog to monitor the process of initial allocation.
     */
    Uint32 watchCounter;
    watchCounter = 9;  //  Means "doing allocation"
    globalEmulatorData.theWatchDog->registerWatchedThread(&watchCounter, 0);
    if (init_global_memory_manager(globalEmulatorData, &watchCounter) != 0) {
      log_init_failed("global memory allocation failed");
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(1);
    }
    globalEmulatorData.theWatchDog->unregisterWatchedThread(0);
  }
  g_eventLogger->info("Memory Allocation for global memory pools Completed");

  log_init_step(2, "completed", true);
  log_memusage("Global memory pools allocated");

  bool have_password_option =
      g_filesystem_password_state.have_password_option();
  Uint32 encrypted_file_system = 0;
  ndb_mgm_get_int_parameter(p, CFG_DB_ENCRYPTED_FILE_SYSTEM,
                            &encrypted_file_system);
  if (have_password_option && encrypted_file_system == 0) {
    g_eventLogger->warning(
        "Data node is not configured with "
        "EncryptedFileSystem=1, filesystem password will be ignored");
  }
  if (!have_password_option && encrypted_file_system == 1) {
    g_eventLogger->info(
        "Data node configured to have encryption "
        "but password not provided");
    log_init_failed("filesystem encryption password not provided");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }

  if (have_password_option && encrypted_file_system == 1) {
    const char *pwd = g_filesystem_password_state.get_password();
    size_t pwd_size = g_filesystem_password_state.get_password_length();
    if (pwd_size <= 0) {
      g_eventLogger->info(
          "Invalid filesystem password, "
          "empty password not allowed");
      log_init_failed("invalid filesystem password");
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }
    if (pwd_size > MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH) {
      g_eventLogger->info(
          "Invalid filesystem password, "
          "too long");
      log_init_failed("invalid filesystem password");
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }

    memcpy(globalData.filesystemPassword, pwd, pwd_size);
    globalData.filesystemPasswordLength = pwd_size;
    require(globalData.filesystemPasswordLength > 0);
  }

  /* Initialise g_conf_max_send_delay in mt.cpp */
  Uint32 max_send_delay = 125;
  ndb_mgm_get_int_parameter(p, CFG_DB_MAX_SEND_DELAY, &max_send_delay);
  mt_setMaxSendDelay(max_send_delay);

  /**
    Initialise the data of the run-time environment, this prepares the
    data setup for the various threads that need to communicate using
    our internal memory. The threads haven't started yet, but as soon as
    they start they will be ready to communicate.
  */
  globalEmulatorData.theThreadConfig->init();

  {
    /**
     * The tables of the ASCII fast path of LIKE (NdbSqlUtil, RONDB-1124)
     * cost about 23,500 wildcmp calls per collation. Derive them here,
     * before the block threads start, so that no signal executes them.
     */
    const NDB_TICKS likeStart = NdbTick_getCurrentTicks();
    const Uint32 likeCollations = NdbSqlUtil::init_like_ascii_fast_path();
    const Uint64 likeMicros =
        NdbTick_Elapsed(likeStart, NdbTick_getCurrentTicks()).microSec();
    g_eventLogger->info(
        "LIKE ASCII fast path: %u collations ready in %llu microseconds",
        likeCollations, static_cast<unsigned long long>(likeMicros));
  }

  {
    /**
     * CPU binding of the asynchronous log thread. The error handler is
     * not installed yet (catchsigs() follows the block load), so a
     * binding failure is returned here and reported as a start failure
     * through the same drained early-exit path as the other step 1 exits.
     */
    bool lock_cpu_failed = false;
    globalEmulatorData.theConfiguration->addThread(log_threadvar, NdbfsThread,
                                                   false, &lock_cpu_failed);
    if (lock_cpu_failed) {
      g_eventLogger->error(
          "Failed to lock the log thread to its configured CPU");
      log_init_failed("could not lock the log thread to its configured CPU");
      stop_async_log_func(log_threadvar, thread_args);
      ndbd_exit(-1);
    }
  }

  log_memusage("Thread config initialised");

#ifdef VM_TRACE
  // Initialize signal logger before block constructors
  errno = 0;
  char *signal_log_name = NdbConfig_SignalLogFileName(globalData.ownId);
  FILE *signalLog = fopen(signal_log_name, "a");
  if (signalLog) {
    globalSignalLoggers.setOutputStream(signalLog);
    globalSignalLoggers.setOwnNodeId(globalData.ownId);

    const char *p = NdbEnv_GetEnv("NDB_SIGNAL_LOG", (char *)0, 0);
    if (p != 0) {
      fprintf(signalLog, "START\n");
      fflush(signalLog);

      char buf[200];
      BaseString::snprintf(buf, sizeof(buf), "BLOCK=%s", p);
      for (char *q = buf; *q != 0; q++) *q = toupper(toascii(*q));
      g_eventLogger->info("Turning on signal logging using block spec.: '%s'",
                          buf);
      globalSignalLoggers.log(SignalLoggerManager::LogInOut, buf);
      globalData.testOn = 1;
    }
  } else {
    // Failed to open signal log, print an error and ignore
    g_eventLogger->info("Failed to open signal logging file '%s', errno: %d",
                        signal_log_name, errno);
  }
  free(signal_log_name);
#endif

  /** Create all the blocks used by the run-time environment. */
  g_eventLogger->info("Loading blocks for data node run-time environment");
  // Load blocks (both main and workers)
  globalEmulatorData.theSimBlockList->load(globalEmulatorData);

  log_memusage("Load blocks completed");

  catchsigs(foreground);

  /**
   * Send the start signal to the CMVMI block. The start will however
   * not start until we have started the thread that runs the CMVMI
   * block. As soon as this thread starts it will find the signal
   * there to execute and we can start executing signals.
   */
  switch(globalData.theRestartFlag){
  case initial_state:
    g_eventLogger->info("Send a START_ORD signal as part of initial state");
    globalEmulatorData.theThreadConfig->doStart(NodeState::SL_CMVMI);
    break;
  case perform_start:
    g_eventLogger->info("Send 2 START_ORD signals to get start phases going");
    globalEmulatorData.theThreadConfig->doStart(NodeState::SL_CMVMI);
    globalEmulatorData.theThreadConfig->doStart(NodeState::SL_STARTING);
    break;
  default:
    assert("Illegal state globalData.theRestartFlag" == 0);
  }

  /**
    Before starting the run-time environment we also need to activate the
    send and receive services. We need for some cases to prepare some data
    in the TransporterRegistry before we start the communication service.
    The connection to the management server is reused as a connection to
    the management server node.
    The final steps is to start the client connections, these are all the
    nodes that we need to be client in the communication setup. Then start
    the socket server where other nodes can connect to us for those nodes
    where our node is the server part of the connection. The logic is that
    the node with the lower nodeid is the server and the other one the client,
    this can be changed by the configuration. This is implemented by the
    management server in the function fixPortNumber.
  */
  g_eventLogger->info("Starting Sending services");
  globalTransporterRegistry.startSending();
  g_eventLogger->info("Starting Receiving services");
  globalTransporterRegistry.startReceiving();
  g_eventLogger->info("Starting Transporter services");
  if (!globalTransporterRegistry.start_service(*globalEmulatorData.m_socket_server,
                                               globalData.theUseOnlyIPv4Flag))
  {
    g_eventLogger->info("globalTransporterRegistry.start_service() failed");
    log_init_failed("could not start the transporter service");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }
  {
    /**
     * Test hook: widen the window between the configuration fetch and
     * the mgm transporter conversion below, so tests can restart the
     * mgmd inside it (testMgmd -n MgmTransporterConvertRetry).
     */
    char buf[32];
    const char *delay =
        NdbEnv_GetEnv("NDB_TEST_DELAY_MGM_CONVERT", buf, sizeof(buf));
    if (delay != nullptr && atoi(delay) > 0)
    {
      g_eventLogger->info(
          "Test hook: delaying mgm transporter conversion %d seconds",
          atoi(delay));
      NdbSleep_SecSleep(atoi(delay));
    }
  }

  // Re-use the mgm handle as a transporter
  g_eventLogger->info("Reuse connection to NDB management server");
  if (!globalTransporterRegistry.connect_client(
          theConfig->get_mgm_handle_ptr()))
  {
    /**
     * The mgm connection was lost between the configuration fetch and
     * the transporter conversion (e.g. the mgmd restarted).  The
     * connectstring is proven working, the configuration was just
     * fetched over it, so retry with a fresh connection for a bounded
     * time before treating this as a permanent error.
     */
    const int max_attempts = 12;
    const int retry_delay_secs = 5;
    int attempts_left = max_attempts;
    bool connected = false;
    while (!connected && attempts_left > 0)
    {
      g_eventLogger->warning(
          "Failed to convert mgm connection to a transporter, "
          "reconnecting to management server (%d attempts left)",
          attempts_left);
      attempts_left--;
      NdbSleep_SecSleep(retry_delay_secs);
      connected =
          theConfig->get_config_retriever()->reconnect(0, 0, 0) == 0 &&
          globalTransporterRegistry.connect_client(
              theConfig->get_mgm_handle_ptr());
    }
    if (!connected)
      ERROR_SET(fatal, NDBD_EXIT_CONNECTION_SETUP_FAILED,
                "Failed to convert mgm connection to a transporter", __FILE__);
    g_eventLogger->info("Reconnected to NDB management server");
  }
  NdbThread *pTrp = globalTransporterRegistry.start_clients();
  if (pTrp == 0) {
    g_eventLogger->info("globalTransporterRegistry.start_clients() failed");
    log_init_failed("could not start the transporter client thread");
    stop_async_log_func(log_threadvar, thread_args);
    ndbd_exit(-1);
  }
  NdbThread *pSockServ = globalEmulatorData.m_socket_server->startServer();

  /**
    Report the new threads started, there is one thread started now to handle
    the watchdog, one to handle the socket server part and one to regularly
    attempt to connect as client to other nodes.
  */
  globalEmulatorData.theConfiguration->addThread(pTrp, SocketClientThread);
  globalEmulatorData.theConfiguration->addThread(pWatchdog, WatchDogThread);
  globalEmulatorData.theConfiguration->addThread(pSockServ, SocketServerThread);

  g_eventLogger->info("Starting the data node run-time environment");

  log_init_step(3, "completed", true);
  {
    /**
      We have finally arrived at the point where we start the run-time
      environment, in this method we will create the needed threads.
      We still have two different ThreadConfig objects, one to run
      ndbd (the single threaded variant of the data node process) and
      one to run ndbmtd (the multithreaded variant of the data node
      process).

      Mostly the ndbmtd should be used, but there could still be
      cases where someone prefers the single-threaded variant since
      this can provide lower latency if throughput isn't an issue.
    */
    NdbThread *pThis = NdbThread_CreateObject(0);
    globalEmulatorData.theThreadConfig->ipControlLoop(pThis);
  }
  g_eventLogger->info("The data node run-time environment has been stopped");

  /**
    The data node process is stopping, we remove the watchdog thread, the
    socket server and socket client thread from the list of running
    threads.
  */
  globalEmulatorData.theConfiguration->removeThread(pWatchdog);
  globalEmulatorData.theConfiguration->removeThread(pTrp);
  globalEmulatorData.theConfiguration->removeThread(pSockServ);

  NdbShutdown(0, NST_Normal);

  /**
   * Stopping the log thread is done at the very end since the
   * data node logs should be available until complete shutdown.
   */
  logBuf->stop();
  stop_async_log_func(log_threadvar, thread_args);
  globalEmulatorData.theConfiguration->removeThread(log_threadvar);
  NdbThread_Destroy(&log_threadvar);
  delete logBuf;
  delete ndbouts_bufferedoutputstream;
  ndbd_exit(0);
}

extern bool opt_core;

// instantiated and updated in NdbcntrMain.cpp
extern Uint32 g_currentStartPhase;

void NdbShutdown(int error_code, NdbShutdownType type,
                 NdbRestartType restartType) {
  globalData.theStopFlag = true;
  if (type == NST_ErrorInsert) {
    type = NST_Restart;
    restartType =
        (NdbRestartType)
            globalEmulatorData.theConfiguration->getRestartOnErrorInsert();
    if (restartType == NRT_Default) {
      type = NST_ErrorHandler;
      globalEmulatorData.theConfiguration->stopOnError(true);
    }
  }

  if ((type ==
       NST_ErrorHandlerSignal) ||  // Signal handler has already locked mutex
      (NdbMutex_Trylock(theShutdownMutex) == 0)) {
    globalData.theRestartFlag = perform_stop;

    bool restart = false;

    if ((type != NST_Normal &&
         globalEmulatorData.theConfiguration->stopOnError() == false) ||
        type == NST_Restart) {
      restart = true;
    }

    const char *shutting = "shutting down";
    if (restart) {
      shutting = "restarting";
    }

    switch (type) {
      case NST_Normal:
        g_eventLogger->info("Shutdown initiated");
        break;
      case NST_Watchdog:
        g_eventLogger->info("Watchdog %s system", shutting);
        break;
      case NST_ErrorHandler:
        g_eventLogger->info("Error handler %s system", shutting);
        break;
      case NST_ErrorHandlerSignal:
        g_eventLogger->info("Error handler signal %s system", shutting);
        break;
      case NST_Restart:
        g_eventLogger->info("Restarting system");
        break;
      default:
        g_eventLogger->info("Error handler %s system (unknown type: %u)",
                            shutting, (unsigned)type);
        type = NST_ErrorHandler;
        break;
    }

    const char *exitAbort = 0;
    if (opt_core)
      exitAbort = "aborting";
    else
      exitAbort = "exiting";

    if (type == NST_Watchdog) {
      /**
       * Very serious, don't attempt to free, just die!!
       */
      g_eventLogger->info("Watchdog shutdown completed - %s", exitAbort);
#ifdef ERROR_INSERT
      const Uint32 shf =
          globalEmulatorData.theConfiguration->getShutdownHandlingFault();
      if (shf != 0) {
        if (shf == Configuration::SHF_DELAY_AFTER_WRITING_ERRORLOG ||
            shf == Configuration::SHF_DELAY_WHILE_WRITING_ERRORLOG) {
          g_eventLogger->info(
              "ERROR_INSERT : Watchdog choosing restart rather than hard exit "
              "for test pass");
          childExit(error_code, NRT_NoStart_Restart, g_currentStartPhase);
        }
      }
#endif
      if (opt_core) {
        childAbort(error_code, -1, g_currentStartPhase);
      } else {
        childExit(error_code, -1, g_currentStartPhase);
      }
    }

#ifdef ERROR_INSERT
#ifndef _WIN32
    if (globalEmulatorData.theConfiguration->getShutdownHandlingFault() ==
        Configuration::SHF_UNIX_SIGNAL) {
      const Uint32 sigId =
          globalEmulatorData.theConfiguration->getShutdownHandlingFaultExtra();
      g_eventLogger->info("ERROR_INSERT : Raising unix signal %u to self",
                          sigId);
      kill(getpid(), sigId);
      while (true) NdbSleep_MilliSleep(10);
    }
#endif
#endif

    globalEmulatorData.theWatchDog->doStop();

#ifdef VM_TRACE
    FILE *outputStream = globalSignalLoggers.setOutputStream(0);
    if (outputStream != 0) fclose(outputStream);
#endif

      /**
       * Don't touch transporter here (yet)
       *   cause with ndbmtd, there are locks and nasty stuff
       *   and we don't know which we are holding...
       */
#ifdef NOT_YET

    /**
     * Stop all transporter connection attempts and accepts
     */
    globalEmulatorData.m_socket_server->stopServer();
    globalEmulatorData.m_socket_server->stopSessions();
    globalTransporterRegistry.stop_clients();

    /**
     * Stop transporter communication with other nodes
     */
    globalTransporterRegistry.stopSending();
    globalTransporterRegistry.stopReceiving();

    /**
     * Remove all transporters
     */
    globalTransporterRegistry.removeAll();
#endif

    if (type == NST_ErrorInsert && opt_core) {
      // Unload some structures to reduce size of core
      globalEmulatorData.theSimBlockList->unload();
      NdbMutex_Unlock(theShutdownMutex);
      globalEmulatorData.destroy();
    }

    if (type != NST_Normal && type != NST_Restart) {
      g_eventLogger->info("Error handler shutdown completed - %s", exitAbort);
      if (opt_core) {
        childAbort(error_code, -1, g_currentStartPhase);
      } else {
        childExit(error_code, -1, g_currentStartPhase);
      }
    }

    /**
     * This is a normal restart, depend on angel
     */
    if (type == NST_Restart) {
      childExit(error_code, restartType, g_currentStartPhase);
    }

    g_eventLogger->info("Shutdown completed - exiting");
  } else {
    /**
     * Shutdown is already in progress
     */

    /**
     * If this is the watchdog, kill system the hard way
     */
    if (type == NST_Watchdog) {
      g_eventLogger->info("Watchdog is killing system the hard way");
#if defined VM_TRACE
      childAbort(error_code, -1, g_currentStartPhase);
#else
      childExit(error_code, -1, g_currentStartPhase);
#endif
    }

    while (true) NdbSleep_MilliSleep(10);
  }
}
