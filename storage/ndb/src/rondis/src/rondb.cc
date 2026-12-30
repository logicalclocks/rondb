/*
   Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.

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

#include "server_thread.h"
#include "pink_conn.h"
#include "redis_conn.h"
#include "pink_thread.h"
#include "rondb.h"
#include "common.h"
#include "table_definitions.h"
#include "commands.h"
#include <strings.h>
#include <cassert>
#include <mutex>
#include <mysql.h>
#include <unistd.h>
#include <NdbTick.h>
#include <random>

//#define DEBUG_NDB_CMD 1

#ifdef DEBUG_NDB_CMD
#define DEB_NDB_CMD(arglist) do { printf arglist ; } while (0)
#else
#define DEB_NDB_CMD(arglist)
#endif

/**
 * Ndb objects are not thread-safe. Hence, each worker thread / RonDB
 * connection should have its own Ndb object. If we have more worker
 * threads than cluster connections, we can create multiple Ndb objects
 * from a single cluster connection.
 * Essentially we want:
 *    num worker threads == number Ndbs objects
 * whereby some cluster connections may have created more Ndb objects
 * than others.
*/
int initialize_ndb_objects(const char *connect_string, int num_ndb_objects) {
  Ndb_cluster_connection *rondb_conn[RONDIS_MAX_CONNECTIONS];
  for (unsigned int i = 0; i < RONDIS_MAX_CONNECTIONS; i++) {
    rondb_conn[i] = new Ndb_cluster_connection(connect_string);
    if (rondb_conn[i]->connect() != 0) {
      printf("Failed with RonDB MGMd connection nr. %d\n", i);
      return -1;
    }
    printf("RonDB MGMd connection nr. %d is ready\n", i);
    if (rondb_conn[i]->wait_until_ready(30, 0) != 0) {
      printf("Failed with RonDB data node connection nr. %d\n", i);
      return -1;
    }
    printf("RonDB data node connection nr. %d is ready\n", i);
  }
  for (int j = 0; j < num_ndb_objects; j++) {
    int connection_num = j % RONDIS_MAX_CONNECTIONS;
    Ndb *ndb = new Ndb(rondb_conn[connection_num], REDIS_DB_NAME);
    if (ndb == nullptr) {
      printf("Failed creating Ndb object nr. %d for"
             " cluster connection %d\n",
             j, connection_num);
      return -1;
    }
    if (ndb->init(MAX_PARALLEL_KEY_OPS) != 0) {
      printf("Failed initializing Ndb object nr. %d for"
             " cluster connection %d\n",
             j, connection_num);
      return -1;
    }
    printf("Successfully initialized Ndb object nr. %d for"
           " cluster connection %d\n",
           j, connection_num);
    ndb_objects[j] = ndb;
  }
  return 0;
}

#define INSIDE_RDRS2 1
#define RONDIS_STANDALONE 2

int rondis_execution_variant = 0;
int setup_rondb(const char *connect_string, int num_ndb_objects) {
  // Creating static thread-safe Ndb objects for all connections
  assert(rondis_execution_variant == 0);
  rondis_execution_variant = RONDIS_STANDALONE;
  ndb_init();
  int res = initialize_ndb_objects(connect_string, num_ndb_objects);
  if (res != 0) {
    return res;
  }
  Ndb *ndb = ndb_objects[0];
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  if (init_string_records(dict, 0) != 0) {
    printf("Failed initializing records for Redis data type STRING;"
           " error: %s\n",
           ndb->getNdbError().message);
    return -1;
  }
  return 0;
}

void rondb_end() {
    ndb_end(0);
}

void print_args(const pink::RedisCmdArgsType &argv) {
  for (const auto &arg : argv) {
    printf("%s ", arg.c_str());
  }
  printf("\n");
}

void* (*g_get_ndb_object_func_ptr)(int);
void (*g_return_ndb_object_func_ptr)(void*,int);
void (*g_exit_func_ptr)(void);
void* (*g_start_cmd_func_ptr)(void);
void (*g_end_cmd_func_ptr)(void*);
Uint32 g_first_thread_id = 0;
Uint32 *g_current_database_index;
bool g_is_incr_decr_dirty[MAX_NUM_DATABASES];
bool g_opt_small_values_flag[MAX_NUM_DATABASES];
bool g_records_initialized[MAX_NUM_DATABASES] = {false};
std::mutex g_records_init_mutex;
Uint32 g_num_databases = 0;
int g_num_threads = 0;

// Maximum time to wait for MySQL to be ready (in seconds)
#define MYSQL_READY_TIMEOUT_SECONDS 120
// Sleep interval between retries (in seconds)
#define MYSQL_READY_RETRY_INTERVAL 2
// Read/write timeout of the table-creation connection (in seconds). It must
// outlast ndb_schema_dist_timeout (120 s by default): an NDB DDL can wait
// that long for a slow schema distribution participant and still succeed,
// and a client timeout firing first only turns that into a lost connection.
#define MYSQL_DDL_TIMEOUT_SECONDS 130

struct RondisMysqlTarget {
  const char *host;
  Uint32 port;
  const char *user;
  const char *password;
};

// Allocates a handle with the options every table-creation connection needs,
// including the reconnects below. Returns nullptr when out of memory.
static MYSQL *init_rondis_mysql() {
  MYSQL *conn = mysql_init(nullptr);
  if (conn == nullptr) {
    return nullptr;
  }
  // Force TCP protocol instead of Unix socket (avoids socket not found errors)
  unsigned int protocol = MYSQL_PROTOCOL_TCP;
  unsigned int connect_timeout = 10;
  unsigned int ddl_timeout = MYSQL_DDL_TIMEOUT_SECONDS;
  mysql_options(conn, MYSQL_OPT_PROTOCOL, &protocol);
  mysql_options(conn, MYSQL_OPT_CONNECT_TIMEOUT, &connect_timeout);
  mysql_options(conn, MYSQL_OPT_READ_TIMEOUT, &ddl_timeout);
  mysql_options(conn, MYSQL_OPT_WRITE_TIMEOUT, &ddl_timeout);
  return conn;
}

static bool connect_rondis_mysql(MYSQL *conn, const RondisMysqlTarget &target) {
  return mysql_real_connect(conn, target.host, target.user, target.password,
                            nullptr, target.port, nullptr, 0) != nullptr;
}

// Helper function to execute a query with retry for NDB not-ready errors.
// A lost connection (2006/2013, e.g. the server restarted) is replaced by a
// new one before retrying, which is safe as every statement here is
// idempotent (IF NOT EXISTS). *conn may change, and is nullptr only if a new
// handle could not be allocated.
// Returns 0 on success, -1 on permanent failure
static int execute_query_with_retry(MYSQL **conn,
                                    const RondisMysqlTarget &target,
                                    const char *query,
                                    int *elapsed_seconds) {
  while (*elapsed_seconds < MYSQL_READY_TIMEOUT_SECONDS) {
    if (mysql_query(*conn, query) == 0) {
      return 0;  // Success
    }

    unsigned int err = mysql_errno(*conn);
    // Error codes that indicate NDB is not ready yet or temporary issues:
    // 157 = ER_GET_ERRNO with NDB error (cluster not ready)
    // 1005 = Can't create table (often NDB not ready)
    // 1296 = Got error from NDB (cluster not connected)
    // 1297 = Got temporary error from NDB
    // 4009 = Cluster failure (node failure)
    // 1412 = Table definition has changed (schema distribution in progress)
    // 2006 = MySQL server has gone away
    // 2013 = Lost connection to MySQL server during query
    // 1205 = Lock wait timeout exceeded
    // 1213 = Deadlock found
    if (err == 157 || err == 1005 || err == 1296 || err == 1297 ||
        err == 4009 || err == 1412 || err == 2006 || err == 2013 ||
        err == 1205 || err == 1213) {
      printf("NDB/MySQL not ready, retrying in %d seconds: %s (error %u)\n",
             MYSQL_READY_RETRY_INTERVAL, mysql_error(*conn), err);
      sleep(MYSQL_READY_RETRY_INTERVAL);
      *elapsed_seconds += MYSQL_READY_RETRY_INTERVAL;
      if (err == 2006 || err == 2013) {
        // The connection is gone; resending on it would only fail again.
        mysql_close(*conn);
        *conn = init_rondis_mysql();
        if (*conn == nullptr) {
          printf("Failed to reinitialize MySQL connection\n");
          return -1;
        }
        if (!connect_rondis_mysql(*conn, target)) {
          // The next mysql_query fails with 2006 and retries the reconnect.
          printf("Reconnecting to MySQL failed: %s\n", mysql_error(*conn));
        }
      }
      continue;
    }

    // For other errors, check if it's a "table already exists" which is OK
    if (err == 1050) {  // Table already exists
      return 0;
    }

    // Permanent error
    printf("Permanent error executing query: %s (error %u)\n", mysql_error(*conn), err);
    return -1;
  }
  printf("Timeout waiting for query to succeed after %d seconds\n", *elapsed_seconds);
  return -1;  // Timeout
}

/**
 * The table definitions below must be kept in sync with
 * storage/ndb/src/rondis/sql/create_rondis_tables.sql and
 * mysql-test/suite/rondis/include/create_rondis_tables.inc,
 * and with what table_definitions.cc expects.
 */
int create_rondis_tables(const char *mysql_host,
                         Uint32 mysql_port,
                         const char *mysql_user,
                         const char *mysql_password,
                         Uint32 num_databases) {
  const RondisMysqlTarget target{mysql_host, mysql_port, mysql_user,
                                 mysql_password};
  MYSQL *conn = init_rondis_mysql();
  if (conn == nullptr) {
    printf("Failed to initialize MySQL connection\n");
    return -1;
  }

  // Retry connecting to MySQL with timeout
  int elapsed_seconds = 0;
  while (elapsed_seconds < MYSQL_READY_TIMEOUT_SECONDS) {
    if (connect_rondis_mysql(conn, target)) {
      break;  // Connected successfully
    }

    printf("Waiting for MySQL connection at %s:%u: %s\n",
           mysql_host, mysql_port, mysql_error(conn));
    sleep(MYSQL_READY_RETRY_INTERVAL);
    elapsed_seconds += MYSQL_READY_RETRY_INTERVAL;

    // Reinitialize connection for retry
    mysql_close(conn);
    conn = init_rondis_mysql();
    if (conn == nullptr) {
      printf("Failed to reinitialize MySQL connection\n");
      return -1;
    }
  }

  if (elapsed_seconds >= MYSQL_READY_TIMEOUT_SECONDS) {
    printf("Timeout connecting to MySQL after %d seconds\n",
           MYSQL_READY_TIMEOUT_SECONDS);
    mysql_close(conn);
    return -1;
  }

  printf("Connected to MySQL at %s:%u for Rondis table creation\n",
         mysql_host, mysql_port);
  fflush(stdout);

  // Wait for MySQL to be fully ready by testing a simple query first
  printf("Testing MySQL connection with simple query...\n");
  fflush(stdout);
  while (elapsed_seconds < MYSQL_READY_TIMEOUT_SECONDS) {
    if (mysql_query(conn, "SELECT 1") == 0) {
      MYSQL_RES *result = mysql_store_result(conn);
      if (result != nullptr) {
        mysql_free_result(result);
        printf("MySQL is responsive\n");
        fflush(stdout);
        break;
      }
    }
    printf("MySQL not ready yet, retrying: %s\n", mysql_error(conn));
    fflush(stdout);
    sleep(MYSQL_READY_RETRY_INTERVAL);
    elapsed_seconds += MYSQL_READY_RETRY_INTERVAL;
  }

  if (elapsed_seconds >= MYSQL_READY_TIMEOUT_SECONDS) {
    printf("Timeout waiting for MySQL to be ready\n");
    mysql_close(conn);
    return -1;
  }

  // Wait for NDB to be fully connected by checking ndbcluster engine status
  // This query will hang or fail if NDB is not ready
  printf("Waiting for NDB cluster to be ready...\n");
  fflush(stdout);
  while (elapsed_seconds < MYSQL_READY_TIMEOUT_SECONDS) {
    // Check if we can see the ndbcluster engine and it's working
    if (mysql_query(conn, "SHOW ENGINE NDBCLUSTER STATUS") == 0) {
      MYSQL_RES *result = mysql_store_result(conn);
      if (result != nullptr) {
        // Check if we got rows (NDB is connected)
        if (mysql_num_rows(result) > 0) {
          mysql_free_result(result);
          printf("NDB cluster is ready\n");
          fflush(stdout);
          break;
        }
        mysql_free_result(result);
      }
    }
    printf("NDB not ready yet: %s\n", mysql_error(conn));
    fflush(stdout);
    sleep(MYSQL_READY_RETRY_INTERVAL);
    elapsed_seconds += MYSQL_READY_RETRY_INTERVAL;
  }

  if (elapsed_seconds >= MYSQL_READY_TIMEOUT_SECONDS) {
    printf("Timeout waiting for NDB cluster to be ready\n");
    mysql_close(conn);
    return -1;
  }

  for (Uint32 db_id = 0; db_id < num_databases; db_id++) {
    char query[32768];

    // Create database if not exists (with retry for NDB readiness)
    snprintf(query, sizeof(query),
             "CREATE DATABASE IF NOT EXISTS %s_%u",
             REDIS_DB_NAME, db_id);
    printf("Executing: %s\n", query);
    fflush(stdout);
    if (execute_query_with_retry(&conn, target, query, &elapsed_seconds) != 0) {
      printf("Failed to create database %s_%u: %s\n",
             REDIS_DB_NAME, db_id, mysql_error(conn));
      mysql_close(conn);
      return -1;
    }
    printf("Database %s_%u ready\n", REDIS_DB_NAME, db_id);

    // Create string_keys table (with retry for NDB readiness)
    snprintf(query, sizeof(query),
      "CREATE TABLE IF NOT EXISTS %s_%u.%s("
      "  redis_key_id BIGINT UNSIGNED NOT NULL,"
      "  redis_key VARBINARY(%u) NOT NULL,"
      "  rondb_key BIGINT UNSIGNED AUTO_INCREMENT NULL,"
      "  value_data_type INT UNSIGNED NOT NULL,"
      "  tot_value_len INT UNSIGNED NOT NULL,"
      "  num_rows INT UNSIGNED NOT NULL,"
      "  value_start VARBINARY(%u) NOT NULL,"
      "  expiry_date TIMESTAMP NULL,"
      "  KEY ttl_index(expiry_date),"
      "  PRIMARY KEY (redis_key_id, redis_key),"
      "  UNIQUE KEY (rondb_key) USING HASH"
      ") ENGINE NDB CHARSET=latin1 "
      "COMMENT=\"NDB_TABLE=PARTITION_BALANCE=FOR_RP_BY_LDM_X_8,"
      "TTL=0@expiry_date\"",
      REDIS_DB_NAME, db_id, KEY_TABLE_NAME,
      MAX_KEY_VALUE_LEN, INLINE_VALUE_LEN);
    if (execute_query_with_retry(&conn, target, query, &elapsed_seconds) != 0) {
      printf("Failed to create table %s_%u.%s: %s\n",
             REDIS_DB_NAME, db_id, KEY_TABLE_NAME, mysql_error(conn));
      mysql_close(conn);
      return -1;
    }
    printf("Table %s_%u.%s ready\n", REDIS_DB_NAME, db_id, KEY_TABLE_NAME);

    // Create hset_keys table (with retry for NDB readiness).
    // Phase 1.10c.1: redis_key_id is NULL for string rows, non-NULL
    // for hash rows. AUTO_INCREMENT moved to hset_key_id_sequence
    // below so writing NULL is a stored discriminator rather than
    // allocation input.
    snprintf(query, sizeof(query),
      "CREATE TABLE IF NOT EXISTS %s_%u.%s("
      "  redis_key VARBINARY(%u) NOT NULL,"
      "  redis_key_id BIGINT UNSIGNED NULL DEFAULT NULL,"
      "  field_count INT UNSIGNED NOT NULL DEFAULT 0,"
      "  expiry_date TIMESTAMP NULL,"
      "  KEY ttl_index(expiry_date),"
      "  PRIMARY KEY (redis_key) USING HASH,"
      "  UNIQUE KEY (redis_key_id) USING HASH"
      ") ENGINE NDB CHARSET=latin1 "
      "COMMENT=\"NDB_TABLE=PARTITION_BALANCE=FOR_RP_BY_LDM_X_8,"
      "TTL=0@expiry_date\"",
      REDIS_DB_NAME, db_id, HSET_KEY_TABLE_NAME, MAX_KEY_VALUE_LEN);
    if (execute_query_with_retry(&conn, target, query, &elapsed_seconds) != 0) {
      printf("Failed to create table %s_%u.%s: %s\n",
             REDIS_DB_NAME, db_id, HSET_KEY_TABLE_NAME, mysql_error(conn));
      mysql_close(conn);
      return -1;
    }
    printf("Table %s_%u.%s ready\n", REDIS_DB_NAME, db_id, HSET_KEY_TABLE_NAME);

    // Create hset_key_id_sequence table - the sole source of fresh
    // hash redis_key_id values (Phase 1.10c.1). HSET preallocates
    // from this table's AUTO_INCREMENT and writes the explicit id
    // into hset_keys.redis_key_id.
    snprintf(query, sizeof(query),
      "CREATE TABLE IF NOT EXISTS %s_%u.%s("
      "  redis_key_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,"
      "  PRIMARY KEY (redis_key_id) USING HASH"
      ") ENGINE NDB CHARSET=latin1",
      REDIS_DB_NAME, db_id, HSET_KEY_ID_SEQUENCE_TABLE_NAME);
    if (execute_query_with_retry(&conn, target, query, &elapsed_seconds) != 0) {
      printf("Failed to create table %s_%u.%s: %s\n",
             REDIS_DB_NAME, db_id, HSET_KEY_ID_SEQUENCE_TABLE_NAME,
             mysql_error(conn));
      mysql_close(conn);
      return -1;
    }
    printf("Table %s_%u.%s ready\n",
           REDIS_DB_NAME, db_id, HSET_KEY_ID_SEQUENCE_TABLE_NAME);

    // Create string_values table (with retry for NDB readiness)
    snprintf(query, sizeof(query),
      "CREATE TABLE IF NOT EXISTS %s_%u.%s("
      "  rondb_key BIGINT UNSIGNED NOT NULL,"
      "  ordinal INT UNSIGNED NOT NULL,"
      "  expiry_date TIMESTAMP NULL,"
      "  value VARBINARY(%u) NOT NULL,"
      "  KEY ttl_index(expiry_date),"
      "  PRIMARY KEY (rondb_key, ordinal)"
      ") ENGINE NDB CHARSET=latin1 "
      "COMMENT=\"NDB_TABLE=PARTITION_BALANCE=FOR_RP_BY_LDM_X_8,"
      "TTL=0@expiry_date\"",
      REDIS_DB_NAME, db_id, VALUE_TABLE_NAME, EXTENSION_VALUE_LEN);
    if (execute_query_with_retry(&conn, target, query, &elapsed_seconds) != 0) {
      printf("Failed to create table %s_%u.%s: %s\n",
             REDIS_DB_NAME, db_id, VALUE_TABLE_NAME, mysql_error(conn));
      mysql_close(conn);
      return -1;
    }
    printf("Table %s_%u.%s ready\n", REDIS_DB_NAME, db_id, VALUE_TABLE_NAME);
  }

  mysql_close(conn);
  printf("Successfully created all Rondis databases and tables\n");
  return 0;
}

class NdbObjectGuard {
  public:
  NdbObjectGuard(int worker_id, Uint32 database_id)
    : m_worker_id(worker_id + g_first_thread_id)
  {
    if (rondis_execution_variant == INSIDE_RDRS2) {
      Ndb *ndb = (Ndb*)g_get_ndb_object_func_ptr(m_worker_id);
      if(ndb != nullptr) {
        char buf[16];
        snprintf(buf, sizeof(buf), "%s_%u", REDIS_DB_NAME, database_id);
        ndb->setDatabaseName(buf);
      }
      m_ndb = ndb;
      return;
    } else if (rondis_execution_variant == RONDIS_STANDALONE) {
      m_ndb = ndb_objects[worker_id];
      return;
    }
    assert(false);
    m_ndb = nullptr;
  }
  ~NdbObjectGuard() {
    if (m_ndb && rondis_execution_variant == INSIDE_RDRS2) {
      g_return_ndb_object_func_ptr((void*)m_ndb, m_worker_id);
    }
  }
  Ndb *get_guard_ndb_object() {
    return m_ndb;
  }
  Ndb *m_ndb;
  int m_worker_id;
};

int setup_ndb_connection_for_rondis(
 void* (*get_ndb_object_func_ptr)(int),
 void (*return_ndb_object_func_ptr)(void*, int),
 void (*exit_func_ptr)(void),
 void* (*start_cmd_func_ptr)(void),
 void (*end_cmd_func_ptr)(void*),
 Uint32 first_thread_id,
 int num_threads,
 Uint32 *database_index,
 Uint32 num_databases,
 bool *dirty_incr_decr_flag,
 bool *opt_small_values_flag,
 bool create_tables,
 bool require_tables_on_startup,
 const char *mysql_host,
 Uint32 mysql_port,
 const char *mysql_user,
 const char *mysql_password) {
  assert(rondis_execution_variant == 0);
  rondis_execution_variant = INSIDE_RDRS2;
  g_get_ndb_object_func_ptr = get_ndb_object_func_ptr;
  g_return_ndb_object_func_ptr = return_ndb_object_func_ptr;
  g_exit_func_ptr = exit_func_ptr;
  g_start_cmd_func_ptr = start_cmd_func_ptr;
  g_end_cmd_func_ptr = end_cmd_func_ptr;
  g_first_thread_id = first_thread_id;
  g_num_threads = num_threads;
  g_current_database_index = database_index;
  g_num_databases = num_databases;

  if (create_tables) {
    int ret = create_rondis_tables(mysql_host,
                                   mysql_port,
                                   mysql_user,
                                   mysql_password,
                                   num_databases);
    if (ret != 0) {
      printf("Failed to create Rondis tables\n");
      return -1;
    }
  }

  for (int i = 0; i < MAX_NUM_DATABASES; i++) {
    g_is_incr_decr_dirty[i] = false;
    g_opt_small_values_flag[i] = true;
  }
  for (Uint32 i = 0; i < num_databases; i++) {
    g_is_incr_decr_dirty[i] = dirty_incr_decr_flag[i];
    g_opt_small_values_flag[i] = opt_small_values_flag[i];
  }
  if (require_tables_on_startup) {
    for (Uint32 i = 0; i < num_databases; i++) {
      NdbObjectGuard ndbObjectGuard(0, i);
      Ndb *ndb = ndbObjectGuard.get_guard_ndb_object();
      NdbDictionary::Dictionary *dict = ndb->getDictionary();
      if (init_string_records(dict, i) != 0) {
        printf("Failed initializing records for Redis data type STRING;"
               " error: %s\n",
             ndb->getNdbError().message);
        return -1;
      }
      g_records_initialized[i] = true;
    }
  }
  return 0;
}

void unsupported_command(const pink::RedisCmdArgsType &argv,
                         std::string *response) {
  printf("Unsupported command: ");
  print_args(argv);
  char error_message[256];
  snprintf(error_message,
           sizeof(error_message),
           REDIS_UNKNOWN_COMMAND,
           argv[0].c_str());
  assign_generic_err_to_response(response, error_message);
}

void unavailable_cluster(const pink::RedisCmdArgsType &argv,
                         std::string *response) {
  printf("Cluster unavailable: ");
  print_args(argv);
  assign_generic_err_to_response(response, FAILED_CLUSTER_UNAVAILABLE);
}

void wrong_number_of_arguments(const pink::RedisCmdArgsType &argv,
                               std::string *response) {
  char error_message[256];
  snprintf(error_message,
           sizeof(error_message),
           REDIS_WRONG_NUMBER_OF_ARGS,
           argv[0].c_str());
  assign_generic_err_to_response(response, error_message);
}

int ensure_records_initialized(Ndb *ndb, Uint32 database_id) {
  // Fast path: already initialized (no lock needed for read of bool)
  if (g_records_initialized[database_id]) {
    return 0;
  }

  // Slow path: need to initialize
  std::lock_guard<std::mutex> lock(g_records_init_mutex);

  // Double-check after acquiring lock
  if (g_records_initialized[database_id]) {
    return 0;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  if (init_string_records(dict, database_id) != 0) {
    printf("Failed initializing records for Redis data type STRING;"
           " error: %s\n",
           ndb->getNdbError().message);
    return -1;
  }

  g_records_initialized[database_id] = true;
  return 0;
}

class RondisEndPoint {
  public:
  RondisEndPoint() {
    metricsUpdaterObject = g_start_cmd_func_ptr();
  }
  ~RondisEndPoint() {
    g_end_cmd_func_ptr(metricsUpdaterObject);
  }
  void *metricsUpdaterObject;
};

// ---------------------------------------------------------------------
// Temporary-error retry
//
// NDB does no deadlock prevention. Two concurrent operations on the
// same key lock string_keys and hset_keys as two ops in a single
// executeAsynch batch; the two tables lock in parallel with no defined
// order, so the ops can cross-grab one row each and deadlock. NDB
// breaks it by aborting a victim with a temporary error (266). The
// aborted transaction committed nothing, so re-running the whole
// command is safe - and real Redis never fails SET/DEL under
// concurrency, so the client must not see the transient abort.
// ---------------------------------------------------------------------

static const Uint32 RONDB_MAX_TEMP_ERROR_RETRIES = 10;

// Busy-wait an exponential-backoff slice with full jitter. The waits
// start well under a millisecond (attempt 1: a random slice of <= 64
// us), so a spin is cheaper and finer-grained than a syscall sleep.
// Full jitter is load-bearing: the colliding clients deadlocked in
// lockstep, so a fixed delay would just re-form the cycle - the random
// spread is what de-synchronizes them.
static void rondb_temp_error_backoff(Uint32 attempt) {
  Uint32 cap_us = 64u << (attempt - 1);  // attempt is 1..MAX
  if (cap_us > 4096u) {
    cap_us = 4096u;
  }
  static thread_local std::mt19937 rng(std::random_device{}());
  Uint64 wait_us = std::uniform_int_distribution<Uint32>(0, cap_us)(rng);
  if (wait_us == 0) {
    return;
  }
  const NDB_TICKS start = NdbTick_getCurrentTicks();
  while (NdbTick_Elapsed(start, NdbTick_getCurrentTicks()).microSec() <
         wait_us) {
    // busy spin
  }
}

// True when the just-finished command produced a RESP error reply
// ('-' prefix) carrying an NDB error code classified TemporaryError.
static bool rondb_temp_error_retryable(Ndb *ndb,
                                       const std::string *response) {
  if (g_last_ndb_error_code == 0 ||
      response->empty() ||
      (*response)[0] != '-') {
    return false;
  }
  return ndb->getNdbError(g_last_ndb_error_code).status ==
         NdbError::TemporaryError;
}

// True when argv[first], argv[first + step], ... up to argv[last] all fit
// in the redis_key column; otherwise the error reply is set. They are key
// names, hash names and hash fields: all of them are stored in a
// VARBINARY(MAX_KEY_VALUE_LEN) column, and are copied into key rows with
// room for just that. Most commands do not check the length themselves.
static bool keys_fit(const pink::RedisCmdArgsType &argv,
                     std::string *response,
                     size_t first,
                     size_t last,
                     size_t step = 1) {
  for (size_t i = first; i <= last; i += step) {
    if (argv[i].size() > MAX_KEY_VALUE_LEN) {
      assign_generic_err_to_response(response, REDIS_KEY_TOO_LARGE);
      return false;
    }
  }
  return true;
}

// One attempt at an NDB data command. Extracted from rondb_redis_handler
// so the dispatcher can re-run it unchanged on a temporary NDB error.
// Every command checks the length of its keys here, before it runs.
static void dispatch_ndb_data_command(Ndb *ndb,
                                      const char *command,
                                      const pink::RedisCmdArgsType &argv,
                                      std::string *response,
                                      int worker_id) {
  if (strcasecmp(command, "GET") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_get_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "MGET") == 0) {
    if (argv.size() >= 2) {
      if (keys_fit(argv, response, 1, argv.size() - 1)) {
        rondb_mget_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "SET") == 0) {
    if (argv.size() >= 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_set_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "MSET") == 0) {
    if (argv.size() >= 3 && (argv.size() % 2) == 1) {
      if (keys_fit(argv, response, 1, argv.size() - 2, 2)) {
        rondb_mset_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HGET") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 2)) {
        rondb_hget_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HMGET") == 0) {
    if (argv.size() >= 3) {
      if (keys_fit(argv, response, 1, argv.size() - 1)) {
        rondb_hmget_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HSET") == 0) {
    if (argv.size() >= 4 && (argv.size() % 2) == 0) {
      if (keys_fit(argv, response, 1, 1) &&
          keys_fit(argv, response, 2, argv.size() - 2, 2)) {
        rondb_hset_command(ndb, argv, response, false, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HMSET") == 0) {
    if (argv.size() >= 4 && (argv.size() % 2) == 0) {
      if (keys_fit(argv, response, 1, 1) &&
          keys_fit(argv, response, 2, argv.size() - 2, 2)) {
        rondb_hset_command(ndb, argv, response, true, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "DEL") == 0) {
    if (argv.size() >= 2) {
      if (keys_fit(argv, response, 1, argv.size() - 1)) {
        rondb_del_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "EXISTS") == 0) {
    if (argv.size() >= 2) {
      if (keys_fit(argv, response, 1, argv.size() - 1)) {
        rondb_exists_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "TYPE") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_type_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "TTL") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_ttl_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "PTTL") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_pttl_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "EXPIRE") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_expire_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "PEXPIRE") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_pexpire_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "EXPIREAT") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_expireat_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "PEXPIREAT") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_pexpireat_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "PERSIST") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_persist_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HDEL") == 0) {
    if (argv.size() >= 3) {
      if (keys_fit(argv, response, 1, argv.size() - 1)) {
        rondb_hdel_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "INCR") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_incr_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "INCRBY") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_incrby_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "DECR") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_decr_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "DECRBY") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_decrby_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HINCR") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 2)) {
        rondb_hincr_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HINCRBY") == 0) {
    if (argv.size() == 4) {
      if (keys_fit(argv, response, 1, 2)) {
        rondb_hincrby_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HDECR") == 0) {
    if (argv.size() == 3) {
      if (keys_fit(argv, response, 1, 2)) {
        rondb_hdecr_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "HDECRBY") == 0) {
    if (argv.size() == 4) {
      if (keys_fit(argv, response, 1, 2)) {
        rondb_hdecrby_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "STRLEN") == 0) {
    if (argv.size() == 2) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_strlen_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "GETRANGE") == 0) {
    if (argv.size() == 4) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_getrange_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }
  } else if (strcasecmp(command, "SETRANGE") == 0) {
    if (argv.size() == 4) {
      if (keys_fit(argv, response, 1, 1)) {
        rondb_setrange_command(ndb, argv, response, worker_id);
      }
    } else {
      wrong_number_of_arguments(argv, response);
      return;
    }

  } else {
    unsupported_command(argv, response);
  }
}

int rondb_redis_handler(const pink::RedisCmdArgsType &argv,
                        std::string *response,
                        int worker_id) {
  RondisEndPoint rondisEndpoint;
  // Publish worker_id to DEB_PREFIX (thread-local) so every DEB_*
  // line fired below carries [w<id>]. Reset on exit so any later
  // setup-phase trace doesn't borrow the previous command's id.
  g_dbg_worker_id = worker_id;
  struct DbgWorkerGuard {
    ~DbgWorkerGuard() { g_dbg_worker_id = -1; }
  } dbg_worker_guard;
  // First check non-ndb commands
  const char *command = argv[0].c_str();
  DEB_CMD(("CMD START argc=%lu cmd=%s\n", argv.size(), command));
  // Guard fires on every return path, matching the START line above.
  struct CmdEndGuard {
    const char *command;
    ~CmdEndGuard() {
      DEB_CMD(("CMD END   cmd=%s\n", command));
    }
  } cmd_end_guard{command};
  if (strcasecmp(command, "ping") == 0) {
    if (argv.size() == 1) {
      response->append("+PONG\r\n");
    } else if (argv.size() == 2) {
      response->assign("$" +
                       std::to_string(argv[1].length()) +
                       "\r\n" +
                       argv[1] +
                       "\r\n");
    } else {
      wrong_number_of_arguments(argv, response);
      return 0;
    }
  } else if (strcasecmp(command, "echo") == 0) {
    if (argv.size() != 2) {
      wrong_number_of_arguments(argv, response);
      return 0;
    }
    response->assign("$" +
                     std::to_string(argv[1].length()) +
                     "\r\n" +
                     argv[1] +
                     "\r\n");
  } else if (strcasecmp(command, "config") == 0) {
    /* CONFIG GET [pattern ...] - Redis accepts one or more patterns and
     * replies with a flat array of matched name/value pairs (empty if
     * nothing matches). Rondis does not expose any tunable parameters,
     * so the reply is always the canonical empty array. */
    if (argv.size() < 3) {
      wrong_number_of_arguments(argv, response);
      return 0;
    }
    if (strcasecmp(argv[1].c_str(), "GET") == 0) {
      response->append("*0\r\n");
    } else {
      char error_message[256];
      snprintf(error_message,
               sizeof(error_message),
               "Unknown subcommand or wrong number of arguments for '%s'."
               " Try CONFIG HELP.",
               argv[1].c_str());
      assign_generic_err_to_response(response, error_message);
    }
  } else if (strcasecmp(command, "select") == 0) {
    if (argv.size() != 2) {
      wrong_number_of_arguments(argv, response);
      return 0;
    }
    if (argv[1].empty()) {
      assign_err_to_response(response,
                             FAILED_SELECT_COMMAND,
                             0);
      return 0;
    }
    char *end_ptr = nullptr;
    const char *val_ptr = argv[1].c_str();
    const char *memory_end = val_ptr + argv[1].size();
    errno = 0;
    Int64 val = strtoll(val_ptr,
                        &end_ptr,
                        10);
    if (errno == ERANGE || end_ptr != memory_end) {
      assign_err_to_response(response,
                             FAILED_SELECT_COMMAND,
                             0);
      return 0;
    }
    if (val < 0 || val >= (Int64)g_num_databases) {
      RONDIS_SECURITY_EVENT("rondis_select_out_of_range");
      assign_err_to_response(response,
                             FAILED_SELECT_NO_SUCH_DATABASE,
                             0);
      return 0;
    }
    set_current_database(worker_id, (int)val);
    response->append("+OK\r\n");
    return 0;
  } else {
    Uint32 database_id = get_current_database(worker_id);
    NdbObjectGuard ndbObjectGuard(worker_id, database_id);
    Ndb *ndb = ndbObjectGuard.get_guard_ndb_object();
    if (ndb == nullptr) {
      unavailable_cluster(argv, response);
      return 0;
    }
    // Lazily initialize records if not done at startup
    if (ensure_records_initialized(ndb, database_id) != 0) {
      assign_generic_err_to_response(response,
        "Failed to initialize Rondis tables");
      return 0;
    }
    DEB_NDB_CMD(("cmd: %s, params: %lu\n", command, argv.size()));
#ifdef DEBUG_NDB_CMD
    for (Uint32 i = 1; i < argv.size(); i++) {
      DEB_NDB_CMD(("param[%u]: %s is len: %lu\n",
        i, argv[i].c_str(), argv[i].size()));
     }
#endif
    // Retry the command on a temporary NDB error. Concurrent ops on one
    // key lock string_keys + hset_keys unordered and can deadlock; NDB
    // aborts a victim with error 266, having committed nothing, so
    // re-running the whole command is safe. Full-jitter busy-wait
    // backoff between attempts de-synchronizes lock-stepped clients.
    Uint32 retry_attempt = 0;
    for (;;) {
      g_last_ndb_error_code = 0;
      dispatch_ndb_data_command(ndb, command, argv, response, worker_id);
      if (!rondb_temp_error_retryable(ndb, response) ||
          retry_attempt >= RONDB_MAX_TEMP_ERROR_RETRIES) {
        break;
      }
      retry_attempt++;
      DEB_NDB_CMD(("Temporary NDB error %d on %s, retry %u/%u\n",
                   g_last_ndb_error_code, command, retry_attempt,
                   RONDB_MAX_TEMP_ERROR_RETRIES));
      response->clear();
      rondb_temp_error_backoff(retry_attempt);
    }
    if (ndb->getClientStat(ndb->TransStartCount) !=
        ndb->getClientStat(ndb->TransCloseCount)) {
      /**
       * If we are here, we have a transaction that was not closed.
       * Only a certain amount of transactions can be open at the same time.
       * If this limit is reached, the Ndb object will not create any new ones.
       * Hence, better to catch these cases early.
       */
      printf("Failed to stop transaction\n");
      //print_args(argv);
      printf("Number of transactions started: %lld\n",
        ndb->getClientStat(ndb->TransStartCount));
      printf("Number of transactions closed: %lld\n",
        ndb->getClientStat(ndb->TransCloseCount));
      if (rondis_execution_variant == INSIDE_RDRS2) {
        g_exit_func_ptr();
      } else {
        exit(1);
      }
      return 0;
    }
  }
  return 0;
}

void set_current_database(int index, Uint32 database_index) {
  g_current_database_index[index] = database_index;
}

Uint32 get_current_database(int worker_id) {
  assert(worker_id < g_num_threads);
  Uint32 database_id = g_current_database_index[worker_id];
  assert(database_id < g_num_databases);
  return database_id;
}

bool get_dirty_incr_decr_flag(int worker_id) {
  assert(worker_id < g_num_threads);
  Uint32 database_id = g_current_database_index[worker_id];
  assert(database_id < g_num_databases);
  return g_is_incr_decr_dirty[database_id];
}

bool get_opt_small_values_flag(int worker_id) {
  assert(worker_id < g_num_threads);
  Uint32 database_id = g_current_database_index[worker_id];
  assert(database_id < g_num_databases);
  return g_opt_small_values_flag[database_id];
}
