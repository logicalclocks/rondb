/*
   Copyright (c) 2024, 2024, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is also distributed with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have included with MySQL.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#include <RonSQLPreparer.hpp>
#include <my_sys.h> // Only needed for MY_GIVE_INFO
#include <getopt.h>
#include <signal.h>
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <NdbTick.h>
#include "storage/ndb/plugin/ndb_sleep.h"

using std::cerr;
using std::cout;
using std::endl;
typedef int ExitCode;

/*
 * Exit codes: 0 success, 1 the statement (or the command line) failed,
 * 3 a temporary error remained after the retries (2 is avoided, bash uses
 * it), 4 the statement timed out (--timeout-ms) or was cancelled (SIGINT),
 * RONDB-1124 B2.
 */
static const ExitCode EXIT_STATEMENT_LIMIT = 4;

/*
 * RONDB-1124 (ronsql_release_plan.md B2): SIGINT cancels the statement.
 * The handler only sets this flag, which is RonSQLExecParams::cancel: a
 * wait for scan results ends with NDB error 4044 within about 200 ms, and
 * RonSQL checks it between its phases.  SA_RESETHAND restores the default
 * action, so a second SIGINT ends ronsql_cli at once, while the close of
 * the cancelled statement still waits for the data nodes, say.
 */
static std::atomic<bool> g_cancel(false);
static_assert(std::atomic<bool>::is_always_lock_free,
              "The SIGINT handler stores to g_cancel.");

extern "C" void
ronsql_cli_sigint(int)
{
  g_cancel.store(true, std::memory_order_release);
}

static void
install_sigint_handler()
{
  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = ronsql_cli_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESETHAND | SA_RESTART;
  sigaction(SIGINT, &sa, nullptr);
}

struct Config
{
  bool help = false;
  RonSQLExecParams params;
  bool time_info = false;
  const char* connectstring = NULL;
  const char* database = NULL;
};

static void print_help(const char* argv0);
static ExitCode parse_cmdline_arguments(int argc, char** argv, Config& config);
static void read_stdin(ArenaMalloc* amalloc, char** buffer, size_t* buffer_len);
static ExitCode run_ronsql(RonSQLExecParams& params);

ExitCode
main(int argc, char** argv)
{
  Config config;
  RonSQLExecParams& params = config.params;
  ArenaMalloc amalloc(RonSQLExecParams::ARENA_MALLOC_PAGE_SIZE);
  params.amalloc = &amalloc;
  params.out_stream = &cout;
  params.err_stream = &cerr;
  params.output_format = isatty(fileno(stdin)) && isatty(fileno(stdout))
    ? RonSQLExecParams::OutputFormat::JSON
    : RonSQLExecParams::OutputFormat::TEXT;
  ExitCode exit_code = 0;

  // Parse command-line arguments
  exit_code = parse_cmdline_arguments(argc, argv, config);
  if (config.help)
  {
    print_help(argv[0]);
  }
  if (config.help || exit_code > 0)
  {
    return exit_code;
  }

  // If no query has been given, read it from stdin
  if (params.sql_buffer == NULL)
  {
    try
    {
      read_stdin(params.amalloc, &params.sql_buffer, &params.sql_len);
      assert(params.sql_buffer != NULL);
    }
    catch (std::runtime_error& e)
    {
      cerr << "Caught exception: " << e.what() << endl;
      return 1;
    }
    assert(params.sql_buffer != NULL);
  }

  // If no connectstring, run without connection
  if (config.connectstring == NULL)
  {
    return run_ronsql(params);
  }

  ndb_init();
  // -T: the time of each phase of the run, printed at exit, to see where
  // a run spends its time (connect, waiting for the data nodes, the
  // statement, tearing down the connection).
  const NDB_TICKS t_start = NdbTick_getCurrentTicks();
  NDB_TICKS t_connected = t_start;
  NDB_TICKS t_ready = t_start;
  NDB_TICKS t_ndb_init = t_start;
  NDB_TICKS t_run_end = t_start;
  // Block scope for ndb cluster connection
  {
    // Ndb connection
    Ndb_cluster_connection cluster_connection(config.connectstring);
    // Retry every second for 30 s: a node id the previous ronsql_cli used
    // is refused until the data nodes finish its API failure handling,
    // and with a 5 s retry delay every back-to-back run in the tests
    // waited 5 s for it.  The retries print nothing.
    if (cluster_connection.connect(30, 1, 1))
    {
      cerr << "Unable to connect to cluster within 30 secs." << endl;
      return 1;
    }
    // Connect and wait for the storage nodes (ndbd's).  Wait for every
    // data node, as RDRS does, not just the first one: a pushed
    // aggregation delivers its result rows from every data node straight
    // to this API node, and a data node discards signals to an API node
    // it has not activated yet (QMGR API_REGREQ -> ENABLE_COMREQ), so a
    // query started after the first alive node can lose rows and wait
    // for them until the API timeout (node_failure_test_plan.md F-11).
    t_connected = NdbTick_getCurrentTicks();
    const int ready = cluster_connection.wait_until_ready(30, 30);
    t_ready = NdbTick_getCurrentTicks();
    if (ready < 0)
    {
      cerr << "Cluster was not ready within 30 secs." << endl;
      return 1;
    }
    if (ready > 0)
    {
      cerr << "Warning: not every data node is ready; results from nodes "
              "that have not activated this connection can be lost." << endl;
    }
    Ndb myNdb(&cluster_connection, config.database);
    // Set max 1024  parallel transactions
    if (myNdb.init(1024) == -1) {
      auto error = myNdb.getNdbError();
      cerr << "ndbapi error " << error.code << ": " << error.message << endl;
      return 1;
    }
    params.ndb = &myNdb;
    t_ndb_init = NdbTick_getCurrentTicks();
    // B2: from here on SIGINT cancels the statement; while connecting it
    // still ends ronsql_cli at once.  The timeout counts from here too, so
    // it bounds the statement and its retries, not the connection.
    params.cancel = &g_cancel;
    install_sigint_handler();
    if (params.timeout_ms != 0)
    {
      params.deadline_ms = NdbTick_CurrentMillisecond() + params.timeout_ms;
    }
    // Execute, perhaps timing it
    if (config.time_info)    {
      NDB_TICKS start = NdbTick_getCurrentTicks();
      exit_code = run_ronsql(params);
      NDB_TICKS end = NdbTick_getCurrentTicks();
      Uint32 elapsed_ms = NdbTick_Elapsed(start,end).milliSec();
      cerr << "\nElapsed time: " << elapsed_ms << " ms" << endl;
    }
    else
    {
      exit_code = run_ronsql(params);
    }
    t_run_end = NdbTick_getCurrentTicks();
  }
  // End of block scope. This is necessary to clean up the cluster connection
  // before calling ndb_end.
  const NDB_TICKS t_closed = NdbTick_getCurrentTicks();
  ndb_end(config.time_info ? MY_GIVE_INFO : 0);
  if (config.time_info) {
    const NDB_TICKS t_end = NdbTick_getCurrentTicks();
    cerr << "Phases (ms): connect="
         << NdbTick_Elapsed(t_start, t_connected).milliSec()
         << " wait_until_ready=" << NdbTick_Elapsed(t_connected, t_ready).milliSec()
         << " ndb_init=" << NdbTick_Elapsed(t_ready, t_ndb_init).milliSec()
         << " run=" << NdbTick_Elapsed(t_ndb_init, t_run_end).milliSec()
         << " close=" << NdbTick_Elapsed(t_run_end, t_closed).milliSec()
         << " ndb_end=" << NdbTick_Elapsed(t_closed, t_end).milliSec()
         << endl;
  }

  return exit_code;
}

static void
print_help(const char* argv0)
{
  cout <<
    "Usage: " << argv0 << " [OPTIONS]\n"
    "\n"
    "If neither --execute nor --execute-file is given, the query will be read from\n"
    "stdin.\n"
    "\n"
    "Options that mimic mysql:\n"
    "  -?, --help                    Display this help message\n"
    "  -T, --debug-info              Print some debug info at exit, e.g. timing\n"
    "  -D, --database name           Database name. Required if --connect-string is\n"
    "                                given.\n"
    "  -e, --execute query           Execute query and output results.\n"
    "  -s, --silent                  Set query output format to TEXT if stdin and\n"
    "                                stdout are both ttys, otherwise to\n"
    "                                TEXT_NOHEADER.\n"
    "Options specific to RonSQL:\n"
    "  --execute-file <FILE>         Execute query from file.\n"
    "  --connect-string <STRING>     Ndb connection string (If not given, then no\n"
    "                                connection is made. Without a connection,\n"
    "                                queries are not supported and explain output\n"
    "                                will be somewhat limited. Explain mode must be\n"
    "                                set to either REQUIRE or FORCE.\n"
    // See RonSQLCommon.hpp for comment about explain mode
    "  --explain-mode <MODE>         Set explain mode. <MODE> can be one of:\n"
    "                                - ALLOW (default)\n"
    "                                - FORBID\n"
    "                                - REQUIRE\n"
    "                                - REMOVE\n"
    "                                - FORCE\n"
    // See RonSQLCommon.hpp for comment about output format
    "  --output-format <FMT>         Set query output format. <FMT> can be one of:\n"
    "                                - JSON, default if stdin and stdout are both\n"
    "                                  ttys, i.e. the same case where mysql defaults\n"
    "                                  to formatted table output.\n"
    "                                - JSON_ASCII\n"
    "                                - TEXT, default if stdin or stdout is not a tty.\n"
    "                                  This mimics mysql behavior.\n"
    "                                - TEXT_NOHEADER\n"
    "  --timeout-ms <N>              Fail the statement if it has not ended N ms\n"
    "                                after the connection to the cluster is ready\n"
    "                                (retries included), with exit code 4. 0, the\n"
    "                                default, means no limit. Needs\n"
    "                                --connect-string.\n"
    "\n"
    "Once connected, SIGINT (Ctrl-C) cancels the statement with exit code 4: it\n"
    "stops waiting for the data nodes within about 200 ms, but its close can wait\n"
    "until the data nodes end their current step. A second SIGINT ends ronsql_cli\n"
    "at once.\n"
    "\n"
    "Exit codes: 0 success, 1 the statement or the command line failed, 3 a\n"
    "temporary error remained after the retries, 4 the statement timed out or was\n"
    "cancelled.\n"
    ;
}

// B2: a decimal number of milliseconds, no sign, at most 2^32 - 1.
static bool
parse_timeout_ms(const char* arg, Uint32* timeout_ms)
{
  if (arg == NULL || arg[0] == '\0') return false;
  Uint64 value = 0;
  for (const char* p = arg; *p != '\0'; p++)
  {
    if (*p < '0' || *p > '9') return false;
    value = value * 10 + Uint64(*p - '0');
    if (value > Uint64(0xFFFFFFFF)) return false;
  }
  *timeout_ms = Uint32(value);
  return true;
}

#define ARG_FAIL(EXPLANATION) do \
  { \
    cerr << "Error parsing command line arguments: " << EXPLANATION << endl; \
    config.help = true; \
    return 1; \
  } while (0);

static ExitCode
parse_cmdline_arguments(int argc, char** argv, Config& config)
{
  RonSQLExecParams& params = config.params;
  int opt; // datatype to matches getopt_long

  // Unique values for long-only options
  enum {
    OPT_EXECUTE_FILE = 256,
    OPT_CONNECT_STRING,
    OPT_EXPLAIN_MODE,
    OPT_OUTPUT_FORMAT,
    OPT_TIMEOUT_MS,
  };

  static struct option long_options[] = {
    {"help", no_argument, 0, '?'},
    {"debug-info", no_argument, 0, 'T'},
    {"database", required_argument, 0, 'D'},
    {"execute", required_argument, 0, 'e'},
    {"silent", no_argument, 0, 's'},
    {"execute-file", required_argument, 0, OPT_EXECUTE_FILE},
    {"connect-string", required_argument, 0, OPT_CONNECT_STRING},
    {"explain-mode", required_argument, 0, OPT_EXPLAIN_MODE},
    {"output-format", required_argument, 0, OPT_OUTPUT_FORMAT},
    {"timeout-ms", required_argument, 0, OPT_TIMEOUT_MS},
    {0, 0, 0, 0}
  };

  while ((opt = getopt_long(argc, argv, "?TD:e:s", long_options, NULL)) != -1)
  {
    switch (opt)
    {
      // opt can be '?' in two cases:
      // 1) -? or --help is explicitly given and optopt == 0
      // 2) an unknown option was given and optopt != 0
    case '?': config.help = true; return optopt ? 1 : 0;
    case 'T': config.time_info = true; break;
    case 'D':
      config.database = optarg;
      break;
    case 'e':
      if (params.sql_buffer != NULL)
      {
        ARG_FAIL("Only one query may be specified.");
      }
      else
      {
        static_assert(sizeof(char) == 1);
        char* sql_query = optarg;
        size_t sql_query_len = strlen(sql_query);
        size_t parse_len = sql_query_len + 2;
        char* parse_str = params.amalloc->alloc_exc<char>(parse_len);
        memcpy(parse_str, sql_query, sql_query_len);
        parse_str[sql_query_len] = '\0';
        parse_str[sql_query_len+1] = '\0';
        params.sql_buffer = parse_str;
        params.sql_len = parse_len;
      }
      break;
    case 's':
      params.output_format = isatty(fileno(stdin)) && isatty(fileno(stdout))
        ? RonSQLExecParams::OutputFormat::TEXT
        : RonSQLExecParams::OutputFormat::TEXT_NOHEADER;
      break;
    case OPT_EXECUTE_FILE:
      if (params.sql_buffer != NULL)
      {
        ARG_FAIL("Only one query may be specified.");
      }
      else
      {
        static_assert(sizeof(char) == 1);
        char* file_name = optarg;
        FILE* file = fopen(file_name, "r");
        if (file == NULL)
        {
          cerr << "Error opening file: " << file_name << endl;
          return 1;
        }
        fseek(file, 0, SEEK_END);
        size_t sql_query_len = ftell(file);
        fseek(file, 0, SEEK_SET);
        size_t parse_len = sql_query_len + 2;
        char* parse_str = params.amalloc->alloc_exc<char>(parse_len);
        size_t read_size = fread(parse_str, 1, parse_len, file);
        if (read_size != sql_query_len)
        {
          cerr << "Error reading file: " << file_name << endl;
          fclose(file);
          return 1;
        }
        fclose(file);
        parse_str[sql_query_len] = '\0';
        parse_str[sql_query_len+1] = '\0';
        params.sql_buffer = parse_str;
        params.sql_len = parse_len;
      }
      break;
    case OPT_CONNECT_STRING: config.connectstring = optarg; break;
    case OPT_EXPLAIN_MODE:
      if (strcmp(optarg, "ALLOW") == 0)
        params.explain_mode = RonSQLExecParams::ExplainMode::ALLOW;
      else if (strcmp(optarg, "FORBID") == 0)
        params.explain_mode = RonSQLExecParams::ExplainMode::FORBID;
      else if (strcmp(optarg, "REQUIRE") == 0)
        params.explain_mode = RonSQLExecParams::ExplainMode::REQUIRE;
      else if (strcmp(optarg, "REMOVE") == 0)
        params.explain_mode = RonSQLExecParams::ExplainMode::REMOVE;
      else if (strcmp(optarg, "FORCE") == 0)
        params.explain_mode = RonSQLExecParams::ExplainMode::FORCE;
      else
        ARG_FAIL("Invalid explain mode.");
      break;
    case OPT_OUTPUT_FORMAT:
      if (strcmp(optarg, "JSON") == 0)
        params.output_format = RonSQLExecParams::OutputFormat::JSON;
      else if (strcmp(optarg, "JSON_ASCII") == 0)
        params.output_format = RonSQLExecParams::OutputFormat::JSON_ASCII;
      else if (strcmp(optarg, "TEXT") == 0)
        params.output_format = RonSQLExecParams::OutputFormat::TEXT;
      else if (strcmp(optarg, "TEXT_NOHEADER") == 0)
        params.output_format = RonSQLExecParams::OutputFormat::TEXT_NOHEADER;
      else
        ARG_FAIL("Invalid query output format.");
      break;
    case OPT_TIMEOUT_MS:
      if (!parse_timeout_ms(optarg, &params.timeout_ms))
        ARG_FAIL("--timeout-ms takes a number of milliseconds from 0 to "
                 "4294967295.");
      break;
    default:
      ARG_FAIL("Invalid option.");
    }
  }
  // Make sure no arguments remain
  if (optind != argc)
  {
    ARG_FAIL("No positional arguments allowed.");
  }
  // Validate
  if (config.connectstring != NULL && config.database == NULL)
  {
    ARG_FAIL("Database name is required if connect string is given.");
  }
  if (params.timeout_ms != 0 && config.connectstring == NULL)
  {
    ARG_FAIL("--timeout-ms needs --connect-string.");
  }
  return 0;
}

static void
read_stdin(ArenaMalloc* amalloc, char** buffer, size_t* buffer_len)
{
  size_t alloclen = 1024;
  char* buf = amalloc->alloc_exc<char>(alloclen);
  size_t contentlen = 0;
  while (true)
  {
    assert(contentlen < alloclen);
    size_t readlen = fread(buf + contentlen,
                           sizeof(char),
                           alloclen - contentlen, stdin);
    contentlen += readlen;
    if (feof(stdin))
    {
      break;
    }
    int error = ferror(stdin); // datatype matches ferror
    if (error)
    {
      throw RonSQLPermanentError("Error reading from stdin.");
    }
    if (contentlen == alloclen)
    {
      buf = amalloc->realloc_exc<char>(buf, alloclen * 2, alloclen);
      alloclen *= 2;
    }
  }
  if (contentlen + 2 > alloclen)
  {
    buf = amalloc->realloc_exc<char>(buf, contentlen + 2, alloclen);
    // alloclen = contentlen + 2;
  }
  buf[contentlen] = '\0';
  buf[contentlen+1] = '\0';
  *buffer = buf;
  *buffer_len = contentlen + 2;
}

static ExitCode
run_ronsql(RonSQLExecParams& params) {
  static int max_attempts = 3;
  int memory_attempts = 0;
  for (int attempt = 0; attempt < max_attempts; attempt++) {
    bool is_last_attempt = attempt == max_attempts - 1;
    try {
      // B2: no attempt starts after the timeout or a SIGINT.
      ronsql_check_statement_limits(params);
      RonSQLPreparer executor(params);
      executor.execute();
      return 0;
    }
    catch (RonSQLRetryableError& e) {
      // RONDB-1124 B3: out of query memory has a budget of its own.
      if (ronsql_is_query_memory_error(e.ndb_error_code()) &&
          ++memory_attempts >= RONSQL_QUERY_MEMORY_ATTEMPTS) {
        cerr << "ronsql_cli: "
             << ronsql_query_memory_message(e.ndb_error_code(),
                                            memory_attempts)
             << endl;
        // Exit with code 3 (temporary error), as when the retries run out
        return 3;
      }
      /*
       * B2: the sleep before the retry, ndb_retry_sleep(50)'s.  A
       * temporary error past the timeout, or one whose retry would start
       * past it, is a timeout, and after a SIGINT there is no retry.
       */
      const unsigned sleep_ms = 50 + 5 * (rand() % 10);
      RonSQLErrorClass limit_class;
      if (ronsql_statement_limit_passed(params,
                                        is_last_attempt ? 0 : sleep_ms,
                                        &limit_class)) {
        cerr << "ronsql_cli caught exception: "
             << ronsql_statement_limit_message(limit_class, params.timeout_ms)
             << " The last of its " << (attempt + 1)
             << " attempts failed with a temporary error: " << e.what()
             << endl;
        return EXIT_STATEMENT_LIMIT;
      }
      if (is_last_attempt) {
        // Avoid exit code 2 as it is used by e.g. bash.
        cerr << "ronsql_cli caught retryable error after " << max_attempts
             << " attempts." << endl;
      // Exit with code 3 (temporary error)
        return 3;
      } else {
        ndb_milli_sleep(sleep_ms);
      }
    }
    catch (RonSQLPermanentError& e) {
      cerr << "ronsql_cli caught exception: " << e.what() << endl;
      // B2: exit with code 4 when a limit ended the statement.
      if (e.error_class() == RonSQLErrorClass::TIMEOUT ||
          e.error_class() == RonSQLErrorClass::CANCELLED) {
        return EXIT_STATEMENT_LIMIT;
      }
      // Exit with code 1 (permanent error)
      return 1;
    }
    catch (...) {
      // This should never happen: handle_ronsql_exception turns every
      // exception into one of the types above.  Kept as abort() (X-14):
      // ronsql_cli runs one statement and exits, and no input gets here.
      abort();
    }
  }
  // Unreachable: every attempt returns or, before the last, retries.
  abort();
}
