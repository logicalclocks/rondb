cmake_minimum_required(VERSION 3.10)

project(rdrs2_tests VERSION 1.0)

enable_testing()

include_directories(${GMOCK_INCLUDE_DIRS})
include_directories("../src")

INCLUDE_DIRECTORIES(${CMAKE_CURRENT_SOURCE_DIR})
INCLUDE_DIRECTORIES(
  ${PROJECT_SOURCE_DIR}
  ${BASE64_INCLUDE_DIR}
  ${CMAKE_SOURCE_DIR}/include
  ${CMAKE_SOURCE_DIR}/storage/ndb/src/ndbapi
  ${CMAKE_SOURCE_DIR}/storage/ndb/src/mgmapi
  ${CMAKE_SOURCE_DIR}/storage/ndb/src/rondis/include
  ${CMAKE_SOURCE_DIR}/storage/ndb/include/util
  ${CMAKE_SOURCE_DIR}/include)
INCLUDE_DIRECTORIES(${AVROCPP_INCLUDE_DIR})

NDB_ADD_EXECUTABLE(api_key_test api_key_test.cpp
                   STATIC_NDBCLIENT)

NDB_ADD_EXECUTABLE(error_handling_test error_handling_test.cpp
                   STATIC_NDBCLIENT)

# RonSQL parser regression driver. ronsql_oom_test.cpp provides main()
# to initialize and shut down the NDB client library.
# ronsql, which calls the NdbApi, comes before ndbclient_static on this
# test's own link line, which CMake keeps in order: GNU ld takes from a
# static library only what the objects and libraries before it need, and
# with STATIC_NDBCLIENT the NdbApi came before libronsql.a, so the
# NdbScanFilter calls of RonSQLPreparer stayed undefined on Linux.
NDB_ADD_EXECUTABLE(ronsql_oom_test ronsql_oom_test.cpp
                   ronsql_parse_only_test.cpp
                   ronsql_http_code_test.cpp STATIC_NDBCLIENT)
# ronsql and ndbclient_static are listed here, in this order, for GNU ld,
# which takes an archive member only if an object before it on the link line
# needs it. libronsql.a needs NdbScanFilter from the NDB API library, but
# ronsql cannot name that library as a dependency, since its users choose
# between ndbclient_so and ndbclient_static. The other tests get NdbScanFilter
# through the rdrs2_lib members they use; this test only uses
# ronsql_operation.cpp from rdrs2_lib, which does not need it.
TARGET_LINK_LIBRARIES(
  ronsql_oom_test
  ronsql
  ndbclient_static
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
  ronsql
  ndbclient_static
)

NDB_ADD_EXECUTABLE(reconnect_test reconnect_test.cpp
                   STATIC_NDBCLIENT)

NDB_ADD_EXECUTABLE(
  feature_store_test
  feature_store_test.cpp
  STATIC_NDBCLIENT
)

# Probe-listener tests. probe_server_http_test is cluster-free (pure HTTP
# conformance of the dedicated probe port); probe_server_cluster_test needs
# a running cluster like the other tests here.
NDB_ADD_EXECUTABLE(probe_server_http_test probe_server_http_test.cpp
                   STATIC_NDBCLIENT)

NDB_ADD_EXECUTABLE(probe_server_cluster_test probe_server_cluster_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1144: process startup settings (THP opt-out,
# untouched parse buffers). Cluster-free; the observations are Linux-only.
NDB_ADD_EXECUTABLE(process_setup_test process_setup_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1142: feature_store_scan pure-logic tests (PK fast-path rewrite,
# table-scan policy). Cluster-free.
NDB_ADD_EXECUTABLE(feature_store_scan_test feature_store_scan_test.cpp
                   STATIC_NDBCLIENT)

TARGET_LINK_LIBRARIES(
  process_setup_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
  pthread
)

# RONDB-1144: the request/response buffer pools (cap, shrink, stats,
# memory-limit detection) and the compile-time buffer minimums checked
# against the real encoders. Both cluster-free.
NDB_ADD_EXECUTABLE(buffer_manager_test buffer_manager_test.cpp
                   STATIC_NDBCLIENT)

NDB_ADD_EXECUTABLE(limits_test limits_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1144: the buffer chain and the response writer's spill path.
NDB_ADD_EXECUTABLE(buffer_chain_test buffer_chain_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1152: request bodies the JSON parser rejects before it has a
# document. Cluster-free.
NDB_ADD_EXECUTABLE(json_parser_test json_parser_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1169: TIMESTAMP2 to text, single-threaded and concurrent.
# Cluster-free.
NDB_ADD_EXECUTABLE(time_util_test time_util_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1170: DOUBLE and FLOAT column text equals MySQL's SELECT text.
# Cluster-free.
NDB_ADD_EXECUTABLE(float_format_test float_format_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1171: \uXXXX escapes in primary-key values decode to UTF-8;
# malformed ones are rejected. Cluster-free.
NDB_ADD_EXECUTABLE(pk_value_unescape_test pk_value_unescape_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1172: DATETIME, TIME, DECIMAL, integer and CHAR/VARCHAR column text
# as MySQL's SELECT, written without operator new. Cluster-free.
NDB_ADD_EXECUTABLE(pkr_append_test pkr_append_test.cpp
                   STATIC_NDBCLIENT)

TARGET_LINK_LIBRARIES(
  buffer_chain_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  json_parser_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  time_util_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
  pthread
)

TARGET_LINK_LIBRARIES(
  float_format_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  pk_value_unescape_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  pkr_append_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  buffer_manager_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  limits_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
	api_key_test
	gtest_main
        ndbgeneral
	rdrs2_lib
	${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
	error_handling_test
	gtest_main
	rdrs2_lib
	${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
	reconnect_test
	gtest_main
	ndbgeneral
	rdrs2_lib
	${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  feature_store_test
  gtest_main
  rdrs2_lib
  ${GTEST_LIBRARIES}
  pthread
)

# Both probe tests define their own main() (they need setup before gtest
# runs), so they link gtest only, not gtest_main.
TARGET_LINK_LIBRARIES(
  probe_server_http_test
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  probe_server_cluster_test
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)

TARGET_LINK_LIBRARIES(
  feature_store_scan_test
  gtest_main
  rdrs2_lib
  ${GTEST_LIBRARIES}
  pthread
)

# Only tests that need no cluster are CTest tests. api_key_test,
# feature_store_test, reconnect_test and probe_server_cluster_test need a
# running cluster, mysqld and the databases the Go suite creates in
# test_go/resources/testdbs, which CTest does not start: they run in the
# MTR test rdrs2-golang.cpptest (include/run_cpptest.inc), which seeds the
# databases first. ronsql_oom_test uses the fixture from
# ronsql_parser_oom.test, which also runs the full driver. Its CTest entries
# need no cluster.

add_test(NAME process_setup_test COMMAND process_setup_test)
add_test(NAME buffer_manager_test COMMAND buffer_manager_test)
add_test(NAME limits_test COMMAND limits_test)
add_test(NAME buffer_chain_test COMMAND buffer_chain_test)
add_test(NAME time_util_test COMMAND time_util_test)
add_test(NAME float_format_test COMMAND float_format_test)
add_test(NAME pk_value_unescape_test COMMAND pk_value_unescape_test)
add_test(NAME pkr_append_test COMMAND pkr_append_test)
add_test(NAME feature_store_scan_test COMMAND feature_store_scan_test)
add_test(NAME error_handling_test COMMAND error_handling_test)
# DECIMAL ParseOnly remains cluster-free; execution cases run through MTR.
add_test(NAME ronsql_parser_oom_test COMMAND ronsql_oom_test
         --gtest_filter=EntryPoints/RonSQLParserAllocationFailure.*:RonSQLDecimalParseOnly.*)
# Flat GROUP/ORDER lists must fit the parser's initial stack.
add_test(NAME ronsql_parser_list_stack_test COMMAND ronsql_oom_test
         --gtest_filter=RonSQLParserListStack.*)
# Authorization inventories and scope guards need no cluster.
add_test(NAME ronsql_parser_access_test COMMAND ronsql_oom_test
         --gtest_filter=RonSQLParseOnlyInventory.*:RonSQLParseOnlyRejection.*)
# T-16: the HTTP status of each RonSQL error class and message wording.
add_test(NAME ronsql_http_code_test COMMAND ronsql_oom_test
         --gtest_filter=RonSQLHttpCode.*)
add_test(NAME probe_server_http_test COMMAND probe_server_http_test)

# Native Avro -> JSON transcoder: against the Go layer and the Apache Avro
# library, and its fallback to the Go layer. Cluster-free.
NDB_ADD_EXECUTABLE(avro_json_test avro_json_test.cpp
                   STATIC_NDBCLIENT)

TARGET_LINK_LIBRARIES(
  avro_json_test
  gtest_main
  ndbgeneral
  rdrs2_lib
  ${GTEST_LIBRARIES}
)
# Where the checked-in Apache Avro cases (avro_json_hopsworks_cases.jsonl)
# are, when AVRO_JSON_HOPSWORKS_CASES does not say.
target_compile_definitions(avro_json_test PRIVATE
  AVRO_JSON_TEST_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
add_test(NAME avro_json_test COMMAND avro_json_test)

# Helper pool that decodes the rows of a batch feature or feature store
# scan request in parallel.
NDB_ADD_EXECUTABLE(parallel_for_test parallel_for_test.cpp
                   STATIC_NDBCLIENT)

TARGET_LINK_LIBRARIES(
  parallel_for_test
  gtest_main
  rdrs2_lib
  ${GTEST_LIBRARIES}
)
add_test(NAME parallel_for_test COMMAND parallel_for_test)

# The estimate behind the read window's byte cap (MaxBytesPerNdbExecute).
NDB_ADD_EXECUTABLE(read_window_test read_window_test.cpp
                   STATIC_NDBCLIENT)

TARGET_LINK_LIBRARIES(
  read_window_test
  gtest_main
  rdrs2_lib
  ${GTEST_LIBRARIES}
)
add_test(NAME read_window_test COMMAND read_window_test)
