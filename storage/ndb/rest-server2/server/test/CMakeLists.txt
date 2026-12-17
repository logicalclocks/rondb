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

NDB_ADD_EXECUTABLE(reconnect_test reconnect_test.cpp
                   STATIC_NDBCLIENT)

NDB_ADD_EXECUTABLE(
  feature_store_test
  feature_store_test.cpp
  STATIC_NDBCLIENT
)

# RONDB-1158: how a batch read groups its databases and identities.
# Cluster-free.
NDB_ADD_EXECUTABLE(name_groups_test name_groups_test.cpp
                   STATIC_NDBCLIENT)

# RONDB-1158: the per-identity transaction limit of a batch read.
NDB_ADD_EXECUTABLE(batch_identity_limit_test batch_identity_limit_test.cpp
                   STATIC_NDBCLIENT)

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

TARGET_LINK_LIBRARIES(
  name_groups_test
  gtest_main
  ${GTEST_LIBRARIES}
  pthread
)

TARGET_LINK_LIBRARIES(
  batch_identity_limit_test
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

# The C++ tests do not seed the cluster and embed no SQL fixtures. The test
# databases are created by the Go test suite from
# test_go/resources/testdbs (the single source of truth) - run any Go
# integration test package before running these binaries.

add_test(NAME process_setup_test COMMAND process_setup_test)
add_test(NAME buffer_manager_test COMMAND buffer_manager_test)
add_test(NAME limits_test COMMAND limits_test)
add_test(NAME buffer_chain_test COMMAND buffer_chain_test)
add_test(NAME time_util_test COMMAND time_util_test)
add_test(NAME float_format_test COMMAND float_format_test)
add_test(NAME pk_value_unescape_test COMMAND pk_value_unescape_test)
add_test(NAME pkr_append_test COMMAND pkr_append_test)
add_test(NAME api_key_test COMMAND api_key_test)
add_test(NAME feature_store_test COMMAND feature_store_test)
add_test(NAME name_groups_test COMMAND name_groups_test)
add_test(NAME batch_identity_limit_test COMMAND batch_identity_limit_test)
add_test(NAME feature_store_scan_test COMMAND feature_store_scan_test)
add_test(NAME error_handling_test COMMAND error_handling_test)
add_test(NAME reconnect_test COMMAND reconnect_test)
add_test(NAME probe_server_http_test COMMAND probe_server_http_test)
add_test(NAME probe_server_cluster_test COMMAND probe_server_cluster_test)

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
