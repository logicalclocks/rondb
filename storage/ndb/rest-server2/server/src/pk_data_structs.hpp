/*
 * Copyright (C) 2023, 2025 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_PK_DATA_STRUCTS_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_PK_DATA_STRUCTS_HPP_

#include "rdrs_dal.h"
#include "rdrs_const.h"
#include "mystring.hpp"
#include <ndb_types.h>
#include <NdbScanFilter.hpp>

#include <drogon/HttpTypes.h>
#include <string>
#include <vector>
#include <EventLogger.hpp>
#include <ArenaMalloc.hpp>
#include <libbase64.h>
#include <simdjson.h>
#include <optional>
#include <iostream>

// Debug macro for scan operations
// Uncomment the line below to enable debug output
// #define DEBUG_SCAN 1

#ifdef DEBUG_SCAN
#define DEB_SCAN(x) do { std::cout << x; } while(0)
#define DEB_SCAN_BLOCK(code) do { code } while(0)
#else
#define DEB_SCAN(x) ((void)0)
#define DEB_SCAN_BLOCK(code) ((void)0)
#endif

std::string to_string(DataReturnType);
Uint32 decode_utf8_to_unicode(const std::string_view &, size_t &);
RS_Status validate_db_identifier(const std::string_view &);
RS_Status validate_operation_id(const std::string &);
RS_Status validate_db(const std::string_view);
RS_Status validate_table(const std::string_view);
RS_Status validate_column(const std::string_view);

class PKReadFilter {
 public:
  //std::string_view column;
  std::string_view column;
  std::vector<char> value;
};

class PKReadReadColumn {
 public:
  std::string_view column;
};

class PKReadPath {
 public:
  PKReadPath();
  PKReadPath(const std::string_view &, const std::string_view &);
  // json:"db" uri:"db"  binding:"required,min=1,max=64"
  std::string_view db;
  // Table *string `json:"table" uri:"table"  binding:"required,min=1,max=64"
  std::string table;
};

class PKReadParams {
 public:
  PKReadParams();
  explicit PKReadParams(const std::string_view &);
  explicit PKReadParams(PKReadPath &);
  PKReadParams(const std::string_view &, const std::string_view &);
  PKReadPath path;
  std::vector<PKReadFilter> filters;
  std::vector<PKReadReadColumn> readColumns;
  std::string operationId;
  std::string to_string();
  RS_Status validate();
  RS_Status validate_columns();
};

struct Column {
  std::string_view name;
  std::vector<char> value;  // Byte array for the value
};

/* One piece of a value that continues across buffers (RONDB-1144). */
struct RS_Segment {
  const char *ptr;
  Uint32 len;
};

/* Exact base64 length of n bytes (4 per started 3-byte group, padded).
 * 64-bit on purpose: a spilled blob can be close to 4 GiB, and from 1 GiB
 * up n * 4 no longer fits 32 bits (RONDB-1144). */
inline Uint64 base64_encoded_len(Uint64 n) {
  return 4 * ((n + 2) / 3);
}

struct ResultView {
  const char *name_ptr;
  const char *value_ptr;
  Uint32 name_len;
  Uint32 value_len;
  Uint32 data_type;
  bool quoted_flag;
  /* nsegs == 0: the value is contiguous at value_ptr. Otherwise it is the
   * concatenation of segs[0..nsegs), value_len bytes in all. */
  const RS_Segment *segs;
  Uint32 nsegs;
};

class PKReadResponse {
 public:
  PKReadResponse()= default;
  virtual void init(Uint32, ResultView*) = 0;
  virtual void setOperationID(const char*, Uint32) = 0;
  virtual void setOperationID(std::string_view) = 0;
  virtual void setColumnData(Uint32 index,
                             const char *name,
                             Uint32 name_len,
                             const char *value,
                             Uint32 value_len,
                             bool quoted_flag,
                             Uint32 data_type) = 0;
  virtual ~PKReadResponse() = default;
};

class PKReadResponseJSON : public PKReadResponse {
 private:
  // json:"code"    form:"code"    binding:"required"
  drogon::HttpStatusCode code;
  // json:"operationId" form:"operation-id" binding:"omitempty"
  const char *opIdPtr;
  Uint32 opIdLen;
  Uint32 num_values;
  // json:"data" form:"data" binding:"omitempty"
  ResultView *result_view;
  size_t size_json;

 public:
  PKReadResponseJSON() : PKReadResponse() {
  }

  PKReadResponseJSON(const PKReadResponseJSON &other) : PKReadResponse() {
    code = other.code;
    num_values = other.num_values;
    opIdPtr = other.opIdPtr;
    opIdLen = other.opIdLen;
    result_view = other.result_view;
    size_json = other.size_json;
  }

  PKReadResponseJSON &operator=(const PKReadResponseJSON &other) {
    code = other.code;
    num_values = other.num_values;
    opIdPtr = other.opIdPtr;
    opIdLen = other.opIdLen;
    result_view = other.result_view;
    size_json = other.size_json;
    return *this;
  }

  void init(Uint32 numColumns,
            ResultView *in_result_view) override {
    code = drogon::HttpStatusCode::kUnknown;
    opIdPtr = nullptr;
    opIdLen = 0;
    num_values = numColumns;
    result_view = in_result_view;
    /**
     * First and last part + security
     */
    size_json = 55;
  }

  void setStatusCode(drogon::HttpStatusCode c) {
    code = c;
  }

  void setOperationID(const char *opId, Uint32 len) override {
    opIdPtr = opId;
    opIdLen = len;
    size_json += len;
  }

  void setOperationID(std::string_view str_view) override {
    opIdPtr = str_view.data();
    opIdLen = str_view.size();
    size_json += str_view.size();
  }

  void setColumnData(Uint32 index,
                     const char *name,
                     Uint32 name_len,
                     const char *value,
                     Uint32 value_len,
                     bool quoted,
                     Uint32 data_type) override {
    setColumnData(index, name, name_len, value, value_len, quoted, data_type,
                  nullptr, 0);
  }

  void setColumnData(Uint32 index,
                     const char *name,
                     Uint32 name_len,
                     const char *value,
                     Uint32 value_len,
                     bool quoted,
                     Uint32 data_type,
                     const RS_Segment *segs,
                     Uint32 nsegs) {
    result_view[index].name_ptr = name;
    result_view[index].name_len = name_len;
    result_view[index].value_ptr = value;
    result_view[index].value_len = value_len;
    result_view[index].quoted_flag = quoted;
    result_view[index].data_type = data_type;
    result_view[index].segs = segs;
    result_view[index].nsegs = nsegs;
    Uint64 encoded_value_len = value_len;
    if (data_type == RDRS_BINARY_DATATYPE ||
        data_type == RDRS_BIT_DATATYPE) {
      encoded_value_len = base64_encoded_len(value_len);
    }
    // 8 includes quoting for value
    size_json += (8 + name_len + encoded_value_len);
  }

  drogon::HttpStatusCode getStatusCode() const {
    return code;
  }

  std::string_view getOperationID() const {
    std::string_view opId(opIdPtr, opIdLen);
    return opId;
  }

  std::string_view getName(Uint32 index) const {
    std::string_view name(result_view[index].name_ptr,
                          result_view[index].name_len);
    return name;
  }

  std::string getOperationIdString() const {
    std::string opId(opIdPtr, opIdLen);
    return opId;
  }

  Uint32 getNumValues() const {
    return num_values;
  }

  std::string getNameString(Uint32 index) const {
    std::string name(result_view[index].name_ptr,
                     result_view[index].name_len);
    return name;
  }

  std::string getValueString(Uint32 index) const {
    std::string value(result_view[index].value_ptr,
                      result_view[index].value_len);
    return value;
  }

  /* Copy a value's bytes, contiguous or segmented, to dst. */
  void copyValue(Uint32 index, char *dst) const {
    const ResultView &rv = result_view[index];
    if (rv.nsegs == 0) {
      memcpy(dst, rv.value_ptr, rv.value_len);
      return;
    }
    for (Uint32 s = 0; s < rv.nsegs; s++) {
      memcpy(dst, rv.segs[s].ptr, rv.segs[s].len);
      dst += rv.segs[s].len;
    }
  }

  /* base64 of a value's bytes, contiguous or segmented, into dst; returns
   * the encoded length. */
  size_t encodeValueBase64(Uint32 index, char *dst) const {
    const ResultView &rv = result_view[index];
    if (rv.nsegs == 0) {
      size_t outlen = 0;
      base64_encode(rv.value_ptr, rv.value_len, dst, &outlen, 0);
      return outlen;
    }
    struct base64_state state;
    base64_stream_encode_init(&state, 0);
    size_t total = 0;
    for (Uint32 s = 0; s < rv.nsegs; s++) {
      size_t outlen = 0;
      base64_stream_encode(&state, rv.segs[s].ptr, rv.segs[s].len,
                           dst + total, &outlen);
      total += outlen;
    }
    size_t outlen = 0;
    base64_stream_encode_final(&state, dst + total, &outlen);
    return total + outlen;
  }

  std::vector<char> getValueArray(Uint32 index) {
    Uint32 value_len = result_view[index].value_len;
    bool quoted_flag = result_view[index].quoted_flag;
    if (result_view[index].data_type == RDRS_BINARY_DATATYPE ||
        result_view[index].data_type == RDRS_BIT_DATATYPE) {
      // the encoding plus the two quotes
      std::vector<char> vec(base64_encoded_len(value_len) + 2);
      assert(quoted_flag);
      size_t encode_len = encodeValueBase64(index, &vec[1]);
      encode_len += 2;
      vec[0] = '\"';
      vec[encode_len - 1] = '\"';
      vec.resize(encode_len);
      return vec;
    } else if (quoted_flag) {
      std::vector<char> vec(value_len + 2);
      vec[0] = '\"';
      vec[value_len + 1] = '\"';
      copyValue(index, vec.data() + 1);
      return vec;
    } else {
      std::vector<char> vec(value_len);
      copyValue(index, vec.data());
      return vec;
    }
  }

  Uint32 getDataType(Uint32 index) const {
    return result_view[index].data_type;
  }

  /* A complex feature stored as JSON text in a CHAR/VARCHAR/TEXT column.
   * The PK layer has already JSON-escaped the text (to embed it as a JSON
   * string), so undo that to splice the value into the response as raw JSON.
   * Text without a backslash had nothing escaped and is copied as-is. */
  std::vector<char> getJsonTextValue(Uint32 index) const {
    assert(result_view[index].data_type == RDRS_STRING_DATATYPE);
    Uint32 len = result_view[index].value_len;
    std::vector<char> vec(len);
    copyValue(index, vec.data());
    if (memchr(vec.data(), '\\', len) != nullptr) {
      std::string unescaped =
          unescape_string(std::string(vec.data(), len));
      vec.assign(unescaped.begin(), unescaped.end());
    }
    return vec;
  }

  std::vector<Uint8> getComplexValue(Uint32 index) {
    assert(result_view[index].quoted_flag);
    Uint32 len = result_view[index].value_len;
    std::vector<Uint8> vec(len);
    copyValue(index, reinterpret_cast<char *>(vec.data()));
    return vec;
  }

  std::string_view getValue(Uint32 index) const {
    assert(result_view[index].nsegs == 0);
    std::string_view value(result_view[index].value_ptr,
                           result_view[index].value_len);
    return value;
  }

  void addSizeJsonMessage() {
#ifdef VM_TRACE
    size_json += 20;
#else
    size_json += 8;
#endif
  }
  size_t getSizeJson() const { return size_json; }

  void to_string_single(char*, size_t & size_json) const;
  char* to_string_batch(char*) const;
  static void batch_to_string(const std::vector<PKReadResponseJSON> &,
                              char*,
                              size_t & size_json);
};

class PKReadResponseWithCodeJSON {
 private:
  // json:"message"    form:"message"    binding:"required"
  std::string message;
  // json:"body"    form:"body"    binding:"required"
  PKReadResponseJSON body;

 public:
  PKReadResponseWithCodeJSON() = default;

  PKReadResponseWithCodeJSON(const PKReadResponseWithCodeJSON &other) {
    message = other.message;
    body = other.body;
  }

  PKReadResponseWithCodeJSON &operator=(
    const PKReadResponseWithCodeJSON &other) {
    message = other.message;
    body = other.body;
    return *this;
  }

  PKReadResponseWithCodeJSON(PKReadResponseWithCodeJSON &&) = default;
  PKReadResponseWithCodeJSON &operator=(PKReadResponseWithCodeJSON &&) =
    default;

  void setMessage(std::string &msg) {
    message = msg;
  }

  void setMessage(const char *msg) {
    message = msg;
  }

  void setBody(const PKReadResponseJSON &b) {
    body = b;
  }

  void setOperationId(const char *opId, Uint32 opIdLen) {
    body.setOperationID(opId, opIdLen);
  }

  void setOperationId(std::string_view str_view) {
    body.setOperationID(str_view);
  }

  std::string getMessage() const {
    return message;
  }

  PKReadResponseJSON getBody() const {
    return body;
  }
};

class BatchResponseJSON {
 private:
  // json:"result" binding:"required"
  std::vector<PKReadResponseWithCodeJSON> result;

 public:
  BatchResponseJSON() = default;

  BatchResponseJSON(const BatchResponseJSON &other) : result(other.result) {
  }

  BatchResponseJSON &operator=(const BatchResponseJSON &other) {
    if (this != &other) {
      result = other.result;
    }
    return *this;
  }

  void setResult(const std::vector<PKReadResponseWithCodeJSON> &res) {
    result = res;
  }

  std::vector<PKReadResponseWithCodeJSON> getResult() const {
    return result;
  }

  void Init(int numSubResponses) {
    result.resize(numSubResponses);
  }

  static PKReadResponseWithCodeJSON CreateNewSubResponse() {
    PKReadResponseWithCodeJSON subResponse;
    return subResponse;
  }

  /* The sub-response of operation `index`, for a caller that consumes
   * them in place. */
  PKReadResponseWithCodeJSON &SubResponse(unsigned long index) {
    return result[index];
  }

  size_t NumSubResponses() const {
    return result.size();
  }

  void AddSubResponse(unsigned long index,
                      const PKReadResponseWithCodeJSON &subResp) {
    if (index < result.size()) {
      result[index] = subResp;
    }
  }
};

/*** Scan read ***/
class ScanReadColumn {
 public:
  std::string_view column;
};

class ScanReadPath {
 public:
  ScanReadPath(std::string_view db_view,
               std::string_view table_view)
    : db(db_view), table(table_view) {
  }
  std::string db;
  std::string table;
};

class Node {
 public:
  enum class NodeType {
    UNDEF,
    FILTER_NODE,
    BOUND_NODE
  };
  class ParsedValue {
   public:
    enum class Kind {
      UNDEF,
      INT64,
      UINT64,
      DOUBLE,
      STRING,
      NULLVAL
    };

    ParsedValue() : kind(Kind::UNDEF), i64(0),
                    u64(0), d(0.0), s("") {
    };

    Kind kind;
    int64_t i64;
    uint64_t u64;
    double d;
    std::string s;

    std::string ToString() {
      switch(kind) {
        case Kind::INT64:
          return std::to_string(i64);
        case Kind::UINT64:
          return std::to_string(u64);
        case Kind::DOUBLE:
          return std::to_string(d);
        case Kind::STRING:
          return s;
        case Kind::NULLVAL:
          return std::string("NULLVAL");
        default:
          return std::string("InvalidValue");
      }
    }
  };

  Node(NodeType type) : node_type(type), col(nullptr) {
    binary.clear();
  }

  NodeType node_type;
  ParsedValue value;
  const NdbDictionary::Column* col;
  std::vector<uint8_t> binary;
};

class FilterNode : public Node {
 public:
  enum class Type {
    UNDEF,
    LOGIC,
    COMPARE,
    IS_NULL,
    IS_NOT_NULL
  };
  typedef NdbScanFilter::Group Group;
  typedef NdbScanFilter::BinaryCondition Condition;

  FilterNode() : Node(NodeType::FILTER_NODE), type(Type::UNDEF),
                 group(Group::AND),
                 cond(Condition::COND_EQ), column("") {
    children.clear();
  }

  Type type = Type::UNDEF;
  Group group = Group::AND; // LOGIC only
  Condition cond = Condition::COND_EQ;
  std::string column;
  std::vector<std::shared_ptr<FilterNode>> children;
};

class BoundNode : public Node {
 public:
  BoundNode() : Node(NodeType::BOUND_NODE) {
  }
};

struct IndexBound {
  std::vector<BoundNode> values;  // prefix values
  bool inclusive = true;
  std::vector<uint8_t> binary;
};

struct IndexRange {
  std::optional<IndexBound> lower;
  std::optional<IndexBound> upper;
};

class IndexScanParams {
 public:
  IndexScanParams() : name(""), order(Order::NO_ORDER),
                      index_recs_buffer(nullptr) {
    columns.clear();
    cols.clear();
    ranges.clear();
  }
  ~IndexScanParams() {
    if (index_recs_buffer != nullptr) {
      delete[] index_recs_buffer;
    }
  }
  enum class Order {
    NO_ORDER,
    ASC,
    DESC
  };
  std::string name;
  std::vector<std::string> columns;
  std::vector<const NdbDictionary::Column*> cols;
  std::vector<IndexRange> ranges;
  Order order = Order::NO_ORDER;
  char* index_recs_buffer;
};

class ScanReadParams {
 public:
   ScanReadParams(std::string_view db_view,
                  std::string_view table_view);
  ~ScanReadParams() {
    if (table_rec_buffer) {
      delete[] table_rec_buffer;
    }
  }
  std::string to_string();
  RS_Status validate();
  RS_Status validate_columns();
  static void DumpFilters(std::shared_ptr<FilterNode>& node, int spaces = 0);
  void DumpIndex();

  ScanReadPath path;
  std::shared_ptr<FilterNode> filterRoot;
  std::vector<ScanReadColumn> readColumns;
  std::optional<IndexScanParams> index;
  uint64_t limit;
  char* table_rec_buffer;
};

RS_Status ValidateScanColumns(const std::vector<ScanReadColumn>& readColumns);
RS_Status ValidateScanFilter(const std::shared_ptr<FilterNode> filterRoot);
RS_Status ValidateScanIndex(const IndexScanParams& index_params);

/*
 * Filter compilation helpers (implemented in rdrs_dal.cpp). A filter tree
 * is bound to the columns of a table, then compiled into the NdbScanFilter
 * that wraps an NdbInterpretedCode. The same program can be attached to a
 * scan (ScanOptions::interpretedCode) or to a primary-key read
 * (OperationOptions::interpretedCode); in the latter case a rejected row
 * fails the read with NDB error 626, i.e. it looks like "not found".
 */
void ClearFilterColumns(std::shared_ptr<FilterNode>& node);
RS_Status BindFilterColumns(std::shared_ptr<FilterNode>& node,
                            const NdbDictionary::Table* table);
RS_Status CompileFilter(std::shared_ptr<FilterNode>& node,
                        NdbScanFilter* filter);
/* Bind-free compile of a whole tree: wraps a non-logic root in AND so the
 * program is complete and finalised when it returns. */
RS_Status CompileFilterProgram(std::shared_ptr<FilterNode>& root,
                               NdbScanFilter& filter);

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_PK_DATA_STRUCTS_HPP_
