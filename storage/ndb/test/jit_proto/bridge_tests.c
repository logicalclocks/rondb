/*
 * Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License, version 2.0, for more details.
 */

/*
 * RONDB-1056 Phase 4 Day 1 PM — bridge unit tests.
 *
 * Hand-built NDB-format Uint32 programs exercise
 * ndb_jit_bridge_translate() on accept and reject paths. Each
 * case asserts:
 *
 *   - Expected return value (JIT_BRIDGE_OK / specific reject reason).
 *   - On accept: out_prog->n_ops + key field values.
 *   - On reject: out_err->offending_word + offending_op.
 *
 * Independent of jit1.c — exercises just the bridge.
 */

#define NDB_JIT_BRIDGE_TESTING 1

#include "bytecode1.h"
#include "ndb_jit_bridge.h"

#include <inttypes.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(__GNUC__) && !defined(__clang__)
#define JIT_PROTO_PRINTF_ATTR(fmt_pos, arg_pos) \
  __attribute__((format(gnu_printf, fmt_pos, arg_pos)))
#else
#define JIT_PROTO_PRINTF_ATTR(fmt_pos, arg_pos) \
  __attribute__((format(printf, fmt_pos, arg_pos)))
#endif

/* ------------------------------------------------------------------ */
/* NDB wire-format helpers (mirrored locally — bridge tests have to   */
/* construct programs in the format the bridge expects).              */
/* ------------------------------------------------------------------ */

#define kOpPlus           1
#define kOpMinus          2
#define kOpMul            3
#define kOpDivInt         5
#define kOpMod            6
#define kOpDivIntBigint  27
#define kOpLoadCol        7
#define kOpLoadConst      8
#define kOpMov            9
#define kOpSum           10
#define kOpMax           11
#define kOpMin           12
#define kOpCount         13
#define kOpSumBigint     14
#define kOpMaxBigint     16
#define kOpMinBigint     18
#define kOpPlusBigint    20
#define kOpMinusBigint   22
#define kOpMulBigint     24
#define kOpEmbeddedInterp 28
#define kOpDiv            4
#define kOpSkip          29
#define kOpSetRegNull    30
#define kOpAvg           31   /* ronsql_jit item 15 (RONDB-1107 AVG) */
#define kOpOrderBy       32
#define kOpLimit         33
#define kOpGroupKeySubstr 35
#define kOpGroupKeyExtract 36
/* Phase 5C-2: the optimizer's DOUBLE-track rewrites. */
#define kOpSumDouble     15
#define kOpMaxDouble     17
#define kOpMinDouble     19
#define kOpPlusDouble    21
#define kOpMinusDouble   23
#define kOpMulDouble     25
#define kOpDivDouble     26

#define NDB_TYPE_TINYINT          1
#define NDB_TYPE_TINYUNSIGNED     2
#define NDB_TYPE_SMALLINT         3
#define NDB_TYPE_SMALLUNSIGNED    4
#define NDB_TYPE_MEDIUMINT        5
#define NDB_TYPE_MEDIUMUNSIGNED   6
#define NDB_TYPE_INT              7
#define NDB_TYPE_UNSIGNED         8
#define NDB_TYPE_BIGINT      9
#define NDB_TYPE_BIGUNSIGNED 10
#define NDB_TYPE_DATE            19
#define NDB_TYPE_YEAR            26
#define NDB_TYPE_TIME2           31
#define NDB_TYPE_DATETIME2       32
#define NDB_TYPE_TIMESTAMP2      33
#define NDB_TYPE_FLOAT       11
#define NDB_TYPE_DOUBLE      12
#define NDB_TYPE_DECIMAL         29
#define NDB_TYPE_DECIMALUNSIGNED 30
#define NDB_TYPE_CHAR            14
#define NDB_TYPE_VARCHAR         15
#define NDB_TYPE_LONGVARCHAR     23

/* Encode opcode + operands into a single Uint32. */
static uint32_t enc_op(uint32_t op, uint32_t lower) {
  return ((op & 0x3Fu) << 26) | (lower & 0x03FFFFFFu);
}

/* kOpLoadConst: type in bits 25-21, reg_index in bits 19-16. */
static uint32_t enc_load_const(uint32_t type, uint32_t reg_index) {
  return enc_op(kOpLoadConst,
                ((type & 0x1Fu) << 21) | ((reg_index & 0x0Fu) << 16));
}

/* kOpLoadCol: type bits 25-21, reg bits 19-16, col bits 15-0. */
static uint32_t enc_load_col(uint32_t type, uint32_t reg_index,
                              uint32_t col_index) {
  return enc_op(kOpLoadCol,
                ((type & 0x1Fu) << 21) | ((reg_index & 0x0Fu) << 16) |
                (col_index & 0xFFFFu));
}

/* kOpMov / arithmetic: dst bits 15-12, src bits 11-8. */
static uint32_t enc_2reg(uint32_t op, uint32_t dst, uint32_t src) {
  return enc_op(op, ((dst & 0x0Fu) << 12) | ((src & 0x0Fu) << 8));
}

/* kOpSumBigint: reg bits 19-16, agg bits 15-0. */
static uint32_t enc_sum(uint32_t reg_index, uint32_t agg_index) {
  return enc_op(kOpSumBigint,
                ((reg_index & 0x0Fu) << 16) | (agg_index & 0xFFFFu));
}

/* kOpCount: same wire layout as kOpSumBigint. */
static uint32_t enc_count(uint32_t reg_index, uint32_t agg_index) {
  return enc_op(kOpCount,
                ((reg_index & 0x0Fu) << 16) | (agg_index & 0xFFFFu));
}

/* Generic aggregate encoder (Sum/Min/Max families all share the
 * kOpSumBigint wire layout). */
static uint32_t enc_agg(uint32_t op, uint32_t reg_index,
                        uint32_t agg_index) {
  return enc_op(op, ((reg_index & 0x0Fu) << 16) | (agg_index & 0xFFFFu));
}

/* ------------------------------------------------------------------ */
/* Harness.                                                           */
/* ------------------------------------------------------------------ */

static int n_pass = 0;
static int n_fail = 0;

static void mark_pass(const char *name) {
  printf("  PASS  %s\n", name);
  n_pass++;
}
static void mark_fail(const char *name, const char *fmt, ...)
    JIT_PROTO_PRINTF_ATTR(2, 3);
static void mark_fail(const char *name, const char *fmt, ...) {
  printf("  FAIL  %s — ", name);
  va_list ap;
  va_start(ap, fmt);
  vprintf(fmt, ap);
  va_end(ap);
  printf("\n");
  n_fail++;
}

static void assert_accepted(const char *name,
                             const uint32_t *prog, uint32_t n_words,
                             uint16_t expected_n_ops) {
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, n_words, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return;
  }
  if (p.n_ops != expected_n_ops) {
    mark_fail(name, "n_ops=%u, want %u", (unsigned)p.n_ops,
              (unsigned)expected_n_ops);
    return;
  }
  mark_pass(name);
}

static int expect_accepted(const char *name,
                           const uint32_t *prog, uint32_t n_words,
                           Program *out_prog,
                           uint16_t expected_n_ops) {
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, n_words, out_prog, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return 0;
  }
  if (out_prog->n_ops != expected_n_ops) {
    mark_fail(name, "n_ops=%u, want %u", (unsigned)out_prog->n_ops,
              (unsigned)expected_n_ops);
    return 0;
  }
  return 1;
}

/* ronsql_jit item 15: the visible-slot-aware translate. */
static int expect_accepted_ex(const char *name,
                              const uint32_t *prog, uint32_t n_words,
                              uint32_t n_visible,
                              Program *out_prog,
                              uint16_t expected_n_ops) {
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_ex(prog, n_words, n_visible,
                                                  out_prog, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return 0;
  }
  if (out_prog->n_ops != expected_n_ops) {
    mark_fail(name, "n_ops=%u, want %u", (unsigned)out_prog->n_ops,
              (unsigned)expected_n_ops);
    return 0;
  }
  return 1;
}

static void assert_rejected_ex(const char *name,
                               const uint32_t *prog, uint32_t n_words,
                               uint32_t n_visible,
                               JitBridgeReason want_reason,
                               uint32_t want_word, uint32_t want_op) {
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_ex(prog, n_words, n_visible,
                                                  &p, &err);
  if (r != want_reason) {
    mark_fail(name, "reason=%d, want %d", r, want_reason);
    return;
  }
  if (want_word != UINT32_MAX && err.offending_word != want_word) {
    mark_fail(name, "offending_word=%u, want %u",
              err.offending_word, want_word);
    return;
  }
  if (want_op != UINT32_MAX && err.offending_op != want_op) {
    mark_fail(name, "offending_op=%u, want %u",
              err.offending_op, want_op);
    return;
  }
  mark_pass(name);
}

static void assert_rejected(const char *name,
                             const uint32_t *prog, uint32_t n_words,
                             JitBridgeReason want_reason,
                             uint32_t want_word, uint32_t want_op) {
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, n_words, &p, &err);
  if (r != want_reason) {
    mark_fail(name, "reason=%d, want %d", r, want_reason);
    return;
  }
  if (want_word != UINT32_MAX && err.offending_word != want_word) {
    mark_fail(name, "offending_word=%u, want %u",
              err.offending_word, want_word);
    return;
  }
  if (want_op != UINT32_MAX && err.offending_op != want_op) {
    mark_fail(name, "offending_op=%u, want %u",
              err.offending_op, want_op);
    return;
  }
  mark_pass(name);
}

static int expect_op_field(const char *name, const Program *p,
                           uint16_t op_idx, const char *field,
                           unsigned got, unsigned want) {
  if (got != want) {
    mark_fail(name, "op[%u].%s=%u, want %u",
              (unsigned)op_idx, field, got, want);
    return 0;
  }
  return 1;
}

static int assert_embedded_accepted(const char *name,
                                    const uint32_t *emb_prog,
                                    uint32_t emb_len,
                                    Program *out_prog,
                                    uint16_t expected_n_ops) {
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_embedded_for_test(
      emb_prog, emb_len, out_prog, &err, /*outer_word_pos=*/0);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return 0;
  }
  if (out_prog->n_ops != expected_n_ops) {
    mark_fail(name, "n_ops=%u, want %u", (unsigned)out_prog->n_ops,
              (unsigned)expected_n_ops);
    return 0;
  }
  return 1;
}

static void assert_embedded_rejected(const char *name,
                                     const uint32_t *emb_prog,
                                     uint32_t emb_len,
                                     JitBridgeReason want_reason,
                                     uint32_t want_word,
                                     uint32_t want_op) {
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_embedded_for_test(
      emb_prog, emb_len, &p, &err, /*outer_word_pos=*/0);
  if (r != want_reason) {
    mark_fail(name, "reason=%d, want %d", r, want_reason);
    return;
  }
  if (want_word != UINT32_MAX && err.offending_word != want_word) {
    mark_fail(name, "offending_word=%u, want %u",
              err.offending_word, want_word);
    return;
  }
  if (want_op != UINT32_MAX && err.offending_op != want_op) {
    mark_fail(name, "offending_op=%u, want %u",
              err.offending_op, want_op);
    return;
  }
  mark_pass(name);
}

static int assert_scan_filter_accepted(const char *name,
                                       const uint32_t *filter_prog,
                                       uint32_t n_words,
                                       Program *out_prog,
                                       uint16_t expected_n_ops) {
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_scan_filter(
      filter_prog, n_words, out_prog, &err, /*out_reject_code=*/NULL);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return 0;
  }
  if (out_prog->n_ops != expected_n_ops) {
    mark_fail(name, "n_ops=%u, want %u", (unsigned)out_prog->n_ops,
              (unsigned)expected_n_ops);
    return 0;
  }
  return 1;
}

static void assert_scan_filter_rejected(const char *name,
                                        const uint32_t *filter_prog,
                                        uint32_t n_words,
                                        JitBridgeReason want_reason,
                                        uint32_t want_word,
                                        uint32_t want_op) {
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate_scan_filter(
      filter_prog, n_words, &p, &err, /*out_reject_code=*/NULL);
  if (r != want_reason) {
    mark_fail(name, "reason=%d, want %d", r, want_reason);
    return;
  }
  if (want_word != UINT32_MAX && err.offending_word != want_word) {
    mark_fail(name, "offending_word=%u, want %u",
              err.offending_word, want_word);
    return;
  }
  if (want_op != UINT32_MAX && err.offending_op != want_op) {
    mark_fail(name, "offending_op=%u, want %u",
              err.offending_op, want_op);
    return;
  }
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Test cases.                                                        */
/* ------------------------------------------------------------------ */

/* T1: empty program — accept, just OP_EXIT. */
static void test_empty_accept(void) {
  uint32_t prog[1] = {0};
  assert_accepted("T1 empty_accept", prog, 0, /*expected_n_ops=*/1);
}

/* T2: SELECT SUM(c1) shape:
 *   load_col r0, c1
 *   sum_bigint acc[0], r0
 *   (end → exit) */
static void test_simple_sum_accept(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_accepted("T2 simple_sum_accept", prog, 2, /*expected_n_ops=*/4);
}

/* T3: SELECT SUM(c1+c2-c3*c4) shape — full arithmetic battery.
 *   load_col r0, c0
 *   load_col r1, c1
 *   plus r0, r1            (r0 = c0 + c1)
 *   load_col r2, c2
 *   load_col r3, c3
 *   mul r2, r3             (r2 = c2 * c3)
 *   minus r0, r2           (r0 = (c0+c1) - (c2*c3))
 *   sum_bigint acc[0], r0
 *   exit */
static void test_arithmetic_battery_accept(void) {
  uint32_t prog[8] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpPlusBigint, 0, 1),
    enc_load_col(NDB_TYPE_BIGINT, 2, 2),
    enc_load_col(NDB_TYPE_BIGINT, 3, 3),
    enc_2reg(kOpMulBigint, 2, 3),
    enc_2reg(kOpMinusBigint, 0, 2),
    enc_sum(0, 0),
  };
  Program p;
  if (!expect_accepted("T3 arithmetic_battery_accept", prog, 8,
                       &p, /*expected_n_ops=*/10)) return;
  if (!expect_op_field("T3 arithmetic_battery_accept", &p, 2,
                       "kind", p.ops[2].kind,
                       OP_ADD_INT_INT_CHECKED)) return;
  if (!expect_op_field("T3 arithmetic_battery_accept", &p, 5,
                       "kind", p.ops[5].kind,
                       OP_MUL_INT_INT_CHECKED)) return;
  if (!expect_op_field("T3 arithmetic_battery_accept", &p, 6,
                       "kind", p.ops[6].kind,
                       OP_MINUS_INT_INT_CHECKED)) return;
  if (!expect_op_field("T3 arithmetic_battery_accept", &p, 7,
                       "kind", p.ops[7].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  for (uint16_t pc = 2; pc <= 7; pc++) {
    if (pc == 3 || pc == 4) continue;
    if (!expect_op_field("T3 arithmetic_battery_accept", &p, pc,
                         "d", p.ops[pc].d, 9)) return;
  }
  mark_pass("T3 arithmetic_battery_accept");
}

/* T4: load_const + sum. Verify the 3-word LoadConst layout works. */
static void test_load_const_accept(void) {
  uint32_t prog[5];
  uint32_t pos = 0;
  prog[pos++] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  /* 64-bit immediate value 0x1234_5678_9ABC_DEF0 (little-endian
   * across two Uint32 words: low word first). */
  prog[pos++] = 0x9ABCDEF0u;
  prog[pos++] = 0x12345678u;
  prog[pos++] = enc_sum(0, 0);
  /* (program ends; bridge appends exit) */
  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, pos, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail("T4 load_const_accept",
              "expected OK, got reason=%d", r);
    return;
  }
  if (p.n_ops != 4) {
    mark_fail("T4 load_const_accept", "n_ops=%u, want 4", (unsigned)p.n_ops);
    return;
  }
  if (p.ops[0].imm != (int64_t)0x123456789ABCDEF0LL) {
    mark_fail("T4 load_const_accept",
              "decoded imm=0x%" PRIx64 ", want 0x123456789ABCDEF0",
              (uint64_t)p.ops[0].imm);
    return;
  }
  mark_pass("T4 load_const_accept");
}

/* T5/T6: kOpLoadCol column-id width policy (RONDB-1056 Test 27).
 * The bridge admits col_id 0..BR_MAX_LOCAL_ATTR_ID (4095), matching
 * NDB's MAX_ATTRIBUTES_IN_TABLE (4096 columns); 4096 and above reject.
 * op->c is uint16_t and the operand holes (aarch64 narrow MOVZ /
 * x86_64 imm32) carry the full value, so these compile end to end. */
static void test_load_col_255_accept(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/255),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };

  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, 2, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail("T5 load_col_255_accept",
              "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return;
  }
  /* Phase 5D-1: the outer load converts to the null-branching form —
   * col_id rides b, c is the null-branch target (past the SUM). */
  if (p.n_ops != 4 ||
      p.ops[0].kind != OP_LOAD_COL_NDB_NB ||
      p.ops[0].b != 255 || p.ops[0].c != 2) {
    mark_fail("T5 load_col_255_accept",
              "unexpected translated column op");
    return;
  }
  mark_pass("T5 load_col_255_accept");
}

/* T6: col_id=256 now ACCEPTS (was reject under the old 255 cap). */
static void test_load_col_256_accept(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/256),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };

  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, 2, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail("T6 load_col_256_accept",
              "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return;
  }
  if (p.n_ops != 4 ||
      p.ops[0].kind != OP_LOAD_COL_NDB_NB ||
      p.ops[0].b != 256 || p.ops[0].c != 2) {
    mark_fail("T6 load_col_256_accept",
              "unexpected translated column op (b=%u)", p.ops[0].b);
    return;
  }
  mark_pass("T6 load_col_256_accept");
}

/* T6b: the maximum admitted column id, BR_MAX_LOCAL_ATTR_ID=4095. */
static void test_load_col_4095_accept(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/4095),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };

  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, 2, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail("T6b load_col_4095_accept",
              "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return;
  }
  if (p.n_ops != 4 ||
      p.ops[0].kind != OP_LOAD_COL_NDB_NB ||
      p.ops[0].b != 4095 || p.ops[0].c != 2) {
    mark_fail("T6b load_col_4095_accept",
              "unexpected translated column op (b=%u)", p.ops[0].b);
    return;
  }
  mark_pass("T6b load_col_4095_accept");
}

/* T6c: one past the maximum (4096) must reject — beyond NDB's
 * MAX_ATTRIBUTES_IN_TABLE. */
static void test_load_col_4096_reject(void) {
  uint32_t prog[1] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/4096),
  };
  assert_rejected("T6c load_col_4096_reject", prog, 1,
                   JIT_BRIDGE_REG_OUT_OF_RANGE, 0, kOpLoadCol);
}

/* T7: kOpEmbeddedInterp with an unsupported embedded opcode —
 * must reject. Phase 5.0 admits BRANCH_ATTR_EQ/NE_NULL + EXIT_OK
 * + EXIT_REFUSE only; opcode 0 (kOpUnknown) inside the embedded
 * block must reject the program. */
static void test_embedded_interp_reject(void) {
  /* emb header word + 1 embedded word = unsupported opcode 0. */
  uint32_t prog[2] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/1),
    0u,                                /* embedded opcode 0 — bogus */
  };
  assert_rejected("T7 embedded_interp_reject", prog, 2,
                   JIT_BRIDGE_UNSUPPORTED_OP, /*offending_word=*/1,
                   /*offending_op=*/0);
}

/* T8: generic kOpDiv over registers NOT proven f64 — must reject
 * (the kernel's runtime i64→double conversion has no JIT lowering;
 * only the all-double case lowers — see T50b). Both regs are UNKNOWN
 * here, so this rejects as an unimplemented conversion, not a type
 * bug.  kOpSetRegNull writes them without giving the tracker a type;
 * a register nothing writes rejects as reg_not_loaded (K-1, T85a). */
static void test_div_reject(void) {
  uint32_t prog[3] = { enc_op(kOpSetRegNull, 0u << 16),
                       enc_op(kOpSetRegNull, 1u << 16),
                       enc_2reg(kOpDiv, 0, 1) };
  assert_rejected("T8 div_reject", prog, 3,
                   JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpDiv);
}

/* T9 (flipped in Phase 5C-2): kOpLoadConst with NDB_TYPE_DOUBLE now
 * ACCEPTS — the two value words carry the double's bit pattern, which
 * rides the normal imm64 path (bits are bits), and the tracker marks
 * the register f64 so it can feed kOpSumDouble.
 * Value 2.0 = 0x4000000000000000. */
static void test_load_const_double_accept(void) {
  const char *name = "T9 load_const_double_accept";
  uint32_t prog[4] = {
    enc_load_const(NDB_TYPE_DOUBLE, 0),
    0x00000000u, 0x40000000u,   /* 2.0, low word first */
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* ops: [0]LOAD_CONST_INT (bit pattern > 2^32) [1]SUM_F64
   *      [2]tail EXIT [3]OVERFLOW_EXIT (SUM_F64 is checked). */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/4)) return;
  if (p.ops[0].imm != (int64_t)0x4000000000000000LL) {
    mark_fail(name, "decoded imm=0x%" PRIx64 ", want 0x4000000000000000",
              (uint64_t)p.ops[0].imm);
    return;
  }
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_SUM_F64))
    return;
  if (!expect_op_field(name, &p, 1, "d", p.ops[1].d, 3)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_OVERFLOW_EXIT)) return;
  mark_pass(name);
}

/* T9b: kOpLoadConst with a type that is neither BIGINT nor DOUBLE —
 * must reject. 18 = NDB_TYPE_VARCHAR territory; any non-numeric-const
 * type takes this path. */
static void test_load_const_unsupported_type_reject(void) {
  uint32_t prog[3] = {
    enc_load_const(/*type=*/18, 0),
    0x00000000u, 0x40000000u,   /* doesn't matter */
  };
  assert_rejected("T9b load_const_unsupported_type_reject", prog, 3,
                   JIT_BRIDGE_NON_BIGINT, 0, kOpLoadConst);
}

/* T10: kOpLoadConst truncated — only 1 word where 3 are needed. */
static void test_load_const_truncated_reject(void) {
  uint32_t prog[1] = { enc_load_const(NDB_TYPE_BIGINT, 0) };
  assert_rejected("T10 load_const_truncated_reject", prog, 1,
                   JIT_BRIDGE_MALFORMED, 0, kOpLoadConst);
}

/* T11: register index out of range. */
static void test_reg_oor_reject(void) {
  /* BC_MAX_REGS is 8; reg index 9 is out of range. */
  uint32_t prog[1] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/9, /*col=*/0)
  };
  assert_rejected("T11 reg_oor_reject", prog, 1,
                   JIT_BRIDGE_REG_OUT_OF_RANGE, 0, kOpLoadCol);
}

/* T12 (flipped in ronsql_jit slice 2 item 2): kOpSetRegNull lowers to
 * OP_SET_REG_NULL_FB — a row that EXECUTES it takes the per-row
 * interpreter fallback (JIT registers carry no null state). The
 * GREATEST/LEAST NULL path is the real emitter; the historical
 * "permanently unsupported" role moved to agg-slot >= BC_MAX_ACCS. */
static void test_set_reg_null_accept(void) {
  const char *name = "T12 set_reg_null_accept";
  uint32_t prog[1] = { enc_op(kOpSetRegNull, 0) };
  Program p;
  if (!expect_accepted(name, prog, 1, &p, /*expected_n_ops=*/2)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_SET_REG_NULL_FB)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 0)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5.0 — embedded interpreter call admission.                   */
/* ------------------------------------------------------------------ */

/* NDB normal-interpreter opcodes (mirror of Interpreter.hpp). */
#define EMB_BRANCH_ATTR_EQ_NULL  24
#define EMB_BRANCH_ATTR_NE_NULL  25
#define EMB_BRANCH_ATTR_OP_ARG   23   /* Phase 7 comparison branch */
#define EMB_BRANCH_ATTR_OP_PARAM 26   /* Phase 7 col-vs-param branch */
#define EMB_BRANCH_ATTR_OP_ATTR  27   /* Phase 7 col-vs-col branch */
#define EMB_EXIT_REFUSE          19
#define EMB_READ_LINKED_TO_MEM   39
#define EMB_BRANCH_LINKED_EQ_NULL 41
#define EMB_BRANCH_LINKED_NE_NULL 42

#define EMB_LOCAL_ATTR_MAX       4095
#define EMB_LINKED_ATTR_FIRST    0x8000
#define EMB_LINKED_ATTR_LAST     0x80ff
#define EMB_PSEUDO_ATTR_FIRST    0xFC00

/* Encode an embedded NDB normal-interpreter instruction.
 * Opcode encoding (different from the aggregation interpreter):
 *   bits 5..0 = opcode low 6 bits
 *   bit 15    = opcode bit 6
 * Branch encoding (BRANCH_ATTR_EQ_NULL etc.):
 *   bit 31         = direction (0=forward)
 *   bits 30..16    = branch_length
 *   word 1 (next): attrId in bits 31..16 */
static uint32_t enc_emb_op_word(uint32_t op, uint32_t lower) {
  return (op & 0x3Fu) | (((op >> 6) & 0x1u) << 15) | lower;
}
static uint32_t enc_emb_branch_attr_null(uint32_t op, uint32_t branch_length) {
  /* Direction bit cleared (forward); branch_length in bits 30..16. */
  return enc_emb_op_word(op, (branch_length & 0x7FFFu) << 16);
}
static uint32_t enc_emb_branch_linked_null(uint32_t op,
                                           uint32_t branch_length) {
  /* Direction bit cleared (forward); branch_length in bits 30..16. */
  return enc_emb_op_word(op, (branch_length & 0x7FFFu) << 16);
}
static uint32_t enc_emb_attr_id(uint32_t attrId) {
  return (attrId & 0xFFFFu) << 16;
}
static uint32_t enc_emb_read_linked_to_mem(uint32_t position) {
  return enc_emb_op_word(EMB_READ_LINKED_TO_MEM,
                         (position & 0xFFu) << 16);
}
/* Accept-path opcodes (row-disposition model). */
#define EMB_EXIT_OK              18
#define EMB_EXIT_OK_LAST         22
#define EMB_LOAD_CONST16          4
#define EMB_WRITE_INTERP_OUTPUT 123
/* Phase 5A embedded reg-ops (the SQL planner's CASE condition family). */
#define EMB_READ_ATTR             1
#define EMB_LOAD_CONST64          6
#define EMB_BRANCH_EQ_REG_REG    12
#define EMB_BRANCH_NE_REG_REG    13
#define EMB_BRANCH_GT_REG_REG    16

static uint32_t enc_emb_read_attr(uint32_t attr_id, uint32_t reg) {
  return (attr_id << 16) | ((reg & 0x7u) << 6) | EMB_READ_ATTR;
}
static uint32_t enc_emb_load_const64_hdr(uint32_t reg) {
  return ((reg & 0x7u) << 6) | EMB_LOAD_CONST64;
}
/* left_reg bits 6..8, right_reg bits 9..11, forward offset bits 30..16
 * (mirrors ha_ndbcluster_push_agg.cc's emission). */
static uint32_t enc_emb_branch_reg_reg(uint32_t op, uint32_t left,
                                       uint32_t right, uint32_t offset) {
  return op | ((left & 0x7u) << 6) | ((right & 0x7u) << 9) |
         ((offset & 0x7FFFu) << 16);
}
static uint32_t enc_emb_load_const16(uint32_t reg, uint32_t val) {
  return EMB_LOAD_CONST16 | ((reg & 0x7u) << 6) | ((val & 0xFFFFu) << 16);
}
static uint32_t enc_emb_write_output(uint32_t reg, uint32_t out_idx) {
  /* WRITE_INTERPRETER_OUTPUT = LOAD_CONST_MEM(59) | (1<<15) → opcode 123. */
  return 59u | (1u << 15) | ((reg & 0x7u) << 6) | ((out_idx & 0xFFFFu) << 16);
}

/* T13: an empty embedded block ends without interpreter output 0, so
 * the interpreter fails every row (ZOUTSIDE_OF_PROGRAM_ERROR, then
 * 1872): rejected (RONDB-1124; it was accepted as a no-op). */
static void test_embedded_empty_reject(void) {
  uint32_t prog[1] = { enc_op(kOpEmbeddedInterp, /*emb_len=*/0) };
  assert_rejected("T13 embedded_empty_reject", prog, 1,
                  JIT_BRIDGE_EMBEDDED_NO_OUTPUT, 0, kOpEmbeddedInterp);
}

/* T14: minimal `WHERE col IS NULL` shape:
 *   embedded block:
 *     0: BRANCH_ATTR_NE_NULL +2  (skip to EXIT_REFUSE)
 *     1:   (operand word — attrId)
 *     2: EXIT_REFUSE             (skip row)
 *     -- fall-through after embedded block: row passes
 * Expected: 2 JIT Ops (BRANCH_ATTR_NE_NULL + OP_EXIT) + trailing OP_EXIT
 *           = 3 total. The branch's c field points at the EXIT op. */
static void test_embedded_attr_ne_null_accept(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_NE_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/1),
    /* EXIT_REFUSE = single-word opcode in the embedded space. */
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!expect_accepted("T14 embedded_attr_ne_null_accept", prog, 4,
                       &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field("T14 embedded_attr_ne_null_accept", &p, 0,
                       "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_NE_NULL)) return;
  if (!expect_op_field("T14 embedded_attr_ne_null_accept", &p, 0,
                       "c", p.ops[0].c, 1)) return;
  mark_pass("T14 embedded_attr_ne_null_accept");
}

/* T15: backward branch in embedded block — must reject.
 * Direction bit (bit 31 of word 0) = 1. */
static void test_embedded_backward_reject(void) {
  uint32_t prog[3] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    /* opcode (low 6 bits + bit 15) | direction<<31 | branch_length<<16. */
    enc_emb_op_word(EMB_BRANCH_ATTR_EQ_NULL,
                    (1u << 31) | (1u << 16)),
    enc_emb_attr_id(/*attrId=*/1),
  };
  assert_rejected("T15 embedded_backward_reject", prog, 3,
                   JIT_BRIDGE_EMBEDDED_BACKWARD, 1,
                   EMB_BRANCH_ATTR_EQ_NULL);
}

/* T16: largest local attr id is accepted. */
static void test_embedded_attr_max_accept(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LOCAL_ATTR_MAX),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!expect_accepted("T16 embedded_attr_max_accept", prog, 4,
                       &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field("T16 embedded_attr_max_accept", &p, 0,
                       "b", p.ops[0].b, EMB_LOCAL_ATTR_MAX)) return;
  mark_pass("T16 embedded_attr_max_accept");
}

static void test_embedded_attr_pseudo_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_PSEUDO_ATTR_FIRST),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T17 embedded_attr_pseudo_reject", prog, 4,
                   JIT_BRIDGE_REG_OUT_OF_RANGE, 2,
                   EMB_BRANCH_ATTR_EQ_NULL);
}

/* T18: embedded BRANCH_ATTR_*_NULL must reject linked-flag attr ids
 * under the current local-attribute-only policy. */
static void test_embedded_attr_linked_flag_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LINKED_ATTR_FIRST),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T18 embedded_attr_linked_flag_reject", prog, 4,
                   JIT_BRIDGE_REG_OUT_OF_RANGE, 2,
                   EMB_BRANCH_ATTR_EQ_NULL);
}

/* T19: embedded block too large — must reject. */
static void test_embedded_too_large_reject(void) {
  /* Allocate 1025 words of embedded body (exceeds BR_EMB_MAX_LEN=1024).
   * The bridge rejects before scanning the body, so word values
   * don't matter. */
  static uint32_t prog[1 + 1025];
  memset(prog, 0, sizeof(prog));
  prog[0] = enc_op(kOpEmbeddedInterp, /*emb_len=*/1025);
  assert_rejected("T19 embedded_too_large_reject",
                   prog, sizeof(prog) / sizeof(prog[0]),
                   JIT_BRIDGE_EMBEDDED_TOO_LARGE, 0,
                   kOpEmbeddedInterp);
}

/* T20: Phase 5.1a linked null-check shape:
 *   embedded block:
 *     0: READ_LINKED_TO_MEM position 0
 *     1: BRANCH_LINKED_NE_NULL +1  (skip to EXIT_REFUSE)
 *     2: EXIT_REFUSE               (skip row)
 * Expected: LOAD_LINKED_TO_MEM, BRANCH_LINKED_NE_NULL, OP_EXIT,
 * trailing OP_EXIT. */
static void test_embedded_linked_ne_null_accept(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };

  Program p;
  if (!expect_accepted("T20 embedded_linked_ne_null_accept", prog, 4,
                       &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field("T20 embedded_linked_ne_null_accept", &p, 0,
                       "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_TO_MEM)) return;
  if (!expect_op_field("T20 embedded_linked_ne_null_accept", &p, 1,
                       "kind", p.ops[1].kind,
                       OP_BRANCH_LINKED_NE_NULL)) return;
  if (!expect_op_field("T20 embedded_linked_ne_null_accept", &p, 1,
                       "c", p.ops[1].c, 2)) return;
  mark_pass("T20 embedded_linked_ne_null_accept");
}

/* T21: Phase 5.1a linked EQ-null branch accept path. */
static void test_embedded_linked_eq_null_accept(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_read_linked_to_mem(/*position=*/255),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_EQ_NULL, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };

  Program p;
  if (!expect_accepted("T21 embedded_linked_eq_null_accept", prog, 4,
                       &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field("T21 embedded_linked_eq_null_accept", &p, 0,
                       "b", p.ops[0].b, 255)) return;
  if (!expect_op_field("T21 embedded_linked_eq_null_accept", &p, 1,
                       "kind", p.ops[1].kind,
                       OP_BRANCH_LINKED_EQ_NULL)) return;
  mark_pass("T21 embedded_linked_eq_null_accept");
}

/* T22: linked null-check backward branch must reject. */
static void test_embedded_linked_backward_reject(void) {
  uint32_t prog[3] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_op_word(EMB_BRANCH_LINKED_EQ_NULL,
                    (1u << 31) | (1u << 16)),
  };
  assert_rejected("T22 embedded_linked_backward_reject", prog, 3,
                   JIT_BRIDGE_EMBEDDED_BACKWARD, 2,
                   EMB_BRANCH_LINKED_EQ_NULL);
}

/* T22b: Phase 5.1 linked filter with an explicit ACCEPT path (the full
 * row-disposition model). The non-NULL branch lands on the accept
 * sequence (LOAD_CONST16 0 + WRITE_INTERPRETER_OUTPUT 0 + EXIT_OK).
 * Phase 5A: LOAD_CONST16 now ALSO materializes its register (a
 * following REG_REG compare may read it), so the accept branch
 * resolves to that load and falls through to the outer LoadCol.
 *   embedded(emb_len=6):
 *     0: READ_LINKED_TO_MEM 0
 *     1: BRANCH_LINKED_NE_NULL +2   (non-NULL -> accept @3)
 *     2: EXIT_REFUSE 626            (NULL -> skip)
 *     3: LOAD_CONST16 r2, 0
 *     4: WRITE_INTERPRETER_OUTPUT r2, 0
 *     5: EXIT_OK
 *   outer: kOpLoadCol, kOpSumBigint
 * Expected Ops: [0]LOAD_LINKED_TO_MEM [1]BRANCH_LINKED_NE_NULL(c=3)
 *   [2]OP_EXIT(reject) [3]OP_LOAD_CONST_UINT16
 *   [4]OP_JUMP(c=5 — the zero-skip disposition jump to the outer
 *   continuation; required so mid-stream output blocks can't fall
 *   through into a following block) [5]OP_LOAD_COL_NDB
 *   [6]OP_SUM_BIGINT_CHECKED [7]OP_EXIT(tail) [8]OP_OVERFLOW_EXIT. */
static void test_embedded_linked_accept_path(void) {
  uint32_t prog[9] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };

  Program p;
  if (!expect_accepted("T22b embedded_linked_accept_path", prog, 9,
                       &p, /*expected_n_ops=*/9)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 1,
                       "kind", p.ops[1].kind,
                       OP_BRANCH_LINKED_NE_NULL)) return;
  /* Accept branch resolves to the materialized LOAD_CONST16 at op 3. */
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 1,
                       "c", p.ops[1].c, 3)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 2,
                       "kind", p.ops[2].kind, OP_EXIT)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 3,
                       "kind", p.ops[3].kind, OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 4,
                       "kind", p.ops[4].kind, OP_JUMP)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 4,
                       "c", p.ops[4].c, 5)) return;
  /* Phase 5D-1: the outer load converts to the null-branching form. */
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 5,
                       "kind", p.ops[5].kind, OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 5,
                       "c", p.ops[5].c, 7)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 6,
                       "kind", p.ops[6].kind, OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field("T22b embedded_linked_accept_path", &p, 6,
                       "d", p.ops[6].d, 8)) return;
  mark_pass("T22b embedded_linked_accept_path");
}

/* T22c: CASE-style non-zero skip_offset accepts by emitting OP_JUMP. The
 * accept arm below skips the first outer LoadCol/SUM pair and lands on the
 * second pair.
 *   embedded(emb_len=6):
 *     0: READ_LINKED_TO_MEM 0
 *     1: BRANCH_LINKED_NE_NULL +2   (non-NULL -> accept @3)
 *     2: EXIT_REFUSE 626            (NULL -> skip)
 *     3: LOAD_CONST16 r2, 2         (skip 2 outer words)
 *     4: WRITE_INTERPRETER_OUTPUT r2, 0
 *     5: EXIT_OK
 *   outer: kOpLoadCol(0), kOpSum(0), kOpLoadCol(1), kOpSum(1)
 * Phase 5A: LOAD_CONST16 materializes its register too, so the op list
 * gains one load before the OP_JUMP and the jump target shifts.
 * Expected jump target: outer word pos 9 -> JIT op index 7. */
static void test_embedded_case_skip_offset_accept(void) {
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
  };

  Program p;
  if (!expect_accepted("T22c embedded_case_skip_offset_accept", prog, 11,
                       &p, /*expected_n_ops=*/11)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 1,
                       "c", p.ops[1].c, 3)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 3,
                       "kind", p.ops[3].kind, OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 4,
                       "kind", p.ops[4].kind, OP_JUMP)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 4,
                       "c", p.ops[4].c, 7)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 5,
                       "kind", p.ops[5].kind, OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 5,
                       "c", p.ops[5].c, 7)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 6,
                       "kind", p.ops[6].kind, OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 7,
                       "kind", p.ops[7].kind, OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 7,
                       "c", p.ops[7].c, 9)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 8,
                       "kind", p.ops[8].kind, OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 6,
                       "d", p.ops[6].d, 10)) return;
  if (!expect_op_field("T22c embedded_case_skip_offset_accept", &p, 8,
                       "d", p.ops[8].d, 10)) return;
  mark_pass("T22c embedded_case_skip_offset_accept");
}

/* T23: local-attribute branch target outside the embedded block must
 * reject before any JIT admission/patching can see the malformed
 * target. */
static void test_embedded_attr_target_oor_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/3),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T23 embedded_attr_target_oor_reject", prog, 4,
                   JIT_BRIDGE_MALFORMED, 1,
                   EMB_BRANCH_ATTR_EQ_NULL);
}

/* T24: linked-null branch target outside the embedded block must
 * reject with the same malformed-program reason. */
static void test_embedded_linked_target_oor_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T24 embedded_linked_target_oor_reject", prog, 4,
                   JIT_BRIDGE_MALFORMED, 2,
                   EMB_BRANCH_LINKED_NE_NULL);
}

/* T25: direct embedded translator coverage for the linked NE-null
 * lowering hidden behind the current kOpEmbeddedInterp runtime gate. */
static void test_embedded_direct_linked_ne_null_lowering(void) {
  uint32_t emb_prog[3] = {
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  const char *name = "T25 embedded_direct_linked_ne_null_lowering";
  if (!assert_embedded_accepted(name, emb_prog, 3, &p,
                                /*expected_n_ops=*/3)) return;
  if (!expect_op_field("T25 embedded_direct_linked_ne_null_lowering", &p, 0,
                       "kind", p.ops[0].kind, OP_LOAD_LINKED_TO_MEM)) return;
  if (!expect_op_field("T25 embedded_direct_linked_ne_null_lowering", &p, 0,
                       "b", p.ops[0].b, 0)) return;
  if (!expect_op_field("T25 embedded_direct_linked_ne_null_lowering", &p, 1,
                       "kind", p.ops[1].kind,
                       OP_BRANCH_LINKED_NE_NULL)) return;
  if (!expect_op_field("T25 embedded_direct_linked_ne_null_lowering", &p, 1,
                       "c", p.ops[1].c, 2)) return;
  if (!expect_op_field("T25 embedded_direct_linked_ne_null_lowering", &p, 2,
                       "kind", p.ops[2].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T26: linked EQ-null lowering preserves the 8-bit linked-buffer
 * position field. This is not a column id; it indexes the linked
 * attribute data buffer staged by the query executor. */
static void test_embedded_direct_linked_eq_null_255_lowering(void) {
  uint32_t emb_prog[3] = {
    enc_emb_read_linked_to_mem(/*position=*/255),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_EQ_NULL, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  const char *name = "T26 embedded_direct_linked_eq_null_255_lowering";
  if (!assert_embedded_accepted(name, emb_prog, 3, &p,
                                /*expected_n_ops=*/3)) return;
  if (!expect_op_field("T26 embedded_direct_linked_eq_null_255_lowering", &p,
                       0, "b", p.ops[0].b, 255)) return;
  if (!expect_op_field("T26 embedded_direct_linked_eq_null_255_lowering", &p,
                       1, "kind", p.ops[1].kind,
                       OP_BRANCH_LINKED_EQ_NULL)) return;
  if (!expect_op_field("T26 embedded_direct_linked_eq_null_255_lowering", &p,
                       1, "c", p.ops[1].c, 2)) return;
  mark_pass(name);
}

/* T27/T28: direct tests verify linked branch diagnostics even while
 * full-program embedded translation remains gated off. */
static void test_embedded_direct_linked_backward_reject(void) {
  uint32_t emb_prog[2] = {
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_op_word(EMB_BRANCH_LINKED_EQ_NULL, (1u << 31) | (1u << 16)),
  };
  assert_embedded_rejected("T27 embedded_direct_linked_backward_reject",
                           emb_prog, 2, JIT_BRIDGE_EMBEDDED_BACKWARD,
                           2, EMB_BRANCH_LINKED_EQ_NULL);
}

static void test_embedded_direct_linked_target_oor_reject(void) {
  uint32_t emb_prog[3] = {
    enc_emb_read_linked_to_mem(/*position=*/0),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_embedded_rejected("T28 embedded_direct_linked_target_oor_reject",
                           emb_prog, 3, JIT_BRIDGE_MALFORMED,
                           2, EMB_BRANCH_LINKED_NE_NULL);
}

/* T29/T30: direct local-attribute boundary tests complement T16/T17,
 * which intentionally cover only the top-level embedded gate. */
static void test_embedded_direct_attr_4095_lowering(void) {
  uint32_t emb_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LOCAL_ATTR_MAX),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  const char *name = "T29 embedded_direct_attr_4095_lowering";
  if (!assert_embedded_accepted(name, emb_prog, 3, &p,
                                /*expected_n_ops=*/2)) return;
  if (!expect_op_field("T29 embedded_direct_attr_4095_lowering", &p, 0,
                       "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_EQ_NULL)) return;
  if (!expect_op_field("T29 embedded_direct_attr_4095_lowering", &p, 0,
                       "b", p.ops[0].b, EMB_LOCAL_ATTR_MAX)) return;
  if (!expect_op_field("T29 embedded_direct_attr_4095_lowering", &p, 0,
                       "c", p.ops[0].c, 1)) return;
  mark_pass(name);
}

static void test_embedded_direct_attr_4096_reject(void) {
  uint32_t emb_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LOCAL_ATTR_MAX + 1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_embedded_rejected("T30 embedded_direct_attr_4096_reject",
                           emb_prog, 3, JIT_BRIDGE_REG_OUT_OF_RANGE,
                           2, EMB_BRANCH_ATTR_EQ_NULL);
}

static void test_embedded_direct_attr_linked_flag_reject(void) {
  uint32_t emb_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LINKED_ATTR_FIRST),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_embedded_rejected("T31 embedded_direct_attr_linked_flag_reject",
                           emb_prog, 3, JIT_BRIDGE_REG_OUT_OF_RANGE,
                           2, EMB_BRANCH_ATTR_EQ_NULL);
}

static void test_embedded_direct_attr_linked_last_reject(void) {
  uint32_t emb_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_LINKED_ATTR_LAST),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_embedded_rejected("T32 embedded_direct_attr_linked_last_reject",
                           emb_prog, 3, JIT_BRIDGE_REG_OUT_OF_RANGE,
                           2, EMB_BRANCH_ATTR_EQ_NULL);
}

static void test_embedded_direct_attr_pseudo_reject(void) {
  uint32_t emb_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/EMB_PSEUDO_ATTR_FIRST),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_embedded_rejected("T33 embedded_direct_attr_pseudo_reject",
                           emb_prog, 3, JIT_BRIDGE_REG_OUT_OF_RANGE,
                           2, EMB_BRANCH_ATTR_EQ_NULL);
}

static void test_sum_result_indexes_accept(void) {
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_sum(/*reg=*/1, /*agg=*/1),
  };

  Program p;
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, 4, &p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail("T34 sum_result_indexes_accept",
              "expected OK, got reason=%d", r);
    return;
  }
  if (p.n_ops != 6) {
    mark_fail("T34 sum_result_indexes_accept",
              "n_ops=%u, want 6", (unsigned)p.n_ops);
    return;
  }
  if (!expect_op_field("T34 sum_result_indexes_accept", &p, 2,
                       "c", p.ops[2].c, 0)) return;
  if (!expect_op_field("T34 sum_result_indexes_accept", &p, 3,
                       "c", p.ops[3].c, 1)) return;
  if (!expect_op_field("T34 sum_result_indexes_accept", &p, 2,
                       "d", p.ops[2].d, 5)) return;
  if (!expect_op_field("T34 sum_result_indexes_accept", &p, 3,
                       "d", p.ops[3].d, 5)) return;
  mark_pass("T34 sum_result_indexes_accept");
}

/* T35: Phase 7 scan-filter bridge accepts the same local attr-null
 * shape as embedded aggregation filters and appends a fall-through
 * OP_EXIT for accepted rows. EXIT_REFUSE lowers to OP_FILTER_REJECT_EXIT
 * so runtime callers can distinguish rejected rows from accepted rows. */
static void test_scan_filter_attr_ne_null_accept(void) {
  uint32_t filter_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_NE_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  const char *name = "T35 scan_filter_attr_ne_null_accept";
  if (!assert_scan_filter_accepted(name, filter_prog, 3, &p,
                                   /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_NE_NULL)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 1)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_EXIT)) return;
  mark_pass(name);
}

/* T36: linked-attr ops are REJECTED on the standalone scan-filter path.
 * They depend on the join-aggregation linked buffer (the cold-call
 * helpers reach it via JitState.ctx->join_agg), which a scan filter has
 * no instance of. Linked attrs only arise from pushdown joins (JOIN_AGG),
 * never plain SCAN_FRAGREQ filters, so rejecting them at translate time is
 * a safety guard against compiling a program whose helper would
 * dereference a null context at runtime. READ_LINKED_TO_MEM is the first
 * op walked, so it is the one reported. (The aggregation-embedded path
 * still admits these — see T20/T21.) */
static void test_scan_filter_linked_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_read_linked_to_mem(/*position=*/7),
    enc_emb_branch_linked_null(EMB_BRANCH_LINKED_NE_NULL, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T36 scan_filter_linked_reject",
                              filter_prog, 3,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/UINT32_MAX,
                              EMB_READ_LINKED_TO_MEM);
}

/* T37: WRITE_INTERPRETER_OUTPUT skip-offset is aggregation-embedded
 * row-disposition machinery. Standalone scan filters have no outer
 * aggregation word stream, so the Phase 7 bridge rejects it for now. */
static void test_scan_filter_write_output_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_scan_filter_rejected("T37 scan_filter_write_output_reject",
                              filter_prog, 3,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              0, EMB_WRITE_INTERP_OUTPUT);
}

/* T38: scan filter with an explicit EXIT_OK *before* the EXIT_REFUSE it
 * guards — the real NdbScanFilter shape for `col IS NOT NULL`:
 *
 *     0: BRANCH_ATTR_EQ_NULL col -> 3   (if NULL, jump to the refuse)
 *     2: EXIT_OK                        (not NULL -> accept)
 *     3: EXIT_REFUSE                    (NULL    -> reject)
 *
 * Regression test for the all-rows-rejected bug: a standalone scan
 * filter must lower EXIT_OK to OP_EXIT (the accept terminator), NOT to
 * nothing. If EXIT_OK is elided (the aggregation-embedded behaviour), a
 * fall-through accept runs straight into the following
 * OP_FILTER_REJECT_EXIT and every accepted row is wrongly rejected.
 * Expected lowering (4 ops):
 *     op0 OP_BRANCH_ATTR_EQ_NULL (target -> op2, the reject)
 *     op1 OP_EXIT                (the EXIT_OK accept)
 *     op2 OP_FILTER_REJECT_EXIT  (the EXIT_REFUSE)
 *     op3 OP_EXIT                (trailing accept terminator)
 * Before the fix this was 3 ops with op1 == OP_FILTER_REJECT_EXIT. */
static void test_scan_filter_exit_ok_before_refuse_accept(void) {
  uint32_t filter_prog[4] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/3),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  const char *name = "T38 scan_filter_exit_ok_before_refuse_accept";
  if (!assert_scan_filter_accepted(name, filter_prog, 4, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_EQ_NULL)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_EXIT)) return;
  mark_pass(name);
}

/* T39: the scan-filter bridge captures the program's EXIT_REFUSE code
 * (theInstruction >> 16) into out_reject_code, so the runtime can
 * TUPKEY_abort with the program's actual code instead of a hardcoded one.
 * Same IS-NOT-NULL shape as T38 but with refuse code 899. */
static void test_scan_filter_captures_refuse_code(void) {
  const char *name = "T39 scan_filter_captures_refuse_code";
  uint32_t filter_prog[4] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/3),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 899u << 16),
  };
  Program p;
  JitBridgeError err;
  uint32_t reject_code = 0;
  JitBridgeReason r = ndb_jit_bridge_translate_scan_filter(
      filter_prog, 4, &p, &err, &reject_code);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d", r);
    return;
  }
  if (reject_code != 899u) {
    mark_fail(name, "reject_code=%u, want 899", (unsigned)reject_code);
    return;
  }
  mark_pass(name);
}

/* T40: a program whose EXIT_REFUSE words carry differing codes can't be
 * represented by a single per-program reject code, so the scan-filter
 * bridge rejects it (it falls back to the interpreter). Shape:
 *     0: BRANCH_ATTR_NE_NULL col -> 3   (not NULL -> reject with 626)
 *     2: EXIT_REFUSE 899                (NULL     -> reject with 899)
 *     3: EXIT_REFUSE 626
 * The walk captures 899 at pc 2, then sees 626 at pc 3 -> mismatch. */
static void test_scan_filter_mixed_refuse_codes_reject(void) {
  uint32_t filter_prog[4] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_NE_NULL, /*offset=*/3),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 899u << 16),
    enc_emb_op_word(EMB_EXIT_REFUSE, 626u << 16),
  };
  assert_scan_filter_rejected("T40 scan_filter_mixed_refuse_codes_reject",
                              filter_prog, 4,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/UINT32_MAX,
                              EMB_EXIT_REFUSE);
}

/* T41: BRANCH_ATTR_OP_ARG (WHERE col <op> literal) lowers to a one-operand
 * cold-call branch. word0 = opcode | nulls(IF_NULL_CONTINUE=3) | cond(GT=4)
 * | (branch_offset=5 << 16); word1 = (attrId=1 << 16) | argLen(8 bytes);
 * words 2-3 = the 8-byte literal; emb_pc 4 = EXIT_OK; emb_pc 5 = EXIT_REFUSE
 * (the branch target). Expected lowering (4 ops):
 *   op0 OP_BRANCH_ATTR_OP_ARG  b = inst offset 0, c = target op2
 *   op1 OP_EXIT                (EXIT_OK accept)
 *   op2 OP_FILTER_REJECT_EXIT  (EXIT_REFUSE)
 *   op3 OP_EXIT                (trailing accept) */
static void test_scan_filter_attr_op_arg_lower(void) {
  const char *name = "T41 scan_filter_attr_op_arg_lower";
  uint32_t filter_prog[6] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (4u << 12) | (5u << 16)),
    (1u << 16) | 8u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 6, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;  // inst offset
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;  // target -> op2
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T42 (flipped in ronsql_jit item 12): BRANCH_ATTR_OP_ARG with LIKE (6)
 * IS JIT-admitted — the same 4-op shape as T41; the condition is
 * evaluated by the helper's kernel eval (m_like arm), not the bridge. */
static void test_scan_filter_attr_op_arg_like_accept(void) {
  const char *name = "T42 scan_filter_attr_op_arg_like_accept";
  uint32_t filter_prog[6] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (6u << 12) | (5u << 16)),  // cond = LIKE(6)
    (1u << 16) | 8u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 6, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  mark_pass(name);
}

/* T42b: NOT_LIKE (7) — the wire form NdbScanFilter emits for a LIKE
 * predicate in an AND group (branch-on-false to the reject label) —
 * admits identically. This is dd_filter's real program word for word
 * (`c_mktsegment LIKE 'A%'`): a 2-byte literal is ONE inline word
 * (2 + ((argLen + 3) >> 2) = 3 instruction words), so EXIT_OK sits at
 * emb_pc 3 and the branch (offset 4) targets EXIT_REFUSE 626 at 4. */
static void test_scan_filter_attr_op_arg_notlike_accept(void) {
  const char *name = "T42b scan_filter_attr_op_arg_notlike_accept";
  uint32_t filter_prog[5] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (2u << 6) | (7u << 12) | (4u << 16)),  // NOT_LIKE(7)
    (2u << 16) | 2u,                                       // attr 2, len 2
    0x00002541u,                                           // 'A%'
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 5, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  mark_pass(name);
}

/* T42c: the AND_*_MASK conditions (8+) still reject — no emitter, and
 * the kernel eval has no mask arm. Encoding note: cond 8 sets bit 15,
 * which Interpreter::getOpCode reads as the OVERFLOW bit (+64), so the
 * word decodes as opcode 87 (= BRANCH_ATTR_OP_ARG + OVERFLOW_OPCODE —
 * the kernel dispatches both to the same handler) and the bridge's
 * default arm rejects it; the offending op reported is therefore 87. */
static void test_scan_filter_attr_op_arg_mask_reject(void) {
  uint32_t filter_prog[6] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (8u << 12) | (5u << 16)),  // AND_EQ_MASK(8)
    (1u << 16) | 8u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T42c scan_filter_attr_op_arg_mask_reject",
                              filter_prog, 6,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/UINT32_MAX,
                              /*want_op=*/EMB_BRANCH_ATTR_OP_ARG + 64u);
}

/* T43: BRANCH_ATTR_OP_PARAM (WHERE col <op> ?param) lowers to the same
 * OP_BRANCH_ATTR_OP_ARG cold-call branch as OP_ARG, but the instruction is
 * 2 words (no inline literal — the value lives in the param region, looked
 * up at runtime). word0 = opcode | nulls(3) | cond(GT=4) | (offset=3<<16);
 * word1 = (attrId=1 << 16) | paramNo(0); emb_pc 2 = EXIT_OK; emb_pc 3 =
 * EXIT_REFUSE (the branch target). Expected lowering (4 ops):
 *   op0 OP_BRANCH_ATTR_OP_ARG  b = inst offset 0, c = target op2
 *   op1 OP_EXIT                (EXIT_OK accept)
 *   op2 OP_FILTER_REJECT_EXIT  (EXIT_REFUSE)
 *   op3 OP_EXIT                (trailing accept) */
static void test_scan_filter_attr_op_param_lower(void) {
  const char *name = "T43 scan_filter_attr_op_param_lower";
  uint32_t filter_prog[4] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_PARAM,
                    (3u << 6) | (4u << 12) | (3u << 16)),
    (1u << 16) | 0u,                      // attrId=1, paramNo=0
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 4, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;  // inst offset
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;  // target -> op2
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T44: BRANCH_ATTR_OP_ATTR (WHERE col1 <op> col2) lowers to the same
 * OP_BRANCH_ATTR_OP_ARG cold-call branch — a 2-word instruction (no inline
 * literal; the 2nd operand is another column read at runtime). word0 =
 * opcode | nulls(3) | cond(LT=2) | (offset=3<<16); word1 = (attrId1=0 << 16)
 * | attrId2(1); emb_pc 2 = EXIT_OK; emb_pc 3 = EXIT_REFUSE (target).
 * Expected lowering matches T43 (4 ops). */
static void test_scan_filter_attr_op_attr_lower(void) {
  const char *name = "T44 scan_filter_attr_op_attr_lower";
  uint32_t filter_prog[4] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ATTR,
                    (3u << 6) | (2u << 12) | (3u << 16)),
    (0u << 16) | 1u,                     // attrId1=0, attrId2=1
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 4, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;  // inst offset
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;  // target -> op2
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T45: EXIT_OK_LAST is REJECTED on the scan-filter path. It means "accept
 * this row AND terminate the fragment scan" — the interpreter's
 * handleExitOkLast sets req_struct->last_row — and the JIT has no way to
 * signal last-row, so lowering it as a plain accept keeps the scan
 * running. The one-instruction program below is exactly what
 * ndb_get_table_statistics' interpret_exit_last_row() emits; mis-lowering
 * it made the stats scan return every row per fragment instead of one,
 * inflating stats.records and thus implicit COUNT(*) (the
 * ndb_pushdown_agg 44-vs-12 regression). */
static void test_scan_filter_exit_ok_last_reject(void) {
  uint32_t filter_prog[1] = {
    enc_emb_op_word(EMB_EXIT_OK_LAST, 0),
  };
  assert_scan_filter_rejected("T45 scan_filter_exit_ok_last_reject",
                              filter_prog, 1,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/UINT32_MAX,
                              EMB_EXIT_OK_LAST);
}

/* T46: kOpCount lowers to OP_COUNT_BIGINT (Phase 8 GROUP BY lift).
 * SELECT COUNT(c0), SUM(c0) shape:
 *   load_col r0, c0
 *   count acc[0], r0
 *   sum_bigint acc[1], r0
 * Expected lowering (5 ops): load_col_ndb, COUNT (unchecked — no
 * overflow branch), SUM_BIGINT_CHECKED, exit, overflow_exit (from the
 * checked SUM). The mask index (op->c) equals the wire agg_index (the
 * AggResItem index — Phase 5A fix): COUNT agg 0 -> c=0, SUM agg 1 ->
 * c=1. */
static void test_count_lowering_accept(void) {
  const char *name = "T46 count_lowering_accept";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_count(/*reg=*/0, /*agg=*/0),
    enc_sum(/*reg=*/0, /*agg=*/1),
  };
  Program p;
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 1)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  mark_pass(name);
}

/* T46b: kOpCount with an out-of-range acc slot rejects. */
static void test_count_slot_oor_reject(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_count(/*reg=*/0, /*agg=*/BC_MAX_ACCS),
  };
  assert_rejected("T46b count_slot_oor_reject", prog, 2,
                  JIT_BRIDGE_REG_OUT_OF_RANGE,
                  /*want_word=*/1, kOpCount);
}

/* T47: Phase 5A — the SQL planner's CASE condition family lowers.
 * Embedded shape (ha_ndbcluster_push_agg.cc emit_int_comparison_branch
 * + the single-arm accept path):
 *   emb(7): 0 READ_ATTR attr7 -> r0
 *           1 LOAD_CONST16 r1, 115
 *           2 BRANCH_GT_REG_REG r0, r1, +2   (true -> accept @4)
 *           3 EXIT_REFUSE 626
 *           4 LOAD_CONST16 r2, 0
 *           5 WRITE_INTERPRETER_OUTPUT r2, 0
 *           6 EXIT_OK
 *   outer: kOpLoadCol(r0, c0), kOpSum(r0, agg0)
 * Expected ops (10): [0]LOAD_COL_NDB(r0<-attr7) [1]LOAD_CONST_UINT16(r1)
 *   [2]BRANCH_GT_INT_INT(a=0,b=1,c=4) [3]OP_EXIT(refuse)
 *   [4]LOAD_CONST_UINT16(r2, materialized accept marker)
 *   [5]OP_JUMP(c=6 — zero-skip disposition jump)
 *   [6]outer LOAD_COL_NDB [7]SUM_CHECKED(c=0,d=9) [8]OP_EXIT(tail)
 *   [9]OVERFLOW_EXIT. */
static void test_case_condition_family_accept(void) {
  const char *name = "T47 case_condition_family_accept";
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_read_attr(/*attr_id=*/7, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/115),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, /*left=*/0, /*right=*/1,
                           /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/10)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 7)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_GT_INT_INT)) return;
  /* Embedded registers rename to slots 8-15 (ronsql_jit slice 2). */
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 8)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 9)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 5, "c", p.ops[5].c, 6)) return;
  /* Phase 5D-1: the outer load converts (the embedded READ_ATTR at
   * op 0 stays OP_LOAD_COL_NDB — embedded loads are never converted). */
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 6, "c", p.ops[6].c, 8)) return;
  if (!expect_op_field(name, &p, 7, "kind", p.ops[7].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 7, "c", p.ops[7].c, 0)) return;
  mark_pass(name);
}

/* T47b: embedded LOAD_CONST64 lowers to OP_LOAD_CONST_INT with the
 * 64-bit immediate reassembled low-word-first. */
static void test_load_const64_lowering(void) {
  const char *name = "T47b load_const64_lowering";
  const int64_t want = (int64_t)0x1122334455667788LL;
  uint32_t prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_attr(/*attr_id=*/3, /*reg=*/0),
    enc_emb_load_const64_hdr(/*reg=*/1),
    (uint32_t)(0x55667788u),              /* low word  */
    (uint32_t)(0x11223344u),              /* high word */
    enc_emb_branch_reg_reg(EMB_BRANCH_NE_REG_REG, 0, 1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  /* ops: [0]LOAD_COL_NDB [1]LOAD_CONST_INT [2]BRANCH_NE(c=3)
   *      [3]OP_EXIT(refuse) [4]tail OP_EXIT. No aggregation ops, so no
   *      OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_INT)) return;
  if (p.ops[1].imm != want) {
    mark_fail(name, "imm=%lld, want %lld",
              (long long)p.ops[1].imm, (long long)want);
    return;
  }
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_NE_INT_INT)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 3)) return;
  mark_pass(name);
}

/* T47c: since RONDB-1124 the scan-filter path admits register ops
 * (NdbScanFilter::cmp_typed emits them; DBTUP re-runs a row the JIT
 * cannot finish on the interpreter). A compare of registers that no
 * path loaded still rejects, as on the aggregation path: the JIT's
 * registers would hold 0 where the interpreter fails the row. T78a
 * covers the cmp_typed shape. */
static void test_scan_filter_reg_ops_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T47c scan_filter_reg_not_loaded_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_REG_NOT_LOADED,
                              /*want_word=*/1,
                              EMB_BRANCH_EQ_REG_REG);
}

/* T47d: a backward REG_REG branch (direction bit 31) rejects the whole
 * program — same forward-only contract as every embedded branch. */
static void test_reg_reg_backward_reject(void) {
  uint32_t prog[3] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/1) |
        0x80000000u,
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T47d reg_reg_backward_reject", prog, 3,
                  JIT_BRIDGE_EMBEDDED_BACKWARD,
                  /*want_word=*/UINT32_MAX, EMB_BRANCH_EQ_REG_REG);
}

/* T49: kOpMinBigint / kOpMaxBigint lower (Phase 5B). Same wire layout
 * as kOpSumBigint; unchecked (no OVERFLOW_EXIT when the program has no
 * checked arithmetic); mask index c = agg_index. */
static void test_min_max_lowering_accept(void) {
  const char *name = "T49 min_max_lowering_accept";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_op(kOpMinBigint, (0u << 16) | 0u),   /* min acc0, r0 */
    enc_op(kOpMaxBigint, (0u << 16) | 1u),   /* max acc1, r0 */
    enc_count(/*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* ops: [0]LOAD_COL [1]MIN [2]MAX [3]COUNT [4]tail EXIT — all
   * unchecked, so no OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_MIN_BIGINT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 0)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MAX_BIGINT)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 1)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T49b: MIN with an out-of-range acc slot rejects. */
static void test_min_slot_oor_reject(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_op(kOpMinBigint, (0u << 16) | BC_MAX_ACCS),
  };
  assert_rejected("T49b min_slot_oor_reject", prog, 2,
                  JIT_BRIDGE_REG_OUT_OF_RANGE,
                  /*want_word=*/1, kOpMinBigint);
}

/* T48: outer kOpSkip lowers to OP_JUMP (Phase 5A — the planner emits a
 * Skip after each CASE arm to jump past the remaining arms). Two-arm
 * shape, both arms feeding the SAME aggregate (RepeatAgg re-emits the
 * aggregate opcode with the same agg id):
 *   0: kOpLoadCol r0,c0   1: kOpSum r0,agg0
 *   2: kOpSkip 2          (target word 5 = end -> tail OP_EXIT)
 *   3: kOpLoadCol r1,c1   4: kOpSum r1,agg0
 * Expected ops (7): [0]LOAD_COL [1]SUM_CHECKED(c=0) [2]OP_JUMP(c=5)
 *   [3]LOAD_COL [4]SUM_CHECKED(c=0) [5]OP_EXIT(tail) [6]OVERFLOW_EXIT. */
static void test_skip_lowers_to_jump(void) {
  const char *name = "T48 skip_lowers_to_jump";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_op(kOpSkip, /*skip_count=*/2),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 5)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0)) return;
  if (!expect_op_field(name, &p, 4, "c", p.ops[4].c, 0)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5C-2 — the DOUBLE family.                                     */
/* ------------------------------------------------------------------ */

/* T50: full double lowering battery. DOUBLE and FLOAT columns both
 * enter the f64 track (FLOAT promotes in the helper); all four
 * arithmetic ops lower with the shared overflow target; the three
 * accumulators lower with c = agg_index; SUM is checked, MIN/MAX are
 * not. */
static void test_double_family_lowering_accept(void) {
  const char *name = "T50 double_family_lowering_accept";
  uint32_t prog[9] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_FLOAT,  /*reg=*/1, /*col=*/1),
    enc_2reg(kOpPlusDouble,  0, 1),
    enc_2reg(kOpMulDouble,   0, 0),
    enc_2reg(kOpMinusDouble, 0, 1),
    enc_2reg(kOpDivDouble,   0, 1),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMinDouble, /*reg=*/1, /*agg=*/1),
    enc_agg(kOpMaxDouble, /*reg=*/1, /*agg=*/2),
  };
  Program p;
  /* ops: [0][1]LOAD_COL_NDB_F64 [2]ADD [3]MUL [4]MINUS [5]DIV
   *      [6]SUM_F64 [7]MIN_F64 [8]MAX_F64 [9]tail EXIT
   *      [10]OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 9, &p, /*expected_n_ops=*/11)) return;
  /* Phase 5D-2: load [1] (r1) converts — its chain runs through every
   * arithmetic op to MAX at [8], so its null branch targets 9. Load
   * [0] (r0) DEGRADES by design: its range ends at the SUM ([6]) with
   * the untainted r1 load inside it, and r1 is read after the range
   * ([7]/[8]) — a NULL in r0's column keeps the per-row fallback. */
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_F64)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_F64_NB)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 9)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_ADD_F64))
    return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MUL_F64))
    return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_MINUS_F64))
    return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind, OP_DIV_F64))
    return;
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind, OP_SUM_F64))
    return;
  if (!expect_op_field(name, &p, 7, "kind", p.ops[7].kind, OP_MIN_F64))
    return;
  if (!expect_op_field(name, &p, 8, "kind", p.ops[8].kind, OP_MAX_F64))
    return;
  /* Checked ops all point at the tail OVERFLOW_EXIT (pc 10). */
  for (uint16_t pc = 2; pc <= 6; pc++) {
    if (!expect_op_field(name, &p, pc, "d", p.ops[pc].d, 10)) return;
  }
  /* MIN/MAX are unchecked. */
  if (!expect_op_field(name, &p, 7, "d", p.ops[7].d, 0)) return;
  if (!expect_op_field(name, &p, 8, "d", p.ops[8].d, 0)) return;
  /* Accumulator operand shape: a = c = agg_index, b = src reg. */
  if (!expect_op_field(name, &p, 6, "a", p.ops[6].a, 0)) return;
  if (!expect_op_field(name, &p, 6, "b", p.ops[6].b, 0)) return;
  if (!expect_op_field(name, &p, 6, "c", p.ops[6].c, 0)) return;
  if (!expect_op_field(name, &p, 7, "a", p.ops[7].a, 1)) return;
  if (!expect_op_field(name, &p, 7, "b", p.ops[7].b, 1)) return;
  if (!expect_op_field(name, &p, 8, "a", p.ops[8].a, 2)) return;
  mark_pass(name);
}

/* T50b: generic kOpDiv over two PROVEN-f64 registers lowers to
 * OP_DIV_F64 (the kernel's runtime conversion is a no-op when both
 * operands are already double). */
static void test_generic_div_f64_lowering_accept(void) {
  const char *name = "T50b generic_div_f64_lowering_accept";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpDiv, 0, 1),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0][1]LOAD_COL_NDB_F64 [2]DIV_F64 [3]SUM_F64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_DIV_F64))
    return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 5)) return;
  mark_pass(name);
}

/* T51: the 5C-1 tracker's rejects, now constructible with f64
 * producers in the opcode set. */
static void test_type_mismatch_f64_into_i64_sum(void) {
  /* SUM_BIGINT over an f64 register — optimizer-bug fence. */
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T51a type_mismatch_f64_into_sum_bigint", prog, 2,
                  JIT_BRIDGE_TYPE_MISMATCH, 1, kOpSumBigint);
}

static void test_type_mismatch_i64_into_f64_sum(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T51b type_mismatch_i64_into_sum_double", prog, 2,
                  JIT_BRIDGE_TYPE_MISMATCH, 1, kOpSumDouble);
}

static void test_type_mismatch_f64_into_i64_arith(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_load_col(NDB_TYPE_DOUBLE, 1, 1),
    enc_2reg(kOpPlusBigint, 0, 1),
  };
  assert_rejected("T51c type_mismatch_f64_into_plus_bigint", prog, 3,
                  JIT_BRIDGE_TYPE_MISMATCH, 2, kOpPlusBigint);
}

static void test_type_mismatch_i64_into_f64_arith(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 0),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpPlusDouble, 0, 1),
  };
  assert_rejected("T51d type_mismatch_i64_into_plus_double", prog, 3,
                  JIT_BRIDGE_TYPE_MISMATCH, 2, kOpPlusDouble);
}

/* T51e: kOpMov is type-preserving — a moved f64 register still feeds
 * kOpSumDouble. */
static void test_mov_preserves_f64_accept(void) {
  const char *name = "T51e mov_preserves_f64_accept";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 0),
    enc_2reg(kOpMov, /*dst=*/1, /*src=*/0),
    enc_agg(kOpSumDouble, /*reg=*/1, /*agg=*/0),
  };
  Program p;
  /* [0]LOAD_COL_NDB_F64 [1]MOV [2]SUM_F64 [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_SUM_F64))
    return;
  mark_pass(name);
}

/* T51g: the AVG(double_col) decomposition — kOpSumDouble + kOpCount
 * over the SAME f64 register — must accept. COUNT never reads the
 * register's bits (acc += 1), so its operand type is irrelevant; a
 * type check there would knock out every double AVG. */
static void test_avg_double_shape_accept(void) {
  const char *name = "T51g avg_double_shape_accept";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 0),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
    enc_count(/*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD_COL_NDB_F64 [1]SUM_F64 [2]COUNT [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_COUNT_BIGINT)) return;
  mark_pass(name);
}

/* T51f: an f64 consumer over an UNKNOWN register rejects.
 * (Pre-ronsql_jit-slice-2 this test used an empty embedded block to
 * invalidate a loaded register; the register-file split removed that
 * invalidation — see T51g.)  kOpSetRegNull writes the register without
 * giving the tracker a type; a register nothing writes rejects as
 * reg_not_loaded (K-1, T85a). */
static void test_embedded_invalidates_f64_reject(void) {
  uint32_t prog[2] = {
    enc_op(kOpSetRegNull, 0u << 16),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T51f sum_double_unknown_reject", prog, 2,
                  JIT_BRIDGE_TYPE_MISMATCH, 1, kOpSumDouble);
}

/* T51g: ronsql_jit slice 2 item 2 — outer register tracking SURVIVES
 * an embedded block. The register files are split (embedded regs
 * rename to slots 8-15), so embedded code cannot overwrite an outer
 * register and there is nothing to invalidate. GREATEST/LEAST's
 * outer trailer (Mov/SetRegNull/Sum after the embedded compare)
 * depends on this. The pre-slice-2 T51f program, with one output
 * block as the embedded block, accepted. */
static void test_tracking_survives_embedded_block(void) {
  const char *name = "T51g tracking_survives_embedded_block";
  uint32_t prog[6] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* f64 load + the block's LC16 + JUMP + SUM_F64 + agg tail(2).  The
   * block is one output block (an empty one fails every row, T13).
   * The load stays plain: its null edge would skip the block's ops. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_F64)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_JUMP)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 3)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5C-3 — unsigned BIGINT.                                       */
/* ------------------------------------------------------------------ */

/* T52: u64 lowering battery. A declared-BIGUNSIGNED load enters the
 * u64 track; the optimizer's kOpSumBigint / kOpMin/MaxBigint (the
 * BIGINT track covers unsigned — the kernels dispatch on the
 * register's is_unsigned at runtime) lower to the UNSIGNED variants. */
static void test_u64_lowering_accept(void) {
  const char *name = "T52 u64_lowering_accept";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_agg(kOpMinBigint, /*reg=*/0, /*agg=*/1),
    enc_agg(kOpMaxBigint, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]LOAD_COL_NDB_U64 [1]SUM_U64_CHECKED [2]MIN_U64 [3]MAX_U64
   * [4]tail EXIT [5]OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  /* Phase 5D-2: the u64 load converts to its null-branching form. */
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 4)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 1, "d", p.ops[1].d, 5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MIN_U64))
    return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 0)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MAX_U64))
    return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 1)) return;
  if (!expect_op_field(name, &p, 3, "a", p.ops[3].a, 2)) return;
  mark_pass(name);
}

/* T52b: a BIGUNSIGNED constant is admitted (bits ride the imm64 path)
 * and tracks u64 — feeding kOpMinBigint lowers unsigned. Value
 * 2^63 + 5: as a signed imm it is negative; the tracker, not the
 * value, decides the variant. */
static void test_u64_const_accept(void) {
  const char *name = "T52b u64_const_accept";
  uint32_t prog[4] = {
    enc_load_const(NDB_TYPE_BIGUNSIGNED, 0),
    0x00000005u, 0x80000000u,   /* 0x8000000000000005, low word first */
    enc_agg(kOpMinBigint, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LOAD_CONST_INT [1]MIN_U64 [2]tail EXIT. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/3)) return;
  if (p.ops[0].imm != (int64_t)0x8000000000000005LL) {
    mark_fail(name, "decoded imm=0x%" PRIx64 ", want 0x8000000000000005",
              (uint64_t)p.ops[0].imm);
    return;
  }
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_MIN_U64))
    return;
  mark_pass(name);
}

/* T53a: u64 into signed checked arithmetic rejects — unsigned
 * arithmetic has no JIT lowering yet (SUM(u_col + 1) falls back
 * whole). */
static void test_u64_into_arith_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 0, 0),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpPlusBigint, 1, 0),
  };
  assert_rejected("T53a u64_into_arith_reject", prog, 3,
                  JIT_BRIDGE_TYPE_MISMATCH, 2, kOpPlusBigint);
}

/* T53b: mixed accumulator families reject — two Sum ops targeting
 * the SAME agg slot from signed and unsigned arms would leave the
 * per-row value_unsigned mask reflecting whichever arm ran last. */
static void test_u64_mixed_acc_family_reject(void) {
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 1, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_sum(/*reg=*/1, /*agg=*/0),
  };
  assert_rejected("T53b u64_mixed_acc_family_reject", prog, 4,
                  JIT_BRIDGE_TYPE_MISMATCH, 3, kOpSumBigint);
}

/* T53c: COUNT over a u64 register accepts — COUNT never reads the
 * register's bits (same rationale as the f64 T51g case). */
static void test_u64_count_accept(void) {
  const char *name = "T53c u64_count_accept";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 0, 0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_count(/*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD_COL_NDB_U64 [1]SUM_U64_CHECKED [2]COUNT [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_COUNT_BIGINT)) return;
  mark_pass(name);
}

/* T53d: kOpMov preserves the u64 track. */
static void test_mov_preserves_u64_accept(void) {
  const char *name = "T53d mov_preserves_u64_accept";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 0, 0),
    enc_2reg(kOpMov, /*dst=*/1, /*src=*/0),
    enc_agg(kOpMaxBigint, /*reg=*/1, /*agg=*/0),
  };
  Program p;
  /* [0]LOAD_COL_NDB_U64 [1]MOV [2]MAX_U64 [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MAX_U64))
    return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5D-1 — null-branching load conversion.                        */
/* ------------------------------------------------------------------ */

/* T55a: expression chain — SUM(a + c). BOTH loads convert; both null
 * branches target past the SUM (either operand NULL means the row
 * contributes nothing — the interpreter's null propagation + kernel
 * skip). The second load sits inside the first's skip range as an
 * already-converted NB whose own target stays within bounds. */
static void test_nb_expression_chain(void) {
  const char *name = "T55a nb_expression_chain";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpPlusBigint, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]NB [1]NB [2]ADD_CHECKED [3]SUM_CHECKED [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 4)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 1)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 4)) return;
  mark_pass(name);
}

/* T55b: per-load degradation — an INDEPENDENT accumulator inside the
 * skip range (interleaved chains) must not be skipped, so that load
 * keeps the row-fallback form; the well-formed chain still converts. */
static void test_nb_interleaved_degradation(void) {
  const char *name = "T55b nb_interleaved_degradation";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/0),
    enc_sum(/*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD (degraded: r1's SUM sits untainted inside r0's range)
   * [1]NB(c=3) [2]SUM [3]SUM [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 0)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 3)) return;
  mark_pass(name);
}

/* T55c: a branch (outer kOpSkip's OP_JUMP) inside the skip range
 * degrades the load — control flow inside a skipped region is not
 * analyzed. */
static void test_nb_branch_in_range_degradation(void) {
  const char *name = "T55c nb_branch_in_range_degradation";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_op(kOpSkip, /*skip_count=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LOAD (degraded) [1]JUMP(c=2) [2]SUM [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_JUMP)) return;
  mark_pass(name);
}

/* T55d: COUNT joins the skip range — the interpreter's Count kernel
 * skips null registers, so COUNT(nullable_col) must skip too. */
static void test_nb_count_in_range(void) {
  const char *name = "T55d nb_count_in_range";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]NB(c=2) [1]COUNT [2]EXIT — COUNT is unchecked, no OVF tail. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_COUNT_BIGINT)) return;
  mark_pass(name);
}

/* T55e: two independent chains on the SAME register — each load's
 * range ends where the register is re-loaded; both convert. */
static void test_nb_reload_same_register(void) {
  const char *name = "T55e nb_reload_same_register";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/1),
    enc_sum(/*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]NB(c=2) [1]SUM [2]NB(c=4) [3]SUM [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  mark_pass(name);
}

/* T56a: f64 null-branching load — simple chain converts. */
static void test_nb_f64_simple(void) {
  const char *name = "T56a nb_f64_simple";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/3),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]F64_NB(c=2) [1]SUM_F64 [2]EXIT [3]OVF. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_F64_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  mark_pass(name);
}

/* T56b: u64 null-branching load — simple chain converts. */
static void test_nb_u64_simple(void) {
  const char *name = "T56b nb_u64_simple";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/5),
    enc_agg(kOpMinBigint, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]U64_NB(c=2) [1]MIN_U64 [2]EXIT. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 5)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5C-4 — unsigned checked arithmetic.                           */
/* ------------------------------------------------------------------ */

/* T57a: the census shape — SUM(u + 1). The BIGINT constant 1 is a
 * NON-NEGATIVE constant (NNC), u64-compatible, so the addition lowers
 * UNSIGNED and the result register carries u64 into an unsigned SUM. */
static void test_u64_arith_mixed_const(void) {
  const char *name = "T57a u64_arith_mixed_const";
  uint32_t prog[6];
  prog[0] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 1u;          /* value 1, low word */
  prog[3] = 0u;          /* high word */
  prog[4] = enc_2reg(kOpPlusBigint, 0, 1);
  prog[5] = enc_sum(/*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]U64_NB(c=4) [1]CONST [2]ADD_U64 [3]SUM_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 5)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T57b: const-first form (1 + u) — the NNC destination becomes u64. */
static void test_u64_arith_const_first(void) {
  const char *name = "T57b u64_arith_const_first";
  uint32_t prog[6];
  prog[0] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  prog[1] = 2u;
  prog[2] = 0u;
  prog[3] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/1, /*col=*/0);
  prog[4] = enc_2reg(kOpPlusBigint, 0, 1);
  prog[5] = enc_sum(/*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]CONST [1]U64_NB(c=4) [2]ADD_U64 [3]SUM_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T57c: a NEGATIVE constant mixed with u64 keeps the fallback — the
 * kernel's sign-dependent mixed logic has no lowering. */
static void test_u64_arith_negative_const_reject(void) {
  uint32_t prog[5];
  prog[0] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  prog[1] = (uint32_t)(int32_t)-5;   /* low word of -5 */
  prog[2] = 0xFFFFFFFFu;             /* high word (sign extension) */
  prog[3] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/1, /*col=*/0);
  prog[4] = enc_2reg(kOpPlusBigint, 1, 0);
  assert_rejected("T57c u64_arith_negative_const_reject", prog, 5,
                  JIT_BRIDGE_TYPE_MISMATCH, 4, kOpPlusBigint);
}

/* T57d: NNC-only arithmetic stays SIGNED (no u64 operand). */
static void test_nnc_arith_stays_signed(void) {
  const char *name = "T57d nnc_arith_stays_signed";
  uint32_t prog[8];
  prog[0] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  prog[1] = 7u;
  prog[2] = 0u;
  prog[3] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[4] = 8u;
  prog[5] = 0u;
  prog[6] = enc_2reg(kOpPlusBigint, 0, 1);
  prog[7] = enc_sum(/*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]CONST [1]CONST [2]ADD_INT_CHECKED [3]SUM_BIGINT_CHECKED
   * [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 8, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5G — DECIMAL loads + generic-aggregate lowering.              */
/* ------------------------------------------------------------------ */

/* Two-word DECIMAL load: word0 like enc_load_col, word1 =
 * precision << 16 | scale. */
static uint32_t enc_dec_info(uint32_t precision, uint32_t scale) {
  return (precision << 16) | scale;
}

/* T58a: DECIMAL(9,0) — scale 0 lands in the BIGINT track; the GENERIC
 * kOpSum lowers via the tracker to the signed checked sum. */
static void test_dec_scale0_sum(void) {
  const char *name = "T58a dec_scale0_sum";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
    enc_dec_info(9, 0),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LCD [1]SUM_BIGINT_CHECKED [2]EXIT [3]OVF. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_DEC)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, (9u << 8))) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 1, "d", p.ops[1].d, 3)) return;
  mark_pass(name);
}

/* T58b: DECIMAL(9,2) — scale > 0 lands in the DOUBLE track; generic
 * Sum/Min/Max lower to the f64 accumulators. */
static void test_dec_scale2_aggregates(void) {
  const char *name = "T58b dec_scale2_aggregates";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
    enc_dec_info(9, 2),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/1),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]LCD [1]SUM_F64 [2]MIN_F64 [3]MAX_F64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       (9u << 8) | 2u)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_SUM_F64))
    return;
  if (!expect_op_field(name, &p, 1, "d", p.ops[1].d, 5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MIN_F64))
    return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MAX_F64))
    return;
  mark_pass(name);
}

/* T58c: DECIMALUNSIGNED(20,0) — scale 0 unsigned lands in the u64
 * track; generic Sum lowers to the carry-checked u64 sum, and the
 * pinfo word carries the signedness bit. */
static void test_dec_unsigned_scale0_sum(void) {
  const char *name = "T58c dec_unsigned_scale0_sum";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DECIMALUNSIGNED, /*reg=*/0, /*col=*/2),
    enc_dec_info(20, 0),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       0x8000u | (20u << 8))) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T58d: DECIMAL load truncated (missing the decimal_info word). */
static void test_dec_truncated_reject(void) {
  uint32_t prog[1] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
  };
  assert_rejected("T58d dec_truncated_reject", prog, 1,
                  JIT_BRIDGE_MALFORMED, 0, kOpLoadCol);
}

/* T58e: generic Sum over an UNPROVEN register keeps the fallback.
 * kOpSetRegNull writes the register without giving the tracker a
 * type. */
static void test_generic_sum_unknown_reject(void) {
  uint32_t prog[2] = {
    enc_op(kOpSetRegNull, 0u << 16),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T58e generic_sum_unknown_reject", prog, 2,
                  JIT_BRIDGE_UNSUPPORTED_OP, 1, kOpSum);
}

/* T58f: nonsense precision/scale rejects (scale > precision). */
static void test_dec_bad_info_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
    enc_dec_info(5, 9),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T58f dec_bad_info_reject", prog, 3,
                  JIT_BRIDGE_MALFORMED, 0, kOpLoadCol);
}

/* ------------------------------------------------------------------ */
/* Phase 5F-1 — fused string MIN/MAX.                                  */
/* ------------------------------------------------------------------ */

/* T59a: single string MIN fuses the load + kernel into one op. */
static void test_str_min_fusion(void) {
  const char *name = "T59a str_min_fusion";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]MINMAX_STR(b=3, c=agg0|min) [1]tail EXIT. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/2)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 0)) return;
  mark_pass(name);
}

/* T59b: MIN + MAX on the same string column, single load — two fused
 * ops, the MAX carrying the is_max bit. */
static void test_str_min_max_fusion(void) {
  const char *name = "T59b str_min_max_fusion";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_CHAR, /*reg=*/0, /*col=*/4),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]MINMAX_STR(min agg0) [1]MINMAX_STR(max agg1) [2]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 0)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 4)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0x101)) return;
  mark_pass(name);
}

/* T59c: mixed program — the string aggregate fuses, the integer part
 * lowers hot (NB load + checked sum). */
static void test_str_mixed_program(void) {
  const char *name = "T59c str_mixed_program";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_LONGVARCHAR, /*reg=*/1, /*col=*/5),
    enc_agg(kOpMin, /*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD_NB(c=2) [1]SUM_CHECKED [2]MINMAX_STR [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 5)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  mark_pass(name);
}

/* T59d: a string load whose consumer is NOT Min/Max/Count keeps the
 * whole-program fallback (the planner never emits string Sum through
 * this path). Count was the original consumer here until ronsql_jit
 * item 13 admitted it (presence-only load, pinned by T80a-c). Since
 * item 16 the load itself emits nothing (consumers may come later), so
 * the reject moves to the Sum: TYPE_MISMATCH on the BR_REG_STR
 * register at word 1. */
static void test_str_non_minmax_consumer_reject(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T59d str_non_minmax_consumer_reject", prog, 2,
                  JIT_BRIDGE_TYPE_MISMATCH, 1, kOpSumBigint);
}

/* T59e: a dangling string load (no consumer at all) is accepted since
 * item 16 — it emits nothing; the program is the tail EXIT alone. */
static void test_str_dangling_load_reject(void) {
  const char *name = "T59e str_dangling_load_emits_nothing";
  uint32_t prog[1] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
  };
  Program p;
  if (!expect_accepted(name, prog, 1, &p, /*expected_n_ops=*/1)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5D-3: READ_ATTR + BRANCH_REG_EQ_NULL fusion (nullable CASE   */
/* condition columns). The planner emits the guard directly after the */
/* READ_ATTR it protects; the pair fuses into one OP_LOAD_COL_NDB_NB  */
/* whose taken edge is the guard's edge, keeping NULL rows on the JIT.*/
/* ------------------------------------------------------------------ */
#define EMB_BRANCH_REG_EQ_NULL   10
static uint32_t enc_emb_branch_reg_eq_null(uint32_t reg, uint32_t offset) {
  return EMB_BRANCH_REG_EQ_NULL | ((reg & 0x7u) << 6) |
         ((offset & 0x7FFFu) << 16);
}

/* T60a: single guarded condition, guard targets the refuse word
 * (condition failed). Planner shape for one nullable integer WHEN.
 *   emb(8): 0 READ_ATTR attr7 -> r0
 *           1 BRANCH_REG_EQ_NULL r0, +3   (-> 4 EXIT_REFUSE)
 *           2 LOAD_CONST16 r1, 115
 *           3 BRANCH_GT_REG_REG r0, r1, +2  (-> 5 accept)
 *           4 EXIT_REFUSE 626
 *           5 LOAD_CONST16 r2, 0
 *           6 WRITE_INTERPRETER_OUTPUT r2, 0
 *           7 EXIT_OK
 *   outer: kOpLoadCol(r0, c0), kOpSum(r0, agg0)
 * Expected ops (10): [0]LOAD_COL_NDB_NB(a=0,b=7,c=3 — the fused pair)
 *   [1]LC16 [2]BRANCH_GT(c=4) [3]EXIT(refuse) [4]LC16 [5]JUMP(c=6)
 *   [6]outer NB load [7]SUM_CHECKED [8]tail EXIT [9]OVERFLOW_EXIT. */
static void test_nb_case_guard_fusion(void) {
  const char *name = "T60a nb_case_guard_fusion";
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_read_attr(/*attr_id=*/7, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/3),
    enc_emb_load_const16(/*reg=*/1, /*val=*/115),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/10)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  /* Embedded dst register renamed to slot 8 (ronsql_jit slice 2). */
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 8)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 7)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_GT_INT_INT)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 5, "c", p.ops[5].c, 6)) return;
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 7, "kind", p.ops[7].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T60b: guard target INSIDE an accept output block (the simple-CASE
 * "NULL search value -> ELSE block" shape). The null path walks
 * LC16(r2) + WRITE(r2) + EXIT_OK without touching r0 — safe. */
static void test_nb_case_guard_into_output_block(void) {
  const char *name = "T60b nb_case_guard_into_output_block";
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_read_attr(/*attr_id=*/3, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/4),  /* -> 5 */
    enc_emb_load_const16(/*reg=*/1, /*val=*/10),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/10)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3)) return;
  /* Both the guard (emb pc 5) and the compare (emb pc 3 -> +2 = 5)
   * resolve to the accept block's LC16 at op 4. */
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 4)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  mark_pass(name);
}

/* T60c (flipped in ronsql_jit slice 2 item 2): a guard NOT
 * immediately after a READ_ATTR now FOLDS to nothing instead of
 * rejecting — on any row the JIT completes no register holds
 * SQL-NULL (loads take the per-row fallback on NULL, constants are
 * non-null), so EQ_NULL is never taken on a completing row. */
static void test_nb_case_guard_no_read_attr_fold(void) {
  const char *name = "T60c nb_case_guard_no_read_attr_fold";
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_load_const16(/*reg=*/0, /*val=*/5),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 8)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T60d (flipped): guard on a DIFFERENT register than the READ_ATTR —
 * no fusion, so it FOLDS; the load stays the PLAIN form (per-row
 * fallback on NULL preserves the completing-row invariant).  The
 * guarded register is a constant: a register no path wrote rejects
 * (RONDB-1124, T86f). */
static void test_nb_case_guard_reg_mismatch_fold(void) {
  const char *name = "T60d nb_case_guard_reg_mismatch_fold";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  /* [0]LC16 [1]LOAD_COL_NDB [2]EXIT(refuse) [3]tail EXIT. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 8)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T60e: the null path READS the register before overwriting it — the
 * fused load would compare an UNDEFINED value where the interpreter
 * holds a null tag (ZREGISTER_INIT_ERROR). emb_null_path_reg_safe
 * must veto the fusion -> reject. Guard target +1 = the fall-through
 * continuation, whose BRANCH_EQ reads r0. */
static void test_nb_case_guard_null_path_reads_fold(void) {
  /* (flipped in ronsql_jit slice 2 item 2) The unsafe-null-path veto
   * now blocks only the NB FUSION; the guard FOLDS and the load stays
   * PLAIN — NULL rows take the per-row fallback before any compare
   * could see an undefined value. */
  const char *name = "T60e nb_case_guard_null_path_reads_fold";
  uint32_t prog[6] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/5),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/1),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_EQ_INT_INT)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 8)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 9)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 3)) return;
  mark_pass(name);
}

/* T60f: TWO guarded conditions — the planner's multi-WHEN shape. The
 * first guard targets the SECOND condition, whose READ_ATTR overwrites
 * r0 (the scanner's overwrite rule); the second guard targets the
 * refuse word (terminal rule).
 *   emb(12): 0 READ_ATTR attr7 r0    1 GUARD r0 +3 (->4)
 *            2 LC16 r1 115           3 BR_GT r0,r1 +6 (->9)
 *            4 READ_ATTR attr9 r0    5 GUARD r0 +3 (->8)
 *            6 LC16 r1 42            7 BR_EQ r0,r1 +2 (->9)
 *            8 EXIT_REFUSE           9 LC16 r2 0
 *           10 WRITE r2 0           11 EXIT_OK
 * Expected ops (13): [0]NB(b=7,c=3) [1]LC16 [2]BR_GT(c=7)
 *   [3]NB(b=9,c=6) [4]LC16 [5]BR_EQ(c=7) [6]EXIT [7]LC16 [8]JUMP(c=9)
 *   [9]outer NB [10]SUM_CHECKED [11]tail EXIT [12]OVERFLOW_EXIT. */
static void test_nb_case_guard_two_conditions(void) {
  const char *name = "T60f nb_case_guard_two_conditions";
  uint32_t prog[15] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/12),
    enc_emb_read_attr(/*attr_id=*/7, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/3),
    enc_emb_load_const16(/*reg=*/1, /*val=*/115),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/6),
    enc_emb_read_attr(/*attr_id=*/9, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/3),
    enc_emb_load_const16(/*reg=*/1, /*val=*/42),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 15, &p, /*expected_n_ops=*/13)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 7)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 7)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 3, "b", p.ops[3].b, 9)) return;
  if (!expect_op_field(name, &p, 3, "c", p.ops[3].c, 6)) return;
  if (!expect_op_field(name, &p, 5, "c", p.ops[5].c, 7)) return;
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 8, "kind", p.ops[8].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 8, "c", p.ops[8].c, 9)) return;
  if (!expect_op_field(name, &p, 9, "kind", p.ops[9].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Narrow-int admission (census probe int_sum). SIGNED widths         */
/* sign-extend into the i64 track, UNSIGNED widths zero-extend into   */
/* the u64 track — the interpreter's IsUnsigned(type) split, so the   */
/* kernels' accumulation signedness and is_unsigned result metadata   */
/* match exactly. The load helpers already decoded every width; the   */
/* bridge admission was the only gate.                                */
/* ------------------------------------------------------------------ */

/* T61a: INT column -> i64 track (signed checked SUM); the load
 * null-branch-converts like any i64 load. */
static void test_narrow_int_sum(void) {
  const char *name = "T61a narrow_int_sum";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_INT, /*reg=*/0, /*col=*/3),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]NB load [1]SUM_CHECKED [2]tail EXIT [3]OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T61b: SMALLUNSIGNED -> u64 track: generic Sum/Min/Max lower to the
 * unsigned accumulators and the load converts to the u64 NB form. */
static void test_narrow_unsigned_aggregates(void) {
  const char *name = "T61b narrow_unsigned_aggregates";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_SMALLUNSIGNED, /*reg=*/0, /*col=*/4),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/1),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]U64_NB [1]SUM_U64 [2]MIN_U64 [3]MAX_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 4)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 4)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MIN_U64))
    return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MAX_U64))
    return;
  mark_pass(name);
}

/* T61c: TINYINT MIN/MAX -> signed compares (a negative TINYINT must
 * order below 0 — the u64 track would misorder it). */
static void test_narrow_signed_min_max(void) {
  const char *name = "T61c narrow_signed_min_max";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_TINYINT, /*reg=*/0, /*col=*/1),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]NB load [1]MIN_BIGINT [2]MAX_BIGINT [3]tail EXIT — no checked
   * arithmetic, so no OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_MIN_BIGINT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MAX_BIGINT)) return;
  mark_pass(name);
}

/* T61d: narrow-unsigned + narrow-signed VARIABLE arithmetic keeps the
 * whole-program fallback — same mixed-track rule as the BIGUNSIGNED
 * family (the interpreter's mixed kernels are not lowered). */
static void test_narrow_mixed_arith_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_MEDIUMUNSIGNED, 0, 2),
    enc_load_col(NDB_TYPE_INT, 1, 3),
    enc_2reg(kOpPlusBigint, 1, 0),
  };
  assert_rejected("T61d narrow_mixed_arith_reject", prog, 3,
                  JIT_BRIDGE_TYPE_MISMATCH, 2, kOpPlusBigint);
}

/* T61e: narrow-signed arithmetic chain -> checked signed adds, exactly
 * like BIGINT (both operands sign-extended i64). */
static void test_narrow_signed_arith(void) {
  const char *name = "T61e narrow_signed_arith";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_SMALLINT, /*reg=*/0, /*col=*/1),
    enc_load_col(NDB_TYPE_INT, /*reg=*/1, /*col=*/2),
    enc_2reg(kOpPlusBigint, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* Both loads DEGRADE to the row-fallback form? No: load r0's skip
   * range ends at the SUM while load r1 sits inside it and r1 is dead
   * after the ADD — per-load conversion applies as in T50:
   * [0]NB(r0) degrades or converts per the 5D-1 rules. Assert only
   * the kinds that matter: the ADD is checked-signed and the SUM is
   * checked-signed. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T61f: narrow-unsigned + non-negative BIGINT constant -> u64 checked
 * arithmetic (the census unsigned_arith shape at narrow width). */
static void test_narrow_unsigned_const_arith(void) {
  const char *name = "T61f narrow_unsigned_const_arith";
  uint32_t prog[6];
  prog[0] = enc_load_col(NDB_TYPE_UNSIGNED, /*reg=*/0, /*col=*/0);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 1u;          /* value 1, low word */
  prog[3] = 0u;          /* high word */
  prog[4] = enc_2reg(kOpPlusBigint, 0, 1);
  prog[5] = enc_sum(/*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]U64_NB(c=4) [1]CONST [2]ADD_U64 [3]SUM_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5E-1: GENERIC arithmetic (RonSQL's NdbAggregator::Add/Minus/ */
/* Mul emit untyped kOpPlus/kOpMinus/kOpMul). Lowered by the          */
/* tracker's proof: both-f64 -> F64 stencils; integer tracks -> the   */
/* 5C-4 classifier; UNKNOWN / STR / mixed int-double / u64-with-      */
/* signed-variable -> UNSUPPORTED (missing conversion, not a type     */
/* bug — the kernel handles those shapes, the lowering doesn't).      */
/* ------------------------------------------------------------------ */

/* T62a: generic +,-,* over two BIGINT loads -> checked signed. */
static void test_generic_arith_i64(void) {
  const char *name = "T62a generic_arith_i64";
  uint32_t prog[6] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpPlus, 0, 1),
    enc_2reg(kOpMinus, 0, 1),
    enc_2reg(kOpMul, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]load r0 [1]load r1 [2]ADD [3]MINUS [4]MUL [5]SUM [6]EXIT
   * [7]OVERFLOW_EXIT (loads convert/degrade per the 5D-1 rules). */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_MINUS_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_MUL_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T62b: generic +,* and generic '/' over two DOUBLE loads -> the F64
 * stencils (kOpDiv-all-double was already lowered; the +,* forms are
 * new). Generic Sum over the f64 result -> SUM_F64. */
static void test_generic_arith_f64(void) {
  const char *name = "T62b generic_arith_f64";
  uint32_t prog[6] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/2),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/3),
    enc_2reg(kOpPlus, 0, 1),
    enc_2reg(kOpMul, 0, 1),
    enc_2reg(kOpDiv, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_F64)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_MUL_F64)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_DIV_F64)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T62c: generic + over u64 column and non-negative constant -> u64
 * checked (the 5C-4 NNC rule through the generic opcode). */
static void test_generic_arith_u64_const(void) {
  const char *name = "T62c generic_arith_u64_const";
  uint32_t prog[6];
  prog[0] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 5u;
  prog[3] = 0u;
  prog[4] = enc_2reg(kOpPlus, 0, 1);
  prog[5] = enc_sum(/*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]U64_NB [1]CONST [2]ADD_U64 [3]SUM_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T62d: generic + over mixed int/double operands — REJECTED until
 * Phase 5I, now the conversion cold call (T66a-c carry the detailed
 * packed-operand assertions; this pins the former reject boundary). */
static void test_generic_arith_mixed(void) {
  const char *name = "T62d generic_arith_mixed";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 0),
    enc_load_col(NDB_TYPE_DOUBLE, 1, 2),
    enc_2reg(kOpPlus, 0, 1),
  };
  Program p;
  /* [0]load [1]load [2]ARITH_CONV [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ARITH_CONV_F64)) return;
  mark_pass(name);
}

/* T62e: generic + over u64 and a signed VARIABLE -> UNSUPPORTED
 * (same mixed-track rule as the typed family, softer reason). */
static void test_generic_arith_u64_signed_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 0, 0),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpPlus, 0, 1),
  };
  assert_rejected("T62e generic_arith_u64_signed_reject", prog, 3,
                  JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpPlus);
}

/* T62f: generic + over UNKNOWN registers -> UNSUPPORTED. An untyped
 * op over an unproven register could be int or double — the typed
 * families tolerate UNKNOWN because their opcode IS the type proof;
 * the generic ones cannot. (Formerly the UNKNOWN state came from an
 * empty embedded block; tracking now survives blocks — T51g.)
 * kOpSetRegNull writes the registers without giving the tracker a
 * type; registers nothing writes reject as reg_not_loaded (K-1). */
static void test_generic_arith_unknown_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpSetRegNull, 0u << 16),
    enc_op(kOpSetRegNull, 1u << 16),
    enc_2reg(kOpPlus, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T62f generic_arith_unknown_reject", prog, 4,
                  JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpPlus);
}

/* T62g: THE LIVE PATH for the generic case — DECIMAL operands. The
 * data node's OptimizeProgramBuffer rewrites generic arith to the
 * typed kOp*Bigint/kOp*Double forms BEFORE compilation whenever both
 * operand types are statically known — but it types DECIMAL loads as
 * UNDEFINED, so decimal arithmetic reaches the bridge GENERIC. The
 * bridge's 5G decimal loads know better (I64/U64/F64 by scale), so
 * the generic case lowers what the optimizer could not type:
 * scale>0 pair -> F64 arith; scale-0 pair -> checked signed arith. */
static void test_generic_arith_decimal(void) {
  const char *name = "T62g generic_arith_decimal";
  uint32_t prog[7] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
    enc_dec_info(9, 2),
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/1, /*col=*/3),
    enc_dec_info(9, 2),
    enc_2reg(kOpMul, 0, 1),
    enc_2reg(kOpPlus, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LCD [1]LCD [2]MUL_F64 [3]ADD_F64 [4]SUM_F64 [5]EXIT [6]OVF. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MUL_F64)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_ADD_F64)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T62h: scale-0 DECIMAL pair -> the generic op lands in the checked
 * signed integer track. */
static void test_generic_arith_decimal_scale0(void) {
  const char *name = "T62h generic_arith_decimal_scale0";
  uint32_t prog[6] = {
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/0, /*col=*/2),
    enc_dec_info(9, 0),
    enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/1, /*col=*/3),
    enc_dec_info(9, 0),
    enc_2reg(kOpPlus, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LCD [1]LCD [2]ADD_CHECKED [3]SUM_CHECKED [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ADD_INT_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5E-2: integer DIV / MOD. kOpDivIntBigint is the optimizer's  */
/* typed rewrite of kOpDivInt; kOpMod is never rewritten. Signed DIV  */
/* carries the INT64_MIN/-1 overflow target in d; MOD and the u64     */
/* pair have none. Divisor 0 is a runtime per-row fallback inside the */
/* stencils — invisible to admission.                                 */
/* ------------------------------------------------------------------ */

/* T63a: signed DIV -> OP_DIV_INT_CHECKED with the d-target fixup. */
static void test_div_int_signed(void) {
  const char *name = "T63a div_int_signed";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpDivInt, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]load [1]load [2]DIV_INT_CHECKED [3]SUM_CHECKED [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 5)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T63b: the typed kOpDivIntBigint lowers identically. */
static void test_div_int_bigint_typed(void) {
  const char *name = "T63b div_int_bigint_typed";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpDivIntBigint, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_INT_CHECKED)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 5)) return;
  mark_pass(name);
}

/* T63c: signed MOD -> OP_MOD_INT, no overflow target. */
static void test_mod_int_signed(void) {
  const char *name = "T63c mod_int_signed";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpMod, 0, 1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MOD_INT)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 0)) return;
  mark_pass(name);
}

/* T63d: u64 dividend, NNC divisor -> OP_DIV_U64 (no overflow) and
 * OP_MOD_U64; the u64 result feeds SUM_U64. */
static void test_div_mod_u64(void) {
  const char *name = "T63d div_mod_u64";
  uint32_t prog[6];
  prog[0] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 7u;
  prog[3] = 0u;
  prog[4] = enc_2reg(kOpDivInt, 0, 1);
  prog[5] = enc_agg(kOpSum, /*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]U64_NB [1]CONST [2]DIV_U64 [3]SUM_U64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_U64)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 0)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T63e: MOD's result signedness follows the DIVIDEND — an NNC
 * dividend with a u64 divisor computes on the unsigned stencil but
 * lands the result in the SIGNED track (kernel: a_unsigned only). */
static void test_mod_dividend_signedness(void) {
  const char *name = "T63e mod_dividend_signedness";
  uint32_t prog[6];
  prog[0] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  prog[1] = 100u;
  prog[2] = 0u;
  prog[3] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/1, /*col=*/1);
  prog[4] = enc_2reg(kOpMod, 0, 1);
  prog[5] = enc_agg(kOpSum, /*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]CONST [1]U64_NB [2]MOD_U64 [3]SUM_BIGINT_CHECKED [4]EXIT
   * [5]OVF — the SUM kind is the assertion: dividend-signed result. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MOD_U64)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T63f: MOD over two doubles — REJECTED until Phase 5L, now the
 * fmod selector of the conversion cold call (T69a-c carry the
 * detailed assertions; this pins the former reject boundary). */
static void test_div_mod_f64(void) {
  const char *name = "T63f div_mod_f64";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 2),
    enc_load_col(NDB_TYPE_DOUBLE, 1, 3),
    enc_2reg(kOpMod, 0, 1),
  };
  Program p;
  /* [0]load [1]load [2]DIVMOD_CONV(fmod) [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIVMOD_CONV)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (1u << 12) | (0x5u << 8) | (0 << 4) | 1)) return;
  mark_pass(name);
}

/* T63g: u64 mixed with a signed VARIABLE keeps the fallback. */
static void test_div_u64_signed_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, 0, 0),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpDivInt, 0, 1),
  };
  assert_rejected("T63g div_u64_signed_reject", prog, 3,
                  JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpDivInt);
}

/* ------------------------------------------------------------------ */
/* Phase 5E-3: GENERIC '/' with integer operand(s) — OP_DIV_CONV_F64  */
/* (cold call; ±2^53 conversion guards + divide, edges via per-row    */
/* fallback). Both-proven-F64 stays on the hot OP_DIV_F64.            */
/* packed(op->c) = (flags << 8) | (dst << 4) | src.                   */
/* ------------------------------------------------------------------ */

/* T64a: i64 / i64 -> conversion divide, result lands F64 (generic
 * Sum picks SUM_F64). */
static void test_div_conv_i64(void) {
  const char *name = "T64a div_conv_i64";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpDiv, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]load [1]load [2]DIV_CONV [3]SUM_F64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 1)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (0x0 << 8) | (0 << 4) | 1)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T64b: u64 / NNC -> flags mark the u64 dividend (bit1). */
static void test_div_conv_u64_const(void) {
  const char *name = "T64b div_conv_u64_const";
  uint32_t prog[5];
  prog[0] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 3u;
  prog[3] = 0u;
  prog[4] = enc_2reg(kOpDiv, 0, 1);
  Program p;
  /* [0]U64 load (stays row-fallback form: no consumer chain to skip
   * matters here) [1]CONST [2]DIV_CONV [3]EXIT. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (0x2 << 8) | (0 << 4) | 1)) return;
  mark_pass(name);
}

/* T64c: mixed f64 / i64 -> conversion divide with the f64 flag on
 * the dividend (previously UNSUPPORTED). */
static void test_div_conv_mixed(void) {
  const char *name = "T64c div_conv_mixed";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/2),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpDiv, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (0x1 << 8) | (0 << 4) | 1)) return;
  mark_pass(name);
}

/* T64d: an UNKNOWN operand still rejects. (Formerly
 * post-embedded-block invalidation; tracking now survives blocks —
 * T51g.)  kOpSetRegNull writes the registers without giving the
 * tracker a type; registers nothing writes reject as reg_not_loaded
 * (K-1). */
static void test_div_conv_unknown_reject(void) {
  uint32_t prog[3] = {
    enc_op(kOpSetRegNull, 0u << 16),
    enc_op(kOpSetRegNull, 1u << 16),
    enc_2reg(kOpDiv, 0, 1),
  };
  assert_rejected("T64d div_conv_unknown_reject", prog, 3,
                  JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpDiv);
}

/* T64e: both-F64 keeps the HOT OP_DIV_F64 (regression pin). */
static void test_div_conv_both_f64_hot(void) {
  const char *name = "T64e div_conv_both_f64_hot";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/2),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/3),
    enc_2reg(kOpDiv, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIV_F64)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5F-2: LINKED columns (join aggregation's parent-table / CTE  */
/* attributes) — bit 15 of the col field marks them; the bridge now   */
/* admits every type family with the flag, and the load helpers walk  */
/* the linked buffer at runtime.                                      */
/* ------------------------------------------------------------------ */

/* T65a: linked BIGINT load + Sum — the flagged col id rides the same
 * 16-bit operand into the (NB-converted) load. */
static void test_linked_i64_load(void) {
  const char *name = "T65a linked_i64_load";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0x8003),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0x8003)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T65b: linked DOUBLE, DECIMAL (2-word) and BIGUNSIGNED loads route
 * to their family stencils with the flag intact. */
static void test_linked_families(void) {
  const char *name = "T65b linked_families";
  uint32_t prog[7];
  prog[0] = enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0x8001);
  prog[1] = enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/1, /*col=*/0x8002);
  prog[2] = enc_dec_info(9, 2);
  prog[3] = enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/2, /*col=*/0x8004);
  prog[4] = enc_agg(kOpSum, /*reg=*/0, /*agg=*/0);
  prog[5] = enc_agg(kOpSum, /*reg=*/1, /*agg=*/1);
  prog[6] = enc_agg(kOpSum, /*reg=*/2, /*agg=*/2);
  Program p;
  /* [0]F64 load [1]LCD [2]U64 load [3]SUM_F64 [4]SUM_F64(dec s2)
   * [5]SUM_U64 [6]EXIT [7]OVF. The three consumer chains INTERLEAVE,
   * so each load's 5D-1 skip range contains another chain's live ops
   * — the loads correctly DEGRADE to their row-fallback forms (T50's
   * interleaved-degradation rule), whose operand layout carries the
   * flagged col in c. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_F64)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 0x8001)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_DEC)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0x8002)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_LOAD_COL_NDB_U64)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 0x8004)) return;
  mark_pass(name);
}

/* T65c: linked STRING MIN/MAX fuses with the flag in the fused op's
 * col operand — the helper routes to the linked facade at runtime. */
static void test_linked_string_fusion(void) {
  const char *name = "T65c linked_string_fusion";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/0x8002),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]MINMAX_STR(b=0x8002,c=0x000) [1]MINMAX_STR(c=0x101) [2]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0x8002)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 0x8002)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 0x101)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5I: MIXED int/double GENERIC plus/minus/mul: OP_ARITH_CONV_F64  */
/* (cold call; plain casts + op + isfinite, errors via per-row        */
/* fallback). packed(op->c) = (sel<<12)|(flags<<8)|(dst<<4)|src.      */
/* ------------------------------------------------------------------ */

/* T66a: i64 + f64 kOpPlus -> conversion arith; generic Sum lands
 * SUM_F64 (result register is F64). */
static void test_arith_conv_mixed_plus(void) {
  const char *name = "T66a arith_conv_mixed_plus";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/2),
    enc_2reg(kOpPlus, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]load [1]load [2]ARITH_CONV [3]SUM_F64 [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ARITH_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 1)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (0u << 12) | (0x4u << 8) | (0 << 4) | 1)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T66b: the TPC-H Q9 shape — NNC const MINUS a scaled-DECIMAL (F64)
 * register, then MUL by another decimal. Both mixed ops convert. */
static void test_arith_conv_q9_shape(void) {
  const char *name = "T66b arith_conv_q9_shape";
  uint32_t prog[9];
  prog[0] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0);
  prog[1] = 1u;
  prog[2] = 0u;
  prog[3] = enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/1, /*col=*/2);
  prog[4] = enc_dec_info(9, 2);
  prog[5] = enc_2reg(kOpMinus, 0, 1);   /* NNC - F64 -> mixed conv */
  prog[6] = enc_load_col(NDB_TYPE_DECIMAL, /*reg=*/2, /*col=*/3);
  prog[7] = enc_dec_info(9, 2);
  prog[8] = enc_2reg(kOpMul, 0, 2);     /* F64 * F64 -> HOT MUL_F64 */
  Program p;
  /* [0]CONST [1]LCD [2]ARITH_CONV(sub) [3]LCD [4]MUL_F64 [5]EXIT
   * [6]OVF. */
  if (!expect_accepted(name, prog, 9, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ARITH_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (1u << 12) | (0x4u << 8) | (0 << 4) | 1)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_MUL_F64)) return;
  mark_pass(name);
}

/* T66c: u64 * f64 kOpMul — the unsigned flag on the dividend side. */
static void test_arith_conv_u64_mul(void) {
  const char *name = "T66c arith_conv_u64_mul";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/2),
    enc_2reg(kOpMul, 0, 1),
  };
  Program p;
  /* [0]load [1]load [2]ARITH_CONV [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ARITH_CONV_F64)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (2u << 12) | (0x6u << 8) | (0 << 4) | 1)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* String CASE conditions on the AGGREGATION path: embedded           */
/* BRANCH_ATTR_OP_ARG is now admitted with its op->b as the ABSOLUTE  */
/* word offset (embedded base = header pos + 1), matching the         */
/* dispatch's ctx->prog_buf = program + agg_prog_start_pos.           */
/* ------------------------------------------------------------------ */

/* T67a: embedded string condition at program start — b = 0 + 1 + 0. */
static void test_agg_attr_op_arg_start(void) {
  const char *name = "T67a agg_attr_op_arg_start";
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (0u << 12) | (5u << 16)),  /* EQ -> +5 */
    (1u << 16) | 8u,           /* attrId 1, byte len 8 (2 data words) */
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]BRANCH_ATTR_OP_ARG(b=1,c=2) [1]EXIT(refuse) [2]LC16 [3]JUMP
   * [4..]outer: load, SUM, tail EXIT, OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 1)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T67b: embedded block mid-program — the base tracks the block's
 * position (header at word 2 -> b = 3 + emb_pc). */
static void test_agg_attr_op_arg_mid(void) {
  const char *name = "T67b agg_attr_op_arg_mid";
  uint32_t prog[13] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (0u << 12) | (5u << 16)),
    (2u << 16) | 8u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* [0]load [1]SUM [2]BRANCH_ATTR_OP_ARG(b=3) [3]EXIT [4]LC16 [5]JUMP
   * [6]load [7]SUM [8]EXIT [9]OVF. */
  if (!expect_accepted(name, prog, 13, &p, /*expected_n_ops=*/10)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_ATTR_OP_ARG)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 3)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5K: TEMPORAL MIN/MAX — DATE/YEAR/TIME2/DATETIME2/TIMESTAMP2  */
/* ride the u64 track (packed values, unsigned order = chronological  */
/* order). The >= 32 ids exercise the wire's 6-bit type encoding      */
/* (bit 20 extension).                                                */
/* ------------------------------------------------------------------ */
static uint32_t enc_load_col_wide(uint32_t type, uint32_t reg_index,
                                  uint32_t col_index) {
  return enc_op(kOpLoadCol,
                ((type & 0x1Fu) << 21) | (((type >> 5) & 0x1u) << 20) |
                ((reg_index & 0x0Fu) << 16) | (col_index & 0xFFFFu));
}

/* T68a: DATE MIN/MAX -> the unsigned accumulators over the packed
 * value; the load rides the u64 family (NB-converted). */
static void test_temporal_date_min_max(void) {
  const char *name = "T68a temporal_date_min_max";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DATE, /*reg=*/0, /*col=*/1),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]U64_NB [1]MIN_U64 [2]MAX_U64 [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64_NB)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_MIN_U64))
    return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MAX_U64))
    return;
  mark_pass(name);
}

/* T68b: DATETIME2 (type id 32 — the bit-20 wide encoding) and
 * TIMESTAMP2 (33) both route u64. */
static void test_temporal_wide_types(void) {
  const char *name = "T68b temporal_wide_types";
  uint32_t prog[4] = {
    enc_load_col_wide(NDB_TYPE_DATETIME2, /*reg=*/0, /*col=*/2),
    enc_load_col_wide(NDB_TYPE_TIMESTAMP2, /*reg=*/1, /*col=*/3),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* [0]u64 load [1]u64 load [2]MIN_U64 [3]MAX_U64 [4]EXIT — the
   * interleaved chains degrade the loads to row-fallback forms. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_U64)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_U64)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MIN_U64))
    return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MAX_U64))
    return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* Phase 5L: DIV/MOD with a DOUBLE-track operand — OP_DIVMOD_CONV     */
/* (sel 0 = trunc-DIV retyping dst into the SIGNED i64 track; sel 1 = */
/* fmod staying F64). Typed kOpDivIntBigint with f64 stays rejected.  */
/* ------------------------------------------------------------------ */

/* T69a: DOUBLE DIV const -> trunc-DIV; the retyped dst feeds a
 * SIGNED checked SUM (the kernel's BIGINT truncation result). */
static void test_divmod_conv_trunc_div(void) {
  const char *name = "T69a divmod_conv_trunc_div";
  uint32_t prog[6];
  prog[0] = enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/2);
  prog[1] = enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1);
  prog[2] = 2u;
  prog[3] = 0u;
  prog[4] = enc_2reg(kOpDivInt, 0, 1);
  prog[5] = enc_agg(kOpSum, /*reg=*/0, /*agg=*/0);
  Program p;
  /* [0]load [1]CONST [2]DIVMOD_CONV [3]SUM_BIGINT_CHECKED [4]EXIT
   * [5]OVF. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIVMOD_CONV)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (0u << 12) | (0x1u << 8) | (0 << 4) | 1)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T69b: DOUBLE % BIGINT -> fmod; the result stays on the F64 track. */
static void test_divmod_conv_fmod(void) {
  const char *name = "T69b divmod_conv_fmod";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/2),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_2reg(kOpMod, 0, 1),
    enc_agg(kOpSum, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_DIVMOD_CONV)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c,
                       (1u << 12) | (0x1u << 8) | (0 << 4) | 1)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T69c: the TYPED kOpDivIntBigint with an f64 operand is a producer
 * bug — stays rejected. */
static void test_divmod_typed_f64_reject(void) {
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_DOUBLE, 0, 2),
    enc_load_col(NDB_TYPE_BIGINT, 1, 1),
    enc_2reg(kOpDivIntBigint, 0, 1),
  };
  assert_rejected("T69c divmod_typed_f64_reject", prog, 3,
                  JIT_BRIDGE_UNSUPPORTED_OP, 2, kOpDivIntBigint);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 2 — GREATEST/LEAST enablers.               */
/* READ_AGG_REG_TO_REG (emb op 43) imports an OUTER register into an  */
/* embedded register: OP_MOV_INT_INT across the JIT's split file      */
/* (outer 0-7, embedded 8-15). Null branches fold by the             */
/* completing-row invariant; kOpSetRegNull is the per-row fallback.   */
/* ------------------------------------------------------------------ */
#define EMB_READ_AGG_REG_TO_REG  43
#define EMB_BRANCH_REG_NE_NULL_OP 11
#define EMB_BRANCH_LT_REG_REG    14
#define EMB_BRANCH_GE_REG_REG    17
static uint32_t enc_emb_rar(uint32_t src_outer, uint32_t dst_emb) {
  return enc_emb_op_word(EMB_READ_AGG_REG_TO_REG,
                         (src_outer << 16) | ((dst_emb & 0x7u) << 6));
}
static uint32_t enc_emb_branch_reg_ne_null(uint32_t reg, uint32_t offset) {
  return enc_emb_op_word(EMB_BRANCH_REG_NE_NULL_OP,
                         ((reg & 0x7u) << 6) | ((offset & 0x7FFFu) << 16));
}

/* T70a: the GL fast path (NOT NULL inputs) — two imports, one GE,    */
/* the output trellis, trailing Mov + SUM. Fully native.              */
static void test_gl_fast_path_accept(void) {
  const char *name = "T70a gl_fast_path_accept";
  uint32_t prog[14] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_rar(/*src_outer=*/0, /*dst_emb=*/1),
    enc_emb_rar(/*src_outer=*/1, /*dst_emb=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, /*left=*/1, /*right=*/2,
                           /*offset=*/4),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, /*dst=*/0, /*src=*/1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + GE + 2x(LC16+JUMP) + Mov + SUM + tail(2). */
  if (!expect_accepted(name, prog, 14, &p, /*expected_n_ops=*/13)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 9)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 0)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 3, "a", p.ops[3].a, 10)) return;
  if (!expect_op_field(name, &p, 3, "b", p.ops[3].b, 1)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_GE_INT_INT)) return;
  if (!expect_op_field(name, &p, 4, "a", p.ops[4].a, 9)) return;
  if (!expect_op_field(name, &p, 4, "b", p.ops[4].b, 10)) return;
  if (!expect_op_field(name, &p, 4, "c", p.ops[4].c, 7)) return;
  if (!expect_op_field(name, &p, 9, "kind", p.ops[9].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 9, "a", p.ops[9].a, 0)) return;
  if (!expect_op_field(name, &p, 9, "b", p.ops[9].b, 1)) return;
  if (!expect_op_field(name, &p, 10, "kind", p.ops[10].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* T70b: the GL null-check body — the two EQ_NULL guards FOLD, the    */
/* trailing kOpSetRegNull lowers to the per-row fallback, and only    */
/* the NULL path ever executes it.                                    */
static void test_gl_null_check_accept(void) {
  const char *name = "T70b gl_null_check_accept";
  uint32_t prog[21] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/14),
    enc_emb_rar(0, 1),
    enc_emb_rar(1, 2),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/9),
    enc_emb_branch_reg_eq_null(/*reg=*/2, /*offset=*/8),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 1),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 2),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, 0, 1),
    enc_op(kOpSkip, /*count=*/1),
    enc_op(kOpSetRegNull, /*reg0 in bits 19-16=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + folds(0) + GE + 3x(LC16+JUMP) + Mov +
   * Skip-JUMP + SET_REG_NULL_FB + SUM + tail(2) = 17. */
  if (!expect_accepted(name, prog, 21, &p, /*expected_n_ops=*/17)) return;
  unsigned n_set = 0, n_ge = 0, n_mov = 0;
  for (unsigned i = 0; i < p.n_ops; i++) {
    uint8_t k = p.ops[i].kind;
    if (k == OP_SET_REG_NULL_FB) n_set++;
    if (k == OP_BRANCH_GE_INT_INT) n_ge++;
    if (k == OP_MOV_INT_INT) n_mov++;
  }
  if (n_set != 1 || n_ge != 1 || n_mov != 3) {
    mark_fail(name, "structure: set=%u ge=%u mov=%u, want 1/1/3",
              n_set, n_ge, n_mov);
    return;
  }
  mark_pass(name);
}

/* T70c: import of an F64-tracked outer register — GL Part A         */
/* (2026-09-01) ADMITS it: the MOV is bit-preserving and the embedded */
/* dst is F64-marked (compare routing pinned by T78).                 */
static void test_gl_import_f64_accept(void) {
  const char *name = "T70c gl_import_f64_accept";
  uint32_t prog[6] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rar(0, 1),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* F64 load + import MOV + LC16 + JUMP + tail EXIT (no aggregation
   * ops). */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 9)) return;
  mark_pass(name);
}

/* T70d: a BIGUNSIGNED import — GL Part B (2026-09-03) ADMITS it (the  */
/* MOV is bit-preserving; the dst is U64-marked so a compare takes the */
/* typed helper's unsigned arm — pinned by T81); a NARROW unsigned     */
/* source is u63-safe and imports as plain i64 as before.              */
static void test_gl_import_u64_bounds(void) {
  const char *name = "T70d gl_import_u64_bounds";
  uint32_t big[6] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rar(0, 1),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program pb;
  if (!expect_accepted("T70d gl_import_bigunsigned_accept", big, 6, &pb,
                       /*expected_n_ops=*/5)) return;
  if (!expect_op_field("T70d gl_import_bigunsigned_accept", &pb, 1, "kind",
                       pb.ops[1].kind, OP_MOV_INT_INT)) return;
  uint32_t acc[7] = {
    enc_load_col(NDB_TYPE_SMALLUNSIGNED, /*reg=*/0, /*col=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rar(0, 1),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* LOAD + import-MOV + LC16 + JUMP + SUM + agg tail(2) = 7 (emb
   * EXIT_OK emits nothing on the aggregation fall-through model). */
  if (!expect_accepted(name, acc, 7, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 9)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 0)) return;
  mark_pass(name);
}

/* T70e: BRANCH_REG_NE_NULL is ALWAYS taken on a completing row —     */
/* lowers to an unconditional OP_JUMP.                                */
static void test_gl_ne_null_jump(void) {
  const char *name = "T70e gl_ne_null_jump";
  uint32_t prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_load_const16(/*reg=*/0, /*val=*/5),
    enc_emb_branch_reg_ne_null(/*reg=*/0, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/1, /*val=*/0),
    enc_emb_write_output(/*reg=*/1, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* LC16 + JUMP + EXIT(refuse) + LC16 + JUMP + tail EXIT. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 3)) return;
  mark_pass(name);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 3 — unconditional BRANCH (op 9).           */
/* RonSQL's DNF filter trellis wires condition blocks to the shared   */
/* ACCEPT/REJECT exits with it. Lowers to OP_JUMP on both paths.      */
/* ------------------------------------------------------------------ */
#define EMB_BRANCH_UNCOND 9
static uint32_t enc_emb_branch_uncond(uint32_t offset) {
  return enc_emb_op_word(EMB_BRANCH_UNCOND, (offset & 0x7FFFu) << 16);
}

/* T72a: the scan-filter trellis shape — BRANCH over the REJECT block
 * to the ACCEPT exit. */
static void test_scan_filter_uncond_branch_accept(void) {
  const char *name = "T72a scan_filter_uncond_branch_accept";
  uint32_t filter_prog[3] = {
    enc_emb_branch_uncond(/*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* JUMP + FILTER_REJECT_EXIT + EXIT(exit_ok) + appended EXIT. */
  if (!assert_scan_filter_accepted(name, filter_prog, 3, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T72b: backward direction (bit 31) rejects — forward-only like every
 * embedded branch. */
static void test_uncond_branch_backward_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_branch_uncond(1) | (1u << 31),
  };
  assert_scan_filter_rejected("T72b uncond_branch_backward_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_EMBEDDED_BACKWARD,
                              /*want_word=*/2, EMB_BRANCH_UNCOND);
}

/* T72c: a ZERO branch length is MALFORMED — the interpreter's
 * brancher would re-execute the same word forever; lowering it would
 * hand the JIT a guaranteed infinite self-jump. */
static void test_uncond_branch_zero_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_branch_uncond(0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T72c uncond_branch_zero_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_UNCOND);
}

/* T72d: a target past the end of the block is MALFORMED. */
static void test_uncond_branch_range_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_branch_uncond(5),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T72d uncond_branch_range_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_UNCOND);
}

/* T72e: the aggregation-embedded path lowers it too (no registers
 * involved, so no allow_reg_ops gate). Target is the trailing
 * EXIT_OK, which emits nothing on the fall-through model — the jump
 * resolves to the tail OP_EXIT. */
static void test_agg_uncond_branch_accept(void) {
  const char *name = "T72e agg_uncond_branch_accept";
  uint32_t prog[6] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/5),
    enc_emb_branch_uncond(/*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* JUMP + EXIT(refuse) + LC16 + JUMP + tail EXIT. */
  if (!expect_accepted(name, prog, 6, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T72f: a ZERO length of a conditional branch is MALFORMED too (T72c
 * refused it for BRANCH only).  BRANCH_ATTR_EQ_NULL lowered to an
 * OP_BRANCH_ATTR_EQ_NULL whose target was its own op. */
static void test_cond_branch_zero_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/0),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T72f cond_branch_zero_reject",
                              filter_prog, 3,
                              JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_EQ_NULL);
}

/* T72g: T60a with a guard of length 0.  The guard was folded to "never
 * taken" and the program compiled, where the interpreter runs the
 * guard again forever on a NULL. */
static void test_guard_zero_reject(void) {
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_read_attr(/*attr_id=*/7, /*reg=*/0),
    enc_emb_branch_reg_eq_null(/*reg=*/0, /*offset=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/115),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T72g guard_zero_reject", prog, 11, JIT_BRIDGE_MALFORMED,
                  /*want_word=*/2, EMB_BRANCH_REG_EQ_NULL);
}

/* T72h: a branch into the operand words of an instruction is MALFORMED
 * (RONDB-1124): the interpreter runs the word it lands on as an
 * instruction.  BRANCH lands on the attribute header of the
 * BRANCH_ATTR_EQ_NULL after it; pass 2 refused it as UNSUPPORTED_OP,
 * naming the block. */
static void test_branch_into_attr_word_reject(void) {
  uint32_t filter_prog[5] = {
    enc_emb_branch_uncond(/*offset=*/2),                   /* -> 2 */
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/3),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_scan_filter_rejected("T72h branch_into_attr_word_reject",
                              filter_prog, 5,
                              JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_UNCOND);
}

/* T72i: a conditional branch of offset 1 from a two-word instruction
 * lands on its own attribute header. */
static void test_cond_branch_into_itself_reject(void) {
  uint32_t filter_prog[4] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/1),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_scan_filter_rejected("T72i cond_branch_into_itself_reject",
                              filter_prog, 4,
                              JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_EQ_NULL);
}

/* T72j / T72k: the guard of a READ_ATTR over a LOAD_CONST64 (3 words),
 * whose low constant word reads as LOAD_CONST16 of register 2:
 *   emb(8): 0 READ_ATTR attr7 -> r0
 *           1 BRANCH_REG_EQ_NULL r0, +offset
 *           2 LOAD_CONST64 r1, low, high
 *           3   low  (LOAD_CONST16 r2, 0 as an instruction)
 *           4   high (0)
 *           5 LOAD_CONST16 r2, 0
 *           6 WRITE_INTERPRETER_OUTPUT r2, 0
 *           7 EXIT_OK
 *   outer: kOpLoadCol(r0, c0), kOpSum(r0, agg0) */
static void enc_guard_over_const64(uint32_t *prog, uint32_t offset) {
  prog[0] = enc_op(kOpEmbeddedInterp, /*emb_len=*/8);
  prog[1] = enc_emb_read_attr(/*attr_id=*/7, /*reg=*/0);
  prog[2] = enc_emb_branch_reg_eq_null(/*reg=*/0, offset);
  prog[3] = enc_emb_load_const64_hdr(/*reg=*/1);
  prog[4] = enc_emb_load_const16(/*reg=*/2, /*val=*/0);
  prog[5] = 0;
  prog[6] = enc_emb_load_const16(/*reg=*/2, /*val=*/0);
  prog[7] = enc_emb_write_output(/*reg=*/2, /*out_idx=*/0);
  prog[8] = enc_emb_op_word(EMB_EXIT_OK, 0);
  prog[9] = enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0);
  prog[10] = enc_sum(/*reg=*/0, /*agg=*/0);
}

/* T72j: the control.  The guard lands on word 5, after the
 * LOAD_CONST64, and fuses with the READ_ATTR (T60a).
 * Expected ops (8): [0]LOAD_COL_NDB_NB(c=2) [1]LOAD_CONST_INT [2]LC16
 *   [3]JUMP [4]outer load [5]SUM [6]tail EXIT [7]OVERFLOW_EXIT. */
static void test_guard_over_const64_accept(void) {
  const char *name = "T72j guard_over_const64_accept";
  uint32_t prog[11];
  enc_guard_over_const64(prog, /*offset=*/4);              /* -> 5 */
  Program p;
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_INT)) return;
  mark_pass(name);
}

/* T72k: the guard lands on the low constant word.  The null path from
 * there is not safe (word 4 is no instruction), so the guard was
 * folded, which left no fixup to fail in pass 2, and the program
 * compiled, where the interpreter runs words 3 and 4 as instructions
 * for a row whose attr7 is NULL. */
static void test_guard_into_const64_reject(void) {
  uint32_t prog[11];
  enc_guard_over_const64(prog, /*offset=*/2);              /* -> 3 */
  assert_rejected("T72k guard_into_const64_reject", prog, 11,
                  JIT_BRIDGE_MALFORMED,
                  /*want_word=*/2, EMB_BRANCH_REG_EQ_NULL);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 4 — READ_LINKED_COLUMN_TO_REG (op 44).     */
/* Type-aware linked-buffer load into an embedded register; lowers to */
/* OP_LOAD_LINKED_COL (cold call, NULL -> per-row fallback). Wire:    */
/* bits 6-8 dst reg, 16-23 position, 24-31 NDB type.                  */
/* ------------------------------------------------------------------ */
#define EMB_READ_LINKED_COL_TO_REG 44
static uint32_t enc_emb_rlc(uint32_t dst, uint32_t pos, uint32_t type) {
  return enc_emb_op_word(EMB_READ_LINKED_COL_TO_REG,
                         ((dst & 0x7u) << 6) | ((pos & 0xFFu) << 16) |
                         ((type & 0xFFu) << 24));
}

/* T73a: BIGINT linked load accepts — op->a is the renamed embedded
 * slot, op->b packs (position << 8) | ndb_type for the helper. */
static void test_linked_col_bigint_accept(void) {
  const char *name = "T73a linked_col_bigint_accept";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rlc(/*dst=*/1, /*pos=*/1, NDB_TYPE_BIGINT),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* LOAD_LINKED_COL + LC16 + JUMP + tail EXIT (no aggregation ops). */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 9)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       (1u << 8) | NDB_TYPE_BIGINT)) return;
  mark_pass(name);
}

/* T73b: a signed narrow type (SMALLINT — sign-extends exactly) is
 * admitted the same way. */
static void test_linked_col_smallint_accept(void) {
  const char *name = "T73b linked_col_smallint_accept";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rlc(/*dst=*/2, /*pos=*/0, NDB_TYPE_SMALLINT),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 10)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       NDB_TYPE_SMALLINT)) return;
  mark_pass(name);
}

/* T73c: BIGUNSIGNED linked load — GL Part B (2026-09-03) ADMITS it:
 * the helper stores the raw 8 bytes and the dst is U64-marked (compare
 * routing pinned by T81b). */
static void test_linked_col_bigunsigned_accept(void) {
  const char *name = "T73c linked_col_bigunsigned_accept";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rlc(1, 0, NDB_TYPE_BIGUNSIGNED),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       NDB_TYPE_BIGUNSIGNED)) return;
  mark_pass(name);
}

/* T73d: DOUBLE linked load — GL Part A (2026-09-01) ADMITS it: the
 * helper stores the double's bit pattern and the dst is F64-marked
 * (compare routing pinned by T78c). */
static void test_linked_col_double_accept(void) {
  const char *name = "T73d linked_col_double_accept";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rlc(1, 0, NDB_TYPE_DOUBLE),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b,
                       NDB_TYPE_DOUBLE)) return;
  mark_pass(name);
}

/* T73e: rejected on the standalone scan-filter path — the linked
 * buffer only exists on the join-agg path (same guard as T36's
 * READ_LINKED_TO_MEM). */
static void test_scan_filter_linked_col_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_rlc(1, 0, NDB_TYPE_BIGINT),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T73e scan_filter_linked_col_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/1,
                              EMB_READ_LINKED_COL_TO_REG);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 5 — BRANCH_MEM_OP_ARG (38) and             */
/* BRANCH_MEM_OP_ARG_INLINE_TYPE (40): the CTE-filter compare of a    */
/* cheapMemory[0] value against an inline literal. Both lower to      */
/* OP_BRANCH_MEM_OP_ARG (b = prog_buf word offset, helper decodes).   */
/* Linked-gated: only the join-agg path wires the mem value.          */
/* ------------------------------------------------------------------ */
#define EMB_BRANCH_MEM_OP_ARG        38
#define EMB_BRANCH_MEM_OP_ARG_INLINE 40

/* T74a: op 38 on the aggregation-embedded path. Layout: w0 (nulls=3,
 * cond=EQ, offset +9 -> the EXIT_REFUSE), w1 (attrId<<16)|argLen=8,
 * w2 tableId, w3 schemaVersion, w4-5 literal, then an output block
 * (LC16, WRITE_INTERPRETER_OUTPUT, EXIT_OK) and EXIT_REFUSE.
 * attr_op_arg_base is outer_word_pos+1 = 1, so op->b is 1 (the
 * instruction's offset within the embedded words). */
static void test_branch_mem_op_arg_accept(void) {
  const char *name = "T74a branch_mem_op_arg_accept";
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/10),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG,
                    (3u << 6) | (0u << 12) | (9u << 16)),
    (1u << 16) | 8u,        /* attrId=1, argLen=8 */
    7u,                     /* tableId (runtime-validated) */
    0x00010001u,            /* schemaVersion */
    0x00000005u,            /* literal low */
    0x00000000u,            /* literal high */
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  /* BRANCH_MEM_OP_ARG + LC16 + JUMP + EXIT(refuse) + tail EXIT (agg
   * EXIT_OK emits nothing). */
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_MEM_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 1)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T74b: op 40 (inline type) — 3 header words instead of 4. */
static void test_branch_mem_inline_type_accept(void) {
  const char *name = "T74b branch_mem_inline_type_accept";
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (5u << 12) | (8u << 16)),   /* GE */
    ((uint32_t)NDB_TYPE_BIGINT << 16) | 8u,   /* typeId, argLen=8 */
    (8u << 16) | 0u,        /* columnSizeBytes=8, csNumber=0 */
    0x00000005u,
    0x00000000u,
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  /* BRANCH_MEM_OP_ARG + LC16 + JUMP + EXIT(refuse) + tail EXIT. */
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_MEM_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 1)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  mark_pass(name);
}

/* T74c: LIKE (cond 6) is not admitted — EQ..GE only. */
static void test_branch_mem_like_reject(void) {
  uint32_t prog[9] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG,
                    (3u << 6) | (6u << 12) | (7u << 16)),
    (1u << 16) | 8u,
    7u,
    0x00010001u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_rejected("T74c branch_mem_like_reject", prog, 9,
                  JIT_BRIDGE_UNSUPPORTED_OP, 1, EMB_BRANCH_MEM_OP_ARG);
}

/* T74d: rejected on the standalone scan-filter path — no linked
 * buffer there (allow_linked_ops=0), so nothing populates the mem
 * value these ops compare. */
static void test_scan_filter_branch_mem_reject(void) {
  uint32_t filter_prog[7] = {
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (0u << 12) | (6u << 16)),
    ((uint32_t)NDB_TYPE_BIGINT << 16) | 8u,
    (8u << 16) | 0u,
    0x00000005u,
    0x00000000u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T74d scan_filter_branch_mem_reject",
                              filter_prog, 7,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/1,
                              EMB_BRANCH_MEM_OP_ARG_INLINE);
}

/* T74e: a literal that runs past the block end is MALFORMED. */
static void test_branch_mem_truncated_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG,
                    (3u << 6) | (0u << 12) | (3u << 16)),
    (1u << 16) | 8u,        /* argLen=8 -> needs 6 words, block has 4 */
    7u,
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_rejected("T74e branch_mem_truncated_reject", prog, 5,
                  JIT_BRIDGE_MALFORMED, 1, EMB_BRANCH_MEM_OP_ARG);
}

/* ------------------------------------------------------------------ */
/* RONDB-1167 — READ_ATTR_SUBSTR_TO_MEM (48 + 64) in a scan filter:    */
/* SUBSTRING(column, pos [, len]) of the row's column to cheapMemory,  */
/* compared by the BRANCH_MEM_OP_ARG_INLINE_TYPE right behind it.  The */
/* two lower to one OP_BRANCH_MEM_OP_ARG that names the read's word.   */
/* ------------------------------------------------------------------ */
#define EMB_READ_ATTR_SUBSTR_TO_MEM 112

/* word 0 of the read: attrId in bits 31..16, long-prefix flag in bit 6 */
static uint32_t enc_emb_read_substr(uint32_t attr_id) {
  return enc_emb_op_word(EMB_READ_ATTR_SUBSTR_TO_MEM,
                         (attr_id & 0xFFFFu) << 16);
}

/* T75a: SUBSTRING(col 2, 1, 2) <> '13' refuses the row.
 *   pc0-1  the read: column 2, pos 1, len 2
 *   pc2-5  BRANCH_MEM_OP_ARG_INLINE_TYPE NE -> pc7, VARCHAR, 3 bytes
 *   pc6    EXIT_OK
 *   pc7    EXIT_REFUSE
 * Expected lowering (4 ops, as T41):
 *   op0 OP_BRANCH_MEM_OP_ARG   b = 0, the word of the read; c = op2
 *   op1 OP_EXIT
 *   op2 OP_FILTER_REJECT_EXIT
 *   op3 OP_EXIT                (trailing accept) */
static void test_scan_filter_substr_lower(void) {
  const char *name = "T75a scan_filter_substr_lower";
  uint32_t filter_prog[8] = {
    enc_emb_read_substr(/*attr_id=*/2),
    (1u << 16) | 2u,
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (1u << 12) | (5u << 16)),   /* NE */
    ((uint32_t)NDB_TYPE_VARCHAR << 16) | 3u,
    (3u << 16) | 8u,        /* columnSizeBytes=3, csNumber=8 */
    0x00333102u,            /* length byte 2, '1', '3' */
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 8, &p,
                                   /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_MEM_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T75b: two of them, an AND: each names its own read (words 0 and 6). */
static void test_scan_filter_substr_two(void) {
  const char *name = "T75b scan_filter_substr_two";
  uint32_t filter_prog[14] = {
    enc_emb_read_substr(/*attr_id=*/2),
    (1u << 16) | 2u,
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (1u << 12) | (11u << 16)),  /* -> pc13 */
    ((uint32_t)NDB_TYPE_VARCHAR << 16) | 3u,
    (3u << 16) | 8u,
    0x00333102u,
    enc_emb_read_substr(/*attr_id=*/3),
    (4u << 16) | 0u,        /* pos 4, to the end */
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (1u << 12) | (5u << 16)),   /* -> pc13 */
    ((uint32_t)NDB_TYPE_VARCHAR << 16) | 3u,
    (21u << 16) | 8u,
    0x00333102u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 14, &p,
                                   /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_BRANCH_MEM_OP_ARG)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 0)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_BRANCH_MEM_OP_ARG)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 6)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 3)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  mark_pass(name);
}

/* T75c: a read that is not followed by its compare has no lowering. */
static void test_scan_filter_substr_alone_reject(void) {
  uint32_t filter_prog[4] = {
    enc_emb_read_substr(/*attr_id=*/2),
    (1u << 16) | 2u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T75c scan_filter_substr_alone_reject",
                              filter_prog, 4,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/1,
                              EMB_READ_ATTR_SUBSTR_TO_MEM);
}

/* T75d: a branch that lands on the compare skips the read in the
 * interpreter; the one op of both cannot, so the filter stays on the
 * interpreter.  pc0-1 BRANCH_ATTR_NE_NULL -> pc4, the compare. */
static void test_scan_filter_substr_branch_into_reject(void) {
  uint32_t filter_prog[10] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_NE_NULL, /*offset=*/4),
    enc_emb_attr_id(1),
    enc_emb_read_substr(/*attr_id=*/2),
    (1u << 16) | 2u,
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (1u << 12) | (5u << 16)),   /* -> pc9 */
    ((uint32_t)NDB_TYPE_VARCHAR << 16) | 3u,
    (3u << 16) | 8u,
    0x00333102u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_scan_filter_rejected("T75d scan_filter_substr_branch_into_reject",
                              filter_prog, 10,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/5,
                              EMB_BRANCH_MEM_OP_ARG_INLINE);
}

/* T75e: the interpreter has the instruction in a scan filter only: in
 * the program of a CASE condition of an aggregation it fails the row,
 * so the bridge does not lower it there. */
static void test_substr_in_aggregation_reject(void) {
  uint32_t prog[9] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_read_substr(/*attr_id=*/2),
    (1u << 16) | 2u,
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (1u << 12) | (5u << 16)),
    ((uint32_t)NDB_TYPE_VARCHAR << 16) | 3u,
    (3u << 16) | 8u,
    0x00333102u,
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_rejected("T75e substr_in_aggregation_reject", prog, 9,
                  JIT_BRIDGE_UNSUPPORTED_OP, 1,
                  EMB_READ_ATTR_SUBSTR_TO_MEM);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 6 — LOAD_DOUBLE_CONST (45) + F64 compares  */
/* and READ_*_MEM_TO_REG (49-52).                                     */
/* ------------------------------------------------------------------ */
#define EMB_LOAD_DOUBLE_CONST      45
#define EMB_READ_UINT32_MEM_TO_REG 51
#define EMB_READ_INT64_MEM_TO_REG  52
static uint32_t enc_emb_load_double_hdr(uint32_t reg) {
  return enc_emb_op_word(EMB_LOAD_DOUBLE_CONST, (reg & 0x7u) << 6);
}
static uint32_t enc_emb_read_mem(uint32_t op, uint32_t reg, uint32_t off) {
  return enc_emb_op_word(op, ((reg & 0x7u) << 6) | (off << 16));
}

/* T75a: float column vs double literal — the plain READ_ATTR load is
 * retroactively converted to the F64 load and the compare lowers to
 * OP_BRANCH_F64 with both side flags set. 2.5 = 0x4004000000000000. */
static void test_f64_compare_col_vs_literal(void) {
  const char *name = "T75a f64_compare_col_vs_literal";
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_read_attr(/*attr_id=*/3, /*reg=*/1),
    enc_emb_load_double_hdr(/*reg=*/2),
    0x00000000u,             /* double low  */
    0x40040000u,             /* double high (2.5) */
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, /*left=*/1,
                           /*right=*/2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* F64 load + double const + BRANCH_F64 + EXIT(refuse) + LC16 + JUMP +
   * tail. */
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_F64)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 9)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_INT)) return;
  if (p.ops[1].imm != (int64_t)0x4004000000000000LL) {
    mark_fail(name, "imm=%llx, want 4004000000000000",
              (unsigned long long)p.ops[1].imm);
    return;
  }
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_F64)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 9)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 10)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  if (p.ops[2].imm != (int64_t)0xA935) {   /* GE=5 | 0x30 | regs */
    mark_fail(name, "arg=%llx, want a935",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  mark_pass(name);
}

/* T75b: int const vs double literal — mixed compare: the int side
 * keeps its LC16 load and the helper converts it at runtime (left
 * flag clear). */
static void test_f64_compare_int_vs_literal(void) {
  const char *name = "T75b f64_compare_int_vs_literal";
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_load_double_hdr(/*reg=*/2),
    0x00000000u,
    0x40040000u,
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[2].imm != (int64_t)0xA922) {   /* LT=2 | 0x20 | regs */
    mark_fail(name, "arg=%llx, want a922",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  mark_pass(name);
}

/* T75c: READ_UINT32_MEM_TO_REG lowers to the cold-call mem read. */
static void test_read_mem_u32_accept(void) {
  const char *name = "T75c read_mem_u32_accept";
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_read_mem(EMB_READ_UINT32_MEM_TO_REG, /*reg=*/1, /*off=*/4),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_READ_MEM_TO_REG)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 9)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 4)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c,
                       (2u << 8) | 9u)) return;
  mark_pass(name);
}

/* T75d: a constant offset past MAX_HEAP_OFFSET is MALFORMED (the
 * interpreter would error the query at runtime; the fallback
 * reproduces that). */
static void test_read_mem_bound_reject(void) {
  uint32_t prog[3] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    enc_emb_read_mem(EMB_READ_INT64_MEM_TO_REG, 1, /*off=*/65534),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T75d read_mem_bound_reject", prog, 3,
                  JIT_BRIDGE_MALFORMED, 1, EMB_READ_INT64_MEM_TO_REG);
}

/* T75e: LOAD_DOUBLE_CONST on the scan-filter path. Rejected with the
 * rest of the register family until RONDB-1124 admitted register ops
 * there; a constant load reads nothing, so it lowers as on the
 * aggregation path (T75a): OP_LOAD_CONST_INT with the double's bit
 * pattern into r9 (embedded r1), then the reject and the tail exit. */
static void test_scan_filter_double_const_reject(void) {
  const char *name = "T75e scan_filter_double_const_accept";
  uint32_t filter_prog[4] = {
    enc_emb_load_double_hdr(1),
    0x00000000u,
    0x40040000u,
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 4, &p,
                                   /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_CONST_INT)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 9)) return;
  if (p.ops[0].imm != (int64_t)0x4004000000000000LL) {
    mark_fail(name, "imm=%llx, want 4004000000000000",
              (unsigned long long)p.ops[0].imm);
    return;
  }
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_EXIT)) return;
  mark_pass(name);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 7 — embedded WHERE arithmetic              */
/* (ADD/SUB/MUL_REG_REG, ops 7/8/30) -> OP_ARITH_FB cold call.        */
/* ------------------------------------------------------------------ */
#define EMB_ADD_REG_REG  7
#define EMB_SUB_REG_REG  8
#define EMB_MUL_REG_REG 30
static uint32_t enc_emb_arith(uint32_t op, uint32_t dst, uint32_t s1,
                              uint32_t s2) {
  /* Interpreter.hpp: Add/Sub carry dst at bits 16-18 (getReg4), Mul
   * at bits 12-14 (getReg3) — the encoders genuinely differ. */
  uint32_t dst_shift = (op == EMB_MUL_REG_REG) ? 12u : 16u;
  return enc_emb_op_word(op, ((s1 & 0x7u) << 6) | ((s2 & 0x7u) << 9) |
                             ((dst & 0x7u) << dst_shift));
}

/* T76a: WHERE a + b > const — the full shape. */
static void test_arith_add_compare_accept(void) {
  const char *name = "T76a arith_add_compare_accept";
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/1),
    enc_emb_read_attr(/*attr_id=*/2, /*reg=*/2),
    enc_emb_arith(EMB_ADD_REG_REG, /*dst=*/3, 1, 2),
    enc_emb_load_const16(/*reg=*/4, /*val=*/100),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, /*left=*/3,
                           /*right=*/4, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/5, /*val=*/0),
    enc_emb_write_output(/*reg=*/5, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* 2 loads + ARITH_FB + LC16 + BRANCH_GT + EXIT(refuse) + LC16 +
   * JUMP + tail. */
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/9)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_ARITH_FB)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 11)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 9)) return;
  if (!expect_op_field(name, &p, 2, "d", p.ops[2].d, 10)) return;
  /* item 9: the fallback edge targets the tail OP_EXIT (op 8). */
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 8)) return;
  if (p.ops[2].imm != (int64_t)0x0B9A) {   /* add | dst 11 | 9,10 */
    mark_fail(name, "arg=%llx, want b9a",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_GT_INT_INT)) return;
  mark_pass(name);
}

/* T76b/c: SUB and MUL arith codes. */
static void test_arith_sub_mul_codes(void) {
  const char *name = "T76b arith_sub_mul_codes";
  uint32_t sub_prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_attr(1, 1),
    enc_emb_read_attr(2, 2),
    enc_emb_arith(EMB_SUB_REG_REG, 3, 1, 2),
    enc_emb_load_const16(/*reg=*/4, /*val=*/0),
    enc_emb_write_output(/*reg=*/4, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, sub_prog, 7, &p, /*expected_n_ops=*/6)) return;
  if (p.ops[2].imm != (int64_t)0x1B9A) {   /* sub code 1 */
    mark_fail(name, "sub arg=%llx, want 1b9a",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  uint32_t mul_prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_attr(1, 1),
    enc_emb_read_attr(2, 2),
    enc_emb_arith(EMB_MUL_REG_REG, 3, 1, 2),
    enc_emb_load_const16(/*reg=*/4, /*val=*/0),
    enc_emb_write_output(/*reg=*/4, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  if (!expect_accepted("T76c arith_mul_code", mul_prog, 7, &p,
                       /*expected_n_ops=*/6)) return;
  if (p.ops[2].imm != (int64_t)0x2B9A) {   /* mul code 2 */
    mark_fail("T76c arith_mul_code", "mul arg=%llx, want 2b9a",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  mark_pass(name);
  mark_pass("T76c arith_mul_code");
}

/* T76d: an F64-tracked operand rejects — double WHERE-arithmetic is
 * a future item; i64 math over double bits would be wrong. */
static void test_arith_f64_operand_reject(void) {
  uint32_t prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_load_double_hdr(/*reg=*/1),
    0x00000000u,
    0x40040000u,
    enc_emb_read_attr(2, 2),
    enc_emb_arith(EMB_ADD_REG_REG, 3, 1, 2),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T76d arith_f64_operand_reject", prog, 7,
                  JIT_BRIDGE_TYPE_MISMATCH, 5, EMB_ADD_REG_REG);
}

/* T76e: on the scan-filter path, which admits register ops since
 * RONDB-1124, arithmetic of registers that no path loaded rejects
 * (REG_NOT_LOADED), as on the aggregation path. */
static void test_scan_filter_arith_reject(void) {
  uint32_t filter_prog[2] = {
    enc_emb_arith(EMB_ADD_REG_REG, 3, 1, 2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T76e scan_filter_arith_not_loaded_reject",
                              filter_prog, 2,
                              JIT_BRIDGE_REG_NOT_LOADED,
                              /*want_word=*/1, EMB_ADD_REG_REG);
}

/* T78a (RONDB-1124): the program NdbScanFilter::cmp_typed emits for
 * `a < b` in an AND group, two numeric columns of different types
 * (INT vs SMALLINT UNSIGNED): each column read into a register and
 * guarded for NULL (the guard goes to the group's reject), then the
 * negated compare to the reject.
 *   0 READ_ATTR attr1 -> r6
 *   1 BRANCH_REG_EQ_NULL r6, +5    (-> 6 EXIT_REFUSE)
 *   2 READ_ATTR attr2 -> r7
 *   3 BRANCH_REG_EQ_NULL r7, +3    (-> 6)
 *   4 BRANCH_GE_REG_REG r6, r7, +2 (-> 6)
 *   5 EXIT_OK
 *   6 EXIT_REFUSE 626
 * Each READ_ATTR + guard pair fuses into OP_LOAD_COL_NDB_NB, so a NULL
 * takes the reject edge on the JIT and no row needs the interpreter.
 * Expected ops (6): [0] NB r14 (b=1, c=4) [1] NB r15 (b=2, c=4)
 *   [2] BRANCH_GE_INT_INT (c=4) [3] EXIT (EXIT_OK)
 *   [4] FILTER_REJECT_EXIT [5] tail EXIT. */
static void test_scan_filter_typed_cmp_accept(void) {
  const char *name = "T78a scan_filter_typed_cmp_accept";
  uint32_t filter_prog[7] = {
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/6),
    enc_emb_branch_reg_eq_null(/*reg=*/6, /*offset=*/5),
    enc_emb_read_attr(/*attr_id=*/2, /*reg=*/7),
    enc_emb_branch_reg_eq_null(/*reg=*/7, /*offset=*/3),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, /*left=*/6, /*right=*/7,
                           /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  Program p;
  if (!assert_scan_filter_accepted(name, filter_prog, 7, &p,
                                   /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "a", p.ops[0].a, 14)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 1)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 4)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 15)) return;
  if (!expect_op_field(name, &p, 1, "b", p.ops[1].b, 2)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 4)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_GE_INT_INT)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_EXIT)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_FILTER_REJECT_EXIT)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind, OP_EXIT)) return;
  mark_pass(name);
}

/* T78b (RONDB-1124): a heap read stays refused on the scan-filter path.
 * The register ops are admitted there, but a standalone scan filter has
 * no linked reads, so the interpreter heap holds nothing the program
 * wrote. */
static void test_scan_filter_heap_read_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_read_mem(EMB_READ_UINT32_MEM_TO_REG, /*reg=*/1, /*off=*/0),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 1, 1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
  };
  assert_scan_filter_rejected("T78b scan_filter_heap_read_reject",
                              filter_prog, 3,
                              JIT_BRIDGE_UNSUPPORTED_OP,
                              /*want_word=*/1, EMB_READ_UINT32_MEM_TO_REG);
}


/* ------------------------------------------------------------------ */
/* ronsql_jit slice 2 item 9 — WRITE_INTERPRETER_OUTPUT's             */
/* STOP_PROGRAM sentinel (0xFFFF): "skip the rest of this ROW's       */
/* outer program". Lowers to a jump to the tail OP_EXIT. This was     */
/* the r4/d28 word=65546 family: the bridge used to compute           */
/* outer_after + 65535 and the resolver rejected it as MALFORMED.     */
/* ------------------------------------------------------------------ */
static void test_case_stop_program_sentinel(void) {
  const char *name = "T77 case_stop_program_sentinel";
  uint32_t prog[9] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0xFFFF),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* LC16 + JUMP(stop) + LC16 + JUMP(fallthrough) + load + SUM +
   * tail EXIT + OVERFLOW_EXIT (the tail is emitted BEFORE the
   * conditional overflow exit, so it sits at op 6). */
  if (!expect_accepted(name, prog, 9, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 1, "c", p.ops[1].c, 6)) return;  /* tail */
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 3, "c", p.ops[3].c, 4)) return;  /* load */
  mark_pass(name);
}


/* ------------------------------------------------------------------ */
/* GL Part A (2026-09-01) — F64 GREATEST/LEAST: F64 imports route the */
/* GL body's compare through OP_BRANCH_F64 (item 6's typed compare).  */
/* ------------------------------------------------------------------ */

/* T78a: F64 GL fast path — two DOUBLE outer loads, imports, GE, the
 * output trellis, trailing Mov + SumDouble. The compare is
 * OP_BRANCH_F64 with BOTH double flags set. */
static void test_f64_gl_fast_path(void) {
  const char *name = "T78a f64_gl_fast_path";
  uint32_t prog[14] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_rar(/*src_outer=*/0, /*dst_emb=*/1),
    enc_emb_rar(/*src_outer=*/1, /*dst_emb=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, /*left=*/1,
                           /*right=*/2, /*offset=*/4),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, /*dst=*/0, /*src=*/1),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + BRANCH_F64 + 2x(LC16+JUMP) + Mov +
   * SUM_F64 + tail EXIT + OVERFLOW_EXIT (SumDouble is checked). */
  if (!expect_accepted(name, prog, 14, &p, /*expected_n_ops=*/13)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MOV_INT_INT)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_F64)) return;
  if (!expect_op_field(name, &p, 4, "c", p.ops[4].c, 7)) return;
  if (p.ops[4].imm != (int64_t)0xA935) {  /* GE=5 | 0x30 | r9,r10 */
    mark_fail(name, "arg=%llx, want a935",
              (unsigned long long)p.ops[4].imm);
    return;
  }
  if (!expect_op_field(name, &p, 10, "kind", p.ops[10].kind,
                       OP_SUM_F64)) return;
  mark_pass(name);
}

/* T78b: MIXED import — DOUBLE vs BIGINT: only the left double flag
 * is set; the int side converts at runtime (compareTypedRegs' float
 * arm). */
static void test_f64_gl_mixed_import(void) {
  const char *name = "T78b f64_gl_mixed_import";
  uint32_t prog[11] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_rar(0, 1),
    enc_emb_rar(1, 2),
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + BRANCH_F64 + EXIT(refuse) + LC16 + JUMP +
   * SUM_F64 + tail EXIT + OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 11, &p, /*expected_n_ops=*/11)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[4].imm != (int64_t)0xA912) {  /* LT=2 | 0x10 | r9,r10 */
    mark_fail(name, "arg=%llx, want a912",
              (unsigned long long)p.ops[4].imm);
    return;
  }
  mark_pass(name);
}

/* T78c: op-44 DOUBLE + FLOAT linked loads feeding a compare — both
 * dsts are F64-marked, so the GT lowers to OP_BRANCH_F64. */
static void test_f64_gl_linked_compare(void) {
  const char *name = "T78c f64_gl_linked_compare";
  uint32_t prog[8] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_DOUBLE),
    enc_emb_rlc(/*dst=*/2, /*pos=*/1, /*NDB_TYPE_FLOAT=*/11),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* LLC + LLC + BRANCH_F64 + EXIT(refuse) + LC16 + JUMP + tail EXIT. */
  if (!expect_accepted(name, prog, 8, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[2].imm != (int64_t)0xA934) {  /* GT=4 | 0x30 | r9,r10 */
    mark_fail(name, "arg=%llx, want a934",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 4)) return;
  mark_pass(name);
}

/* T78d: MIXED GL trellis REJECTS — the merge-point guard. dest r0 is
 * BIGINT, src r1 is DOUBLE. The fast-path body imports both (the
 * compare itself is fine: OP_BRANCH_F64 with the right-side flag),
 * then Mov(r0, r1) retypes r0 to F64 on the linear walk, so
 * SumDouble(r0) passes BR_REQUIRE_F64 — yet the output=1 path SKIPS
 * the Mov and reaches the SumDouble with r0's original int bits.
 * Pre-guard this program was ACCEPTED (silently wrong for output=1
 * rows); now the guard rejects on arrival at the SumDouble word (13),
 * where the output=1 jump's snapshot (r0 int) disagrees with the
 * linear tracker (r0 F64). */
static void test_f64_gl_mixed_trellis_reject(void) {
  uint32_t prog[14] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_rar(/*src_outer=*/0, /*dst_emb=*/1),
    enc_emb_rar(/*src_outer=*/1, /*dst_emb=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, /*left=*/1,
                           /*right=*/2, /*offset=*/4),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, /*dst=*/0, /*src=*/1),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T78d f64_gl_mixed_trellis_reject", prog, 14,
                  JIT_BRIDGE_TYPE_MISMATCH, 13, kOpSumDouble);
}

/* T78e: the canonical NULLABLE GL shape over two DOUBLEs — imports,
 * two folded reg-null guards, GE (→ OP_BRANCH_F64), three output
 * blocks, Mov / Skip / SetRegNull, SumDouble. Pins that the merge
 * guard stays silent on a same-class trellis: output=1 lands on the
 * Skip with a LIVE linear predecessor (post-Mov, same class),
 * output=2 lands on SetRegNull with a DEAD one (adopted), and the
 * Skip's own jump merges at the SumDouble. */
static void test_f64_gl_null_check_accept(void) {
  const char *name = "T78e f64_gl_null_check_accept";
  uint32_t prog[21] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/14),
    enc_emb_rar(0, 1),
    enc_emb_rar(1, 2),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/9),
    enc_emb_branch_reg_eq_null(/*reg=*/2, /*offset=*/8),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 1),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 2),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, 0, 1),
    enc_op(kOpSkip, /*count=*/1),
    enc_op(kOpSetRegNull, /*reg0 in bits 19-16=*/0),
    enc_agg(kOpSumDouble, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + folds(0) + BRANCH_F64 + 3x(LC16+JUMP) +
   * Mov + Skip-JUMP + SET_REG_NULL_FB + SUM_F64 + tail(2) = 17. */
  if (!expect_accepted(name, prog, 21, &p, /*expected_n_ops=*/17)) return;
  unsigned n_set = 0, n_f64 = 0, n_mov = 0, n_sum = 0;
  for (unsigned i = 0; i < p.n_ops; i++) {
    uint8_t k = p.ops[i].kind;
    if (k == OP_SET_REG_NULL_FB) n_set++;
    if (k == OP_BRANCH_F64) n_f64++;
    if (k == OP_MOV_INT_INT) n_mov++;
    if (k == OP_SUM_F64) n_sum++;
  }
  if (n_set != 1 || n_f64 != 1 || n_mov != 3 || n_sum != 1) {
    mark_fail(name, "structure: set=%u f64=%u mov=%u sum=%u, want 1/1/3/1",
              n_set, n_f64, n_mov, n_sum);
    return;
  }
  if (p.ops[4].imm != (int64_t)0xA935) {  /* GE=5 | 0x30 | r9,r10 */
    mark_fail(name, "arg=%llx, want a935",
              (unsigned long long)p.ops[4].imm);
    return;
  }
  mark_pass(name);
}

/* T78f: the merge guard must NOT compare against a DEAD linear
 * predecessor. r1 holds a DOUBLE before a two-arm CASE; arm 0 reloads
 * r1 as BIGINT, sums it and Skips past arm 1; arm 1 (the output=3
 * landing) reloads r1 as BIGINT too. Arriving at arm 1 the linear walk
 * carries arm 0's leftovers (dead — the Skip left) while the jump
 * carries the block-entry state (r1 F64): a naive compare would
 * false-reject; the guard adopts the jump state instead. Accepted;
 * both arms' sums lower to the I64 family of slot 1. */
static void test_case_dead_arm_adopts_jump_state(void) {
  const char *name = "T78f case_dead_arm_adopts_jump_state";
  uint32_t prog[17] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/1, /*col=*/0),
    enc_agg(kOpSumDouble, /*reg=*/1, /*agg=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_load_const16(/*reg=*/1, /*val=*/1),
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 3),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),   /* arm 0 */
    enc_sum(/*reg=*/1, /*agg=*/1),
    enc_op(kOpSkip, /*count=*/2),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/2),   /* arm 1 */
    enc_sum(/*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* load + SUM_F64 + 2xLC16 + BRANCH_LT + 2x(LC16+JUMP) + arm0(load,
   * SUM, Skip-JUMP) + arm1(load, SUM) + tail(2) = 16. */
  if (!expect_accepted(name, prog, 17, &p, /*expected_n_ops=*/16)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_F64)) return;
  if (!expect_op_field(name, &p, 10, "kind", p.ops[10].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 11, "kind", p.ops[11].kind,
                       OP_JUMP)) return;
  if (!expect_op_field(name, &p, 13, "kind", p.ops[13].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* ronsql_jit item 11 — CASE arm family conflict: a non-negative       */
/* constant adopts the slot's already-claimed unsigned family.         */
/* ------------------------------------------------------------------ */

/* T79a: dd_bigquery's MAX shape — `THEN biguns_col ELSE 0`: the ELSE
 * arm's MaxBigint over constant 0 lowers to OP_MAX_U64 on the slot the
 * column arm claimed U64 (pre-item-11: TYPE_MISMATCH at word 6). */
static void test_case_arm_nnc_adopts_u64_max(void) {
  const char *name = "T79a case_arm_nnc_adopts_u64_max";
  uint32_t prog[7] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/2),
    enc_agg(kOpMaxBigint, /*reg=*/0, /*agg=*/1),
    enc_op(kOpSkip, /*count=*/4),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1),
    0u, 0u,
    enc_agg(kOpMaxBigint, /*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* load + MAX_U64 + JUMP + LOAD_CONST + MAX_U64 + tail EXIT = 6. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_MAX_U64)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_MAX_U64)) return;
  mark_pass(name);
}

/* T79b: the SUM sibling (dd_bigquery's `SUM(CASE .. THEN biguns ELSE 0)`):
 * both arms lower to OP_SUM_U64_CHECKED and share the overflow exit. */
static void test_case_arm_nnc_adopts_u64_sum(void) {
  const char *name = "T79b case_arm_nnc_adopts_u64_sum";
  uint32_t prog[7] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/2),
    enc_agg(kOpSumBigint, /*reg=*/0, /*agg=*/3),
    enc_op(kOpSkip, /*count=*/4),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0),
    0u, 0u,
    enc_agg(kOpSumBigint, /*reg=*/0, /*agg=*/3),
  };
  Program p;
  /* load + SUM_U64 + JUMP + LOAD_CONST + SUM_U64 + EXIT + OVERFLOW_EXIT. */
  if (!expect_accepted(name, prog, 7, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_U64_CHECKED)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T79c: the constant-FIRST order is the documented limit — the constant
 * arm claims I64 before any column arm can claim U64, and the later
 * BIGUNSIGNED arm still conflicts. Pinned so a future pre-scan flips it
 * deliberately. */
static void test_case_arm_const_first_still_rejects(void) {
  uint32_t prog[7] = {
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/1),
    0u, 0u,
    enc_agg(kOpMaxBigint, /*reg=*/1, /*agg=*/1),
    enc_op(kOpSkip, /*count=*/2),
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/2),
    enc_agg(kOpMaxBigint, /*reg=*/0, /*agg=*/1),
  };
  assert_rejected("T79c case_arm_const_first_still_rejects", prog, 7,
                  JIT_BRIDGE_TYPE_MISMATCH, 6, kOpMaxBigint);
}

/* T79d: a NEGATIVE constant is not NNC and must not adopt U64 — the
 * `ELSE -1` arm over a U64 slot still rejects. */
static void test_case_arm_negative_const_rejects(void) {
  uint32_t prog[7] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/2),
    enc_agg(kOpSumBigint, /*reg=*/0, /*agg=*/0),
    enc_op(kOpSkip, /*count=*/4),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0),
    0xFFFFFFFFu, 0xFFFFFFFFu,
    enc_agg(kOpSumBigint, /*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T79d case_arm_negative_const_rejects", prog, 7,
                  JIT_BRIDGE_TYPE_MISMATCH, 6, kOpSumBigint);
}

/* ------------------------------------------------------------------ */
/* ronsql_jit item 13 — COUNT over a string column: presence-only load */
/* (col | NDB_JIT_COL_PRESENCE_FLAG 0x4000) + COUNT, NB-converted.     */
/* ------------------------------------------------------------------ */

/* T80a: dd_dtwide's shape — `LoadCol VARCHAR; Count`. The load becomes
 * the presence-only OP_LOAD_COL_NDB and nb_convert_loads turns it into
 * the NB form (col moves to b, the null-branch target to c = the op
 * after the COUNT), so NULL rows skip the COUNT natively. */
static void test_str_count_presence_load(void) {
  const char *name = "T80a str_count_presence_load";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* [0]LOAD_NB(presence) [1]COUNT [2]tail EXIT. */
  if (!expect_accepted(name, prog, 2, &p, /*expected_n_ops=*/3)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3u | 0x4000u)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  mark_pass(name);
}

/* T80b: COUNT + MIN over the same string column — presence load, the
 * COUNT, then the fused MINMAX (never between the load and the COUNT:
 * the null branch lands on the first non-reader after the COUNT). */
static void test_str_count_and_min(void) {
  const char *name = "T80b str_count_and_min";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_count(/*reg=*/0, /*agg=*/0),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD_NB(c=2) [1]COUNT [2]MINMAX_STR(min agg1) [3]EXIT. */
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 3)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  mark_pass(name);
}

/* T80c: MAX before COUNT on the wire — the emission order is still
 * presence load, COUNT, MINMAX (the max bit set), and a jump resolving
 * onto either consumed word lands on its own op. */
static void test_str_max_then_count(void) {
  const char *name = "T80c str_max_then_count";
  uint32_t prog[3] = {
    enc_load_col(NDB_TYPE_CHAR, /*reg=*/0, /*col=*/4),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 3, &p, /*expected_n_ops=*/4)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 4u | 0x4000u)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 0x101)) return;
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* GL Part B (2026-09-03) — BIGUNSIGNED compare mode: U64 imports /   */
/* linked loads route the compare through the typed helper with the   */
/* per-side unsigned flags (bit 6 left, bit 7 right) — the            */
/* interpreter's compareTypedRegs lattice.                             */
/* ------------------------------------------------------------------ */

/* T81a: the corpus shape — GREATEST(bigint_linked, biguns_linked) —
 * cte_scalar / gl_v6's `GREATEST(x, COUNT(..))`: BIGINT r0, BIGUNSIGNED
 * r1, imports, GE, trellis, Mov(0,1), Sum(r0). The compare is the typed
 * helper with ONLY the right-u64 flag (0x80); after the Mov r0 is U64
 * so the Sum lowers to SUM_U64_CHECKED, and the trellis merge is
 * int-class on both paths. */
static void test_u64_gl_fast_path(void) {
  const char *name = "T81a u64_gl_fast_path";
  uint32_t prog[14] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0x8000),
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/1, /*col=*/0x8001),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_rar(0, 1),
    enc_emb_rar(1, 2),
    enc_emb_branch_reg_reg(EMB_BRANCH_GE_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 1),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_2reg(kOpMov, /*dst=*/0, /*src=*/1),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* loads(2) + imports(2) + BRANCH_F64(typed) + 2x(LC16+JUMP) + Mov +
   * SUM_U64_CHECKED + tail EXIT + OVERFLOW_EXIT = 13. */
  if (!expect_accepted(name, prog, 14, &p, /*expected_n_ops=*/13)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[4].imm != (int64_t)0xA985) {  /* GE=5 | right-u64 0x80 | r9,r10 */
    mark_fail(name, "arg=%llx, want a985",
              (unsigned long long)p.ops[4].imm);
    return;
  }
  if (!expect_op_field(name, &p, 10, "kind", p.ops[10].kind,
                       OP_SUM_U64_CHECKED)) return;
  mark_pass(name);
}

/* T81b: op-44 BIGUNSIGNED linked load compared with a BIGINT linked
 * load — left-u64 flag only (0x40). */
static void test_u64_linked_compare(void) {
  const char *name = "T81b u64_linked_compare";
  uint32_t prog[8] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGUNSIGNED),
    enc_emb_rlc(/*dst=*/2, /*pos=*/1, NDB_TYPE_BIGINT),
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!expect_accepted(name, prog, 8, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[2].imm != (int64_t)0xA942) {  /* LT=2 | left-u64 0x40 | r9,r10 */
    mark_fail(name, "arg=%llx, want a942",
              (unsigned long long)p.ops[2].imm);
    return;
  }
  mark_pass(name);
}

/* T81c: a DATETIME2 outer register (U64 track, but a PACKED temporal —
 * the unsigned-compare ordering of the pack is unproven) still rejects
 * at the import. */
static void test_u64_pack_import_reject(void) {
  uint32_t prog[3] = {
    /* Type 32 needs the wide encoding (bit 20 carries type bit 5). */
    enc_load_col_wide(NDB_TYPE_DATETIME2, /*reg=*/0, /*col=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/1),
    enc_emb_rar(0, 1),
  };
  assert_rejected("T81c u64_pack_import_reject", prog, 3,
                  JIT_BRIDGE_TYPE_MISMATCH, 2, EMB_READ_AGG_REG_TO_REG);
}

/* T81d: embedded arithmetic over a U64-marked register rejects (the
 * ARITH_FB stencil is signed i64; same policy as F64 operands). */
static void test_u64_arith_operand_reject(void) {
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/0, /*col=*/0),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_rar(0, 1),
    enc_emb_load_const16(/*reg=*/2, /*val=*/5),
    enc_emb_arith(EMB_ADD_REG_REG, /*dst=*/3, /*src1=*/1, /*src2=*/2),
  };
  assert_rejected("T81d u64_arith_operand_reject", prog, 5,
                  JIT_BRIDGE_TYPE_MISMATCH, 4, EMB_ADD_REG_REG);
}

/* T81e: DOUBLE import vs BIGUNSIGNED import — both flags set on their
 * sides (0x10 left-f64, 0x80 right-u64): the helper converts the
 * unsigned side to double as UNSIGNED (compareTypedRegs' float arm). */
static void test_f64_vs_u64_import(void) {
  const char *name = "T81e f64_vs_u64_import";
  uint32_t prog[10] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_load_col(NDB_TYPE_BIGUNSIGNED, /*reg=*/1, /*col=*/1),
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_rar(0, 1),
    enc_emb_rar(1, 2),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, (626u << 16)),
    enc_emb_load_const16(/*reg=*/3, /*val=*/0),
    enc_emb_write_output(/*reg=*/3, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  /* loads(2) + imports(2) + BRANCH_F64 + EXIT(refuse) + LC16 + JUMP +
   * tail EXIT = 9. */
  if (!expect_accepted(name, prog, 10, &p, /*expected_n_ops=*/9)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind,
                       OP_BRANCH_F64)) return;
  if (p.ops[4].imm != (int64_t)0xA994) {  /* GT=4 | 0x10 | 0x80 | r9,r10 */
    mark_fail(name, "arg=%llx, want a994",
              (unsigned long long)p.ops[4].imm);
    return;
  }
  mark_pass(name);
}

/* ORDER BY/LIMIT must preserve the row SUM and its NULL/overflow exits,
 * including LIMIT 0: truncation belongs to the CTE owner after merging. */
static void test_cte_order_limit_metadata(void) {
  const uint32_t order_flags[] = {
    (1u << 25) | (1u << 24), /* aggregate DESC */
    (1u << 25),             /* aggregate ASC */
    (1u << 24),             /* group key DESC */
    0                       /* group key ASC */
  };
  const uint32_t limits[] = {2, 1, 0, 0x03FFFFFFu};
  for (unsigned i = 0; i < 4; i++) {
    char name[64];
    snprintf(name, sizeof(name), "cte_order_limit_metadata_%u", i);
    uint32_t prog[] = {
      enc_load_col(NDB_TYPE_BIGINT, 0, 2),
      enc_sum(0, 0),
      enc_op(kOpOrderBy, order_flags[i]),
      enc_op(kOpLimit, limits[i]),
    };
    Program p;
    if (!expect_accepted_ex(name, prog, 4, 1, &p, 4)) return;
    if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                         OP_LOAD_COL_NDB_NB)) return;
    if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 2)) return;
    if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                         OP_SUM_BIGINT_CHECKED)) return;
    if (!expect_op_field(name, &p, 1, "d", p.ops[1].d, 3)) return;
    if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                         OP_EXIT)) return;
    if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                         OP_OVERFLOW_EXIT)) return;
    mark_pass(name);
  }
}

/* kOpGroupKeySubstr (the SUBSTRING a GROUP BY key is of its column) is
 * declarative: the interpreter applies it when it builds the group key,
 * before the compiled program runs.  The words must lower to nothing,
 * after the instructions, where NdbAggregator writes them, and before
 * them: the program with them gives the ops of the program without. */
static void test_group_key_substr_metadata(void) {
  const char *name = "group_key_substr_metadata";
  const uint32_t with_words[] = {
    enc_op(kOpGroupKeySubstr, (0u << 25) | (1u << 16) | 3u),  /* pos 3 */
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_sum(0, 0),
    enc_op(kOpGroupKeySubstr, (0u << 25) | (0u << 16) | 1u),  /* pos 1 */
    enc_op(kOpGroupKeySubstr, (1u << 25) | (0u << 16) | 2u),  /* len 2 */
  };
  const uint32_t without_words[] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_sum(0, 0),
  };
  Program p;
  Program q;
  if (!expect_accepted_ex(name, without_words, 2, 1, &q, 4)) return;
  if (!expect_accepted_ex(name, with_words, 5, 1, &p, 4)) return;
  for (unsigned i = 0; i < p.n_ops; i++) {
    if (p.ops[i].kind != q.ops[i].kind || p.ops[i].a != q.ops[i].a ||
        p.ops[i].b != q.ops[i].b || p.ops[i].c != q.ops[i].c ||
        p.ops[i].d != q.ops[i].d || p.ops[i].imm != q.ops[i].imm) {
      mark_fail(name, "op %u differs from the program without the words",
                i);
      return;
    }
  }
  mark_pass(name);
}

/* kOpGroupKeyExtract (RONDB-1124: the year of the date in a GROUP BY
 * column as its key) is declarative like kOpGroupKeySubstr.  The word
 * must lower to nothing, after the instructions, where NdbAggregator
 * writes it, and before them. */
static void test_group_key_extract_metadata(void) {
  const char *name = "group_key_extract_metadata";
  const uint32_t with_words[] = {
    enc_op(kOpGroupKeyExtract, (1u << 16) | 1u),  /* column 1, YEAR */
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_sum(0, 0),
    enc_op(kOpGroupKeyExtract, (0u << 16) | 1u),  /* column 0, YEAR */
  };
  const uint32_t without_words[] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_sum(0, 0),
  };
  Program p;
  Program q;
  if (!expect_accepted_ex(name, without_words, 2, 1, &q, 4)) return;
  if (!expect_accepted_ex(name, with_words, 4, 1, &p, 4)) return;
  if (p.n_ops != q.n_ops) {
    mark_fail(name, "%u ops, the program without the words has %u",
              (unsigned)p.n_ops, (unsigned)q.n_ops);
    return;
  }
  for (unsigned i = 0; i < p.n_ops; i++) {
    if (p.ops[i].kind != q.ops[i].kind || p.ops[i].a != q.ops[i].a ||
        p.ops[i].b != q.ops[i].b || p.ops[i].c != q.ops[i].c ||
        p.ops[i].d != q.ops[i].d || p.ops[i].imm != q.ops[i].imm) {
      mark_fail(name, "op %u differs from the program without the words",
                i);
      return;
    }
  }
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* ronsql_jit item 15 — kOpAvg: typed SUM into the visible dst slot +   */
/* COUNT into the hidden companion slot n_visible + ordinal.            */
/* ------------------------------------------------------------------ */

/* T83a: the rebase's first sighting — `LoadCol BIGINT r0; kOpAvg r0 ->
 * slot 0` with one visible slot: SUM_BIGINT_CHECKED(0) + COUNT(1); the
 * load NB-converts with its null branch past BOTH (target = op 3). */
static void test_avg_bigint_single(void) {
  const char *name = "T83a avg_bigint_single";
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/2),
    enc_agg(kOpAvg, /*reg=*/0, /*agg=*/0),
  };
  Program p;
  /* LOAD_NB + SUM + COUNT + EXIT + OVERFLOW_EXIT = 5. */
  if (!expect_accepted_ex(name, prog, 2, /*n_visible=*/1, &p, 5)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 3)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 1, "a", p.ops[1].a, 0)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 1)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 1)) return;
  mark_pass(name);
}

/* T83b: two AVGs around a plain SUM, three visible slots — the hidden
 * slots are 3 and 4 in program order; the DOUBLE AVG sums as SUM_F64. */
static void test_avg_two_with_sum(void) {
  const char *name = "T83b avg_two_with_sum";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_DOUBLE, /*reg=*/0, /*col=*/0),
    enc_agg(kOpAvg, /*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
    enc_agg(kOpAvg, /*reg=*/1, /*agg=*/2),
  };
  Program p;
  /* LOAD + SUM_F64 + COUNT(3) + LOAD + SUM + SUM + COUNT(4) + EXIT +
   * OVERFLOW_EXIT = 9. */
  if (!expect_accepted_ex(name, prog, 5, /*n_visible=*/3, &p, 9)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_SUM_F64)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 2, "a", p.ops[2].a, 3)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind,
                       OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 5, "a", p.ops[5].a, 2)) return;
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind,
                       OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 6, "a", p.ops[6].a, 4)) return;
  mark_pass(name);
}

/* T83c: without a visible count (the plain translate = standalone and
 * multi-leaf callers) kOpAvg keeps the whole-program fallback. */
static void test_avg_no_visible_count_rejects(void) {
  uint32_t prog[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_agg(kOpAvg, 0, 0),
  };
  assert_rejected("T83c avg_no_visible_count_rejects", prog, 2,
                  JIT_BRIDGE_UNSUPPORTED_OP, 1, kOpAvg);
}

/* T83d: the hidden slot must fit BC_MAX_ACCS — 32 visible slots leave
 * no room; a dst at or past the visible count is malformed; a second
 * AVG on the same dst mirrors Init's duplicate rejection. */
static void test_avg_slot_bounds(void) {
  uint32_t full[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_agg(kOpAvg, 0, 0),
  };
  assert_rejected_ex("T83d avg_hidden_past_cap", full, 2, /*n_visible=*/32,
                     JIT_BRIDGE_REG_OUT_OF_RANGE, 1, kOpAvg);
  uint32_t oor[2] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_agg(kOpAvg, 0, /*agg=*/1),
  };
  assert_rejected_ex("T83d avg_dst_past_visible", oor, 2, /*n_visible=*/1,
                     JIT_BRIDGE_REG_OUT_OF_RANGE, 1, kOpAvg);
  uint32_t dup[3] = {
    enc_load_col(NDB_TYPE_BIGINT, 0, 2),
    enc_agg(kOpAvg, 0, 0),
    enc_agg(kOpAvg, 0, 0),
  };
  assert_rejected_ex("T83d avg_duplicate_dst", dup, 3, /*n_visible=*/1,
                     JIT_BRIDGE_REG_OUT_OF_RANGE, 2, kOpAvg);
}

/* ---- ronsql_jit item 16: non-adjacent string consumers (2026-09-09) ---- */

/* T84a: COUNT(s), SUM(i), MAX(s) — RonSQL's feature-store SELECT-list
 * shape. The MAX reads the string register after another load and an
 * aggregate; it lowers to the fused MINMAX where it occurs. */
static void test_str_deferred_max_after_numeric(void) {
  const char *name = "T84a str_deferred_max_after_numeric";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_count(/*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]LOAD_NB(presence) [1]COUNT [2]LOAD_NB(int) [3]SUM_CHECKED
   * [4]MINMAX_STR(max agg2) [5]EXIT [6]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 0, "b", p.ops[0].b, 3u | 0x4000u)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind, OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_SUM_BIGINT_CHECKED)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 4, "b", p.ops[4].b, 3)) return;
  if (!expect_op_field(name, &p, 4, "c", p.ops[4].c, 0x100u | 2u)) return;
  mark_pass(name);
}

/* T84b: MIN(s), SUM(i), MAX(s) — an adjacent consumer AND a deferred one. */
static void test_str_adjacent_then_deferred(void) {
  const char *name = "T84b str_adjacent_then_deferred";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_LONGVARCHAR, /*reg=*/0, /*col=*/9),
    enc_agg(kOpMin, /*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]MINMAX_STR(min agg0) [1]LOAD_NB [2]SUM_CHECKED [3]MINMAX_STR(max agg2)
   * [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 0, "c", p.ops[0].c, 0)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 3, "b", p.ops[3].b, 9)) return;
  if (!expect_op_field(name, &p, 3, "c", p.ops[3].c, 0x100u | 2u)) return;
  mark_pass(name);
}

/* T84c: MAX(s), SUM(i), COUNT(s) — a deferred COUNT gets its own presence
 * load right before it, null-branching over just that COUNT. Before item
 * 16 the generic kOpCount handler emitted a bare OP_COUNT_BIGINT for the
 * poisoned string register (no type check, no presence load), which
 * counted NULL rows — the ronsql_string_agg_interleaved mirror recorded
 * cnt_s 4 instead of 2 for exactly this query. */
static void test_str_deferred_count(void) {
  const char *name = "T84c str_deferred_count";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/1),
    enc_count(/*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]MINMAX_STR [1]LOAD_NB(int) [2]SUM_CHECKED [3]LOAD_NB(presence, c=5)
   * [4]COUNT(agg2) [5]EXIT [6]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/7)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_LOAD_COL_NDB_NB)) return;
  if (!expect_op_field(name, &p, 3, "b", p.ops[3].b, 3u | 0x4000u)) return;
  if (!expect_op_field(name, &p, 3, "c", p.ops[3].c, 5)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_COUNT_BIGINT)) return;
  if (!expect_op_field(name, &p, 4, "a", p.ops[4].a, 2)) return;
  mark_pass(name);
}

/* T84d: a string load with NO adjacent consumer used to reject; now it
 * emits nothing and the later MAX carries the column. */
static void test_str_load_without_adjacent_consumer(void) {
  const char *name = "T84d str_load_without_adjacent_consumer";
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/1),
  };
  Program p;
  /* [0]LOAD_NB(int) [1]SUM_CHECKED [2]MINMAX_STR(max agg1) [3]EXIT [4]OVF. */
  if (!expect_accepted(name, prog, 4, &p, /*expected_n_ops=*/5)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 2, "b", p.ops[2].b, 3)) return;
  mark_pass(name);
}

/* T84e: kOpMov carries the string column to the copy. */
static void test_str_mov_propagates_column(void) {
  const char *name = "T84e str_mov_propagates_column";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_2reg(kOpMov, /*dst=*/1, /*src=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/2, /*col=*/1),
    enc_sum(/*reg=*/2, /*agg=*/0),
    enc_agg(kOpMax, /*reg=*/1, /*agg=*/1),
  };
  Program p;
  /* [0]MOV [1]LOAD_NB [2]SUM_CHECKED [3]MINMAX_STR(b=3) [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind, OP_MINMAX_STR_NDB)) return;
  if (!expect_op_field(name, &p, 3, "b", p.ops[3].b, 3)) return;
  mark_pass(name);
}

/* T84f: any OTHER reader of a string register still rejects the program. */
static void test_str_deferred_sum_still_rejects(void) {
  uint32_t prog[4] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),
    enc_sum(/*reg=*/1, /*agg=*/0),
    enc_sum(/*reg=*/0, /*agg=*/1),
  };
  assert_rejected("T84f str_deferred_sum_still_rejects", prog, 4,
                  JIT_BRIDGE_TYPE_MISMATCH, /*word=*/3, kOpSumBigint);
}

/* T84g: redefining the register with an integer load ends the string
 * association — the later MAX is an integer MAX on the new value. */
static void test_str_register_redefined(void) {
  const char *name = "T84g str_register_redefined";
  uint32_t prog[5] = {
    enc_load_col(NDB_TYPE_VARCHAR, /*reg=*/0, /*col=*/3),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/1),
    enc_sum(/*reg=*/0, /*agg=*/1),
    enc_agg(kOpMax, /*reg=*/0, /*agg=*/2),
  };
  Program p;
  /* [0]MINMAX_STR [1]LOAD_NB(int r0) [2]SUM_CHECKED [3]<int max> [4]EXIT [5]OVF. */
  if (!expect_accepted(name, prog, 5, &p, /*expected_n_ops=*/6)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_MINMAX_STR_NDB)) return;
  if (p.ops[3].kind == OP_MINMAX_STR_NDB) {
    mark_fail(name, "op[3] is a string MINMAX; the register was redefined as BIGINT");
    return;
  }
  mark_pass(name);
}

/* ------------------------------------------------------------------ */
/* ROWID row guard: RonSQL's COUNT(*) of a SELECT-list subquery whose */
/* table has no column COUNT can use reads ROWID in an embedded       */
/* program and null-tests it. A real row's ROWID is never NULL and    */
/* NULL-extended rows never run JIT code, so the read emits nothing   */
/* while the register's value stays unread.                           */
/* ------------------------------------------------------------------ */
#define EMB_ROWID_ATTR 0xFFF6u

/* Translate and require OK, without pinning the op count. */
static int translate_ok(const char *name, const uint32_t *prog,
                        uint32_t n_words, Program *p) {
  JitBridgeError err;
  JitBridgeReason r = ndb_jit_bridge_translate(prog, n_words, p, &err);
  if (r != JIT_BRIDGE_OK) {
    mark_fail(name, "expected OK, got reason=%d (offending_word=%u op=%u)",
              r, err.offending_word, err.offending_op);
    return 0;
  }
  return 1;
}

static int count_op_kind(const Program *p, unsigned kind) {
  int n = 0;
  for (uint16_t i = 0; i < p->n_ops; i++) {
    if (p->ops[i].kind == kind) n++;
  }
  return n;
}

/* T60g: the guard exactly as RonSQLPreparer emits it:
 *   outer: 0-2 LoadConst BIGUNSIGNED 1 -> r0
 *          3   EmbeddedInterp(6)
 *            emb 0 LC16 r2, 0
 *                1 READ_ATTR ROWID -> r1
 *                2 BRANCH_REG_EQ_NULL r1, +2   (-> 4)
 *                3 LC16 r2, 1
 *                4 WRITE_INTERPRETER_OUTPUT r2, 0
 *                5 EXIT_OK
 *          10  SetRegNull r0
 *          11  Count r0, agg0
 * The read emits no load, the guard folds, and the output block's
 * jump (skip 1) passes SetRegNull to land on COUNT. */
static void test_rowid_guard_accept(void) {
  const char *name = "T60g rowid_guard_accept";
  uint32_t prog[12] = {
    enc_load_const(NDB_TYPE_BIGUNSIGNED, /*reg=*/0),
    0x00000001u, 0x00000000u,
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_read_attr(EMB_ROWID_ATTR, /*reg=*/1),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/2, /*val=*/1),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_op(kOpSetRegNull, 0),
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!translate_ok(name, prog, 12, &p)) return;
  if (count_op_kind(&p, OP_LOAD_COL_NDB) != 0 ||
      count_op_kind(&p, OP_LOAD_COL_NDB_NB) != 0) {
    mark_fail(name, "the ROWID read emitted a column load");
    return;
  }
  if (count_op_kind(&p, OP_JUMP) != 1) {
    mark_fail(name, "%d OP_JUMPs, want 1 (the output block's)",
              count_op_kind(&p, OP_JUMP));
    return;
  }
  uint16_t j = 0;
  while (p.ops[j].kind != OP_JUMP) j++;
  if (p.ops[j].c >= p.n_ops) {
    mark_fail(name, "jump target %u past %u ops", (unsigned)p.ops[j].c,
              (unsigned)p.n_ops);
    return;
  }
  if (!expect_op_field(name, &p, p.ops[j].c, "kind",
                       p.ops[p.ops[j].c].kind, OP_COUNT_BIGINT)) return;
  if (count_op_kind(&p, OP_SET_REG_NULL_FB) != 1) {
    mark_fail(name, "SetRegNull did not lower to OP_SET_REG_NULL_FB");
    return;
  }
  mark_pass(name);
}

/* T60h: the guard with BRANCH_REG_NE_NULL: always taken on a JIT row,
 * so it lowers to a jump to its target. */
static void test_rowid_ne_null_jump(void) {
  const char *name = "T60h rowid_ne_null_jump";
  uint32_t prog[7] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_read_attr(EMB_ROWID_ATTR, /*reg=*/1),
    enc_emb_branch_reg_ne_null(/*reg=*/1, /*offset=*/2),   /* -> 3 */
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  Program p;
  if (!translate_ok(name, prog, 7, &p)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind, OP_JUMP))
    return;
  if (p.ops[0].c >= p.n_ops) {
    mark_fail(name, "jump target %u past %u ops", (unsigned)p.ops[0].c,
              (unsigned)p.n_ops);
    return;
  }
  if (!expect_op_field(name, &p, p.ops[0].c, "kind",
                       p.ops[p.ops[0].c].kind, OP_LOAD_CONST_UINT16))
    return;
  mark_pass(name);
}

/* T60i: a ROWID whose VALUE is read (by a compare) has no lowering:
 * rejected at the READ_ATTR as before. */
static void test_rowid_value_read_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_read_attr(EMB_ROWID_ATTR, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 0, 1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T60i rowid_value_read_reject", prog, 5,
                  JIT_BRIDGE_REG_OUT_OF_RANGE, 1, EMB_READ_ATTR);
}

/* T60j: the ROWID value reaches the output block's WRITE: rejected. */
static void test_rowid_value_written_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_read_attr(EMB_ROWID_ATTR, /*reg=*/2),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T60j rowid_value_written_reject", prog, 4,
                  JIT_BRIDGE_REG_OUT_OF_RANGE, 1, EMB_READ_ATTR);
}

/* T60k: other pseudo columns stay rejected, guarded or not. */
static void test_other_pseudo_read_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_read_attr(EMB_PSEUDO_ATTR_FIRST, /*reg=*/1),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/1),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
  };
  assert_rejected("T60k other_pseudo_read_reject", prog, 4,
                  JIT_BRIDGE_REG_OUT_OF_RANGE, 1, EMB_READ_ATTR);
}

/* ------------------------------------------------------------------ */
/* K-1 (RONDB-1124): an instruction reads only registers that every   */
/* path to it loaded.  The interpreter fails a row that reads one it  */
/* did not load (AggInterpreterBase m_loaded_regs); the JIT register  */
/* file is zeroed per row and would give 0, so the bridge rejects     */
/* such a program (JIT_BRIDGE_REG_NOT_LOADED) and it runs on the      */
/* interpreter.                                                       */
/* ------------------------------------------------------------------ */

/* T85a: a register nothing writes. */
static void test_reg_never_loaded_reject(void) {
  uint32_t prog[1] = { enc_sum(/*reg=*/0, /*agg=*/0) };
  assert_rejected("T85a reg_never_loaded_reject", prog, 1,
                  JIT_BRIDGE_REG_NOT_LOADED, 0, kOpSumBigint);
}

/* T85b: kOpSkip over the only load (testSpjMalformed P-32).  The load
 * is dead code; the Sum is reached only by the jump, whose state has
 * no load. */
static void test_skip_over_load_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpSkip, /*count=*/3),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T85b skip_over_load_reject", prog, 5,
                  JIT_BRIDGE_REG_NOT_LOADED, 4, kOpSumBigint);
}

/* T85c: a CASE whose second arm does not load the register the Sum
 * after the arms reads.  Output 0 lands on arm 0 (word 10), which
 * loads r0 and skips arm 1; output 2 lands on arm 1 (word 12), which
 * loads r1 only.  The Sum (word 13) is reached from both. */
static void test_case_arm_without_load_reject(void) {
  uint32_t prog[14] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_load_const16(/*reg=*/1, /*val=*/1),
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 2),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),   /* arm 0 */
    enc_op(kOpSkip, /*count=*/1),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/1, /*col=*/1),   /* arm 1 */
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T85c case_arm_without_load_reject", prog, 14,
                  JIT_BRIDGE_REG_NOT_LOADED, 13, kOpSumBigint);
}

/* T85d: T85c with arm 1 loading r0 too — accepted.  2xLC16 + BRANCH_LT
 * + 2x(LC16+JUMP) + arm 0 (load, Skip-JUMP) + arm 1 (load) + SUM +
 * tail (2) = 13 ops. */
static void test_case_arms_both_load_accept(void) {
  uint32_t prog[14] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_load_const16(/*reg=*/1, /*val=*/1),
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),
    enc_emb_branch_reg_reg(EMB_BRANCH_LT_REG_REG, 1, 2, /*offset=*/4),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(3, 2),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),   /* arm 0 */
    enc_op(kOpSkip, /*count=*/1),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/1),   /* arm 1 */
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_accepted("T85d case_arms_both_load_accept", prog, 14,
                  /*expected_n_ops=*/13);
}

/* T85e: an embedded READ_AGG_REG_TO_REG of an outer register nothing
 * loaded (Dbtup's handleReadAggRegToReg fails such a row). */
static void test_import_unloaded_reg_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/4),
    enc_emb_rar(/*src_outer=*/0, /*dst_emb=*/1),
    enc_emb_load_const16(3, 0),
    enc_emb_write_output(3, 0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T85e import_unloaded_reg_reject", prog, 5,
                  JIT_BRIDGE_REG_NOT_LOADED, 1, EMB_READ_AGG_REG_TO_REG);
}

/* ------------------------------------------------------------------ */
/* RONDB-1124: interpreter output 0.  AggInterpreter and              */
/* JoinAggInterpreter clear output 0 before an embedded block, and    */
/* fail the row with 1872 when the block ends by EXIT_OK without      */
/* having written it, or runs past its last word.  The bridge emits   */
/* nothing for EXIT_OK and lets the row run on into the outer         */
/* program, so the JIT counted such a row; now such a block rejects   */
/* (JIT_BRIDGE_EMBEDDED_NO_OUTPUT) and the program runs on the        */
/* interpreter.  T13 is the empty block.                              */
/* ------------------------------------------------------------------ */

/* T86a: the leaf of testSpjMalformed P-40.  A NULL linked value goes
 * on to the output block (the guard's edge), a value reaches the
 * EXIT_OK at emb pc 2 without output 0: the interpreter fails the
 * row, the JIT counted it. */
static void test_exit_ok_without_output_reject(void) {
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/6),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGINT),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/2),   /* -> 3 */
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/0, /*val=*/0),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T86a exit_ok_without_output_reject", prog, 11,
                  JIT_BRIDGE_EMBEDDED_NO_OUTPUT, 3, EMB_EXIT_OK);
}

/* T86b: T86a with an output block on the value path too: a value
 * goes on to the COUNT (output 0), a NULL skips the rest of the row
 * (output 0xFFFF).  Every path writes output 0: compiled.  The guard
 * of the linked register folds; a NULL takes the per-row fallback in
 * the load's helper.  [0]LOAD_LINKED_COL [1]LC16 [2]JUMP(->5)
 * [3]LC16 [4]JUMP(->tail) [5]LOAD_CONST [6]COUNT [7]tail EXIT. */
static void test_every_path_writes_output_accept(void) {
  const char *name = "T86b every_path_writes_output_accept";
  uint32_t prog[13] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGINT),
    enc_emb_branch_reg_eq_null(/*reg=*/1, /*offset=*/4),   /* -> 5 */
    enc_emb_load_const16(/*reg=*/0, /*val=*/0),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/0, /*val=*/0xFFFF),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 13, &p, /*expected_n_ops=*/8)) return;
  if (!expect_op_field(name, &p, 0, "kind", p.ops[0].kind,
                       OP_LOAD_LINKED_COL)) return;
  if (!expect_op_field(name, &p, 1, "kind", p.ops[1].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 2, "kind", p.ops[2].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 2, "c", p.ops[2].c, 5)) return;
  if (!expect_op_field(name, &p, 4, "kind", p.ops[4].kind, OP_JUMP)) return;
  if (!expect_op_field(name, &p, 4, "c", p.ops[4].c, 7)) return;
  if (!expect_op_field(name, &p, 6, "kind", p.ops[6].kind,
                       OP_COUNT_BIGINT)) return;
  mark_pass(name);
}

/* T86c: a CASE whose THEN branch (emb pc 2) lands on the EXIT_OK of
 * the THEN output block (pc 8), past its WRITE.  On that path the
 * interpreter fails the row; the JIT took the branch to the op after
 * the block (arm 0).  The ELSE path is a whole output block. */
static void test_case_branch_past_write_reject(void) {
  uint32_t prog[14] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/9),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/6),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),             /* ELSE */
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/2, /*val=*/2),             /* THEN */
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/3, /*col=*/2),   /* arm 0 */
    enc_op(kOpSkip, /*count=*/1),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/3, /*col=*/3),   /* arm 1 */
    enc_sum(/*reg=*/3, /*agg=*/0),
  };
  assert_rejected("T86c case_branch_past_write_reject", prog, 14,
                  JIT_BRIDGE_EMBEDDED_NO_OUTPUT, 9, EMB_EXIT_OK);
}

/* T86d: a WRITE_INTERPRETER_OUTPUT that EXIT_OK does not follow.  The
 * JIT takes output 0 at the WRITE (its jump); the interpreter goes on
 * to the EXIT_REFUSE and drops the row. */
static void test_write_not_before_exit_ok_reject(void) {
  uint32_t prog[6] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T86d write_not_before_exit_ok_reject", prog, 6,
                  JIT_BRIDGE_EMBEDDED_NO_OUTPUT, 2,
                  EMB_WRITE_INTERP_OUTPUT);
}

/* T86e: a block whose last instruction falls through past its end
 * (the THEN path after LC16 at emb pc 4).  The interpreter fails the
 * row (ZOUTSIDE_OF_PROGRAM_ERROR); the JIT went on into the SUM.  The
 * reject names the block's header word. */
static void test_block_falls_off_end_reject(void) {
  uint32_t prog[8] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/5),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T86e block_falls_off_end_reject", prog, 8,
                  JIT_BRIDGE_EMBEDDED_NO_OUTPUT, 0, kOpEmbeddedInterp);
}

/* ------------------------------------------------------------------ */
/* RONDB-1124: embedded registers written on every path.  The         */
/* interpreter starts an embedded block with its eight registers      */
/* NULL; the JIT's are 0.  A BRANCH_REG_EQ_NULL of a register no      */
/* write reached is taken on the interpreter, while the bridge folds  */
/* it (never taken), and a compare of one fails the row there         */
/* (ZREGISTER_INIT_ERROR) while the JIT compares 0.  Such a program   */
/* now rejects (JIT_BRIDGE_REG_NOT_LOADED), as K-1 rejects a read of  */
/* an outer register that a path does not load.                      */
/* ------------------------------------------------------------------ */

/* T86f: the guard of a register one path does not write.  A linked
 * value of 7 branches (emb pc 2) past the LC16 of r3, so at the guard
 * (pc 4) r3 is NULL on the interpreter, which takes the guard to the
 * STOP block and skips the row; the JIT folded the guard and counted
 * the row.  testSpjMalformed P-51 runs it. */
static void test_guard_unwritten_reg_reject(void) {
  uint32_t prog[16] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/11),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGINT),
    enc_emb_load_const16(/*reg=*/2, /*val=*/7),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_branch_reg_eq_null(/*reg=*/3, /*offset=*/4),   /* -> 8 */
    enc_emb_load_const16(/*reg=*/0, /*val=*/0),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/0, /*val=*/0xFFFF),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T86f guard_unwritten_reg_reject", prog, 16,
                  JIT_BRIDGE_REG_NOT_LOADED, 5, EMB_BRANCH_REG_EQ_NULL);
}

/* T86g: T86f with r3 written on both paths (LC16 at emb pc 1, again
 * at pc 4): compiled, and the guard folds.  [0]LOAD_LINKED_COL
 * [1]LC16 [2]LC16 [3]BRANCH_EQ(->5) [4]LC16 [5]LC16 [6]JUMP [7]LC16
 * [8]JUMP [9]LOAD_CONST [10]COUNT [11]tail EXIT. */
static void test_guard_written_reg_accept(void) {
  const char *name = "T86g guard_written_reg_accept";
  uint32_t prog[17] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/12),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGINT),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_load_const16(/*reg=*/2, /*val=*/7),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/3, /*val=*/2),
    enc_emb_branch_reg_eq_null(/*reg=*/3, /*offset=*/4),   /* -> 9 */
    enc_emb_load_const16(/*reg=*/0, /*val=*/0),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_emb_load_const16(/*reg=*/0, /*val=*/0xFFFF),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  Program p;
  if (!expect_accepted(name, prog, 17, &p, /*expected_n_ops=*/12)) return;
  if (!expect_op_field(name, &p, 3, "kind", p.ops[3].kind,
                       OP_BRANCH_EQ_INT_INT)) return;
  if (!expect_op_field(name, &p, 3, "c", p.ops[3].c, 5)) return;
  if (!expect_op_field(name, &p, 5, "kind", p.ops[5].kind,
                       OP_LOAD_CONST_UINT16)) return;
  if (!expect_op_field(name, &p, 10, "kind", p.ops[10].kind,
                       OP_COUNT_BIGINT)) return;
  mark_pass(name);
}

/* T86h: a compare of a register one path does not write: for a linked
 * value of 7, r3 is NULL at the compare (emb pc 4), which fails the
 * row on the interpreter, while the JIT compared 0 with 7. */
static void test_compare_unwritten_reg_reject(void) {
  uint32_t prog[13] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_rlc(/*dst=*/1, /*pos=*/0, NDB_TYPE_BIGINT),
    enc_emb_load_const16(/*reg=*/2, /*val=*/7),
    enc_emb_branch_reg_reg(EMB_BRANCH_EQ_REG_REG, 1, 2, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/3, /*val=*/1),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 3, 2, /*offset=*/1),
    enc_emb_load_const16(/*reg=*/0, /*val=*/0),
    enc_emb_write_output(/*reg=*/0, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_const(NDB_TYPE_BIGINT, /*reg=*/0), 1u, 0u,
    enc_count(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T86h compare_unwritten_reg_reject", prog, 13,
                  JIT_BRIDGE_REG_NOT_LOADED, 5, EMB_BRANCH_GT_REG_REG);
}

/* T86i: BRANCH_REG_NE_NULL (lowered to an unconditional jump) of a
 * register nothing wrote: never taken on the interpreter. */
static void test_ne_null_unwritten_reg_reject(void) {
  uint32_t prog[6] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/5),
    enc_emb_branch_reg_ne_null(/*reg=*/4, /*offset=*/2),
    enc_emb_op_word(EMB_EXIT_REFUSE, 0),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T86i ne_null_unwritten_reg_reject", prog, 6,
                  JIT_BRIDGE_REG_NOT_LOADED, 1, EMB_BRANCH_REG_NE_NULL_OP);
}

/* ------------------------------------------------------------------ */
/* RONDB-1124: the value of output 0.  WRITE_INTERPRETER_OUTPUT       */
/* lowers to a jump by the LOAD_CONST16 of the linear path; a branch  */
/* that lands between that LOAD_CONST16 and the WRITE brings another  */
/* value, and the JIT took another CASE arm than the interpreter.     */
/* The WRITE must follow the LOAD_CONST16 of its register, and no     */
/* branch but a folded BRANCH_REG_EQ_NULL (T60g, the ROWID guard) may */
/* land on it; otherwise the program rejects (UNSUPPORTED_OP).        */
/* ------------------------------------------------------------------ */

/* T86j: the THEN branch (emb pc 3) lands on the WRITE (pc 5), where r2
 * is 3 (pc 2) on that path; the ELSE path loads 0 at pc 4.  The
 * interpreter writes 3 for a THEN row; the JIT jumped by 0. */
static void test_branch_onto_write_reject(void) {
  uint32_t prog[10] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/7),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_load_const16(/*reg=*/2, /*val=*/3),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/3, /*col=*/2),
    enc_sum(/*reg=*/3, /*agg=*/0),
  };
  assert_rejected("T86j branch_onto_write_reject", prog, 10,
                  JIT_BRIDGE_UNSUPPORTED_OP, 6, EMB_WRITE_INTERP_OUTPUT);
}

/* T86k: the branch lands on the LOAD_CONST16 of another register
 * (pc 5) between the LOAD_CONST16 of r2 (pc 4) and its WRITE (pc 6):
 * the WRITE does not follow the LOAD_CONST16 of its register. */
static void test_write_after_other_const_reject(void) {
  uint32_t prog[11] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/8),
    enc_emb_read_attr(/*attr_id=*/1, /*reg=*/0),
    enc_emb_load_const16(/*reg=*/1, /*val=*/5),
    enc_emb_load_const16(/*reg=*/2, /*val=*/3),
    enc_emb_branch_reg_reg(EMB_BRANCH_GT_REG_REG, 0, 1, /*offset=*/2),
    enc_emb_load_const16(/*reg=*/2, /*val=*/0),
    enc_emb_load_const16(/*reg=*/3, /*val=*/9),
    enc_emb_write_output(/*reg=*/2, /*out_idx=*/0),
    enc_emb_op_word(EMB_EXIT_OK, 0),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/4, /*col=*/2),
    enc_sum(/*reg=*/4, /*agg=*/0),
  };
  assert_rejected("T86k write_after_other_const_reject", prog, 11,
                  JIT_BRIDGE_UNSUPPORTED_OP, 7, EMB_WRITE_INTERP_OUTPUT);
}

/* ------------------------------------------------------------------ */
/* RONDB-1124: an instruction cut off at the end of its block.  The   */
/* DBTUP handlers read the operand words of such an instruction past  */
/* the end of the program; they now fail the row with                 */
/* ZOUTSIDE_OF_PROGRAM_ERROR.  The bridge checks the length of every  */
/* multi-word instruction it admits before it reads an operand word   */
/* and refuses a cut one as MALFORMED, naming the instruction word.   */
/* T10, T58d and T74e covered the outer kOpLoadConst, the DECIMAL     */
/* kOpLoadCol and the literal of BRANCH_MEM_OP_ARG; T87a-T87j cover   */
/* the others.  In an aggregation program the outer words after the   */
/* block are what such an instruction would have read.               */
/* ------------------------------------------------------------------ */

/* T87a: LOAD_CONST64 with one of its two constant words. */
static void test_emb_const64_cut_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    enc_emb_load_const64_hdr(/*reg=*/1),
    0x00000005u,               /* the low word; the high one is cut */
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T87a emb_const64_cut_reject", prog, 5,
                  JIT_BRIDGE_MALFORMED, 1, EMB_LOAD_CONST64);
}

/* T87b: LOAD_DOUBLE_CONST with neither of its two constant words. */
static void test_emb_double_const_cut_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/1),
    enc_emb_load_double_hdr(/*reg=*/1),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T87b emb_double_const_cut_reject", prog, 4,
                  JIT_BRIDGE_MALFORMED, 1, EMB_LOAD_DOUBLE_CONST);
}

/* T87c: a scan filter whose last instruction, a BRANCH_ATTR_NE_NULL,
 * has no attribute word.  The BRANCH_ATTR_EQ_NULL before it is whole
 * and branches to it. */
static void test_scan_filter_attr_null_cut_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_EQ_NULL, /*offset=*/2),
    enc_emb_attr_id(/*attrId=*/1),
    enc_emb_branch_attr_null(EMB_BRANCH_ATTR_NE_NULL, /*offset=*/1),
  };
  assert_scan_filter_rejected("T87c scan_filter_attr_null_cut_reject",
                              filter_prog, 3, JIT_BRIDGE_MALFORMED,
                              /*want_word=*/3, EMB_BRANCH_ATTR_NE_NULL);
}

/* T87d: a BRANCH_ATTR_OP_ARG without its length word. */
static void test_scan_filter_attr_op_arg_no_len_reject(void) {
  uint32_t filter_prog[1] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (4u << 12) | (1u << 16)),
  };
  assert_scan_filter_rejected("T87d scan_filter_attr_op_arg_no_len_reject",
                              filter_prog, 1, JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_OP_ARG);
}

/* T87e: a BRANCH_ATTR_OP_ARG whose length word gives 8 bytes, two
 * words, where one follows.  Its branch lands inside the filter, so
 * the length check refuses it. */
static void test_scan_filter_attr_op_arg_cut_reject(void) {
  uint32_t filter_prog[3] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ARG,
                    (3u << 6) | (4u << 12) | (2u << 16)),
    (1u << 16) | 8u,
    0x00000005u,
  };
  assert_scan_filter_rejected("T87e scan_filter_attr_op_arg_cut_reject",
                              filter_prog, 3, JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_OP_ARG);
}

/* T87f: a BRANCH_ATTR_OP_PARAM without its word 1. */
static void test_scan_filter_attr_op_param_cut_reject(void) {
  uint32_t filter_prog[1] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_PARAM,
                    (3u << 6) | (4u << 12) | (1u << 16)),
  };
  assert_scan_filter_rejected("T87f scan_filter_attr_op_param_cut_reject",
                              filter_prog, 1, JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_OP_PARAM);
}

/* T87g: a BRANCH_ATTR_OP_ATTR without its word 1. */
static void test_scan_filter_attr_op_attr_cut_reject(void) {
  uint32_t filter_prog[1] = {
    enc_emb_op_word(EMB_BRANCH_ATTR_OP_ATTR,
                    (3u << 6) | (2u << 12) | (1u << 16)),
  };
  assert_scan_filter_rejected("T87g scan_filter_attr_op_attr_cut_reject",
                              filter_prog, 1, JIT_BRIDGE_MALFORMED,
                              /*want_word=*/1, EMB_BRANCH_ATTR_OP_ATTR);
}

/* T87h: a BRANCH_MEM_OP_ARG without its length word. */
static void test_emb_branch_mem_no_len_reject(void) {
  uint32_t prog[4] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/1),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG,
                    (3u << 6) | (0u << 12) | (1u << 16)),
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T87h emb_branch_mem_no_len_reject", prog, 4,
                  JIT_BRIDGE_MALFORMED, 1, EMB_BRANCH_MEM_OP_ARG);
}

/* T87i: a BRANCH_MEM_OP_ARG_INLINE_TYPE without its type word and its
 * 8-byte literal: 5 words, 2 in the block. */
static void test_emb_branch_mem_inline_cut_reject(void) {
  uint32_t prog[5] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/2),
    enc_emb_op_word(EMB_BRANCH_MEM_OP_ARG_INLINE,
                    (3u << 6) | (0u << 12) | (1u << 16)),
    ((uint32_t)NDB_TYPE_BIGINT << 16) | 8u,   /* typeId, argLen=8 */
    enc_load_col(NDB_TYPE_BIGINT, /*reg=*/0, /*col=*/0),
    enc_sum(/*reg=*/0, /*agg=*/0),
  };
  assert_rejected("T87i emb_branch_mem_inline_cut_reject", prog, 5,
                  JIT_BRIDGE_MALFORMED, 1, EMB_BRANCH_MEM_OP_ARG_INLINE);
}

/* T87j: a kOpEmbeddedInterp whose block of 3 words runs past the
 * program, which has 1 word after it. */
static void test_embedded_block_cut_reject(void) {
  uint32_t prog[2] = {
    enc_op(kOpEmbeddedInterp, /*emb_len=*/3),
    enc_emb_op_word(EMB_EXIT_OK, 0),
  };
  assert_rejected("T87j embedded_block_cut_reject", prog, 2,
                  JIT_BRIDGE_MALFORMED, 0, kOpEmbeddedInterp);
}

int main(void) {
  printf("RONDB-1056 Phase 4 — bridge_tests\n");
  printf("=================================\n");

  test_empty_accept();
  test_simple_sum_accept();
  test_arithmetic_battery_accept();
  test_load_const_accept();
  test_load_col_255_accept();
  test_load_col_256_accept();
  test_load_col_4095_accept();
  test_load_col_4096_reject();
  test_embedded_interp_reject();
  test_div_reject();
  test_load_const_double_accept();
  test_load_const_unsupported_type_reject();
  test_load_const_truncated_reject();
  test_reg_oor_reject();
  test_set_reg_null_accept();
  test_embedded_empty_reject();
  test_embedded_attr_ne_null_accept();
  test_embedded_backward_reject();
  test_embedded_attr_max_accept();
  test_embedded_attr_pseudo_reject();
  test_embedded_attr_linked_flag_reject();
  test_embedded_too_large_reject();
  test_embedded_linked_ne_null_accept();
  test_embedded_linked_eq_null_accept();
  test_embedded_linked_backward_reject();
  test_embedded_linked_accept_path();
  test_embedded_case_skip_offset_accept();
  test_embedded_attr_target_oor_reject();
  test_embedded_linked_target_oor_reject();
  test_embedded_direct_linked_ne_null_lowering();
  test_embedded_direct_linked_eq_null_255_lowering();
  test_embedded_direct_linked_backward_reject();
  test_embedded_direct_linked_target_oor_reject();
  test_embedded_direct_attr_4095_lowering();
  test_embedded_direct_attr_4096_reject();
  test_embedded_direct_attr_linked_flag_reject();
  test_embedded_direct_attr_linked_last_reject();
  test_embedded_direct_attr_pseudo_reject();
  test_sum_result_indexes_accept();
  test_scan_filter_attr_ne_null_accept();
  test_scan_filter_linked_reject();
  test_scan_filter_write_output_reject();
  test_scan_filter_exit_ok_before_refuse_accept();
  test_scan_filter_captures_refuse_code();
  test_scan_filter_mixed_refuse_codes_reject();
  test_scan_filter_attr_op_arg_lower();
  test_scan_filter_attr_op_arg_like_accept();
  test_scan_filter_attr_op_arg_notlike_accept();
  test_scan_filter_attr_op_arg_mask_reject();
  test_scan_filter_attr_op_param_lower();
  test_scan_filter_attr_op_attr_lower();
  test_scan_filter_exit_ok_last_reject();
  test_count_lowering_accept();
  test_count_slot_oor_reject();
  test_case_condition_family_accept();
  test_load_const64_lowering();
  test_scan_filter_reg_ops_reject();
  test_reg_reg_backward_reject();
  test_skip_lowers_to_jump();
  test_min_max_lowering_accept();
  test_min_slot_oor_reject();
  test_double_family_lowering_accept();
  test_generic_div_f64_lowering_accept();
  test_type_mismatch_f64_into_i64_sum();
  test_type_mismatch_i64_into_f64_sum();
  test_type_mismatch_f64_into_i64_arith();
  test_type_mismatch_i64_into_f64_arith();
  test_mov_preserves_f64_accept();
  test_avg_double_shape_accept();
  test_embedded_invalidates_f64_reject();
  test_tracking_survives_embedded_block();
  test_u64_lowering_accept();
  test_u64_const_accept();
  test_u64_into_arith_reject();
  test_u64_mixed_acc_family_reject();
  test_u64_count_accept();
  test_mov_preserves_u64_accept();
  test_nb_expression_chain();
  test_nb_interleaved_degradation();
  test_nb_branch_in_range_degradation();
  test_nb_count_in_range();
  test_nb_reload_same_register();
  test_nb_f64_simple();
  test_nb_u64_simple();
  test_u64_arith_mixed_const();
  test_u64_arith_const_first();
  test_u64_arith_negative_const_reject();
  test_nnc_arith_stays_signed();
  test_dec_scale0_sum();
  test_dec_scale2_aggregates();
  test_dec_unsigned_scale0_sum();
  test_dec_truncated_reject();
  test_generic_sum_unknown_reject();
  test_dec_bad_info_reject();
  test_str_min_fusion();
  test_str_min_max_fusion();
  test_str_mixed_program();
  test_str_non_minmax_consumer_reject();
  test_str_dangling_load_reject();
  test_nb_case_guard_fusion();
  test_nb_case_guard_into_output_block();
  test_nb_case_guard_no_read_attr_fold();
  test_nb_case_guard_reg_mismatch_fold();
  test_nb_case_guard_null_path_reads_fold();
  test_nb_case_guard_two_conditions();
  test_rowid_guard_accept();
  test_rowid_ne_null_jump();
  test_rowid_value_read_reject();
  test_rowid_value_written_reject();
  test_other_pseudo_read_reject();
  test_narrow_int_sum();
  test_narrow_unsigned_aggregates();
  test_narrow_signed_min_max();
  test_narrow_mixed_arith_reject();
  test_narrow_signed_arith();
  test_narrow_unsigned_const_arith();
  test_generic_arith_i64();
  test_generic_arith_f64();
  test_generic_arith_u64_const();
  test_generic_arith_mixed();
  test_generic_arith_u64_signed_reject();
  test_generic_arith_unknown_reject();
  test_generic_arith_decimal();
  test_generic_arith_decimal_scale0();
  test_div_int_signed();
  test_div_int_bigint_typed();
  test_mod_int_signed();
  test_div_mod_u64();
  test_mod_dividend_signedness();
  test_div_mod_f64();
  test_div_u64_signed_reject();
  test_div_conv_i64();
  test_div_conv_u64_const();
  test_div_conv_mixed();
  test_div_conv_unknown_reject();
  test_div_conv_both_f64_hot();
  test_linked_i64_load();
  test_linked_families();
  test_linked_string_fusion();
  test_arith_conv_mixed_plus();
  test_arith_conv_q9_shape();
  test_arith_conv_u64_mul();
  test_agg_attr_op_arg_start();
  test_agg_attr_op_arg_mid();
  test_temporal_date_min_max();
  test_temporal_wide_types();
  test_divmod_conv_trunc_div();
  test_divmod_conv_fmod();
  test_divmod_typed_f64_reject();
  test_gl_fast_path_accept();
  test_gl_null_check_accept();
  test_gl_import_f64_accept();
  test_gl_import_u64_bounds();
  test_gl_ne_null_jump();
  test_scan_filter_uncond_branch_accept();
  test_uncond_branch_backward_reject();
  test_uncond_branch_zero_reject();
  test_uncond_branch_range_reject();
  test_agg_uncond_branch_accept();
  test_cond_branch_zero_reject();
  test_guard_zero_reject();
  test_branch_into_attr_word_reject();
  test_cond_branch_into_itself_reject();
  test_guard_over_const64_accept();
  test_guard_into_const64_reject();
  test_linked_col_bigint_accept();
  test_linked_col_smallint_accept();
  test_linked_col_bigunsigned_accept();
  test_linked_col_double_accept();
  test_scan_filter_linked_col_reject();
  test_branch_mem_op_arg_accept();
  test_branch_mem_inline_type_accept();
  test_branch_mem_like_reject();
  test_scan_filter_branch_mem_reject();
  test_branch_mem_truncated_reject();
  test_scan_filter_substr_lower();
  test_scan_filter_substr_two();
  test_scan_filter_substr_alone_reject();
  test_scan_filter_substr_branch_into_reject();
  test_substr_in_aggregation_reject();
  test_f64_compare_col_vs_literal();
  test_f64_compare_int_vs_literal();
  test_read_mem_u32_accept();
  test_read_mem_bound_reject();
  test_scan_filter_double_const_reject();
  test_arith_add_compare_accept();
  test_arith_sub_mul_codes();
  test_arith_f64_operand_reject();
  test_scan_filter_arith_reject();
  test_scan_filter_typed_cmp_accept();
  test_scan_filter_heap_read_reject();
  test_case_stop_program_sentinel();
  test_f64_gl_fast_path();
  test_f64_gl_mixed_import();
  test_f64_gl_linked_compare();
  test_f64_gl_mixed_trellis_reject();
  test_f64_gl_null_check_accept();
  test_case_dead_arm_adopts_jump_state();
  test_case_arm_nnc_adopts_u64_max();
  test_case_arm_nnc_adopts_u64_sum();
  test_case_arm_const_first_still_rejects();
  test_case_arm_negative_const_rejects();
  test_str_count_presence_load();
  test_str_count_and_min();
  test_str_deferred_max_after_numeric();
  test_str_adjacent_then_deferred();
  test_str_deferred_count();
  test_str_load_without_adjacent_consumer();
  test_str_mov_propagates_column();
  test_str_deferred_sum_still_rejects();
  test_str_register_redefined();
  test_str_max_then_count();
  test_u64_gl_fast_path();
  test_u64_linked_compare();
  test_u64_pack_import_reject();
  test_u64_arith_operand_reject();
  test_f64_vs_u64_import();
  test_cte_order_limit_metadata();
  test_group_key_substr_metadata();
  test_group_key_extract_metadata();
  test_avg_bigint_single();
  test_avg_two_with_sum();
  test_avg_no_visible_count_rejects();
  test_avg_slot_bounds();
  test_reg_never_loaded_reject();
  test_skip_over_load_reject();
  test_case_arm_without_load_reject();
  test_case_arms_both_load_accept();
  test_import_unloaded_reg_reject();
  test_exit_ok_without_output_reject();
  test_every_path_writes_output_accept();
  test_case_branch_past_write_reject();
  test_write_not_before_exit_ok_reject();
  test_block_falls_off_end_reject();
  test_guard_unwritten_reg_reject();
  test_guard_written_reg_accept();
  test_compare_unwritten_reg_reject();
  test_ne_null_unwritten_reg_reject();
  test_branch_onto_write_reject();
  test_write_after_other_const_reject();
  test_emb_const64_cut_reject();
  test_emb_double_const_cut_reject();
  test_scan_filter_attr_null_cut_reject();
  test_scan_filter_attr_op_arg_no_len_reject();
  test_scan_filter_attr_op_arg_cut_reject();
  test_scan_filter_attr_op_param_cut_reject();
  test_scan_filter_attr_op_attr_cut_reject();
  test_emb_branch_mem_no_len_reject();
  test_emb_branch_mem_inline_cut_reject();
  test_embedded_block_cut_reject();

  printf("\nbridge_tests: %d/%d passed\n", n_pass, n_pass + n_fail);
  return n_fail == 0 ? 0 : 1;
}
