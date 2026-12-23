/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2022, 2025, Hopsworks and/or its affiliates.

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

#ifndef CREATE_TAB_HPP
#define CREATE_TAB_HPP

#include "SignalData.hpp"

#define JAM_FILE_ID 46

struct CreateTabReq {
  static constexpr Uint32 SignalLength = 6;
  /* To DBLQH, DBTUP and DBTUX, always from a block in the same node */
  static constexpr Uint32 SignalLengthLDM = 6 + 13;

  enum RequestType {};

  Uint32 senderRef;
  Uint32 senderData;
  Uint32 tableId;
  Uint32 tableVersion;
  Uint32 requestType;
  Uint32 gci;

  /**
   * Used when sending to LQH++
   */
  Uint32 noOfCharsets;
  Uint32 tableType;           // DictTabInfo::TableType
  Uint32 primaryTableId;      // table of index or RNIL
  Uint32 tablespace_id;       // RNIL for MM table
  Uint32 forceVarPartFlag;
  Uint32 noOfAttributes;
  Uint32 noOfNullAttributes;
  Uint32 noOfKeyAttr;
  Uint32 checksumIndicator;
  Uint32 GCPIndicator;
  Uint32 extraRowAuthorBits;
  Uint32 useVarSizedDiskData;
  Uint32 hashFunctionFlag;

  /* Sections in DBDICT */
  SECTION(DICT_TAB_INFO = 0);
  SECTION(FRAGMENTATION = 1);

  /*
   * Section when sent to DBLQH and DBTUP: a CreateTabOptions. DBTUX has no
   * use for it and gets the signal without a section.
   */
  SECTION(TABLE_OPTIONS = 0);
};

/**
 * The table properties of CREATE_TAB_REQ to DBLQH and DBTUP that have no
 * room in the signal data: with them it had 25 words, which is all a signal
 * can have, and that only when it has no section. Add new table properties
 * here.
 */
struct CreateTabOptions {
  static constexpr Uint32 SectionLength = 6;

  /*
   * TTL
   */
  Uint32 ttlSec;
  Uint32 ttlColumnNo;
  Uint32 ttlUnitsPerSec;  // 0 unless the TTL column is a BIGINT

  /*
   * Ring Buffer
   */
  Uint32 ringBufferSize;
  Uint32 ringIdxColumnNo;
  Uint32 ringMetaColumnNo;
};

static_assert(sizeof(CreateTabReq) ==
              CreateTabReq::SignalLengthLDM * sizeof(Uint32));
static_assert(sizeof(CreateTabOptions) ==
              CreateTabOptions::SectionLength * sizeof(Uint32));

struct CreateTabConf {
  static constexpr Uint32 SignalLength = 3;

  Uint32 senderRef;
  Uint32 senderData;

  union {
    Uint32 lqhConnectPtr;
    Uint32 tuxConnectPtr;
    Uint32 tupConnectPtr;
  };
};

struct CreateTabRef {
  static constexpr Uint32 SignalLength = 6;

  Uint32 senderRef;
  Uint32 senderData;
  Uint32 errorCode;
  Uint32 errorLine; 
  Uint32 errorKey;
  Uint32 errorStatus;
};

/**
 * TcSchVerReq is CreateTab but towards TC...
 *   should be removed in favor of CreateTab
 */
struct TcSchVerReq {
  Uint32 tableId;
  Uint32 tableVersion;
  Uint32 tableLogged;
  Uint32 senderRef;
  Uint32 tableType;
  Uint32 senderData;
  Uint32 noOfPrimaryKeys;
  Uint32 singleUserMode;
  Uint32 userDefinedPartition;
  Uint32 readBackup;
  Uint32 fullyReplicated;
  Uint32 hashFunctionFlag;
  Uint32 partitionHash;
  Uint32 diskBased;
  /*
   * TTL
   */
  Uint32 ttlSec;
  Uint32 ttlColumnNo;
  Uint32 primaryTableId;

  static constexpr Uint32 SignalLength = 17;
};

static inline Uint32 packPartitionHash(Uint32 base, Uint32 detail,
                                       Uint32 fanout) {
  return (base << 24) | (detail << 16) | fanout;
}

static inline Uint32 getPartitionHashBaseKeyCount(Uint32 partitionHash) {
  return (partitionHash >> 24) & 0xff;
}

static inline Uint32 getPartitionHashDetailKeyCount(Uint32 partitionHash) {
  return (partitionHash >> 16) & 0xff;
}

static inline Uint32 getPartitionHashFanout(Uint32 partitionHash) {
  return partitionHash & 0xffff;
}

struct TcSchVerConf {
  Uint32 senderRef;
  Uint32 senderData;
  static constexpr Uint32 SignalLength = 2;
};

#undef JAM_FILE_ID

#endif
