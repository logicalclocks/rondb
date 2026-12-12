
/*
   Copyright (c) 2004, 2026, Oracle and/or its affiliates.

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

#ifndef DBSPJ_ERR_H
#define DBSPJ_ERR_H

#define JAM_FILE_ID 155

struct DbspjErr {
  enum {
    OutOfOperations = 20000,
    ZeroLengthQueryTree = 20001,
    InvalidRequest = 20002,
    UnknowQueryOperation = 20003,
    InvalidTreeNodeSpecification = 20004,
    InvalidTreeParametersSpecification = 20005,
    OutOfSectionMemory = 20006,
    InvalidPattern = 20007,
    OutOfQueryMemory = 20008,
    QueryNodeTooBig = 20009,
    QueryNodeParametersTooBig = 20010,
    BothTreeAndParametersContainInterpretedProgram = 20011,
    InvalidTreeParametersSpecificationKeyParamBitsMissmatch = 20012,
    InvalidTreeParametersSpecificationIncorrectKeyParamCount = 20013,
    InternalError = 20014,
    OutOfRowMemory = 20015,
    NodeFailure = 20016,
    InvalidTreeNodeCount = 20017,
    IndexFragNotFound = 20018,
    NoSuchTable = 20019,
    DropTableInProgress = 20020,
    WrongSchemaVersion = 20021,
    InvalidAggregateFlags = 20022,
    // A CTE group key or CTE_LOOKUP key over MAX_KEY_SIZE_IN_WORDS words
    // (E-23); also sent by DBLQH's CTE redistribution.
    CteKeyTooLong = 20023,
    // RONDB-1124: the filter of a CTE scan reads the result of a scalar
    // CTE (QN_CteScanNode::LINKED_CTE_FLAG) that did not reach this DBSPJ:
    // section memory ran out on the way, or the CTE was not defined with
    // QN_CteSubtreeNode::CTE_EXPORT_SCALAR.
    CteScalarResultMissing = 20024,
    // A first-match fragment scan as the aggregation leaf (a semi-join)
    // that is not pruned to one fragment: it would aggregate a parent row
    // once for each fragment with a match.
    UnprunedFirstMatchAggLeaf = 20025,
    // RONDB-1124: a scan of an aggregating query that is neither the
    // aggregation leaf nor its ancestor.  Beside a lookup leaf it would
    // never run; beside a scan leaf the leaf would not be multiplied by
    // its rows.
    OffPathAggScan = 20026
  };
};

#undef JAM_FILE_ID

#endif
