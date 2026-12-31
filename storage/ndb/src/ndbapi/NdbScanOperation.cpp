/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2026, Hopsworks and/or its affiliates.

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

#include "API.hpp"
#include "util/require.h"
#include <util/rondb_hash.hpp>

#include <AttributeHeader.hpp>
#include <NdbSqlUtil.hpp>
#include <cstring>

#include <signaldata/AttrInfo.hpp>
#include <signaldata/KeyInfo.hpp>
#include <signaldata/ScanTab.hpp>
#include <signaldata/TcKeyReq.hpp>

static const int Err_scanAlreadyComplete = 4120;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_NDBSCANOP 1
#endif

#ifdef DEBUG_NDBSCANOP
#define DEB_TRACE() do { \
  printf("NdbScanOperation.cpp:%d\n", __LINE__); \
  fflush(stdout); \
} while (0)
#else
#define DEB_TRACE() do { } while (0)
#endif

NdbScanOperation::NdbScanOperation(Ndb *aNdb, NdbOperation::Type aType)
    : NdbOperation(aNdb, aType), m_transConnection(nullptr) {
  theParallelism = 0;
  m_allocated_receivers = 0;
  m_prepared_receivers = nullptr;
  m_api_receivers = nullptr;
  m_conf_receivers = nullptr;
  m_sent_receivers = nullptr;
  m_kernel_error_code = 0;
  m_receivers = nullptr;
  m_array = new Uint32[1];  // skip if on delete in fix_receivers
  theSCAN_TABREQ = nullptr;
  m_executed = false;
  m_scan_buffer = nullptr;
  m_scanUsingOldApi = true;
  m_scanFinalisedOk = false;
  m_readTuplesCalled = false;
  m_interpretedCodeOldApi = nullptr;
  m_aggregation_code = nullptr;
  m_continousScan = false;
  m_next_parked_close = nullptr;
}

NdbScanOperation::~NdbScanOperation() {
  for (Uint32 i = 0; i < m_allocated_receivers; i++) {
    m_receivers[i]->release();
    theNdb->releaseNdbScanRec(m_receivers[i]);
  }
  delete[] m_array;
  assert(m_scan_buffer == nullptr);
}

/*****************************************************************************
 * setErrorCode(int aErrorCode)
 *
 * Use setErrorCode() with errors so that they are mapped to an operation,
 * and propogated to the 'transConnection' as well, unless they are
 * encountered in the asynchronous signal handling part of the scan
 * processing code, in which case the error should be set on
 * 'm_kernel_error_code' member variable only.
 *
 * These do what the NdbOperation methods do, but on 'm_transConnection'.
 * They must not call those methods with 'theNdbCon' pointing to
 * 'm_transConnection' for the duration of the call: the application thread
 * gets here without the client lock while batches of the scan are still
 * arriving, and the receiving thread finds the scan transaction through
 * 'theNdbCon' (NdbReceiver::getTransaction()). It would get the user's
 * transaction, which has the same transaction id but no theScanningOp.
 *
 *****************************************************************************/
void NdbScanOperation::setErrorCode(int aErrorCode) const {
  NdbScanOperation *pnonConstThis = const_cast<NdbScanOperation *>(this);

  pnonConstThis->theError.code = aErrorCode;
  m_transConnection->theErrorLine = theErrorLine;
  m_transConnection->theErrorOperation = pnonConstThis;
  if (!(m_abortOption == AO_IgnoreError && m_noErrorPropagation))
    m_transConnection->setOperationErrorCode(aErrorCode);
}

void NdbScanOperation::setErrorCodeAbort(int aErrorCode) const {
  NdbScanOperation *pnonConstThis = const_cast<NdbScanOperation *>(this);

  pnonConstThis->theError.code = aErrorCode;
  m_transConnection->theErrorLine = theErrorLine;
  m_transConnection->theErrorOperation = pnonConstThis;
  // ignore m_noErrorPropagation
  m_transConnection->setOperationErrorCodeAbort(aErrorCode);
}

/*****************************************************************************
 * int init();
 *
 * Return Value:  Return 0 : init was successful.
 *                Return -1: In all other case.
 * Remark:        Initiates operation record after allocation.
 *****************************************************************************/
int NdbScanOperation::init(const NdbTableImpl *tab,
                           NdbTransaction *myConnection) {
  m_transConnection = myConnection;

  if (NdbOperation::init(tab, myConnection) != 0) return -1;

  initInterpreter();

  theStatus = GetValue;
  theOperationType = OpenScanRequest;
  theNoOfTupKeyLeft = tab->m_noOfDistributionKeys;
  m_ordered = false;
  m_descending = false;
  m_read_range_no = 0;
  m_executed = false;
  m_scanUsingOldApi = true;
  m_scanFinalisedOk = false;
  m_readTuplesCalled = false;
  m_interpretedCodeOldApi = nullptr;
  /**
   * Scan operations are pooled, so the aggregation code must be cleared on
   * reuse: it was only nulled in the constructor, so a recycled operation kept
   * pointing at the caller's NdbAggregator from a previous scan. That object is
   * typically stack-allocated by the aggregating caller (RonSQL keeps it in
   * RonSQLPreparer::execute()), so it is long dead by the time the operation is
   * handed to the next user. scanImpl() then saw a non-null m_aggregation_code
   * and ran addAggregationCode() over freed memory, crashing an ordinary
   * non-aggregating scan that shared the Ndb object pool with an earlier
   * aggregation.
   */
  m_aggregation_code = nullptr;
  m_pruneState = SPS_UNKNOWN;
  m_pruningKeyPartitionId = false;

  m_api_receivers_count = 0;
  m_current_api_receiver = 0;
  DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
    __LINE__, m_current_api_receiver));
  m_sent_receivers_count = 0;
  m_conf_receivers_count = 0;
  m_kernel_error_code = 0;
  assert(m_scan_buffer == nullptr);
  m_aggregation_code = nullptr;

  theNdb->theRemainingStartTransactions++;  // will be checked in hupp...
  NdbTransaction *aScanConnection = theNdb->hupp(myConnection);
  if (!aScanConnection) {
    assert(theNdb->theRemainingStartTransactions > 0);
    theNdb->theRemainingStartTransactions--;
    setErrorCodeAbort(theNdb->getNdbError().code);
    theNdbCon = nullptr;
    return -1;
  }

  // NOTE! The hupped trans becomes the owner of the operation
  theNdbCon = aScanConnection;
  theNdbCon->theMagicNumber = 0xFE11DF;
  /**
   * RONDB-978: the scan executes on a hupped buddy transaction, not on the
   * caller's transaction. Propagate the rate limit user id so the
   * ScanTabReq carries it (setUserId was called on myConnection before the
   * scan operation was created).
   */
  theNdbCon->m_user_id = myConnection->m_user_id;
  theNdbCon->m_user_id_version = myConnection->m_user_id_version;
  return 0;
}

int NdbScanOperation::handleScanGetValuesOldApi() {
  /* Handle old API-defined scan getValue(s) */
  assert(m_scanUsingOldApi);

  if (theReceiver.m_firstRecAttr != nullptr) {
    /* theReceiver has a list of RecAttrs which the user
     * wants to read.  Traverse it, adding signals to the
     * request to read them, *similar* to extra GetValue
     * handling, except that we want to use the RecAttrs we've
     * already got.
     * Once these are added to the signal train, all other handling
     * is exactly the same as for normal NdbRecord 'extra GetValues'
     */
    const NdbRecAttr *recAttrToRead = theReceiver.m_firstRecAttr;

    while (recAttrToRead != nullptr) {
      int res;
      res = insertATTRINFOHdr_NdbRecord(recAttrToRead->theAttrId, 0);
      if (unlikely(res == -1)) return -1;
      recAttrToRead = recAttrToRead->next();
    }

    theInitialReadSize = theTotalCurrAI_Len - AttrInfo::SectionSizeInfoLength;
  }

  return 0;
}

/* Method for adding interpreted code signals to a
 * scan operation request.
 * Both main program words and subroutine words can
 * be added in one method as scans do not use
 * the final update or final read sections.
 */
int NdbScanOperation::addInterpretedCode() {
  Uint32 mainProgramWords = 0;
  Uint32 subroutineWords = 0;
  const NdbInterpretedCode *code = m_interpreted_code;

  /* Any disk access? */
  if (code->m_flags & NdbInterpretedCode::UsesDisk) {
    m_flags &= ~Uint8(OF_NO_DISK);
  }

  /* SUBSTRING compares need data nodes that know the instruction */
  if (code->uses_substr() &&
      !ndbd_support_substr_pushdown(
          theNdbCon->getNdb()->getMinDbNodeVersion())) {
    setErrorCodeAbort(4576);
    return -1;
  }

  /* Main program size depends on whether there's subroutines */
  mainProgramWords = code->m_first_sub_instruction_pos
                         ? code->m_first_sub_instruction_pos
                         : code->m_instructions_length;

  int res = insertATTRINFOData_NdbRecord((const char *)code->m_buffer,
                                         mainProgramWords << 2);
  if (res == 0) {
    /* Add subroutines, if we have any */
    if (code->m_number_of_subs > 0) {
      assert(mainProgramWords > 0);
      assert(code->m_first_sub_instruction_pos > 0);

      Uint32 *subroutineStart =
          &code->m_buffer[code->m_first_sub_instruction_pos];
      subroutineWords =
          code->m_instructions_length - code->m_first_sub_instruction_pos;

      res = insertATTRINFOData_NdbRecord((const char *)subroutineStart,
                                         subroutineWords << 2);
    }

    /* Update signal section lengths */
    theInterpretedSize = mainProgramWords;
    theSubroutineSize = subroutineWords;
  }

  return res;
}

int NdbScanOperation::addAggregationCode() {
  if (!ndbd_pushdown_aggregation_supported(
          theNdbCon->getNdb()->getMinDbNodeVersion())) {
    setErrorCode(4562);
    return -1;
  }
  const NdbAggregator* code = m_aggregation_code;
  /* NdbAggregator::GroupBySubstr: an older data node fails each row of
   * a program with kOpGroupKeySubstr words. */
  if (code->uses_group_key_substr() &&
      !ndbd_support_substr_pushdown(
          theNdbCon->getNdb()->getMinDbNodeVersion())) {
    setErrorCode(4576);
    return -1;
  }
  /* NdbAggregator::GroupByExtract: the same for a kOpGroupKeyExtract
   * word. */
  if (code->uses_group_key_extract() &&
      !ndbd_support_group_key_extract(
          theNdbCon->getNdb()->getMinDbNodeVersion())) {
    setErrorCode(4580);
    return -1;
  }
  int res = insertATTRINFOData_NdbRecord((const char*)code->buffer(),
                                          code->instructions_length() << 2);
  theAggregationSize = code->instructions_length();
  return res;
}

/* Method for handling scanoptions passed into
 * NdbTransaction::scanTable or scanIndex
 */
int NdbScanOperation::handleScanOptions(const ScanOptions *options) {
  /* Options size has already been checked.
   * scan_flags, parallel and batch have been handled
   * already (see NdbTransaction::scanTable and scanIndex)
   */
  if ((options->optionsPresent & ScanOptions::SO_GETVALUE) &&
      (options->numExtraGetValues > 0)) {
    if (options->extraGetValues == nullptr) {
      setErrorCodeAbort(4299);
      /* Incorrect combination of ScanOption flags,
       * extraGetValues ptr and numExtraGetValues */
      return -1;
    }

    /* Add extra getValue()s */
    for (unsigned int i = 0; i < options->numExtraGetValues; i++) {
      NdbOperation::GetValueSpec *pvalSpec = &(options->extraGetValues[i]);

      pvalSpec->recAttr = nullptr;

      if (pvalSpec->column == nullptr) {
        setErrorCodeAbort(4295);
        // Column is NULL in Get/SetValueSpec structure
        return -1;
      }

      /* Call internal NdbRecord specific getValue() method
       * Same method handles table scans and index scans
       */
      NdbRecAttr *pra =
          getValue_NdbRecord_scan(&NdbColumnImpl::getImpl(*pvalSpec->column),
                                  (char *)pvalSpec->appStorage,
                                  pvalSpec->m_startPos,
                                  pvalSpec->m_size);

      if (pra == nullptr) {
        return -1;
      }

      pvalSpec->recAttr = pra;
    }
  }

  if (options->optionsPresent & ScanOptions::SO_PARTITION_ID) {
    /* Should not have any blobs defined at this stage */
    assert(theBlobList == nullptr);
    assert(m_pruneState == SPS_UNKNOWN);

    /* Only allowed to set partition id for PK ops on UserDefined
     * partitioned tables, and for the TTL purge scan. scan_flags is
     * only set when SO_SCANFLAGS is present.
     */
    const bool only_expired_scan =
        (options->optionsPresent & ScanOptions::SO_SCANFLAGS) &&
        (options->scan_flags & SF_OnlyExpiredScan);
    if (unlikely(!(m_attribute_record->flags &
                   NdbRecord::RecHasUserDefinedPartitioning))) {
      if (!only_expired_scan) {
        /* Explicit partitioning info not allowed for table and operation*/
        setErrorCodeAbort(4546);
        return -1;
      }
    }

    m_pruneState = SPS_FIXED;
    m_pruningKey = options->partitionId;
    m_pruningKeyPartitionId = true;

    /* And set the vars in the operation now too */
    theDistributionKey = options->partitionId;
    theDistrKeyIndicator_ = 1;
    assert(((m_attribute_record->flags &
            NdbRecord::RecHasUserDefinedPartitioning) != 0) ||
            only_expired_scan);
    DBUG_PRINT("info", ("NdbScanOperation::handleScanOptions(dist key): %u",
                        theDistributionKey));
  }


  /* User's operation 'tag' data. */
  if (options->optionsPresent & ScanOptions::SO_CUSTOMDATA) {
    m_customData = options->customData;
  }

  if (options->optionsPresent & ScanOptions::SO_AGGREGATION) {
    if (options->aggregationCode == nullptr ||
        !options->aggregationCode->finalized()) {
      setErrorCodeAbort(4560);  // NdbAggregator::Finalize() not called.
      return -1;
    }
    m_aggregation_code =
        const_cast<NdbAggregator *>(options->aggregationCode);
    if (options->aggregationCode->disk_columns()) {
      m_flags &= ~Uint8(OF_NO_DISK);
    }
  }

  /* Preferred form of partitioning information */
  if (options->optionsPresent & ScanOptions::SO_PART_INFO) {
    Uint32 partValue = 0;
    Ndb::PartitionSpec tmpSpec;
    const Ndb::PartitionSpec *pSpec = options->partitionInfo;
    if (unlikely(validatePartInfoPtr(pSpec, options->sizeOfPartInfo, tmpSpec) ||
                 getPartValueFromInfo(pSpec, m_currentTable, &partValue)))
      return -1;

    assert(m_pruneState == SPS_UNKNOWN);
    m_pruneState = SPS_FIXED;
    m_pruningKey = partValue;
    m_pruningKeyPartitionId =
        (pSpec->type == Ndb::PartitionSpec::PS_USER_DEFINED);

    theDistributionKey = partValue;
    theDistrKeyIndicator_ = 1;
    DBUG_PRINT("info",
               ("Set distribution key from partition spec to %u", partValue));
  }

  return 0;
}

int NdbScanOperation::handleInterpreterOptions(
      const NdbScanOperation::ScanOptions *opts) {

  if (opts->optionsPresent & ScanOptions::SO_INTERPRETED) {
    /* Check the program's for the same table as the
     * operation, within a major version number
     * Perhaps NdbInterpretedCode should not contain the table
     */
    const NdbDictionary::Table *codeTable =
        opts->interpretedCode->getTable();
    if (codeTable != nullptr) {
      NdbTableImpl *impl = &NdbTableImpl::getImpl(*codeTable);

      if ((impl->m_id != (int)m_attribute_record->tableId) ||
          (table_version_major(impl->m_version) !=
           table_version_major(m_attribute_record->tableVersion)))
        return 4524;  // NdbInterpretedCode is for different table`
    }

    if ((opts->interpretedCode->m_flags & NdbInterpretedCode::Finalised) ==
        0) {
      setErrorCodeAbort(4519);
      return -1;  // NdbInterpretedCode::finalise() not called.
    }
    m_interpreted_code = opts->interpretedCode;
  }
  if ((opts->optionsPresent & ScanOptions::SO_SET_INPUT_PARAM) &&
       opts->numInputParams > 0) {
    if (opts->inputParams == nullptr) {
      setErrorCodeAbort(4354);
      return -1;
    }
    if (m_interpreted_code == nullptr) {
      setErrorCodeAbort(4356);
      return -1;
    }
    Uint32 len = 1 + 3 * opts->numInputParams;
    int res = insertATTRINFOHdr_NdbRecord(Uint32(0xFFFF), len);
    if (res) return res;
    // Validate SetValuesSpec
    for (Uint32 i = 0; i < opts->numInputParams; i++) {
      const NdbDictionary::Column *pcol = opts->inputParams[i].column;
      const void *pvalue = opts->inputParams[i].value;

      if (pcol == nullptr) {
        // Column is NULL in inputParams structure
        setErrorCodeAbort(4355);
        return -1;
      }

      if (pvalue == nullptr) {
        if (!pcol->getNullable()) {
          // Trying to set a NOT NULL attribute to NULL
          setErrorCodeAbort(4203);
          return -1;
        }
      }
      Uint32 attrId = pcol->getAttrId();

      if (attrId >= AttributeHeader::INTERPRETER_INPUT_FIRST &&
          attrId <= AttributeHeader::INTERPRETER_INPUT_LAST) {
        if (pcol->getType() != NdbDictionary::Column::Unsigned ||
            pcol->getSize() != 8 ||
            pcol->getSizeInBytes() != 8) {
          // Error
          setErrorCodeAbort(4352);
          return -1;
        }
        res = insertATTRINFOHdr_NdbRecord(attrId, 8);
        if (res) return res;
        res = insertATTRINFOData_NdbRecord((const char*)pvalue, 8);
        if (res) return res;
      }
    }
  }
  return 0;
}

/**
 * generatePackedReadAIs
 * This method is adds AttrInfos to the current signal train to perform
 * a packed read of the requested columns.
 * It is used by table scan and index scan.
 */
int NdbScanOperation::generatePackedReadAIs(
      const NdbRecord *result_record,
      bool &haveBlob,
      const Uint32 *m_read_mask) {
  Bitmask<MAXNROFATTRIBUTESINWORDS> readMask;
  Uint32 columnCount = 0;
  Uint32 maxAttrId = 0;

  haveBlob = false;

  for (Uint32 i = 0; i < result_record->noOfColumns; i++) {
    const NdbRecord::Attr *col = &result_record->columns[i];
    Uint32 attrId = col->attrId;

    assert(!(attrId & AttributeHeader::PSEUDO));

    /* Skip column if result_mask says so and we don't need
     * to read it
     */
    if (!BitmaskImpl::get(MAXNROFATTRIBUTESINWORDS, m_read_mask, attrId))
      continue;

    /* Blob reads are handled with a getValue() in NdbBlob.cpp. */
    if (unlikely(col->flags & NdbRecord::IsBlob)) {
      m_keyInfo = 1;  // Need keyinfo for blob scan
      haveBlob = true;
      continue;
    }

    if (col->flags & NdbRecord::IsDisk) m_flags &= ~Uint8(OF_NO_DISK);

    if (attrId > maxAttrId) maxAttrId = attrId;

    readMask.set(attrId);
    columnCount++;
  }

  int result = 0;

  /* Are there any columns to read via NdbRecord?
   * Old Api scans, and new Api scans which only read via extra getvalues
   * may have no 'NdbRecord reads'
   */
  if (columnCount > 0) {
    bool all = (columnCount == m_currentTable->m_columns.size());

    if (all)
      result =
          insertATTRINFOHdr_NdbRecord(AttributeHeader::READ_ALL, columnCount);
    else {
      /* How many bitmask words are significant? */
      Uint32 sigBitmaskWords = (maxAttrId >> 5) + 1;

      result = insertATTRINFOHdr_NdbRecord(AttributeHeader::READ_PACKED,
                                           sigBitmaskWords << 2);
      if (result != -1)
        result =
            insertATTRINFOData_NdbRecord((const char *)&readMask.rep.data[0],
                                         sigBitmaskWords << 2);  // Bitmask
    }
  }

  return result;
}

/**
 * scanImpl
 * This method is called by scanTableImpl() and scanIndexImpl() and
 * performs most of the signal building tasks that both scan
 * types share
 */
inline int NdbScanOperation::scanImpl(
    const NdbScanOperation::ScanOptions *options, const Uint32 *readMask) {
  bool haveBlob = false;

  /**
   * Need to handle interpreter options before generating read packed
   * since the interpreter depends on input parameters being added before
   * packed read instructions.
   */
  if (options != nullptr) {
    if (handleInterpreterOptions(options) != 0) {
      return -1;
    }
  }

  /* Add AttrInfos for packed read of cols in result_record */
  if (generatePackedReadAIs(m_attribute_record,
                            haveBlob,
                            readMask) != 0)
    return -1;

  theInitialReadSize = theTotalCurrAI_Len - AttrInfo::SectionSizeInfoLength;

  /* Handle any getValue() calls made against the old API. */
  if (m_scanUsingOldApi) {
    if (handleScanGetValuesOldApi() != 0) return -1;
  }

  /* Handle scan options - always for old style scan API */
  if (options != nullptr) {
    if (handleScanOptions(options) != 0) return -1;
  }

  /* Get Blob handles unless this is an old Api scan op
   * For old Api Scan ops, the Blob handles are already
   * set up by the call to getBlobHandle()
   */
  if (unlikely(haveBlob) && !m_scanUsingOldApi) {
    if (getBlobHandlesNdbRecord(m_transConnection, readMask) == -1) return -1;
  }

  /*
   * TTL related
   */
  if (options != nullptr &&
      (options->optionsPresent & ScanOptions::SO_TTL_IGNORE)) {
    m_flags |= OF_TTL_IGNORE;
  }
  if (options != nullptr &&
      (options->optionsPresent & ScanOptions::SO_TTL_ONLY_EXPIRED)) {
    /* Take-over operations inherit the scan's TTL flags; only-expired
       plus ignore-TTL would let them bypass the expiry check and the ring
       buffer write guard. Rejected as for key operations (4360). */
    if (m_flags & OF_TTL_IGNORE) {
      setErrorCodeAbort(4360);
      return -1;
    }
    m_flags |= OF_TTL_ONLY_EXPIRED;
  }
  if (options != nullptr &&
      (options->optionsPresent & ScanOptions::SO_RING_BUFFER_SHOW_META)) {
    m_flags |= OF_RING_BUFFER_SHOW_META;
  }

  /* Add interpreted code words to ATTRINFO signal
   * chain as necessary
   */
  if (m_interpreted_code != nullptr) {
    if (addInterpretedCode() == -1) return -1;
  }

  /* Add aggregation code words to ATTRINFO signal
   * chain as necessary
   */
  if (m_aggregation_code != nullptr) {
    if (addAggregationCode() == -1) {
      return -1;
    }
  }
  
  /* Scan is now fully defined, so let's start preparing
   * signals.
   */
  if (prepareSendScan(theNdbCon->theTCConPtr, theNdbCon->theTransactionId,
                      readMask) == -1)
    /* Error code should be set */
    return -1;

  return 0;
}

int NdbScanOperation::handleScanOptionsVersion(const ScanOptions *&optionsPtr,
                                               Uint32 sizeOfOptions,
                                               ScanOptions &currOptions) {
  /* Handle different sized ScanOptions */
  if (unlikely((sizeOfOptions != 0) &&
               (sizeOfOptions != sizeof(ScanOptions)))) {
    /* Different size passed, perhaps it's an old client */
    if (sizeOfOptions == sizeof(ScanOptions_v1)) {
      const ScanOptions_v1 *oldOptions = (const ScanOptions_v1 *)optionsPtr;

      /* v1 of ScanOptions, copy into current version
       * structure and update options ptr
       */
      currOptions.optionsPresent = oldOptions->optionsPresent;
      currOptions.scan_flags = oldOptions->scan_flags;
      currOptions.parallel = oldOptions->parallel;
      currOptions.batch = oldOptions->batch;
      currOptions.extraGetValues = oldOptions->extraGetValues;
      currOptions.numExtraGetValues = oldOptions->numExtraGetValues;
      currOptions.partitionId = oldOptions->partitionId;
      currOptions.interpretedCode = oldOptions->interpretedCode;
      currOptions.customData = oldOptions->customData;

      /* New fields */
      currOptions.partitionInfo = nullptr;
      currOptions.sizeOfPartInfo = 0;

      optionsPtr = &currOptions;
    } else {
      /* No other versions supported currently */
      setErrorCodeAbort(4298);
      /* Invalid or unsupported ScanOptions structure */
      return -1;
    }
  }
  return 0;
}

int NdbScanOperation::scanTableImpl(
    const NdbRecord *result_record, NdbOperation::LockMode lock_mode,
    const unsigned char *result_mask,
    const NdbScanOperation::ScanOptions *options, Uint32 sizeOfOptions) {
  DBUG_ENTER("NdbScanOperation::scanTableImpl");
  int res;
  Uint32 scan_flags = 0;
  Uint32 parallel = 0;
  Uint32 batch = 0;
  bool allow_continous_scan = true;

  ScanOptions currentOptions;

  if (options != nullptr) {
    if (handleScanOptionsVersion(options, sizeOfOptions, currentOptions)) {
      DBUG_RETURN(-1);
    }

    /* Process some initial ScanOptions - most are
     * handled later
     */
    if (options->optionsPresent & ScanOptions::SO_USE_STANDARD_SCAN)
      allow_continous_scan = false;
    if (options->optionsPresent & ScanOptions::SO_SCANFLAGS)
      scan_flags = options->scan_flags;
    if (options->optionsPresent & ScanOptions::SO_PARALLEL)
      parallel = options->parallel;
    if (options->optionsPresent & ScanOptions::SO_BATCH) batch = options->batch;
  }
#if 0  // ToDo: this breaks optimize index, but maybe there is a better solution
  if (result_record->flags & NdbRecord::RecIsIndex)
  {
    setErrorCodeAbort(4340);
    return -1;
  }
#endif

  m_attribute_record = result_record;
  AttributeMask readMask;
  m_attribute_record->copyMask(readMask.rep.data, result_mask);

  /* Process scan definition info */
  res = processTableScanDefs(lock_mode,
                             scan_flags,
                             parallel,
                             batch,
                             allow_continous_scan);
  if (res == -1) {
    DBUG_RETURN(-1);
  }

  theStatus = NdbOperation::UseNdbRecord;
  /* Call generic scan code */
  DBUG_RETURN(scanImpl(options, readMask.rep.data));
}

int NdbScanOperation::getPartValueFromInfo(const Ndb::PartitionSpec *partInfo,
                                           const NdbTableImpl *table,
                                           Uint32 *partValue) {
  switch (partInfo->type) {
    case Ndb::PartitionSpec::PS_USER_DEFINED: {
      assert(table->m_fragmentType == NdbDictionary::Object::UserDefined);
      *partValue = partInfo->UserDefined.partitionId;
      return 0;
    }

    case Ndb::PartitionSpec::PS_DISTR_KEY_PART_PTR: {
      assert(table->m_fragmentType != NdbDictionary::Object::UserDefined);
      Uint32 hashVal;
      int ret = Ndb::computeHash(
          &hashVal, table, partInfo->KeyPartPtr.tableKeyParts,
          partInfo->KeyPartPtr.xfrmbuf, partInfo->KeyPartPtr.xfrmbuflen);
      if (ret == 0) {
        /* We send the hash result here (rather than the partitionId
         * generated by doing some function on the hash)
         * Note that KEY and LINEAR KEY native partitioning hash->partitionId
         * mapping functions are idempotent so that they can be
         * applied multiple times to their result without changing it.
         * DIH will apply them, so there's no need to also do it here in API,
         * unless we want to see which physical partition we *think* will
         * hold the values.
         * Only possible advantage is that we could identify some locality
         * not shown in the hash result.  This is only *safe* for schemes
         * which cannot change the hash->partitionId mapping function
         * online.
         * Can add as an optimisation if necessary.
         */
        *partValue = hashVal;
        return 0;
      } else {
        setErrorCodeAbort(ret);
        return -1;
      }
    }

    case Ndb::PartitionSpec::PS_DISTR_KEY_RECORD: {
      assert(table->m_fragmentType != NdbDictionary::Object::UserDefined);
      Uint32 hashVal;
      int ret = Ndb::computeHash(
          &hashVal, partInfo->KeyRecord.keyRecord, partInfo->KeyRecord.keyRow,
          partInfo->KeyRecord.xfrmbuf, partInfo->KeyRecord.xfrmbuflen);
      if (ret == 0) {
        /* See comments above about sending hashResult rather than
         * partitionId
         */
        *partValue = hashVal;
        return 0;
      } else {
        setErrorCodeAbort(ret);
        return -1;
      }
    }
  }

  /* 4542 : Unknown partition information type */
  setErrorCodeAbort(4542);
  return -1;
}

/*
  Compare two rows on some prefix of the index.
  This is used to see if we can determine that all rows in an index range scan
  will come from a single fragment (if the two rows bound a single distribution
  key).
 */
static int compare_index_row_prefix(const NdbRecord *rec, const char *row1,
                                    const char *row2, Uint32 prefix_length) {
  Uint32 i;

  if (row1 == row2)  // Easy case with same ptrs
    return 0;

  for (i = 0; i < prefix_length; i++) {
    const NdbRecord::Attr *col = &rec->columns[rec->key_indexes[i]];

    bool is_null1 = col->is_null(row1);
    bool is_null2 = col->is_null(row2);
    if (is_null1) {
      if (!is_null2) return -1;
      /* Fall-through to compare next one. */
    } else {
      if (is_null2) return 1;

      Uint32 offset = col->offset;
      Uint32 maxSize = col->maxSize;
      const char *ptr1 = row1 + offset;
      const char *ptr2 = row2 + offset;

      /*  bug#56853 */
      char buf1[NdbRecord::Attr::SHRINK_VARCHAR_BUFFSIZE];
      char buf2[NdbRecord::Attr::SHRINK_VARCHAR_BUFFSIZE];
      if (col->flags & NdbRecord::IsMysqldShrinkVarchar) {
        Uint32 len1;
        bool ok1 = col->shrink_varchar(row1, len1, buf1);
        require(ok1);
        ptr1 = buf1;
        Uint32 len2;
        bool ok2 = col->shrink_varchar(row2, len2, buf2);
        require(ok2);
        ptr2 = buf2;
      }

      void *info = col->charset_info;
      int res = (*col->compare_function)(info, ptr1, maxSize, ptr2, maxSize);
      if (res) {
        return res;
      }
    }
  }

  return 0;
}

int NdbIndexScanOperation::getDistKeyFromRange(const NdbRecord *key_record,
                                               const NdbRecord *result_record,
                                               const char *row,
                                               Uint32 *distKey) {
  // Note: xfrm:ed key can/will be bigger than MAX_KEY_SIZE_IN_WORDS
  Uint32 xfrmbuf[MAX_KEY_SIZE_IN_WORDS * MAX_XFRM_MULTIPLY];
  char shrinkbuf[NDB_MAX_KEY_SIZE];
  char *tmpshrink = shrinkbuf;
  Uint32 tmplen = (Uint32)sizeof(shrinkbuf);

  /* This can't work for User Defined partitioning */
  assert(key_record->table->m_fragmentType !=
         NdbDictionary::Object::UserDefined);

  Ndb::Key_part_ptr ptrs[NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY + 1];
  Uint32 i;
  for (i = 0; i < key_record->distkey_index_length; i++) {
    const NdbRecord::Attr *col =
        &key_record->columns[key_record->distkey_indexes[i]];
    if (col->flags & NdbRecord::IsMysqldShrinkVarchar) {
      if (tmplen >= 256) {
        Uint32 len;
        bool len_ok = col->shrink_varchar(row, len, tmpshrink);
        if (!len_ok) {
          /* 4209 : Length parameter in equal/setValue is incorrect */
          setErrorCodeAbort(4209);
          return -1;
        }
        ptrs[i].ptr = tmpshrink;
        tmpshrink += len;
        tmplen -= len;
      } else {
        /* 4207 : Key size is limited to 4092 bytes */
        setErrorCodeAbort(4207);
        return -1;
      }
    } else {
      ptrs[i].ptr = row + col->offset;
    }
    ptrs[i].len = col->maxSize;
  }
  ptrs[i].ptr = nullptr;

  Uint32 hashValue;
  int ret = Ndb::computeHash(&hashValue, result_record->table, ptrs, xfrmbuf,
                             sizeof(xfrmbuf));
  if (ret == 0) {
    *distKey = hashValue;
    return 0;
  } else {
#ifdef VM_TRACE
    ndbout << "err: " << ret << endl;
#endif
    setErrorCodeAbort(ret);
    return -1;
  }
}

bool index_has_base_partition_prefix(const NdbRecord *key_record,
                                     const NdbRecord *result_record,
                                     Uint32 base_key_count) {
  if (key_record->key_index_length < base_key_count ||
      result_record->key_index_length < base_key_count) {
    return false;
  }
  for (Uint32 i = 0; i < base_key_count; i++) {
    const Uint32 index_col = key_record->key_indexes[i];
    const Uint32 table_col = result_record->key_indexes[i];
    if (key_record->columns[index_col].attrId !=
        result_record->columns[table_col].attrId) {
      return false;
    }
  }
  return true;
}

int compute_base_hash_from_key_parts(const NdbTableImpl *impl,
                                     const Ndb::Key_part_ptr *keyData,
                                     Uint32 parts, void *buf, Uint32 bufLen,
                                     Uint32 *baseHash) {
  const NdbColumnImpl *const *cols = impl->m_columns.getBase();
  const Uint32 colcnt = impl->m_columns.size();
  const NdbColumnImpl *partcols[NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY];
  Uint32 j = 0;

  for (Uint32 i = 0; i < colcnt && j < parts; i++) {
    if (cols[i]->m_pk && cols[i]->m_keyInfoPos < parts) {
      partcols[cols[i]->m_keyInfoPos] = cols[i];
      j++;
    }
  }
  assert(j == parts);

  Uint32 sumlen = 0;
  for (Uint32 i = 0; i < parts; i++) {
    Uint32 lb, len;
    if (unlikely(keyData[i].ptr == nullptr)) return 4316;
    if (unlikely(!NdbSqlUtil::get_var_length(
            partcols[i]->m_type, keyData[i].ptr, keyData[i].len, lb, len))) {
      return 4280;
    }
    if (unlikely(keyData[i].len < (lb + len))) return 4277;

    const Uint32 maxlen = partcols[i]->m_attrSize * partcols[i]->m_arraySize;
    if (unlikely(lb == 0 && keyData[i].len != maxlen)) return 4280;

    if (partcols[i]->m_cs != nullptr) {
      len = NdbSqlUtil::strnxfrm_hash_len(partcols[i]->m_cs, maxlen - lb);
    }
    sumlen += (lb + len + 3) & ~(Uint32)3;
  }

  if (unlikely(sumlen > bufLen)) return 4278;

  unsigned char *pos = (unsigned char *)buf;
  unsigned char *bufEnd = pos + bufLen;
  for (Uint32 i = 0; i < parts; i++) {
    Uint32 lb, len;
    NdbSqlUtil::get_var_length(partcols[i]->m_type, keyData[i].ptr,
                               keyData[i].len, lb, len);
    CHARSET_INFO *cs = partcols[i]->m_cs;
    if (cs != nullptr) {
      const Uint32 maxlen =
          (partcols[i]->m_attrSize * partcols[i]->m_arraySize) - lb;
      int n = NdbSqlUtil::strnxfrm_hash(
          cs, partcols[i]->m_type, pos, bufEnd - pos,
          ((const uchar *)keyData[i].ptr) + lb, len, maxlen);
      if (unlikely(n == -1)) return 4279;
      while ((n & 3) != 0) {
        pos[n++] = 0;
      }
      pos += n;
    } else {
      len += lb;
      memcpy(pos, keyData[i].ptr, len);
      while (len & 3) {
        *(pos + len++) = 0;
      }
      pos += len;
    }
  }

  Uint32 values[4];
  const Uint32 words = Uint32(UintPtr(pos) - UintPtr(buf)) >> 2;
  rondb_calc_hash(values, (const char *)buf, words,
                  impl->m_use_new_hash_function);
  *baseHash = values[1];
  return 0;
}

int NdbIndexScanOperation::getPartitionHashBaseHashFromRange(
    const NdbRecord *key_record, const NdbRecord *result_record,
    const char *row, Uint32 *baseHash) {
  Uint32 xfrmbuf[MAX_KEY_SIZE_IN_WORDS * MAX_XFRM_MULTIPLY];
  char shrinkbuf[NDB_MAX_KEY_SIZE];
  char *tmpshrink = shrinkbuf;
  Ndb::Key_part_ptr ptrs[NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY + 1];
  const Uint32 base_key_count =
      result_record->table->m_base_partition_key_count;

  for (Uint32 i = 0; i < base_key_count; i++) {
    const NdbRecord::Attr *col =
        &key_record->columns[key_record->key_indexes[i]];
    if (col->flags & NdbRecord::IsMysqldShrinkVarchar) {
      Uint32 len;
      if (!col->shrink_varchar(row, len, tmpshrink)) {
        setErrorCodeAbort(4209);
        return -1;
      }
      ptrs[i].ptr = tmpshrink;
      tmpshrink += len;
    } else {
      ptrs[i].ptr = row + col->offset;
    }
    ptrs[i].len = col->maxSize;
  }
  ptrs[base_key_count].ptr = nullptr;

  Uint32 hashValue;
  const int ret = compute_base_hash_from_key_parts(
      result_record->table, ptrs, base_key_count, xfrmbuf, sizeof(xfrmbuf),
      &hashValue);
  if (ret != 0) {
    setErrorCodeAbort(ret);
    return -1;
  }

  const Uint32 fanout = result_record->table->m_base_partition_fanout;
  *baseHash = (hashValue / fanout) * fanout;
  return 0;
}

int NdbScanOperation::validatePartInfoPtr(const Ndb::PartitionSpec *&partInfo,
                                          Uint32 sizeOfPartInfo,
                                          Ndb::PartitionSpec &tmpSpec) {
  if (unlikely(sizeOfPartInfo != sizeof(Ndb::PartitionSpec))) {
    if (sizeOfPartInfo == sizeof(Ndb::PartitionSpec_v1)) {
      const Ndb::PartitionSpec_v1 *oldPSpec =
          (const Ndb::PartitionSpec_v1 *)partInfo;

      /* Let's upgrade to the latest variant */
      tmpSpec.type = oldPSpec->type;
      if (tmpSpec.type == Ndb::PartitionSpec_v1::PS_USER_DEFINED) {
        tmpSpec.UserDefined.partitionId = oldPSpec->UserDefined.partitionId;
      } else {
        tmpSpec.KeyPartPtr.tableKeyParts = oldPSpec->KeyPartPtr.tableKeyParts;
        tmpSpec.KeyPartPtr.xfrmbuf = oldPSpec->KeyPartPtr.xfrmbuf;
        tmpSpec.KeyPartPtr.xfrmbuflen = oldPSpec->KeyPartPtr.xfrmbuflen;
      }

      partInfo = &tmpSpec;
    } else {
      /* 4545 : Invalid or Unsupported PartitionInfo structure */
      setErrorCodeAbort(4545);
      return -1;
    }
  }

  if (partInfo->type != Ndb::PartitionSpec::PS_NONE) {
    if (m_pruneState == SPS_FIXED) {
      /* 4543 : Duplicate partitioning information supplied */
      setErrorCodeAbort(4543);
      return -1;
    }

    if ((partInfo->type == Ndb::PartitionSpec::PS_USER_DEFINED) !=
        ((m_currentTable->m_fragmentType ==
          NdbDictionary::Object::UserDefined))) {
      /* Mismatch between type of partitioning info supplied, and table's
       * partitioning type
       */
      /* 4544 : Wrong partitionInfo type for table */
      setErrorCodeAbort(4544);
      return -1;
    }
  } else {
    /* PartInfo supplied, but set to NONE */
    partInfo = nullptr;
  }

  return 0;
}

int NdbIndexScanOperation::setBound(const NdbRecord *key_record,
                                    const IndexBound &bound) {
  return setBound(key_record, bound, nullptr, 0);
}

/**
 * setBound()
 *
 * This method is called from scanIndex() and setBound().
 * It adds a bound to an Index Scan.
 * It can be passed extra partitioning information.
 */
int NdbIndexScanOperation::setBound(const NdbRecord *key_record,
                                    const IndexBound &bound,
                                    const Ndb::PartitionSpec *partInfo,
                                    Uint32 sizeOfPartInfo) {
  if (unlikely((theStatus != NdbOperation::UseNdbRecord))) {
    setErrorCodeAbort(4284);
    /* Cannot mix NdbRecAttr and NdbRecord methods in one operation */
    return -1;
  }

  if (unlikely(key_record == nullptr)) {
    setErrorCodeAbort(4285);
    /* NULL NdbRecord pointer */
    return -1;
  }

  /* Has the user supplied an open range (no bounds)? */
  const bool openRange =
      (((bound.low_key == nullptr) && (bound.high_key == nullptr)) ||
       ((bound.low_key_count == 0) && (bound.high_key_count == 0)));

  /* Check the base table's partitioning scheme
   * (Ordered index itself has 'undefined' fragmentation)
   */
  bool tabHasUserDefPartitioning =
      (m_currentTable->m_fragmentType == NdbDictionary::Object::UserDefined);

  /* Validate explicit partitioning info if it's supplied */
  Ndb::PartitionSpec tmpSpec;
  if (partInfo) {
    /* May update the PartInfo ptr */
    if (validatePartInfoPtr(partInfo, sizeOfPartInfo, tmpSpec)) return -1;
  }

  m_num_bounds++;

  if (unlikely((m_num_bounds > 1) && (m_multi_range == 0))) {
    /* > 1 IndexBound, but not MRR */
    setErrorCodeAbort(4509);
    /* Non SF_MultiRange scan cannot have more than one bound */
    return -1;
  }

  Uint32 j;
  Uint32 key_count, common_key_count;
  Uint32 range_no;
  Uint32 bound_head;

  range_no = bound.range_no;
  if (unlikely(range_no > MaxRangeNo)) {
    setErrorCodeAbort(4286);
    return -1;
  }

  /* Check valid ordering of supplied range numbers */
  if (m_read_range_no && m_ordered) {
    if (unlikely((m_num_bounds > 1) && (range_no <= m_previous_range_num))) {
      setErrorCodeAbort(4282);
      /* range_no not strictly increasing in ordered multi-range index scan */
      return -1;
    }

    m_previous_range_num = range_no;
  }

  key_count = bound.low_key_count;
  common_key_count = key_count;
  if (key_count < bound.high_key_count)
    key_count = bound.high_key_count;
  else
    common_key_count = bound.high_key_count;

  if (unlikely(key_count > key_record->key_index_length)) {
    /* Too many keys specified for key bound. */
    setErrorCodeAbort(4281);
    return -1;
  }

  /* We need to get a ptr to the first word of this
   * range so that we can set the total length of the range
   * (and range num) at the end of writing out the range.
   */
  Uint32 *firstRangeWord = nullptr;
  const Uint32 keyLenBeforeRange = theTupKeyLen;

  if (likely(!openRange)) {
    /* If low and high key pointers are the same and key counts are
     * the same, we send as an Eq bound to save bandwidth.
     * This will not send an EQ bound if :
     *   - Different numbers of high and low keys are EQ
     *   - High and low keys are EQ, but use different ptrs
     * This could be improved in future with another setBound() variant.
     */
    const bool isEqRange =
        (bound.low_key == bound.high_key) &&
        (bound.low_key_count == bound.high_key_count) &&
        (bound.low_inclusive && bound.high_inclusive);  // Does this matter?

    if (isEqRange) {
      /* Using BoundEQ will result in bound being sent only once */
      for (j = 0; j < key_count; j++) {
        ndbrecord_insert_bound(key_record, key_record->key_indexes[j],
                               bound.low_key, BoundEQ, firstRangeWord);
      }
    } else {
      /* Distinct upper and lower bounds, must specify them independently */
      /* Note :  Protocol allows individual columns to be specified as EQ
       * or some prefix of columns.  This is not currently supported from
       * NDBAPI.
       */
      for (j = 0; j < key_count; j++) {
        Uint32 bound_type;
        /* If key is part of lower bound */
        if (bound.low_key && j < bound.low_key_count) {
          /* Inclusive if defined, or matching rows can include this value */
          bound_type = bound.low_inclusive || j + 1 < bound.low_key_count
                           ? BoundLE
                           : BoundLT;
          ndbrecord_insert_bound(key_record, key_record->key_indexes[j],
                                 bound.low_key, bound_type, firstRangeWord);
        }
        /* If key is part of upper bound */
        if (bound.high_key && j < bound.high_key_count) {
          /* Inclusive if defined, or matching rows can include this value */
          bound_type = bound.high_inclusive || j + 1 < bound.high_key_count
                           ? BoundGE
                           : BoundGT;
          ndbrecord_insert_bound(key_record, key_record->key_indexes[j],
                                 bound.high_key, bound_type, firstRangeWord);
        }
      }
    }
  } else {
    /* Open range - all rows must be returned.
     * To encode this, we'll request all rows where the first
     * key column value is >= NULL
     */
    insert_open_bound(firstRangeWord);
  }

  /* Set the length of this range
   * Length = TupKeyLen@range end - TupKeyLen@ range start
   * Pack into Uint32 with range no and bound type as described
   * in KeyInfo.hpp
   */
  assert(firstRangeWord != nullptr);

  bound_head = *firstRangeWord;
  bound_head |= (theTupKeyLen - keyLenBeforeRange) << 16 | (range_no << 4);
  *firstRangeWord = bound_head;

  /* Now determine if the scan can (continue to) be pruned to one
   * partition
   *
   * This can only be the case if
   *   - There's no overriding partition id/info specified in
   *     ScanOptions
   *     AND
   *   - This range scan can be pruned to 1 partition 'value'
   *     AND
   *   - All previous ranges (MRR) were partition pruned
   *     to the same partition 'value'
   *
   * Where partition 'value' is either a partition id or a hash
   * that maps to one in the kernel.
   */
  if ((m_pruneState == SPS_UNKNOWN) ||       // First range
      (m_pruneState == SPS_ONE_PARTITION) ||  // Previous ranges are commonly
      (m_pruneState == SPS_PARTITION_HASH_INTERVAL))  // pruned
  {
    bool currRangeHasOnePartVal = false;
    bool currRangeIsHashInterval = false;
    Uint32 currRangePartValue = 0;

    /* Determine whether this range scan can be pruned */
    if (partInfo) {
      /* Explicit partitioning info supplied, use it to get a value */
      currRangeHasOnePartVal = true;

      if (getPartValueFromInfo(partInfo, m_attribute_record->table,
                               &currRangePartValue)) {
        return -1;
      }
    } else {
      const bool tabHasPartitionHashFanout =
          m_attribute_record->table->m_base_partition_fanout > 1;
      if (likely(!tabHasUserDefPartitioning)) {
        /* Attempt to get implicit partitioning info from range bounds -
         * only possible if they are present and bound a single value
         * of the table's distribution keys
         */
        Uint32 index_distkeys = key_record->m_no_of_distribution_keys;
        Uint32 table_distkeys = m_attribute_record->m_no_of_distribution_keys;
        Uint32 distkey_min = key_record->m_min_distkey_prefix_length;
        if (!tabHasPartitionHashFanout &&
            index_distkeys ==
                table_distkeys &&  // Index has all base table d-keys
            common_key_count >= distkey_min &&  // Bounds have all d-keys
            bound.low_key &&                    // Have both bounds
            bound.high_key &&
            0 == compare_index_row_prefix(key_record,  // Both bounds are same
                                          bound.low_key, bound.high_key,
                                          distkey_min)) {
          assert(!openRange);
          currRangeHasOnePartVal = true;
          if (getDistKeyFromRange(key_record, m_attribute_record, bound.low_key,
                                  &currRangePartValue))
            return -1;
        }

        /*
         * Current fanout pruning only recognises ordered indexes whose first
         * key columns are the base primary-key columns in primary-key order.
         * The hash scheme itself only requires equality on the base key; this
         * limitation can be removed later by gathering base key values from
         * arbitrary index positions.
         *
         * All data nodes must understand the distribution key interval flag
         * (storedProcId bit 31) before it may be sent. Without it the scan
         * simply stays unpruned, which is correct on any version.
         */
        if (tabHasPartitionHashFanout &&
            ndbd_support_partition_hash_fanout(
                theNdb->getMinDbNodeVersion())) {
          const Uint32 base_key_count =
              m_attribute_record->table->m_base_partition_key_count;
          if (index_has_base_partition_prefix(key_record, m_attribute_record,
                                              base_key_count) &&
              common_key_count >= base_key_count &&
              bound.low_key &&
              bound.high_key &&
              0 == compare_index_row_prefix(key_record, bound.low_key,
                                            bound.high_key, base_key_count)) {
            assert(!openRange);
            currRangeHasOnePartVal = true;
            currRangeIsHashInterval = true;
            if (getPartitionHashBaseHashFromRange(
                    key_record, m_attribute_record, bound.low_key,
                    &currRangePartValue))
              return -1;
          }
        }
      }
    }

    /* Determine whether this pruned range fits with any existing
     * range pruning
     * As we can currently only prune a single scan to one partition
     * (Not a set of partitions, or a set of partitions per range)
     * we can only prune if all ranges happen to be prune-able to the
     * same partition.
     * In future perhaps Ndb can be enhanced to support partition sets
     * and/or per-range partition pruning.
     */
    const ScanPruningState prevPruneState = m_pruneState;
    if (currRangeHasOnePartVal) {
      const ScanPruningState currRangePruneState =
          currRangeIsHashInterval ? SPS_PARTITION_HASH_INTERVAL
                                  : SPS_ONE_PARTITION;
      if (m_pruneState == SPS_UNKNOWN) {
        /* Prune the scan to use this range's partition value */
        m_pruneState = currRangePruneState;
        m_pruningKey = currRangePartValue;
      } else {
        /* If this range's pruning type and partition value are the same
         * as the previous ranges then we can stay pruned, otherwise we
         * cannot.  A one-partition value (raw distribution hash) and a
         * partition-hash interval value (grouped base hash) have different
         * meanings in the kernel and must never be merged.
         */
        assert(m_pruneState == SPS_ONE_PARTITION ||
               m_pruneState == SPS_PARTITION_HASH_INTERVAL);
        if (m_pruneState != currRangePruneState ||
            currRangePartValue != m_pruningKey) {
          /* This range is found in a different partition (interval) to
           * previous range(s).  We cannot prune this scan.
           */
          m_pruneState = SPS_MULTI_PARTITION;
        }
      }
    } else {
      /* This range cannot be scanned by scanning a single partition
       * Therefore the scan must scan all partitions
       */
      m_pruneState = SPS_MULTI_PARTITION;
    }

    /* Now modify the SCANTABREQ */
    if (m_pruneState != prevPruneState) {
      theDistrKeyIndicator_ = (m_pruneState == SPS_ONE_PARTITION ||
                               m_pruneState == SPS_PARTITION_HASH_INTERVAL);
      theDistributionKey = m_pruningKey;

      ScanTabReq *req = CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());
      ScanTabReq::setDistributionKeyFlag(req->requestInfo,
                                         theDistrKeyIndicator_);
      ScanTabReq::setDistributionKeyIntervalFlag(
          req->storedProcId, m_pruneState == SPS_PARTITION_HASH_INTERVAL);
      req->distributionKey = theDistributionKey;
      theSCAN_TABREQ->setLength(ScanTabReq::StaticLength +
                                theDistrKeyIndicator_);
    }
  }  // if (m_pruneState == UNKNOWN / ONE_PARTITION / HASH_INTERVAL)

  return 0;
}  // ::setBound();

int NdbIndexScanOperation::scanIndexImpl(
    const NdbRecord *key_record, const NdbRecord *result_record,
    NdbOperation::LockMode lock_mode, const unsigned char *result_mask,
    const NdbIndexScanOperation::IndexBound *bound,
    const NdbScanOperation::ScanOptions *options, Uint32 sizeOfOptions) {
  int res;
  Uint32 i;
  Uint32 scan_flags = 0;
  Uint32 parallel = 0;
  Uint32 batch = 0;
  bool allow_continous_scan = true;

  ScanOptions currentOptions;

  if (options != nullptr) {
    if (handleScanOptionsVersion(options, sizeOfOptions, currentOptions))
      return -1;

    /* Process some initial ScanOptions here
     * The rest will be handled later
     */
    if (options->optionsPresent & ScanOptions::SO_USE_STANDARD_SCAN)
      allow_continous_scan = false;
    if (options->optionsPresent & ScanOptions::SO_SCANFLAGS)
      scan_flags = options->scan_flags;
    if (options->optionsPresent & ScanOptions::SO_PARALLEL)
      parallel = options->parallel;
    if (options->optionsPresent & ScanOptions::SO_BATCH) batch = options->batch;
  }
  if (!(key_record->flags & NdbRecord::RecHasAllKeys)) {
    setErrorCodeAbort(4292);
    return -1;
  }

  AttributeMask readMask;
  result_record->copyMask(readMask.rep.data, result_mask);

  if (scan_flags &
      (NdbScanOperation::SF_OrderBy | NdbScanOperation::SF_OrderByFull)) {
    /**
     * For ordering, we need all keys in the result row.
     *
     * So for each key column, check that it is included in the result
     * NdbRecord.
     */
    Uint32 keymask[MAXNROFATTRIBUTESINWORDS];
    BitmaskImpl::clear(MAXNROFATTRIBUTESINWORDS, keymask);

    for (i = 0; i < key_record->key_index_length; i++) {
      Uint32 attrId = key_record->columns[key_record->key_indexes[i]].attrId;
      if (attrId >= result_record->m_attrId_indexes_length ||
          result_record->m_attrId_indexes[attrId] < 0) {
        setErrorCodeAbort(4292);
        return -1;
      }

      BitmaskImpl::set(MAXNROFATTRIBUTESINWORDS, keymask, attrId);
    }

    if (scan_flags & NdbScanOperation::SF_OrderByFull) {
      BitmaskImpl::bitOR(MAXNROFATTRIBUTESINWORDS, readMask.rep.data, keymask);
    } else if (!BitmaskImpl::contains(MAXNROFATTRIBUTESINWORDS,
                                      readMask.rep.data, keymask)) {
      setErrorCodeAbort(4341);
      return -1;
    }
  }

  if (!(key_record->flags & NdbRecord::RecIsIndex)) {
    setErrorCodeAbort(4283);
    return -1;
  }
  if (result_record->flags & NdbRecord::RecIsIndex) {
    setErrorCodeAbort(4340);
    return -1;
  }

  /* Modify NdbScanOperation vars to indicate that we're an
   * IndexScan
   */
  m_type = NdbOperation::OrderedIndexScan;
  m_currentTable = result_record->table;

  m_key_record = key_record;
  m_attribute_record = result_record;

  res = processIndexScanDefs(lock_mode,
                             scan_flags,
                             parallel,
                             batch,
                             allow_continous_scan);
  if (res == -1) return -1;

  /* Fix theStatus as set in processIndexScanDefs(). */
  theStatus = NdbOperation::UseNdbRecord;

  /* Call generic scan code */
  res = scanImpl(options, readMask.rep.data);

  if (!res) {
    /*
     * Set up first key bound, if present
     * Extra bounds (MRR) can be added later
     */
    if (bound != nullptr) {
      res = setBound(key_record, *bound);
    }
  }

  return res;
}  // ::scanIndexImpl();

/* readTuples() method for table scans
 * This method performs minimal validation and initialisation,
 * deferring most of the work to a later call to processTableScanDefs
 * below.
 */
int NdbScanOperation::readTuples(NdbScanOperation::LockMode lm,
                                 Uint32 scan_flags, Uint32 parallel,
                                 Uint32 batch) {
  // It is only possible to call readTuples if  readTuples hasn't
  // already been called
  if (m_readTuplesCalled) {
    setErrorCode(4605);
    return -1;
  }

  /* Save parameters for later */
  m_readTuplesCalled = true;
  m_savedLockModeOldApi = lm;
  m_savedScanFlagsOldApi = scan_flags;
  m_savedParallelOldApi = parallel;
  m_savedBatchOldApi = batch;

  /**
   * Old API always auto-added all key-colums
   */
  if (scan_flags & SF_OrderBy) m_savedScanFlagsOldApi |= SF_OrderByFull;

  return 0;
}

/* Most of the scan definition work for old + NdbRecord API scans is done here
 */
int NdbScanOperation::processTableScanDefs(NdbScanOperation::LockMode lm,
                                           Uint32 scan_flags, Uint32 parallel,
                                           Uint32 batch,
                                           bool allow_continous_scan) {
  m_ordered = m_descending = false;
  m_pruneState = SPS_UNKNOWN;
  m_pruningKeyPartitionId = false;
  Uint32 fragCount = m_currentTable->m_fragmentCount;

  assert(fragCount > 0);

  if (parallel > fragCount || parallel == 0) {
    parallel = fragCount;
  }

  theNdbCon->theScanningOp = this;
  // The number of acc-scans are limited therefore use tup-scans instead.
  bool tupScan = (scan_flags & SF_TupScan) || true;
#if defined(VM_TRACE)
  if (theNdb->theImpl->forceAccTableScans) {
    tupScan = false;
  }
#endif

#if 0  // XXX temp for testing
  { char* p = getenv("NDB_USE_TUPSCAN");
    if (p != 0) {
      unsigned n = atoi(p); // 0-10
      if ((unsigned int) (::time(0) % 10) < n) tupScan = true;
    }
  }
#endif
  if (scan_flags & SF_DiskScan) {
    tupScan = true;
    m_flags &= ~Uint8(OF_NO_DISK);
  }

  bool rangeScan = false;

  /* NdbRecord defined scan, handle IndexScan specifics */
  if ((int)m_accessTable->m_indexType ==
      (int)NdbDictionary::Index::OrderedIndex) {
    if (m_currentTable == m_accessTable) {
      // Old way of scanning indexes, should not be allowed
      m_currentTable = theNdb->theDictionary->getTable(
          m_currentTable->m_primaryTable.c_str());
      assert(m_currentTable != nullptr);
    }
    assert(m_currentTable != m_accessTable);
    // Modify operation state
    theStatus = GetValue;
    theOperationType = OpenRangeScanRequest;
    rangeScan = true;
    tupScan = false;
  }

  Uint32 continousScan =
    theNdb->theImpl->get_ndbapi_config_parameters().m_continous_scan &&
    allow_continous_scan &&
    lm == LM_CommittedRead &&
    ndbd_support_continous_scan(theNdb->getMinDbNodeVersion()) &&
    !m_aggregation_code;

  if (rangeScan && (scan_flags & (SF_OrderBy | SF_OrderByFull))) {
    if (continousScan == 0) {
      parallel = fragCount;
    } else {
      parallel = 4 * fragCount; /* Frag count of ordered index ==
                                 * Frag count of base table
                                 */
    }
  } else if (continousScan != 0) {
    parallel *= 4;
  }

  m_continousScan = (continousScan != 0);
  DBUG_PRINT("info", ("cs: %u, scan_flags: 0x%x, lm: %u, rangeScan: %u",
    continousScan, scan_flags, lm, rangeScan));

  theParallelism = parallel;

  if (fix_receivers(parallel) == -1) {
    setErrorCodeAbort(4000);
    return -1;
  }

  if (theSCAN_TABREQ == nullptr) {
    setErrorCodeAbort(4000);
    return -1;
  }  // if

  if (m_aggregation_code != nullptr && lm != LM_CommittedRead) {
    setErrorCodeAbort(4561);
    return -1;
  }

  theSCAN_TABREQ->setSignal(GSN_SCAN_TABREQ, refToBlock(theNdbCon->m_tcRef));
  ScanTabReq *req = CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());
  req->apiConnectPtr = theNdbCon->theTCConPtr;
  req->tableId = m_accessTable->m_id;
  req->tableSchemaVersion = m_accessTable->m_version;
  req->storedProcId = 0xFFFF;
  req->buddyConPtr = theNdbCon->theBuddyConPtr;
  req->spare = 0;
  req->first_batch_size = batch;  // Save user specified batch size

  Uint32 reqInfo = 0;
  ScanTabReq::setScanBatch(reqInfo, 0);
  ScanTabReq::setRangeScanFlag(reqInfo, rangeScan);
  ScanTabReq::setTupScanFlag(reqInfo, tupScan);
  req->requestInfo = reqInfo;

  m_keyInfo = (scan_flags & SF_KeyInfo) ? 1 : 0;
  setReadLockMode(lm);

  Uint64 transId = theNdbCon->getTransactionId();
  req->transId1 = (Uint32)transId;
  req->transId2 = (Uint32)(transId >> 32);

  assert(theSCAN_TABREQ->next() == nullptr);
  NdbApiSignal *tSignal = theNdb->getSignal();
  theSCAN_TABREQ->next(tSignal);
  theLastKEYINFO = tSignal;

  theKEYINFOptr = tSignal->getDataPtrSend();
  keyInfoRemain = NdbApiSignal::MaxSignalWords;
  theTotalNrOfKeyWordInSignal = 0;

  getFirstATTRINFOScan();
  return 0;
}

int NdbScanOperation::setInterpretedCode(const NdbInterpretedCode *code) {
  if (theStatus == NdbOperation::UseNdbRecord) {
    setErrorCodeAbort(4284);  // Cannot mix NdbRecAttr and NdbRecord methods...
    return -1;
  }

  if ((code->m_flags & NdbInterpretedCode::Finalised) == 0) {
    setErrorCodeAbort(4519);  //  NdbInterpretedCode::finalise() not called.
    return -1;
  }

  m_interpreted_code = code;

  return 0;
}

NdbInterpretedCode *NdbScanOperation::allocInterpretedCodeOldApi() {
  /* Should only be called once */
  assert(m_interpretedCodeOldApi == nullptr);

  /* Old Api scans only */
  if (!m_scanUsingOldApi) {
    /* NdbScanFilter constructor taking NdbOperation is not
     * supported for NdbRecord
     */
    setErrorCodeAbort(4536);
    return nullptr;
  }

  m_interpretedCodeOldApi = new NdbInterpretedCode(m_currentTable->m_facade);

  if (m_interpretedCodeOldApi == nullptr)
    setErrorCodeAbort(4000);  // Memory allocation error

  return m_interpretedCodeOldApi;
}

void NdbScanOperation::freeInterpretedCodeOldApi() {
  if (m_interpretedCodeOldApi != nullptr) {
    delete m_interpretedCodeOldApi;
    m_interpretedCodeOldApi = nullptr;
  }
}

int NdbScanOperation::setAggregationCode(const NdbAggregator *code)
{
  if (theStatus == NdbOperation::UseNdbRecord)
  {
    // For NdbRecord scans, use ScanOptions::SO_AGGREGATION instead.
    setErrorCodeAbort(4284);
    return -1;
  }

  if (code == nullptr || !code->finalized())
  {
    setErrorCodeAbort(4560); //  NdbAggregatior::Finalise() not called.
    return -1;
  }

  if (code->table_impl() != m_currentTable) {
    setErrorCodeAbort(241); // Invalid schema object version
    return -1;
  }

  m_aggregation_code = const_cast<NdbAggregator*>(code);

  if (code->disk_columns()) {
    m_flags &= ~Uint8(OF_NO_DISK);
  }

  return 0;
}

int NdbScanOperation::DoAggregation() {
  if (m_aggregation_code == nullptr ||
      !m_aggregation_code->finalized())
  {
    setErrorCodeAbort(4560); //  NdbAggregator::Finalize() not called.
    return -1;
  }

  NdbRecAttr* myRecAttr;
  if (!m_scanUsingOldApi) {
    // NdbRecord scan: use getValue_NdbRecord_scan() directly.
    // The normal getValue() path fails because getColumn(0xFF00)
    // returns nullptr for the aggregation pseudo-column.
    myRecAttr = getValue_NdbRecord_scan(nullptr, nullptr, 0, 0);
  } else {
    // Old-style scan: use the standard getValue() path.
    Uint32 col = 0xFF00;
    myRecAttr = getValue(col);
  }
  if (myRecAttr == nullptr) {
    return -1;
  }

  const bool useNdbRecord = !m_scanUsingOldApi;

  if (m_transConnection->execute(NdbTransaction::NoCommit) != 0) {
    return -1;
  }

  while (true) {
    int check;
    if (useNdbRecord) {
      const char *dummy_row;
      check = nextResult(&dummy_row, true, false);
    } else {
      check = nextResult(true);
    }
    switch(check) {
    case -1:
      return -1;
    case 0: {
      const Int32 result = m_aggregation_code->ProcessRes(myRecAttr->aRef());
      if (result > 0) {
        continue;
      }
      if (result < 0) {
        setErrorCodeAbort(-result);
      }
      return -1;
    }
    case 1:
      // Scan complete.
      m_aggregation_code->PrepareResults();
      return 0;
    case 2:
      abort();
    default:
      abort();
    }
  }
}

int NdbScanOperation::DoVectorSearch(NdbRecAttr** userAttrs, Uint32 n_userAttrs) {
  DEB_TRACE();

  if (m_aggregation_code == nullptr ||
      !m_aggregation_code->finalized())
  {
    DEB_TRACE();
    setErrorCodeAbort(4560); //  NdbAggregatior::Finalise() not called.
    return -1;
  }

  NdbRecAttr* vecDistanceAttr;
  DEB_TRACE();
  vecDistanceAttr = getValue(NdbDictionary::Column::VEC_DISTANCE);
  DEB_TRACE();
  if (vecDistanceAttr == nullptr) {
    return -1;
  }

  DEB_TRACE();
  if (m_transConnection->execute(NdbTransaction::NoCommit) != 0) {
    return -1;
  }

  DEB_TRACE();
  int check = -1;
  while ((check = nextResult(true)) == 0) {
    // TODO (Zhao) handle return value;
    DEB_TRACE();
    if (!m_aggregation_code->VecProcessRes(userAttrs, n_userAttrs, vecDistanceAttr)) {
      DEB_TRACE();
      return -1;
    }
    DEB_TRACE();
  }
  DEB_TRACE();
  if (check < 0) {
    return check;
  }
  DEB_TRACE();
  m_aggregation_code->VecPrepareResults(userAttrs, n_userAttrs);
  DEB_TRACE();
  return 0;
}

void NdbScanOperation::setReadLockMode(LockMode lockMode) {
  bool lockExcl, lockHoldMode, readCommitted;
  switch (lockMode) {
    case LM_CommittedRead:
      lockExcl = false;
      lockHoldMode = false;
      readCommitted = true;
      break;
    case LM_SimpleRead:
    case LM_Read:
      lockExcl = false;
      lockHoldMode = true;
      readCommitted = false;
      break;
    case LM_Exclusive:
      lockExcl = true;
      lockHoldMode = true;
      readCommitted = false;
      m_keyInfo = 1;
      break;
    default:
      /* Not supported / invalid. */
      require(false);
      return;
  }
  theLockMode = lockMode;
  ScanTabReq *req = CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());
  Uint32 reqInfo = req->requestInfo;
  ScanTabReq::setLockMode(reqInfo, lockExcl);
  ScanTabReq::setHoldLockFlag(reqInfo, lockHoldMode);
  ScanTabReq::setReadCommittedFlag(reqInfo, readCommitted);
  req->requestInfo = reqInfo;
}

int NdbScanOperation::fix_receivers(Uint32 parallel) {
  DBUG_ENTER("NdbScanOperation::fix_receivers");
  DBUG_PRINT("info", ("parallel: %u", parallel));
  assert(parallel > 0);
  if (parallel > m_allocated_receivers) {
    const Uint32 sz =
      parallel * (5 * sizeof(char *) + sizeof(Uint8));

    /* Allocate as Uint64 to ensure proper alignment for pointers. */
    Uint64 *tmp = new Uint64[(sz + 7) / 8];
    if (tmp == nullptr) {
      setErrorCodeAbort(4000);
      DBUG_RETURN(-1);
    }
    if (m_allocated_receivers > 0) {
      // Save old receivers
      memcpy(tmp, m_receivers, m_allocated_receivers * sizeof(char *));
    }
    delete[] m_array;
    m_array = (Uint32 *)tmp;

    m_receivers = (NdbReceiver **)tmp;
    m_api_receivers = m_receivers + parallel;
    m_conf_receivers = m_api_receivers + parallel;
    m_sent_receivers = m_conf_receivers + parallel;
    m_prepared_receivers = (Uint32*)(m_sent_receivers + parallel);
    m_receiver_state = (Uint8*)(m_prepared_receivers + parallel);

    // Only get/init "new" receivers
    NdbReceiver *tScanRec;
    for (Uint32 i = m_allocated_receivers; i < parallel; i++) {
      tScanRec = theNdb->getNdbScanRec();
      if (tScanRec == nullptr) {
        setErrorCodeAbort(4000);
        DBUG_RETURN(-1);
      }  // if
      m_receivers[i] = tScanRec;
      tScanRec->init(NdbReceiver::NDB_SCANRECEIVER, this);
    }
    m_allocated_receivers = parallel;
  }

  reset_receivers(parallel, 0);
  DBUG_RETURN(0);
}

/**
 * Move receiver from send array to conf:ed array
 */
void NdbScanOperation::receiver_delivered(NdbReceiver *tRec) {
  if (m_kernel_error_code == 0) {

    DBUG_PRINT("info", ("theNdb(%p) receiver_delivered(%u),"
               " m_ordered: %u, id: %u",
      theNdb, tRec->m_index, m_ordered, tRec->m_id));

    Uint32 idx = tRec->m_list_index;
    Uint32 sent_count = m_sent_receivers_count - 1;
    if (idx != sent_count) {
      NdbReceiver *move = m_sent_receivers[sent_count];
      m_sent_receivers[idx] = move;
      move->m_list_index = idx;
    }
    m_sent_receivers_count = sent_count;

    Uint32 conf_count = m_conf_receivers_count;
    m_conf_receivers[conf_count] = tRec;
    m_conf_receivers_count = conf_count + 1;
    if (m_ordered && m_continousScan) {
      Uint32 index = tRec->m_index;
      assert(m_receiver_state[index] == ReceiverSentWaitingForResponse);
      m_receiver_state[index] = ReceiverDataAvailable;
    }
  }
}

/**
 * Remove receiver as it's completed
 */
void NdbScanOperation::receiver_completed(NdbReceiver *tRec) {
  if (m_kernel_error_code == 0) {
    DBUG_PRINT("info", ("theNdb(%p) receiver_completed(%u),"
               " m_ordered: %u, id: %u",
      theNdb, tRec->m_index, m_ordered, tRec->m_id));
    Uint32 idx = tRec->m_list_index;
    Uint32 sent_count = m_sent_receivers_count - 1;
    if (idx != sent_count) {
      NdbReceiver *move = m_sent_receivers[sent_count];
      m_sent_receivers[idx] = move;
      move->m_list_index = idx;
    }
    m_sent_receivers_count = sent_count;
    if (m_ordered && m_continousScan) {
      Uint32 index = tRec->m_index;
      assert(m_receiver_state[index] == ReceiverSentWaitingForResponse);
      m_receiver_state[index] = ReceiverClosed;
    }
  }
}

/*****************************************************************************
 * int getFirstATTRINFOScan()
 *
 * Return Value:  Return 0:   Successful
 *                Return -1:  All other cases
 * Parameters:    None:            Only allocate the first signal.
 * Remark:        When a scan is defined we need to use this method instead
 *                of insertATTRINFO for the first signal.
 *                This is because we need not to mess up the code in
 *                insertATTRINFO with if statements since we are not
 *                interested in the TCKEYREQ signal.
 *****************************************************************************/
int NdbScanOperation::getFirstATTRINFOScan() {
  NdbApiSignal *tSignal;

  tSignal = theNdb->getSignal();
  if (tSignal == nullptr) {
    setErrorCodeAbort(4000);
    return -1;
  }

  theAI_LenInCurrAI = AttrInfo::SectionSizeInfoLength;
  theATTRINFOptr = &tSignal->getDataPtrSend()[AttrInfo::SectionSizeInfoLength];
  attrInfoRemain =
      NdbApiSignal::MaxSignalWords - AttrInfo::SectionSizeInfoLength;
  tSignal->setLength(AttrInfo::SectionSizeInfoLength);
  theFirstATTRINFO = tSignal;
  theCurrentATTRINFO = tSignal;
  theCurrentATTRINFO->next(nullptr);

  return 0;
}

int NdbScanOperation::executeCursor(int nodeId) {
  /*
   * Call finaliseScanOldApi() for old style scans before
   * proceeding
   */
  NdbImpl *theImpl = theNdb->theImpl;

  if (!m_scanFinalisedOk) {
    if (theError.code == 0) {
      /* Scan defined but not prepared */
      setErrorCodeAbort(4342);
    }

    return -1;
  }

  {
    NdbTransaction *tCon = theNdbCon;

    Uint32 seq = tCon->theNodeSequence;

    if (theImpl->get_node_alive(nodeId) &&
        (theImpl->getNodeSequence(nodeId) == seq)) {
      tCon->theMagicNumber = tCon->getMagicNumber();

      if (doSendScan(nodeId) == -1) {
        return -1;
      }

      m_executed = true;  // Mark operation as executed

      return 0;
    } else {
      if (!(theImpl->get_node_stopping(nodeId) &&
            (theImpl->getNodeSequence(nodeId) == seq))) {
        TRACE_DEBUG("The node is hard dead when attempting to start a scan");
        setErrorCode(4029);
        tCon->theReleaseOnClose = true;
      } else {
        TRACE_DEBUG("The node is stopping when attempting to start a scan");
        setErrorCode(4030);
      }  // if
      tCon->theCommitStatus = NdbTransaction::Aborted;
      return -1;
    }  // if
  }
}

int NdbScanOperation::nextResult(bool fetchAllowed, bool forceSend) {
  /* Defer to NdbRecord implementation, which will copy values
   * out into the user's RecAttr objects.
   */
  const char *dummyOutRowPtr;

  if (unlikely(!m_scanUsingOldApi)) {
    /* Cannot mix NdbRecAttr and NdbRecord methods in one operation */
    setErrorCode(4284);
    DEB_TRACE();
    return -1;
  }

  DEB_TRACE();
  return nextResult(&dummyOutRowPtr, fetchAllowed, forceSend);
}

/* nextResult() for NdbRecord operation. */
int NdbScanOperation::nextResult(const char **out_row_ptr, bool fetchAllowed,
                                 bool forceSend) {
  int res;

  if ((res = nextResultNdbRecord(*out_row_ptr, fetchAllowed, forceSend)) == 0) {
    NdbBlob *tBlob = theBlobList;
    NdbRecAttr *getvalue_recattr = theReceiver.m_firstRecAttr;
    if (((UintPtr)tBlob | (UintPtr)getvalue_recattr) != 0) {
      const Uint32 idx = m_current_api_receiver;
      assert(idx < m_api_receivers_count);
      const NdbReceiver *receiver = m_api_receivers[idx];

      /* First take care of any getValue(). */
      if (getvalue_recattr != nullptr) {
        if (receiver->get_AttrValues(getvalue_recattr) == -1) {
          /* The aggregation result record (the only getValue() of an
           * aggregation scan) could not be stored: its receive buffer
           * or its RecAttr could not grow to it
           * (NdbReceiver::storeAggRecord, NdbRecAttr::receive_agg_record). */
          if (m_aggregation_code != nullptr &&
              m_aggregation_code->type() == NdbAggregator::kAggregation &&
              theError.code == 0) {
            setErrorCodeAbort(4000);
          }
          DEB_TRACE();
          return -1;
        }
      }

      /* Handle blobs. */
      if (tBlob) {
        Uint32 infoword;  // Not used for blobs
        Uint32 key_length;
        const char *key_data;
        res = receiver->get_keyinfo20(infoword, key_length, key_data);
        if (res == -1) {
          DEB_TRACE();
          return -1;
        }

        do {
          if (tBlob->atNextResultNdbRecord(key_data, key_length * 4) == -1) {
            DEB_TRACE();
            return -1;
          }
          tBlob = tBlob->theNext;
        } while (tBlob != nullptr);
        /* Flush blob part ops on behalf of user. */
        if (m_transConnection->executePendingBlobOps() == -1) {
          DEB_TRACE();
          return -1;
        }
      }
    }
    DEB_TRACE();
    return 0;
  }
  DEB_TRACE();
  return res;
}

int NdbScanOperation::nextResultCopyOut(char *buffer, bool fetchAllowed,
                                        bool forceSend) {
  const char *data;
  int result;
  if ((result = nextResult(&data, fetchAllowed, forceSend)) == 0) {
    memcpy(buffer, data, m_attribute_record->m_row_size);
  }
  return result;
}

int NdbScanOperation::nextResultNdbRecord(const char *&out_row,
                                          bool fetchAllowed, bool forceSend) {
  DBUG_ENTER("NdbScanOperation::nextResultNdbRecord");
  if (m_ordered) {
    DBUG_RETURN( ((NdbIndexScanOperation *)this)
        ->next_result_ord_ndbrecord_par(out_row, fetchAllowed, forceSend));
  }

  /* Return a row immediately if any is available. */
  while (m_current_api_receiver < m_api_receivers_count) {
    NdbReceiver *tRec = m_api_receivers[m_current_api_receiver];
    DBUG_PRINT("info", ("tRec->getNextRow on index: %u", tRec->m_index));
    out_row = tRec->getNextRow();
    if (out_row != nullptr) {
      DBUG_RETURN(0);
    }
    m_current_api_receiver++;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));
  }

  if (!fetchAllowed) {
    /*
      Application wants to be informed that no more rows are available
      immediately.
    */
    DBUG_RETURN(2);
  }

  /* Check if api side error already set */
  if (theError.code) {
    /* Scan with error set cannot be scrolled beyond cached results */
    DBUG_RETURN(-1);
  }

  /* Now we have to wait for more rows (or end-of-file on all receivers). */
  Uint32 nodeId = theNdbCon->theDBnode;
  NdbImpl *theImpl = theNdb->theImpl;
  Uint32 timeout = theImpl->get_waitfor_timeout();
  int retVal = 2;
  int limitError = 0;  // 4043 or 4044 when retVal is -4
  Uint32 idx, last;
  /*
    The rest needs to be done under mutex due to synchronization with receiver
    thread.
  */
  PollGuard poll_guard(*theImpl);

  const Uint32 seq = theNdbCon->theNodeSequence;
  Uint32 sent_before = m_sent_receivers_count;

  /* Check if kernel side error set */
  if (m_kernel_error_code != 0) {
    /* We have received an error from the kernel side
     * transfer the error to the api visible error code
     * so that it appears consistently to the user.
     */
    setErrorCode(m_kernel_error_code);
    DBUG_RETURN(-1);
  }

  if (seq == theImpl->getNodeSequence(nodeId) &&
      (m_continousScan ||
       send_next_scan(m_current_api_receiver, false) == 0)) {
    if (m_continousScan) {
      memset(&m_api_receivers[0], 0, sizeof(char*) * m_current_api_receiver);
      m_api_receivers_count -= m_current_api_receiver;
      m_current_api_receiver = 0;
      DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
        __LINE__, m_current_api_receiver));
    }
    idx = m_current_api_receiver;
    last = m_api_receivers_count;

    do {
      if (m_kernel_error_code != 0) {
        /* Kernel side error set, transfer to the api visible error code */
        setErrorCode(m_kernel_error_code);
        DBUG_RETURN(-1);
      }

      Uint32 cnt = m_conf_receivers_count;
      Uint32 sent = m_sent_receivers_count;

      DBUG_PRINT("info", ("cnt: %u, sent: %u, idx: %u, last: %u",
        cnt, sent, idx, last));

      if (cnt > 0) {
        /* New receivers with completed batches available. */
        memcpy(m_api_receivers + last, m_conf_receivers, cnt * sizeof(char *));
        last += cnt;
        theImpl->incClientStat(Ndb::ScanBatchCount, cnt);
        m_conf_receivers_count = 0;
        DBUG_PRINT("info", ("Handle m_conf_receivers: cnt: %u", cnt));
        if (sent > sent_before) {
          theImpl->flush_send_buffers();
        }
      } else if (retVal == 2 && sent > 0) {
        /* No completed... */
        theImpl->incClientStat(Ndb::WaitScanResultCount, 1);
        DBUG_PRINT("info", ("wait_scan"));
        
        /* Within the limits of Ndb::setStatementLimits() (RONDB-1124). */
        int ret_code = theImpl->wait_scan_limited(poll_guard, 3 * timeout,
                                                  nodeId, forceSend);
        if (ret_code == 0 && seq == theImpl->getNodeSequence(nodeId)) {
          DBUG_PRINT("info", ("ret_code: %d", ret_code));
          continue;
        } else if (ret_code == -1) {
          retVal = -1;
          DBUG_PRINT("info", ("ret_code: %d, idx: %u, last: %u",
            ret_code, idx, last));
        } else if (NdbImpl::is_wait_scan_limit(ret_code) &&
                   seq == theImpl->getNodeSequence(nodeId)) {
          retVal = -4;
          limitError = NdbImpl::wait_scan_limit_error(ret_code);
        } else {
          idx = last;
          retVal = -2;  // return_code;
          DBUG_PRINT("info", ("ret_code: %d, retVal = -2", ret_code));
        }
      } else if (retVal == 2) {
        /**
         * No completed & no sent -> EndOfData
         * Make sure user gets error if he tries again.
         */
        DBUG_PRINT("info", ("scanAlreadyComplete"));
        setErrorCode(Err_scanAlreadyComplete);
        DBUG_RETURN(1);
      }
      while (idx < last) {
        DBUG_PRINT("info", ("Found row, idx: %u, last: %u", idx, last));
        NdbReceiver *tRec = m_api_receivers[idx];
        if ((out_row = tRec->getNextRow()) != nullptr) {
          retVal = 0;
          DBUG_PRINT("info", ("retVal: %d found row", retVal));
          break;
        }
        idx++;
      }
      DBUG_PRINT("info", ("retVal: %d", retVal));
    } while (retVal == 2);

    m_api_receivers_count = last;
    m_current_api_receiver = idx;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u, count: %u",
      __LINE__, m_current_api_receiver, last));
    if (m_continousScan) {
      if (send_next_scan_cont(idx, last) != 0) {
        retVal = -1;
      }
      theImpl->flush_send_buffers();
    }
  } else {
    retVal = -3;
  }

  switch (retVal) {
    case 0:
    case 1:
    case 2:
      DBUG_RETURN(retVal);
    case -1:
      g_eventLogger->info(
          "NdbScanOperation::nextResultNdbRecord() 1:4008 on connection %d",
          theNdbCon->ptr2int());
      /* Mark scan as failed, needing close at kernel */
      execCLOSE_SCAN_REP(4008, true);
      setErrorCode(4008);  // Timeout
      break;
    case -2:
      setErrorCode(4028);  // Node fail
      assert(seq != theImpl->getNodeSequence(nodeId));
      break;
    case -3:  // send_next_scan -> return fail (set error-code self)
      if (theError.code == 0) setErrorCode(4028);  // seq changed = Node fail
      break;
    case -4:
      /* A statement limit (4043, 4044): as after the receive timeout
       * 4008 above, the scan is open at the kernel and close() closes
       * it. */
      execCLOSE_SCAN_REP(limitError, true);
      setErrorCode(limitError);
      break;
  }

  DBUG_PRINT("info", ("retVal: %d, return -1", retVal));
  theNdbCon->theTransactionIsStarted = false;
  DBUG_RETURN(-1);
}

int NdbScanOperation::send_next_scan(Uint32 cnt, bool stopScanFlag) {
  if (cnt > 0) {
    NdbApiSignal tSignal(theNdb->theMyRef);
    tSignal.setSignal(GSN_SCAN_NEXTREQ, refToBlock(theNdbCon->m_tcRef));

    Uint32 *theData = tSignal.getDataPtrSend();
    theData[0] = theNdbCon->theTCConPtr;
    theData[1] = (stopScanFlag == true) ? 1 : 0;
    Uint64 transId = theNdbCon->theTransactionId;
    theData[2] = (Uint32)transId;
    theData[3] = (Uint32)(transId >> 32);

    /**
     * Prepare ops
     */
    Uint32 sent_count = m_sent_receivers_count;
    Uint32 *prep_array = (cnt > 21 ? m_prepared_receivers : theData + 4);
    Uint32 sent = 0;
    for (Uint32 i = 0; i < cnt; i++) {
      NdbReceiver *tRec = m_api_receivers[i];
      if ((prep_array[sent] = tRec->m_tcPtrI) != RNIL) {
        m_sent_receivers[sent_count + sent] = tRec;
        tRec->m_list_index = sent_count + sent;
        tRec->prepareSend();
        sent++;
        DBUG_PRINT("info", ("theNdb(%p) send_next_scan(%u)",
          theNdb, tRec->m_index));
      }
    }
    memmove(m_api_receivers, m_api_receivers + cnt,
            (theParallelism - cnt) * sizeof(char *));

    int ret = 0;
    if (sent) {
      Uint32 nodeId = theNdbCon->theDBnode;
      NdbImpl *impl = theNdb->theImpl;
      if (cnt > 21) {
        tSignal.setLength(ScanNextReq::SignalLength);
        LinearSectionPtr ptr[3];
        ptr[0].p = prep_array;
        ptr[0].sz = sent;
        ret = impl->sendSignal(&tSignal, nodeId, ptr, 1);
      } else {
        tSignal.setLength(ScanNextReq::SignalLength + sent);
        ret = impl->sendSignal(&tSignal, nodeId);
      }
    }
    m_sent_receivers_count = sent_count + sent;
    m_api_receivers_count -= cnt;
    m_current_api_receiver = 0;

    DBUG_PRINT("info", ("Send SCAN_NEXTREQ: NdbScanOperation, cnt: %u"
                        ", transid[0x%x,0x%x], ApiPtrI: %u, node: %u, "
                        "stopFlag: %u, sent: %u",
      cnt,
      theData[2],
      theData[3],
      theData[0],
      theNdbCon->theDBnode,
      theData[1],
      sent));
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));

    return ret;
  } else {
    DBUG_PRINT("info", ("send_next_scan with cnt = 0"));
  }
  return 0;
}

int NdbScanOperation::send_next_scan_cont(Uint32 idx, Uint32 last) {
  if (last > idx) {
    NdbApiSignal tSignal(theNdb->theMyRef);
    tSignal.setSignal(GSN_SCAN_NEXTREQ, refToBlock(theNdbCon->m_tcRef));

    Uint32 *theData = tSignal.getDataPtrSend();
    theData[0] = theNdbCon->theTCConPtr;
    theData[1] = 0;
    Uint64 transId = theNdbCon->theTransactionId;
    theData[2] = (Uint32)transId;
    theData[3] = (Uint32)(transId >> 32);

    /**
     * Prepare ops
     */
    Uint32 cnt = last - idx;
    Uint32 sent_count = m_sent_receivers_count;
    Uint32 *prep_array = (cnt > 21 ? m_prepared_receivers : theData + 4);
    Uint32 sent = 0;
    for (Uint32 i = idx; i < last; i++) {
      /**
       * We don't need to step to the next receiver here.
       * The RonDB data nodes will automatically send the next
       * signal to the next NdbReceiver object and when this
       * NdbReceiver receives TRANSID_AI it will set the
       * m_tcPtrI. All 4 NdbReceiver objects use the same
       * m_tcPtrI (refers to a ScanFragRec record).
       *
       * Calling prepareSend has to happen on next next NdbReceiver object
       * since we already starting receiving on next object. So we get the
       * current NdbReceiver from the currently receiving, the next one is
       * the one we can currently receive on and which we ask DBTC to send
       * the next SCAN_TABCONF for when done and the one after that is the
       * one to call prepareSend on since it is the next to receive on.
       */
      NdbReceiver *tCurrentRec = m_api_receivers[i];
      Uint32 index = tCurrentRec->m_index;
      Uint32 index_high = index & 0xFFFFFFFC;
      Uint32 index_low = ((index + 1) & 3);
      index = index_high + index_low;
      Uint32 next_index_low = ((index + 2) & 3);
      NdbReceiver *tRec = m_receivers[index];
      Uint32 next_index = index_high + next_index_low;
      NdbReceiver *tNextRec = m_receivers[next_index];
      tRec->m_tcPtrI = tCurrentRec->m_tcPtrI;
      tNextRec->m_tcPtrI = tCurrentRec->m_tcPtrI;
      if ((prep_array[sent] = tRec->m_tcPtrI) != RNIL) {
        m_sent_receivers[sent_count + sent] = tRec;
        tRec->m_list_index = sent_count + sent;
        tNextRec->prepareSend();
        sent++;
#ifdef VM_TRACE
        DBUG_PRINT("info",
          ("theNdb(%p) use index %u to send_next_scan_cont(%u), m_tcPtrI: %u",
          theNdb, tCurrentRec->m_index, index, tRec->m_tcPtrI));
#endif
      }
    }
    int ret = 0;
    if (sent) {
      Uint32 nodeId = theNdbCon->theDBnode;
      NdbImpl *impl = theNdb->theImpl;
      if (cnt > 21) {
        tSignal.setLength(ScanNextReq::SignalLength);
        LinearSectionPtr ptr[3];
        ptr[0].p = prep_array;
        ptr[0].sz = sent;
        ret = impl->sendSignal(&tSignal, nodeId, ptr, 1);
      } else {
        tSignal.setLength(ScanNextReq::SignalLength + sent);
        ret = impl->sendSignal(&tSignal, nodeId);
      }
      m_sent_receivers_count = sent_count + sent;
      DBUG_PRINT("info", ("Send cont SCAN_NEXTREQ: NdbScanOperation, cnt: %u"
                          ", transid[0x%x,0x%x], ApiPtrI: %u, node: %u, "
                          "sent: %u",
        cnt,
        theData[2],
        theData[3],
        theData[0],
        theNdbCon->theDBnode,
        sent));
    } else {
      DBUG_PRINT("info", ("send_next_scan_cont with no send"));
    }
    return ret;
  } else {
    DBUG_PRINT("info", ("send_next_scan_cont with cnt = 0"));
  }
  return 0;
}

int NdbScanOperation::prepareSend(Uint32 /*TC_ConnectPtr*/,
                                  Uint64 /*TransactionId*/,
                                  NdbOperation::AbortOption) {
  abort();
  return 0;
}

int NdbScanOperation::doSend(int /*ProcessorId*/) { return 0; }

void NdbScanOperation::close(bool forceSend, bool releaseOp) {
  DBUG_ENTER("NdbScanOperation::close");
  DBUG_PRINT("enter",
             ("this: %p  tcon: %p  con: %p  force: %d  release: %d", this,
              m_transConnection, theNdbCon, forceSend, releaseOp));

  if (theNdbCon != nullptr) {
    DBUG_PRINT("info",
         ("NdbScanOperation::close() theError.code = %d "
          "m_api_receivers_count = %d "
          "m_conf_receivers_count = %d "
          "m_sent_receivers_count = %d",
      theError.code, m_api_receivers_count, m_conf_receivers_count,
      m_sent_receivers_count));

    /*
      The PollGuard has an implicit call of unlock_and_signal through the
      ~PollGuard method. This method is called implicitly by the compiler
      in all places where the object is out of context due to a return,
      break, continue or simply end of statement block
    */
    PollGuard poll_guard(*theNdb->theImpl);
    close_impl(forceSend, &poll_guard);

    for (uint i = 0; i < m_allocated_receivers; i++) {
      m_receivers[i]->release();
    }
  }

  /* Free buffer used to store scan result set.
   * Result set lifetime ends when the cursor is closed.
   */
  if (m_scan_buffer) {
    delete[] m_scan_buffer;
    m_scan_buffer = nullptr;
  }

  // Keep in local variables, as "this" might be destructed below
  NdbConnection *tCon = theNdbCon;
  NdbConnection *tTransCon = m_transConnection;
  Ndb *tNdb = theNdb;

  theNdbCon = nullptr;
  m_transConnection = nullptr;

  if (tTransCon && releaseOp) {
    NdbIndexScanOperation *tOp = (NdbIndexScanOperation *)this;

    bool ret [[maybe_unused]];
    if (theStatus != WaitResponse) {
      /**
       * Not executed yet
       */
      ret = tTransCon->releaseScanOperation(&tTransCon->m_theFirstScanOperation,
                                            &tTransCon->m_theLastScanOperation,
                                            tOp);
    } else {
      ret = tTransCon->releaseScanOperation(&tTransCon->m_firstExecutedScanOp,
                                            nullptr, tOp);
    }
    assert(ret);
  }

  // Close Txn and release all NdbOps owner by it
  tNdb->closeTransaction(tCon);
  tNdb->theImpl->decClientStat(Ndb::TransCloseCount, 1); /* Correct stats */
  assert(tNdb->theRemainingStartTransactions > 0);
  tNdb->theRemainingStartTransactions--;
  DBUG_VOID_RETURN;
}

/*
 * RonDB F31 (mysql-test/suite/ronsql_fs/findings/BUGS_TODO.md): close
 * without waiting for the close confirmation.
 *
 * close() -> close_impl() sends SCAN_NEXTREQ with the close flag for every
 * fragment scan still open and then waits (wait_scan) until TC has
 * confirmed each one; only then may the scan transaction go back to the
 * idle connections of its node.  The confirmation itself is executed by
 * whichever thread receives it (the receive thread, or the thread
 * receiving for all waiters), which updates this operation's receiver
 * counts under the client lock; the wakeup exists only because the owner
 * waits.  closeNoWait() therefore sends the requests, detaches the
 * operation from the user's transaction and parks it with its scan
 * transaction on NdbImpl::m_parked_scan_closes.  Ndb::reapParkedScanCloses()
 * finishes it at the owner's next startTransaction() / closeTransaction()
 * (or waits for it when the Ndb object is deleted).
 *
 * Only the plain case is parked: an executed scan without a kernel error,
 * no batch on its way (m_sent_receivers_count == 0: close_impl() would
 * first wait for those), not a continuous scan (four receivers per
 * fragment with their own state machine) and a live data node.  Anything
 * else, or a scan with nothing open at the data nodes, takes close().
 */
void NdbScanOperation::closeNoWait() {
  NdbTransaction *tTransCon = m_transConnection;
  bool parked = false;
  if (theNdbCon != nullptr && tTransCon != nullptr) {
    PollGuard poll_guard(*theNdb->theImpl);
    parked = close_send_nowait(&poll_guard);
  }
  if (!parked) {
    close(true, true);
    return;
  }

  // Detach from the user's transaction without releasing: the Ndb keeps
  // the operation until its scan transaction is closed.
  bool unlinked [[maybe_unused]];
  NdbIndexScanOperation *tOp = static_cast<NdbIndexScanOperation *>(this);
  if (theStatus != WaitResponse) {
    unlinked = tTransCon->unlinkScanOperation(
        &tTransCon->m_theFirstScanOperation,
        &tTransCon->m_theLastScanOperation, tOp);
  } else {
    unlinked = tTransCon->unlinkScanOperation(
        &tTransCon->m_firstExecutedScanOp, nullptr, tOp);
  }
  assert(unlinked);
  m_transConnection = nullptr;

  NdbImpl *impl = theNdb->theImpl;
  m_next_parked_close = impl->m_parked_scan_closes;
  impl->m_parked_scan_closes = this;
}

/*
 * The sending half of close_impl(), called with the client locked.
 * Returns true when close requests are outstanding and the caller parks
 * the scan.  Returns false without changing any state when the scan is not
 * eligible or nothing is open at the data nodes; close() then does the
 * whole close (close_impl() must not run on receiver lists this method
 * already rearranged).
 */
bool NdbScanOperation::close_send_nowait(PollGuard *poll_guard) {
  NdbImpl *impl = theNdb->theImpl;
  const Uint32 nodeId = theNdbCon->theDBnode;
  if (!m_executed || m_continousScan || m_kernel_error_code != 0 ||
      theError.code == 4008 || m_sent_receivers_count != 0 ||
      theNdbCon->theNodeSequence != impl->getNodeSequence(nodeId)) {
    return false;
  }

  // The receivers close_impl() would close: for an ordered scan those
  // right of m_current_api_receiver (the ones left of it were sent their
  // next request already), otherwise every api receiver; plus the conf'ed.
  const Uint32 first = m_ordered ? m_current_api_receiver : 0;
  const Uint32 api =
      m_ordered ? theParallelism - m_current_api_receiver : m_api_receivers_count;
  const Uint32 conf = m_conf_receivers_count;
  bool open = false;
  for (Uint32 i = 0; i < api && !open; i++) {
    open = (m_api_receivers[first + i]->m_tcPtrI != RNIL);
  }
  for (Uint32 i = 0; i < conf && !open; i++) {
    open = (m_conf_receivers[i]->m_tcPtrI != RNIL);
  }
  if (!open) return false;

  // As close_impl(): move the conf'ed receivers after the api ones so that
  // send_next_scan() closes all of them.
  if (m_ordered) {
    memmove(m_api_receivers, m_api_receivers + m_current_api_receiver,
            api * sizeof(char *));
  }
  memcpy(m_api_receivers + api, m_conf_receivers, conf * sizeof(char *));
  m_api_receivers_count = api + conf;
  m_conf_receivers_count = 0;

  if (send_next_scan(api + conf, true) == -1) {
    // As close_impl(): the kernel side cannot be reached; the API objects
    // are recycled when the parked close is finished.
    m_api_receivers_count = 0;
    m_sent_receivers_count = 0;
    theNdbCon->theReleaseOnClose = true;
  } else {
    poll_guard->flush_send();
  }
  // From here on this scan transaction's SCAN_TABCONF must not wake the
  // Ndb's waiter (Ndbif): nobody waits for it.
  theNdbCon->m_scan_close_nowait = true;
  return true;
}

/*
 * Whether a parked close is finished, called with the client locked.
 * With wait, waits for it as close_impl() does (timeout: 4008 and a forced
 * release; node failure: release on close).
 */
bool NdbScanOperation::parked_close_done(bool wait, PollGuard *poll_guard) {
  NdbImpl *impl = theNdb->theImpl;
  const Uint32 nodeId = theNdbCon->theDBnode;
  const Uint32 timeout = impl->get_waitfor_timeout();
  if (wait) {
    // The waiter must be woken by the confirmation now.
    theNdbCon->m_scan_close_nowait = false;
  }
  for (;;) {
    if (theNdbCon->theNodeSequence != impl->getNodeSequence(nodeId)) {
      // The data node failed: nothing is left on the kernel side.
      m_api_receivers_count = 0;
      m_conf_receivers_count = 0;
      m_sent_receivers_count = 0;
      theNdbCon->theReleaseOnClose = true;
      return true;
    }
    // A SCAN_TABREF arriving now (the TC failed the scan itself) leaves a
    // dummy conf'ed receiver when it wants a close (execCLOSE_SCAN_REP).
    // Our close was sent before it, and answers it: the TC confirms with
    // SCAN_TABCONF(EndOfData), which clears the dummy.  As in the final
    // wait of close_impl(), nothing is re-sent.
    if (m_sent_receivers_count + m_api_receivers_count +
            m_conf_receivers_count ==
        0) {
      return true;
    }
    if (!wait) return false;
    const int ret = poll_guard->wait_scan(3 * timeout, nodeId, true,
                                          &impl->m_start_time);
    if (ret == -1) {
      // No setErrorCode(4008): it records the error on m_transConnection,
      // which a parked close no longer has; the operation is released now.
      g_eventLogger->info(
          "NdbScanOperation::parked_close_done() 4008 on connection %d."
          "   Failed to close scan after timeout.",
          theNdbCon->ptr2int());
      m_api_receivers_count = 0;
      m_conf_receivers_count = 0;
      m_sent_receivers_count = 0;
      theNdbCon->theForceReleaseOnClose = true;
      return true;
    }
    if (ret == -2) {
      m_api_receivers_count = 0;
      m_conf_receivers_count = 0;
      m_sent_receivers_count = 0;
      theNdbCon->theReleaseOnClose = true;
      return true;
    }
  }
}

/*
 * Release a finished parked close: what close_impl() does first and
 * close() does after it, then the release close(releaseOp) does.  "this"
 * is returned to the free list here.
 */
void NdbScanOperation::release_parked_close() {
  if (theOperationType == OpenRangeScanRequest) {
    reinterpret_cast<NdbIndexScanOperation *>(this)->releaseIndexBoundsOldApi();
  }
  freeInterpretedCodeOldApi();
  for (Uint32 i = 0; i < m_allocated_receivers; i++) {
    m_receivers[i]->release();
  }
  if (m_scan_buffer) {
    delete[] m_scan_buffer;
    m_scan_buffer = nullptr;
  }

  NdbTransaction *tCon = theNdbCon;
  Ndb *tNdb = theNdb;
  theNdbCon = nullptr;
  m_transConnection = nullptr;
  m_next_parked_close = nullptr;

  NdbIndexScanOperation *tOp = static_cast<NdbIndexScanOperation *>(this);
  tOp->release();
  tNdb->releaseScanOperation(tOp);

  // Close the scan transaction, as close() does.
  tNdb->closeTransaction(tCon);
  tNdb->theImpl->decClientStat(Ndb::TransCloseCount, 1); /* Correct stats */
  assert(tNdb->theRemainingStartTransactions > 0);
  tNdb->theRemainingStartTransactions--;
}

void NdbScanOperation::execCLOSE_SCAN_REP(Uint32 errorCode,
                                          bool closeScanNeeded) {
  m_conf_receivers_count = 0;
  m_sent_receivers_count = 0;
  if (errorCode != 0) {
    m_kernel_error_code = errorCode;

    /**
     * closeScanNeeded  Meaning
     * 0                Scan already closed on kernel side, just
     *                  need to cleanup API side resources
     *
     * 1                Scan state exists on kernel side, we need
     *                  so send a signal with close flag to cleanup
     */
    if (closeScanNeeded) {
      /**
       * Create a dummy conf receiver so that close
       * sends a signal to close */
      m_conf_receivers_count = 1;
      m_conf_receivers[0] = m_receivers[0];
      m_conf_receivers[0]->m_tcPtrI = ~0;
    }
  }
}

void NdbScanOperation::release() {
  if (theNdbCon != nullptr || m_transConnection != nullptr) {
    close();
  }
  for (Uint32 i = 0; i < m_allocated_receivers; i++) {
    m_receivers[i]->release();
  }
  if (m_scan_buffer) {
    delete[] m_scan_buffer;
    m_scan_buffer = nullptr;
  }

  NdbOperation::release();

  if (theSCAN_TABREQ) {
    theNdb->releaseSignal(theSCAN_TABREQ);
    theSCAN_TABREQ = nullptr;
  }
}

/*
 * This method finalises an Old API defined scan
 * This is done just prior to scan execution
 * The parameters provided via the RecAttr scan interface are
 * used to create an NdbRecord based scan
 */
int NdbScanOperation::finaliseScanOldApi() {
  /* For a scan we use an NdbRecord structure for this
   * table, and add the user-requested values in a similar
   * way to the extra GetValues mechanism
   */
  assert(theOperationType == OpenScanRequest ||
         theOperationType == OpenRangeScanRequest);

  /* Prepare ScanOptions structure using saved parameters */
  ScanOptions options;
  options.optionsPresent = (ScanOptions::SO_SCANFLAGS |
                            ScanOptions::SO_PARALLEL | ScanOptions::SO_BATCH);

  options.scan_flags = m_savedScanFlagsOldApi;
  /*
   * TTL related
   * Here is where we set SO_TTL_ONLY_EXPIRED
   * from OldApi(SF_OnlyExpiredScan)
   */
  if (options.scan_flags & SF_OnlyExpiredScan) {
    options.optionsPresent |= ScanOptions::SO_TTL_ONLY_EXPIRED;
  }
  options.parallel = m_savedParallelOldApi;
  options.batch = m_savedBatchOldApi;

  if (theDistrKeyIndicator_ == 1) {
    /* User has defined a partition id specifically */
    options.optionsPresent |= ScanOptions::SO_PARTITION_ID;
    options.partitionId = theDistributionKey;
  }

  /* customData or interpretedCode should
   * already be set in the operation members - no need
   * to pass in as ScanOptions
   */

  /* Next, call scanTable, passing in some of the
   * parameters we saved
   * It will look after building the correct signals
   */
  int result = -1;

  const unsigned char *emptyMask =
      (const unsigned char *)NdbDictionaryImpl::m_emptyMask;

  if (theOperationType == OpenScanRequest)
    /* Create table scan operation with an empty
     * mask for NdbRecord values
     */
    result = scanTableImpl(m_currentTable->m_ndbrecord, m_savedLockModeOldApi,
                           emptyMask, &options, sizeof(ScanOptions));
  else {
    assert(theOperationType == OpenRangeScanRequest);
    NdbIndexScanOperation *isop = static_cast<NdbIndexScanOperation *>(this);

    if (isop->currentRangeOldApi != nullptr) {
      /* Add current bound to bound list */
      if (isop->buildIndexBoundOldApi(0) != 0) return -1;
    }

    /* If this is an ordered scan, then we need
     * the pk columns in the mask, otherwise we
     * don't
     */
    const unsigned char *resultMask =
        ((m_savedScanFlagsOldApi & (SF_OrderBy | SF_OrderByFull)) != 0)
            ? m_accessTable->m_pkMask
            : emptyMask;

    result = isop->scanIndexImpl(m_accessTable->m_ndbrecord,
                                 m_currentTable->m_ndbrecord,
                                 m_savedLockModeOldApi, resultMask,
                                 nullptr,  // All bounds added below
                                 &options, sizeof(ScanOptions));

    /* Add any bounds that were specified */
    if (isop->firstRangeOldApi != nullptr) {
      NdbRecAttr *bound = isop->firstRangeOldApi;
      while (bound != nullptr) {
        if (isop->setBound(m_accessTable->m_ndbrecord,
                           *isop->getIndexBoundFromRecAttr(bound)) != 0)
          return -1;

        bound = bound->next();
      }
    }

    isop->releaseIndexBoundsOldApi();
  }

  /* Free any scan-owned ScanFilter generated InterpretedCode
   * object
   */
  freeInterpretedCodeOldApi();

  return result;
}

void NdbScanOperation::finaliseScan() {
  DBUG_ENTER("NdbScanOperation::finaliseScan");
  int res = 0;
  assert(m_scanFinalisedOk == false);

  if (m_scanUsingOldApi) {
    /* Here we transform an set of scan definitions
     * from the 'old api' into an NdbRecord style
     * scan operation
     */
    res = finaliseScanOldApi();
  }

  ScanTabReq *scanTabReq =
    CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());

  if (m_continousScan) {
    if (ScanTabReq::getReadCommittedFlag(scanTabReq->requestInfo)) {
      ScanTabReq::setParallelOrderedScanFlag(scanTabReq->requestInfo,
                                             m_continousScan);
      m_sent_receivers_count = theParallelism / 4;
    } else {
      /**
       * No need to have four times as many receivers when not using
       * continous scan, probably a BLOB query that was converted.
       */
      theParallelism /= 4;
      m_continousScan = false;
      m_sent_receivers_count = theParallelism;
    }
  } else {
    m_sent_receivers_count = theParallelism;
  }
  DBUG_PRINT("info", ("reqinfo: 0x%x", scanTabReq->requestInfo));

  /**
   * In all cases, initialise members necessary for correct
   * nextResult() calls even without successful send of
   * the scan...
   * See bug#42545
   */
  m_curr_row = nullptr;
  if (m_ordered) {
    m_current_api_receiver = theParallelism;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));
    m_api_receivers_count = theParallelism;
  }

  m_scanFinalisedOk = (res == 0);
  DBUG_VOID_RETURN;
}

/***************************************************************************
int prepareSendScan(Uint32 aTC_ConnectPtr,
                    Uint64 aTransactionId,
                    const Uint32 * readMask)

Return Value:   Return 0 : preparation of send was successful.
                Return -1: In all other case.
Parameters:     aTC_ConnectPtr: the Connect pointer to TC.
                aTransactionId: the Transaction identity of the transaction.
Remark:         Puts the the final data into ATTRINFO signal(s)  after this
                we know the how many signal to send and their sizes
***************************************************************************/
int NdbScanOperation::prepareSendScan(Uint32 /*aTC_ConnectPtr*/,
                                      Uint64 /*aTransactionId*/,
                                      const Uint32 *readMask) {
  DBUG_ENTER("NdbScanOperation::prepareSendScan");
  if (theInterpretIndicator != 1 ||
      (theOperationType != OpenScanRequest &&
       theOperationType != OpenRangeScanRequest)) {
    setErrorCodeAbort(4005);
    DBUG_RETURN(-1);
  }

  theErrorLine = 0;

  /* All scans use NdbRecord at this stage */
  assert(m_attribute_record);

  /**
   * Prepare all receivers
   */
  theReceiver.prepareSend();
  bool keyInfo = m_keyInfo;
  Uint32 key_size = keyInfo ? m_attribute_record->m_keyLenInWords : 0;

  /**
   * Set keyinfo, nodisk and distribution key flags in
   * ScanTabReq
   *  (Always request keyinfo when using blobs)
   */
  ScanTabReq *req = CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());
  Uint32 reqInfo = req->requestInfo;
  ScanTabReq::setKeyinfoFlag(reqInfo, keyInfo);
  ScanTabReq::setNoDiskFlag(reqInfo, (m_flags & OF_NO_DISK) != 0);
  ScanTabReq::setReadCommittedBaseFlag(reqInfo, theReadCommittedBaseIndicator);

  /* Set distribution key info if required */
  ScanTabReq::setDistributionKeyFlag(reqInfo, theDistrKeyIndicator_);
  ScanTabReq::setDistributionKeyIntervalFlag(
      req->storedProcId, m_pruneState == SPS_PARTITION_HASH_INTERVAL);
  /*
   * Tell DBTC when the distribution key is a distinct partition id, so it
   * is resolved as an exact fragment id and never mistaken for a hash.
   * This makes setPartitionId()/SO_PARTITION_ID scans (e.g. TTL purge)
   * work on tables with partition hash fanout. Old data nodes store
   * storedProcId unmasked, so the bit may only be sent when all data
   * nodes understand the extended request-info bits.
   */
  ScanTabReq::setDistributionKeyPartIdFlag(
      req->storedProcId,
      (m_pruneState == SPS_FIXED) && m_pruningKeyPartitionId &&
          ndbd_support_partition_hash_fanout(theNdb->getMinDbNodeVersion()));
  /*
   * A rate limit must not stop the scans of a replica applier. This bit has
   * the same requirement on the data nodes as the one above. Data nodes that
   * understand the extended bits, but not this one, ignore it.
   */
  ScanTabReq::setReplicaApplierFlag(
      req->storedProcId,
      m_transConnection->m_replica_applier &&
          ndbd_support_partition_hash_fanout(theNdb->getMinDbNodeVersion()));

  /* Set aggregation information */
  if (m_aggregation_code != nullptr) {
    ScanTabReq::setAggregation(reqInfo, 1);
  }
  /*
   * TTL related
   */
  ScanTabReq::setTTLIgnoreFlag(reqInfo, (m_flags & OF_TTL_IGNORE) != 0);
  ScanTabReq::setTTLOnlyExpiredFlag(reqInfo, (m_flags & OF_TTL_ONLY_EXPIRED) != 0);
  ScanTabReq::setRingBufferShowMetaFlag(reqInfo,
      (m_flags & OF_RING_BUFFER_SHOW_META) != 0);

  req->distributionKey = theDistributionKey;
  theSCAN_TABREQ->setLength(ScanTabReq::StaticLength + theDistrKeyIndicator_);

  if ((m_flags & OF_TTL_ONLY_EXPIRED) != 0) {
    req->ttlPurgeWindowSize = theTTLPurgeWindowSize;
    theSCAN_TABREQ->setLength(ScanTabReq::StaticLength +
                              2 /* 1 field padding for theDistributionKey */);
  }
  Uint32 user_id = theNdbCon->m_user_id;
  if (user_id != RNIL) {
    /* Extend length to fit all optional fields including user id + version */
    theSCAN_TABREQ->setLength(ScanTabReq::StaticLength + 4);
    req->userId = user_id;
    req->userIdVersion = theNdbCon->m_user_id_version;
    ScanTabReq::setUserIdFlag(reqInfo, 1);
  }
  req->requestInfo = reqInfo;

  /* All scans use NdbRecord internally */
  assert(theStatus == UseNdbRecord);

  /* Shared and exclusive scans use the same 10-bit takeover op number. */
  const bool locking = ScanTabReq::getLockMode(reqInfo) ||
                       !ScanTabReq::getReadCommittedFlag(reqInfo);
  const Uint32 def_max_batch_size = locking
      ? MAX_PARALLEL_OP_PER_SCAN_WITH_LOCK : MAX_PARALLEL_OP_PER_SCAN_RC;
  /**
   * The number of records sent by each LQH is calculated and the kernel
   * is informed of this number by updating the SCAN_TABREQ signal
   */
  Uint32 batch_size = req->first_batch_size;  // Possibly user specified
  Uint32 batch_byte_size = 0;
  theReceiver.calculate_batch_size(theParallelism,
                                   batch_size,
                                   batch_byte_size,
                                   def_max_batch_size);
  /**
   * Calculate memory req. for the NdbReceiverBuffer and its row buffer:
   *
   * Scan results are stored into a buffer in a 'packed' format
   * by the NdbReceiver. When each row is fetched (made 'current'),
   * NdbReceiver unpack it into a row buffer as specified by the
   * NdbRecord argument (and RecAttrs are put into their destination)
   */
  Uint32 bufsize = 0;
  NdbReceiver::result_bufsize(m_attribute_record, readMask,
                              theReceiver.m_firstRecAttr, key_size,
                              m_read_range_no,
                              false,  // No correlation
                              1, batch_size, batch_byte_size, bufsize);

  assert((bufsize % sizeof(Uint32)) == 0);  // Size returned as Uint32 aligned

  /* Calculate row buffer size, align it for (hopefully) improved memory access.
   */
  Uint32 full_rowsize =
      NdbReceiver::ndbrecord_rowsize(m_attribute_record, m_read_range_no);

  const bool agg_records =
      m_aggregation_code != nullptr &&
      m_aggregation_code->type() == NdbAggregator::kAggregation;
  if (agg_records) {
    /**
     * In aggregation mode, we redefine the batch: a batch is one
     * aggregation result record, received into a buffer that grows when
     * the record does not fit (NdbReceiver::storeAggRecord).
     *
     * Without GROUP BY, the record is one group: the buffer starts at the
     * typical size of one group, which assumes short strings.  With
     * GROUP BY, the data node packs groups into a record up to
     * DEF_AGG_RESULT_BATCH_BYTES, a constant of the data node that
     * batch_byte_size does not change, and a fragment with more groups
     * than fit in one record fills each record to it, which is the case
     * the batches are for: that buffer starts at the batch target, or at
     * one typical group if that is larger.  A record over the start size
     * (a group larger than the batch target, or longer strings than
     * assumed) grows that receiver's buffer, which keeps its new size
     * for the later batches.
     */
    batch_size = 1;
    batch_byte_size = DEF_AGG_RESULT_BATCH_BYTES;
    Uint32 record_bytes = m_aggregation_code->typical_record_bytes();
    if (m_aggregation_code->n_gb_cols() != 0 &&
        record_bytes < DEF_AGG_RESULT_BATCH_BYTES) {
      record_bytes = DEF_AGG_RESULT_BATCH_BYTES;
    }
    bufsize = NdbReceiver::aggregation_bufsize(record_bytes);
  }

  /**
   * Allocate total buffers for all fragments in one big chunk.
   * Allocated as Uint32 to fulfill alignment req for NdbReceiveBuffers.
   */
  assert(theParallelism > 0);
  const Uint32 alloc_size =
      ((full_rowsize + bufsize) * theParallelism) / sizeof(Uint32);
  Uint32 *buf = new Uint32[alloc_size];
  DBUG_EXECUTE_IF("ndb_scanbuff_oom", {
    g_eventLogger->info("DBUG_EXECUTE_IF(ndb_scanbuff_oom...");
    delete[] buf;
    buf = nullptr;
  });
  if (!buf) {
    setErrorCodeAbort(4000);  // "Memory allocation error"
    DBUG_RETURN(-1);
  }
  assert(m_scan_buffer == nullptr);
  m_scan_buffer = buf;

  if (batch_size > MAX_PARALLEL_OP_PER_SCAN_WITH_LOCK) {
    if (ndbd_support_large_batch_size(
        theReceiver.m_ndb->getMinDbNodeVersion())) {
      ScanTabReq::setScanBatch(req->requestInfo, 0);
    } else {
      batch_size = MAX_PARALLEL_OP_PER_SCAN_WITH_LOCK;
      ScanTabReq::setScanBatch(req->requestInfo, batch_size);
    }
  } else {
    ScanTabReq::setScanBatch(req->requestInfo, batch_size);
  }
  req->batch_byte_size = batch_byte_size;
  req->first_batch_size = batch_size;

  DBUG_PRINT("info", ("do_setup_ndbrecord on %u receiver objects",
    theParallelism));

  for (Uint32 i = 0; i < theParallelism; i++) {
    m_receivers[i]->do_setup_ndbrecord(m_attribute_record,
                                       reinterpret_cast<char *>(buf),
                                       m_read_range_no, (key_size > 0));
    buf += full_rowsize / sizeof(Uint32);

    NdbReceiverBuffer *recbuf =
        NdbReceiver::initReceiveBuffer(buf, bufsize, batch_size);

    m_receivers[i]->prepareReceive(recbuf, agg_records);
    buf += bufsize / sizeof(Uint32);
  }

  /* Update ATTRINFO section sizes info */
  if (doSendSetAISectionSizes() == -1) {
    DBUG_RETURN(-1);
  }

  DBUG_RETURN(0);
  return 0;
}

int NdbScanOperation::doSendSetAISectionSizes() {
  // Set the scan AI section sizes.
  Uint32 *sectionSizesPtr = theFirstATTRINFO->getDataPtrSend();
  *sectionSizesPtr++ = theInitialReadSize;
  *sectionSizesPtr++ = theInterpretedSize;
  *sectionSizesPtr++ = 0;  // Update size
  *sectionSizesPtr++ = 0;  // Final read size
  *sectionSizesPtr = theSubroutineSize;

  return 0;
}

/*****************************************************************************
int doSendScan()

Return Value:   Return >0 : send was successful, returns number of signals sent
                Return -1: In all other case.
Parameters:     aProcessorId: Receiving processor node
Remark:         Sends the ATTRINFO signal(s)
*****************************************************************************/
int NdbScanOperation::doSendScan(int aProcessorId) {
  DBUG_ENTER("NdbScanOperation::doSendScan");
  if (theInterpretIndicator != 1 ||
      (theOperationType != OpenScanRequest &&
       theOperationType != OpenRangeScanRequest)) {
    setErrorCodeAbort(4005);
    DBUG_RETURN(-1);
  }

  assert(theSCAN_TABREQ != nullptr);

  /* Check that we don't have too much AttrInfo */
  if (unlikely(theTotalCurrAI_Len > ScanTabReq::MaxTotalAttrInfo)) {
    setErrorCode(4257);
    DBUG_RETURN(-1);
  }

  ScanTabReq *scanTabReq =
    CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());

  DBUG_PRINT("info", ("Send SCAN_TABREQ: NdbScanOperation, reqinfo: 0x%x"
                      ", theParallelism: %u",
    scanTabReq->requestInfo,
    theParallelism));

  /* SCANTABREQ always has 2 mandatory sections and an optional
   * third section
   * Section 0 : List of receiver Ids NDBAPI has allocated
   *             for the scan
   * Section 1 : ATTRINFO section
   * Section 2 : Optional KEYINFO section
   */
  GenericSectionPtr secs[3];
  LinearSectionIterator receiverIdIterator(m_prepared_receivers,
                                           theParallelism);
  SignalSectionIterator attrInfoIter(theFirstATTRINFO);
  SignalSectionIterator keyInfoIter(theSCAN_TABREQ->next());

  secs[0].sectionIter = &receiverIdIterator;
  secs[0].sz = theParallelism;

  secs[1].sectionIter = &attrInfoIter;
  secs[1].sz = theTotalCurrAI_Len;

  Uint32 numSections = 2;

  if (theTupKeyLen) {
    secs[2].sectionIter = &keyInfoIter;
    secs[2].sz = theTupKeyLen;
    numSections = 3;
  }

  NdbImpl *impl = theNdb->theImpl;
  {
    const Ndb::ClientStatistics counterIndex =
        (numSections == 3) ? Ndb::RangeScanCount : Ndb::TableScanCount;
    impl->incClientStat(counterIndex, 1);
    if (getPruned()) impl->incClientStat(Ndb::PrunedScanCount, 1);
  }
  bool forceShort = impl->forceShortRequests;
  bool sendLong = !forceShort;

  if (sendLong) {
    /* Send Fragmented as SCAN_TABREQ can be large */
    if (impl->sendFragmentedSignal(theSCAN_TABREQ, aProcessorId, &secs[0],
                                   numSections) == -1) {
      setErrorCode(4002);
      DBUG_RETURN(-1);
    }
    DBUG_PRINT("info", ("Sent SCAN_TABREQ to node %u", aProcessorId));
  } else {
    /* Send a 'short' SCANTABREQ - e.g. long SCANTABREQ
     * with signalIds as first section, followed by
     * AttrInfo and KeyInfo trains
     */
    Uint32 attrInfoLen = secs[1].sz;
    Uint32 keyInfoLen = (numSections == 3) ? secs[2].sz : 0;

    Uint32 connectPtr = scanTabReq->apiConnectPtr;
    Uint32 transId1 = scanTabReq->transId1;
    Uint32 transId2 = scanTabReq->transId2;

    /* Modify ScanTabReq to carry length of keyinfo and attrinfo */
    scanTabReq->attrLenKeyLen = (keyInfoLen << 16) | attrInfoLen;

    /* Send with receiver Ids as first and only section */
    if (impl->sendSignal(theSCAN_TABREQ, aProcessorId, &secs[0], 1) == -1) {
      setErrorCode(4002);
      DBUG_RETURN(-1);
    }

    if (keyInfoLen) {
      GSIReader keyInfoReader(secs[2].sectionIter);
      theSCAN_TABREQ->theVerId_signalNumber = GSN_KEYINFO;
      KeyInfo *keyInfo = (KeyInfo *)theSCAN_TABREQ->getDataPtrSend();
      keyInfo->connectPtr = connectPtr;
      keyInfo->transId[0] = transId1;
      keyInfo->transId[1] = transId2;

      while (keyInfoLen) {
        Uint32 dataWords = MIN(keyInfoLen, KeyInfo::DataLength);
        keyInfoReader.copyNWords(&keyInfo->keyData[0], dataWords);
        theSCAN_TABREQ->setLength(KeyInfo::HeaderLength + dataWords);

        if (impl->sendSignal(theSCAN_TABREQ, aProcessorId) == -1) {
          setErrorCode(4002);
          DBUG_RETURN(-1);
        }
        keyInfoLen -= dataWords;
      }
    }

    GSIReader attrInfoReader(secs[1].sectionIter);
    theSCAN_TABREQ->theVerId_signalNumber = GSN_ATTRINFO;
    AttrInfo *attrInfo = (AttrInfo *)theSCAN_TABREQ->getDataPtrSend();
    attrInfo->connectPtr = connectPtr;
    attrInfo->transId[0] = transId1;
    attrInfo->transId[1] = transId2;

    while (attrInfoLen) {
      Uint32 dataWords = MIN(attrInfoLen, AttrInfo::DataLength);
      attrInfoReader.copyNWords(&attrInfo->attrData[0], dataWords);
      theSCAN_TABREQ->setLength(AttrInfo::HeaderLength + dataWords);

      if (impl->sendSignal(theSCAN_TABREQ, aProcessorId) == -1) {
        setErrorCode(4002);
        DBUG_RETURN(-1);
      }
      attrInfoLen -= dataWords;
    }
  }

  theStatus = WaitResponse;
  DBUG_RETURN(1); // 1 signal sent
}  // NdbOperation::doSendScan()

/* This method retrieves a pointer to the keyinfo for the current
 * row - it is used when creating a scan takeover operation
 */
int NdbScanOperation::getKeyFromKEYINFO20(Uint32 *data, Uint32 &size) {
  NdbRecAttr *tRecAttr = m_curr_row;
  if (tRecAttr) {
    const Uint32 *src = (Uint32 *)tRecAttr->aRef();

    assert(tRecAttr->get_size_in_bytes() > 0);
    assert(tRecAttr->get_size_in_bytes() < 65536);
    const Uint32 len = (tRecAttr->get_size_in_bytes() + 3) / 4 - 1;

    assert(size >= len);
    memcpy(data, src, 4 * len);
    size = len;
    return 0;
  }
  return -1;
}

/*****************************************************************************
 * NdbOperation* takeOverScanOp(NdbTransaction* updateTrans);
 *
 * Parameters:     The update transactions NdbTransaction pointer.
 * Return Value:   A reference to the transferred operation object
 *                   or NULL if no success.
 * Remark:         Take over the scanning transactions NdbOperation
 *                 object for a tuple to an update transaction,
 *                 which is the last operation read in nextScanResult()
 *                 (theNdbCon->thePreviousScanRec)
 *
 *     FUTURE IMPLEMENTATION:   (This note was moved from header file.)
 *     In the future, it will even be possible to transfer
 *     to a NdbTransaction on another Ndb-object.
 *     In this case the receiving NdbTransaction-object must call
 *     a method receiveOpFromScan to actually receive the information.
 *     This means that the updating transactions can be placed
 *     in separate threads and thus increasing the parallelism during
 *     the scan process.
 ****************************************************************************/
NdbOperation *NdbScanOperation::takeOverScanOp(OperationType opType,
                                               NdbTransaction *pTrans) {
  if (!m_scanUsingOldApi) {
    setErrorCodeAbort(4284);
    return nullptr;
  }

  if (!m_keyInfo) {
    // Cannot take over lock if no keyinfo was requested
    setErrorCodeAbort(4604);
    return nullptr;
  }

  /*
   * Get the Keyinfo from the NdbRecord result row
   */
  Uint32 infoword = 0;
  Uint32 len = 0;
  const char *src = nullptr;

  Uint32 idx = m_current_api_receiver;
  if (idx >= m_api_receivers_count) return nullptr;
  const NdbReceiver *receiver = m_api_receivers[m_current_api_receiver];

  /* Get this row's KeyInfo data */
  int res = receiver->get_keyinfo20(infoword, len, src);
  if (res == -1) return nullptr;

  NdbOperation *newOp = pTrans->getNdbOperation(m_currentTable);
  if (newOp == nullptr) {
    return nullptr;
  }
  pTrans->theSimpleState = 0;

  assert(len > 0);
  assert(len < 16384);

  newOp->theTupKeyLen = len;
  newOp->theOperationType = opType;
  newOp->m_abortOption = AbortOnError;
  switch (opType) {
    case (ReadRequest):
      newOp->theLockMode = theLockMode;
      [[fallthrough]];
    case (DeleteRequest):
      newOp->theStatus = GetValue;
      break;
    default:
      newOp->theStatus = SetValue;
  }
  const Uint32 tScanInfo = infoword & 0x3FFFF;
  const Uint32 tTakeOverFragment = infoword >> 20;
  {
    UintR scanInfo = 0;
    TcKeyReq::setTakeOverScanFlag(scanInfo, 1);
    TcKeyReq::setTakeOverScanFragment(scanInfo, tTakeOverFragment);
    TcKeyReq::setTakeOverScanInfo(scanInfo, tScanInfo);
    newOp->theScanInfo = scanInfo;
    newOp->theDistrKeyIndicator_ = 1;
    newOp->theDistributionKey = tTakeOverFragment;
  }

  /*
   * TTL related
   * A take-over operation inherits the scan's only-expired marker: a row
   * taken over from an SF_OnlyExpiredScan (the TTL purge) can only be an
   * expired row. Downstream blocks use the marker to classify the operation,
   * e.g. DBTUP excludes only-expired deletes from the fragment's
   * committed-changes counter so that the TTL purge does not abort a
   * concurrent copying ALTER TABLE via its commit-count change detection.
   */
  newOp->m_flags |= (m_flags & OF_TTL_ONLY_EXPIRED);

  // Copy the first 8 words of key info from KEYINF20 into TCKEYREQ
  TcKeyReq *tcKeyReq = CAST_PTR(TcKeyReq, newOp->theTCREQ->getDataPtrSend());
  Uint32 i = MIN(TcKeyReq::MaxKeyInfo, len);
  memcpy(tcKeyReq->keyInfo, src, 4 * i);
  src += i * 4;

  if (i < len) {
    NdbApiSignal *tSignal = theNdb->getSignal();
    newOp->theTCREQ->next(tSignal);

    Uint32 left = len - i;
    while (tSignal && left > KeyInfo::DataLength) {
      tSignal->setSignal(GSN_KEYINFO, refToBlock(pTrans->m_tcRef));
      tSignal->setLength(KeyInfo::MaxSignalLength);
      KeyInfo *keyInfo = CAST_PTR(KeyInfo, tSignal->getDataPtrSend());
      memcpy(keyInfo->keyData, src, 4 * KeyInfo::DataLength);
      src += 4 * KeyInfo::DataLength;
      left -= KeyInfo::DataLength;

      tSignal->next(theNdb->getSignal());
      tSignal = tSignal->next();
      newOp->theLastKEYINFO = tSignal;
    }

    if (tSignal && left > 0) {
      tSignal->setSignal(GSN_KEYINFO, refToBlock(pTrans->m_tcRef));
      tSignal->setLength(KeyInfo::HeaderLength + left);
      newOp->theLastKEYINFO = tSignal;
      KeyInfo *keyInfo = CAST_PTR(KeyInfo, tSignal->getDataPtrSend());
      memcpy(keyInfo->keyData, src, 4 * left);
    }
  }
  /* create blob handles automatically for a delete - other ops must
   * create manually
   */
  if (opType == DeleteRequest && m_currentTable->m_noOfBlobs != 0) {
    for (unsigned i = 0; i < m_currentTable->m_columns.size(); i++) {
      NdbColumnImpl *c = m_currentTable->m_columns[i];
      assert(c != nullptr);
      if (c->getBlobType()) {
        if (newOp->getBlobHandle(pTrans, c) == nullptr) return nullptr;
      }
    }
  }

  return newOp;
}

NdbOperation *NdbScanOperation::takeOverScanOpNdbRecord(
    OperationType opType, NdbTransaction *pTrans, const NdbRecord *record,
    char *row, const unsigned char *mask,
    const NdbOperation::OperationOptions *opts, Uint32 sizeOfOptions) {
  int res;

  if (!m_attribute_record) {
    setErrorCodeAbort(4284);
    return nullptr;
  }
  if (!record) {
    setErrorCodeAbort(4285);
    return nullptr;
  }
  if (!m_keyInfo) {
    // Cannot take over lock if no keyinfo was requested
    setErrorCodeAbort(4604);
    return nullptr;
  }
  if (record->flags & NdbRecord::RecIsIndex) {
    /* result_record must be a base table ndbrecord, not an index ndbrecord */
    setErrorCodeAbort(4340);
    return nullptr;
  }
  if (m_blob_lock_upgraded) {
    /* This was really a CommittedRead scan, which does not support
     * lock takeover
     */
    /* takeOverScanOp, to take over a scanned row one must explicitly
     * request keyinfo on readTuples call
     */
    setErrorCodeAbort(4604);
    return nullptr;
  }

  NdbOperation *op = pTrans->getNdbOperation(record->table, nullptr);
  if (!op) return nullptr;

  pTrans->theSimpleState = 0;
  op->theStatus = NdbOperation::UseNdbRecord;
  op->theOperationType = opType;
  op->m_abortOption = AbortOnError;
  op->m_key_record = nullptr;  // This means m_key_row has KEYINFO20 data
  op->m_attribute_record = record;
  /*
    The m_key_row pointer is only valid until next call of
    nextResult(fetchAllowed=true). But that is ok, since the lock is also
    only valid until that time, so the application must execute() the new
    operation before then.
   */

  /* Now find the current row, and extract keyinfo. */
  Uint32 idx = m_current_api_receiver;
  if (idx >= m_api_receivers_count) return nullptr;
  const NdbReceiver *receiver = m_api_receivers[m_current_api_receiver];
  Uint32 infoword;
  res = receiver->get_keyinfo20(infoword, op->m_keyinfo_length, op->m_key_row);
  if (res == -1) return nullptr;
  Uint32 scanInfo = 0;
  TcKeyReq::setTakeOverScanFlag(scanInfo, 1);
  Uint32 fragment = infoword >> 20;
  TcKeyReq::setTakeOverScanFragment(scanInfo, fragment);
  TcKeyReq::setTakeOverScanInfo(scanInfo, infoword & 0x3FFFF);
  op->theScanInfo = scanInfo;
  op->theDistrKeyIndicator_ = 1;
  op->theDistributionKey = fragment;

  op->m_attribute_row = row;
  AttributeMask readMask;
  record->copyMask(readMask.rep.data, mask);

  if (opType == ReadRequest || opType == ReadExclusive) {
    op->theLockMode = theLockMode;
    /*
     * Apart from taking over the row lock, we also support reading again,
     * though typical usage will probably use an empty mask to read nothing.
     */
    op->theReceiver.getValues(record, row);
  } else if (opType == DeleteRequest && row != nullptr) {
    /* Delete with a 'pre-read' - prepare the Receiver */
    op->theReceiver.getValues(record, row);
  }

  /* Handle any OperationOptions */
  if (opts != nullptr) {
    /* Delegate to static method in NdbOperation */
    Uint32 result =
        NdbOperation::handleOperationOptions(opType, opts, sizeOfOptions, op);
    if (result != 0) {
      setErrorCodeAbort(result);
      return nullptr;
    }
  }

  /* Setup Blob handles... */
  switch (opType) {
    case ReadRequest:
    case ReadExclusive:
    case UpdateRequest:
      if (unlikely(record->flags & NdbRecord::RecHasBlob)) {
        if (op->getBlobHandlesNdbRecord(pTrans, readMask.rep.data) == -1)
          return nullptr;
      }

      break;

    case DeleteRequest:
      /* Create blob handles if required, to properly delete all blob parts
       * If a pre-delete-read was requested, check that it does not ask for
       * Blob columns to be read.
       */
      if (unlikely(record->flags & NdbRecord::RecTableHasBlob)) {
        if (op->getBlobHandlesNdbRecordDelete(pTrans, row != nullptr,
                                              readMask.rep.data) == -1)
          return nullptr;
      }
      break;
    default:
      assert(false);
      return nullptr;
  }

  /* Now prepare the signals to be sent...
   */
  int returnCode = op->buildSignalsNdbRecord(
      pTrans->theTCConPtr, pTrans->theTransactionId, readMask.rep.data);

  if (returnCode) {
    // buildSignalsNdbRecord should have set the error status
    // So we can return NULL
    return nullptr;
  }

  return op;
}

NdbBlob *NdbScanOperation::getBlobHandle(const char *anAttrName) {
  const NdbColumnImpl *col = m_currentTable->getColumn(anAttrName);

  if (col != nullptr) {
    /* We need the row KeyInfo for Blobs
     * Old Api scans have saved flags at this point
     */
    if (m_scanUsingOldApi)
      m_savedScanFlagsOldApi |= SF_KeyInfo;
    else
      m_keyInfo = 1;

    return NdbOperation::getBlobHandle(m_transConnection, col);
  } else {
    setErrorCode(4004);
    return nullptr;
  }
}

NdbBlob *NdbScanOperation::getBlobHandle(Uint32 anAttrId) {
  const NdbColumnImpl *col = m_currentTable->getColumn(anAttrId);

  if (col != nullptr) {
    /* We need the row KeyInfo for Blobs
     * Old Api scans have saved flags at this point
     */
    if (m_scanUsingOldApi)
      m_savedScanFlagsOldApi |= SF_KeyInfo;
    else
      m_keyInfo = 1;

    return NdbOperation::getBlobHandle(m_transConnection, col);
  } else {
    setErrorCode(4004);
    return nullptr;
  }
}

/**
 * getValue_NdbRecord_scan
 * This variant is called when the ScanOptions::GETVALUE mechanism is
 * used to add extra GetValues to an NdbRecord defined scan.
 * It is not used for supporting old-Api scans
 */
NdbRecAttr*
NdbScanOperation::getValue_NdbRecord_scan(const NdbColumnImpl* attrInfo,
                                          char* aValue,
                                          Uint32 aStartPos,
                                          Uint32 aSize) {
  DBUG_ENTER("NdbScanOperation::getValue_NdbRecord_scan");

  if (attrInfo == nullptr) {
    // Aggregation result column — no ATTRINFO needed, just a RecAttr
    // to receive the aggregation data from TRANSID_AI.
    if (m_aggregation_code == nullptr) {
      setErrorCodeAbort(4004);
      DBUG_RETURN(nullptr);
    }
    NdbRecAttr *ra = theReceiver.getValue(nullptr, aValue);
    if (!ra) {
      setErrorCodeAbort(4000);
      DBUG_RETURN(nullptr);
    }
    DBUG_RETURN(ra);
  }

  int res;
  NdbRecAttr *ra;
  DBUG_PRINT("info", ("Column: %u", attrInfo->m_attrId));

  if (attrInfo->m_storageType == NDB_STORAGETYPE_DISK) {
    m_flags &= ~Uint8(OF_NO_DISK);
  }

  Uint32 extraAI = (aStartPos + (aSize << 16));
  res = insertATTRINFOHdr_NdbRecord(attrInfo->m_attrId, 0);
  if (unlikely(res == 0 && extraAI != 0)) {
    if (unlikely((attrInfo->getType() !=
                  NdbDictionary::Column::Longvarbinary) &&
                  attrInfo->getType() !=
                  NdbDictionary::Column::Varbinary)) {
      setErrorCodeAbort(4566);
      DBUG_RETURN(nullptr);
    }
    res= insertATTRINFOData_NdbRecord((const char*)&extraAI, 4);
  }
  if (res==-1)
    DBUG_RETURN(NULL);

  theInitialReadSize= theTotalCurrAI_Len - AttrInfo::SectionSizeInfoLength;
  ra = theReceiver.getValue(attrInfo, aValue, aStartPos, aSize);
  if (!ra) {
    setErrorCodeAbort(4000);
    DBUG_RETURN(nullptr);
  }
  theErrorLine++;
  DBUG_RETURN(ra);
}

/**
 * getValue_NdbRecAttr_scan
 * This variant is called when the old Api getValue() method is called
 * against a ScanOperation.  It adds a RecAttr object to the scan.
 * Signals to request that the value be read are added when the old Api
 * scan is finalised.
 * This method is not used to process ScanOptions::GETVALUE extra gets
 */
NdbRecAttr*
NdbScanOperation::getValue_NdbRecAttr_scan(const NdbColumnImpl* attrInfo,
                                           char* aValue,
                                           Uint32 aStartPos,
                                           Uint32 aSize)
{
  NdbRecAttr *recAttr = nullptr;

  /* Get a RecAttr object, which is linked in to the Receiver's
   * RecAttr linked list, and return to caller
   */
  if (attrInfo != nullptr) {
    if (attrInfo->m_storageType == NDB_STORAGETYPE_DISK) {
      m_flags &= ~Uint8(OF_NO_DISK);
    }
  
    recAttr = theReceiver.getValue(attrInfo,
                                   aValue,
                                   aStartPos,
                                   aSize);
    
    if (recAttr != nullptr)
      theErrorLine++;
    else {
      /* MEMORY ALLOCATION ERROR */
      setErrorCodeAbort(4000);
    }
  } else {
    if (m_aggregation_code != nullptr) {
      recAttr = theReceiver.getValue(nullptr, aValue);
    } else {
      /* Attribute name or id not found in the table */
      setErrorCodeAbort(4004);
    }
  }

  return recAttr;
}

NdbRecAttr*
NdbScanOperation::getValue_impl(const NdbColumnImpl *attrInfo,
                                char *aValue,
                                Uint32 aStartPos,
                                Uint32 aSize)
{
  if (theStatus == UseNdbRecord)
    return getValue_NdbRecord_scan(attrInfo,
                                   aValue,
                                   aStartPos,
                                   aSize);
  else
    return getValue_NdbRecAttr_scan(attrInfo,
                                    aValue,
                                    aStartPos,
                                    aSize);
}

NdbIndexScanOperation::NdbIndexScanOperation(Ndb *aNdb)
    : NdbScanOperation(aNdb, NdbOperation::OrderedIndexScan) {
  firstRangeOldApi = nullptr;
  lastRangeOldApi = nullptr;
  currentRangeOldApi = nullptr;
}

NdbIndexScanOperation::~NdbIndexScanOperation() {}

int NdbIndexScanOperation::setBound(const char *anAttrName, int type,
                                    const void *aValue) {
  return setBound(m_accessTable->getColumn(anAttrName), type, aValue);
}

int NdbIndexScanOperation::setBound(Uint32 anAttrId, int type,
                                    const void *aValue) {
  return setBound(m_accessTable->getColumn(anAttrId), type, aValue);
}

int NdbIndexScanOperation::equal_impl(const NdbColumnImpl *anAttrObject,
                                      const char *aValue) {
  return setBound(anAttrObject, BoundEQ, aValue);
}

NdbRecAttr*
NdbIndexScanOperation::getValue_impl(const NdbColumnImpl* attrInfo,
                                     char* aValue,
                                     Uint32 aStartPos,
                                     Uint32 aSize){
  /* Defer to ScanOperation implementation */
  // TODO : IndexScans always fetch PK columns via their key NdbRecord
  // If the user also requests them, we should avoid fetching them
  // twice.
  return NdbScanOperation::getValue_impl(attrInfo,
                                         aValue,
                                         aStartPos,
                                         aSize);
}

/* Helper for setBound called via the old Api.  
 * Key bound information is stored in the operation for later
 * processing using the normal NdbRecord setBound interface.
 */
int NdbIndexScanOperation::setBoundHelperOldApi(
    OldApiBoundInfo &boundInfo, Uint32 maxKeyRecordBytes [[maybe_unused]],
    Uint32 index_attrId, Uint32 valueLen, bool inclusive, Uint32 byteOffset,
    Uint32 nullbit_byte_offset, Uint32 nullbit_bit_in_byte,
    const void *aValue) {
  Uint32 presentBitMask = (1 << (index_attrId & 0x1f));

  if ((boundInfo.keysPresentBitmap & presentBitMask) != 0) {
    /* setBound() called twice for same key */
    setErrorCodeAbort(4522);
    return -1;
  }

  /* Set bit in mask for key column presence */
  boundInfo.keysPresentBitmap |= presentBitMask;

  if ((index_attrId + 1) > boundInfo.highestKey) {
    // New highest key, check previous keys
    // are non-strict
    if (boundInfo.highestSoFarIsStrict) {
      /* Invalid set of range scan bounds */
      setErrorCodeAbort(4259);
      return -1;
    }
    boundInfo.highestKey = (index_attrId + 1);
    boundInfo.highestSoFarIsStrict = !inclusive;
  } else {
    /* Not highest, key, better not be strict */
    if (!inclusive) {
      /* Invalid set of range scan bounds */
      setErrorCodeAbort(4259);
      return -1;
    }
  }

  if (aValue != nullptr) {
    /* Copy data into correct part of RecAttr */
    assert(valueLen > 0);
    require(byteOffset + valueLen <= maxKeyRecordBytes);

    memcpy(boundInfo.key + byteOffset, aValue, valueLen);
  } else {
    /* Set Null bit */
    assert(valueLen == 0);
    boundInfo.key[nullbit_byte_offset] |= (1 << nullbit_bit_in_byte);
  }

  return 0;
}

/*
 * Define bound on index column in range scan.
 */
int NdbIndexScanOperation::setBound(const NdbColumnImpl *tAttrInfo, int type,
                                    const void *aValue) {
  if (!tAttrInfo) {
    setErrorCodeAbort(4318);  // Invalid attribute
    return -1;
  }
  if (theOperationType == OpenRangeScanRequest && (0 <= type && type <= 4)) {
    const NdbRecord *key_record = m_accessTable->m_ndbrecord;
    const Uint32 maxKeyRecordBytes = key_record->m_row_size;

    Uint32 valueLen = 0;
    if (aValue != nullptr)
      if (!tAttrInfo->get_var_length(aValue, valueLen)) {
        /* Length parameter in equal/setValue is incorrect */
        setErrorCodeAbort(4209);
        return -1;
      }

    /* Get details of column from NdbRecord */
    Uint32 byteOffset = 0;

    /* Get the Attr struct from the key NdbRecord for this index Attr */
    Uint32 attrId = tAttrInfo->m_attrId;

    if (attrId >= key_record->key_index_length) {
      /* Attempt to set bound on non key column */
      setErrorCodeAbort(4535);
      return -1;
    }
    Uint32 columnNum = key_record->key_indexes[attrId];

    if (columnNum >= key_record->noOfColumns) {
      /* Internal error in NdbApi */
      setErrorCodeAbort(4005);
      return -1;
    }

    NdbRecord::Attr attr = key_record->columns[columnNum];

    byteOffset = attr.offset;

    bool inclusive = !((type == BoundLT) || (type == BoundGT));

    if (currentRangeOldApi == nullptr) {
      /* Current bound is undefined, allocate space for definition */
      NdbRecAttr *boundSpace = theNdb->getRecAttr();
      if (boundSpace == nullptr) {
        /* Memory allocation error */
        setErrorCodeAbort(4000);
        return -1;
      }
      if (boundSpace->setup(
              sizeof(OldApiScanRangeDefinition) + (2 * maxKeyRecordBytes) - 1,
              nullptr) != 0) {
        theNdb->releaseRecAttr(boundSpace);
        /* Memory allocation error */
        setErrorCodeAbort(4000);
        return -1;
      }

      /* Initialise bounds definition info */
      OldApiScanRangeDefinition *boundsDef =
          (OldApiScanRangeDefinition *)boundSpace->aRef();

      boundsDef->oldBound.lowBound.highestKey = 0;
      boundsDef->oldBound.lowBound.highestSoFarIsStrict = false;
      static_assert(NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY == 32);
      boundsDef->oldBound.lowBound.keysPresentBitmap = 0;

      boundsDef->oldBound.highBound = boundsDef->oldBound.lowBound;
      boundsDef->oldBound.lowBound.key = &boundsDef->space[0];
      boundsDef->oldBound.highBound.key = &boundsDef->space[maxKeyRecordBytes];

      currentRangeOldApi = boundSpace;
    }

    OldApiScanRangeDefinition *bounds =
        (OldApiScanRangeDefinition *)currentRangeOldApi->aRef();

    /* Add to lower bound if required */
    if (type == BoundEQ || type == BoundLE || type == BoundLT) {
      if (setBoundHelperOldApi(bounds->oldBound.lowBound, maxKeyRecordBytes,
                               tAttrInfo->m_attrId, valueLen, inclusive,
                               byteOffset, attr.nullbit_byte_offset,
                               attr.nullbit_bit_in_byte, aValue) != 0)
        return -1;
    }

    /* Add to upper bound if required */
    if (type == BoundEQ || type == BoundGE || type == BoundGT) {
      if (setBoundHelperOldApi(bounds->oldBound.highBound, maxKeyRecordBytes,
                               tAttrInfo->m_attrId, valueLen, inclusive,
                               byteOffset, attr.nullbit_byte_offset,
                               attr.nullbit_bit_in_byte, aValue) != 0)
        return -1;
    }
    return 0;
  } else {
    /* Can only call setBound/equal() for an NdbIndexScanOperation */
    setErrorCodeAbort(4514);
    return -1;
  }
}

/* Method called just prior to scan execution to initialise
 * the passed in IndexBound for the scan using the information
 * stored by the old API's setBound() call.
 * Return codes
 *  0 == bound present and built
 *  1 == bound not present
 * -1 == error
 */
int NdbIndexScanOperation::buildIndexBoundOldApi(int range_no) {
  IndexBound ib;
  OldApiScanRangeDefinition *boundDef =
      (OldApiScanRangeDefinition *)currentRangeOldApi->aRef();

  int result = 1;

  if (boundDef->oldBound.lowBound.highestKey != 0) {
    /* Have a low bound
     * Check that a contiguous set of keys are supplied.
     * Setup low part of IndexBound
     */
    Uint32 expectedValue =
        (~(Uint32)0) >> (32 - boundDef->oldBound.lowBound.highestKey);

    if (boundDef->oldBound.lowBound.keysPresentBitmap != expectedValue) {
      /* Invalid set of range scan bounds */
      setErrorCodeAbort(4259);
      return -1;
    }

    ib.low_key = boundDef->oldBound.lowBound.key;
    ib.low_key_count = boundDef->oldBound.lowBound.highestKey;
    ib.low_inclusive = !boundDef->oldBound.lowBound.highestSoFarIsStrict;
    result = 0;
  } else {
    ib.low_key = nullptr;
    ib.low_key_count = 0;
    ib.low_inclusive = false;
  }

  if (boundDef->oldBound.highBound.highestKey != 0) {
    /* Have a high bound
     * Check that a contiguous set of keys are supplied.
     */
    Uint32 expectedValue =
        (~(Uint32)0) >> (32 - boundDef->oldBound.highBound.highestKey);

    if (boundDef->oldBound.highBound.keysPresentBitmap != expectedValue) {
      /* Invalid set of range scan bounds */
      setErrorCodeAbort(4259);
      return -1;
    }

    ib.high_key = boundDef->oldBound.highBound.key;
    ib.high_key_count = boundDef->oldBound.highBound.highestKey;
    ib.high_inclusive = !boundDef->oldBound.highBound.highestSoFarIsStrict;
    result = 0;
  } else {
    ib.high_key = nullptr;
    ib.high_key_count = 0;
    ib.high_inclusive = false;
  }

  ib.range_no = range_no;

  boundDef->ib = ib;

  assert(currentRangeOldApi->next() == nullptr);

  if (lastRangeOldApi == nullptr) {
    /* First bound */
    assert(firstRangeOldApi == nullptr);
    firstRangeOldApi = lastRangeOldApi = currentRangeOldApi;
  } else {
    /* Other bounds exist, add this to the end of the bounds list */
    assert(firstRangeOldApi != nullptr);
    assert(lastRangeOldApi->next() == nullptr);
    lastRangeOldApi->next(currentRangeOldApi);
    lastRangeOldApi = currentRangeOldApi;
  }

  currentRangeOldApi = nullptr;

  return result;
}

const NdbIndexScanOperation::IndexBound *
NdbIndexScanOperation::getIndexBoundFromRecAttr(NdbRecAttr *recAttr) {
  return &((OldApiScanRangeDefinition *)recAttr->aRef())->ib;
}
/* Method called to release any resources allocated by the old
 * Index Scan bound API
 */
void NdbIndexScanOperation::releaseIndexBoundsOldApi() {
  NdbRecAttr *bound = firstRangeOldApi;
  while (bound != nullptr) {
    NdbRecAttr *release = bound;
    bound = bound->next();
    theNdb->releaseRecAttr(release);
  }

  if (currentRangeOldApi != nullptr) theNdb->releaseRecAttr(currentRangeOldApi);

  firstRangeOldApi = lastRangeOldApi = currentRangeOldApi = nullptr;
}

int NdbIndexScanOperation::ndbrecord_insert_bound(const NdbRecord *key_record,
                                                  Uint32 column_index,
                                                  const char *row,
                                                  Uint32 bound_type,
                                                  Uint32 *&firstWordOfBound) {
  char buf[NdbRecord::Attr::SHRINK_VARCHAR_BUFFSIZE];
  const NdbRecord::Attr *column = &key_record->columns[column_index];

  bool is_null = column->is_null(row);
  Uint32 len = 0;
  const void *aValue = row + column->offset;

  if (!is_null) {
    bool len_ok;
    /* Support for special mysqld varchar format in keys. */
    if (column->flags & NdbRecord::IsMysqldShrinkVarchar) {
      len_ok = column->shrink_varchar(row, len, buf);
      aValue = buf;
    } else {
      len_ok = column->get_var_length(row, len);
    }
    if (!len_ok) {
      setErrorCodeAbort(4209);
      return -1;
    }
  }

  /* Add bound type */
  if (unlikely(
          insertKEYINFO_NdbRecord((const char *)&bound_type, sizeof(Uint32)))) {
    /* Some sort of allocation error */
    setErrorCodeAbort(4000);
    return -1;
  }

  assert(theKEYINFOptr != nullptr);
  /* Grab ptr to first word of this bound if caller wants it */
  if (firstWordOfBound == nullptr) firstWordOfBound = theKEYINFOptr - 1;

  AttributeHeader ah(column->index_attrId, len);

  /* Add AttrInfo header + data for bound */
  if (unlikely(
          insertKEYINFO_NdbRecord((const char *)&ah.m_value, sizeof(Uint32)) ||
          insertKEYINFO_NdbRecord((const char *)aValue, len))) {
    /* Some sort of allocation error */
    setErrorCodeAbort(4000);
    return -1;
  }

  return 0;
}

int NdbIndexScanOperation::insert_open_bound(Uint32 *&firstWordOfBound) {
  /* We want to insert an open bound into a scan
   * This is done by requesting all rows with first key column
   * >= NULL (so, confusingly, bound is <= NULL)
   * Sending this as bound info for an open bound allows us to
   * also send the range number etc so that MRR scans can include
   * open ranges.
   * Note that MRR scans with open ranges are an inefficient use of
   * MRR.  Really the application should realise that all rows are
   * being processed and only fetch them once.
   */
  const Uint32 bound_type = NdbIndexScanOperation::BoundLE;

  if (unlikely(
          insertKEYINFO_NdbRecord((const char *)&bound_type, sizeof(Uint32)))) {
    /* Some sort of allocation error */
    setErrorCodeAbort(4000);
    return -1;
  }

  /* Grab ptr to first word of this bound if caller wants it */
  if (firstWordOfBound == nullptr) firstWordOfBound = theKEYINFOptr - 1;

  /*
   * First index attr id is 0.
   * Create NULL attribute header.
   */
  AttributeHeader ah(0, 0);

  if (unlikely(
          insertKEYINFO_NdbRecord((const char *)&ah.m_value, sizeof(Uint32)))) {
    /* Some sort of allocation error */
    setErrorCodeAbort(4000);
    return -1;
  };

  return 0;
}

int NdbIndexScanOperation::getCurrentKeySize() {
  if (unlikely((theStatus != NdbOperation::UseNdbRecord))) {
    setErrorCodeAbort(4284);
    /* Cannot mix NdbRecAttr and NdbRecord methods in one operation */
    return -1;
  }
  return theTupKeyLen;
}

/* IndexScan readTuples - part of old scan API
 * This call does the minimum amount of validation and state
 * storage possible.  Most of the scan initialisation is done
 * later as part of processIndexScanDefs
 */
int NdbIndexScanOperation::readTuples(LockMode lm, Uint32 scan_flags,
                                      Uint32 parallel, Uint32 batch) {
  /* Defer to Scan Operation's readTuples */
  int res = NdbScanOperation::readTuples(lm, scan_flags, parallel, batch);

  /* Set up IndexScan specific members */
  if (res == 0 && ((int)m_accessTable->m_indexType ==
                   (int)NdbDictionary::Index::OrderedIndex)) {
    if (m_currentTable == m_accessTable) {
      // Old way of scanning indexes, should not be allowed
      m_currentTable = theNdb->theDictionary->getTable(
          m_currentTable->m_primaryTable.c_str());
      assert(m_currentTable != nullptr);
    }
    assert(m_currentTable != m_accessTable);
    // Modify operation state
    theStatus = GetValue;
    theOperationType = OpenRangeScanRequest;
  }

  return res;
}

/* Most of the work of Index Scan definition for old and NdbRecord
 * Index scans is done in this method
 */
int NdbIndexScanOperation::processIndexScanDefs(LockMode lm, Uint32 scan_flags,
                                                Uint32 parallel, Uint32 batch,
                                                bool allow_continous_scan) {
  const bool order_by = scan_flags & (SF_OrderBy | SF_OrderByFull);
  const bool order_desc = scan_flags & SF_Descending;
  const bool read_range_no = scan_flags & SF_ReadRangeNo;
  m_multi_range = scan_flags & SF_MultiRange;

  /* Defer to table scan method */
  int res =
      NdbScanOperation::processTableScanDefs(lm,
                                             scan_flags,
                                             parallel,
                                             batch,
                                             allow_continous_scan);
  if (!res && read_range_no) {
    m_read_range_no = 1;
    if (insertATTRINFOHdr_NdbRecord(AttributeHeader::RANGE_NO, 0) == -1)
      res = -1;
  }
  if (!res) {
    /**
     * Note that it is valid to have order_desc true and order_by false.
     *
     * This means that there will be no merge sort among partitions, but
     * each partition will still be returned in descending sort order.
     *
     * This is useful eg. if it is known that the scan spans only one
     * partition.
     */
    if (order_desc) {
      m_descending = true;
      ScanTabReq *req = CAST_PTR(ScanTabReq, theSCAN_TABREQ->getDataPtrSend());
      ScanTabReq::setDescendingFlag(req->requestInfo, true);
    }
    if (order_by) {
      m_ordered = true;
      Uint32 cnt = m_accessTable->getNoOfColumns() - 1;
      m_sort_columns = cnt;  // -1 for NDB$NODE
      m_current_api_receiver = m_sent_receivers_count;
      DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
        __LINE__, m_current_api_receiver));
      m_api_receivers_count = m_sent_receivers_count;
    }

    /* Should always have NdbRecord at this point */
    assert(m_attribute_record);
  }

  m_num_bounds = 0;
  m_previous_range_num = 0;

  return res;
}

int compare_ndbrecord(const NdbReceiver *r1, const NdbReceiver *r2,
                      const NdbRecord *key_record,
                      const NdbRecord *result_record,
                      const unsigned char *result_mask, bool descending,
                      bool read_range_no) {
  Uint32 i;
  int jdir = 1 - 2 * (int)descending;

  assert(jdir == 1 || jdir == -1);

  const char *a_row = r1->getCurrentRow();
  const char *b_row = r2->getCurrentRow();

  /* First compare range_no if needed. */
  if (read_range_no) {
    const Uint32 a_range_no = r1->get_range_no();
    const Uint32 b_range_no = r2->get_range_no();
    if (a_range_no != b_range_no) return (a_range_no < b_range_no ? -1 : 1);
  }

  for (i = 0; i < key_record->key_index_length; i++) {
    const NdbRecord::Attr *key_col =
        &key_record->columns[key_record->key_indexes[i]];
    assert(key_col->attrId < result_record->m_attrId_indexes_length);
    int col_idx = result_record->m_attrId_indexes[key_col->attrId];
    assert(col_idx >= 0);
    assert((Uint32)col_idx < result_record->noOfColumns);

    /* Might be comparing only a subset of index key columns */
    if (result_mask != nullptr &&
        !(result_mask[col_idx >> 3] & 1 << (col_idx & 7)))
      return 0;  // Column not present -> done

    const NdbRecord::Attr *result_col = &result_record->columns[col_idx];
    bool a_is_null = result_col->is_null(a_row);
    bool b_is_null = result_col->is_null(b_row);
    if (a_is_null) {
      if (!b_is_null) return -1 * jdir;
    } else {
      if (b_is_null) return 1 * jdir;

      Uint32 offset = result_col->offset;
      Uint32 maxSize = result_col->maxSize;
      const char *a_ptr = a_row + offset;
      const char *b_ptr = b_row + offset;
      void *info = result_col->charset_info;
      int res =
          (*result_col->compare_function)(info, a_ptr, maxSize, b_ptr, maxSize);
      if (res) {
        return res * jdir;
      }
    }
  }

  return 0;
}

/* This function performs the merge sort of the parallel ordered index scans
 * to produce a single sorted stream of rows to the application.
 *
 * To ensure the correct ordering, before a row can be returned, the function
 * must ensure that all fragments have either returned at least one row, or
 * indicated that they have no more rows to return.
 *
 * The function maintains an array of receivers, one per fragment, sorted by
 * the relative ordering of their next rows.  Each time a row is taken from
 * the 'top' receiver, it is re-inserted in the ordered list of receivers
 * which requires O(log2(NumReceivers)) comparisons.
 */
int NdbIndexScanOperation::next_result_ord_ndbrecord(const char *&out_row,
                                                     bool fetchAllowed,
                                                     bool forceSend) {
  Uint32 current;

  /*
    Retrieve more rows if necessary, then sort the array of receivers.

    The special case m_current_api_receiver==theParallelism is for the
    initial call, where we need to wait for and sort all receviers.
  */
  if (m_current_api_receiver == theParallelism ||
      !m_api_receivers[m_current_api_receiver]->getNextRow()) {
    if (!fetchAllowed) {
      DEB_TRACE();
      return 2;  // No more data available now
    }

    /* Wait for all receivers to be retrieved. */
    int count = ordered_send_scan_wait_for_all(forceSend);
    if (count == -1) {
      DEB_TRACE();
      return -1;
    }

    /*
      Insert all newly retrieved receivers in sorted array.
      The receivers are left in m_conf_receivers for us to move into place.
    */
    current = m_current_api_receiver;
    for (int i = 0; i < count; i++) {
      const char *nextRow = m_conf_receivers[i]->getNextRow();  // Fetch first
      assert(nextRow != nullptr);
      ((void)nextRow);
      ordered_insert_receiver(current--, m_conf_receivers[i]);
    }
    m_current_api_receiver = current;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));
    theNdb->theImpl->incClientStat(Ndb::ScanBatchCount, count);
  } else {
    /*
      Just make sure the first receiver (from which we just returned a row, so
      it may no longer be in the correct sort position) is placed correctly.
    */
    current = m_current_api_receiver;
    ordered_insert_receiver(current + 1, m_api_receivers[current]);
  }

  /* Now just return the next row (if any). */
  if (current < theParallelism &&
      (out_row = m_api_receivers[current]->getCurrentRow()) != nullptr) {
    DEB_TRACE();
    return 0;
  } else {
    theError.code = Err_scanAlreadyComplete;
    DEB_TRACE();
    return 1;  // End-of-file
  }
}

void NdbScanOperation::close_ndb_receiver(Uint32 index,
                                          Uint32 state) {
  Uint32 first_index = index & 0xFFFFFFFC;
  DBUG_PRINT("info", ("close_ndb_receiver(%u - %u)",
    first_index, first_index + 3));
  for (Uint32 i = 0; i < 4; i++) {
    Uint32 inx = first_index + i;
    if (m_receiver_state[inx] == ReceiverEmpty) {
      m_receiver_state[inx] = ReceiverClosed;
      DBUG_PRINT("info", ("Receiver %u set to ReceiverClosed", inx));
    }
    m_receivers[inx]->m_tcPtrI = RNIL;
  }
  DBUG_PRINT("info", ("Receiver %u set to %u", index, state));
  m_receiver_state[index] = state;
}

static Uint32 get_first_index(Uint32 index) {
  Uint32 first_index = (index & 0xFFFFFFFC);
  return first_index;
}

static Uint32 get_next_index(Uint32 index) {
  Uint32 next_index = (index & 0xFFFFFFFC) + ((index + 1) & 3);
  return next_index;
}

/**
 * Sorted index scan state machine:
 *
 * When using continous scans for sorted index scans we use 4 NdbReceiver
 * objects for each fragment. Each of those objects follows a state machine
 * that keeps track of their progress.
 *
 * When the SCAN_TABREQ is sent, the first NdbReceiver object for each
 * fragment is given the state ReceiverSentWaitingForResponse. This state
 * indicates that we have sent a request for data to this NdbReceiver
 * object and we are waiting for SCAN_TABCONF and TRANSID_AI signals for
 * this object. The other objects are given the ReceiverEmpty state.
 *
 * From the state ReceiverSentWaitingForResponse we move to the state
 * ReceiverDataAvailable when receiving a SCAN_TABCONF signal and all
 * TRANSID_AI belonging to this SCAN_TABCONF signal. This state indicates
 * that the receiver thread has completed its task of receiving a batch for
 * this NdbReceiver object.
 *
 * Since a sorted index scan need data from all fragments we have to wait
 * until all fragments have responded until we can proceed. In the first
 * batch we have to wait until all fragments have received its first
 * SCAN_TABCONF and its corresponding TRANSID_AI signals. After that we
 * can start processing the rows.
 *
 * In SCAN_TABCONF an array of NdbReceiver objects will get an update and
 * there are three possible scenarios.
 * 1) The batch contains rows and there are no more rows to fetch.
 * => ReceiverDataReadyToBeClosed
 * 2) The batch contains rows and there might be more rows to fetch.
 * => ReceiverDataReady
 * 3) The batch is empty and there are no more rows to be fetched.
 * => ReceiverClosed
 *
 * The state ReceiverDataAvailable is mainly used to assert that we received
 * all data for NdbReceiver when we received rows from the data nodes.
 *
 * Each top row of the NdbReceiver will be sorted into the array of
 * NdbReceiver objects as part execution. As soon as we received the first
 * batch from each fragment we will immediately request the next batch from
 * all fragments not yet completed. We use a state ReceiverPrepared for
 * NdbReceiver objects to be sent in SCAN_NEXTREQ signal and they are placed
 * into the prepare queue.
 *
 * Next we start processing rows from NdbReceiver objects either in the state
 * ReceiverDataReady or ReceiverDataReadyToBeClosed. When an NdbReceiver
 * object becomes empty it is either closed (ReceiverDataReadyToBeClosed),
 * or if the state is ReceiverDataReady the next next NdbReceiver object is
 * placed in ReceiverPrepared and from there passed to
 * ReceiverSentWaitingForResponse and from there to ReceiverDataAvailable
 * and the cycle proceeds.
 *
 * DBLQH can collect rows from one batch ahead. This means that 3 batches
 * can be in different positions. One batch can be in the current
 * NdbReceiver object being processed. One can be in a state where
 * SCAN_NEXTREQ have been sent and either all data have been received or is
 * in the process of being received. The third have not yet sent its
 * SCAN_NEXTREQ signal, but can still receive TRANSID_AI signals from
 * DBLQH. As soon as the first is empty and processed we can send
 * SCAN_NEXTREQ for the third one as well.
 *
 * Before sending a SCAN_NEXTREQ we need to call prepareSend on the fourth
 * NdbReceiver object to clear the object before receiving new rows.
 */
int NdbIndexScanOperation::get_first_sorted_batch(const char *&out_row,
                                                  bool forceSend) {
  /**
   * We have sent the SCAN_TABREQ, let's first wait for the
   * SCAN_TABCONF until all receivers are ready.
   * After we immediately send the request for more rows such
   * that we run the scan in the data nodes in parallel with
   * our sorting algorithm.
   */
  DBUG_ENTER("NdbIndexScanOperation::get_first_sorted_batch");
  Uint32 current = m_current_api_receiver;
  int count = ordered_send_scan_wait_for_all(forceSend);
  if (count == -1) { DBUG_RETURN(-1); }
  for (int i = 0; i < count; i++) {
    NdbReceiver *conf_receiver = m_conf_receivers[i];
    Uint32 conf_receiver_index = conf_receiver->m_index;
    Uint32 next_receiver_index = get_next_index(conf_receiver_index);
    const char *nextRow = conf_receiver->getNextRow();  // Fetch first
    assert(nextRow != nullptr);
    ((void)nextRow);
    assert(m_receiver_state[conf_receiver_index] == ReceiverDataAvailable);
    DBUG_PRINT("info", ("START: theNdb(%p) NdbReceiver: %u, DataReady"
                        ", tcPtrI: %u",
      theNdb, conf_receiver_index, conf_receiver->m_tcPtrI));
    if (conf_receiver->m_tcPtrI == RNIL) {
      close_ndb_receiver(conf_receiver_index, ReceiverDataReadyToBeClosed);
    } else {
      m_receiver_state[next_receiver_index] = ReceiverPrepared;
      m_receiver_state[conf_receiver_index] = ReceiverDataReady;
      m_prepared_receivers[m_prepared_receivers_count++] =
        m_receivers[next_receiver_index]->m_index;
      DBUG_PRINT("info", ("Next receiver(%u) ReceiverPrepared, "
                 "curr_state set to ReceiverData Ready, index: %u",
        next_receiver_index, m_receivers[next_receiver_index]->m_index));
    }
    ordered_insert_receiver(current--, conf_receiver);
  }
  DBUG_PRINT("info", ("m_current_api_receiver: %u, theParallelism: %u",
    current, theParallelism));
  theNdb->theImpl->incClientStat(Ndb::ScanBatchCount, count);
  if (current == theParallelism) {
    theError.code = Err_scanAlreadyComplete;
    DBUG_RETURN(1); // End of file
  }
  m_current_api_receiver = current;
  DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
    __LINE__, m_current_api_receiver));
  assert(!m_waiting_for_data);
  {
    /**
     * Start retrieving the next batch while we are processing
     * the first batch.
     */
    NdbImpl *impl = theNdb->theImpl;
    PollGuard poll_guard(*impl);
    int ret = send_next_scan_ordered(0, false);
    if (ret == -1) {
      DBUG_RETURN(-1);
    }
    poll_guard.flush_send();
  }
  NdbReceiver *top_receiver = m_api_receivers[current];
  DBUG_PRINT("info", ("theNdb(%p) return(0) from %u, current: %u",
    theNdb, top_receiver->m_index, current));
  out_row = top_receiver->getCurrentRow();
  DBUG_RETURN(0);
}

int NdbIndexScanOperation::get_next_sorted_row(const char *&out_row) {
  DBUG_ENTER("NdbIndexScanOperation::get_next_sorted_row");
  Uint32 current = m_current_api_receiver;
  DBUG_PRINT("info", ("theNdb(%p), current_index: %u",
    theNdb, m_api_receivers[m_current_api_receiver]->m_index));
  if (m_api_receivers[m_current_api_receiver]->getNextRow()) {
    /* There is more rows in this NdbReceiver, need to sort it first though. */
    ordered_insert_receiver(current + 1, m_api_receivers[current]);
    DBUG_PRINT("info", ("theNdb(%p) return(1) from %u, current: %u",
      theNdb, m_api_receivers[current]->m_index, current));
    NdbReceiver *top_receiver = m_api_receivers[current];
    out_row = top_receiver->getCurrentRow();
    DBUG_RETURN(0);
  }
  Uint32 current_index = m_api_receivers[m_current_api_receiver]->m_index;
  Uint32 curr_state = m_receiver_state[current_index];
  if (curr_state == ReceiverDataReadyToBeClosed) {
    /**
     * The scan of this NdbReceiver is completed. We will close the
     * NdbReceiver and return a row from the next NdbReceiver which
     * is already sorted correctly.
     */
    close_ndb_receiver(current_index, ReceiverClosed);
    current++;
    m_current_api_receiver = current;
    if (current == theParallelism) {
      theError.code = Err_scanAlreadyComplete;
      DBUG_PRINT("info", ("theNdb(%p) Completed(1)",
        theNdb));
      DBUG_RETURN(1); // End of file
    }
    NdbReceiver *top_receiver = m_api_receivers[current];
    out_row = top_receiver->getCurrentRow();
    DBUG_PRINT("info", ("theNdb(%p) return(2) from %u, current: %u",
      theNdb, m_api_receivers[current]->m_index, current));
    DBUG_RETURN(0);
  }
  if (unlikely(curr_state != ReceiverDataReady &&
               curr_state != ReceiverEmpty)) {
    DBUG_PRINT("info", ("theNdb(%p) current_index: %u, curr_state: %u",
      theNdb, current_index, curr_state));
    require(false);
  }
  /**
   * The current NdbReceiver have more data, but is it already
   * available or do we need to retrieve it from the data node first.
   */
  m_receiver_state[current_index] = ReceiverEmpty;
  Uint32 next_index = get_next_index(current_index);
  Uint32 next_state = m_receiver_state[next_index];
  if (next_state == ReceiverDataReady ||
      next_state == ReceiverDataReadyToBeClosed) {
    /**
     * There is data available, update the current API receiver,
     * sort it into the array and return the top receiver after
     * sorting the new receiver into the array.
     */
    NdbReceiver *next_receiver = m_receivers[next_index];
    m_api_receivers[current] = next_receiver;
    ordered_insert_receiver(current + 1, next_receiver);
    NdbReceiver *top_receiver = m_api_receivers[current];
    out_row = top_receiver->getCurrentRow();
    DBUG_PRINT("info", ("theNdb(%p) return(2) from %u, current: %u",
      theNdb, m_api_receivers[current]->m_index, current));
    if (next_state == ReceiverDataReady) {
      Uint32 next_next_index = get_next_index(next_index);
      Uint32 next_next_state = m_receiver_state[next_next_index];
      if (next_next_state == ReceiverEmpty) {
        DBUG_PRINT("info", ("theNdb(%p) ReceiverPrepared(%u) (1)",
        theNdb, next_next_index));
        m_prepared_receivers[m_prepared_receivers_count++] =
          m_receivers[next_next_index]->m_index;
        m_receiver_state[next_next_index] = ReceiverPrepared;
      }
    }
    DBUG_RETURN(0);
  }
  /**
   * We need to retrieve more rows from the data nodes before
   * proceeding to return another row since none of the NdbReceivers
   * connected to this fragment scan is ready to be returned.
   */
  DBUG_RETURN(2);
}

int NdbIndexScanOperation::get_next_sorted_batch(const char *&out_row,
                                                 bool forceSend) {
  DBUG_ENTER("NdbIndexScanOperation::get_next_sorted_batch");
  Uint32 current_index = m_api_receivers[m_current_api_receiver]->m_index;
  Uint32 loop_count = 0;
  Uint32 next_state = 0;
  Uint32 next_index = get_next_index(current_index);
  Uint32 current = m_current_api_receiver;
  do {
    if (unlikely(loop_count >= 2)) {
      next_state = m_receiver_state[next_index];
      DBUG_PRINT("info", ("theNdb(%p) next_index: %u, next_state: %u",
        theNdb, next_index, next_state));
      require(false);
    }
    int count = ordered_send_scan_wait_for_all(forceSend);
    if (count == -1) { DBUG_RETURN(-1); }
    for (int i = 0; i < count; i++) {
      NdbReceiver *conf_receiver = m_conf_receivers[i];
      Uint32 conf_receiver_index = conf_receiver->m_index;
      Uint32 next_receiver_index = get_next_index(conf_receiver_index);
      DBUG_PRINT("info", ("theNdb(%p) NdbReceiver: %u, DataReady",
        theNdb, conf_receiver_index));
      const char *nextRow = conf_receiver->getNextRow();  // Fetch first
      assert(nextRow != nullptr);
      ((void)nextRow);
      assert(m_receiver_state[conf_receiver_index] == ReceiverDataAvailable);
      if (conf_receiver->m_tcPtrI == RNIL) {
        close_ndb_receiver(conf_receiver_index, ReceiverDataReadyToBeClosed);
      } else {
        m_receiver_state[conf_receiver_index] = ReceiverDataReady;
        /**
         * We have four NdbReceiver's, if we request scanning of
         * the next receiver we will also start scanning of a
         * second NdbReceiver, thus we need to ensure that the
         * we always have one NdbReceiver empty, Thus we check
         * the NdbReceiver which is the next after the next is
         * empty before we put it into the prepared queue.
         */
        Uint32 next_next_index = get_next_index(next_receiver_index);
        DBUG_PRINT("info", ("theNdb(%p) next_next_index: %u, its state is: %u",
          theNdb, next_next_index, m_receiver_state[next_next_index]));
        if (m_receiver_state[next_next_index] == ReceiverEmpty) {
          DBUG_PRINT("info", ("theNdb(%p) ReceiverPrepared(%u) (2)",
            theNdb, next_next_index));
          m_prepared_receivers[m_prepared_receivers_count++] =
            m_receivers[next_receiver_index]->m_index;
          m_receiver_state[next_receiver_index] = ReceiverPrepared;
        }
      }
    }
    theNdb->theImpl->incClientStat(Ndb::ScanBatchCount, count);
    next_state = m_receiver_state[next_index];
    assert(!m_waiting_for_data);
    {
      /**
       * Start retrieving the next batch while we are processing
       * the current batch.
       */
      NdbImpl *impl = theNdb->theImpl;
      PollGuard poll_guard(*impl);
      int ret = send_next_scan_ordered(0, false);
      if (ret == -1) {
        DBUG_RETURN(-1);
      }
      poll_guard.flush_send();
    }
    if (unlikely(next_state == ReceiverClosed)) {
      /**
       * The scan protocol received a response on this NdbReceiver that the
       * scan was completed and there was no more rows to report. The previous
       * batch was sent and the scan wasn't completed and the final scan part
       * didn't contain any rows, thus we simply increment m_current_api_receiver
       * and return the top row since this is already sorted as it should be.
       */
      close_ndb_receiver(next_index, ReceiverClosed);
      current++;
      m_current_api_receiver = current;
      if (current == theParallelism) {
        theError.code = Err_scanAlreadyComplete;
        DBUG_PRINT("info", ("theNdb(%p) Completed(2)",
          theNdb));
        DBUG_RETURN(1); // End of file
      }
      DBUG_PRINT("info", ("theNdb(%p) return(3) from %u, current: %u",
        theNdb, m_api_receivers[current]->m_index, current));
      NdbReceiver *top_receiver = m_api_receivers[current];
      out_row = top_receiver->getCurrentRow();
      DBUG_RETURN(0);
    }
    loop_count++;
  } while (next_state != ReceiverDataReady &&
           next_state != ReceiverDataReadyToBeClosed);
  NdbReceiver *next_receiver = m_receivers[next_index];
  m_api_receivers[current] = next_receiver;
  ordered_insert_receiver(current + 1, next_receiver);
  NdbReceiver *top_receiver = m_api_receivers[current];
  DBUG_PRINT("info", ("theNdb(%p) return(4) from %u, current: %u",
    theNdb, m_api_receivers[current]->m_index, current));
  out_row = top_receiver->getCurrentRow();
  DBUG_RETURN(0);
}

int NdbIndexScanOperation::next_result_ord_ndbrecord_par(const char *&out_row,
                                                         bool fetchAllowed,
                                                         bool forceSend) {

  DBUG_ENTER("NdbScanOperation::next_result_ord_ndbrecord_par");
  if (!m_continousScan) {
    DBUG_RETURN(next_result_ord_ndbrecord(out_row, fetchAllowed, forceSend));
  }
  if (m_current_api_receiver == theParallelism) {
    DBUG_RETURN(get_first_sorted_batch(out_row, forceSend));
  }
  /*
    Retrieve more rows if necessary, then sort the array of receivers.

    The special case m_current_api_receiver==theParallelism is for the
    initial call, where we need to wait for and sort all receviers.
  */
  int ret_code = get_next_sorted_row(out_row);
  if (ret_code <= 1) {
    /**
     * Returning -1 means an error happened
     * Returning 0 means a new sorted row without need for communication.
     * Returning 1 means the scan is completed.
     * Returning 2 means that the scan needs to fetch more rows.
     */
    DBUG_RETURN(ret_code);
  }
  if (!fetchAllowed) {
    DBUG_RETURN(2); // No more data available now
  }
  DBUG_RETURN(get_next_sorted_batch(out_row, forceSend));
}

/* Insert a newly fully-retrieved receiver in the correct sorted place. */
void NdbIndexScanOperation::ordered_insert_receiver(Uint32 start,
                                                    NdbReceiver *receiver) {
  /*
    Binary search to find the position of the first receiver with no rows
    smaller than the first row for this receiver. We need to insert this
    receiver just before that position.
  */
  Uint32 first = start;
  Uint32 last = theParallelism;
  while (first < last) {
    Uint32 idx = (first + last) / 2;
    int res = compare_ndbrecord(receiver, m_api_receivers[idx], m_key_record,
                                m_attribute_record,
                                nullptr,  // Compare all index attrs
                                m_descending, m_read_range_no);
    if (res <= 0)
      last = idx;
    else
      first = idx + 1;
  }

  /* Move down any receivers that go before this one, then insert it. */
  if (last > start)
    memmove(&m_api_receivers[start - 1], &m_api_receivers[start],
            (last - start) * sizeof(m_api_receivers[0]));
  m_api_receivers[last - 1] = receiver;
}

/*
  This method is called during (NdbRecord) ordered index scans when all rows
  from one batch of one fragment scan are exhausted (identified by
  m_current_api_receiver).

  It sends a SCAN_NEXTREQ signal for the fragment and waits for the batch to
  be fully received.

  As a special case, it is also called at the start of the scan. In this case,
  no signal is sent, it just waits for the initial batch to be fully received
  from all fragments.

  The method returns -1 for error, and otherwise the number of fragments that
  were received (this will be 0 or 1, except for the initial call where it
  will be equal to theParallelism).

  The NdbReceiver object(s) are left in the m_conf_receivers array. Note that
  it is safe to read from m_conf_receivers without mutex protection immediately
  after return from this method; as all fragments are fully received no new
  receivers can enter that array until the next call to this method.
*/
int NdbIndexScanOperation::ordered_send_scan_wait_for_all(bool forceSend) {
  NdbImpl *impl = theNdb->theImpl;
  Uint32 timeout = impl->get_waitfor_timeout();

  /* Check for api side error, cannot scroll with an error set */
  if (theError.code != 0) {
    return -1;
  }

  PollGuard poll_guard(*impl);
  /* Check for kernel side error */
  if (m_kernel_error_code != 0) {
    /* Transfer error to user side and return */
    setErrorCode(m_kernel_error_code);
    return -1;
  }

  Uint32 seq = theNdbCon->theNodeSequence;
  Uint32 nodeId = theNdbCon->theDBnode;
  if (seq == impl->getNodeSequence(nodeId) &&
      !send_next_scan_ordered(m_current_api_receiver, false)) {
    impl->incClientStat(Ndb::WaitScanResultCount, 1);
    while (m_sent_receivers_count > 0 && (m_kernel_error_code == 0)) {      
      /* Within the limits of Ndb::setStatementLimits() (RONDB-1124). */
      int ret_code = impl->wait_scan_limited(poll_guard, 3 * timeout,
                                             nodeId, forceSend);
      DBUG_PRINT("info", ("wait_scan, ret_code: %d, seq: %u, node_seq: %u"
                          ", m_sent_receivers_count: %u",
        ret_code, seq, impl->getNodeSequence(nodeId), m_sent_receivers_count));
      if (ret_code == 0 && seq == impl->getNodeSequence(nodeId)) continue;
      if(ret_code == -1) {
        g_eventLogger->info(
            "NdbIndexScanOperation::ordered_send_scan_wait_for_all() "
            "2:4008 on connection %d",
            theNdbCon->ptr2int());
        /* Mark scan as failed, needing close at kernel */
        execCLOSE_SCAN_REP(4008, true);
        setErrorCode(4008);
      } else if (NdbImpl::is_wait_scan_limit(ret_code) &&
                 seq == impl->getNodeSequence(nodeId)) {
        /* A statement limit (4043, 4044), handled as 4008. */
        const int error = NdbImpl::wait_scan_limit_error(ret_code);
        execCLOSE_SCAN_REP(error, true);
        setErrorCode(error);
      } else {
        setErrorCode(4028);
      }
      return -1;
    }

    if (m_kernel_error_code != 0) {
      /* Transfer to user side and return */
      setErrorCode(m_kernel_error_code);
      return -1;
    }
    m_waiting_for_data = false;
    Uint32 new_receivers = m_conf_receivers_count;
    m_conf_receivers_count = 0;
    return new_receivers;
  } else {
    setErrorCode(4028);
    return -1;
  }
}

/*
  This method is used in ordered index scan to acknowledge the reception of
  one batch of fragment scan rows and request the sending of another batch (it
  sends a SCAN_NEXTREQ signal with one scan fragment record pointer).

  It is called with the argument IDX set to the value of
  m_current_api_receiver, the receiver for the fragment scan to acknowledge.
  This receiver is moved from the m_api_receivers array to the
  m_sent_receivers array.

  This method is called with the PollGuard mutex held on the transporter.
*/
int NdbIndexScanOperation::send_next_scan_ordered(Uint32 idx,
                                                  bool stopFlag) {
  if (idx == theParallelism ||
      m_waiting_for_data) return 0;

  m_waiting_for_data = true;
  NdbApiSignal tSignal(theNdb->theMyRef);
  tSignal.setSignal(GSN_SCAN_NEXTREQ, refToBlock(theNdbCon->m_tcRef));

  Uint32 last = m_sent_receivers_count;
  Uint32 *theData = tSignal.getDataPtrSend();
  Uint32 *prep_array;

  theData[0] = theNdbCon->theTCConPtr;
  theData[1] = stopFlag == true ? 1 : 0;
  Uint64 transId = theNdbCon->theTransactionId;
  theData[2] = (Uint32)transId;
  theData[3] = (Uint32)(transId >> 32);

  Uint32 nodeId = theNdbCon->theDBnode;
  NdbImpl *impl = theNdb->theImpl;
  int ret = 0;
  if (m_continousScan) {
    if (m_prepared_receivers_count == 0) {
      m_waiting_for_data = false;
      DBUG_PRINT("info", ("Nothing to send in send_next_scan_ordered"));
      return 0;
    }
    Uint32 cnt = m_prepared_receivers_count;
    prep_array = (cnt > 21 ? m_prepared_receivers : theData + 4);
    for (Uint32 i = 0; i < cnt; i++) {
      /**
       * We always get the tcPtrI from the first NdbReceiver, this NdbReceiver
       * will always receive the tcPtrI and keep it until DBTC returns that
       * tcPtrI is RNIL which means no more scanning of that part is required
       * anymore.
       *
       * We are running 4 NdbReceiver for each fragment, this means that
       * the NdbReceiver we are preparing for send can already have
       * received TRANSID_AI. So here we should prepare the next
       * NdbReceiver instead.
       */
      Uint32 index = m_prepared_receivers[i];
      Uint32 first_index = get_first_index(index);
      Uint32 next_index = get_next_index(index);
      NdbReceiver *first_tRec = m_receivers[first_index];
      NdbReceiver *next_tRec = m_receivers[next_index];
      NdbReceiver *tRec = m_receivers[index];
      Uint32 tcPtrI = first_tRec->m_tcPtrI;
      prep_array[i] = tcPtrI;
      m_sent_receivers[last + i] = tRec;
      tRec->m_list_index = last + i;
      next_tRec->prepareSend();
      DBUG_PRINT("info", ("theNdb(%p) send_next_scan_ordered(%u), tcPtrI: %u"
                 ", index: %u",
        theNdb, tRec->m_index, first_tRec->m_tcPtrI, index));
      assert(m_receiver_state[index] == ReceiverPrepared);
      m_receiver_state[index] = ReceiverSentWaitingForResponse;
    }
    if (cnt > 21) {
      tSignal.setLength(ScanNextReq::SignalLength);
      LinearSectionPtr ptr[3];
      ptr[0].p = prep_array;
      ptr[0].sz = cnt;
      ret = impl->sendSignal(&tSignal, nodeId, ptr, 1);
    } else {
      tSignal.setLength(ScanNextReq::SignalLength + cnt);
      ret = impl->sendSignal(&tSignal, nodeId);
    }
    DBUG_PRINT("info", ("Sent SCAN_NEXTREQ with %u receivers to node %u",
      cnt, nodeId));
    m_sent_receivers_count = last + cnt;
  } else {
    prep_array = theData + 4;
    NdbReceiver *tRec = m_api_receivers[idx];
    Uint32 index = tRec->m_index;
    m_current_api_receiver = idx + 1;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));
    if ((prep_array[0] = tRec->m_tcPtrI) == RNIL) {
      DBUG_PRINT("info", ("receiver completed, don't send"));
      m_receiver_state[index] = ReceiverClosed;
      m_prepared_receivers_count = 0;
      return 0;
    }
    /**
     * Prepare ops
     */
    m_sent_receivers[last] = tRec;
    tRec->m_list_index = last;
    tRec->prepareSend();
    m_sent_receivers_count = last + 1;

    DBUG_PRINT("info", ("theNdb(%p) send_next_scan_ordered old(%u)",
      theNdb, tRec->m_index));
    tSignal.setLength(ScanNextReq::SignalLength + 1);
    ret = impl->sendSignal(&tSignal, nodeId);
  }
  m_prepared_receivers_count = 0;
  return ret;
}

int NdbScanOperation::close_impl(bool forceSend, PollGuard *poll_guard) {
  NdbImpl *impl = theNdb->theImpl;
  Uint32 timeout = impl->get_waitfor_timeout();
  Uint32 seq = theNdbCon->theNodeSequence;
  Uint32 nodeId = theNdbCon->theDBnode;
  bool scanTimeoutCase = (theError.code == 4008);
  DBUG_ENTER("NdbScanOperation::close_impl");

  /* Rather nasty way to clean up IndexScan resources if
   * any
   */
  if (theOperationType == OpenRangeScanRequest) {
    NdbIndexScanOperation *isop =
        reinterpret_cast<NdbIndexScanOperation *>(this);

    /* Release any Index Bound resources */
    isop->releaseIndexBoundsOldApi();
  }

  /* Free any scan-owned ScanFilter generated InterpretedCode
   * object (old Api only)
   */
  freeInterpretedCodeOldApi();

  if (seq != impl->getNodeSequence(nodeId)) {
    /* Data node has failed, scan has no kernel side resources anymore */
    theNdbCon->theReleaseOnClose = true;
    DBUG_RETURN(-1);
  }

  if (!m_executed) {
    /* Nothing sent, nothing to wait for */
    DBUG_RETURN(0);
    return 0;
  }

  /**
   * Wait for outstanding if we have not already had/
   * subsequently receive a kernel error.
   */
  impl->incClientStat(Ndb::WaitScanResultCount, 1);
  while (m_kernel_error_code == 0 && m_sent_receivers_count) {
    int return_code= poll_guard->wait_scan(3*timeout,
                                           nodeId,
                                           forceSend,
                                           &impl->m_start_time);
    switch (return_code) {
      case 0:
        break;
      case -1:
        /* Timeout */
        g_eventLogger->info(
            "NdbScanOperation::close_impl() 3:4008 on connection %d",
            theNdbCon->ptr2int());
        /* Mark scan as failed, needing close at kernel */
        execCLOSE_SCAN_REP(4008, true);
        setErrorCode(4008);
        scanTimeoutCase = true;
        break;
      case -2:
        /* Node failure */
        m_api_receivers_count = 0;
        m_conf_receivers_count = 0;
        m_sent_receivers_count = 0;
        theNdbCon->theReleaseOnClose = true;
        DBUG_RETURN(-1);
    }
  }

  if (m_kernel_error_code != 0) {
    /**
     * If kernel error is set then there is no need to
     * consider api side receivers as part of close.
     * If kernel close is needed, a receiver will exist
     * in the conf_receivers list.
     */
    m_api_receivers_count = 0;
    m_current_api_receiver = m_ordered ? theParallelism : 0;
    DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
      __LINE__, m_current_api_receiver));
  }

  /**
   * move all conf'ed into api
   *   so that send_next_scan can check if they needs to be closed
   */
  Uint32 api = m_api_receivers_count;
  Uint32 conf = m_conf_receivers_count;

  if (m_ordered) {
    /**
     * Ordered scan, keep the m_api_receivers "to the right"
     */
    memmove(m_api_receivers, m_api_receivers + m_current_api_receiver,
            (theParallelism - m_current_api_receiver) * sizeof(char *));
    api = (theParallelism - m_current_api_receiver);
    m_api_receivers_count = api;
  }

  DBUG_PRINT("info", ("close_impl: [order api conf sent"
                      " curr parr] %d %d %d %d %d %d",
    m_ordered, api, conf, m_sent_receivers_count, m_current_api_receiver,
    theParallelism));

  if (api + conf) {
    /**
     * There's potentially something to close on the kernel
     *   setup m_api_receivers (for send_next_scan)
     */
    memcpy(m_api_receivers + api, m_conf_receivers, conf * sizeof(char *));
    m_api_receivers_count = api + conf;
    m_conf_receivers_count = 0;
  }

  // Send close scan
  //   If all api + conf receivers are already closed on the kernel
  //   side this may be a no-op.
  if (send_next_scan(api + conf, true) == -1) {
    theNdbCon->theReleaseOnClose = true;
    DBUG_RETURN(-1);
  }

  /**
   * wait for close scan conf
   */
  impl->incClientStat(Ndb::WaitScanResultCount, 1);
  while (m_sent_receivers_count + m_api_receivers_count +
         m_conf_receivers_count) {
    int return_code= poll_guard->wait_scan(3*timeout,
                                           nodeId,
                                           forceSend,
                                           &impl->m_start_time);
    switch (return_code) {
      case 0:
        break;
      case -1:
        /* Timeout */
        g_eventLogger->info(
            "NdbScanOperation::close_impl() 4:4008 on connection %d.   "
            "Failed to close scan after timeout.",
            theNdbCon->ptr2int());
        setErrorCode(4008);
        /**
         * Set theForceReleaseOnClose so that we do not reuse kernel
         * side ApiConnectRecord which is in unknown state
         */
        m_api_receivers_count = 0;
        m_conf_receivers_count = 0;
        m_sent_receivers_count = 0;
        theNdbCon->theForceReleaseOnClose = true;
        DBUG_RETURN(-1);
      case -2:
        /* Node failure */
        /**
         * Set theReleaseOnClose as kernel side ApiConnectRecord
         * is gone
         */
        m_api_receivers_count = 0;
        m_conf_receivers_count = 0;
        m_sent_receivers_count = 0;
        theNdbCon->theReleaseOnClose = true;
        DBUG_RETURN(-1);
    }
  }

  if (unlikely(scanTimeoutCase))
    g_eventLogger->info(
        "NdbScanOperation::close_impl() Successfully closed Scan on "
        "connection %d after scan timeout",
        theNdbCon->ptr2int());

  DBUG_RETURN(0);
}

void NdbScanOperation::reset_receivers(Uint32 parallell, Uint32 /*ordered*/) {
  for (Uint32 i = 0; i < parallell; i++) {
    m_receivers[i]->m_list_index = i;
    m_receivers[i]->m_index = i;
    m_prepared_receivers[i] = m_receivers[i]->getId();
    DBUG_PRINT("info", ("m_prepared_receivers[%u] = %u",
      i, m_prepared_receivers[i]));
    m_sent_receivers[i] = m_receivers[i];
    m_conf_receivers[i] = nullptr;
    m_api_receivers[i] = nullptr;
    m_receivers[i]->prepareSend();
    if (m_continousScan && ((i & 3) == 0)) {
      m_receiver_state[i] = NdbScanOperation::ReceiverSentWaitingForResponse;
      DBUG_PRINT("info", ("theNdb(%p) ReceiverSentWaitingForResponse(%u)",
        theNdb, i));
    } else {
      m_receiver_state[i] = NdbScanOperation::ReceiverEmpty;
      DBUG_PRINT("info", ("theNdb(%p) ReceiverEmpty(%u)",
        theNdb, i));
    }
  }

  m_api_receivers_count = 0;
  m_current_api_receiver = 0;
  DBUG_PRINT("info", ("line: %u, New m_current_api_receiver: %u",
    __LINE__, m_current_api_receiver));
  m_sent_receivers_count = 0;
  m_conf_receivers_count = 0;
  m_prepared_receivers_count = 0;
  m_waiting_for_data = false;
}

int NdbIndexScanOperation::end_of_bound(Uint32 no) {
  DBUG_ENTER("end_of_bound");
  DBUG_PRINT("info", ("Range number %u", no));

  if (!(m_savedScanFlagsOldApi & SF_MultiRange || no == 0)) {
    setErrorCodeAbort(4509);
    /* Non SF_MultiRange scan cannot have more than one bound */
    DBUG_RETURN(-1);
  }

  if (currentRangeOldApi == nullptr) {
    setErrorCodeAbort(4259);
    /* Invalid set of range scan bounds */
    DBUG_RETURN(-1);
  }

  /* If it's an ordered scan and we're reading range numbers
   * back then check that range numbers are strictly
   * increasing
   */
  if ((m_savedScanFlagsOldApi & (SF_OrderBy | SF_OrderByFull)) &&
      (m_savedScanFlagsOldApi & SF_ReadRangeNo)) {
    Uint32 expectedNum = 0;

    if (lastRangeOldApi != nullptr) {
      assert(firstRangeOldApi != nullptr);
      expectedNum = getIndexBoundFromRecAttr(lastRangeOldApi)->range_no + 1;
    }

    if (no != expectedNum) {
      setErrorCodeAbort(4282);
      /* range_no not strictly increasing in ordered multi-range index scan */
      DBUG_RETURN(-1);
    }
  }

  if (buildIndexBoundOldApi(no) != 0) DBUG_RETURN(-1);

  DBUG_RETURN(0);
}

int NdbIndexScanOperation::get_range_no() {
  assert(m_attribute_record);

  if (m_read_range_no) {
    Uint32 idx = m_current_api_receiver;
    if (idx >= m_api_receivers_count) return -1;

    const NdbReceiver *tRec = m_api_receivers[m_current_api_receiver];
    return tRec->get_range_no();
  }
  return -1;
}

const NdbOperation *NdbScanOperation::lockCurrentTuple(
    NdbTransaction *takeOverTrans, const NdbRecord *result_rec,
    char *result_row, const unsigned char *result_mask,
    const NdbOperation::OperationOptions *opts, Uint32 sizeOfOptions) {
  unsigned char empty_mask[NDB_MAX_ATTRIBUTES_IN_TABLE >> 3];
  /* Default is to not read any attributes, just take over the lock. */
  if (!result_row) {
    std::memset(empty_mask, 0, sizeof(empty_mask));
    result_mask = &empty_mask[0];
  }
  OperationType takeoverOpType = NdbOperation::ReadRequest;

  if (theLockMode == LM_Exclusive) {
    takeoverOpType = NdbOperation::ReadExclusive;
  }

  return takeOverScanOpNdbRecord(takeoverOpType, takeOverTrans, result_rec,
                                 result_row, result_mask, opts, sizeOfOptions);
}

bool NdbScanOperation::getPruned() const {
  /* Note that for old Api scans, the bounds are not added until
   * execute() time, so this will return false until after execute
   */
  return ((m_pruneState == SPS_ONE_PARTITION) ||
          (m_pruneState == SPS_PARTITION_HASH_INTERVAL) ||
          (m_pruneState == SPS_FIXED));
}

NdbBlob *NdbScanOperation::getBlobHandle(const char *anAttrName) const {
  return NdbOperation::getBlobHandle(anAttrName);
}

NdbBlob *NdbScanOperation::getBlobHandle(Uint32 anAttrId) const {
  return NdbOperation::getBlobHandle(anAttrId);
}
