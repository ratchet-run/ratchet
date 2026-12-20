/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.store.mongodb;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import java.util.Set;
import run.ratchet.store.ConstraintDetector;

/** MongoDB-specific constraint violation detector. */
class MongoConstraintDetector implements ConstraintDetector {

  private static final String ACTIVE_BUSINESS_KEY_INDEX = "idx_job_active_business_key";
  private static final int DUPLICATE_KEY_CODE = 11000;
  private static final int WRITE_CONFLICT_CODE = 112;

  private static final Set<Integer> TRANSIENT_ERROR_CODES =
      Set.of(
          // A find can report not-primary and recovering codes as MongoQueryException.
          10107,
          13435,
          10058,
          189,
          11600,
          11602,
          13436,
          91,
          134, // ReadConcernMajorityNotAvailableYet
          371); // UserWritesBlocked

  private static MongoWriteException findWriteException(Throwable t) {
    while (t != null) {
      if (t instanceof MongoWriteException mwe) {
        return mwe;
      }
      t = t.getCause();
    }
    return null;
  }

  private static MongoCommandException findCommandException(Throwable t) {
    while (t != null) {
      if (t instanceof MongoCommandException mce) {
        return mce;
      }
      t = t.getCause();
    }
    return null;
  }

  @Override
  public String constraintName(Exception e) {
    MongoWriteException mwe = findWriteException(e);
    MongoCommandException mce = mwe == null ? findCommandException(e) : null;
    String message = mwe != null ? mwe.getMessage() : mce == null ? null : mce.getMessage();
    if (message == null) {
      return null;
    }
    // MongoDB error message format: "...dup key: { <index_name>: ... }" or
    // "E11000 duplicate key error collection: db.coll index: <index_name> dup key: ..."
    int idx = message.indexOf("index: ");
    if (idx >= 0) {
      int start = idx + "index: ".length();
      int end = message.length();
      for (char delimiter : new char[] {' ', ',', '\'', '"'}) {
        int delimiterIndex = message.indexOf(delimiter, start);
        if (delimiterIndex >= 0 && delimiterIndex < end) {
          end = delimiterIndex;
        }
      }
      return message.substring(start, end);
    }
    return null;
  }

  @Override
  public boolean isDuplicateKey(Exception e) {
    MongoWriteException mwe = findWriteException(e);
    if (mwe != null && mwe.getCode() == DUPLICATE_KEY_CODE) {
      return true;
    }
    MongoCommandException mce = findCommandException(e);
    return mce != null && mce.getCode() == DUPLICATE_KEY_CODE;
  }

  /**
   * Returns true if the exception was raised by MongoDB's active business-key unique index. Used to
   * translate concurrent active-key writes to the same retryable store exception as SQL stores.
   */
  public boolean isDuplicateBusinessKey(Exception e) {
    if (!isDuplicateKey(e)) {
      return false;
    }
    String name = constraintName(e);
    return ACTIVE_BUSINESS_KEY_INDEX.equals(name);
  }

  @Override
  public boolean isDeadlock(Exception e) {
    MongoCommandException mce = findCommandException(e);
    if (mce != null && mce.getCode() == WRITE_CONFLICT_CODE) {
      return true;
    }
    // Also check for transient transaction errors
    if (mce != null && mce.hasErrorLabel("TransientTransactionError")) {
      return true;
    }
    MongoWriteException mwe = findWriteException(e);
    return mwe != null && mwe.getCode() == WRITE_CONFLICT_CODE;
  }

  @Override
  public boolean isTransientConnectionFailure(Exception e) {
    Throwable current = e;
    while (current != null) {
      if (current instanceof MongoSocketException
          || current instanceof MongoTimeoutException
          || current instanceof MongoNotPrimaryException
          || current instanceof MongoNodeIsRecoveringException) {
        return true;
      }
      if (current instanceof MongoException mongoException
          && (mongoException.hasErrorLabel("RetryableWriteError")
              || TRANSIENT_ERROR_CODES.contains(mongoException.getCode()))) {
        return true;
      }
      if (current instanceof MongoBulkWriteException bulk) {
        var concern = bulk.getWriteConcernError();
        if (concern != null && TRANSIENT_ERROR_CODES.contains(concern.getCode())) return true;
        for (var error : bulk.getWriteErrors()) {
          if (TRANSIENT_ERROR_CODES.contains(error.getCode())) return true;
        }
      }
      current = current.getCause();
    }
    return false;
  }
}
