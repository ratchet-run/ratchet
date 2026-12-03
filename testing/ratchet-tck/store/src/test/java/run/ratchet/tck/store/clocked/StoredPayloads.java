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
package run.ratchet.tck.store.clocked;

import java.util.LinkedHashMap;
import java.util.Map;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;

/**
 * Serialized columns retained by the clocked store, bound to the same row and surface as
 * production.
 */
record StoredPayloads(String body, String success, String failure) {
  private static final JobPayloadConverter CONVERTER = new JobPayloadConverter();

  static StoredPayloads capture(JobEntity row) {
    boolean active = JobEncryption.activeFor(row);
    String body = encode(row, row.getPayload(), ProtectedSurface.PAYLOAD_ARGS, active);
    if (row.getPayload() != null) {
      row.setTargetClass(row.getPayload().target());
      row.setMethodName(row.getPayload().method());
    }
    row.setEncryptedPayload(active);
    row.setEncryptionKeyId(JobEncryption.keyId(active));
    return captureMutable(row, body, active);
  }

  StoredPayloads withSavedFields(JobEntity row, JobEntity previous) {
    boolean active = JobEncryption.activeFor(row);
    row.setTargetClass(previous.getTargetClass());
    row.setMethodName(previous.getMethodName());
    row.setEncryptedPayload(previous.isEncryptedPayload());
    row.setEncryptionKeyId(previous.getEncryptionKeyId());
    return captureMutable(row, body, active);
  }

  private static StoredPayloads captureMutable(JobEntity row, String body, boolean active) {
    var columns =
        new StoredPayloads(
            body,
            encode(row, row.getOnSuccessPayload(), ProtectedSurface.ON_SUCCESS_PAYLOAD, active),
            encode(row, row.getOnFailurePayload(), ProtectedSurface.ON_FAILURE_PAYLOAD, active));
    row.setPayload(null);
    row.setOnSuccessPayload(null);
    row.setOnFailurePayload(null);
    row.setParams(transformParams(row, active, true));
    return columns;
  }

  void restore(JobEntity row) {
    row.setPayload(decode(row, body, ProtectedSurface.PAYLOAD_ARGS));
    row.setOnSuccessPayload(decode(row, success, ProtectedSurface.ON_SUCCESS_PAYLOAD));
    row.setOnFailurePayload(decode(row, failure, ProtectedSurface.ON_FAILURE_PAYLOAD));
    row.setParams(transformParams(row, false, false));
  }

  private static Map<String, String> transformParams(
      JobEntity row, boolean active, boolean writing) {
    if (row.getParams() == null) return null;
    var target = EncryptionTarget.rowBound(ProtectedSurface.PARAM_VALUE, row.getId());
    var params = new LinkedHashMap<String, String>();
    row.getParams()
        .forEach(
            (k, v) ->
                params.put(
                    k,
                    writing
                        ? PayloadEncryptor.encryptValue(v, active, target)
                        : PayloadEncryptor.decryptValue(v, target)));
    return params;
  }

  private static String encode(
      JobEntity row, JobPayload value, ProtectedSurface surface, boolean active) {
    return PayloadEncryptor.encryptArgs(
        CONVERTER.convertToDatabaseColumn(value),
        active,
        EncryptionTarget.rowBound(surface, row.getId()));
  }

  private static JobPayload decode(JobEntity row, String value, ProtectedSurface surface) {
    return CONVERTER.convertToEntityAttribute(
        PayloadEncryptor.decryptArgs(value, EncryptionTarget.rowBound(surface, row.getId())));
  }
}
