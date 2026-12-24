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
package run.ratchet.store.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityListeners;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.JsonMapColumns;
import run.ratchet.store.id.UuidV7EntityListener;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;

/** Immutable log entry for job execution events. */
@Entity
@Table(
    name = "scheduler_job_log",
    indexes = {
      @Index(name = "idx_joblog_job_ts", columnList = "job_id, ts"),
      @Index(name = "idx_joblog_ts", columnList = "ts"),
      @Index(name = "idx_joblog_message_key_id", columnList = "message_key_id"),
      @Index(name = "idx_joblog_mdc_key_id", columnList = "mdc_key_id")
    })
@EntityListeners(UuidV7EntityListener.class)
public class JobLogEntity implements UuidV7EntityListener.UuidV7Assignable {

  @Id
  @Column(name = "log_id")
  private UUID id;

  @Column(name = "job_id", nullable = false)
  private UUID jobId;

  @Column(name = "ts", nullable = false)
  private Instant ts;

  @Enumerated(EnumType.STRING)
  @Column(nullable = false, length = 8)
  private LogLevel level;

  @Column(nullable = false)
  private String message;

  // JSON String is the persistent state; the constructor writes it immediately for JPA persistence.
  @Column(name = "mdc")
  private String mdc;

  // Read cache and the JSON it represents, including provider-loaded changes.
  @Transient private Map<String, Object> mdcMap;

  @Transient private String mdcMapJson;

  @Column(name = "encrypted_message", nullable = false)
  private boolean encryptedMessage;

  @Column(name = "message_key_id", length = 256)
  private String messageKeyId;

  @Column(name = "encrypted_mdc", nullable = false)
  private boolean encryptedMdc;

  @Column(name = "mdc_key_id", length = 256)
  private String mdcKeyId;

  @Transient private boolean encryptedAtCapture;

  protected JobLogEntity() {}

  /** Capture the owning job's encryption flag before buffering the line. */
  public JobLogEntity(
      UUID jobId,
      Instant ts,
      LogLevel level,
      String message,
      Map<String, Object> mdc,
      boolean encryptedAtCapture) {
    this(jobId, ts, level, message, mdc);
    this.encryptedAtCapture = encryptedAtCapture;
  }

  /** Prepares a separate row so a transaction retry always starts with plaintext. */
  public JobLogEntity forStorage(boolean encryptedPayload) {
    if (id == null) id = UuidV7Factory.create();
    var row = new JobLogEntity(jobId, ts, level, message);
    row.id = id;
    row.mdc = mdc;
    if (JobEncryption.activeFor(encryptedAtCapture || encryptedPayload)) {
      var text =
          PayloadEncryptor.encryptWithKey(
              message.getBytes(StandardCharsets.UTF_8),
              EncryptionTarget.log(ProtectedSurface.LOG_MESSAGE, jobId, id));
      row.message = text.frame();
      row.encryptedMessage = true;
      row.messageKeyId = text.keyId();
      if (mdc != null) {
        var context =
            PayloadEncryptor.encryptJsonColumnWithKey(
                mdc, EncryptionTarget.log(ProtectedSurface.LOG_MDC, jobId, id));
        row.mdc = context.frame();
        row.encryptedMdc = true;
        row.mdcKeyId = context.keyId();
      }
    }
    return row;
  }

  public boolean isEncryptedMessage() {
    return encryptedMessage;
  }

  public boolean isEncryptedMdc() {
    return encryptedMdc;
  }

  public String getMessageKeyId() {
    return messageKeyId;
  }

  public String getMdcKeyId() {
    return mdcKeyId;
  }

  /**
   * Returns plaintext without modifying the managed row or interpreting old plaintext as a frame.
   */
  public JobLogEntity plaintext() {
    return fromStorage(id, jobId, ts, level, message, mdc, encryptedMessage, encryptedMdc);
  }

  public static JobLogEntity fromStorage(
      UUID id,
      UUID jobId,
      Instant ts,
      LogLevel level,
      String message,
      String mdc,
      boolean encryptedMessage,
      boolean encryptedMdc) {
    String text =
        encryptedMessage
            ? PayloadEncryptor.decryptValue(
                message, EncryptionTarget.log(ProtectedSurface.LOG_MESSAGE, jobId, id))
            : message;
    String json =
        encryptedMdc
            ? PayloadEncryptor.decryptJsonColumn(
                mdc, EncryptionTarget.log(ProtectedSurface.LOG_MDC, jobId, id))
            : mdc;
    var log = new JobLogEntity(jobId, ts, level, text);
    log.id = id;
    log.mdc = json;
    log.encryptedAtCapture = encryptedMessage || encryptedMdc;
    return log;
  }

  public JobLogEntity(UUID jobId, Instant ts, LogLevel level, String message) {
    this(jobId, ts, level, message, null);
  }

  public JobLogEntity(
      UUID jobId, Instant ts, LogLevel level, String message, Map<String, Object> mdc) {
    this.jobId = Objects.requireNonNull(jobId, "jobId");
    this.ts = Objects.requireNonNull(ts, "ts");
    this.level = Objects.requireNonNull(level, "level");
    this.message = Objects.requireNonNull(message, "message");
    this.mdcMap = JsonMapColumns.freezeObjectMap(mdc);
    this.mdc = JsonMapColumns.writeObjectMap(mdcMap);
    this.mdcMapJson = this.mdc;
  }

  public UUID getId() {
    return id;
  }

  public void setId(UUID id) {
    this.id = id;
  }

  public UUID getJobId() {
    return jobId;
  }

  public Instant getTs() {
    return ts;
  }

  public LogLevel getLevel() {
    return level;
  }

  public String getMessage() {
    return message;
  }

  public String getMdcJson() {
    return mdc;
  }

  public Map<String, Object> getMdc() {
    if (!Objects.equals(mdc, mdcMapJson)) {
      mdcMap = JsonMapColumns.freezeObjectMap(JsonMapColumns.readObjectMap(mdc));
      mdcMapJson = mdc;
    }
    return mdcMap;
  }

  // Identity-based equality on the assigned primary key. Content-based equality (jobId/ts/
  // level/message) silently deduplicates distinct audit-log entries that share content,
  // which is unsafe for a log entity.
  @Override
  public int hashCode() {
    return Objects.hashCode(id);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    JobLogEntity that = (JobLogEntity) o;
    return Objects.equals(id, that.id);
  }

  /** Log severity levels for job execution events, ordered from least to most severe. */
  public enum LogLevel {
    TRACE,
    DEBUG,
    INFO,
    WARN,
    ERROR
  }
}
