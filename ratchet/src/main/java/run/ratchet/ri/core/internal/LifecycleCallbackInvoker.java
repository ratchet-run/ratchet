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
package run.ratchet.ri.core.internal;

import java.io.Serializable;
import java.time.Clock;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.api.event.JobCallbackFailedEvent;
import run.ratchet.api.event.JobCallbackFailedEvent.CallbackType;
import run.ratchet.api.internal.CancellationIdentities;
import run.ratchet.api.internal.CheckpointBindings;
import run.ratchet.api.internal.ProgressBindings;
import run.ratchet.ri.payload.RuntimeArguments;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.JobLogger;
import run.ratchet.spi.JobLoggerContext;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;

/** Invokes lifecycle callbacks with security validation and guarded failure reporting. */
public final class LifecycleCallbackInvoker {

  private static final Logger log = Logger.getLogger(LifecycleCallbackInvoker.class);
  private final PreExecutionValidator validationFacade;
  private final JobPayloadInvoker payloadInvoker;
  private final PayloadSerializer payloadSerializer;
  private final ExecutionObserver observabilityFacade;
  private final Clock clock;
  private final JobLoggerFactory jobLoggerFactory;
  private final ErrorSanitizer errorSanitizer;

  public LifecycleCallbackInvoker(
      PreExecutionValidator validationFacade,
      JobPayloadInvoker payloadInvoker,
      PayloadSerializer payloadSerializer,
      ExecutionObserver observabilityFacade,
      Clock clock,
      ErrorSanitizer errorSanitizer,
      JobLoggerFactory jobLoggerFactory) {
    this.jobLoggerFactory = jobLoggerFactory;
    this.validationFacade = validationFacade;
    this.payloadInvoker = payloadInvoker;
    this.payloadSerializer = payloadSerializer;
    this.observabilityFacade = observabilityFacade;
    this.clock = clock;
    this.errorSanitizer = errorSanitizer;
  }

  JobLogger createLogger(JobEntity job, String nodeId) {
    return jobLoggerFactory.create(
        new JobLoggerContext(
            job.getId(),
            job.getPublicJobType(),
            job.getPriority(),
            nodeId,
            job.getCallerPrincipal(),
            job.getParams(),
            job.isEncryptedPayload()));
  }

  public void invokeOnSuccess(JobEntity job) {
    invokeWithoutAttempt(
        () ->
            invoke(
                job,
                job.getOnSuccessPayload(),
                CallbackType.ON_SUCCESS,
                Collections.singletonList(JobContext.currentOrNull())));
  }

  public void invokeOnFailure(JobEntity job, Throwable failure) {
    invokeWithoutAttempt(
        () ->
            invoke(
                job,
                job.getOnFailurePayload(),
                CallbackType.ON_FAILURE,
                Arrays.asList(JobContext.currentOrNull(), failure)));
  }

  private void invokeWithoutAttempt(Runnable callback) {
    JobContext previous = JobContext.currentOrNull();
    if (previous == null || previous.attemptToken().isEmpty()) {
      callback.run();
      return;
    }
    // Callbacks run after the attempt's outcome is recorded, so they get no token. They keep the
    // deadline and cancellation state they saw before tokens existed.
    try {
      JobContext.bind(
          previous.jobId(),
          previous.logger(),
          previous.params(),
          previous.callerPrincipal(),
          previous.signalPayload(Serializable.class),
          previous.deadline().orElse(null),
          previous::isCancellationRequested,
          CancellationIdentities.identityOf(previous));
      callback.run();
    } finally {
      JobContext.bind(
          previous.jobId(),
          previous.logger(),
          previous.params(),
          previous.callerPrincipal(),
          previous.signalPayload(Serializable.class),
          previous.deadline().orElse(null),
          previous::isCancellationRequested,
          CancellationIdentities.identityOf(previous),
          previous.attemptToken().orElse(null),
          previous::isCurrentAttempt,
          CheckpointBindings.checkpointsOf(previous),
          ProgressBindings.progressOf(previous));
    }
  }

  private void invoke(
      JobEntity job,
      JobPayload callbackPayload,
      CallbackType callbackType,
      List<Object> runtimeArgs) {
    if (callbackPayload == null) {
      return;
    }
    String callbackName = displayName(callbackType);
    try {
      validationFacade.validateSecurity(callbackPayload);
      if (callbackPayload.runtimeArgIndexes() != null
          && callbackPayload.runtimeArgIndexes().contains(0)
          && runtimeArgs.get(0) == null) {
        log.warnf(
            "Missing JobContext for job %s %s callback; invoking with null context",
            job.getId(), callbackName);
      }
      JobPayload boundPayload =
          RuntimeArguments.bind(
              callbackPayload,
              runtimeArgs,
              "Job " + job.getId() + " " + callbackName + " callback");
      // Bind first so the materializer sees runtime values, never placeholder nulls (including
      // slots for primitive parameters).
      JobPayload invocationPayload =
          payloadInvoker.materializeArguments(boundPayload, payloadSerializer);
      payloadInvoker.invoke(invocationPayload);
    } catch (Throwable e) {
      // Log + metric + event; preserve the parent job outcome. Errors are caught too, so a
      // callback cannot abort the worker, timeout transition, or poller tick that invoked it.
      log.errorf(
          e,
          "Job %s %s callback failed: %s: %s",
          job.getId(),
          callbackName,
          e.getClass().getName(),
          e.getMessage());
      try {
        observabilityFacade.recordCallbackFailure(job, e, 1);
      } catch (Throwable metricEx) {
        log.warnf("Callback metric error for job %s: %s", job.getId(), metricEx.getMessage());
      }
      try {
        observabilityFacade.publishEvent(
            new JobCallbackFailedEvent(
                job.getId(),
                job.getBusinessKey(),
                job.getRecurringMasterId(),
                job.getPublicJobType(),
                job.getPriority(),
                job.getPickedBy(),
                clock.instant(),
                callbackType,
                sanitizeError(e),
                e.getClass().getName(),
                1));
      } catch (Throwable eventEx) {
        log.warnf("Callback event publish error for job %s: %s", job.getId(), eventEx.getMessage());
      }
    }
  }

  private String sanitizeError(Throwable failure) {
    try {
      String sanitized = errorSanitizer.sanitize(failure);
      return sanitized != null ? sanitized : failure.getClass().getName();
    } catch (Throwable sanitizerError) {
      return failure.getClass().getName();
    }
  }

  private static String displayName(CallbackType callbackType) {
    return switch (callbackType) {
      case ON_SUCCESS -> "onSuccess";
      case ON_FAILURE -> "onFailure";
    };
  }

  /** Binds and clears job context for callers without a context on their current thread. */
  public void invokeOnFailureInJobContext(JobEntity job, Throwable failure) {
    if (job.getOnFailurePayload() == null) {
      return;
    }
    try {
      JobLogger logger;
      try {
        logger = createLogger(job, job.getPickedBy());
      } catch (Throwable error) {
        log.warnf(
            "Cannot create failure callback logger for job %s (%s)",
            job.getId(), error.getClass().getName());
        logger = JobMdcContext.NoOpJobLogger.INSTANCE;
      }
      JobMdcContext.bindJobContext(
          job.getId(),
          logger,
          job.getParams(),
          job.getPickedBy(),
          job.getCallerPrincipal(),
          job.getPublicJobType() == null ? null : job.getPublicJobType().name());
      invokeOnFailure(job, failure);
    } finally {
      JobMdcContext.clear();
    }
  }
}
