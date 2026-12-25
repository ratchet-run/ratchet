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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.AttemptToken;
import run.ratchet.api.JobContext;
import run.ratchet.api.event.JobCallbackFailedEvent;
import run.ratchet.api.internal.CheckpointBindings;
import run.ratchet.api.internal.JobCheckpoints;
import run.ratchet.api.internal.JobProgressSink;
import run.ratchet.api.internal.ProgressBindings;
import run.ratchet.ri.core.JBossLoggingJobLogger;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;

class LifecycleCallbackInvokerTest {

  @Test
  void callbacksHaveNoAttemptAndRestoreWorkerContext() throws Exception {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    JobPayload callback =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/Object;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    job.setOnSuccessPayload(callback);
    job.setOnFailurePayload(callback);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    PayloadSerializer serializer = mock(PayloadSerializer.class);
    Instant deadline = Instant.parse("2026-01-01T00:00:00Z");
    when(invoker.materializeArguments(any(), eq(serializer)))
        .thenAnswer(
            invocation -> {
              JobContext ctx = (JobContext) invocation.<JobPayload>getArgument(0).args().get(0);
              assertSame(ctx, JobContext.current());
              assertTrue(ctx.attemptToken().isEmpty());
              assertThrows(IllegalStateException.class, ctx::lastCheckpoint);
              assertThrows(IllegalStateException.class, () -> ctx.checkpoint("forbidden"));
              ctx.progress(1, 2);
              assertThrows(IllegalArgumentException.class, () -> ctx.progress(-1, 2));
              assertFalse(ctx.isCurrentAttempt());
              assertEquals(deadline, ctx.deadline().orElseThrow());
              assertTrue(ctx.isCancellationRequested());
              assertEquals("value", ctx.param("key"));
              return invocation.getArgument(0);
            });
    var callbacks =
        new LifecycleCallbackInvoker(
            mock(PreExecutionValidator.class),
            invoker,
            serializer,
            mock(ExecutionObserver.class),
            Clock.systemUTC(),
            new DefaultErrorSanitizer(),
            ctx -> new JBossLoggingJobLogger(ctx.jobId()));
    AttemptToken token = new AttemptToken(job.getId(), 7);
    JobCheckpoints checkpoints = mock(JobCheckpoints.class);
    JobProgressSink progress = mock(JobProgressSink.class);
    JobContext.bind(
        job.getId(),
        null,
        Map.of("key", "value"),
        null,
        null,
        deadline,
        () -> true,
        new Object(),
        token,
        () -> true,
        checkpoints,
        progress);
    callbacks.invokeOnSuccess(job);
    assertSame(checkpoints, CheckpointBindings.checkpointsOf(JobContext.current()));
    assertSame(progress, ProgressBindings.progressOf(JobContext.current()));
    verifyNoInteractions(progress);
    assertEquals(token, JobContext.current().attemptToken().orElseThrow());
    assertTrue(JobContext.current().isCurrentAttempt());
    assertEquals(deadline, JobContext.current().deadline().orElseThrow());
    assertTrue(JobContext.current().isCancellationRequested());
    callbacks.invokeOnFailure(job, new IllegalStateException("failed"));
    assertSame(checkpoints, CheckpointBindings.checkpointsOf(JobContext.current()));
    assertSame(progress, ProgressBindings.progressOf(JobContext.current()));
    verifyNoInteractions(progress);
    assertEquals(token, JobContext.current().attemptToken().orElseThrow());
    assertTrue(JobContext.current().isCurrentAttempt());
    assertEquals(deadline, JobContext.current().deadline().orElseThrow());
    assertTrue(JobContext.current().isCancellationRequested());
  }

  @Test
  void missingContextStillInvokesCallbackWithNull() throws Exception {
    JobMdcContext.clear();
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    JobPayload callback =
        new JobPayload(
            "Target",
            "success",
            "(Ljava/lang/Object;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    job.setOnSuccessPayload(callback);
    PreExecutionValidator validator = mock(PreExecutionValidator.class);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    PayloadSerializer serializer = mock(PayloadSerializer.class);
    ExecutionObserver observer = mock(ExecutionObserver.class);
    when(invoker.materializeArguments(any(), eq(serializer))).thenAnswer(inv -> inv.getArgument(0));
    new LifecycleCallbackInvoker(
            validator,
            invoker,
            serializer,
            observer,
            Clock.systemUTC(),
            new DefaultErrorSanitizer(),
            ctx -> new JBossLoggingJobLogger(ctx.jobId()))
        .invokeOnSuccess(job);
    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    verify(invoker).invoke(invoked.capture());
    assertEquals(Arrays.asList((Object) null), invoked.getValue().args());
    verify(observer, never()).recordCallbackFailure(any(), any(), eq(1));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void detachedFailureCallbackRunsEvenIfLoggerCreationFails(boolean fails) throws Exception {
    var job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setEncryptedPayload(true);
    job.setOnFailurePayload(
        new JobPayload(
            "Target",
            "failure",
            "(Ljava/lang/Object;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0)));
    var invoker = mock(JobPayloadInvoker.class);
    when(invoker.materializeArguments(any(), any())).thenAnswer(call -> call.getArgument(0));
    var logger = new JBossLoggingJobLogger(job.getId());
    var callbacks =
        new LifecycleCallbackInvoker(
            mock(PreExecutionValidator.class),
            invoker,
            mock(PayloadSerializer.class),
            mock(ExecutionObserver.class),
            Clock.systemUTC(),
            new DefaultErrorSanitizer(),
            context -> {
              assertEquals(job.getId(), context.jobId());
              assertTrue(context.encryptedPayload());
              if (fails) throw new IllegalStateException();
              return logger;
            });
    callbacks.invokeOnFailureInJobContext(job, new RuntimeException());
    var bound = ArgumentCaptor.forClass(JobPayload.class);
    verify(invoker).invoke(bound.capture());
    var actual = ((JobContext) bound.getValue().args().get(0)).logger();
    if (fails) assertSame(JobMdcContext.NoOpJobLogger.INSTANCE, actual);
    else assertSame(logger, actual);
  }

  @Test
  void materializeSeesBoundRuntimeValues() throws Exception {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setOnFailurePayload(
        new JobPayload(
            "Target",
            "failure",
            "(Ljava/lang/Object;Ljava/lang/Throwable;)V",
            true,
            Arrays.asList(null, null),
            List.of(0, 1)));
    PreExecutionValidator validator = mock(PreExecutionValidator.class);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    PayloadSerializer serializer = mock(PayloadSerializer.class);
    ExecutionObserver observer = mock(ExecutionObserver.class);
    when(invoker.materializeArguments(any(), eq(serializer))).thenAnswer(inv -> inv.getArgument(0));
    RuntimeException ex = new RuntimeException("original");

    new LifecycleCallbackInvoker(
            validator,
            invoker,
            serializer,
            observer,
            Clock.systemUTC(),
            new DefaultErrorSanitizer(),
            ctx -> new JBossLoggingJobLogger(ctx.jobId()))
        .invokeOnFailure(job, ex);

    ArgumentCaptor<JobPayload> materialized = ArgumentCaptor.forClass(JobPayload.class);
    verify(invoker).materializeArguments(materialized.capture(), eq(serializer));
    assertSame(ex, materialized.getValue().args().get(1));
  }

  @AfterEach
  void clearContext() {
    JobMdcContext.clear();
  }

  @Test
  void unavailableRuntimeParameterReportsCallbackFailureWithoutInvokingTarget() throws Exception {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    JobPayload callback =
        new JobPayload(
            "Target",
            "success",
            "(Ljava/lang/Object;)V",
            true,
            Arrays.asList((Object) null),
            List.of(1));
    job.setOnSuccessPayload(callback);
    PreExecutionValidator validator = mock(PreExecutionValidator.class);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    PayloadSerializer serializer = mock(PayloadSerializer.class);
    ExecutionObserver observer = mock(ExecutionObserver.class);
    // Binding rejects the unavailable slot before materialization.

    new LifecycleCallbackInvoker(
            validator,
            invoker,
            serializer,
            observer,
            Clock.systemUTC(),
            new DefaultErrorSanitizer(),
            ctx -> new JBossLoggingJobLogger(ctx.jobId()))
        .invokeOnSuccess(job);

    verify(validator).validateSecurity(callback);
    verify(invoker, never()).invoke(any());
    verify(invoker, never()).materializeArguments(any(), any());
    ArgumentCaptor<Throwable> failure = ArgumentCaptor.forClass(Throwable.class);
    verify(observer).recordCallbackFailure(eq(job), failure.capture(), eq(1));
    assertEquals(IllegalStateException.class, failure.getValue().getClass());
    assertEquals(
        "Job "
            + job.getId()
            + " onSuccess callback expects runtime parameter 1 but only 1 is supplied",
        failure.getValue().getMessage());
    ArgumentCaptor<JobCallbackFailedEvent> event =
        ArgumentCaptor.forClass(JobCallbackFailedEvent.class);
    verify(observer).publishEvent(event.capture());
    assertEquals(
        JobCallbackFailedEvent.CallbackType.ON_SUCCESS, event.getValue().getCallbackType());
  }

  @Test
  void callbackEventRedactsJdbcCredentialsAndEmail() throws Exception {
    String message = callbackFailureMessage(new DefaultErrorSanitizer());
    assertTrue(message.contains("***REDACTED***"));
    assertFalse(message.contains("hunter2"));
    assertFalse(message.contains("person@example.com"));
  }

  @Test
  void callbackEventFallsBackToClassNameWhenSanitizerThrows() throws Exception {
    assertEquals(
        IllegalStateException.class.getName(),
        callbackFailureMessage(
            failure -> {
              throw new AssertionError("sanitizer failed");
            }));
  }

  @Test
  void callbackEventFallsBackToClassNameWhenSanitizerReturnsNull() throws Exception {
    assertEquals(IllegalStateException.class.getName(), callbackFailureMessage(failure -> null));
  }

  private String callbackFailureMessage(ErrorSanitizer sanitizer) throws Exception {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setOnSuccessPayload(new JobPayload("Target", "success", "()V", true, List.of(), null));
    PreExecutionValidator validator = mock(PreExecutionValidator.class);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    PayloadSerializer serializer = mock(PayloadSerializer.class);
    ExecutionObserver observer = mock(ExecutionObserver.class);
    when(invoker.materializeArguments(any(), eq(serializer))).thenAnswer(inv -> inv.getArgument(0));
    doThrow(new IllegalStateException("jdbc:mysql://user:hunter2@localhost/db person@example.com"))
        .when(invoker)
        .invoke(any());
    new LifecycleCallbackInvoker(
            validator,
            invoker,
            serializer,
            observer,
            Clock.systemUTC(),
            sanitizer,
            ctx -> new JBossLoggingJobLogger(ctx.jobId()))
        .invokeOnSuccess(job);
    ArgumentCaptor<JobCallbackFailedEvent> event =
        ArgumentCaptor.forClass(JobCallbackFailedEvent.class);
    verify(observer).publishEvent(event.capture());
    return event.getValue().getErrorMessage();
  }
}
