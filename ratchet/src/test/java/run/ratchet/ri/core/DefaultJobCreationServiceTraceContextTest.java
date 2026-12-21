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
package run.ratchet.ri.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.JobPriority;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

@ExtendWith(MockitoExtension.class)
class DefaultJobCreationServiceTraceContextTest {

  private static final String TRACEPARENT =
      "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

  @Mock private JobCrudStore jobCrudStore;
  @Mock private JobBulkStore jobBulkStore;
  @Mock private BatchStore batchStore;
  @Mock private TagStore tagStore;
  @Mock private WorkflowConditionStore workflowConditionStore;
  @Mock private RecurringJobStore recurringJobStore;
  @Mock private RecurringScheduler recurringScheduler;
  @Mock private TracingCollector tracingCollector;

  private DefaultJobCreationService service;

  @BeforeEach
  void setUp() {
    PayloadSerializerHolder.set(new JsonbTestPayloadSerializer());
    service = newService();
  }

  @AfterEach
  void resetSerializer() {
    PayloadSerializerHolder.set(null);
  }

  @Test
  void capturedTraceContextKeepsOnlyEntriesWithAValue() {
    Map<String, String> captured = new HashMap<>();
    captured.put("traceparent", TRACEPARENT);
    captured.put("tracestate", null);

    assertEquals(Map.of("traceparent", TRACEPARENT), submitWith(captured).getTraceContext());
  }

  @Test
  void traceContextWithOnlyNullValuesIsNotStored() {
    Map<String, String> captured = new HashMap<>();
    captured.put("tracestate", null);

    assertNull(submitWith(captured).getTraceContext());
  }

  @Test
  void aNullCapturedContextIsNotStored() {
    assertNull(submitWith(null).getTraceContext());
  }

  private JobEntity submitWith(Map<String, String> captured) {
    when(tracingCollector.captureCurrentContext()).thenReturn(captured);
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenAnswer(call -> call.getArgument(0));

    service.submit(
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceTraceContextTest::noop, Duration.ZERO));

    ArgumentCaptor<JobEntity> created = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(created.capture());
    return created.getValue();
  }

  private DefaultJobCreationService newService() {
    return new DefaultJobCreationService(
        mock(BatchService.class),
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        new NoopWakeupService(),
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        null,
        tracingCollector,
        null,
        null,
        null,
        null,
        Clock.systemUTC(),
        true,
        null,
        null,
        new JakartaAfterCommitRegistrar(),
        new DefaultErrorSanitizer());
  }

  public static void noop() {}

  private static final class NoopWakeupService extends JobWakeupService {

    @Override
    public void notify(JobPriority priority, boolean immediate, String executionTarget) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType jobType, JobPriority priority, Duration delay, String executionTarget) {}
  }
}
