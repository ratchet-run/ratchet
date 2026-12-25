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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutionHistorySummary;
import run.ratchet.api.JobDetail;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPage;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobSummary;
import run.ratchet.api.JobType;
import run.ratchet.api.QueueHealthSnapshot;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.JobAuthorizationException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.MaskingContext;
import run.ratchet.spi.PayloadMaskingPolicy;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.VersionedState;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobMetadata;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.PayloadMaskingPolicyHolder;
import run.ratchet.store.util.StoredDataFailure;

@ExtendWith(MockitoExtension.class)
class DefaultJobQueryServiceTest {

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  @Mock private JobQueryStore queryStore;
  @Mock private JobCrudStore crudStore;
  @Mock private JobAnalyticsStore analyticsStore;
  @Mock private JobAuditStore executionStore;
  @Mock private RecurringJobStore recurringJobStore;
  @Mock private JobAuthorizationPolicy authPolicy;
  @Mock private CallerPrincipalProvider principalProvider;

  private DefaultJobQueryService service;

  private DefaultJobQueryService progressService(JobStateStore state) {
    return new DefaultJobQueryService(
        queryStore,
        crudStore,
        analyticsStore,
        executionStore,
        recurringJobStore,
        authPolicy,
        principalProvider,
        FIXED_CLOCK,
        null,
        null,
        state,
        new JsonbTestPayloadSerializer());
  }

  @Test
  void progressPresentAbsentAndCapabilityAbsent() {
    UUID id = UUID.randomUUID();
    when(crudStore.findStoredJob(id))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(id))));
    JobStateStore state = Mockito.mock(JobStateStore.class);
    String json =
        """
        {"done":12,"total":10,"reportedAt":"2026-05-12T12:00:00Z"}
        """;
    when(state.getState(id, "ratchet.progress"))
        .thenReturn(Optional.of(new VersionedState(json, 0)));
    var detail = progressService(state).getJobDetail(id).orElseThrow();
    assertEquals(12L, detail.progress().done());
    assertEquals(10L, detail.progress().total());
    assertEquals(FIXED_NOW, detail.progress().reportedAt());
    Mockito.doReturn(Optional.empty()).when(state).getState(id, "ratchet.progress");
    assertNull(progressService(state).getJobDetail(id).orElseThrow().progress());
    Mockito.clearInvocations(state);
    assertNull(progressService(null).getJobDetail(id).orElseThrow().progress());
    Mockito.verifyNoInteractions(state);
  }

  @Test
  void progressStoreErrorsAndHostileJsonDoNotBreakDetail() {
    UUID id = UUID.randomUUID();
    when(crudStore.findStoredJob(id))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(id))));
    JobStateStore state = Mockito.mock(JobStateStore.class);
    when(state.getState(id, "ratchet.progress"))
        .thenThrow(new IllegalStateException("decrypt failed"));
    assertNull(progressService(state).getJobDetail(id).orElseThrow().progress());
    for (String json :
        List.of(
            "broken",
            "{}",
            "null",
            """
            {"done":-1,"total":0,"reportedAt":"2026-05-12T12:00:00Z"}
            """,
            """
            {"done":1.5,"total":0,"reportedAt":"2026-05-12T12:00:00Z"}
            """,
            """
            {"done":9223372036854775808,"total":0,"reportedAt":"2026-05-12T12:00:00Z"}
            """,
            """
            {"done":1,"total":0,"reportedAt":"bad"}
            """)) {
      Mockito.doReturn(Optional.of(new VersionedState(json, 0)))
          .when(state)
          .getState(id, "ratchet.progress");
      assertNull(progressService(state).getJobDetail(id).orElseThrow().progress());
    }
  }

  @Test
  void deniedReadDoesNotReadProgress() {
    UUID id = UUID.randomUUID();
    when(crudStore.findStoredJob(id))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(id))));
    JobStateStore state = Mockito.mock(JobStateStore.class);
    Mockito.doThrow(new JobAuthorizationException(id, "read", null, "denied"))
        .when(authPolicy)
        .checkRead(eq(id), any());
    assertTrue(progressService(state).getJobDetail(id).isEmpty());
    Mockito.verifyNoInteractions(state);
  }

  @Test
  void propertyFiltersRequirePropertyCapability() {
    var coreOnly =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            executionStore,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK);
    var filter = JobFilter.builder().propertyEquals("tenant", "acme").build();
    var failure =
        assertThrows(UnsupportedOperationException.class, () -> coreOnly.findJobs(filter, 10, 0));
    assertTrue(failure.getMessage().contains("JobPropertyStore"));
    Mockito.verifyNoInteractions(queryStore, recurringJobStore);
  }

  @Test
  void authorizationPropertyFiltersRequirePropertyCapability() {
    var coreOnly =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            executionStore,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK);
    when(authPolicy.filterForPrincipal(any(), any()))
        .thenReturn(JobFilter.builder().propertyEquals("tenant", "acme").build());
    assertThrows(UnsupportedOperationException.class, () -> coreOnly.findJobs(null, 10, 0));
    Mockito.verifyNoInteractions(queryStore, recurringJobStore);
  }

  @Test
  void nullAuthorizationScopeFailsClosed() {
    when(authPolicy.filterForPrincipal(any(), any())).thenReturn(null);
    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> service.findJobs(null, 10, 0));
    assertTrue(error.getMessage().contains(authPolicy.getClass().getName()));
    assertTrue(error.getMessage().contains("filterForPrincipal returned null"));
    assertThrows(IllegalStateException.class, () -> service.getRecurringMasters(10, 0));
    Mockito.verifyNoInteractions(queryStore, recurringJobStore);
  }

  @Test
  void pageLimitBoundaryIsAcceptedForAllListings() {
    service.findJobs(null, 1000, 0);
    service.getExecutionHistory(UUID.randomUUID(), 1000, 0);
    service.getJobLogs(UUID.randomUUID(), 1000, 0);
    verify(executionStore).findLogsByJobId(any(), eq(1001), eq(0));
    service.getRecurringMasters(1000, 0);
    verify(queryStore).searchStoredJobs(any(), eq(1000), eq(0));
    verify(executionStore).findExecutionsByJobId(any(), eq(1000), eq(0));
    verify(recurringJobStore).searchStoredRecurring(any(), eq(1000), eq(0));
  }

  @Test
  void excessivePageLimitsFailBeforeStoresAreCalled() {
    for (int limit : new int[] {1001, Integer.MAX_VALUE}) {
      assertThrows(IllegalArgumentException.class, () -> service.findJobs(null, limit, 0));
      assertThrows(
          IllegalArgumentException.class,
          () -> service.getExecutionHistory(UUID.randomUUID(), limit, 0));
      assertThrows(IllegalArgumentException.class, () -> service.getRecurringMasters(limit, 0));
      assertThrows(
          IllegalArgumentException.class, () -> service.getDependants(UUID.randomUUID(), limit, 0));
      assertThrows(
          IllegalArgumentException.class,
          () -> service.getBatchChildren(UUID.randomUUID(), limit, 0));
    }
    Mockito.verifyNoInteractions(queryStore, executionStore, recurringJobStore, authPolicy);
  }

  @Test
  void excessiveCallerFiltersFailBeforeAuthorizationAndStoreAccess() {
    Set<String> values = filterValues(1001);
    for (JobFilter filter :
        List.of(
            JobFilter.builder().tags(values).build(),
            JobFilter.builder().propertyIn("tenant", values).build(),
            propertyKeys(33),
            JobFilter.builder().cursor("x".repeat(513)).build())) {
      assertThrows(IllegalArgumentException.class, () -> service.findJobs(filter, 10, 0));
    }
    Mockito.verifyNoInteractions(authPolicy, queryStore, recurringJobStore);
  }

  @Test
  void thirtyTwoPropertyKeysAreAccepted() {
    JobFilter filter = propertyKeys(32);
    service.findJobs(filter, 10, 0);
    verify(queryStore).searchStoredJobs(eq(filter), eq(10), eq(0));
  }

  @Test
  void callerFilterBoundariesAreAccepted() {
    JobFilter filter =
        JobFilter.builder()
            .tags(filterValues(1000))
            .propertyIn("tenant", filterValues(1000))
            .cursor("x".repeat(512))
            .build();
    service.findJobs(filter, 1000, 0);
    verify(queryStore).searchStoredJobs(eq(filter), eq(1001), eq(0));
  }

  @Test
  void authorizationAddedConstraintsAreTrusted() {
    JobFilter scoped =
        JobFilter.builder()
            .tags(filterValues(1001))
            .propertyIn("tenant", filterValues(1001))
            .build();
    when(authPolicy.filterForPrincipal(any(), any())).thenReturn(scoped);
    service.findJobs(null, 10, 0);
    verify(queryStore).searchStoredJobs(eq(scoped), eq(10), eq(0));
  }

  private static JobFilter propertyKeys(int count) {
    JobFilter.Builder builder = JobFilter.builder();
    for (int i = 0; i < count; i++) {
      builder.propertyEquals("key" + i, "value");
    }
    return builder.build();
  }

  private static Set<String> filterValues(int count) {
    return IntStream.range(0, count).mapToObj(Integer::toString).collect(Collectors.toSet());
  }

  private static boolean hasType(JobFilter filter, JobType type) {
    return filter != null && filter.types() != null && filter.types().contains(type);
  }

  // ── findJobs ────────────────────────────────────────────────────────────

  private static JobEntity minimalJob() {
    return minimalJobWithId(UUID.randomUUID());
  }

  private static JobEntity minimalJobWithId(UUID id) {
    JobEntity e = new JobEntity();
    e.setId(id);
    e.setStatus(JobStatus.PENDING);
    e.setJobType(JobExecutionType.SINGLE);
    e.setPriority(JobPriority.NORMAL);
    e.setBackoffPolicy(BackoffPolicy.NONE);
    e.setPayload(new JobPayload("com.example.TestJob", "run", "()V", false, List.of(), null));
    e.setCreatedAt(Instant.now());
    e.setScheduledTime(Instant.now());
    return e;
  }

  @BeforeEach
  void setUp() {
    service =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            executionStore,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK,
            null,
            Mockito.mock(JobPropertyStore.class),
            null,
            null);
    lenient().when(principalProvider.currentPrincipal()).thenReturn(Optional.empty());
    lenient()
        .when(authPolicy.filterForPrincipal(any(), any()))
        .thenAnswer(inv -> inv.getArgument(0));
  }

  @Test
  void getRecurringMasters_readsFromRecurringJobStoreNotTheExecutableQueue() {
    UUID id = UUID.randomUUID();
    RecurringJobDefinition def =
        new RecurringJobDefinition(
            id,
            "0 * * * * ?",
            "UTC",
            Instant.parse("2026-05-20T12:00:00Z"),
            false,
            null,
            JobPriority.NORMAL.persistedCode(),
            3,
            BackoffPolicy.NONE,
            0,
            0,
            new JobPayload("com.example.Recurring", "tick", "()V", true, List.of(), null),
            null,
            null,
            "bk-rec",
            null,
            null,
            Instant.parse("2026-05-19T00:00:00Z"),
            "alice",
            false,
            RecurringMisfirePolicy.defaults(),
            RecurringOverlapPolicy.ALLOW);
    when(recurringJobStore.searchStoredRecurring(any(), eq(10), eq(0)))
        .thenReturn(List.of(new StoredRecurringJob.Decoded(def)));

    JobPage<JobSummary> page = service.getRecurringMasters(10, 0);

    assertEquals(1, page.items().size());
    JobSummary summary = page.items().get(0);
    assertEquals(id, summary.id());
    assertEquals(JobType.RECURRING, summary.type());
    assertEquals("bk-rec", summary.businessKey());
    assertEquals("com.example.Recurring", summary.targetClass());
    verify(queryStore, never()).searchStoredJobs(any(), anyInt(), anyInt());
  }

  @Test
  void findJobs_delegatesToQueryStore_andMapsResults() {
    JobEntity entity = minimalJob();
    when(queryStore.searchStoredJobs(any(), eq(10), eq(0)))
        .thenReturn(List.of(new StoredJob.Decoded(entity)));
    when(queryStore.countJobs(any())).thenReturn(1L);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().build(), 10, 0);

    assertEquals(1, page.items().size());
    assertEquals(1L, page.totalCount());
    assertEquals(entity.getId(), page.items().get(0).id());
  }

  @Test
  void findJobsNormalizesApplicationTagsBeforeCallingTheStore() {
    JobFilter callerFilter = JobFilter.builder().tags(" I ", "OPS").build();
    JobFilter storeFilter = callerFilter.toBuilder().tags("i", "ops").build();

    service.findJobs(callerFilter, 10, 0);

    verify(queryStore).searchStoredJobs(storeFilter, 10, 0);
  }

  @Test
  void findJobs_emptyResult_returnsEmptyPage() {
    when(queryStore.searchStoredJobs(any(), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(queryStore.countJobs(any())).thenReturn(0L);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().build(), 10, 0);

    assertTrue(page.items().isEmpty());
    assertEquals(0L, page.totalCount());
    assertFalse(page.hasMore());
    assertNull(page.nextCursor());
  }

  @Test
  void findJobs_nullFilterUsesEmptyFilter() {
    when(queryStore.searchStoredJobs(any(), eq(10), eq(0))).thenReturn(Collections.emptyList());
    when(queryStore.countJobs(any())).thenReturn(0L);

    JobPage<JobSummary> page = service.findJobs(null, 10, 0);

    assertTrue(page.items().isEmpty());
    verify(queryStore)
        .searchStoredJobs(
            argThat(
                filter ->
                    filter != null
                        && filter.businessKey() == null
                        && filter.statuses() == null
                        && filter.types() == null),
            eq(10),
            eq(0));
  }

  @Test
  void findJobs_rejectsLimitLessThanOne() {
    assertThrows(
        IllegalArgumentException.class, () -> service.findJobs(JobFilter.builder().build(), 0, 0));
    assertThrows(
        IllegalArgumentException.class, () -> service.findJobs(JobFilter.builder().build(), -1, 0));

    verify(queryStore, never()).searchStoredJobs(any(), anyInt(), anyInt());
  }

  @Test
  void findJobs_hasMore_whenMoreResultsExist() {
    when(queryStore.searchStoredJobs(any(), eq(2), eq(0)))
        .thenReturn(
            List.of(new StoredJob.Decoded(minimalJob()), new StoredJob.Decoded(minimalJob())));
    when(queryStore.countJobs(any())).thenReturn(5L);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().build(), 2, 0);

    assertTrue(page.hasMore(), "hasMore should be true when total > offset + page size");
  }

  @Test
  void findJobs_callsFilterForPrincipal_withCurrentCaller() {
    when(principalProvider.currentPrincipal()).thenReturn(Optional.of("alice"));
    JobFilter original = JobFilter.builder().build();
    JobFilter scoped = JobFilter.builder().callerPrincipal("alice").build();
    when(authPolicy.filterForPrincipal(any(), eq("alice"))).thenReturn(scoped);
    when(queryStore.searchStoredJobs(eq(scoped), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(queryStore.countJobs(eq(scoped))).thenReturn(0L);

    service.findJobs(original, 10, 0);

    verify(authPolicy).filterForPrincipal(original, "alice");
    verify(queryStore).searchStoredJobs(eq(scoped), eq(10), eq(0));
  }

  @Test
  void lookupKeysUseSubmissionSpellingBeforeAuthorizationAndStoreAccess() {
    JobFilter input =
        JobFilter.builder()
            .businessKey(" order ")
            .idempotencyKey(" once ")
            .resourceName(" shared ")
            .pickedBy(" node ")
            .tags(" Original ")
            .build();
    JobFilter normalized =
        JobFilter.builder()
            .businessKey("order")
            .idempotencyKey("once")
            .resourceName("shared")
            .pickedBy("node")
            .tags("original")
            .build();
    when(authPolicy.filterForPrincipal(any(), any()))
        .thenReturn(normalized.toBuilder().tags(" Team-A ").callerPrincipal("Alice").build());
    service.findJobs(input, 10, 0);
    verify(authPolicy).filterForPrincipal(normalized, null);
    JobFilter expected = normalized.toBuilder().tags("team-a").callerPrincipal("Alice").build();
    verify(queryStore).searchStoredJobs(expected, 10, 0);
    verify(queryStore).countJobs(expected);
  }

  @Test
  void suppliedBlankLookupKeysRemainRestricted() {
    JobFilter blank =
        JobFilter.builder()
            .businessKey(" ")
            .idempotencyKey("\u0000")
            .resourceName("  ")
            .pickedBy(" ")
            .build();
    service.findJobs(blank, 10, 0);
    verify(queryStore).searchStoredJobs(blank, 10, 0);
    verify(queryStore).countJobs(blank);
  }

  @Test
  void normalizedTagsFromPolicyAlsoScopeRecurringSearch() {
    JobFilter policy = JobFilter.builder().types(JobType.RECURRING).tags("Team-A").build();
    when(authPolicy.filterForPrincipal(any(), any())).thenReturn(policy);
    service.findJobs(JobFilter.builder().build(), 10, 0);
    verify(recurringJobStore)
        .searchStoredRecurring(policy.toBuilder().tags("team-a").build(), 10, 0);
  }

  @Test
  void findJobs_withoutAuthOrPrincipalUsesOriginalFilter() {
    DefaultJobQueryService permissive =
        new DefaultJobQueryService(
            queryStore, crudStore, analyticsStore, executionStore, recurringJobStore, null, null);
    JobFilter filter = JobFilter.builder().businessKey("bk-1").build();
    when(queryStore.searchStoredJobs(eq(filter), eq(10), eq(0)))
        .thenReturn(Collections.emptyList());
    when(queryStore.countJobs(eq(filter))).thenReturn(0L);

    JobPage<JobSummary> page = permissive.findJobs(filter, 10, 0);

    assertTrue(page.items().isEmpty());
    verify(queryStore).searchStoredJobs(eq(filter), eq(10), eq(0));
  }

  @Test
  void findJobs_recurringOnly_passesPrincipalScopeToStore() {
    // Two recurring masters owned by different principals.
    var bobMaster = recurringDefWithPrincipal(UUID.randomUUID(), "bob");
    when(recurringJobStore.searchStoredRecurring(any(), eq(10), eq(0)))
        .thenReturn(List.of(new StoredRecurringJob.Decoded(bobMaster)));

    // Auth policy scopes the query to the current caller (bob).
    when(principalProvider.currentPrincipal()).thenReturn(Optional.of("bob"));
    when(authPolicy.filterForPrincipal(any(), eq("bob")))
        .thenAnswer(
            inv -> ((JobFilter) inv.getArgument(0)).toBuilder().callerPrincipal("bob").build());

    JobPage<JobSummary> page =
        service.findJobs(JobFilter.builder().types(JobType.RECURRING).build(), 10, 0);

    // alice's master must NOT appear in bob's view.
    assertEquals(1, page.items().size(), "principal scoping must filter the recurring listing");
    assertEquals(bobMaster.id(), page.items().get(0).id());
    verify(recurringJobStore)
        .searchStoredRecurring(argThat(f -> "bob".equals(f.callerPrincipal())), eq(10), eq(0));
  }

  @Test
  void findJobs_recurringOnly_passesBusinessKeyFilterToStore() {
    var matching = recurringDefWithBusinessKey(UUID.randomUUID(), "bk-keep");
    when(recurringJobStore.searchStoredRecurring(any(), eq(10), eq(0)))
        .thenReturn(List.of(new StoredRecurringJob.Decoded(matching)));

    JobPage<JobSummary> page =
        service.findJobs(
            JobFilter.builder().types(JobType.RECURRING).businessKey("bk-keep").build(), 10, 0);

    assertEquals(1, page.items().size());
    assertEquals(matching.id(), page.items().get(0).id());
    verify(recurringJobStore)
        .searchStoredRecurring(argThat(f -> "bk-keep".equals(f.businessKey())), eq(10), eq(0));
  }

  @Test
  void findJobs_scopedFilterPassedToCountJobs() {
    when(principalProvider.currentPrincipal()).thenReturn(Optional.of("bob"));
    JobFilter scoped = JobFilter.builder().callerPrincipal("bob").build();
    when(authPolicy.filterForPrincipal(any(), eq("bob"))).thenReturn(scoped);
    when(queryStore.searchStoredJobs(eq(scoped), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(queryStore.countJobs(eq(scoped))).thenReturn(0L);

    service.findJobs(JobFilter.builder().build(), 10, 0);

    verify(queryStore).countJobs(scoped);
  }

  @Test
  void findJobs_skipCount_skipsCountCall_returnsTotalMinusOne() {
    // skipCount=true → store is called with limit+1=11; return 1 item (partial page)
    when(queryStore.searchStoredJobs(any(), eq(11), eq(0)))
        .thenReturn(List.of(new StoredJob.Decoded(minimalJob())));

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().skipCount(true).build(), 10, 0);

    verify(queryStore, never()).countJobs(any());
    assertEquals(-1L, page.totalCount());
  }

  @Test
  void findJobs_skipCount_hasMore_whenPageFull() {
    // limit=2 → fetch 3; returning 3 items means hasMore=true and page returns only first 2
    List<StoredJob> overFull =
        List.of(
            new StoredJob.Decoded(minimalJob()),
            new StoredJob.Decoded(minimalJob()),
            new StoredJob.Decoded(minimalJob()));
    when(queryStore.searchStoredJobs(any(), eq(3), eq(0))).thenReturn(overFull);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().skipCount(true).build(), 2, 0);

    assertTrue(page.hasMore(), "hasMore should be true when store returns limit+1 items");
    assertEquals(2, page.items().size(), "page should contain only limit items");
  }

  @Test
  void findJobs_skipCount_noMore_whenPagePartial() {
    // limit=10 → fetch 11; returning 1 item means partial page, hasMore=false
    when(queryStore.searchStoredJobs(any(), eq(11), eq(0)))
        .thenReturn(List.of(new StoredJob.Decoded(minimalJob())));

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().skipCount(true).build(), 10, 0);

    assertFalse(page.hasMore(), "hasMore should be false when fewer items than limit");
  }

  // ── getJobDetail ────────────────────────────────────────────────────────

  @Test
  void findJobs_cursorModeUsesLimitPlusOneProbeForHasMoreEvenWhenCountAllowed() {
    JobFilter filter = JobFilter.builder().cursor("opaque-cursor").build();
    List<StoredJob> overFull =
        List.of(
            new StoredJob.Decoded(minimalJob()),
            new StoredJob.Decoded(minimalJob()),
            new StoredJob.Decoded(minimalJob()));
    when(queryStore.searchStoredJobs(eq(filter), eq(3), eq(0))).thenReturn(overFull);

    JobPage<JobSummary> page = service.findJobs(filter, 2, 0);

    verify(queryStore, never()).countJobs(any());
    assertEquals(-1L, page.totalCount());
    assertTrue(page.hasMore(), "cursor pages should use the limit+1 probe row for hasMore");
    assertEquals(2, page.items().size(), "cursor page should trim the probe row");
  }

  @Test
  void findJobs_nextCursor_encodesLastRowSortValueAndIdWhenHasMore() {
    UUID firstId = new UUID(0L, 101L);
    UUID secondId = new UUID(0L, 102L);
    Instant firstCreated = Instant.parse("2026-05-10T12:00:00Z");
    Instant secondCreated = Instant.parse("2026-05-10T12:01:00Z");
    JobEntity first = minimalJobWithId(firstId);
    first.setCreatedAt(firstCreated);
    JobEntity second = minimalJobWithId(secondId);
    second.setCreatedAt(secondCreated);
    second.setTargetClass("Target");
    second.setMethodName("run");
    when(queryStore.searchStoredJobs(any(), eq(2), eq(0)))
        .thenReturn(List.of(new StoredJob.Decoded(first), unreadable(second)));
    when(queryStore.countJobs(any())).thenReturn(5L);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().build(), 2, 0);

    assertFalse(page.items().get(0).dataUnreadable());
    assertEquals(firstId, page.items().get(0).id());
    JobSummary summary = page.items().get(1);
    assertTrue(summary.dataUnreadable());
    assertEquals(secondId, summary.id());
    assertEquals(JobStatus.PENDING, summary.status());
    assertEquals("Target", summary.targetClass());
    assertEquals("run", summary.methodName());
    assertEquals(List.of("protected"), summary.tags());
    JobQueryCursor cursor = JobQueryCursor.decode(page.nextCursor());
    assertEquals(JobQuerySortField.CREATED_AT, cursor.sortField());
    assertFalse(cursor.sortAscending(), "default filter sort is descending, so must round-trip");
    assertEquals(secondCreated.toString(), cursor.sortValue());
    assertEquals(secondId, cursor.jobId());
  }

  @Test
  void findJobs_nextCursor_nullWhenNoMore() {
    when(queryStore.searchStoredJobs(any(), eq(10), eq(0)))
        .thenReturn(List.of(new StoredJob.Decoded(minimalJob())));
    when(queryStore.countJobs(any())).thenReturn(1L);

    JobPage<JobSummary> page = service.findJobs(JobFilter.builder().build(), 10, 0);

    assertNull(page.nextCursor(), "nextCursor should be null when no more results");
  }

  private static StoredJob unreadable(JobEntity job) {
    return new StoredJob.Undecodable(
        JobMetadata.copyOf(job), List.of("protected"), new KeyNotFoundException("removed"));
  }

  @Test
  void getJobDetailKeepsMetadataAndDependantIdsWhenUnreadable() {
    JobEntity job = minimalJob();
    UUID id = job.getId();
    job.setResultType("string");
    job.setExecutionStartTime(Instant.EPOCH);
    job.setExecutionEndTime(Instant.EPOCH.plusMillis(30));
    job.setExecutionDurationMs(30L);
    job.setQueueWaitMs(4L);
    JobMetadata child = JobMetadata.copyOf(minimalJob());
    when(crudStore.findStoredJob(id)).thenReturn(Optional.of(unreadable(job)));
    when(crudStore.findDependantMetadata(id, JobQueryService.DEFAULT_PAGE_LIMIT, 0))
        .thenReturn(List.of(child));

    JobDetail detail = service.getJobDetail(id).orElseThrow();
    assertTrue(detail.summary().dataUnreadable());
    assertEquals(id, detail.summary().id());
    assertEquals(List.of("protected"), detail.summary().tags());
    assertNull(detail.params());
    assertNull(detail.traceContext());
    assertNull(detail.jobResult());
    assertEquals("string", detail.resultType());
    assertEquals(job.getExecutionStartTime(), detail.executionStartTime());
    assertEquals(job.getExecutionEndTime(), detail.executionEndTime());
    assertEquals(30L, detail.executionDurationMs());
    assertEquals(4L, detail.queueWaitMs());
    assertEquals(List.of(child.getId()), detail.dependantJobIds());
    verify(executionStore).findExecutionsByJobId(id, JobQueryService.DEFAULT_PAGE_LIMIT, 0);
  }

  private UUID jobWithFailingResult(RuntimeException failure) {
    EncryptionTestKit.install(true);
    JobEntity job = minimalJob();
    UUID id = job.getId();
    job.setParams(Map.of("name", "value"));
    job.setTraceContext(Map.of("traceparent", "context"));
    job.setJobResult(
        PayloadEncryptor.encryptJsonColumn(
            "42", true, EncryptionTarget.rowBound(ProtectedSurface.RESULT, id)));
    KeyProvider keys = Mockito.mock(KeyProvider.class);
    when(keys.keyById(any())).thenThrow(failure);
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()), EncryptionTestKit.ALGORITHM_ID, keys, true);
    when(crudStore.findStoredJob(id)).thenReturn(Optional.of(new StoredJob.Decoded(job)));
    return id;
  }

  @Test
  void getJobDetailKeepsParamsAndTraceWhenOnlyResultIsUnreadable() {
    try {
      for (RuntimeException failure :
          List.of(
              new KeyNotFoundException("removed"), new UnsupportedEnvelopeVersionException(2, 1))) {
        UUID id = jobWithFailingResult(failure);
        JobDetail detail = service.getJobDetail(id).orElseThrow();
        assertTrue(detail.summary().dataUnreadable());
        assertNull(detail.jobResult());
        assertEquals(Map.of("name", "value"), detail.params());
        assertEquals(Map.of("traceparent", "context"), detail.traceContext());
      }
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void getJobDetailPropagatesResultKeyOutage() {
    try {
      UUID id = jobWithFailingResult(new KeyProviderUnavailableException("offline"));
      var failure = assertThrows(RuntimeException.class, () -> service.getJobDetail(id));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(failure));
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void getJobDetail_unknownId_returnsEmpty() {
    when(crudStore.findStoredJob(any())).thenReturn(Optional.empty());

    Optional<JobDetail> result = service.getJobDetail(UUID.randomUUID());

    assertTrue(result.isEmpty());
  }

  // ── getQueueHealth ──────────────────────────────────────────────────────

  @Test
  void getJobDetail_callsCheckRead_withCallerPrincipal() throws JobAuthorizationException {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(principalProvider.currentPrincipal()).thenReturn(Optional.of("alice"));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    service.getJobDetail(jobId);

    verify(authPolicy).checkRead(jobId, "alice");
  }

  // ── getDependants ───────────────────────────────────────────────────────

  @Test
  void getJobDetail_checkReadThrows_returnsEmpty() throws JobAuthorizationException {
    UUID jobId = UUID.randomUUID();
    when(crudStore.findStoredJob(jobId))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(jobId))));
    when(principalProvider.currentPrincipal()).thenReturn(Optional.of("eve"));
    Mockito.doThrow(new JobAuthorizationException(jobId, "read", "eve", "denied"))
        .when(authPolicy)
        .checkRead(jobId, "eve");

    Optional<JobDetail> result = service.getJobDetail(jobId);

    var logs = service.getJobLogs(jobId, 5, 2);
    assertTrue(logs.items().isEmpty());
    assertEquals(0, logs.totalCount());
    verify(executionStore, never()).findLogsByJobId(eq(jobId), eq(6), eq(2));
    assertTrue(result.isEmpty(), "getJobDetail should return empty when checkRead denies access");
  }

  @Test
  void getJobDetail_success_includesExecutionHistoryAndDependants() {
    UUID jobId = UUID.randomUUID();
    when(crudStore.findStoredJob(jobId))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(jobId))));
    when(principalProvider.currentPrincipal()).thenReturn(Optional.empty());
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(List.of(JobMetadata.copyOf(minimalJob())));

    Optional<JobDetail> result = service.getJobDetail(jobId);

    assertTrue(result.isPresent());
    assertFalse(result.get().summary().dataUnreadable());
    assertEquals(1, result.get().dependantJobIds().size());
  }

  @Test
  void getJobDetail_withoutAuthOrPrincipalReturnsDetail() {
    DefaultJobQueryService permissive =
        new DefaultJobQueryService(
            queryStore, crudStore, analyticsStore, executionStore, recurringJobStore, null, null);
    UUID jobId = UUID.randomUUID();
    when(crudStore.findStoredJob(jobId))
        .thenReturn(Optional.of(new StoredJob.Decoded(minimalJobWithId(jobId))));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    Optional<JobDetail> result = permissive.getJobDetail(jobId);

    assertTrue(result.isPresent());
    assertEquals(jobId, result.get().summary().id());
    verify(authPolicy, never()).checkRead(any(), any());
  }

  @Test
  void getJobDetail_masksSensitiveParams_whenMaskPayloadsEnabled() {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    entity.setParams(Map.of("password", "hunter2", "host", "db"));
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    DefaultJobQueryService masking =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            executionStore,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK,
            RatchetOptions.builder().security(s -> s.maskPayloads(true)).build());

    Map<String, String> params = masking.getJobDetail(jobId).orElseThrow().params();

    assertEquals(
        "***REDACTED***",
        params.get("password"),
        "sensitive key must be redacted when masking is on");
    assertEquals("db", params.get("host"), "non-sensitive key must survive masking unchanged");
  }

  @Test
  void getJobDetail_passesJobPropertiesToContextAwarePolicy() {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    entity.setParams(Map.of("channel", "ssn-here", "host", "db"));
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    JobPropertyStore propertyStore = Mockito.mock(JobPropertyStore.class);
    when(propertyStore.getPropertiesByPrefix(jobId, ""))
        .thenReturn(Map.of("ratchet-blocks.block_name", "invoice.send"));

    // A per-block policy: "channel" is secret only on invoice.send jobs, identified through the
    // job properties carried by the masking context. Name-only matching would never redact it.
    PayloadMaskingPolicy perBlockPolicy =
        new PayloadMaskingPolicy() {
          @Override
          public boolean isSensitiveField(String fieldName) {
            return false;
          }

          @Override
          public boolean isSensitiveField(String fieldName, MaskingContext ctx) {
            return "channel".equals(fieldName)
                && "invoice.send".equals(ctx.jobProperties().get("ratchet-blocks.block_name"));
          }
        };
    PayloadMaskingPolicyHolder.set(perBlockPolicy);
    try {
      DefaultJobQueryService masking =
          new DefaultJobQueryService(
              queryStore,
              crudStore,
              analyticsStore,
              executionStore,
              recurringJobStore,
              authPolicy,
              principalProvider,
              FIXED_CLOCK,
              RatchetOptions.builder().security(s -> s.maskPayloads(true)).build(),
              propertyStore,
              null,
              null);

      Map<String, String> params = masking.getJobDetail(jobId).orElseThrow().params();

      assertEquals(
          "***REDACTED***",
          params.get("channel"),
          "context-aware policy must see the job's properties and redact per block");
      assertEquals("db", params.get("host"), "non-sensitive key must survive unchanged");
    } finally {
      PayloadMaskingPolicyHolder.set(null);
    }
  }

  @Test
  void getJobDetail_masksResultAndTraceContext_whenMaskPayloadsEnabled() {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    entity.setTraceContext(Map.of("token", "abc123", "traceparent", "00-trace-span-01"));
    entity.setJobResult("{\"password\":\"hunter2\",\"status\":\"OK\"}");
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    DefaultJobQueryService masking =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            executionStore,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK,
            RatchetOptions.builder().security(s -> s.maskPayloads(true)).build());

    JobDetail detail = masking.getJobDetail(jobId).orElseThrow();

    assertEquals(
        "***REDACTED***",
        detail.traceContext().get("token"),
        "sensitive trace-context key must be redacted when masking is on");
    assertEquals(
        "00-trace-span-01",
        detail.traceContext().get("traceparent"),
        "standard trace headers must survive masking unchanged");
    assertTrue(
        detail.jobResult().contains("***REDACTED***"),
        "sensitive field in the serialized result must be redacted");
    assertFalse(
        detail.jobResult().contains("hunter2"),
        "raw sensitive value must not survive in the masked result");
    assertTrue(detail.jobResult().contains("OK"), "non-sensitive result fields must survive");
  }

  @Test
  void getJobDetail_leavesResultAndTraceContextRaw_whenMaskPayloadsDisabled() {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    entity.setTraceContext(Map.of("token", "abc123"));
    entity.setJobResult("{\"password\":\"hunter2\"}");
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    // `service` (from setUp) is built with default options, so masking is off.
    JobDetail detail = service.getJobDetail(jobId).orElseThrow();

    assertEquals(
        "abc123", detail.traceContext().get("token"), "trace context must be raw when masking off");
    assertEquals(
        "{\"password\":\"hunter2\"}",
        detail.jobResult(),
        "result must be raw when masking off (default)");
  }

  @Test
  void getJobDetail_decryptsTruncationMetadataAndKeepsReservedStateVisible() {
    EncryptionTestKit.install(true);
    try {
      UUID jobId = UUID.randomUUID();
      String marker = "{\"_truncated\":true,\"_originalSize\":2048,\"_maxAllowed\":1024}";
      JobEntity entity = minimalJobWithId(jobId);
      entity.setJobResult(
          PayloadEncryptor.encryptJsonColumn(
              marker, true, EncryptionTarget.rowBound(ProtectedSurface.RESULT, jobId)));
      entity.setResultType(SerializedJobResult.TRUNCATED_RESULT_TYPE);
      when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
      when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
          .thenReturn(Collections.emptyList());
      when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
          .thenReturn(Collections.emptyList());

      JobDetail detail = service.getJobDetail(jobId).orElseThrow();

      assertEquals(marker, detail.jobResult());
      assertEquals(SerializedJobResult.TRUNCATED_RESULT_TYPE, detail.resultType());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void getJobDetail_leavesParamsRaw_whenMaskPayloadsDisabled() {
    UUID jobId = UUID.randomUUID();
    JobEntity entity = minimalJobWithId(jobId);
    entity.setParams(Map.of("password", "hunter2", "host", "db"));
    when(crudStore.findStoredJob(jobId)).thenReturn(Optional.of(new StoredJob.Decoded(entity)));
    when(executionStore.findExecutionsByJobId(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(crudStore.findDependantMetadata(eq(jobId), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    // `service` (from setUp) is built with default options, so masking is off.
    Map<String, String> params = service.getJobDetail(jobId).orElseThrow().params();

    assertEquals(
        "hunter2", params.get("password"), "params must be raw when masking is off (default)");
    assertEquals("db", params.get("host"));
  }

  @Test
  void masksLogContextOncePerPageAndLeavesMessagesAlone() {
    UUID jobId = UUID.randomUUID();
    var properties = Mockito.mock(JobPropertyStore.class);
    when(properties.getPropertiesByPrefix(jobId, "")).thenReturn(Map.of("private", "channel"));
    var mdc =
        Map.<String, Object>of(
            "channel", "secret", "items", List.of(Map.of("channel", "nested", "keep", "ok")));
    var first = new JobLogEntity(jobId, Instant.EPOCH, LogLevel.INFO, "secret", mdc);
    var second = new JobLogEntity(jobId, Instant.EPOCH, LogLevel.INFO, "next", mdc);
    when(executionStore.findLogsByJobId(jobId, 3, 0)).thenReturn(List.of(first, second));
    PayloadMaskingPolicyHolder.set(
        new PayloadMaskingPolicy() {
          @Override
          public boolean isSensitiveField(String name) {
            return false;
          }

          @Override
          public boolean isSensitiveField(String name, MaskingContext context) {
            return name.equals(context.jobProperties().get("private"));
          }
        });
    try {
      DefaultJobQueryService masking =
          new DefaultJobQueryService(
              queryStore,
              crudStore,
              analyticsStore,
              executionStore,
              recurringJobStore,
              authPolicy,
              principalProvider,
              FIXED_CLOCK,
              RatchetOptions.builder().security(s -> s.maskPayloads(true)).build(),
              properties,
              null,
              null);

      var items = masking.getJobLogs(jobId, 2, 0).items();
      assertEquals(2, items.size());
      assertEquals("secret", items.get(0).message());
      for (var item : items) {
        assertEquals("***REDACTED***", item.mdc().get("channel"));
        assertEquals(
            List.of(Map.of("channel", "***REDACTED***", "keep", "ok")), item.mdc().get("items"));
      }
      verify(properties).getPropertiesByPrefix(jobId, "");
      assertEquals(mdc, service.getJobLogs(jobId, 2, 0).items().get(0).mdc());
    } finally {
      PayloadMaskingPolicyHolder.set(null);
    }
  }

  @Test
  void throwingPolicyRedactsOnlyTheAffectedLogContext() {
    UUID jobId = UUID.randomUUID();
    var first =
        new JobLogEntity(jobId, Instant.EPOCH, LogLevel.INFO, "first", Map.of("bad", "secret"));
    var second =
        new JobLogEntity(jobId, Instant.EPOCH, LogLevel.INFO, "next", Map.of("keep", "ok"));
    when(executionStore.findLogsByJobId(jobId, 3, 0)).thenReturn(List.of(first, second));
    PayloadMaskingPolicyHolder.set(
        name -> {
          if (name.equals("bad")) throw new IllegalStateException();
          return false;
        });
    try {
      DefaultJobQueryService masking =
          new DefaultJobQueryService(
              queryStore,
              crudStore,
              analyticsStore,
              executionStore,
              recurringJobStore,
              authPolicy,
              principalProvider,
              FIXED_CLOCK,
              RatchetOptions.builder().security(s -> s.maskPayloads(true)).build(),
              null,
              null,
              null);
      var items = masking.getJobLogs(jobId, 2, 0).items();
      assertEquals(2, items.size());
      assertEquals("first", items.get(0).message());
      assertEquals(Map.of("ratchet.context", "***REDACTED***"), items.get(0).mdc());
      assertEquals(second.getMdc(), items.get(1).mdc());
    } finally {
      PayloadMaskingPolicyHolder.set(null);
    }
  }

  @Test
  void readsOneExtraLineForPagination() {
    UUID id = UUID.randomUUID();
    var first = new JobLogEntity(id, Instant.EPOCH, LogLevel.WARN, "first", Map.of("key", "value"));
    var second = new JobLogEntity(id, Instant.EPOCH, LogLevel.ERROR, "second");
    when(executionStore.findLogsByJobId(id, 2, 3)).thenReturn(List.of(first, second));
    var page = service.getJobLogs(id, 1, 3);
    assertTrue(page.hasMore());
    assertEquals(1, page.items().size());
    assertEquals("first", page.items().get(0).message());
    assertEquals("value", page.items().get(0).mdc().get("key"));
    assertThrows(IllegalArgumentException.class, () -> service.getJobLogs(id, 1001, 0));
    assertThrows(IllegalArgumentException.class, () -> service.getJobLogs(id, 1, -1));
  }

  @Test
  void missingLogStoreReturnsEmptyPage() {
    var coreOnly =
        new DefaultJobQueryService(
            queryStore,
            crudStore,
            analyticsStore,
            null,
            recurringJobStore,
            authPolicy,
            principalProvider,
            FIXED_CLOCK);
    UUID id = UUID.randomUUID();
    assertEquals(coreOnly.getExecutionHistory(id, 2, 3), coreOnly.getJobLogs(id, 2, 3));
  }

  @Test
  void getExecutionHistory_returnsPaginatedPage() {
    UUID jobId = UUID.randomUUID();
    UUID executionId = UUID.randomUUID();
    Instant startedAt = Instant.parse("2026-05-07T12:00:00Z");
    Instant endedAt = Instant.parse("2026-05-07T12:00:42Z");
    JobExecutionEntity execution = new JobExecutionEntity();
    execution.setId(executionId);
    execution.setJobId(jobId);
    execution.setAttempt(2);
    execution.setNodeId("node-1");
    execution.setStartedAt(startedAt);
    execution.setEndedAt(endedAt);
    execution.setDurationMs(42_000L);
    execution.setStatus(JobExecutionEntity.ExecutionStatus.SUCCEEDED);

    when(executionStore.findExecutionsByJobId(jobId, 2, 4)).thenReturn(List.of(execution));
    when(executionStore.countExecutionAttempts(jobId)).thenReturn(6);

    JobPage<ExecutionHistorySummary> history = service.getExecutionHistory(jobId, 2, 4);

    assertEquals(1, history.items().size());
    assertEquals(6L, history.totalCount());
    assertTrue(history.hasMore());
    ExecutionHistorySummary summary = history.items().get(0);
    assertEquals(executionId, summary.id());
    assertEquals(jobId, summary.jobId());
    assertEquals(2, summary.attempt());
    assertEquals("node-1", summary.nodeId());
    assertEquals(startedAt, summary.startedAt());
    assertEquals(endedAt, summary.endedAt());
    assertEquals(42_000L, summary.durationMs());
    assertTrue(summary.succeeded());
    assertNull(summary.errorMessage());
    assertNull(summary.errorClass());
    verify(executionStore).findExecutionsByJobId(jobId, 2, 4);
  }

  @Test
  void getQueueHealth_aggregatesAllCountMethods() {
    Instant oldestPending = Instant.parse("2026-05-07T10:15:30Z");
    when(analyticsStore.countJobsByStatuses())
        .thenReturn(
            Map.of(
                JobStatus.PENDING, 5L,
                JobStatus.RUNNING, 4L,
                JobStatus.FAILED, 3L,
                JobStatus.SUCCEEDED, 2L,
                JobStatus.CANCELED, 1L,
                JobStatus.PAUSED, 6L,
                JobStatus.WAITING, 9L));
    when(analyticsStore.countStuckJobs(any())).thenReturn(1L);
    when(analyticsStore.countReadyJobs(any())).thenReturn(3L);
    when(analyticsStore.getRetryRateStats(any())).thenReturn(0.1);
    when(analyticsStore.getAverageProcessingTime(any())).thenReturn(250.0);
    when(analyticsStore.getQueueWaitTimePercentile(eq(0.95), any())).thenReturn(500L);
    when(analyticsStore.getOldestPendingJobTime()).thenReturn(Optional.of(oldestPending));
    when(analyticsStore.countPendingJobsByTypes())
        .thenReturn(Map.of(JobExecutionType.SINGLE, 2L, JobExecutionType.BATCH_CHILD, 3L));
    when(analyticsStore.countPendingJobsByPriorities())
        .thenReturn(Map.of(JobPriority.HIGH, 7L, JobPriority.CRITICAL, 8L));

    QueueHealthSnapshot snapshot = service.getQueueHealth();

    assertEquals(5L, snapshot.pendingCount());
    assertEquals(4L, snapshot.runningCount());
    assertEquals(3L, snapshot.failedCount());
    assertEquals(2L, snapshot.succeededCount());
    assertEquals(1L, snapshot.canceledCount());
    assertEquals(6L, snapshot.pausedCount());
    assertEquals(9L, snapshot.waitingCount());
    assertEquals(1L, snapshot.stuckCount());
    assertEquals(3L, snapshot.readyCount());
    assertEquals(0.1, snapshot.retryRate());
    assertEquals(250.0, snapshot.avgProcessingTimeMs());
    assertEquals(500L, snapshot.p95QueueWaitMs());
    assertEquals(oldestPending, snapshot.oldestPendingJobTime());
    assertEquals(Map.of(JobType.SINGLE, 2L, JobType.BATCH, 3L), snapshot.pendingByType());
    assertEquals(
        Map.of(JobPriority.HIGH, 7L, JobPriority.CRITICAL, 8L), snapshot.pendingByPriority());
    verify(analyticsStore).countJobsByStatuses();
    verify(analyticsStore, never()).countJobsByStatus(any());
    verify(analyticsStore, never()).countPendingJobsByType(any());
    verify(analyticsStore, never()).countPendingJobsByPriority(any());
  }

  @Test
  void getQueueHealth_usesInjectedClockForTimeWindows() {
    when(analyticsStore.countJobsByStatuses()).thenReturn(Map.of());
    when(analyticsStore.countPendingJobsByTypes()).thenReturn(Map.of());
    when(analyticsStore.countPendingJobsByPriorities()).thenReturn(Map.of());
    when(analyticsStore.countStuckJobs(any())).thenReturn(0L);
    when(analyticsStore.countReadyJobs(any())).thenReturn(0L);
    when(analyticsStore.getRetryRateStats(any())).thenReturn(0.0);
    when(analyticsStore.getAverageProcessingTime(any())).thenReturn(0.0);
    when(analyticsStore.getOldestPendingJobTime()).thenReturn(Optional.empty());

    service.getQueueHealth();

    verify(analyticsStore).countStuckJobs(FIXED_NOW.minusSeconds(300));
    verify(analyticsStore).countReadyJobs(FIXED_NOW);
    verify(analyticsStore).getRetryRateStats(FIXED_NOW.minusSeconds(3600));
    verify(analyticsStore).getAverageProcessingTime(FIXED_NOW.minusSeconds(3600));
    verify(analyticsStore).getQueueWaitTimePercentile(0.95, FIXED_NOW.minusSeconds(3600));
  }

  @Test
  void getQueueHealth_oldestPendingTimeCoversOnlyDueJobs() {
    when(analyticsStore.countReadyJobs(FIXED_NOW)).thenReturn(0L, 1L);
    when(analyticsStore.getOldestPendingJobTime())
        .thenReturn(Optional.of(FIXED_NOW.plusMillis(1)), Optional.of(FIXED_NOW));

    assertNull(service.getQueueHealth().oldestPendingJobTime(), "not due yet");
    assertEquals(FIXED_NOW, service.getQueueHealth().oldestPendingJobTime(), "due now");
  }

  // ── helpers ─────────────────────────────────────────────────────────────

  @Test
  void getDependants_returnsPaginatedPage() {
    UUID parentId = UUID.randomUUID();
    JobEntity child = minimalJob();
    when(queryStore.searchStoredJobs(
            argThat(filter -> parentId.equals(filter.parentJobId())), eq(2), eq(3)))
        .thenReturn(List.of(new StoredJob.Decoded(child)));
    when(queryStore.countJobs(any())).thenReturn(4L);

    JobPage<JobSummary> result = service.getDependants(parentId, 2, 3);

    assertEquals(1, result.items().size());
    assertEquals(child.getId(), result.items().get(0).id());
    assertEquals(4L, result.totalCount());
    assertFalse(result.hasMore());
  }

  @Test
  void getBatchChildren_returnsPaginatedPage() {
    UUID parentId = UUID.randomUUID();
    JobEntity child = minimalJob();
    when(queryStore.searchStoredJobs(
            argThat(
                filter -> parentId.equals(filter.parentJobId()) && hasType(filter, JobType.BATCH)),
            eq(2),
            eq(4)))
        .thenReturn(List.of(new StoredJob.Decoded(child)));
    when(queryStore.countJobs(any())).thenReturn(5L);

    JobPage<JobSummary> page = service.getBatchChildren(parentId, 2, 4);

    assertEquals(1, page.items().size());
    assertEquals(child.getId(), page.items().get(0).id());
    assertEquals(5L, page.totalCount());
    assertFalse(page.hasMore());
  }

  @Test
  void recurringListsKeepUnreadableMastersAndUseThemForTheCursor() {
    var readable = recurringDefinition("0 * * * * ?");
    var unreadable =
        new RecurringJobMetadata(
            UUID.randomUUID(),
            "broken",
            true,
            JobPriority.HIGH.persistedCode(),
            5,
            "worker",
            FIXED_NOW,
            FIXED_NOW.plusSeconds(60),
            "alice");
    when(recurringJobStore.searchStoredRecurring(any(), eq(2), eq(0)))
        .thenReturn(
            List.of(
                new StoredRecurringJob.Decoded(readable),
                new StoredRecurringJob.Undecodable(unreadable, new IllegalArgumentException())));
    when(recurringJobStore.countRecurring(any())).thenReturn(3L);

    for (var page :
        List.of(
            service.getRecurringMasters(2, 0),
            service.findJobs(JobFilter.builder().types(JobType.RECURRING).build(), 2, 0))) {
      assertEquals(2, page.items().size());
      assertEquals(3L, page.totalCount());
      assertTrue(page.hasMore());
      var first = page.items().get(0);
      assertFalse(first.dataUnreadable());
      assertEquals(readable.id(), first.id());
      assertEquals(readable.payload().target(), first.targetClass());
      assertEquals(readable.payload().method(), first.methodName());
      var last = page.items().get(1);
      assertTrue(last.dataUnreadable());
      assertEquals(unreadable.id(), last.id());
      assertEquals(JobType.RECURRING, last.type());
      assertEquals(JobStatus.PAUSED, last.status());
      assertEquals(JobPriority.HIGH, last.priority());
      assertEquals("broken", last.businessKey());
      assertEquals(5, last.maxRetries());
      assertEquals("worker", last.resourceName());
      assertEquals(FIXED_NOW, last.createdAt());
      assertEquals(FIXED_NOW, last.updatedAt());
      assertEquals(unreadable.nextFire(), last.scheduledTime());
      assertEquals("alice", last.callerPrincipal());
      assertNull(last.targetClass());
      assertNull(last.methodName());
      assertEquals(List.of(), last.tags());
      var cursor = JobQueryCursor.decode(page.nextCursor());
      assertEquals(unreadable.id(), cursor.jobId());
      assertEquals(FIXED_NOW.toString(), cursor.sortValue());
    }
    verify(queryStore, never()).searchStoredJobs(any(), anyInt(), anyInt());
  }

  @Test
  void recurringQueryPreservesTenantPropertiesAndProbePagination() {
    JobFilter scoped =
        JobFilter.builder()
            .types(JobType.RECURRING)
            .tags("tenant-a")
            .propertyEquals("tenant", "a")
            .statuses(JobStatus.PAUSED)
            .skipCount(true)
            .build();
    when(authPolicy.filterForPrincipal(any(), any())).thenReturn(scoped);
    when(recurringJobStore.searchStoredRecurring(eq(scoped), eq(3), eq(0)))
        .thenReturn(
            List.of(
                new StoredRecurringJob.Decoded(recurringDefinition("0 * * * * ?")),
                new StoredRecurringJob.Decoded(recurringDefinition("0 * * * * ?")),
                new StoredRecurringJob.Decoded(recurringDefinition("0 * * * * ?"))));
    JobPage<JobSummary> page =
        service.findJobs(JobFilter.builder().types(JobType.RECURRING).build(), 2, 0);
    assertEquals(2, page.items().size());
    assertEquals(-1L, page.totalCount());
    assertTrue(page.hasMore());
    Assertions.assertNotNull(page.nextCursor());
    verify(recurringJobStore, never()).countRecurring(any());
    verify(recurringJobStore, never()).listAll();
  }

  private static RecurringJobDefinition recurringDefinition(String cron) {
    return new RecurringJobDefinition(
        UUID.randomUUID(),
        cron,
        "UTC",
        Instant.parse("2026-05-20T12:00:00Z"),
        false,
        null,
        JobPriority.NORMAL.persistedCode(),
        0,
        BackoffPolicy.NONE,
        0,
        0,
        new JobPayload("com.example.Recurring", "tick", "()V", true, List.of(), null),
        null,
        null,
        null,
        null,
        null,
        Instant.parse("2026-05-19T00:00:00Z"),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static RecurringJobDefinition recurringDefWithPrincipal(UUID id, String principal) {
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        Instant.parse("2026-05-20T12:00:00Z"),
        false,
        null,
        JobPriority.NORMAL.persistedCode(),
        0,
        BackoffPolicy.NONE,
        0,
        0,
        new JobPayload("com.example.Recurring", "tick", "()V", true, List.of(), null),
        null,
        null,
        null,
        null,
        null,
        Instant.parse("2026-05-19T00:00:00Z"),
        principal,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static RecurringJobDefinition recurringDefWithBusinessKey(UUID id, String businessKey) {
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        Instant.parse("2026-05-20T12:00:00Z"),
        false,
        null,
        JobPriority.NORMAL.persistedCode(),
        0,
        BackoffPolicy.NONE,
        0,
        0,
        new JobPayload("com.example.Recurring", "tick", "()V", true, List.of(), null),
        null,
        null,
        businessKey,
        null,
        null,
        Instant.parse("2026-05-19T00:00:00Z"),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }
}
