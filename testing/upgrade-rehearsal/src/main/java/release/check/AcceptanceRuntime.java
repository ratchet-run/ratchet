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
package release.check;

import static release.check.AdditionalFixture.GPU_NODE;
import static release.check.AdditionalFixture.RAW_NODE;
import static release.check.AdditionalFixture.RAW_SIGNAL;
import static release.check.AdditionalFixture.id;
import static release.check.AdditionalFixture.inventory;
import static release.check.KeyFixture.check;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import run.ratchet.api.ExecutionHistorySummary;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.internal.DefaultDrainController;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.NodeTagAffinityProvider;
import run.ratchet.spi.PrincipalSource;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.RecurringJobStore;

@SpringBootConfiguration
@EnableAutoConfiguration
public class AcceptanceRuntime {
  private static final ThreadLocal<String> CALLER = new ThreadLocal<>();

  @Bean
  PrincipalSource principalSource() {
    return () -> Optional.ofNullable(CALLER.get());
  }

  @Bean
  FixtureIdentity identity(Environment env, ObjectProvider<JobStore> stores) {
    return new FixtureIdentity(
        env.getRequiredProperty("rehearsal.phase").equals("accept-seed") ? RAW_NODE : GPU_NODE,
        stores);
  }

  record FixtureIdentity(String id, ObjectProvider<JobStore> stores)
      implements NodeIdentityProvider, ApplicationRunner {
    public String getNodeId() {
      return id;
    }

    public void run(ApplicationArguments args) {
      // 0.5.0 starts automatic heartbeats only for its default provider. This custom provider
      // registers itself using the published store after Spring has initialized the schema.
      if (RAW_NODE.equals(id)) stores.getObject().upsertHeartbeat(id, Instant.now());
    }
  }

  @Bean
  RatchetOptions options() {
    return RatchetOptions.builder()
        .node(node -> node.requireTags("GPU").heartbeatIntervalSeconds(1))
        .polling(poll -> poll.minDelayMs(100).maxDelayMs(500))
        .recurring(recurring -> recurring.pollMs(200).maxPollMs(500))
        .schema(schema -> schema.autoMigrate(true))
        .build();
  }

  @Bean
  DrainController drain() {
    var drain = new DefaultDrainController();
    drain.setDraining(true);
    return drain;
  }

  @Bean
  Tasks tasks(JobStore store) {
    return new Tasks(store);
  }

  public static class Tasks {
    private final JobStore store;
    private final AtomicReference<UUID> occurrenceId = new AtomicReference<>();

    Tasks(JobStore store) {
      this.store = store;
    }

    public void oneoff() throws Exception {
      check(JobContext.current().jobId().equals(id("oneoff")), "original one-off executed");
    }

    public void occurrence() throws Exception {
      UUID child = JobContext.current().jobId();
      var job = store.findById(child).orElseThrow();
      check(
          id("master").equals(job.getRecurringMasterId()), "occurrence belongs to original master");
      check(occurrenceId.compareAndSet(null, child), "only one recurring occurrence expected");
    }

    public void excluded() {
      throw new IllegalStateException("GPU worker claimed an untagged job");
    }
  }

  public static void main(String[] args) throws Exception {
    String phase = args[0];
    boolean principals = args[1].equals("mysql") || args[1].equals("sqlserver");
    try (var context =
        SpringApplication.run(AcceptanceRuntime.class, Arrays.copyOfRange(args, 2, args.length))) {
      var scheduler = context.getBean(JobSchedulerService.class);
      var query = context.getBean(JobQueryService.class);
      var tasks = context.getBean(Tasks.class);
      var drain = context.getBean(DrainController.class);
      check(drain.isDraining(), "worker initially drained");
      if (phase.equals("accept-seed")) {
        var ids = new Properties();
        ids.setProperty(
            "signal",
            scheduler
                .enqueue(tasks::excluded)
                .awaitSignal(RAW_SIGNAL, Duration.ofDays(30))
                .submit()
                .id()
                .toString());
        ids.setProperty(
            "oneoff", scheduler.enqueue(tasks::oneoff).withTags("GPU").submit().id().toString());
        ids.setProperty(
            "master",
            scheduler
                .scheduleRecurringUtc("0 0 0 1 1 ?", tasks::occurrence)
                .withTags(List.of("GPU"))
                .submit()
                .id()
                .toString());
        if (principals) {
          for (String principal : List.of("alice", "Alice")) {
            CALLER.set(principal);
            try {
              ids.setProperty(
                  principal, scheduler.enqueue(tasks::excluded).submit().id().toString());
            } finally {
              CALLER.remove();
            }
          }
        }
        var node = context.getBean(NodeIdentityProvider.class).getNodeId();
        var store = context.getBean(JobStore.class);
        check(
            RAW_NODE.equals(store.findNodeById(node).orElseThrow().getId()),
            "original provider heartbeat persisted");
        try (var out = Files.newOutputStream(inventory(), StandardOpenOption.CREATE_NEW)) {
          ids.store(out, "published 0.5.0 acceptance jobs");
        }
        check(
            query.getJobDetail(id("signal")).orElseThrow().summary().status() == JobStatus.WAITING,
            "original signal job is waiting");
      } else {
        var affinity = context.getBean(NodeTagAffinityProvider.class).tagFilter();
        check(
            affinity.requireTags().size() == 1
                && affinity.requireTags().get(0).equalsIgnoreCase("GPU")
                && affinity.excludeTags().isEmpty(),
            "worker requires GPU");
        if (principals) {
          for (String principal : List.of("alice", "Alice")) {
            var result =
                query.findJobs(JobFilter.builder().callerPrincipal(principal).build(), 100, 0);
            check(
                result.items().size() == 1 && result.items().get(0).id().equals(id(principal)),
                principal + " query returns only its original submission");
          }
          check(!id("alice").equals(id("Alice")), "principal fixtures distinct");
        }
        var master = id("master");
        check(
            query.getRecurringMasters().items().stream().anyMatch(row -> row.id().equals(master)),
            "original recurring master exists");
        var store = context.getBean(JobStore.class);
        store
            .capability(RecurringJobStore.class)
            .orElseThrow()
            .advanceNextFire(master, Instant.now().minusSeconds(1));
        drain.setDraining(false);
        var until = Instant.now().plusSeconds(120);
        UUID oneoff = id("oneoff");
        while (tasks.occurrenceId.get() == null
            || !successful(query, oneoff)
            || !successful(query, tasks.occurrenceId.get())) {
          if (Instant.now().isAfter(until))
            throw new IllegalStateException(
                "Timed out waiting for original GPU one-off and recurring occurrence");
          Thread.sleep(100);
        }
        drain.setDraining(true);
        if (principals) {
          for (String principal : List.of("alice", "Alice")) {
            var sentinel = id(principal);
            check(
                query.getJobDetail(sentinel).orElseThrow().summary().status() == JobStatus.PENDING
                    && query.getExecutionHistory(sentinel).isEmpty(),
                "GPU worker left untagged " + principal + " submission pending");
          }
        }
        UUID child = tasks.occurrenceId.get();
        Files.writeString(
            Path.of(System.getenv("ACCEPT_CHILD")),
            child.toString(),
            StandardOpenOption.CREATE_NEW);
        check(
            query.getJobDetail(id("signal")).orElseThrow().summary().status() == JobStatus.WAITING,
            "signal job remains waiting after upgrade");
        System.out.println(
            "Verified GPU node executed original one-off "
                + oneoff
                + " and child "
                + child
                + " of original master "
                + master);
      }
      System.out.println("VERIFIED " + phase + " " + args[1]);
    }
  }

  static boolean successful(JobQueryService query, UUID job) {
    var status = query.getJobDetail(job).orElseThrow().summary().status();
    if (!status.isTerminal()) return false;
    check(
        status == JobStatus.SUCCEEDED,
        "expected successful terminal status for " + job + ", found " + status);
    return successfulHistory(job, query.getExecutionHistory(job));
  }

  static boolean successfulHistory(UUID job, List<ExecutionHistorySummary> history) {
    // The terminal commit can precede both publication and completion of the execution row.
    if (history.isEmpty()) return false;
    check(history.size() == 1, "one terminal history for " + job);
    var attempt = history.get(0);
    check(GPU_NODE.equals(attempt.nodeId()), "execution must belong to the GPU node for " + job);
    if (attempt.endedAt() == null) return false;
    check(attempt.succeeded(), "execution must have succeeded for " + job);
    return true;
  }
}
