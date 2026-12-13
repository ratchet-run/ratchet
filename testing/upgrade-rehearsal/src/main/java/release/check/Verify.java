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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import run.ratchet.api.ExecutionHistorySummary;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Recurring;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.internal.DefaultDrainController;

@SpringBootApplication
public class Verify {
  @Bean
  DrainController drainController() {
    var drain = new DefaultDrainController();
    drain.setDraining(true);
    return drain;
  }

  @Bean
  Tasks tasks() {
    return new Tasks();
  }

  public static class Tasks {
    public synchronized void record(String label) throws IOException {
      append(Path.of(System.getenv("ATTEMPTS")), label);
      Path effects = Path.of(System.getenv("EFFECTS"));
      // The isolated rehearsal has one worker and one singleton sink.
      if (!Files.exists(effects) || !Files.readAllLines(effects).contains(label)) {
        append(effects, label);
      }
    }

    private static void append(Path journal, String label) throws IOException {
      Files.writeString(
          journal, label + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    @Recurring(id = "rehearsal-recurring", cron = "0 0 0 1 1 ?")
    public void annual() throws IOException {
      record("unexpected annual fire");
    }
  }

  public static void main(String[] args) throws Exception {
    String phase = args[0];
    Path inventory = Path.of(System.getenv("IDS"));
    try (var context =
        SpringApplication.run(Verify.class, Arrays.copyOfRange(args, 1, args.length))) {
      var jobs = context.getBean(JobSchedulerService.class);
      var query = context.getBean(JobQueryService.class);
      var drain = context.getBean(DrainController.class);
      require(drain.isDraining(), "worker must start drained");
      System.out.println(
          "Runtime "
              + JobSchedulerService.class.getProtectionDomain().getCodeSource().getLocation());
      var ids = new Properties();
      if (phase.equals("seed")) {
        ids = seed(jobs, query, drain, context.getBean(Tasks.class));
        try (var output = Files.newOutputStream(inventory, StandardOpenOption.CREATE_NEW)) {
          ids.store(output, "Previous-release rehearsal inventory");
        }
      } else {
        try (var input = Files.newInputStream(inventory)) {
          ids.load(input);
        }
      }
      verifyInventory(query, ids);
      if (!phase.equals("seed")) {
        resume(query, drain, ids, phase.equals("reconcile"));
      }
      System.out.println("VERIFIED " + phase);
    }
  }

  private static Properties seed(
      JobSchedulerService jobs, JobQueryService query, DrainController drain, Tasks tasks)
      throws Exception {
    var retained =
        jobs.enqueue(() -> tasks.record("retained")).withBusinessKey("retained").submit();
    drain.setDraining(false);
    awaitSuccess(query, retained.id());
    drain.setDraining(true);
    var pending = jobs.enqueue(() -> tasks.record("pending")).withBusinessKey("pending").submit();
    var root =
        jobs.enqueue(() -> tasks.record("root"))
            .withBusinessKey("flow")
            .branch(WorkflowCondition.success(), () -> tasks.record("branch"), "on success")
            .submit();
    var children = query.getJobDetail(root.id()).orElseThrow().dependantJobIds();
    require(children.size() == 1, "one dependent branch");
    var masters = query.getRecurringMasters().items();
    require(masters.size() == 1, "one recurring master");
    var ids = new Properties();
    ids.setProperty("retained", retained.id().toString());
    ids.setProperty("pending", pending.id().toString());
    ids.setProperty("root", root.id().toString());
    ids.setProperty("branch", children.get(0).toString());
    ids.setProperty("master", masters.get(0).id().toString());
    checkJournal("ATTEMPTS", List.of("retained"));
    checkJournal("EFFECTS", List.of("retained"));
    return ids;
  }

  private static void verifyInventory(JobQueryService query, Properties ids) {
    var retained = query.getExecutionHistory(id(ids, "retained"));
    require(retained.size() == 1 && retained.get(0).succeeded(), "one retained success");
    for (String key : List.of("pending", "root")) {
      require(
          query.getJobDetail(id(ids, key)).orElseThrow().summary().status() == JobStatus.PENDING,
          key + " pending");
    }
    for (String key : List.of("pending", "root", "branch")) {
      require(query.getExecutionHistory(id(ids, key)).isEmpty(), key + " has no executions yet");
    }
    require(
        query
            .getJobDetail(id(ids, "root"))
            .orElseThrow()
            .dependantJobIds()
            .equals(List.of(id(ids, "branch"))),
        "original workflow relationship");
    var masters = query.getRecurringMasters().items();
    require(
        masters.size() == 1 && masters.get(0).id().equals(id(ids, "master")),
        "original recurring master");
    System.out.println(
        "Verified retained history, two pending roots, dependent branch, and recurring master");
  }

  private static void resume(
      JobQueryService query, DrainController drain, Properties ids, boolean reconcile)
      throws Exception {
    var expected = List.of("pending", "root", "branch");
    Path effects = Path.of(System.getenv("EFFECTS"));
    byte[] completedEffects = null;
    if (reconcile) {
      checkJournal("EFFECTS", expected);
      completedEffects = Files.readAllBytes(effects);
    }
    drain.setDraining(false);
    for (String key : List.of("pending", "root", "branch")) {
      awaitSuccess(query, id(ids, key));
    }
    // Observe additional polls after the last completion to catch immediate duplicate dispatch.
    Thread.sleep(1200);
    for (String key : List.of("retained", "pending", "root", "branch")) {
      var history = query.getExecutionHistory(id(ids, key));
      require(history.size() == 1 && history.get(0).succeeded(), key + " succeeded exactly once");
    }
    var attempts = checkJournal("ATTEMPTS", expected);
    require(attempts.indexOf("root") < attempts.indexOf("branch"), "branch ran after root");
    checkJournal("EFFECTS", expected);
    if (reconcile) {
      require(
          Arrays.equals(completedEffects, Files.readAllBytes(effects)),
          "upgrade effects changed on rollback");
      System.out.println("Verified three replay attempts against unchanged external effects");
    }
    System.out.println(
        "Verified three resumed jobs once each, in workflow order, without replaying retained"
            + " work");
  }

  private static List<String> checkJournal(String name, List<String> expected) throws IOException {
    var effects = Files.readAllLines(Path.of(System.getenv(name)));
    require(
        effects.size() == expected.size() && effects.containsAll(expected),
        name + " journal: " + effects);
    return effects;
  }

  private static UUID id(Properties ids, String key) {
    return UUID.fromString(ids.getProperty(key));
  }

  private static void awaitSuccess(JobQueryService query, UUID id) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    while (query.getExecutionHistory(id).stream().noneMatch(ExecutionHistorySummary::succeeded)) {
      require(System.nanoTime() < deadline, "timed out waiting for " + id);
      Thread.sleep(100);
    }
  }

  private static void require(boolean condition, String description) {
    if (!condition) throw new AssertionError(description);
  }
}
