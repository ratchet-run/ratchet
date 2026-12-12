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
package run.ratchet.testsuite.lifecycle;

import jakarta.enterprise.concurrent.ManagedExecutorService;
import jakarta.enterprise.concurrent.ManagedTask;
import jakarta.enterprise.concurrent.ManagedTaskListener;
import jakarta.enterprise.context.Dependent;
import jakarta.inject.Inject;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.transaction.TransactionSynchronizationRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Future;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import javax.sql.DataSource;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobContext;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.testsuite.app.TestJobService;

/** Server-side helpers for the managed undeploy observation WAR. */
public final class WorkerManagedUndeployFixture {
  private WorkerManagedUndeployFixture() {}

  @WebServlet("/submit")
  public static class Submit extends HttpServlet {
    @Inject private TestJobService jobs;

    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
        throws IOException {
      var batch = jobs.enqueueBatch("managed-undeploy");
      String observation = Fixture.directory().getFileName().toString();
      if ("followup".equals(request.getParameter("hold"))) {
        batch
            .forEach(List.of(observation), Work::completeBeforeFollowup)
            .onProgress(Work::holdProgress);
      } else {
        batch.forEach(List.of(observation), Work::run);
      }
      var parent = batch.submit();
      response.getWriter().write(parent.id().toString());
    }
  }

  @Dependent
  public static class ShutdownMarker implements SchedulerLifecycleHook {
    @Override
    public void beforeStop() {
      Fixture.write("shutdown", Long.toString(System.nanoTime()));
    }
  }

  public static class Work {
    public static void run(String item) {
      Path directory = Fixture.rootDirectory().resolve(item);
      // A released child can be picked up by the next deployment. Its observation has ended.
      if (Files.exists(directory.resolve("release"))) return;
      observeBody(directory);
      try {
        ObservedTask.current.get().released(Fixture.awaitRelease(directory));
        Fixture.write(directory, "body-returned", JobContext.current().jobId().toString());
      } catch (IOException e) {
        throw new IllegalStateException("Could not coordinate the fixture worker", e);
      }
    }

    public static void completeBeforeFollowup(String item) {
      observeBody(Fixture.rootDirectory().resolve(item));
    }

    public static void holdProgress(BatchContext progress) {
      ObservedTask task = ObservedTask.current.get();
      Path directory = task.directory;
      try {
        var transactions =
            (TransactionSynchronizationRegistry)
                InitialContext.doLookup("java:comp/TransactionSynchronizationRegistry");
        var datasource = (DataSource) InitialContext.doLookup("java:jboss/datasources/RatchetDS");
        long mysqlConnection;
        try (var connection = datasource.getConnection();
            var statement = connection.createStatement();
            var row =
                statement.executeQuery("SELECT CONNECTION_ID() FROM scheduler_batch LIMIT 1")) {
          if (!row.next()) throw new IllegalStateException("The accepted batch has no row");
          mysqlConnection = row.getLong(1);
        }
        Fixture.write(
            directory,
            "followup-transaction",
            transactions.getTransactionStatus()
                + ","
                + (transactions.getTransactionKey() != null)
                + ","
                + mysqlConnection);
        Fixture.write(directory, "followup-entered", progress.batchId().toString());
        task.released(Fixture.awaitRelease(directory));
        Fixture.write(directory, "followup-returned", progress.batchId().toString());
      } catch (NamingException | SQLException | IOException e) {
        throw new IllegalStateException("Could not coordinate the fixture progress hook", e);
      }
    }

    private static void observeBody(Path directory) {
      UUID id = JobContext.current().jobId();
      try {
        ObservedTask.current
            .get()
            .entered(
                id,
                InitialContext.doLookup("java:comp/TransactionSynchronizationRegistry"),
                directory);
        Fixture.write(directory, "entered", id.toString());
      } catch (NamingException e) {
        throw new IllegalStateException(
            "Could not capture the fixture worker's transaction probe", e);
      }
    }
  }

  static final class Fixture {
    private static Path rootDirectory() {
      try (var input = Fixture.class.getResourceAsStream("/undeploy-observation-directory")) {
        if (input == null) throw new IllegalStateException("Missing observation directory");
        return Path.of(new String(input.readAllBytes(), StandardCharsets.UTF_8));
      } catch (IOException e) {
        throw new IllegalStateException("Could not load the observation directory", e);
      }
    }

    private static Path directory() {
      Path root = rootDirectory();
      try {
        return root.resolve(Files.readString(root.resolve("active")));
      } catch (IOException e) {
        throw new IllegalStateException("Could not load the active observation", e);
      }
    }

    static void write(String file, String body) {
      write(directory(), file, body);
    }

    static void write(Path directory, String file, String body) {
      try {
        Path temporary = Files.createTempFile(directory, "receipt-", ".tmp");
        Files.writeString(temporary, body);
        Files.move(temporary, directory.resolve(file), StandardCopyOption.ATOMIC_MOVE);
      } catch (IOException e) {
        throw new IllegalStateException("Could not write observation " + file, e);
      }
    }

    static long awaitRelease(Path directory) throws IOException {
      long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
      boolean interrupted = false;
      while (!Files.exists(directory.resolve("release"))) {
        if (System.nanoTime() >= deadline) {
          throw new IllegalStateException("Timed out waiting for the client release");
        }
        try {
          Thread.sleep(10);
        } catch (InterruptedException shutdown) {
          // This test body deliberately finishes only when the client releases it.
          if (!interrupted)
            write(directory, "shutdown-interrupt", Long.toString(System.nanoTime()));
          interrupted = true;
        }
      }
      if (!Files.exists(directory.resolve("within-grace"))
          && !Files.exists(directory.resolve("undeploy-returned"))) {
        throw new IllegalStateException("Client never observed a completed undeploy");
      }
      return System.nanoTime() - Long.parseLong(Files.readString(directory.resolve("shutdown")));
    }

    static void await(Path directory, String file, Duration timeout) throws InterruptedException {
      long deadline = System.nanoTime() + timeout.toNanos();
      while (!Files.exists(directory.resolve(file))) {
        if (System.nanoTime() >= deadline) {
          throw new IllegalStateException("Timed out waiting for " + file);
        }
        Thread.sleep(10);
      }
    }
  }

  /** Registers only at the raw managed executor and retains the identity of this worker body. */
  public static final class ObservedTask implements Runnable, ManagedTask, ManagedTaskListener {
    static final ThreadLocal<ObservedTask> current = new ThreadLocal<>();

    private final Runnable task;
    private volatile UUID jobId;
    private Thread worker;
    private Path directory;
    private TransactionSynchronizationRegistry registry;
    private volatile long releaseAfterShutdownNanos = -1;

    public ObservedTask(Runnable task) {
      this.task = task;
    }

    void entered(UUID id, TransactionSynchronizationRegistry transactions, Path receiptDirectory) {
      directory = receiptDirectory;
      worker = Thread.currentThread();
      registry = transactions;
      jobId = id;
    }

    void released(long elapsedNanos) {
      releaseAfterShutdownNanos = elapsedNanos;
    }

    @Override
    public void run() {
      current.set(this);
      try {
        task.run();
      } finally {
        current.remove();
      }
    }

    @Override
    public void taskDone(
        Future<?> future, ManagedExecutorService executor, Object task, Throwable failure) {
      UUID observedJob = jobId;
      if (observedJob == null) return;
      var callbackThread = Thread.currentThread();
      String transactionStatus = "unavailable";
      String transactionKeyPresent = "unavailable";
      String transactionError = "none";
      try {
        transactionStatus = Integer.toString(registry.getTransactionStatus());
        transactionKeyPresent = Boolean.toString(registry.getTransactionKey() != null);
      } catch (RuntimeException | LinkageError error) {
        transactionError = error.getClass().getName();
      }
      Fixture.write(
          directory,
          "callback-" + UUID.randomUUID(),
          String.join(
                  "\n",
                  "jobId=" + observedJob,
                  "workerThread=" + worker.getId(),
                  "callbackThread=" + callbackThread.getId(),
                  "sameWorker=" + (worker == callbackThread),
                  "taskIdentity=" + System.identityHashCode(this),
                  "futureIdentity=" + System.identityHashCode(future),
                  "futureType=" + future.getClass().getName(),
                  "callbackTaskIdentity=" + System.identityHashCode(task),
                  "callbackNanos=" + System.nanoTime(),
                  "failureType=" + (failure == null ? "none" : failure.getClass().getName()),
                  "futureCanceled=" + future.isCancelled(),
                  "transactionStatus=" + transactionStatus,
                  "transactionKeyPresent=" + transactionKeyPresent,
                  "transactionError=" + transactionError,
                  "releaseAfterShutdownNanos=" + releaseAfterShutdownNanos)
              + failureEvidence(failure));
    }

    private static String failureEvidence(Throwable failure) {
      var evidence = new StringBuilder();
      Throwable cause = failure;
      for (int depth = 0; cause != null && depth < 4; depth++, cause = cause.getCause()) {
        String prefix = "failureCause." + depth;
        appendEvidence(evidence, prefix + ".type", cause.getClass().getName());
        appendEvidence(evidence, prefix + ".message", cause.getMessage());
        StackTraceElement[] stack = cause.getStackTrace();
        for (int frame = 0; frame < Math.min(stack.length, 16); frame++) {
          appendEvidence(evidence, prefix + ".frame." + frame, stack[frame].toString());
        }
      }
      return evidence.toString();
    }

    private static void appendEvidence(StringBuilder receipt, String key, String value) {
      if (value == null) return;
      String bounded = value.substring(0, Math.min(value.length(), 384));
      receipt
          .append('\n')
          .append(key)
          .append('=')
          .append(
              bounded
                  .replace("\\", "\\\\")
                  .replace("\r", "\\r")
                  .replace("\n", "\\n")
                  .replace("\t", "\\t"));
    }

    @Override
    public ManagedTaskListener getManagedTaskListener() {
      return this;
    }

    @Override
    public Map<String, String> getExecutionProperties() {
      return Map.of();
    }

    @Override
    public void taskSubmitted(Future<?> future, ManagedExecutorService executor, Object task) {}

    @Override
    public void taskStarting(Future<?> future, ManagedExecutorService executor, Object task) {}

    @Override
    public void taskAborted(
        Future<?> future, ManagedExecutorService executor, Object task, Throwable failure) {}
  }
}
