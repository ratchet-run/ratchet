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

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobResult;
import run.ratchet.api.JobSubmitter;
import run.ratchet.api.KeyRule;
import run.ratchet.api.SerializableBiConsumer;
import run.ratchet.api.SerializableCheckedConsumer;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.api.SerializableFunction;
import run.ratchet.api.SerializablePredicate;
import run.ratchet.api.WorkflowBranch;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.internal.JobBuilderState;

/** Default {@link JobBuilder} implementation. */
final class DefaultJobBuilder implements JobBuilder, JobBuilderState {

  /** Marks the only workflow tasks allowed to consume a result during submission. */
  record ResultTask(Serializable callback) implements SerializableCheckedRunnable {
    @Override
    public void run() {
      throw new IllegalStateException("Result tasks must be resolved before execution");
    }
  }

  private final JobSubmitter submitter;
  private final SerializableCheckedRunnable task;
  private final Duration delay;
  private final List<String> tags = new ArrayList<>();
  private final List<SerializableCheckedRunnable> chain = new ArrayList<>();
  private final List<WorkflowBranch> workflowBranches = new ArrayList<>();
  private final Map<String, String> params = new HashMap<>();
  private JobOptions options = JobOptions.defaults();
  private SerializableConsumer<JobContext> onSuccess;
  private SerializableBiConsumer<JobContext, Throwable> onFailure;
  private boolean immediate = false;
  private String idempotencyKey;
  private boolean explicitIdempotencyKey;
  private String businessKey;
  private String resourceName;
  private String executionTarget;
  private String awaitSignalKey;
  private Duration awaitSignalTimeout;
  private boolean encryptedPayload;

  DefaultJobBuilder(JobSubmitter submitter, SerializableCheckedRunnable task, Duration delay) {
    this.submitter = submitter;
    this.task = task;
    this.delay = delay;
    // Auto-generate idempotency key at builder creation time (NOT at persist time!)
    // This ensures same builder retried = same UUID = deduplicated
    this.idempotencyKey = UUID.randomUUID().toString();
  }

  /** A UUID idempotency key is auto-generated at creation time. */
  static JobBuilder create(
      JobSubmitter submitter, SerializableCheckedRunnable task, Duration delay) {
    return new DefaultJobBuilder(submitter, task, delay);
  }

  @Override
  public JobBuilder branch(
      WorkflowCondition condition, SerializableCheckedRunnable next, String description) {
    workflowBranches.add(new WorkflowBranch(condition, next, description));
    return this;
  }

  @Override
  public JobBuilder immediate() {
    this.immediate = true;
    return this;
  }

  @Override
  public JobBuilder onFailure(SerializableBiConsumer<JobContext, Throwable> f) {
    onFailure = f;
    return this;
  }

  @Override
  public JobBuilder onSuccess(SerializableConsumer<JobContext> s) {
    onSuccess = s;
    return this;
  }

  @Override
  public JobHandle submit() {
    return submitter.submit(this);
  }

  @Override
  public <T> JobBuilder thenWithResult(SerializableCheckedConsumer<T> next) {
    return then(new ResultTask(next));
  }

  @Override
  public JobBuilder then(SerializableCheckedRunnable next) {
    chain.add(next);
    return this;
  }

  @Override
  public JobBuilder thenOnFailure(SerializableCheckedRunnable next) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.failure(), next));
    return this;
  }

  @Override
  public <T> JobBuilder thenOnSuccessWithResult(SerializableCheckedConsumer<T> next) {
    return thenOnSuccess(new ResultTask(next));
  }

  @Override
  public JobBuilder thenOnSuccess(SerializableCheckedRunnable next) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.success(), next));
    return this;
  }

  @Override
  public <T> JobBuilder when(
      SerializablePredicate<JobResult<T>> condition, SerializableCheckedRunnable next) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.custom(condition), next));
    return this;
  }

  @Override
  public <T> JobBuilder when(
      SerializablePredicate<JobResult<T>> condition,
      SerializableCheckedRunnable next,
      int priority) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.custom(condition, priority), next));
    return this;
  }

  @Override
  public <T> JobBuilder whenResult(
      SerializableFunction<T, Boolean> condition, SerializableCheckedRunnable next) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.result(condition), next));
    return this;
  }

  @Override
  public <T> JobBuilder whenResult(
      SerializableFunction<T, Boolean> condition, SerializableCheckedRunnable next, int priority) {
    workflowBranches.add(new WorkflowBranch(WorkflowCondition.result(condition, priority), next));
    return this;
  }

  @Override
  public JobBuilder withIdempotencyKey(String key) {
    String normalized = KeyRule.IDEMPOTENCY_KEY.normalize(key);
    if (normalized != null) {
      this.idempotencyKey = normalized;
      this.explicitIdempotencyKey = true;
    }
    // If null/blank, keep the auto-generated UUID
    return this;
  }

  @Override
  public JobBuilder withBusinessKey(String key) {
    this.businessKey = KeyRule.BUSINESS_KEY.normalize(key);
    return this;
  }

  @Override
  public JobBuilder awaitSignal(String signalKey, Duration timeout) {
    String key = KeyRule.SIGNAL_KEY.normalize(signalKey);
    if (timeout == null || timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("timeout must be positive");
    }
    this.awaitSignalKey = key;
    this.awaitSignalTimeout = timeout;
    return this;
  }

  @Override
  public String awaitSignalKey() {
    return awaitSignalKey;
  }

  @Override
  public Duration awaitSignalTimeout() {
    return awaitSignalTimeout;
  }

  @Override
  public JobBuilder withResource(String resourceName) {
    this.resourceName = normalizeResourceName(resourceName);
    return this;
  }

  /**
   * Trims a resource name; null or blank means no resource and becomes null.
   *
   * @throws IllegalArgumentException for more than 100 characters or a character outside printable
   *     ASCII
   */
  static String normalizeResourceName(String resourceName) {
    return KeyRule.RESOURCE_NAME.normalize(resourceName);
  }

  @Override
  public JobBuilder virtual() {
    this.executionTarget = ExecutorTargets.VIRTUAL;
    return this;
  }

  @Override
  public JobBuilder platform() {
    this.executionTarget = ExecutorTargets.PLATFORM;
    return this;
  }

  @Override
  public JobBuilder withBackoff(BackoffPolicy policy, Duration param) {
    options = options.withBackoff(policy, param);
    return this;
  }

  @Override
  public JobBuilder withMaxRetries(int retries) {
    options = options.withMaxRetries(retries);
    return this;
  }

  @Override
  public JobBuilder withParam(String key, String value) {
    if (key != null && !key.isBlank() && value != null) {
      params.put(key.trim(), value);
    }
    return this;
  }

  @Override
  public JobBuilder withPriority(JobPriority priority) {
    options = options.withPriority(priority);
    return this;
  }

  @Override
  public JobBuilder withTags(String... tags) {
    for (String tag : tags) {
      if (tag != null && !tag.isBlank()) {
        this.tags.add(KeyRule.TAG.normalize(tag));
      }
    }
    return this;
  }

  @Override
  public JobBuilder withTimeout(Duration timeout) {
    options = options.withTimeout(timeout);
    return this;
  }

  @Override
  public JobBuilder withEncryptedPayload() {
    this.encryptedPayload = true;
    return this;
  }

  @Override
  public List<SerializableCheckedRunnable> chainTasks() {
    return Collections.unmodifiableList(chain);
  }

  @Override
  public Duration delay() {
    return delay;
  }

  @Override
  public boolean hasExplicitIdempotencyKey() {
    return explicitIdempotencyKey;
  }

  @Override
  public String idempotencyKey() {
    return idempotencyKey;
  }

  @Override
  public String businessKey() {
    return businessKey;
  }

  @Override
  public boolean isImmediate() {
    return immediate;
  }

  @Override
  public SerializableBiConsumer<JobContext, Throwable> onFailure() {
    return onFailure;
  }

  @Override
  public SerializableConsumer<JobContext> onSuccess() {
    return onSuccess;
  }

  @Override
  public JobOptions opts() {
    return options;
  }

  @Override
  public Map<String, String> params() {
    return Collections.unmodifiableMap(params);
  }

  @Override
  public List<String> tags() {
    return Collections.unmodifiableList(tags);
  }

  @Override
  public SerializableCheckedRunnable task() {
    return task;
  }

  @Override
  public List<WorkflowBranch> workflowBranches() {
    return Collections.unmodifiableList(workflowBranches);
  }

  @Override
  public String resourceName() {
    return resourceName;
  }

  @Override
  public String executionTarget() {
    return executionTarget;
  }

  @Override
  public boolean encryptedPayload() {
    return encryptedPayload;
  }
}
