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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Optional;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.JobSecurityValidator;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;

@ApplicationScoped
public class PreExecutionValidator {

  private final JobSecurityValidator securityValidator;
  private final DoNotRetryPolicy doNotRetryPolicy;
  private final WarnThrottle warnings = new WarnThrottle(System::nanoTime);

  protected PreExecutionValidator() {
    this.securityValidator = null;
    this.doNotRetryPolicy = null;
  }

  @Inject
  public PreExecutionValidator(
      JobSecurityValidator securityValidator, DoNotRetryPolicy doNotRetryPolicy) {
    this.securityValidator = securityValidator;
    this.doNotRetryPolicy = doNotRetryPolicy;
  }

  public void validateSecurity(JobPayload payload) {
    securityValidator.validate(payload);
  }

  /**
   * Returns the first class or method that the job names and this node does not have: its own
   * target first, then its callbacks. Empty when nothing is missing, and also when the target is
   * refused or broken, because such a job must fail as usual.
   */
  public Optional<TargetLookup> findMissingTarget(JobEntity job) {
    JobPayload payload = job.getPayload();
    TargetLookup target =
        JobPayloadFactory.isRecurringDispatchShim(payload)
            ? securityValidator.lookUpRecurringBody(payload)
            : securityValidator.lookUp(payload);
    if (target.missing()) return Optional.of(target);
    if (target.status() != TargetLookup.Status.PRESENT) return Optional.empty();
    for (JobPayload callback :
        new JobPayload[] {job.getOnSuccessPayload(), job.getOnFailurePayload()}) {
      if (callback == null) continue;
      TargetLookup result = securityValidator.lookUp(callback);
      if (result.missing()) return Optional.of(result);
    }
    return Optional.empty();
  }

  /** Returns true at most once per interval for the same reason. */
  public boolean shouldWarnMissingTarget(String reason) {
    return warnings.allow(reason);
  }

  public boolean shouldNotRetry(Throwable ex) {
    return doNotRetryPolicy.shouldNotRetry(ex);
  }
}
