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
package run.ratchet.api;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import run.ratchet.spi.SchedulerLifecycleHook;

/**
 * Marks a managed bean method for recurring execution on a cron schedule. The annotation may also
 * appear on an interface method. The method must be public and accept either no parameters or a
 * single {@link JobContext} parameter.
 *
 * <pre>{@code
 * &#64;ApplicationScoped
 * public class MaintenanceService {
 *
 *     &#64;Recurring(cron = "0 0 2 * * ?", name = "Nightly Cleanup")
 *     public void performCleanup() { ... }
 *
 *     &#64;Recurring(
 *         cron = "0 0 * * * ?",
 *         priority = 8,
 *         maxRetries = 5,
 *         backoffPolicy = BackoffPolicy.EXPONENTIAL,
 *         tags = {"health", "monitoring"}
 *     )
 *     public void healthCheck() { ... }
 * }
 * }</pre>
 *
 * @see JobContext
 * @see RecurringJobBuilder
 * @since 0.1
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Recurring {

  /** Initial backoff delay in milliseconds; actual delay depends on the backoff policy. */
  long backoffDelayMs() default 1000;

  /** The backoff policy to use between retry attempts. */
  BackoffPolicy backoffPolicy() default BackoffPolicy.EXPONENTIAL;

  /**
   * Quartz cron expression: {@code second minute hour day-of-month month day-of-week [year]}.
   * Examples: {@code "0 0 2 * * ?"} (2 AM daily), {@code "0 *\/15 * * * ?"} (every 15 min).
   */
  String cron();

  /** Whether this recurring job is enabled. */
  boolean enabled() default true;

  /**
   * The business key. Startup fails if two enabled methods have the same id. The id defaults to the
   * fully qualified name of the bean class and the method name, so an inherited method gets the
   * name of the subclass. Give overloaded methods distinct explicit ids. If a bean replaces its
   * superclass bean, only the replacement's methods are registered. After trimming, the id must
   * contain at most 255 printable ASCII characters ({@code U+0020} through {@code U+007E}).
   */
  String id() default "";

  /** Maximum number of retry attempts on failure. */
  int maxRetries() default 3;

  /**
   * Action applied when more than one cron occurrence is overdue. The default preserves Ratchet's
   * existing bounded catch-up behavior. {@link #maxCatchUpExecutions()} is read only for {@code
   * CATCH_UP}; it has no effect for {@code SKIP} or {@code FIRE_ONCE}.
   */
  RecurringMisfirePolicy.Action misfirePolicy() default RecurringMisfirePolicy.Action.CATCH_UP;

  /**
   * Maximum total overdue occurrences created by {@link RecurringMisfirePolicy.Action#CATCH_UP}.
   * Ignored for {@code SKIP} and {@code FIRE_ONCE}; changing it has no effect for those actions.
   */
  int maxCatchUpExecutions() default RecurringMisfirePolicy.DEFAULT_MAX_CATCH_UP_EXECUTIONS;

  /** Display name for monitoring and logs; defaults to the method name if not specified. */
  String name() default "";

  /**
   * What happens when the method is due while an earlier run of it is still active. By default,
   * another run starts. {@link RecurringOverlapPolicy#SKIP} starts none, and needs a store that
   * supports it. The method can still overlap in some cases, for example when a canceled run
   * ignores the interrupt.
   */
  RecurringOverlapPolicy overlapPolicy() default RecurringOverlapPolicy.ALLOW;

  /**
   * Execution priority on a 1-10 scale where 1 is lowest and 10 is highest. Default is 5.
   *
   * <p>Values outside this range cause {@link IllegalArgumentException} during job registration.
   */
  int priority() default 5;

  /**
   * Each run needs a permit from this resource before it starts. Runs of a schedule can overlap by
   * default. A resource with a limit of 1 keeps them from running at the same time.
   *
   * <p>An empty or blank name means no resource. The name follows the rules of {@link
   * RecurringJobBuilder#withResource(String)}. Set the limit before registration. For example, set
   * it in {@link SchedulerLifecycleHook#beforeStart()}. Without a limit, the method is not
   * registered.
   */
  String resource() default "";

  /** Tags for filtering and categorization. */
  String[] tags() default {};

  /** Maximum execution time in seconds before the job is timed out. Default is 1 hour. */
  long timeoutSeconds() default 3600;

  /** Timezone for the cron expression; must be a valid {@link java.time.ZoneId}. */
  String zone() default "UTC";
}
