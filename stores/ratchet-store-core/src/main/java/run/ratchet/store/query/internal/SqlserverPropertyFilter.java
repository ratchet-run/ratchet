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
package run.ratchet.store.query.internal;

import java.util.Collections;

/** Indexed property lookup shared by the live job and recurring SQL Server queries. */
public final class SqlserverPropertyFilter {
  private SqlserverPropertyFilter() {}

  /** Bind each allowed value in order, followed by the property key. */
  public static String matchingJobIds(int valueCount) {
    String rows =
        String.join(
            ", ",
            Collections.nCopies(
                valueCount, "(CONVERT(NVARCHAR(MAX), ?) COLLATE Latin1_General_100_BIN2)"));
    return "SELECT p.job_id FROM scheduler_job_properties p JOIN (VALUES "
        + rows
        + ") wanted(value) ON p.value_prefix = CONVERT(NVARCHAR(512), wanted.value)"
        + " AND p.value = wanted.value WHERE p.property_key = ?";
  }
}
