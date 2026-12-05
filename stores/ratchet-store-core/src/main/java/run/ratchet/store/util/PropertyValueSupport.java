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
package run.ratchet.store.util;

import java.util.Collections;
import java.util.List;
import java.util.Set;

/** Reads and filters SQL property rows with a separate empty-string marker. */
public final class PropertyValueSupport {

  private PropertyValueSupport() {}

  public static String readMarkedValue(Object value, Object emptyMarker) {
    return RowValues.booleanOrFalse(emptyMarker) ? "" : RowValues.stringOrNull(value);
  }

  /** Builds the value predicate after the caller binds the property key. */
  public static String markedValuePredicate(
      String alias, Set<String> values, List<Object> parameters) {
    if (!values.contains("")) {
      parameters.addAll(values);
      return inPredicate(alias, values.size());
    }
    String empty = alias + ".value IS NULL AND " + alias + ".value_is_empty = TRUE";
    List<String> nonempty = values.stream().filter(value -> !"".equals(value)).toList();
    if (nonempty.isEmpty()) {
      return empty;
    }
    parameters.addAll(nonempty);
    return "(" + inPredicate(alias, nonempty.size()) + " OR (" + empty + "))";
  }

  private static String inPredicate(String alias, int size) {
    return alias + ".value IN (" + String.join(",", Collections.nCopies(size, "?")) + ")";
  }
}
