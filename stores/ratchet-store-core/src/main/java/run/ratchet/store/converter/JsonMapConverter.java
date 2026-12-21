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
package run.ratchet.store.converter;

import jakarta.persistence.Converter;
import java.util.Map;

/**
 * JPA {@link AttributeConverter} that converts {@code Map<String, String>} to/from JSON for
 * database storage.
 */
@Converter
public class JsonMapConverter extends AbstractJsonAttributeConverter<Map<String, String>> {

  private final boolean dropNullValues;

  public JsonMapConverter() {
    this(false);
  }

  private JsonMapConverter(boolean dropNullValues) {
    this.dropNullValues = dropNullValues;
  }

  /**
   * Returns a converter that drops a stored entry whose value is null instead of failing, for the
   * trace context.
   */
  public static JsonMapConverter withoutNullValues() {
    return new JsonMapConverter(true);
  }

  public String convertToDatabaseColumn(Map<String, String> attribute) {
    return super.convertToDatabaseColumn(attribute);
  }

  @Override
  protected String serialize(Map<String, String> attribute) {
    return JsonMapColumns.writeStringMap(attribute);
  }

  @Override
  protected Map<String, String> deserialize(String dbData) {
    return dropNullValues
        ? JsonMapColumns.readStringMapWithoutNullValues(dbData)
        : JsonMapColumns.readStringMap(dbData);
  }

  @Override
  protected Class<? extends RuntimeException> conversionExceptionType() {
    return IllegalArgumentException.class;
  }

  @Override
  protected String serializationErrorMessage() {
    return "JSON map serialization error";
  }

  @Override
  protected String deserializationErrorMessage() {
    return "JSON map deserialization error";
  }
}
