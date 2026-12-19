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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class BatchContextTest {

  private static BatchContext context(int total, int completed, int failed) {
    return new BatchContext(new UUID(0, 1), total, completed, failed);
  }

  @Test
  void anUnknownTotalIsNeverCompleteAndHasNoPercentage() {
    for (int finished : new int[] {0, 1, 7}) {
      BatchContext open = context(BatchContext.UNKNOWN_TOTAL, finished, finished);

      assertFalse(open.isTotalKnown());
      assertFalse(open.isComplete());
      assertEquals(0, open.percentDone());
    }
    assertEquals(0.75, context(BatchContext.UNKNOWN_TOTAL, 3, 1).successRate());
  }

  @Test
  void aKnownTotalReportsProgress() {
    BatchContext half = context(4, 1, 1);

    assertTrue(half.isTotalKnown());
    assertFalse(half.isComplete());
    assertEquals(25, half.percentDone());
    assertTrue(context(4, 3, 1).isComplete());
  }

  @Test
  void anEmptyBatchHasAKnownTotalAndIsComplete() {
    BatchContext empty = context(0, 0, 0);

    assertTrue(empty.isTotalKnown());
    assertTrue(empty.isComplete());
    assertEquals(100, empty.percentDone());
  }

  @Test
  void thePercentageOfAVeryLargeBatchDoesNotOverflow() {
    assertEquals(50, context(60_000_000, 30_000_000, 0).percentDone());
  }
}
