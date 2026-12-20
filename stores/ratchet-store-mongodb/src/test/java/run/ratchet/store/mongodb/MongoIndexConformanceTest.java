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
package run.ratchet.store.mongodb;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.mongodb.MongoFieldNames.BUSINESS_KEY;
import static run.ratchet.store.mongodb.MongoFieldNames.CONDITION_PRIORITY;
import static run.ratchet.store.mongodb.MongoFieldNames.DEFINITION_ORDER;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.IDEMPOTENCY_KEY;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_TYPE;
import static run.ratchet.store.mongodb.MongoFieldNames.PARENT_JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PRIORITY;
import static run.ratchet.store.mongodb.MongoFieldNames.SCHEDULED_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;

import com.github.dockerjava.api.model.Ulimit;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.BsonDecimal128;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.utility.MountableFile;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.util.BusinessKeyReservations;
import run.ratchet.tck.util.ConcurrentTestRunner;

/**
 * Verifies that {@link MongoCollectionInitializer} creates the required named indexes on {@code
 * scheduler_job}. The hint names in {@link MongoIndexHints} are used directly in {@link
 * MongoJobClaimOperations} to force the query planner onto covering indexes — if an index is
 * missing or renamed, claim queries degrade silently (or throw, depending on MongoDB version).
 */
class MongoIndexConformanceTest {

  private static final MongoDBContainer MONGO =
      new MongoDBContainer("mongo:7.0")
          .withCreateContainerCmdModifier(
              command ->
                  command
                      .getHostConfig()
                      .withUlimits(List.of(new Ulimit("nofile", 65536L, 65536L))))
          .withReplicaSet()
          .waitingFor(
              Wait.forLogMessage("(?i).*waiting for connections.*", 1)
                  .withStartupTimeout(Duration.ofMinutes(2)));

  static {
    MONGO.start();
  }

  private MongoClient client;
  private MongoDatabase database;

  @BeforeEach
  void setUp() {
    client = MongoClientFactory.create(MONGO.getConnectionString());
    database =
        client.getDatabase("ratchet_idx_test_" + UUID.randomUUID().toString().substring(0, 8));
    new MongoCollectionInitializer(database, client).initialize();
  }

  @AfterEach
  void tearDown() {
    database.drop();
    client.close();
  }

  @Test
  void manualBootstrapSupportsRepeatedValidateOnlyStartup() throws Exception {
    database.drop();
    var first = runManualBootstrap();
    assertEquals(0, first.getExitCode(), first::getStderr);
    new MongoCollectionInitializer(database, client).validate();

    var second = runManualBootstrap();
    assertEquals(0, second.getExitCode(), second::getStderr);
    new MongoCollectionInitializer(database, client).validate();
  }

  @Test
  void manualBootstrapReplacesSingleFieldOpenBatchIndex() throws Exception {
    var batches = database.getCollection("scheduler_batch");
    batches.dropIndex("idx_batch_completion_processed");
    batches.createIndex(
        Indexes.ascending("completion_processed"),
        new IndexOptions().name("idx_batch_completion_processed"));

    var result = runManualBootstrap();

    assertEquals(0, result.getExitCode(), result::getStderr);
    Document index =
        batches.listIndexes().into(new ArrayList<>()).stream()
            .filter(
                candidate -> "idx_batch_completion_processed".equals(candidate.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("completion_processed", 1).append("_id", 1), index.get("key"));
    new MongoCollectionInitializer(database, client).validate();
  }

  @Test
  void manualBootstrapRejectsPopulatedDatabaseMissingDataMigration() throws Exception {
    database.drop();
    database.getCollection("scheduler_job").insertOne(new Document("_id", UUID.randomUUID()));
    var result = runManualBootstrap();
    assertTrue(result.getExitCode() != 0);
    assertTrue(
        result.getStderr().contains("requires the permanent-idempotency-v1 data migration"),
        result::getStderr);
    assertEquals(0, database.getCollection("scheduler_store_migration").countDocuments());
  }

  @Test
  void legacyJobAndMasterTagsMustBeMigratedBeforeValidation() throws Exception {
    var migrations = database.getCollection("scheduler_store_migration");
    var marker = new Document("_id", "normalize-job-tags-v1");
    migrations.deleteOne(marker);
    List<String> collections = List.of("scheduler_job", "scheduler_recurring_job");
    for (String name : collections) {
      database
          .getCollection(name)
          .insertOne(
              new Document("_id", UUID.randomUUID())
                  .append("tags", List.of(" GPU ", "gpu", "\u3000GPU\u3000", "İ", "ΟΣ")));
    }
    var initializer = new MongoCollectionInitializer(database, client);
    var failure = assertThrows(IllegalStateException.class, initializer::validate);
    assertTrue(failure.getMessage().contains("normalize-job-tags-v1"));
    var manual = runManualBootstrap();
    assertTrue(manual.getExitCode() != 0);
    assertTrue(manual.getStderr().contains("normalize-job-tags-v1"));
    assertEquals(0, migrations.countDocuments(marker));
    initializer.initialize();
    initializer.initialize();
    assertEquals(1, migrations.countDocuments(marker));
    initializer.validate();
    for (String name : collections) {
      assertEquals(
          List.of("gpu", "\u3000gpu\u3000", "i\u0307", "ος"),
          database.getCollection(name).find().first().getList("tags", String.class));
    }
  }

  @Test
  void nullTagLeavesLegacyDocumentAndMigrationMarkerPending() {
    var markers = database.getCollection("scheduler_store_migration");
    var marker = new Document("_id", "normalize-job-tags-v1");
    markers.deleteOne(marker);
    var masters = database.getCollection("scheduler_recurring_job");
    var id = new Document("_id", UUID.randomUUID());
    var legacy = Arrays.asList(" GPU ", null);
    masters.insertOne(new Document(id).append("tags", legacy));
    var initializer = new MongoCollectionInitializer(database, client);
    var failure = assertThrows(IllegalStateException.class, initializer::initialize);
    assertTrue(failure.getMessage().contains("Reconcile"));
    assertEquals(0, markers.countDocuments(marker));
    assertEquals(legacy, masters.find(id).first().get("tags"));
  }

  @Test
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void tagCutoverBlocksAliasesThenResumesAfterAPartialRewrite() throws Exception {
    String routingProperty = "ratchet.migration.confirm-tag-routing";
    String previous = System.getProperty(routingProperty);
    var migrations = database.getCollection("scheduler_store_migration");
    var marker = new Document("_id", MongoTagMigration.MARKER);
    var jobs = database.getCollection("scheduler_job");
    var masters = database.getCollection("scheduler_recurring_job");
    var archive = database.getCollection("scheduler_job_archive");
    var padded = List.of("\u3000gpu\u3000", "");
    var canonical = List.of("gpu", "");
    var job = new Document("_id", UUID.randomUUID());
    var other = new Document("_id", UUID.randomUUID());
    var master = new Document("_id", UUID.randomUUID());
    var archived = new Document("_id", UUID.randomUUID());
    try {
      System.setProperty(routingProperty, "true");
      migrations.deleteOne(marker);
      jobs.insertOne(new Document(job).append("tags", canonical).append("idempotency_key", "job"));
      jobs.insertOne(new Document(other).append("tags", padded).append("idempotency_key", "other"));
      masters.insertOne(new Document(master).append("tags", padded));
      archive.insertOne(new Document(archived).append("tags", "\u3000gpu\u3000,a,b"));
      var initializer = new MongoCollectionInitializer(database, client);
      assertTrue(
          assertThrows(IllegalStateException.class, initializer::validate)
              .getMessage()
              .contains(MongoTagMigration.MARKER));
      var manual = runManualBootstrap();
      assertTrue(manual.getExitCode() != 0);
      assertTrue(manual.getStderr().contains(MongoTagMigration.MARKER), manual::getStderr);
      assertTrue(
          assertThrows(SchemaMigrationException.class, initializer::initialize)
              .getMessage()
              .contains("would both become"));
      assertEquals(padded, jobs.find(other).first().get("tags"));
      assertEquals(padded, masters.find(master).first().get("tags"));
      assertEquals(0, migrations.countDocuments(marker));

      jobs.deleteOne(job);
      System.clearProperty(routingProperty);
      assertTrue(
          assertThrows(SchemaMigrationException.class, initializer::initialize)
              .getMessage()
              .contains(routingProperty));
      assertEquals(padded, masters.find(master).first().get("tags"));

      System.setProperty(routingProperty, "true");
      var emptySpellings = List.of("", "\u3000");
      masters.updateOne(master, new Document("$set", new Document("tags", emptySpellings)));
      assertTrue(
          assertThrows(SchemaMigrationException.class, initializer::initialize)
              .getMessage()
              .contains("rename it to a distinct nonblank tag"));
      assertEquals(emptySpellings, masters.find(master).first().get("tags"));
      assertEquals(padded, jobs.find(other).first().get("tags"));
      assertEquals(0, migrations.countDocuments(marker));

      var reviewed = List.of("", "reviewed");
      masters.updateOne(master, new Document("$set", new Document("tags", reviewed)));
      // Persist the intermediate state produced by one atomically rewritten owner before a crash.
      jobs.updateOne(
          other,
          new Document(
              "$set", new Document("tags", canonical).append(MongoTagMigration.ORIGINAL, padded)));
      initializer.initialize();
      initializer.initialize();
      initializer.validate();
      assertEquals(canonical, jobs.find(other).first().get("tags"));
      assertEquals(reviewed, masters.find(master).first().get("tags"));
      assertFalse(jobs.find(other).first().containsKey(MongoTagMigration.ORIGINAL));
      assertEquals("\u3000gpu\u3000,a,b", archive.find(archived).first().get("tags"));
      assertEquals(1, migrations.countDocuments(marker));
      assertTrue(migrations.find(marker).first().getBoolean(MongoTagMigration.ORIGINALS_REMOVED));
    } finally {
      if (previous == null) System.clearProperty(routingProperty);
      else System.setProperty(routingProperty, previous);
    }
  }

  private ExecResult runManualBootstrap() throws Exception {
    String path = "/tmp/ratchet-mongodb-init.js";
    MONGO.copyFileToContainer(MountableFile.forClasspathResource("ddl/mongodb-init.js"), path);
    return MONGO.execInContainer("mongosh", "--quiet", database.getName(), "--file", path);
  }

  @Test
  void resourceWaiters_haveRequiredOrderIndex() {
    assertIndex(
        "scheduler_resource_waiter",
        "idx_resource_waiter_order",
        new Document("resource_name", 1)
            .append("priority", -1)
            .append("wait_since", 1)
            .append("_id", 1),
        false,
        null);
    database.getCollection("scheduler_resource_waiter").dropIndex("idx_resource_waiter_order");
    assertThrows(
        IllegalStateException.class,
        () -> new MongoCollectionInitializer(database, client).validate());
  }

  @Test
  void partitionIndexesConform() {
    var setIndexes =
        database.getCollection("scheduler_partition_set").listIndexes().into(new ArrayList<>());
    var key =
        setIndexes.stream()
            .filter(index -> "uq_partition_set_key".equals(index.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("set_key", 1), key.get("key"));
    assertTrue(key.getBoolean("unique", false));
    var partitions =
        database.getCollection("scheduler_partition").listIndexes().into(new ArrayList<>());
    var composite =
        partitions.stream()
            .filter(index -> "uq_partition_index".equals(index.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("set_id", 1).append("partition_index", 1), composite.get("key"));
    assertTrue(composite.getBoolean("unique", false));
    var child =
        partitions.stream()
            .filter(index -> "idx_partition_child".equals(index.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("child_job_id", 1), child.get("key"));
    assertFalse(child.getBoolean("unique", false));
    var batch =
        database.getCollection("scheduler_batch").listIndexes().into(new ArrayList<>()).stream()
            .filter(index -> "idx_batch_partition_set".equals(index.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("partition_set_id", 1), batch.get("key"));
  }

  @Test
  void eventOutboxHasOrderedRecoveryIndex() {
    Document index =
        database
            .getCollection("scheduler_event_outbox")
            .listIndexes()
            .into(new ArrayList<>())
            .stream()
            .filter(row -> "idx_event_outbox_created".equals(row.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("created_at", 1).append("_id", 1), index.get("key"));
  }

  @Test
  void permanentKeysBackfillSurvivesHistoryDeletionAndRepeatedInitialization() {
    database.getCollection("scheduler_store_migration").deleteMany(new Document());
    UUID original = UUID.randomUUID();
    database
        .getCollection("scheduler_job")
        .insertOne(
            new Document(ID, original)
                .append(IDEMPOTENCY_KEY, "pre-upgrade-key")
                .append(STATUS, "SUCCEEDED")
                .append("created_at", new Date()));
    var initializer = new MongoCollectionInitializer(database, client);
    initializer.initialize();
    assertEquals(Optional.of(original), MongoIdempotencyKeys.find(database, "pre-upgrade-key"));
    database.getCollection("scheduler_job").deleteMany(new Document());
    initializer.initialize();
    assertEquals(Optional.of(original), MongoIdempotencyKeys.find(database, "pre-upgrade-key"));
  }

  @Test
  void permanentKeyBackfillRejectsConflictingOwner() {
    database.getCollection("scheduler_store_migration").deleteMany(new Document());
    database
        .getCollection(MongoIdempotencyKeys.COLLECTION)
        .insertOne(
            new Document("_id", "conflict-key")
                .append("original_job_id", UUID.randomUUID())
                .append("reserved_at", new Date()));
    database
        .getCollection("scheduler_job")
        .insertOne(
            new Document(ID, UUID.randomUUID())
                .append(IDEMPOTENCY_KEY, "conflict-key")
                .append(STATUS, "SUCCEEDED")
                .append("created_at", new Date()));
    assertThrows(
        RuntimeException.class,
        () -> new MongoCollectionInitializer(database, client).initialize());
  }

  @Test
  void validationListsCollectionsOnceAndRefreshesOnNextPass() {
    var listings = new AtomicInteger();
    var observed =
        (MongoDatabase)
            Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[] {MongoDatabase.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("listCollectionNames")) listings.incrementAndGet();
                  try {
                    return method.invoke(database, args);
                  } catch (InvocationTargetException failure) {
                    throw failure.getCause();
                  }
                });
    var initializer = new MongoCollectionInitializer(observed, client);
    initializer.validate();
    assertEquals(1, listings.get());
    database.getCollection("scheduler_job").drop();
    var failure = assertThrows(IllegalStateException.class, initializer::validate);
    assertTrue(failure.getMessage().contains("missing collection scheduler_job"));
    assertEquals(2, listings.get());
  }

  @Test
  void validationListsIndexesOncePerCollectionAndRefreshesOnNextPass() {
    var listings = new HashMap<String, Integer>();
    var observed =
        (MongoDatabase)
            Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[] {MongoDatabase.class},
                (proxy, method, args) -> {
                  try {
                    Object result = method.invoke(database, args);
                    if (method.getName().equals("getCollection")) {
                      String name = (String) args[0];
                      return Proxy.newProxyInstance(
                          MongoCollection.class.getClassLoader(),
                          new Class<?>[] {MongoCollection.class},
                          (collectionProxy, collectionMethod, collectionArgs) -> {
                            if (collectionMethod.getName().equals("listIndexes")) {
                              listings.merge(name, 1, Integer::sum);
                            }
                            try {
                              return collectionMethod.invoke(result, collectionArgs);
                            } catch (InvocationTargetException failure) {
                              throw failure.getCause();
                            }
                          });
                    }
                    return result;
                  } catch (InvocationTargetException failure) {
                    throw failure.getCause();
                  }
                });
    var initializer = new MongoCollectionInitializer(observed, client);
    initializer.validate();
    assertTrue(listings.size() > 1);
    assertTrue(listings.values().stream().allMatch(count -> count == 1));
    initializer.validate();
    assertTrue(listings.values().stream().allMatch(count -> count == 2));
    database.getCollection("scheduler_job").dropIndex(MongoIndexHints.JOB_CLAIM_EXEC);
    var failure = assertThrows(IllegalStateException.class, initializer::validate);
    assertTrue(failure.getMessage().contains(MongoIndexHints.JOB_CLAIM_EXEC));
    assertEquals(3, listings.get("scheduler_job"));
  }

  @Test
  void validationRejectsACompoundIndexWithTheSameKeysInReverseOrder() {
    var jobs = database.getCollection("scheduler_job");
    jobs.dropIndex(MongoIndexHints.JOB_CLAIM_EXEC);
    jobs.createIndex(
        Indexes.compoundIndex(
            Indexes.ascending(ID),
            Indexes.ascending(SCHEDULED_TIME),
            Indexes.descending(PRIORITY),
            Indexes.ascending(JOB_TYPE),
            Indexes.ascending(STATUS)),
        new IndexOptions().name(MongoIndexHints.JOB_CLAIM_EXEC));

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).validate());

    assertTrue(failure.getMessage().contains(MongoIndexHints.JOB_CLAIM_EXEC));
  }

  @Test
  void validationRejectsRequiredIndexWithAnOppositeDirection() {
    var jobs = database.getCollection("scheduler_job");
    jobs.dropIndex(MongoIndexHints.JOB_CLAIM_EXEC);
    jobs.createIndex(
        Indexes.compoundIndex(
            Indexes.descending(STATUS),
            Indexes.ascending(JOB_TYPE),
            Indexes.descending(PRIORITY),
            Indexes.ascending(SCHEDULED_TIME),
            Indexes.ascending(ID)),
        new IndexOptions().name(MongoIndexHints.JOB_CLAIM_EXEC));

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).validate());

    assertTrue(failure.getMessage().contains(MongoIndexHints.JOB_CLAIM_EXEC));
  }

  @Test
  void indexDirectionsRejectNonFiniteDecimalValues() {
    for (var value :
        List.of(Decimal128.NaN, Decimal128.POSITIVE_INFINITY, Decimal128.NEGATIVE_INFINITY)) {
      assertFalse(
          MongoCollectionInitializer.indexKeyValueEquals(
              new BsonInt32(1), new BsonDecimal128(value)));
    }
  }

  @Test
  void validationAcceptsRawNumericRequiredIndexDirections() {
    assertRawIndexDirectionAccepted(1.0d, -1.0d);
    assertRawIndexDirectionAccepted(1L, -1L);
    assertRawIndexDirectionAccepted(
        new Decimal128(BigDecimal.ONE), new Decimal128(BigDecimal.ONE.negate()));
  }

  @Test
  void indexKeyComparisonRejectsDecimalDirectionNearOne() {
    assertTrue(
        MongoCollectionInitializer.indexKeyValueEquals(
            new BsonInt32(1), new BsonDecimal128(new Decimal128(BigDecimal.ONE))));
    assertFalse(
        MongoCollectionInitializer.indexKeyValueEquals(
            new BsonInt32(1),
            new BsonDecimal128(new Decimal128(new BigDecimal("1.00000000000000000000000001")))));
  }

  @Test
  void initializeReplacesSingleFieldDependsOnIndexWithBatchPagingIndex() {
    var jobs = database.getCollection("scheduler_job");
    jobs.dropIndex("idx_job_depends_on");
    jobs.createIndex(
        Indexes.ascending("depends_on"), new IndexOptions().name("idx_job_depends_on"));

    var initializer = new MongoCollectionInitializer(database, client);
    initializer.initialize();

    Document index =
        jobs.listIndexes().into(new ArrayList<>()).stream()
            .filter(candidate -> "idx_job_depends_on".equals(candidate.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("depends_on", 1).append("_id", 1), index.get("key"));
    assertDoesNotThrow(initializer::validate);
  }

  @Test
  void initializeReplacesSingleFieldOpenBatchIndexWithRecoveryPagingIndex() {
    var batches = database.getCollection("scheduler_batch");
    batches.dropIndex("idx_batch_completion_processed");
    batches.createIndex(
        Indexes.ascending("completion_processed"),
        new IndexOptions().name("idx_batch_completion_processed"));

    var initializer = new MongoCollectionInitializer(database, client);
    initializer.initialize();

    Document index =
        batches.listIndexes().into(new ArrayList<>()).stream()
            .filter(
                candidate -> "idx_batch_completion_processed".equals(candidate.getString("name")))
            .findFirst()
            .orElseThrow();
    assertEquals(new Document("completion_processed", 1).append("_id", 1), index.get("key"));
    assertDoesNotThrow(initializer::validate);
  }

  @Test
  void validationRejectsIncompatibleOptionalIndexThatInitializeCannotCreate() {
    var jobs = database.getCollection("scheduler_job");
    jobs.dropIndex("idx_job_tags");
    jobs.createIndex(Indexes.ascending("legacy_tags"), new IndexOptions().name("idx_job_tags"));

    var initializer = new MongoCollectionInitializer(database, client);
    assertDoesNotThrow(initializer::initialize);
    IllegalStateException failure =
        assertThrows(IllegalStateException.class, initializer::validate);
    assertTrue(failure.getMessage().contains("idx_job_tags"));
  }

  @Test
  void executionCleanupIndexHasStatusAndStartTime() {
    assertIndex(
        "scheduler_job_execution",
        "idx_execution_status_started",
        new Document("status", 1).append("started_at", 1),
        false,
        null);
  }

  @Test
  void validationRequiresExecutionCleanupIndex() {
    database.getCollection("scheduler_job_execution").dropIndex("idx_execution_status_started");
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).validate());
    assertTrue(failure.getMessage().contains("idx_execution_status_started"));
  }

  @Test
  void everyHintNamesAnIndexThatGetsCreated() throws IllegalAccessException {
    Set<String> created = allCreatedIndexNames();
    for (Field field : MongoIndexHints.class.getDeclaredFields()) {
      if (field.getType() != String.class || !Modifier.isStatic(field.getModifiers())) {
        continue;
      }
      field.setAccessible(true);
      String hintName = (String) field.get(null);
      assertTrue(
          created.contains(hintName),
          "MongoIndexHints." + field.getName() + " (" + hintName + ") names no created index");
    }
  }

  private Set<String> allCreatedIndexNames() {
    Set<String> names = new HashSet<>();
    for (String collection : database.listCollectionNames()) {
      for (Document idx : database.getCollection(collection).listIndexes()) {
        names.add(idx.getString("name"));
      }
    }
    return names;
  }

  private void assertRawIndexDirectionAccepted(Object direction, Object oppositeDirection) {
    var jobs = database.getCollection("scheduler_job");
    jobs.dropIndex(MongoIndexHints.JOB_CLAIM_EXEC);
    database.runCommand(
        new Document("createIndexes", "scheduler_job")
            .append(
                "indexes",
                List.of(
                    new Document(
                            "key",
                            new Document(STATUS, direction)
                                .append(JOB_TYPE, direction)
                                .append(PRIORITY, oppositeDirection)
                                .append(SCHEDULED_TIME, direction)
                                .append(ID, direction))
                        .append("name", MongoIndexHints.JOB_CLAIM_EXEC))));

    assertDoesNotThrow(() -> new MongoCollectionInitializer(database, client).validate());
  }

  @Test
  void schedulerJob_hasClaimExecIndex() {
    assertIndex(
        "scheduler_job",
        MongoIndexHints.JOB_CLAIM_EXEC,
        new Document(STATUS, 1)
            .append(JOB_TYPE, 1)
            .append(PRIORITY, -1)
            .append(SCHEDULED_TIME, 1)
            .append(ID, 1),
        false,
        null);
  }

  @Test
  void schedulerJob_hasActiveRunIndexThatStartupValidationRequires() {
    assertIndex(
        "scheduler_job",
        "idx_job_recurring_master_status",
        new Document("recurring_master_id", 1).append(STATUS, 1),
        false,
        null);

    database.getCollection("scheduler_job").dropIndex("idx_job_recurring_master_status");
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).validate());
    assertTrue(failure.getMessage().contains("idx_job_recurring_master_status"));
  }

  @Test
  void schedulerJob_hasIdempotencyKeyUniqueIndex() {
    assertIndex(
        "scheduler_job", "idx_job_idempotency_key", new Document(IDEMPOTENCY_KEY, 1), true, null);
  }

  @Test
  void schedulerJob_hasActiveBusinessKeyPartialUniqueIndex() {
    Document expectedPartialFilter =
        new Document(
                STATUS, new Document("$in", List.of("PENDING", "RUNNING", "PAUSED", "WAITING")))
            .append(BUSINESS_KEY, new Document("$type", "string"));

    assertIndex(
        "scheduler_job",
        "idx_job_active_business_key",
        new Document(BUSINESS_KEY, 1),
        true,
        expectedPartialFilter);
  }

  @Test
  void schedulerBusinessKeyReservation_hasHoldExpiryIndex() {
    assertIndex(
        "scheduler_business_key_reservation",
        "idx_bk_held_until",
        new Document("held_until", 1),
        false,
        new Document("held_until", new Document("$exists", true)));
  }

  @Test
  void schedulerBusinessKeyReservation_hasOwnerLookupIndex() {
    assertIndex(
        "scheduler_business_key_reservation",
        "idx_bk_owner",
        new Document("owner_job_id", 1),
        false,
        null);
  }

  @Test
  void staleBackfillCandidateCannotResurrectTerminalOrDeletedOwner() {
    UUID owner = UUID.randomUUID();
    var jobs = database.getCollection("scheduler_job");
    jobs.insertOne(
        new Document(ID, owner).append(STATUS, "SUCCEEDED").append(BUSINESS_KEY, "finished"));
    var initializer = new MongoCollectionInitializer(database, client);
    // Replay a candidate captured while PENDING after the owner has become terminal.
    initializer.reserveExisting("finished", owner, BusinessKeyReservations.OWNER_TABLE_QUEUE);
    assertEquals(0L, database.getCollection("scheduler_business_key_reservation").countDocuments());
    jobs.deleteOne(new Document(ID, owner));
    initializer.reserveExisting("finished", owner, BusinessKeyReservations.OWNER_TABLE_QUEUE);
    assertEquals(0L, database.getCollection("scheduler_business_key_reservation").countDocuments());
  }

  @Test
  void initialize_backfillsExistingActiveOwnersIntoSharedBusinessKeyNamespace() {
    UUID queueId = UUID.randomUUID();
    UUID recurringId = UUID.randomUUID();
    database
        .getCollection("scheduler_job")
        .insertOne(
            new Document(ID, queueId)
                .append(STATUS, "PENDING")
                .append(BUSINESS_KEY, "existing-queue"));
    database
        .getCollection("scheduler_recurring_job")
        .insertOne(new Document(ID, recurringId).append(BUSINESS_KEY, "existing-recurring"));

    new MongoCollectionInitializer(database, client).initialize();
    new MongoCollectionInitializer(database, client).initialize();

    assertEquals(
        2L,
        database.getCollection("scheduler_business_key_reservation").countDocuments(),
        "repeated initialization must not duplicate backfilled reservations");

    Document queueReservation =
        database
            .getCollection("scheduler_business_key_reservation")
            .find(new Document(ID, "existing-queue"))
            .first();
    assertNotNull(queueReservation);
    assertEquals(queueId, queueReservation.get("owner_job_id", UUID.class));
    assertEquals(
        BusinessKeyReservations.OWNER_TABLE_QUEUE, queueReservation.getString("owner_table"));

    Document recurringReservation =
        database
            .getCollection("scheduler_business_key_reservation")
            .find(new Document(ID, "existing-recurring"))
            .first();
    assertNotNull(recurringReservation);
    assertEquals(recurringId, recurringReservation.get("owner_job_id", UUID.class));
    assertEquals(
        BusinessKeyReservations.OWNER_TABLE_RECURRING,
        recurringReservation.getString("owner_table"));
  }

  @Test
  void initialize_concurrentlyBackfillsSameOwnerIdempotently() {
    UUID queueId = UUID.randomUUID();
    String key = "concurrent-existing-queue";
    database
        .getCollection("scheduler_job")
        .insertOne(new Document(ID, queueId).append(STATUS, "PENDING").append(BUSINESS_KEY, key));

    List<Throwable> failures =
        ConcurrentTestRunner.runAll(
            Duration.ofSeconds(15),
            () -> new MongoCollectionInitializer(database, client).initialize(),
            () -> new MongoCollectionInitializer(database, client).initialize());

    assertTrue(
        failures.stream().allMatch(Objects::isNull),
        "concurrent startup should accept the same backfilled owner: " + failures);
    assertEquals(
        1L,
        database
            .getCollection("scheduler_business_key_reservation")
            .countDocuments(new Document(ID, key)));
  }

  @Test
  void initialize_failsWhenExistingQueueAndRecurringOwnersShareBusinessKey() {
    String key = "preexisting-cross-type-conflict";
    UUID queueId = UUID.randomUUID();
    UUID recurringId = UUID.randomUUID();
    database
        .getCollection("scheduler_job")
        .insertOne(new Document(ID, queueId).append(STATUS, "PENDING").append(BUSINESS_KEY, key));
    database
        .getCollection("scheduler_recurring_job")
        .insertOne(new Document(ID, recurringId).append(BUSINESS_KEY, key));

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).initialize());

    assertTrue(thrown.getMessage().contains(key));
    assertTrue(thrown.getMessage().contains("multiple MongoDB owners"));

    database.getCollection("scheduler_job").deleteOne(new Document(ID, queueId));
    new MongoCollectionInitializer(database, client).initialize();
    Document recovered =
        database
            .getCollection("scheduler_business_key_reservation")
            .find(new Document(ID, key))
            .first();
    assertNotNull(recovered);
    assertEquals(recurringId, recovered.get("owner_job_id", UUID.class));
  }

  @Test
  void workflowConditions_haveEvaluationOrderIndex() {
    assertIndex(
        "scheduler_workflow_condition",
        "idx_wfc_evaluation_order",
        new Document(PARENT_JOB_ID, 1).append(CONDITION_PRIORITY, 1).append(DEFINITION_ORDER, 1),
        false,
        null);
  }

  @Test
  void initialize_continuesWhenOptionalIndexCannotBeCreated() {
    database.drop();
    database
        .getCollection("scheduler_job")
        .createIndex(Indexes.ascending("legacy_tags"), new IndexOptions().name("idx_job_tags"));

    assertDoesNotThrow(() -> new MongoCollectionInitializer(database, client).initialize());

    Document index = indexByName("scheduler_job", "idx_job_tags");
    assertNotNull(index);
    assertEquals(new Document("legacy_tags", 1), index.get("key", Document.class));
  }

  @Test
  void initialize_failsWhenRequiredIndexCannotBeCreated() {
    database.drop();
    database
        .getCollection("scheduler_job")
        .createIndex(
            Indexes.ascending(TAGS), new IndexOptions().name(MongoIndexHints.JOB_CLAIM_EXEC));

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> new MongoCollectionInitializer(database, client).initialize());

    assertTrue(thrown.getMessage().contains(MongoIndexHints.JOB_CLAIM_EXEC));
  }

  private void assertIndex(
      String collectionName,
      String indexName,
      Document expectedKey,
      boolean expectedUnique,
      Document expectedPartialFilter) {
    Document index = indexByName(collectionName, indexName);
    assertNotNull(index, collectionName + " must have index " + indexName);
    assertEquals(expectedKey, index.get("key", Document.class), indexName + " key mismatch");
    assertEquals(expectedUnique, index.getBoolean("unique", false), indexName + " uniqueness");
    if (expectedPartialFilter == null) {
      assertTrue(
          !index.containsKey("partialFilterExpression"),
          indexName + " should not define a partial filter");
    } else {
      assertEquals(
          expectedPartialFilter,
          index.get("partialFilterExpression", Document.class),
          indexName + " partial filter mismatch");
    }
  }

  private Document indexByName(String collectionName, String indexName) {
    for (Document doc : database.getCollection(collectionName).listIndexes()) {
      if (indexName.equals(doc.getString("name"))) {
        return doc;
      }
    }
    return null;
  }
}
